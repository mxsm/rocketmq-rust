// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Exact single-request reads. Raw replies and errors stop at this boundary.

use std::collections::BTreeSet;

use rocketmq_client_rust::{
    ClientError, DefaultMQAdminExt, InfrastructureObservationReadErrorCode, MQAdminNameserverRouteReadExt,
    MQClientException, NameserverReadOperation, NameserverReadReply, NameserverReplyStatus,
};
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use serde_json::Value;

use crate::core::consumer_observation::SampleFailureKind as Failure;
use crate::core::nameserver_route::UniqueJson;

pub(crate) type Read<T> = Result<T, Failure>;

pub(crate) trait Source {
    async fn cluster(&self, endpoint: &str) -> Read<ClusterInfo>;
    async fn route(&self, endpoint: &str, topic: &str) -> Read<TopicRouteData>;
    async fn stats(&self, endpoint: &str, group: &str, topic: &str, remaining: &mut usize) -> Read<ConsumeStats>;
    async fn commit(&self, endpoint: &str, group: &str, queue: &MessageQueue) -> Read<i64>;
    async fn maximum(&self, endpoint: &str, queue: &MessageQueue) -> Read<i64>;
}

impl Source for DefaultMQAdminExt {
    async fn cluster(&self, endpoint: &str) -> Read<ClusterInfo> {
        let reply = self.cluster_observation_at(endpoint.into()).await.map_err(classify)?;
        cluster(read_json(reply)?)
    }

    async fn route(&self, endpoint: &str, topic: &str) -> Read<TopicRouteData> {
        let reply = self
            .nameserver_observation_at(
                endpoint.into(),
                NameserverReadOperation::TopicRoute { topic: topic.into() },
                2000,
                1024 * 1024,
            )
            .await
            .map_err(|error| match error.code() {
                InfrastructureObservationReadErrorCode::PermissionDenied => Failure::Denied,
                InfrastructureObservationReadErrorCode::Timeout => Failure::Timeout,
                _ => Failure::Unavailable,
            })?;
        route(read_json(reply)?)
    }

    async fn stats(&self, endpoint: &str, group: &str, topic: &str, remaining: &mut usize) -> Read<ConsumeStats> {
        self.queue_stats_at(endpoint, group, topic, remaining)
            .await
            .map_err(classify)?
            .ok_or(Failure::RowLimit)
    }

    async fn commit(&self, endpoint: &str, group: &str, queue: &MessageQueue) -> Read<i64> {
        self.queue_commit_at(endpoint, group, queue)
            .await
            .map_err(classify)?
            .ok_or(Failure::Uncommitted)
    }

    async fn maximum(&self, endpoint: &str, queue: &MessageQueue) -> Read<i64> {
        self.queue_maximum_at(endpoint, queue).await.map_err(classify)
    }
}

pub(crate) fn classify(error: ClientError) -> Failure {
    let code = error.broker_response_code().or_else(|| {
        error
            .source_ref::<MQClientException>()
            .map(MQClientException::response_code)
    });
    if error.is(&rocketmq_error::AUTH_PERMISSION_DENIED) {
        return Failure::Denied;
    }
    if error.is(&rocketmq_error::CORE_SERIALIZATION_FAILED) || error.is(&rocketmq_error::PROTOCOL_HEADER_INVALID) {
        return Failure::Malformed;
    }
    match code.map(ResponseCode::from) {
        Some(ResponseCode::NoPermission) => Failure::Denied,
        Some(ResponseCode::SubscriptionGroupNotExist) => Failure::GroupMissing,
        Some(ResponseCode::RequestCodeNotSupported) => Failure::Unsupported,
        _ if error.descriptor().class() == rocketmq_error::ErrorClass::TIMEOUT => Failure::Timeout,
        _ => Failure::Unavailable,
    }
}

fn read_json(reply: NameserverReadReply) -> Read<Value> {
    match reply.status {
        NameserverReplyStatus::TopicAbsent => return Err(Failure::MissingRoute),
        NameserverReplyStatus::PermissionDenied => return Err(Failure::Denied),
        NameserverReplyStatus::Unsupported => return Err(Failure::Unsupported),
        NameserverReplyStatus::Unavailable => return Err(Failure::Unavailable),
        NameserverReplyStatus::Invalid => return Err(Failure::Malformed),
        NameserverReplyStatus::TooLarge => return Err(Failure::RowLimit),
        NameserverReplyStatus::Success => {}
    }
    unique_json(reply.body())
}

fn unique_json(body: &[u8]) -> Read<Value> {
    let text = TopicRouteData::observation_json(body).ok_or(Failure::Malformed)?;
    serde_json::from_str::<UniqueJson>(&text)
        .map(|v| v.0)
        .map_err(|_| Failure::Malformed)
}

// A map keyed by numeric IDs would silently collapse "0" and "00".
fn check_ids(data: &Value) -> Read<()> {
    let addresses = data["brokerAddrs"].as_object().ok_or(Failure::Malformed)?;
    if addresses
        .keys()
        .any(|id| id.parse::<u64>().map_or(true, |n| n.to_string() != *id))
    {
        return Err(Failure::Malformed);
    }
    Ok(())
}

fn cluster(raw: Value) -> Read<ClusterInfo> {
    for broker in raw["brokerAddrTable"].as_object().ok_or(Failure::Malformed)?.values() {
        check_ids(broker)?;
    }
    // The SDK representation is a set, so detect duplicate memberships first.
    for members in raw["clusterAddrTable"].as_object().ok_or(Failure::Malformed)?.values() {
        let mut seen = BTreeSet::new();
        for member in members.as_array().ok_or(Failure::Malformed)? {
            if !seen.insert(member.as_str().ok_or(Failure::Malformed)?) {
                return Err(Failure::Malformed);
            }
        }
    }
    serde_json::from_value(raw).map_err(|_| Failure::Malformed)
}

fn route(raw: Value) -> Read<TopicRouteData> {
    for broker in raw["brokerDatas"].as_array().ok_or(Failure::Malformed)? {
        check_ids(broker)?;
    }
    serde_json::from_value(raw).map_err(|_| Failure::Malformed)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_members_keys_and_id_aliases_are_rejected_before_conversion() {
        let repeated = br#"{"brokerAddrs":{0:"alpha",0:"beta"}}"#;
        assert!(unique_json(repeated).is_err());
        let alias = serde_json::json!({"brokerAddrs":{"0":"alpha","00":"alpha"}});
        assert!(check_ids(&alias).is_err());
        let repeated = serde_json::json!({"brokerAddrTable":{},"clusterAddrTable":{"east":["b00","b00"]}});
        assert!(cluster(repeated).is_err());
    }
}
