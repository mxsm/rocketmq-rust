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

//! Bounded consumer evidence using only the caller's exact masters.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_client_rust::{ConsumerConnectionRead, DefaultMQAdminExt, MQAdminConsumerObservationReadExt};
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::{project, ConsumerRuntimeSource};
use crate::core::broker::validate_pinned_masters;
use crate::core::client_connection::{PinnedConsumerConnections, QueryConsumerConnectionsRequest};
use crate::core::consumer_runtime::{
    ConsumerClientRuntime, QueryConsumerClientRuntimeRequest, MAX_CONSUMER_CLIENT_TOPICS,
};
use crate::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};
use crate::core::{AdminError, AdminResult};
use crate::read_client_adapter::pinned::collect;
use crate::topic_observation::source_failure;
use crate::IntoCanonicalError;

const SOURCE: AdminQuerySource = AdminQuerySource::ConsumerConnection;

#[derive(Default)]
struct Observed {
    ids: BTreeSet<String>,
    topics: BTreeSet<String>,
    truncated: bool,
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(|c| c.is_whitespace() || c.is_control())
}

fn observe(broker: &str, reply: ConsumerConnectionRead, limit: usize) -> Result<Observed, AdminSourceFailure> {
    let ConsumerConnectionRead::Online(connection) = reply else {
        return Ok(Observed::default());
    };
    let invalid = || AdminSourceFailure::new(SOURCE, AdminQueryFailureCode::InvalidResponse, false, broker);
    let mut result = Observed::default();
    for client in connection.get_connection_set() {
        let id = client.get_client_id();
        if !valid_id(id.as_str()) {
            return Err(invalid());
        }
        result.ids.insert(id.to_string());
        if result.ids.len() > limit {
            result.ids.pop_last();
            result.truncated = true;
        }
    }
    for (topic, subscription) in connection.get_subscription_table() {
        if topic != &subscription.topic || !TopicValidator::validate_topic(topic.as_str()).valid() {
            return Err(invalid());
        }
        result.topics.insert(topic.to_string());
        if result.topics.len() > MAX_CONSUMER_CLIENT_TOPICS {
            result.topics.pop_last();
            result.truncated = true;
        }
    }
    Ok(result)
}

fn merge(rows: BTreeMap<String, Observed>, limit: usize) -> PinnedConsumerConnections {
    let mut result = PinnedConsumerConnections::default();
    for (broker, observed) in rows {
        result.truncated |= observed.truncated;
        for id in observed.ids {
            result.brokers_by_client.entry(id).or_default().insert(broker.clone());
            if result.brokers_by_client.len() > limit {
                result.brokers_by_client.pop_last();
                result.truncated = true;
            }
        }
        result.subscriptions.extend(observed.topics);
        while result.subscriptions.len() > MAX_CONSUMER_CLIENT_TOPICS {
            result.subscriptions.pop_last();
            result.truncated = true;
        }
    }
    result
}

pub(crate) async fn connections(
    client: &DefaultMQAdminExt,
    request: &QueryConsumerConnectionsRequest,
    masters: &BTreeMap<String, String>,
) -> AdminResult<AdminQueryResult<PinnedConsumerConnections>> {
    let limit = request.max_connections;
    QueryConsumerConnectionsRequest::try_new(&request.cluster, &request.consumer_group, limit)?;
    validate_subscription_group_name(&request.consumer_group)
        .map_err(|error| AdminError::invalid_argument_source("consumer_group", error))?;
    let selected;
    let masters = if let Some(name) = &request.broker_name {
        validate_pinned_masters(masters)?;
        let endpoint = masters.get(name).ok_or_else(|| AdminError::broker_not_found(name))?;
        selected = BTreeMap::from([(name.clone(), endpoint.clone())]);
        &selected
    } else {
        masters
    };
    let observations = collect(client, masters, |client, broker, endpoint| async move {
        let reply = client
            .consumer_connection_at(endpoint, request.consumer_group.as_str().into())
            .await
            .map_err(|error| source_failure(SOURCE, &broker, &error.into_canonical_error()))?;
        observe(&broker, reply, limit)
    })
    .await?;
    let mut result = observations.map(|rows| merge(rows, limit));
    result.partial |= result.data.truncated;
    Ok(result)
}

pub(crate) async fn runtime(
    client: &DefaultMQAdminExt,
    request: &QueryConsumerClientRuntimeRequest,
    masters: &BTreeMap<String, String>,
) -> AdminResult<ConsumerClientRuntime> {
    validate_pinned_masters(masters)?;
    if client.client_config().is_vip_channel_enabled() {
        return Err(AdminError::invalid_argument(
            "vip_channel_enabled",
            "Client reports require an exact target",
        ));
    }
    validate_subscription_group_name(&request.consumer_group)
        .map_err(|error| AdminError::invalid_argument_source("consumer_group", error))?;
    if request.cluster.trim().is_empty() || !valid_id(&request.client_id) {
        return Err(AdminError::invalid_argument(
            "request",
            "Invalid consumer runtime request",
        ));
    }
    let endpoint = masters
        .get(&request.broker_name)
        .ok_or_else(|| AdminError::broker_not_found(&request.broker_name))?;
    let report = client
        .running_info(endpoint.as_str().into(), &request.consumer_group, &request.client_id)
        .await
        .map_err(|error| AdminError::operation_failed_with_source("get_consumer_running_info", error))?;
    project(report)
}

#[cfg(test)]
mod tests {
    use rocketmq_protocol::protocol::body::connection::Connection;
    use rocketmq_protocol::protocol::body::consumer_connection::ConsumerConnection;
    use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;

    use super::*;

    fn online(id: &str) -> ConsumerConnectionRead {
        let mut reply = ConsumerConnection::new();
        let mut connection = Connection::new();
        connection.set_client_id(id.into());
        connection.set_client_addr("private:1234".into());
        reply.insert_connection(connection);
        reply.get_subscription_table_mut().insert(
            "Orders".into(),
            SubscriptionData {
                topic: "Orders".into(),
                sub_string: "private".into(),
                ..Default::default()
            },
        );
        ConsumerConnectionRead::Online(reply)
    }

    #[test]
    fn joins_clients_across_brokers_without_addresses_or_subscription_expressions() {
        let first = observe("a", online("client@1"), 2).unwrap();
        let second = observe("b", online("client@1"), 2).unwrap();
        let joined = merge(BTreeMap::from([("a".into(), first), ("b".into(), second)]), 2);
        assert!(!joined.truncated);
        assert_eq!(
            joined.brokers_by_client["client@1"],
            BTreeSet::from(["a".into(), "b".into()])
        );
        assert_eq!(joined.subscriptions, BTreeSet::from(["Orders".into()]));
        assert!(!serde_json::to_string(&joined).unwrap().contains("private"));
    }

    #[test]
    fn invalid_ids_do_not_count_as_offline_and_the_limit_applies_after_merging() {
        assert!(observe("a", online(""), 1).is_err());
        let offline = observe("a", ConsumerConnectionRead::Offline, 1).unwrap();
        assert!(offline.ids.is_empty());
        let first = observe("a", online("c2"), 1).unwrap();
        let second = observe("b", online("c1"), 1).unwrap();
        let joined = merge(BTreeMap::from([("a".into(), first), ("b".into(), second)]), 1);
        assert!(joined.truncated);
        assert_eq!(
            joined.brokers_by_client.keys().map(String::as_str).collect::<Vec<_>>(),
            ["c1"]
        );
    }
}
