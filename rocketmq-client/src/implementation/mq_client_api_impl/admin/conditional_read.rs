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

//! Exact Broker reads for a reviewed change. Legacy config queries can
//! supply defaults when a peer omits a field or version. Here those defaults
//! would turn unknown state into a precondition, so require wire evidence.

use super::*;
use crate::admin::{SubscriptionGroupConfigVersioned, TopicConfigVersioned};
use rocketmq_protocol::protocol::body::supervised_mutation::{
    BrokerMutationConfigState, GetMessageRequestModeRequestBody, MessageRequestModeStateBody,
};
use rocketmq_protocol::protocol::header::get_subscription_group_config_request_header::GetSubscriptionGroupConfigRequestHeader;
use serde::de::IgnoredAny;

const OPERATION: &str = "read_conditional_state";
// Configs may include custom attributes and subscription lists. Broker
// settings and request modes are small, fixed-shape records.
const MAX_CONFIG_BYTES: usize = 1024 * 1024;
const MAX_STATE_BYTES: usize = 4096;

impl MQClientAPIImpl {
    pub(crate) async fn read_conditional_broker(
        &self,
        endpoint: &CheetahString,
        timeout: u64,
    ) -> ClientResult<BrokerMutationConfigState> {
        let request = self.create_remoting_command(RequestCode::GetBrokerMutationConfig);
        let response = self.conditional_read(endpoint, request, timeout).await?;
        broker_state(&response)
    }

    pub(crate) async fn read_conditional_topic(
        &self,
        endpoint: &CheetahString,
        topic: &str,
        timeout: u64,
    ) -> ClientResult<Option<TopicConfigVersioned>> {
        // The Broker rejects conditional replacement of static topics. Ask
        // for mapping detail on the same read, otherwise it is always omitted.
        let mut header = GetTopicConfigRequestHeader {
            topic: topic.into(),
            topic_request_header: None,
        };
        rocketmq_protocol::protocol::header::message_operation_header::TopicRequestHeaderTrait::set_lo(
            &mut header,
            Some(true),
        );
        let request = self.create_request_command(RequestCode::GetTopicConfig, header);
        let response = self.conditional_read(endpoint, request, timeout).await?;
        topic_state(&response, topic)
    }

    pub(crate) async fn read_conditional_group(
        &self,
        endpoint: &CheetahString,
        group: &str,
        timeout: u64,
    ) -> ClientResult<SubscriptionGroupConfigVersioned> {
        let request = self.create_request_command(
            RequestCode::GetSubscriptionGroupConfig,
            GetSubscriptionGroupConfigRequestHeader {
                group: group.into(),
                rpc_request_header: None,
            },
        );
        let response = self.conditional_read(endpoint, request, timeout).await?;
        group_state(&response, group)
    }

    pub(crate) async fn read_conditional_mode(
        &self,
        endpoint: &CheetahString,
        topic: &str,
        group: &str,
        timeout: u64,
    ) -> ClientResult<MessageRequestModeStateBody> {
        let body = GetMessageRequestModeRequestBody {
            topic: topic.to_owned(),
            consumer_group: group.to_owned(),
        };
        let request = self.create_request(RequestCode::GetMessageRequestMode, body.encode()?);
        let response = self.conditional_read(endpoint, request, timeout).await?;
        mode_state(&response)
    }

    async fn conditional_read(
        &self,
        endpoint: &CheetahString,
        request: RemotingCommand,
        timeout: u64,
    ) -> ClientResult<RemotingCommand> {
        match self.invoke_admin_request(endpoint, request, timeout).await {
            Ok(OutboundRequestResult::Response(response)) => Ok(response),
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                Err(admin_request_error(OPERATION, RetryInput::Rejected(rejection)))
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                Err(admin_request_error(OPERATION, RetryInput::Contract(contract)))
            }
            Err(error) => Err(ClientError::from_shared(error.into_shared_error())),
        }
    }
}

fn invalid_state() -> ClientError {
    ClientError::response_process_failed(OPERATION, "incomplete or invalid conditional state")
}

fn state_body(response: &RemotingCommand, limit: usize) -> ClientResult<&[u8]> {
    if response.code() != ResponseCode::Success as i32 {
        // Retain explicit unsupported, denied and absent codes, never a peer's remark.
        return Err(ClientError::broker_operation_failed(OPERATION, response.code(), ""));
    }
    let body = response.body().ok_or_else(invalid_state)?;
    if body.len() > limit || body.iter().find(|b| !b.is_ascii_whitespace()) != Some(&b'{') {
        return Err(invalid_state());
    }
    Ok(body)
}

fn decode<T: DeserializeOwned>(body: &[u8]) -> ClientResult<T> {
    // Deserialization diagnostics can contain arbitrary configuration values.
    serde_json::from_slice(body).map_err(|_| invalid_state())
}

fn broker_state(response: &RemotingCommand) -> ClientResult<BrokerMutationConfigState> {
    let state: BrokerMutationConfigState = decode(state_body(response, MAX_STATE_BYTES)?)?;
    if state.generation == 0 {
        return Err(invalid_state());
    }
    Ok(state)
}

fn version(response: &RemotingCommand, field: &str) -> ClientResult<u64> {
    // An explicit 0 is a valid table version. The compatibility header
    // decoder also returns 0 for a missing field, so inspect it directly.
    response
        .ext_field(field)
        .filter(|value| value.bytes().all(|byte| byte.is_ascii_digit()))
        .and_then(|value| value.parse().ok())
        .ok_or_else(invalid_state)
}

fn topic_state(response: &RemotingCommand, topic: &str) -> ClientResult<Option<TopicConfigVersioned>> {
    let body = state_body(response, MAX_CONFIG_BYTES)?;
    let version = version(response, "topicVersion")?;
    let config: TopicConfig = decode(body)?;
    if config.topic_name.as_deref() != Some(topic) {
        return Err(invalid_state());
    }
    // A map alone silently takes the last duplicate message.type. A named
    // field rejects conflicting evidence, including escaped duplicate keys.
    #[derive(serde::Deserialize)]
    struct Attributes {
        #[serde(rename = "message.type")]
        _message_type: Option<IgnoredAny>,
    }
    #[derive(serde::Deserialize)]
    struct Topic {
        #[serde(rename = "attributes")]
        _attributes: Attributes,
        #[serde(rename = "mappingDetail")]
        mapping: Option<IgnoredAny>,
    }
    let state = decode::<Topic>(body)?;
    Ok(state
        .mapping
        .is_none()
        .then_some(TopicConfigVersioned { version, config }))
}

fn group_state(response: &RemotingCommand, group: &str) -> ClientResult<SubscriptionGroupConfigVersioned> {
    let body = state_body(response, MAX_CONFIG_BYTES)?;
    let version = version(response, "subscriptionGroupVersion")?;
    // SubscriptionGroupConfig intentionally defaults missing fields for legacy
    // reads. Require just the fields subject to conditional replacement here.
    const REQUIRED: [&str; 11] = [
        "consumeEnable",
        "consumeFromMinEnable",
        "consumeBroadcastEnable",
        "consumeMessageOrderly",
        "retryQueueNums",
        "retryMaxTimes",
        "brokerId",
        "whichBrokerWhenConsumeSlowly",
        "notifyConsumerIdsChangedEnable",
        "groupSysFlag",
        "consumeTimeoutMinute",
    ];
    let fields: HashMap<String, IgnoredAny> = decode(body)?;
    let config: SubscriptionGroupConfig = decode(body)?;
    if config.group_name().as_str() != group || REQUIRED.iter().any(|field| !fields.contains_key(*field)) {
        return Err(invalid_state());
    }
    Ok(SubscriptionGroupConfigVersioned { version, config })
}

fn mode_state(response: &RemotingCommand) -> ClientResult<MessageRequestModeStateBody> {
    let body = state_body(response, MAX_STATE_BYTES)?;
    // Serde permits a missing Option and sequence representations of structs.
    // The Broker sends an explicit null or a named mode object.
    let fields: HashMap<String, Option<HashMap<String, IgnoredAny>>> = decode(body)?;
    let state: MessageRequestModeStateBody = decode(body)?;
    if !fields.contains_key("current")
        || state
            .current
            .as_ref()
            .is_some_and(|value| !matches!(value.mode.as_str(), "PULL" | "POP") || value.pop_share_queue_num < 0)
    {
        return Err(invalid_state());
    }
    Ok(state)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn success(body: impl Into<bytes::Bytes>) -> RemotingCommand {
        RemotingCommand::create_success_response_command().set_body(body)
    }

    #[test]
    fn peer_codes_survive_without_remarks_or_error_bodies() {
        for code in [
            ResponseCode::RequestCodeNotSupported,
            ResponseCode::NoPermission,
            ResponseCode::TopicNotExist,
            ResponseCode::SubscriptionGroupNotExist,
        ] {
            let response = RemotingCommand::create_response_command_with_code_remark(code, "private-remark")
                .set_body("private-body");
            for error in [
                broker_state(&response).unwrap_err(),
                topic_state(&response, "Orders").unwrap_err(),
                group_state(&response, "workers").unwrap_err(),
                mode_state(&response).unwrap_err(),
            ] {
                assert_eq!(error.broker_response_code(), Some(code as i32));
                assert!(!format!("{error:?} {error}").contains("private-"));
            }
        }
    }

    #[test]
    fn broker_state_requires_a_positive_generation_and_complete_bounded_reply() {
        let mut state = BrokerMutationConfigState {
            generation: 7,
            auto_create_topic_enable: true,
            auto_create_subscription_group: false,
            broker_permission: 6,
            default_topic_queue_nums: 8,
            message_index_enable: true,
            trace_topic_enable: false,
        };
        let mut bytes = state.encode().unwrap();
        assert_eq!(broker_state(&success(bytes.clone())).unwrap(), state);
        bytes.resize(MAX_STATE_BYTES + 1, b' ');
        assert!(broker_state(&success(bytes)).is_err());
        state.generation = 0;
        assert!(broker_state(&success(state.encode().unwrap())).is_err());
        assert!(broker_state(&success(r#"{"generation":1}"#)).is_err());
    }

    #[test]
    fn explicit_zero_topic_version_requires_matching_identity_and_unambiguous_message_type() {
        let topic = TopicConfig::with_queues("Orders", 2, 3);
        let body = TopicConfigAndQueueMapping::new(topic.clone(), None)
            .serialize_json()
            .unwrap();
        let mut reply = success(body.clone());
        assert!(topic_state(&reply, "Orders").is_err());
        reply.add_ext_field("topicVersion", "0");
        let snapshot = topic_state(&reply, "Orders").unwrap().unwrap();
        assert_eq!(snapshot.version, 0);
        assert_eq!(snapshot.config, topic);
        assert!(topic_state(&reply, "Other").is_err());
        let duplicate = body.replace("{}", r#"{"message.type":"LITE","message.type":"NORMAL"}"#);
        assert!(topic_state(&reply.set_body(duplicate), "Orders").is_err());
    }

    #[test]
    fn group_fields_cannot_be_supplied_by_compatibility_defaults() {
        let config = SubscriptionGroupConfig::new("workers".into());
        let mut reply = success(config.encode().unwrap());
        assert!(group_state(&reply, "workers").is_err());
        reply.add_ext_field("subscriptionGroupVersion", "0");
        assert_eq!(group_state(&reply, "workers").unwrap().version, 0);
        assert!(group_state(&reply, "other").is_err());
        let mut incomplete = serde_json::to_value(config).unwrap();
        incomplete.as_object_mut().unwrap().remove("consumeEnable").unwrap();
        assert!(group_state(&reply.set_body(incomplete.encode().unwrap()), "workers").is_err());
    }

    #[test]
    fn only_explicit_null_means_absent_mode() {
        assert!(mode_state(&success(r#"{"current":null}"#)).unwrap().current.is_none());
        let reply = success(r#"{"current":{"mode":"POP","popShareQueueNum":2}}"#);
        assert_eq!(mode_state(&reply).unwrap().current.unwrap().pop_share_queue_num, 2);
        for invalid in [
            "{}",
            "[null]",
            r#"{"current":null,"current":null}"#,
            r#"{"current":["POP",1]}"#,
            r#"{"current":{"mode":"UNKNOWN","popShareQueueNum":0}}"#,
            r#"{"current":{"mode":"PULL","popShareQueueNum":-1}}"#,
        ] {
            assert!(mode_state(&success(invalid)).is_err());
        }
    }
}
