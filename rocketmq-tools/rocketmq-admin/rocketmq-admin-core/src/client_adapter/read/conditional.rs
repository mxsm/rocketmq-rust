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

//! Read the state needed for a review without obtaining mutation capabilities.

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientError, DefaultMQAdminExt, SubscriptionGroupConfigVersioned, TopicConfigVersioned};
use rocketmq_model::topic::TopicMessageType as ModelMessageType;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::supervised_mutation::{
    BrokerMutationConfigState as BrokerSnapshot, SupervisedMessageRequestMode,
};

use super::{pinned, promote_to_admin_error};
use crate::core::broker::is_valid_remoting_endpoint;
use crate::core::config_state::{ConditionalObject, ConditionalReview, ConditionalState};
use crate::core::supervised_mutation::{
    BrokerMutationConfigState, RequestMode, RequestModeValue, SubscriptionGroupReplacement, TopicMessageType,
    TopicReplacement,
};
use crate::core::{AdminError, AdminResult};

const OPERATION: &str = "query_conditional_state_at";

pub(super) async fn read(
    client: &DefaultMQAdminExt,
    endpoint: &str,
    object: &ConditionalObject,
) -> AdminResult<ConditionalReview> {
    object.validate()?;
    if !is_valid_remoting_endpoint(endpoint) || client.client_config().is_vip_channel_enabled() {
        return Err(AdminError::invalid_argument(
            "endpoint",
            "expected an exact Broker endpoint",
        ));
    }
    let endpoint = CheetahString::from(endpoint);
    // Topic and group reads require a Rust capability probe. The client
    // performs it for groups to protect direct SDK callers of request 352.
    // A successful 403 already verifies both the peer and group existence.
    let state = match object {
        ConditionalObject::Broker => match client.conditional_broker_config_at(&endpoint).await {
            Ok(snapshot) => broker_state(snapshot),
            Err(error) => failure(error, None),
        },
        ConditionalObject::Topic(name) => {
            if let Err(error) = client.conditional_broker_config_at(&endpoint).await {
                return failure(error, None).map(ConditionalReview::state_only);
            }
            read_topic(client, &endpoint, name).await
        }
        ConditionalObject::Group(name) => match client.conditional_group_config_at(&endpoint, name).await {
            Ok(snapshot) => return group_state(name, snapshot),
            Err(error) => failure(error, Some(ResponseCode::SubscriptionGroupNotExist)),
        },
        ConditionalObject::RequestMode { topic, group } => {
            let mode = match client.conditional_request_mode_at(&endpoint, topic, group).await {
                Ok(snapshot) => snapshot.current.map(mode_value).transpose()?,
                Err(error) => return failure(error, None).map(ConditionalReview::state_only),
            };
            // The supervised preflight also rejects unsupported topic types.
            match read_topic(client, &endpoint, topic).await? {
                ConditionalState::Topic { .. } => Ok(ConditionalState::RequestMode(mode)),
                blocked => Ok(blocked),
            }
        }
    }?;
    Ok(ConditionalReview::state_only(state))
}

async fn read_topic(client: &DefaultMQAdminExt, endpoint: &CheetahString, name: &str) -> AdminResult<ConditionalState> {
    match client.conditional_topic_config_at(endpoint, name).await {
        Ok(Some(snapshot)) => topic_state(name, snapshot),
        Ok(None) => Ok(ConditionalState::StaticTopic),
        Err(error) => failure(error, Some(ResponseCode::TopicNotExist)),
    }
}

fn invalid() -> AdminError {
    AdminError::operation_failed(OPERATION, "invalid conditional state response")
}

// A missing object and a missing operation have different implications for
// review. A remark, timeout, or authorization failure proves neither.
fn failure(error: ClientError, absent: Option<ResponseCode>) -> AdminResult<ConditionalState> {
    let code = pinned::response_code(&error);
    if error.is(&rocketmq_error::AUTH_PERMISSION_DENIED) || code == Some(ResponseCode::NoPermission.to_i32()) {
        return Err(AdminError::from_error(
            OPERATION,
            rocketmq_error::Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED),
        ));
    }
    if code == Some(ResponseCode::RequestCodeNotSupported.to_i32()) {
        return Ok(ConditionalState::Unsupported);
    }
    if absent.is_some_and(|expected| code == Some(expected.to_i32())) {
        return Ok(ConditionalState::Absent);
    }
    Err(promote_to_admin_error(OPERATION, error))
}

fn broker_state(snapshot: BrokerSnapshot) -> AdminResult<ConditionalState> {
    if snapshot.generation == 0
        || !(2..=7).contains(&snapshot.broker_permission)
        || !(1..=128).contains(&snapshot.default_topic_queue_nums)
    {
        return Err(invalid());
    }
    Ok(ConditionalState::Broker(BrokerMutationConfigState {
        generation: snapshot.generation,
        auto_create_topic_enable: snapshot.auto_create_topic_enable,
        auto_create_subscription_group: snapshot.auto_create_subscription_group,
        broker_permission: snapshot.broker_permission,
        default_topic_queue_nums: snapshot.default_topic_queue_nums,
        message_index_enable: snapshot.message_index_enable,
        trace_topic_enable: snapshot.trace_topic_enable,
    }))
}

fn topic_state(name: &str, snapshot: TopicConfigVersioned) -> AdminResult<ConditionalState> {
    let config = snapshot.config;
    if config.topic_name.as_deref() != Some(name)
        || !(1..=128).contains(&config.read_queue_nums)
        || !(1..=128).contains(&config.write_queue_nums)
        || !(2..=7).contains(&config.perm)
    {
        return Err(invalid());
    }
    let kind = config.get_topic_message_type();
    // The model treats unknown names as UNSPECIFIED. Avoid rewriting an
    // unrecognized type as if it had been explicitly configured that way.
    if config
        .attributes
        .get("message.type")
        .is_some_and(|value| !value.eq_ignore_ascii_case(kind.as_str()))
    {
        return Ok(ConditionalState::UnsupportedTopicType);
    }
    let message_type = match kind {
        ModelMessageType::Normal => TopicMessageType::Normal,
        ModelMessageType::Fifo => TopicMessageType::Fifo,
        ModelMessageType::Delay => TopicMessageType::Delay,
        ModelMessageType::Transaction => TopicMessageType::Transaction,
        ModelMessageType::Unspecified => TopicMessageType::Unspecified,
        ModelMessageType::Priority | ModelMessageType::Lite | ModelMessageType::Mixed => {
            return Ok(ConditionalState::UnsupportedTopicType)
        }
    };
    Ok(ConditionalState::Topic {
        version: snapshot.version,
        config: TopicReplacement {
            read_queue_nums: config.read_queue_nums,
            write_queue_nums: config.write_queue_nums,
            perm: config.perm,
            order: config.order,
            message_type,
        },
    })
}

fn group_state(name: &str, snapshot: SubscriptionGroupConfigVersioned) -> AdminResult<ConditionalReview> {
    let config = snapshot.config;
    if config.group_name().as_str() != name
        || config.retry_queue_nums() < 0
        || config.retry_max_times() < -1
        || config.consume_timeout_minute() <= 0
    {
        return Err(invalid());
    }
    // Keep only the lexicographically first eligible names, independent of
    // HashMap iteration order. Never clone or inspect an attribute value.
    let mut keys = std::collections::BTreeSet::new();
    for name in config.attributes().keys() {
        if ConditionalReview::accepts_group_attribute_key(name.as_str()) {
            keys.insert(name.as_str());
            if keys.len() > ConditionalReview::MAX_GROUP_ATTRIBUTE_KEYS {
                keys.pop_last();
            }
        }
    }
    Ok(ConditionalReview {
        group_attribute_keys: keys.into_iter().map(str::to_owned).collect(),
        state: ConditionalState::Group {
            version: snapshot.version,
            config: SubscriptionGroupReplacement {
                consume_enable: config.consume_enable(),
                consume_from_min_enable: config.consume_from_min_enable(),
                consume_broadcast_enable: config.consume_broadcast_enable(),
                consume_message_orderly: config.consume_message_orderly(),
                retry_queue_nums: config.retry_queue_nums(),
                retry_max_times: config.retry_max_times(),
                broker_id: config.broker_id(),
                which_broker_when_consume_slowly: config.which_broker_when_consume_slowly(),
                notify_consumer_ids_changed_enable: config.notify_consumer_ids_changed_enable(),
                group_sys_flag: config.group_sys_flag(),
                consume_timeout_minute: config.consume_timeout_minute(),
            },
        },
    })
}

fn mode_value(current: SupervisedMessageRequestMode) -> AdminResult<RequestModeValue> {
    let mode = match current.mode.as_str() {
        "PULL" => RequestMode::Pull,
        "POP" => RequestMode::Pop,
        _ => return Err(invalid()),
    };
    if current.pop_share_queue_num < 0 {
        return Err(invalid());
    }
    Ok(RequestModeValue {
        mode,
        pop_share_queue_num: current.pop_share_queue_num,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use rocketmq_client_rust::MQClientException;
    use rocketmq_model::topic::TopicConfig;
    use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;

    use super::*;

    #[test]
    fn only_explicit_codes_prove_absence_or_unsupported_queries() {
        let error = |code: ResponseCode| {
            ClientError::from(MQClientException::new_with_code(
                code.to_i32(),
                "RequestCodeNotSupported 3 TopicNotExist",
            ))
        };
        for absent in [
            None,
            Some(ResponseCode::TopicNotExist),
            Some(ResponseCode::SubscriptionGroupNotExist),
        ] {
            assert_eq!(
                failure(error(ResponseCode::RequestCodeNotSupported), absent).unwrap(),
                ConditionalState::Unsupported,
            );
            assert!(failure(error(ResponseCode::SystemError), absent).is_err());
            assert_eq!(
                failure(error(ResponseCode::NoPermission), absent).unwrap_err().code(),
                rocketmq_error::AUTH_PERMISSION_DENIED.code(),
            );
            if let Some(code) = absent {
                assert_eq!(failure(error(code), absent).unwrap(), ConditionalState::Absent);
            }
        }
        assert!(failure(
            error(ResponseCode::TopicNotExist),
            Some(ResponseCode::SubscriptionGroupNotExist)
        )
        .is_err());
        assert!(failure(ClientError::not_started(), None).is_err());
    }

    #[test]
    fn topic_identity_and_unrepresentable_types_fail_closed() {
        let mut row = TopicConfigVersioned {
            version: 0,
            config: TopicConfig::new("orders"),
        };
        assert!(topic_state("other", row.clone()).is_err());
        for name in ["LITE", "mixed", "PRIORITY", "FUTURE_TYPE"] {
            row.config.attributes.insert("message.type".into(), name.into());
            assert_eq!(
                topic_state("orders", row.clone()).unwrap(),
                ConditionalState::UnsupportedTopicType
            );
        }
        row.config.attributes.insert("message.type".into(), "FIFO".into());
        assert!(matches!(
            topic_state("orders", row.clone()).unwrap(),
            ConditionalState::Topic {
                version: 0,
                config: TopicReplacement {
                    message_type: TopicMessageType::Fifo,
                    ..
                }
            }
        ));
        row.config.perm = 1;
        assert!(topic_state("orders", row).is_err());
    }

    #[test]
    fn group_state_preserves_signed_retry_values_and_excludes_arbitrary_attributes() {
        let mut config = SubscriptionGroupConfig::new("billing".into());
        config.set_retry_queue_nums(0);
        config.set_retry_max_times(-1);
        config.set_attributes(HashMap::from([("unrelated".into(), "omitted".into())]));
        let mut row = SubscriptionGroupConfigVersioned { version: 0, config };
        assert!(group_state("other", row.clone()).is_err());
        let observed = group_state("billing", row.clone()).unwrap();
        assert!(!format!("{observed:?}").contains("omitted"));
        assert_eq!(observed.group_attribute_keys, ["unrelated"]);
        assert!(matches!(
            observed.state,
            ConditionalState::Group {
                version: 0,
                config: SubscriptionGroupReplacement {
                    retry_queue_nums: 0,
                    retry_max_times: -1,
                    ..
                }
            }
        ));
        row.config.set_retry_max_times(-2);
        assert!(group_state("billing", row).is_err());
    }

    #[test]
    fn group_review_keeps_only_bounded_sorted_keys_from_the_validated_snapshot() {
        let mut config = SubscriptionGroupConfig::new("billing".into());
        let mut attributes = (0..130)
            .rev()
            .map(|index| (format!("team.x_{index:03}").into(), "private-value".into()))
            .collect::<HashMap<_, _>>();
        for name in [
            "",
            "-",
            "bad\nkey",
            "attr=body",
            "a/b",
            "access_key",
            "pass.word",
            "Acl-Key",
            "SSL.Certificate",
        ] {
            attributes.insert(name.into(), "private-value".into());
        }
        attributes.insert("a".repeat(129).into(), "private-value".into());
        config.set_attributes(attributes);
        let row = SubscriptionGroupConfigVersioned { version: 93, config };
        let review = group_state("billing", row).unwrap();
        assert_eq!(
            review.group_attribute_keys,
            (0..128).map(|index| format!("team.x_{index:03}")).collect::<Vec<_>>()
        );
        assert!(matches!(review.state, ConditionalState::Group { version: 93, .. }));
        assert!(!format!("{review:?}").contains("private-value"));
    }

    #[test]
    fn mode_rejects_unknown_values_and_negative_shares() {
        let mode = |name: &str, share| {
            mode_value(SupervisedMessageRequestMode {
                mode: name.into(),
                pop_share_queue_num: share,
            })
        };
        assert_eq!(mode("PULL", 0).unwrap().mode, RequestMode::Pull);
        assert_eq!(mode("POP", 2).unwrap().pop_share_queue_num, 2);
        assert!(mode("OTHER", 2).is_err());
        assert!(mode("POP", -1).is_err());
    }
}
