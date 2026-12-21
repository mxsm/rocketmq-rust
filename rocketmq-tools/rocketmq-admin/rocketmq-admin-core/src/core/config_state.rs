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

//! Logical configuration state queries and pinned read-only observations.

use std::collections::{BTreeMap, BTreeSet};

use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;
use serde::Deserialize;
use serde::Serialize;

use crate::core::consumer::{is_protected_consumer_group, GroupConfigTables};
use crate::core::error::required;
use crate::core::query::AdminQueryResult;
use crate::core::supervised_mutation::{
    BrokerMutationConfigState, RequestModeValue, SubscriptionGroupReplacement, TopicReplacement,
};
use crate::core::AdminError;
use crate::core::AdminFuture;
use crate::core::AdminResult;

/// Maximum logical Broker targets accepted by one configuration state query.
pub const MAX_CONFIG_STATE_BROKERS: usize = 64;

/// Object inspected on one selected master. The endpoint comes from the caller's
/// validated inventory and is never part of the object identity.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConditionalObject {
    Topic(String),
    Group(String),
    Broker,
    RequestMode { topic: String, group: String },
}

impl ConditionalObject {
    /// Validate business object names before discovery or any Broker reads.
    ///
    /// # Errors
    /// Returns an invalid argument for reserved or malformed topic and group names.
    pub fn validate(&self) -> AdminResult<()> {
        let check_topic = |topic: &str| {
            if TopicValidator::validate_topic(topic).valid() && !TopicValidator::is_system_topic(topic) {
                Ok(())
            } else {
                Err(AdminError::invalid_argument(
                    "topic",
                    "expected a non-system Topic name",
                ))
            }
        };
        let check_group = |group: &str| {
            if validate_subscription_group_name(group).is_ok() && !is_protected_consumer_group(group) {
                Ok(())
            } else {
                Err(AdminError::invalid_argument(
                    "group",
                    "expected a non-system consumer group",
                ))
            }
        };
        match self {
            Self::Topic(topic) => check_topic(topic),
            Self::Group(group) => check_group(group),
            Self::Broker => Ok(()),
            Self::RequestMode { topic, group } => {
                check_topic(topic)?;
                check_group(group)
            }
        }
    }
}

/// Allowlisted state observed on one master. Versions are opaque observations,
/// never authorization to execute a change. Arbitrary attributes stay local to
/// the adapter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ConditionalState {
    /// The Broker explicitly rejected a required read as unsupported.
    Unsupported,
    /// The current topic type cannot be represented by a conditional replacement.
    UnsupportedTopicType,
    /// Static queue mappings require the separate static-topic workflow.
    StaticTopic,
    /// The Broker explicitly reported that this topic or group does not exist.
    Absent,
    Topic {
        version: u64,
        config: TopicReplacement,
    },
    Group {
        version: u64,
        config: SubscriptionGroupReplacement,
    },
    Broker(BrokerMutationConfigState),
    /// An unconfigured request mode is distinct from an explicit PULL mode.
    RequestMode(Option<RequestModeValue>),
}

/// Conditional state and optional consumer-group key names from the same
/// observation. Attribute values and raw configuration never enter this type.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ConditionalReview {
    pub state: ConditionalState,
    /// Sorted, unique, bounded identifiers. Empty for other objects, adapters
    /// without this metadata and groups without eligible keys.
    pub group_attribute_keys: Vec<String>,
}

impl ConditionalReview {
    /// Maximum number of eligible names retained per Broker.
    pub const MAX_GROUP_ATTRIBUTE_KEYS: usize = 128;

    pub(crate) fn state_only(state: ConditionalState) -> Self {
        Self {
            state,
            group_attribute_keys: Vec::new(),
        }
    }

    /// Use the same narrow name policy for observation and local readback.
    /// Never call this with an attribute value.
    pub fn accepts_group_attribute_key(key: &str) -> bool {
        if !(1..=128).contains(&key.len()) || !key.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b)) {
            return false;
        }
        let normalized = key
            .bytes()
            .filter(u8::is_ascii_alphanumeric)
            .map(|b| char::from(b.to_ascii_lowercase()))
            .collect::<String>();
        !normalized.is_empty()
            && ![
                "secret",
                "password",
                "passwd",
                "pwd",
                "credential",
                "token",
                "accesskey",
                "privatekey",
                "apikey",
                "certificate",
                "keystore",
                "truststore",
                "tls",
                "ssl",
                "authorization",
                "bearer",
                "aclkey",
                "messagebody",
            ]
            .iter()
            .any(|part| normalized.contains(part))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicConfigStateRequest {
    pub cluster: String,
    pub topic: String,
    pub broker_names: Vec<String>,
}

impl TopicConfigStateRequest {
    pub fn try_new<Names, Name>(
        cluster: impl Into<String>,
        topic: impl Into<String>,
        broker_names: Names,
    ) -> AdminResult<Self>
    where
        Names: IntoIterator<Item = Name>,
        Name: Into<String>,
    {
        Ok(Self {
            cluster: required("cluster", cluster)?,
            topic: required("topic", topic)?,
            broker_names: canonical_broker_names(broker_names)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicConfigStateRow {
    pub broker_name: String,
    pub version: u64,
    pub read_queue_nums: u32,
    pub write_queue_nums: u32,
    pub order: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicConfigStateResult {
    pub topic: String,
    pub states: Vec<TopicConfigStateRow>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupConfigStateRequest {
    pub cluster: String,
    pub group: String,
    pub broker_names: Vec<String>,
}

impl ConsumerGroupConfigStateRequest {
    pub fn try_new<Names, Name>(
        cluster: impl Into<String>,
        group: impl Into<String>,
        broker_names: Names,
    ) -> AdminResult<Self>
    where
        Names: IntoIterator<Item = Name>,
        Name: Into<String>,
    {
        Ok(Self {
            cluster: required("cluster", cluster)?,
            group: required("group", group)?,
            broker_names: canonical_broker_names(broker_names)?,
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupConfigStateRow {
    pub broker_name: String,
    pub version: u64,
    pub retry_max_times: u32,
    pub retry_queue_nums: u32,
    pub consume_timeout_minutes: u32,
    pub consume_enable: bool,
    pub consume_from_min_enable: bool,
    pub consume_broadcast_enable: bool,
    pub consume_message_orderly: bool,
    pub broker_id: u64,
    pub which_broker_when_consume_slowly: u64,
    pub notify_consumer_ids_changed_enable: bool,
    pub group_sys_flag: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConsumerGroupConfigStateResult {
    pub group: String,
    pub states: Vec<ConsumerGroupConfigStateRow>,
}

/// Read-only logical configuration state queries. Version values are opaque
/// CAS observations and do not confer mutation capability.
pub trait ConfigStateQueryAdmin: Send {
    /// Query one master from a validated inventory without route rediscovery.
    /// A read-only capability check precedes single-topic and single-group reads.
    ///
    /// # Errors
    /// Returns an error for invalid input, unavailable or inconsistent evidence,
    /// or an adapter lacking this query. Only explicit protocol responses establish
    /// unsupported operations or absence.
    fn query_conditional_state_at<'a>(
        &'a mut self,
        _endpoint: &'a str,
        _object: &'a ConditionalObject,
    ) -> AdminFuture<'a, ConditionalState> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "query_conditional_state_at",
                "conditional state is unavailable on this adapter",
            ))
        })
    }

    /// Read state with optional group attribute names, without a second
    /// observation. Existing adapters return only the state by default.
    ///
    /// # Errors
    /// Propagates errors from [Self::query_conditional_state_at].
    fn query_conditional_review_at<'a>(
        &'a mut self,
        endpoint: &'a str,
        object: &'a ConditionalObject,
    ) -> AdminFuture<'a, ConditionalReview> {
        Box::pin(async move {
            self.query_conditional_state_at(endpoint, object)
                .await
                .map(ConditionalReview::state_only)
        })
    }

    fn query_topic_config_state<'a>(
        &'a mut self,
        request: &'a TopicConfigStateRequest,
    ) -> AdminFuture<'a, AdminQueryResult<TopicConfigStateResult>>;

    fn query_consumer_group_config_state<'a>(
        &'a mut self,
        request: &'a ConsumerGroupConfigStateRequest,
    ) -> AdminFuture<'a, AdminQueryResult<ConsumerGroupConfigStateResult>>;

    /// Read each pinned master's complete group table with one request (201).
    /// A single-group query may create a missing group on some Brokers.
    fn get_all_subscription_group<'a>(
        &'a mut self,
        _masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<GroupConfigTables>> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "get_all_subscription_group",
                "group configuration tables are unavailable on this adapter",
            ))
        })
    }
}

fn canonical_broker_names<Names, Name>(broker_names: Names) -> AdminResult<Vec<String>>
where
    Names: IntoIterator<Item = Name>,
    Name: Into<String>,
{
    let names = broker_names
        .into_iter()
        .map(Into::into)
        .map(|name: String| name.trim().to_string())
        .map(|name| {
            if name.is_empty()
                || name.len() > 128
                || !name.is_ascii()
                || !name
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.'))
            {
                Err(AdminError::invalid_argument(
                    "broker_names",
                    "must contain only bounded logical Broker names",
                ))
            } else {
                Ok(name)
            }
        })
        .collect::<AdminResult<BTreeSet<_>>>()?;
    if names.is_empty() {
        return Err(AdminError::invalid_argument("broker_names", "must not be empty"));
    }
    if names.len() > MAX_CONFIG_STATE_BROKERS {
        return Err(AdminError::invalid_argument(
            "broker_names",
            format!("must contain at most {MAX_CONFIG_STATE_BROKERS} unique names"),
        ));
    }
    Ok(names.into_iter().collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn conditional_objects_reject_reserved_or_invalid_names_before_reading() {
        for object in [
            ConditionalObject::Topic("rmq_sys_reserved".into()),
            ConditionalObject::Group("%SYS%reserved".into()),
            ConditionalObject::RequestMode {
                topic: "bad/topic".into(),
                group: "billing".into(),
            },
            ConditionalObject::RequestMode {
                topic: "orders".into(),
                group: "invalid group".into(),
            },
        ] {
            assert!(object.validate().is_err());
        }
        ConditionalObject::RequestMode {
            topic: "orders".into(),
            group: "billing".into(),
        }
        .validate()
        .unwrap();
    }

    #[test]
    fn requests_normalize_sort_deduplicate_and_bound_broker_names() {
        let topic = TopicConfigStateRequest::try_new(" cluster-a ", " orders ", [" broker-b ", "broker-a", "broker-b"])
            .unwrap();
        assert_eq!(topic.cluster, "cluster-a");
        assert_eq!(topic.topic, "orders");
        assert_eq!(topic.broker_names, ["broker-a", "broker-b"]);

        let group = ConsumerGroupConfigStateRequest::try_new("cluster-a", "group-a", ["broker-a"]).unwrap();
        assert_eq!(group.group, "group-a");
        assert!(TopicConfigStateRequest::try_new("cluster-a", "orders", Vec::<String>::new()).is_err());
        assert!(ConsumerGroupConfigStateRequest::try_new("cluster-a", "group-a", ["127.0.0.1:10911"]).is_err());
        assert!(TopicConfigStateRequest::try_new(
            "cluster-a",
            "orders",
            (0..=MAX_CONFIG_STATE_BROKERS).map(|index| format!("broker-{index}")),
        )
        .is_err());
    }
}
