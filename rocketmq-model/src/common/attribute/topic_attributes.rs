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

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::OnceLock;

use cheetah_string::CheetahString;

use crate::common::attribute::bool_attribute::BooleanAttribute;
use crate::common::attribute::enum_attribute::EnumAttribute;
use crate::common::attribute::long_range_attribute::LongRangeAttribute;
use crate::common::attribute::topic_message_type::TopicMessageType;
use crate::common::attribute::Attribute;

/// Upload and retention behavior of a single topic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TieredTopicPolicy {
    #[default]
    Enabled,
    Retain,
    Delete,
}

/// Defines attributes and configurations for RocketMQ topics
pub struct TopicAttributes;

impl TopicAttributes {
    /// Queue type attribute defining storage structure (BatchCQ or SimpleCQ)
    pub fn queue_type_attribute() -> &'static EnumAttribute {
        static INSTANCE: OnceLock<EnumAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| {
            let mut valid_values = HashSet::new();
            valid_values.insert("BatchCQ".into());
            valid_values.insert("SimpleCQ".into());

            EnumAttribute::new("queue.type".into(), false, valid_values, "SimpleCQ".into())
        })
    }

    /// Cleanup policy attribute defining how messages are cleaned up (DELETE or COMPACTION)
    pub fn cleanup_policy_attribute() -> &'static EnumAttribute {
        static INSTANCE: OnceLock<EnumAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| {
            let mut valid_values = HashSet::new();
            valid_values.insert("DELETE".into());
            valid_values.insert("COMPACTION".into());

            EnumAttribute::new("cleanup.policy".into(), false, valid_values, "DELETE".into())
        })
    }

    /// Message type attribute defining the type of messages stored in the topic
    pub fn topic_message_type_attribute() -> &'static EnumAttribute {
        static INSTANCE: OnceLock<EnumAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| {
            EnumAttribute::new(
                "message.type".into(),
                true,
                TopicMessageType::topic_message_type_set()
                    .into_iter()
                    .map(|item| item.into())
                    .collect(),
                TopicMessageType::Normal.to_string().into(),
            )
        })
    }

    /// Reserve time attribute defining how long messages are kept
    pub fn topic_reserve_time_attribute() -> &'static LongRangeAttribute {
        static INSTANCE: OnceLock<LongRangeAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| LongRangeAttribute::new("reserve.time".into(), true, -1, i64::MAX, -1))
    }

    pub fn tiered_enable_attribute() -> &'static BooleanAttribute {
        static INSTANCE: OnceLock<BooleanAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| BooleanAttribute::new("tiered.enable".into(), true, true))
    }

    pub fn tiered_disable_policy_attribute() -> &'static EnumAttribute {
        static INSTANCE: OnceLock<EnumAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| {
            EnumAttribute::new(
                "tiered.disable.policy".into(),
                true,
                HashSet::from(["retain".into(), "delete".into()]),
                "retain".into(),
            )
        })
    }

    pub fn tiered_policy(attributes: &HashMap<CheetahString, CheetahString>) -> TieredTopicPolicy {
        let enable = Self::tiered_enable_attribute();
        let policy = Self::tiered_disable_policy_attribute();
        if attributes
            .get(enable.name())
            .and_then(|value| BooleanAttribute::parse_bool(value).ok())
            .unwrap_or_else(|| enable.default_value())
        {
            TieredTopicPolicy::Enabled
        } else if attributes.get(policy.name()).is_some_and(|value| value == "delete") {
            TieredTopicPolicy::Delete
        } else {
            TieredTopicPolicy::Retain
        }
    }

    /// Lite topic expiration attribute defining per-topic lite TTL
    pub fn lite_topic_expiration_attribute() -> &'static LongRangeAttribute {
        static INSTANCE: OnceLock<LongRangeAttribute> = OnceLock::new();
        INSTANCE.get_or_init(|| LongRangeAttribute::new("lite.topic.expiration".into(), true, -1, i64::MAX, -1))
    }

    /// Returns all defined attributes in a HashMap
    pub fn all() -> &'static HashMap<CheetahString, Arc<dyn Attribute>> {
        static ALL: OnceLock<HashMap<CheetahString, Arc<dyn Attribute>>> = OnceLock::new();
        ALL.get_or_init(|| {
            let mut map = HashMap::new();

            let queue_type = Self::queue_type_attribute();
            let cleanup_policy = Self::cleanup_policy_attribute();
            let message_type = Self::topic_message_type_attribute();
            let reserve_time = Self::topic_reserve_time_attribute();
            let lite_expiration = Self::lite_topic_expiration_attribute();
            let enable = Self::tiered_enable_attribute();
            let policy = Self::tiered_disable_policy_attribute();
            map.insert(enable.name().clone(), Arc::new(enable.clone()) as Arc<dyn Attribute>);
            map.insert(policy.name().clone(), Arc::new(policy.clone()) as Arc<dyn Attribute>);

            map.insert(
                queue_type.name().clone(),
                Arc::new(queue_type.clone()) as Arc<dyn Attribute>,
            );
            map.insert(
                cleanup_policy.name().clone(),
                Arc::new(cleanup_policy.clone()) as Arc<dyn Attribute>,
            );
            map.insert(
                message_type.name().clone(),
                Arc::new(message_type.clone()) as Arc<dyn Attribute>,
            );
            map.insert(
                reserve_time.name().clone(),
                Arc::new(reserve_time.clone()) as Arc<dyn Attribute>,
            );
            map.insert(
                lite_expiration.name().clone(),
                Arc::new(lite_expiration.clone()) as Arc<dyn Attribute>,
            );

            map
        })
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[test]
    fn queue_type_attribute_default_value() {
        let attribute = TopicAttributes::queue_type_attribute();
        assert_eq!(attribute.default_value(), "SimpleCQ");
    }

    #[test]
    fn queue_type_attribute_valid_values() {
        let attribute = TopicAttributes::queue_type_attribute();
        let valid_values: HashSet<CheetahString> = ["BatchCQ", "SimpleCQ"]
            .iter()
            .cloned()
            .map(CheetahString::from)
            .collect();
        assert_eq!(attribute.universe(), &valid_values);
    }

    #[test]
    fn cleanup_policy_attribute_default_value() {
        let attribute = TopicAttributes::cleanup_policy_attribute();
        assert_eq!(attribute.default_value(), "DELETE");
    }

    #[test]
    fn cleanup_policy_attribute_valid_values() {
        let attribute = TopicAttributes::cleanup_policy_attribute();
        let valid_values: HashSet<CheetahString> = ["DELETE", "COMPACTION"]
            .iter()
            .cloned()
            .map(CheetahString::from)
            .collect();
        assert_eq!(attribute.universe(), &valid_values);
    }

    #[test]
    fn topic_message_type_attribute_default_value() {
        let attribute = TopicAttributes::topic_message_type_attribute();
        assert_eq!(attribute.default_value(), "NORMAL");
    }

    #[test]
    fn topic_message_type_attribute_valid_values() {
        let attribute = TopicAttributes::topic_message_type_attribute();
        let valid_values: HashSet<CheetahString> = TopicMessageType::topic_message_type_set()
            .into_iter()
            .map(CheetahString::from)
            .collect();
        assert_eq!(attribute.universe(), &valid_values);
    }

    #[test]
    fn topic_reserve_time_attribute_default_value() {
        let attribute = TopicAttributes::topic_reserve_time_attribute();
        assert_eq!(attribute.default_value(), -1);
    }

    #[test]
    fn topic_reserve_time_attribute_valid_range() {
        let attribute = TopicAttributes::topic_reserve_time_attribute();
        assert_eq!(attribute.min(), -1);
        assert_eq!(attribute.max(), i64::MAX);
    }

    #[test]
    fn lite_topic_expiration_attribute_default_value() {
        let attribute = TopicAttributes::lite_topic_expiration_attribute();
        assert_eq!(attribute.default_value(), -1);
    }

    #[test]
    fn lite_topic_expiration_attribute_valid_range() {
        let attribute = TopicAttributes::lite_topic_expiration_attribute();
        assert_eq!(attribute.min(), -1);
        assert_eq!(attribute.max(), i64::MAX);
    }

    #[test]
    fn tiered_topic_switch_uses_safe_defaults_and_explicit_deletion() {
        let mut values = HashMap::new();
        assert!(TopicAttributes::tiered_enable_attribute().default_value());
        assert_eq!(
            TopicAttributes::tiered_disable_policy_attribute().default_value(),
            "retain"
        );
        assert_eq!(TopicAttributes::tiered_policy(&values), TieredTopicPolicy::Enabled);
        values.insert("tiered.enable".into(), "FALSE".into());
        assert_eq!(TopicAttributes::tiered_policy(&values), TieredTopicPolicy::Retain);
        values.insert("tiered.disable.policy".into(), "delete".into());
        assert_eq!(TopicAttributes::tiered_policy(&values), TieredTopicPolicy::Delete);
        values.remove("tiered.enable");
        assert_eq!(TopicAttributes::tiered_policy(&values), TieredTopicPolicy::Enabled);
    }

    #[test]
    fn tiered_topic_switch_attributes_are_mutable_and_validate_values() {
        let all = TopicAttributes::all();
        let enabled = &all["tiered.enable"];
        let policy = &all["tiered.disable.policy"];
        assert!(enabled.is_changeable() && policy.is_changeable());
        for value in ["true", "false", "FALSE"] {
            assert!(enabled.verify(value).is_ok());
        }
        assert!(enabled.verify("off").is_err());
        for value in ["retain", "delete"] {
            assert!(policy.verify(value).is_ok());
        }
        for invalid in ["", "purge", "DELETE", "true"] {
            assert!(policy.verify(invalid).is_err());
        }
    }

    #[test]
    fn all_attributes_contains_all_defined_attributes() {
        let all_attributes = TopicAttributes::all();
        assert!(all_attributes.contains_key("queue.type"));
        assert!(all_attributes.contains_key("cleanup.policy"));
        assert!(all_attributes.contains_key("message.type"));
        assert!(all_attributes.contains_key("reserve.time"));
        assert!(all_attributes.contains_key("lite.topic.expiration"));
    }
}
