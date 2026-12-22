// Copyright 2023 The RocketMQ Rust Authors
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

use crate::topic::RETRY_GROUP_TOPIC_PREFIX;

use super::pop_ack_constants::PopAckConstants;
use super::pop_retry_policy::PopRetryTopicVersion;

pub const POP_ORDER_REVIVE_QUEUE: i32 = 999;
pub const POP_RETRY_SEPARATOR_V1: char = '_';
pub const POP_RETRY_SEPARATOR_V2: char = '+';
pub const POP_RETRY_REGEX_SEPARATOR_V2: &str = "\\+";

pub struct KeyBuilder;

impl KeyBuilder {
    pub fn build_pop_retry_topic(topic: &str, cid: &str, enable_retry_v2: bool) -> String {
        let version = if enable_retry_v2 {
            PopRetryTopicVersion::V2
        } else {
            PopRetryTopicVersion::V1
        };
        Self::build_pop_retry_topic_for_version(topic, cid, version)
    }

    pub fn build_pop_retry_topic_for_version(topic: &str, cid: &str, version: PopRetryTopicVersion) -> String {
        let separator = match version {
            PopRetryTopicVersion::V1 => POP_RETRY_SEPARATOR_V1,
            PopRetryTopicVersion::V2 => POP_RETRY_SEPARATOR_V2,
        };
        let mut retry_topic =
            String::with_capacity(RETRY_GROUP_TOPIC_PREFIX.len() + cid.len() + separator.len_utf8() + topic.len());
        retry_topic.push_str(RETRY_GROUP_TOPIC_PREFIX);
        retry_topic.push_str(cid);
        retry_topic.push(separator);
        retry_topic.push_str(topic);
        retry_topic
    }

    pub fn build_pop_retry_topic_default(topic: &str, cid: &str) -> String {
        Self::build_pop_retry_topic_v1(topic, cid)
    }

    pub fn build_pop_retry_topic_v2(topic: &str, cid: &str) -> String {
        Self::build_pop_retry_topic_for_version(topic, cid, PopRetryTopicVersion::V2)
    }

    pub fn build_pop_retry_topic_v1(topic: &str, cid: &str) -> String {
        Self::build_pop_retry_topic_for_version(topic, cid, PopRetryTopicVersion::V1)
    }

    pub fn parse_normal_topic(topic: &str, cid: &str) -> String {
        Self::parse_pop_retry_topic(topic, cid)
            .map_or(topic, |(_, normal_topic)| normal_topic)
            .to_owned()
    }

    fn split_pop_retry_topic_v2(retry_topic: &str) -> Option<(&str, &str)> {
        let suffix = retry_topic.strip_prefix(RETRY_GROUP_TOPIC_PREFIX)?;
        let (group, topic) = suffix.split_once(POP_RETRY_SEPARATOR_V2)?;
        (!topic.contains(POP_RETRY_SEPARATOR_V2)).then_some((group, topic))
    }

    pub fn parse_normal_topic_default(retry_topic: &str) -> String {
        Self::split_pop_retry_topic_v2(retry_topic)
            .map_or(retry_topic, |(_, topic)| topic)
            .to_owned()
    }

    pub fn parse_group(retry_topic: &str) -> String {
        if let Some((group, _)) = Self::split_pop_retry_topic_v2(retry_topic) {
            return group.to_owned();
        }
        retry_topic
            .strip_prefix(RETRY_GROUP_TOPIC_PREFIX)
            .unwrap_or(retry_topic)
            .to_string()
    }

    pub fn build_polling_key(topic: &str, cid: &str, queue_id: i32) -> String {
        [topic, cid, itoa::Buffer::new().format(queue_id)].join(PopAckConstants::SPLIT)
    }

    pub fn is_pop_retry_topic_v2(retry_topic: &str) -> bool {
        retry_topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) && retry_topic.contains(POP_RETRY_SEPARATOR_V2)
    }

    pub fn classify_pop_retry_topic(retry_topic: &str) -> Option<PopRetryTopicVersion> {
        if Self::is_pop_retry_topic_v2(retry_topic) {
            Some(PopRetryTopicVersion::V2)
        } else if retry_topic.starts_with(RETRY_GROUP_TOPIC_PREFIX)
            && retry_topic[RETRY_GROUP_TOPIC_PREFIX.len()..].contains(POP_RETRY_SEPARATOR_V1)
        {
            Some(PopRetryTopicVersion::V1)
        } else {
            None
        }
    }

    pub fn parse_pop_retry_topic<'a>(retry_topic: &'a str, cid: &str) -> Option<(PopRetryTopicVersion, &'a str)> {
        let suffix = retry_topic.strip_prefix(RETRY_GROUP_TOPIC_PREFIX)?.strip_prefix(cid)?;
        if let Some(topic) = suffix.strip_prefix(POP_RETRY_SEPARATOR_V2) {
            (!topic.is_empty()).then_some((PopRetryTopicVersion::V2, topic))
        } else if let Some(topic) = suffix.strip_prefix(POP_RETRY_SEPARATOR_V1) {
            (!topic.is_empty()).then_some((PopRetryTopicVersion::V1, topic))
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::pop_retry_policy::PopRetryTopicVersion;
    use super::KeyBuilder;

    #[test]
    fn parse_normal_topic_only_strips_pop_retries_for_the_requested_group() {
        for topic in ["%RETRY%workers_orders", "%RETRY%workers+orders"] {
            assert_eq!(KeyBuilder::parse_normal_topic(topic, "workers"), "orders");
        }

        for topic in [
            "orders",
            "%RETRY%workers",
            "%RETRY%another+orders",
            "%RETRY%workersXorders",
            "%RETRY%workers_",
            "%RETRY%workers+",
        ] {
            assert_eq!(KeyBuilder::parse_normal_topic(topic, "workers"), topic);
        }
    }

    #[test]
    fn pop_retry_v2_builder_round_trips() {
        let retry = KeyBuilder::build_pop_retry_topic_v2("orders", "workers");
        assert_eq!(retry, "%RETRY%workers+orders");
        assert_eq!(KeyBuilder::parse_normal_topic_default(&retry), "orders");
        assert_eq!(KeyBuilder::parse_group(&retry), "workers");
    }

    #[test]
    fn literal_v2_topic_is_parsed() {
        assert_eq!(
            KeyBuilder::parse_normal_topic_default("%RETRY%workers+orders"),
            "orders"
        );
        assert_eq!(KeyBuilder::parse_group("%RETRY%workers+orders"), "workers");
    }

    #[test]
    fn parse_group_keeps_non_retry_topics_intact() {
        for topic in ["", "abc", "orders-topic"] {
            assert_eq!(KeyBuilder::parse_group(topic), topic);
        }
    }

    #[test]
    fn classify_pop_retry_topic_reports_the_separator_version() {
        assert_eq!(
            KeyBuilder::classify_pop_retry_topic("%RETRY%workers+orders"),
            Some(PopRetryTopicVersion::V2)
        );
        assert_eq!(
            KeyBuilder::classify_pop_retry_topic("%RETRY%workers_orders"),
            Some(PopRetryTopicVersion::V1)
        );
        // A second `+` does not change the cid-less heuristic: any `+` after the
        // prefix marks the topic as V2, even though `parse_normal_topic_default`
        // only unwraps a single-separator topic.
        assert_eq!(
            KeyBuilder::classify_pop_retry_topic("%RETRY%workers+orders+extra"),
            Some(PopRetryTopicVersion::V2)
        );
        for topic in ["", "orders", "%RETRY%workers", "%DLQ%workers+orders"] {
            assert_eq!(
                KeyBuilder::classify_pop_retry_topic(topic),
                None,
                "{topic} is not a POP retry topic"
            );
        }
    }

    #[test]
    fn is_pop_retry_topic_v2_requires_the_retry_prefix_and_a_plus() {
        assert!(KeyBuilder::is_pop_retry_topic_v2("%RETRY%workers+orders"));
        assert!(!KeyBuilder::is_pop_retry_topic_v2("%RETRY%workers_orders"));
        assert!(!KeyBuilder::is_pop_retry_topic_v2("%RETRY%workers"));
        assert!(!KeyBuilder::is_pop_retry_topic_v2("workers+orders"));
        assert!(!KeyBuilder::is_pop_retry_topic_v2("%DLQ%workers+orders"));
    }

    #[test]
    fn classify_round_trips_the_builder_versions() {
        for (built, expected) in [
            (
                KeyBuilder::build_pop_retry_topic_v1("orders", "workers"),
                PopRetryTopicVersion::V1,
            ),
            (
                KeyBuilder::build_pop_retry_topic_v2("orders", "workers"),
                PopRetryTopicVersion::V2,
            ),
        ] {
            assert_eq!(KeyBuilder::classify_pop_retry_topic(&built), Some(expected));
            assert_eq!(
                KeyBuilder::is_pop_retry_topic_v2(&built),
                expected == PopRetryTopicVersion::V2
            );
        }
    }

    #[test]
    fn non_v2_and_multiple_separator_fallbacks_are_preserved() {
        for topic in ["orders", "%RETRY%workers_orders", "%RETRY%workers+orders+extra"] {
            assert_eq!(KeyBuilder::parse_normal_topic_default(topic), topic);
        }
        assert_eq!(KeyBuilder::parse_group("%RETRY%workers"), "workers");
        assert_eq!(KeyBuilder::parse_group("%RETRY%workers_orders"), "workers_orders");
        assert_eq!(
            KeyBuilder::parse_group("%RETRY%workers+orders+extra"),
            "workers+orders+extra"
        );
    }
}
