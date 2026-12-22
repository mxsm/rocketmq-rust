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

use rocketmq_model::common::mix_all;
use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_model::common::topic::TopicValidator;

/// Topic admission for tiered storage. Historical records still expire normally.
#[derive(Clone)]
pub struct TieredTopicFilter {
    cluster_name: String,
    broker_name: String,
}

impl TieredTopicFilter {
    pub fn new(cluster_name: impl Into<String>, broker_name: impl Into<String>) -> Self {
        Self {
            cluster_name: cluster_name.into(),
            broker_name: broker_name.into(),
        }
    }

    pub fn should_skip(&self, topic: &str) -> bool {
        topic.trim().is_empty()
            || PopAckConstants::is_start_with_revive_prefix(topic)
            || TopicValidator::is_system_topic(topic)
            || topic == self.cluster_name
            || topic == self.broker_name
            || mix_all::is_lmq(Some(topic))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tiered_topic_filter_matches_each_rule_without_excluding_similar_names() {
        let filter = TieredTopicFilter::new("east", "broker-a");
        for (skip, keep) in [
            ("", "orders"),
            (" \t", "A"),
            ("SELF_TEST_TOPIC", "SELF_TEST_TOPIC_v2"),
            ("rmq_sys_custom", "RMQ_SYS_custom"),
            ("rmq_sys_REVIVE_LOG_east", "user_rmq_sys_REVIVE_LOG_east"),
            ("east", "East"),
            ("broker-a", "broker-ab"),
            ("%LMQ%orders", "orders%LMQ%"),
        ] {
            assert!(filter.should_skip(skip), "{skip}");
            assert!(!filter.should_skip(keep), "{keep}");
        }
        for topic in rocketmq_model::topic::SYSTEM_TOPICS {
            assert!(filter.should_skip(topic), "{topic}");
        }
        assert!(!filter.should_skip("%RETRY%orders"));
        assert!(!filter.should_skip("%DLQ%orders"));
    }

    #[test]
    fn tiered_topic_filter_tracks_dynamic_system_topics() {
        let filter = TieredTopicFilter::new("east", "broker-a");
        let topic = "TieredRuntimeSystemTopic_03";
        assert!(!filter.should_skip(topic));
        TopicValidator::add_system_topic(topic);
        assert!(filter.should_skip(topic));
        assert!(!rocketmq_model::topic::is_system_topic(topic));
    }
}
