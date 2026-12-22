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

//! Keep the runnable hint inside the read ceiling. A legacy update is a
//! full replacement and belongs only in the warning, never in argv.

use rocketmq_admin_core::core::diagnosis::{Advice, EvidenceSource};
use rocketmq_model::topic::{DLQ_GROUP_TOPIC_PREFIX, RETRY_GROUP_TOPIC_PREFIX};

use crate::next::address::{Address, Object};

pub(super) struct Next {
    pub(super) args: Vec<String>,
    pub(super) reason: &'static str,
}

impl Next {
    fn get(address: String, reason: &'static str) -> Self {
        Self {
            args: vec!["get".into(), address],
            reason,
        }
    }

    fn clients(group: &str) -> Self {
        Self {
            args: vec!["refs".into(), format!("group/{group}")],
            reason: "Check subscriptions and online consumers.",
        }
    }

    pub(super) fn queues(group: &str) -> Self {
        Self {
            args: vec!["ls".into(), "queues".into(), "--on".into(), format!("group/{group}")],
            reason: "Compare queue offsets and lag.",
        }
    }

    pub(super) fn broker_address(name: &str) -> Option<String> {
        let address = format!("broker/{name}");
        let parsed = address.parse::<Address>().ok()?;
        (!parsed.has_facet() && matches!(parsed.object(), Object::Broker { name: id, id: None } if id == name))
            .then_some(address)
    }

    pub(super) fn broker(name: &str) -> Option<Self> {
        Self::broker_address(name).map(|address| Self::get(address, "Check the Broker and retry the missing read."))
    }

    fn system_topic(group: &str, prefix: &str, reason: &'static str) -> Self {
        let name = format!("{prefix}{group}");
        if crate::next::diagnosis::valid_topic(&name) {
            Self::get(format!("topic/{name}"), reason)
        } else {
            Self::clients(group)
        }
    }

    pub(super) fn for_source(group: &str, topic: Option<&str>, source: EvidenceSource) -> Self {
        match source {
            EvidenceSource::ConsumerLag => {
                // Listing the idle column also exposes queues with unread timestamps.
                let mut next = Self::queues(group);
                next.args.extend(["--where".into(), "idle >= 0".into()]);
                next.reason = "Check queue offsets and the age of the last consumed message.";
                next
            }
            EvidenceSource::ConsumerGroup => Self::get(
                format!("group/{group}/config"),
                "Check the configuration on every Broker.",
            ),
            EvidenceSource::ConsumerConnections => Self::clients(group),
            EvidenceSource::TopicRoute | EvidenceSource::TopicConfig => topic.map_or_else(
                || Self::clients(group),
                |name| {
                    Self::get(
                        format!("topic/{name}"),
                        "Check the Topic configuration and permissions.",
                    )
                },
            ),
            EvidenceSource::BrokerSummary => Self {
                args: vec!["ls".into(), "brokers".into()],
                reason: "Check the Broker inventory.",
            },
            EvidenceSource::RetryTopicStats => {
                Self::system_topic(group, RETRY_GROUP_TOPIC_PREFIX, "Check the retry Topic.")
            }
            EvidenceSource::DeadLetterTopicStats => {
                Self::system_topic(group, DLQ_GROUP_TOPIC_PREFIX, "Check the dead-letter Topic.")
            }
        }
    }

    pub(super) fn for_cause(group: &str, topic: Option<&str>, advice: &Advice) -> Self {
        match advice {
            Advice::StartConsumers | Advice::CheckBrokerConnections { .. } | Advice::ScaleConsumers { .. }
                | Advice::CheckAcknowledgements => Self::clients(group),
            Advice::EnableConsumption { .. } => Self::get(format!("group/{group}/config"),
                "Compare settings first. Legacy consumer updateSubGroup replaces the full configuration. Omitted fields may reset to defaults."),
            Advice::RestoreReadPermission { .. } => topic.map_or_else(|| Self::clients(group), |name|
                Self::get(format!("topic/{name}"),
                "Check permissions first. Legacy topic updateTopic replaces the full configuration. Omitted fields may reset to defaults.")),
            Advice::CompareBroker { broker } => Self::broker(broker).map_or_else(|| Self::queues(group), |mut next| {
                next.reason = "Check the Broker with the most lag.";
                next
            }),
            Advice::CompareOffsets | Advice::InspectQueues { .. } => Self::queues(group),
            Advice::InspectRetries => Self::for_source(group, topic, EvidenceSource::RetryTopicStats),
            Advice::InspectDeadLetters => Self::for_source(group, topic, EvidenceSource::DeadLetterTopicStats),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_action_stays_on_the_read_path_and_keeps_the_correct_target() {
        for (action, target) in [
            (Advice::StartConsumers, "group/orders"),
            (Advice::EnableConsumption { brokers: vec![] }, "group/orders/config"),
            (Advice::RestoreReadPermission { brokers: vec![] }, "topic/Created"),
            (Advice::CheckBrokerConnections { brokers: vec![] }, "group/orders"),
            (Advice::ScaleConsumers { total_lag: 3 }, "group/orders"),
            (Advice::CompareBroker { broker: "a".into() }, "broker/a"),
            (Advice::InspectQueues { max_queue_lag: 2 }, "group/orders"),
            (Advice::CompareOffsets, "group/orders"),
            (Advice::CheckAcknowledgements, "group/orders"),
            (Advice::InspectRetries, "topic/%RETRY%orders"),
            (Advice::InspectDeadLetters, "topic/%DLQ%orders"),
        ] {
            let next = Next::for_cause("orders", Some("Created"), &action);
            assert!(matches!(next.args[0].as_str(), "ls" | "get" | "refs"));
            assert_eq!(next.args.last().unwrap(), target);
            assert!(target.parse::<Address>().is_ok());
            if matches!(
                action,
                Advice::EnableConsumption { .. } | Advice::RestoreReadPermission { .. }
            ) {
                assert!(next.reason.contains("full configuration"));
                assert!(next.reason.contains("defaults"));
            }
        }
        for invalid in ["b/config", "b:1", "b\n", "b@c"] {
            assert!(Next::broker(invalid).is_none());
        }
    }

    #[test]
    fn system_topic_advice_falls_back_only_for_unaddressable_topics() {
        let group = "a".repeat(124);
        let too_long = "a".repeat(251);
        for (advice, prefix) in [
            (Advice::InspectRetries, "%RETRY%"),
            (Advice::InspectDeadLetters, "%DLQ%"),
        ] {
            let next = Next::for_cause(&group, None, &advice);
            assert_eq!(next.args, ["get", &format!("topic/{prefix}{group}")]);

            let fallback = Next::for_cause(&too_long, None, &advice);
            assert_eq!(fallback.args, ["refs", &format!("group/{too_long}")]);
        }
    }
}
