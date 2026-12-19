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

//! Creation uses a fresh, session-bound absence check on each pinned master.
//! Only the allowlisted configuration can come from a template. A template's
//! version never authorizes a write on the destination.

use std::future::pending;

use rocketmq_admin_core::core::config_state::{ConditionalObject, ConditionalState};
use rocketmq_admin_core::core::supervised_mutation::{
    ExpectedState, SubscriptionGroupReplacement, TopicMessageType, TopicReplacement,
};
use rocketmq_admin_core::core::topic::{TopicConfigFieldsPatch, TopicUpdateOutcome, TopicUpdateReport};
use rocketmq_admin_core::mutation_client_adapter::{
    ChangeDiff, MutationAdminBuilder, ReviewChange, ReviewTarget, ReviewedChange, ReviewedTopic, ReviewedTopicTarget,
};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use uuid::Uuid;

/// Use the same Topic defaults as updateTopic and the same group defaults
/// as the wire model. Zero is a placeholder on a desired value only.
pub(in crate::next) fn defaults(object: &ConditionalObject) -> Option<ConditionalState> {
    match object {
        ConditionalObject::Topic(_) => Some(ConditionalState::Topic {
            version: 0,
            config: TopicReplacement {
                read_queue_nums: 8,
                write_queue_nums: 8,
                perm: 6,
                order: false,
                message_type: TopicMessageType::Normal,
            },
        }),
        ConditionalObject::Group(_) => {
            let group = SubscriptionGroupConfig::default();
            Some(ConditionalState::Group {
                version: 0,
                config: SubscriptionGroupReplacement {
                    consume_enable: group.consume_enable(),
                    consume_from_min_enable: group.consume_from_min_enable(),
                    consume_broadcast_enable: group.consume_broadcast_enable(),
                    consume_message_orderly: group.consume_message_orderly(),
                    retry_queue_nums: group.retry_queue_nums(),
                    retry_max_times: group.retry_max_times(),
                    broker_id: group.broker_id(),
                    which_broker_when_consume_slowly: group.which_broker_when_consume_slowly(),
                    notify_consumer_ids_changed_enable: group.notify_consumer_ids_changed_enable(),
                    group_sys_flag: group.group_sys_flag(),
                    consume_timeout_minute: group.consume_timeout_minute(),
                },
            })
        }
        ConditionalObject::Broker | ConditionalObject::RequestMode { .. } => None,
    }
}

pub(in crate::next) fn matches(desired: &ConditionalState, observed: &ConditionalState) -> bool {
    use ConditionalState::{Group, Topic};
    match (desired, observed) {
        (Topic { config: a, .. }, Topic { config: b, .. }) => a == b,
        (Group { config: a, .. }, Group { config: b, .. }) => a == b,
        _ => false,
    }
}

enum Review {
    Topic(ReviewedTopic),
    Group(ReviewedChange),
}

#[must_use = "commit or close the creation review to drain its session"]
pub(in crate::next) struct Seal {
    broker: String,
    review: Review,
}

const PREFLIGHT: &str = "Could not confirm absence on the pinned Broker.";
const PRESENT: &str = "The object already exists on the pinned Broker.";
pub(super) const ORDER: &str = "Creating this Topic requires a separate NameServer order configuration update.";

fn approve_topic(rows: &[ReviewedTopicTarget], broker: &str, desired: &TopicReplacement) -> Result<(), &'static str> {
    let [row] = rows else { return Err(PREFLIGHT) };
    if row.broker_name != broker || row.desired != *desired {
        return Err(PREFLIGHT);
    }
    if row.state != ExpectedState::Absent || row.current.is_some() {
        return Err(PRESENT);
    }
    // Core can reconcile an entire NameServer order map. Creation here
    // authorizes only a Broker CAS, so that step must be a proven no-op.
    match &row.order {
        None if !desired.order => Ok(()),
        Some(entry)
            if entry.before == entry.desired && entry.desired == desired.order.then_some(desired.write_queue_nums) =>
        {
            Ok(())
        }
        _ => Err(ORDER),
    }
}

fn approve_group(rows: &[ChangeDiff], name: &str, config: &SubscriptionGroupReplacement) -> Result<(), &'static str> {
    match rows {
        [
            ChangeDiff::Group {
                broker,
                current,
                desired,
            },
        ] if broker == name && desired == config => {
            // Core rejects a group diff unless None corresponds to ExpectedState::Absent.
            if current.is_none() { Ok(()) } else { Err(PRESENT) }
        }
        _ => Err(PREFLIGHT),
    }
}

pub(in crate::next) async fn preflight(
    builder: MutationAdminBuilder,
    context: &NamedContext,
    broker: &str,
    object: &ConditionalObject,
    desired: &ConditionalState,
) -> Result<Seal, &'static str> {
    let id = format!("admin-new-{}", Uuid::new_v4().simple());
    let pins = context.request();
    let builder = builder.admin_group(id.clone()).instance_name(id);
    let review = match (object, desired) {
        (ConditionalObject::Topic(topic), ConditionalState::Topic { config, .. }) => {
            // Supply the entire creation configuration as defaults. An empty
            // edit patch cannot use Core's existing-Topic update path.
            let patch = TopicConfigFieldsPatch::default();
            let review = Box::pin(builder.review_topic(pins, Some(broker), topic, patch, config, pending()))
                .await
                .map_err(|_| PREFLIGHT)?;
            if let Err(reason) = approve_topic(review.targets(), broker, config) {
                Box::pin(review.close()).await;
                return Err(reason);
            }
            Review::Topic(review)
        }
        (ConditionalObject::Group(group), ConditionalState::Group { config, .. }) => {
            let change = ReviewChange::Group {
                group: group.clone(),
                replacement: config.clone(),
            };
            let target = ReviewTarget::Broker(broker.to_owned());
            let review = Box::pin(builder.review_change(Some(pins), target, change, pending()))
                .await
                .map_err(|_| PREFLIGHT)?;
            if let Err(reason) = approve_group(review.targets(), broker, config) {
                Box::pin(review.close()).await;
                return Err(reason);
            }
            Review::Group(review)
        }
        _ => return Err(PREFLIGHT),
    };
    Ok(Seal {
        broker: broker.to_owned(),
        review,
    })
}

impl Seal {
    pub(in crate::next) async fn close(self) {
        match self.review {
            Review::Topic(review) => Box::pin(review.close()).await,
            Review::Group(review) => Box::pin(review.close()).await,
        }
    }

    pub(in crate::next) async fn commit(self) -> TopicUpdateOutcome {
        let report = match self.review {
            Review::Topic(review) => Box::pin(review.commit()).await.0,
            Review::Group(review) => Box::pin(review.commit()).await.0,
        };
        outcome(&self.broker, &report)
    }
}

fn outcome(broker: &str, report: &TopicUpdateReport) -> TopicUpdateOutcome {
    use TopicUpdateOutcome::*;
    let [row] = report.brokers.as_slice() else {
        return Unknown;
    };
    if row.broker != broker {
        return Unknown;
    }
    match row.result.outcome {
        Applied if report.order.is_none_or(|order| order.outcome == Unchanged) => Applied,
        // A create cannot be a no-op. A concurrent creator must never
        // become our own success, even when the resulting values match.
        Applied | Unchanged | Unknown => Unknown,
        Conflict => Conflict,
        Failed => Failed,
    }
}

#[cfg(test)]
mod tests {
    use std::slice;

    use rocketmq_admin_core::core::topic::{TopicBrokerResult, TopicUpdateStep};
    use rocketmq_admin_core::mutation_client_adapter::ReviewedOrderEntry;

    use super::*;

    fn topic() -> TopicReplacement {
        let state = defaults(&ConditionalObject::Topic("Orders".to_owned())).unwrap();
        let ConditionalState::Topic { config, .. } = state else {
            unreachable!()
        };
        config
    }

    fn group() -> SubscriptionGroupReplacement {
        let state = defaults(&ConditionalObject::Group("Inventory".to_owned())).unwrap();
        let ConditionalState::Group { config, .. } = state else {
            unreachable!()
        };
        config
    }

    #[test]
    fn read_back_compares_the_complete_configuration_and_ignores_template_versions() {
        let destination = ConditionalState::Topic {
            version: 25,
            config: topic(),
        };
        let mut source = ConditionalState::Topic {
            version: 5,
            config: topic(),
        };
        assert!(matches(&source, &destination));
        if let ConditionalState::Topic { config, .. } = &mut source {
            config.message_type = TopicMessageType::Delay;
        }
        assert!(!matches(&source, &destination));
        let created = ConditionalState::Group {
            version: 9,
            config: group(),
        };
        let desired = ConditionalState::Group {
            version: 0,
            config: group(),
        };
        assert!(matches(&desired, &created));
        assert!(!matches(&desired, &destination));
        assert!(!matches(&desired, &ConditionalState::Absent));
        assert!(!matches(&ConditionalState::Absent, &ConditionalState::Absent));
        let mut different = group();
        different.consume_from_min_enable = !different.consume_from_min_enable;
        assert!(!matches(
            &desired,
            &ConditionalState::Group {
                version: 9,
                config: different
            }
        ));
        assert!(defaults(&ConditionalObject::Broker).is_none());
    }

    #[test]
    fn only_explicit_absence_on_the_selected_master_permits_topic_creation() {
        let mut row = ReviewedTopicTarget {
            broker_name: "a".to_owned(),
            state: ExpectedState::Absent,
            current: None,
            desired: topic(),
            order: None,
        };
        let check = |row: &ReviewedTopicTarget| approve_topic(slice::from_ref(row), "a", &topic());
        assert_eq!(check(&row), Ok(()));
        assert_eq!(approve_topic(slice::from_ref(&row), "b", &topic()), Err(PREFLIGHT));
        assert_eq!(
            approve_topic(&[row.clone(), row.clone()], "a", &topic()),
            Err(PREFLIGHT)
        );
        row.current = Some(topic());
        assert_eq!(check(&row), Err(PRESENT));
        row.current = None;
        row.state = ExpectedState::Present { version: 4 };
        assert_eq!(check(&row), Err(PRESENT));
        row.state = ExpectedState::Absent;
        row.desired.perm = 2;
        assert_eq!(check(&row), Err(PREFLIGHT));
    }

    #[test]
    fn ordered_creation_never_authorizes_an_order_map_write() {
        let config = TopicReplacement { order: true, ..topic() };
        let mut row = ReviewedTopicTarget {
            broker_name: "a".to_owned(),
            state: ExpectedState::Absent,
            current: None,
            desired: config.clone(),
            order: None,
        };
        let check = |row: &ReviewedTopicTarget| approve_topic(slice::from_ref(row), "a", &config);
        assert_eq!(check(&row), Err(ORDER));
        for (before, desired) in [(None, Some(8)), (Some(4), Some(8)), (Some(4), Some(4))] {
            row.order = Some(ReviewedOrderEntry { before, desired });
            assert_eq!(check(&row), Err(ORDER));
        }
        row.order = Some(ReviewedOrderEntry {
            before: Some(8),
            desired: Some(8),
        });
        assert_eq!(check(&row), Ok(()));
    }

    #[test]
    fn an_existing_identical_group_is_still_a_conflict() {
        let row = |current, desired| ChangeDiff::Group {
            broker: "a".to_owned(),
            current,
            desired,
        };
        assert_eq!(approve_group(&[row(None, group())], "a", &group()), Ok(()));
        assert_eq!(approve_group(&[row(None, group())], "b", &group()), Err(PREFLIGHT));
        assert_eq!(
            approve_group(&[row(Some(group()), group())], "a", &group()),
            Err(PRESENT)
        );
        let different = SubscriptionGroupReplacement {
            retry_max_times: 9,
            ..group()
        };
        assert_eq!(approve_group(&[row(None, different)], "a", &group()), Err(PREFLIGHT));
    }

    #[test]
    fn acknowledgements_are_specific_to_the_reviewed_master_and_never_no_ops() {
        use TopicUpdateOutcome::*;
        let step = |outcome| TopicUpdateStep { outcome, detail: "" };
        let mut report = TopicUpdateReport {
            topic: "Orders".to_owned(),
            brokers: vec![TopicBrokerResult {
                broker: "a".to_owned(),
                result: step(Applied),
            }],
            order: None,
        };
        assert_eq!(outcome("a", &report), Applied);
        assert_eq!(outcome("b", &report), Unknown);
        report.order = Some(step(Conflict));
        assert_eq!(outcome("a", &report), Unknown);
        report.order = Some(step(Unchanged));
        assert_eq!(outcome("a", &report), Applied);
        report.brokers[0].result = step(Unchanged);
        assert_eq!(outcome("a", &report), Unknown);
        report.brokers[0].result = step(Conflict);
        assert_eq!(outcome("a", &report), Conflict);
        report.brokers.clear();
        assert_eq!(outcome("a", &report), Unknown);
    }
}
