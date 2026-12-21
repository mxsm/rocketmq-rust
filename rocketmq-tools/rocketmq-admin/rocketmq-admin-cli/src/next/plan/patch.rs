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

//! Materialize one reviewed row against its own freshly observed configuration.
//! Replacement RPCs require the other fields too. They never inherit another
//! Broker's values, even when both rows have the same requested changes.

use rocketmq_admin_core::core::config_state::ConditionalState;
use rocketmq_admin_core::core::supervised_mutation::{
    BrokerMutationConfigPatch, BrokerMutationConfigState, RequestModeValue, SubscriptionGroupReplacement,
    TopicReplacement,
};
use rocketmq_admin_core::core::topic::TopicConfigFieldsPatch;

use super::{BrokerChange, Change, Value};

#[derive(Clone, Debug, PartialEq, Eq)]
pub(in crate::next) enum Patch {
    Topic {
        patch: TopicConfigFieldsPatch,
        current: TopicReplacement,
    },
    Group {
        current: SubscriptionGroupReplacement,
        desired: SubscriptionGroupReplacement,
    },
    Mode {
        current: Option<RequestModeValue>,
        desired: RequestModeValue,
    },
    Broker {
        current: BrokerMutationConfigState,
        patch: BrokerMutationConfigPatch,
    },
}

impl Change {
    fn toggle(&self, observed: bool) -> Option<bool> {
        match self.target {
            Value::Toggle(next) if self.current == Some(Value::Toggle(observed)) => Some(next),
            _ => None,
        }
    }

    fn unsigned<T: Into<u64> + TryFrom<u64>>(&self, observed: T) -> Option<T> {
        match self.target {
            Value::Number(next) if self.current == Some(Value::Number(observed.into())) => T::try_from(next).ok(),
            _ => None,
        }
    }

    fn signed(&self, observed: Option<i32>) -> Option<i32> {
        if self.current != observed.map(Value::from) {
            return None;
        }
        match self.target {
            Value::Number(next) => i32::try_from(next).ok(),
            Value::Negative(next) if next < 0 => Some(next),
            _ => None,
        }
    }
}

impl Patch {
    pub(in crate::next) fn new(state: &ConditionalState, row: &BrokerChange) -> Option<Self> {
        if row.blocked.is_some() || row.fields.is_empty() {
            return None;
        }
        match state {
            ConditionalState::Topic { config, .. } => Self::topic(config, row),
            ConditionalState::Group { config, .. } => Self::group(config, row),
            ConditionalState::RequestMode(current) => Self::mode(*current, row),
            ConditionalState::Broker(current) => Self::broker(*current, row),
            ConditionalState::Absent
            | ConditionalState::Unsupported
            | ConditionalState::UnsupportedTopicType
            | ConditionalState::StaticTopic => None,
        }
    }

    fn topic(current: &TopicReplacement, row: &BrokerChange) -> Option<Self> {
        let mut patch = TopicConfigFieldsPatch::default();
        for (key, change) in &row.fields {
            match key.as_str() {
                "read-queues" => patch.read_queue_nums = Some(change.unsigned(current.read_queue_nums)?),
                "write-queues" => patch.write_queue_nums = Some(change.unsigned(current.write_queue_nums)?),
                "perm" => patch.perm = Some(change.unsigned(current.perm)?),
                "order" => patch.order = Some(change.toggle(current.order)?),
                "message-type" if change.current == Some(Value::Message(current.message_type)) => {
                    let Value::Message(next) = change.target else {
                        return None;
                    };
                    patch.message_type = Some(next);
                }
                _ => return None,
            }
        }
        Some(Self::Topic {
            patch,
            current: current.clone(),
        })
    }

    fn group(current: &SubscriptionGroupReplacement, row: &BrokerChange) -> Option<Self> {
        let mut desired = current.clone();
        for (key, change) in &row.fields {
            match key.as_str() {
                "consume-enable" => desired.consume_enable = change.toggle(current.consume_enable)?,
                "consume-from-min-enable" => {
                    desired.consume_from_min_enable = change.toggle(current.consume_from_min_enable)?
                }
                "consume-broadcast-enable" => {
                    desired.consume_broadcast_enable = change.toggle(current.consume_broadcast_enable)?
                }
                "consume-message-orderly" => {
                    desired.consume_message_orderly = change.toggle(current.consume_message_orderly)?
                }
                "retry-queues" => desired.retry_queue_nums = change.signed(Some(current.retry_queue_nums))?,
                "retry-max-times" => desired.retry_max_times = change.signed(Some(current.retry_max_times))?,
                "broker-id" => desired.broker_id = change.unsigned(current.broker_id)?,
                "which-broker-when-consume-slowly" => {
                    desired.which_broker_when_consume_slowly =
                        change.unsigned(current.which_broker_when_consume_slowly)?;
                }
                "notify-consumer-ids-changed-enable" => {
                    desired.notify_consumer_ids_changed_enable =
                        change.toggle(current.notify_consumer_ids_changed_enable)?;
                }
                "group-sys-flag" => desired.group_sys_flag = change.signed(Some(current.group_sys_flag))?,
                "consume-timeout-minutes" => {
                    desired.consume_timeout_minute = change.signed(Some(current.consume_timeout_minute))?
                }
                _ => return None,
            }
        }
        Some(Self::Group {
            current: current.clone(),
            desired,
        })
    }

    fn mode(current: Option<RequestModeValue>, row: &BrokerChange) -> Option<Self> {
        // For a new override the preview includes the implicit zero. Require
        // it in the approved row instead of silently filling in a default.
        let mut mode = current.map(|value| value.mode);
        let mut share = current.map(|value| value.pop_share_queue_num);
        for (key, change) in &row.fields {
            match key.as_str() {
                "mode" if change.current == mode.map(Value::Mode) => {
                    let Value::Mode(next) = change.target else { return None };
                    mode = Some(next);
                }
                "pop-share-queue-num" => share = Some(change.signed(share)?),
                _ => return None,
            }
        }
        Some(Self::Mode {
            current,
            desired: RequestModeValue {
                mode: mode?,
                pop_share_queue_num: share?,
            },
        })
    }

    fn broker(current: BrokerMutationConfigState, row: &BrokerChange) -> Option<Self> {
        let mut patch = BrokerMutationConfigPatch::default();
        for (key, change) in &row.fields {
            match key.as_str() {
                "auto-create-topic-enable" => {
                    patch.auto_create_topic_enable = Some(change.toggle(current.auto_create_topic_enable)?)
                }
                "auto-create-subscription-group" => {
                    patch.auto_create_subscription_group = Some(change.toggle(current.auto_create_subscription_group)?)
                }
                "broker-permission" => patch.broker_permission = Some(change.unsigned(current.broker_permission)?),
                "default-topic-queues" => {
                    patch.default_topic_queue_nums = Some(change.unsigned(current.default_topic_queue_nums)?)
                }
                "message-index-enable" => {
                    patch.message_index_enable = Some(change.toggle(current.message_index_enable)?)
                }
                "trace-topic-enable" => patch.trace_topic_enable = Some(change.toggle(current.trace_topic_enable)?),
                _ => return None,
            }
        }
        Some(Self::Broker { current, patch })
    }

    pub(in crate::next) fn matches_before(&self, state: &ConditionalState) -> bool {
        match (self, state) {
            (Self::Group { current, .. }, ConditionalState::Group { config, .. }) => current == config,
            (Self::Topic { current, .. }, ConditionalState::Topic { config, .. }) => current == config,
            (Self::Mode { current, .. }, ConditionalState::RequestMode(config)) => current == config,
            (Self::Broker { current, .. }, ConditionalState::Broker(config)) => current == config,
            _ => false,
        }
    }

    /// A verified read-back includes every allowlisted field. Opaque table
    /// counters can also change for unrelated objects.
    pub(in crate::next) fn matches_after(&self, state: &ConditionalState) -> bool {
        match (self, state) {
            (Self::Group { desired, .. }, ConditionalState::Group { config, .. }) => desired == config,
            (Self::Mode { desired, .. }, ConditionalState::RequestMode(Some(value))) => desired == value,
            (Self::Topic { current, patch }, ConditionalState::Topic { config, .. }) => {
                *config
                    == TopicReplacement {
                        read_queue_nums: patch.read_queue_nums.unwrap_or(current.read_queue_nums),
                        write_queue_nums: patch.write_queue_nums.unwrap_or(current.write_queue_nums),
                        perm: patch.perm.unwrap_or(current.perm),
                        order: patch.order.unwrap_or(current.order),
                        message_type: patch.message_type.unwrap_or(current.message_type),
                    }
            }
            (Self::Broker { current, patch }, ConditionalState::Broker(config)) => {
                *config
                    == BrokerMutationConfigState {
                        generation: config.generation,
                        auto_create_topic_enable: patch
                            .auto_create_topic_enable
                            .unwrap_or(current.auto_create_topic_enable),
                        auto_create_subscription_group: patch
                            .auto_create_subscription_group
                            .unwrap_or(current.auto_create_subscription_group),
                        broker_permission: patch.broker_permission.unwrap_or(current.broker_permission),
                        default_topic_queue_nums: patch
                            .default_topic_queue_nums
                            .unwrap_or(current.default_topic_queue_nums),
                        message_index_enable: patch.message_index_enable.unwrap_or(current.message_index_enable),
                        trace_topic_enable: patch.trace_topic_enable.unwrap_or(current.trace_topic_enable),
                    }
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use rocketmq_admin_core::core::supervised_mutation::{RequestMode, TopicMessageType};

    use super::*;
    use crate::next::plan::{Plan, Request};

    fn reviewed(state: &ConditionalState, address: &str, fields: &[(&str, &str)]) -> BrokerChange {
        let mode = matches!(state, ConditionalState::RequestMode(_)).then_some("Orders");
        let request = Request::new(&address.parse().unwrap(), mode, &[], fields).unwrap();
        let states = BTreeMap::from([("east".into(), Ok(state.clone()))]);
        let plan = Plan::from_reads("prod", "East", &request, states).unwrap();
        plan.review.brokers["east"].clone()
    }

    #[test]
    fn topic_patch_checks_the_selected_before_and_all_after_values() {
        let current = TopicReplacement {
            read_queue_nums: 3,
            write_queue_nums: 7,
            perm: 6,
            order: false,
            message_type: TopicMessageType::Normal,
        };
        let topic = |config| ConditionalState::Topic { version: 4, config };
        let before = topic(current.clone());
        let changes = reviewed(
            &before,
            "topic/Orders",
            &[
                ("read-queues", "8"),
                ("write-queues", "9"),
                ("perm", "4"),
                ("order", "true"),
                ("message-type", "fifo"),
            ],
        );
        let patch = Patch::new(&before, &changes).unwrap();
        assert!(patch.matches_after(&topic(TopicReplacement {
            read_queue_nums: 8,
            write_queue_nums: 9,
            perm: 4,
            order: true,
            message_type: TopicMessageType::Fifo,
        })));

        let mut one = reviewed(&before, "topic/Orders", &[("perm", "4")]);
        let patch = Patch::new(&before, &one).unwrap();
        let after = TopicReplacement { perm: 4, ..current };
        assert!(Patch::new(&topic(after.clone()), &one).is_none());
        assert!(patch.matches_after(&topic(after.clone())));
        assert!(!patch.matches_after(&topic(TopicReplacement {
            write_queue_nums: 4,
            ..after
        })));
        assert!(!patch.matches_after(&ConditionalState::Absent));
        one.fields.get_mut("perm").unwrap().target = Value::Number(u64::MAX);
        assert!(Patch::new(&before, &one).is_none());
    }

    #[test]
    fn group_replacement_preserves_the_local_baseline_and_signed_limits() {
        let current = SubscriptionGroupReplacement {
            consume_enable: true,
            consume_from_min_enable: false,
            consume_broadcast_enable: true,
            consume_message_orderly: false,
            retry_queue_nums: 1,
            retry_max_times: 16,
            broker_id: 0,
            which_broker_when_consume_slowly: 1,
            notify_consumer_ids_changed_enable: true,
            group_sys_flag: -3,
            consume_timeout_minute: 15,
        };
        let before = ConditionalState::Group {
            version: 1,
            config: current.clone(),
        };
        let all = reviewed(
            &before,
            "group/orders",
            &[
                ("consume-enable", "false"),
                ("consume-from-min-enable", "true"),
                ("consume-broadcast-enable", "false"),
                ("consume-message-orderly", "true"),
                ("retry-queues", "0"),
                ("retry-max-times", "-1"),
                ("broker-id", "18446744073709551615"),
                ("which-broker-when-consume-slowly", "3"),
                ("notify-consumer-ids-changed-enable", "false"),
                ("group-sys-flag", "-2147483648"),
                ("consume-timeout-minutes", "2147483647"),
            ],
        );
        let patch = Patch::new(&before, &all).unwrap();
        assert!(patch.matches_after(&ConditionalState::Group {
            version: 3,
            config: SubscriptionGroupReplacement {
                consume_enable: false,
                consume_from_min_enable: true,
                consume_broadcast_enable: false,
                consume_message_orderly: true,
                retry_queue_nums: 0,
                retry_max_times: -1,
                broker_id: u64::MAX,
                which_broker_when_consume_slowly: 3,
                notify_consumer_ids_changed_enable: false,
                group_sys_flag: i32::MIN,
                consume_timeout_minute: i32::MAX,
            },
        }));

        let one = reviewed(&before, "group/orders", &[("retry-max-times", "-1")]);
        let other = SubscriptionGroupReplacement {
            broker_id: u64::MAX,
            ..current
        };
        let fresh = ConditionalState::Group {
            version: 8,
            config: other.clone(),
        };
        let applied = ConditionalState::Group {
            version: 9,
            config: SubscriptionGroupReplacement {
                retry_max_times: -1,
                ..other
            },
        };
        assert!(Patch::new(&fresh, &one).unwrap().matches_after(&applied));
        assert!(!Patch::new(&before, &one).unwrap().matches_after(&applied));
        assert!(Patch::new(&applied, &one).is_none());
    }

    #[test]
    fn broker_patch_does_not_require_an_unchanged_generation() {
        let before = ConditionalState::Broker(BrokerMutationConfigState {
            generation: 19,
            auto_create_topic_enable: true,
            auto_create_subscription_group: false,
            broker_permission: 6,
            default_topic_queue_nums: 8,
            message_index_enable: true,
            trace_topic_enable: false,
        });
        let all = reviewed(
            &before,
            "broker/east/config",
            &[
                ("auto-create-topic-enable", "false"),
                ("auto-create-subscription-group", "true"),
                ("broker-permission", "4"),
                ("default-topic-queues", "128"),
                ("message-index-enable", "false"),
                ("trace-topic-enable", "true"),
            ],
        );
        let patch = Patch::new(&before, &all).unwrap();
        let after = ConditionalState::Broker(BrokerMutationConfigState {
            generation: 20,
            auto_create_topic_enable: false,
            auto_create_subscription_group: true,
            broker_permission: 4,
            default_topic_queue_nums: 128,
            message_index_enable: false,
            trace_topic_enable: true,
        });
        assert!(patch.matches_after(&after));
        assert!(Patch::new(&after, &all).is_none());
        let one = reviewed(&before, "broker/east/config", &[("message-index-enable", "false")]);
        let Patch::Broker { patch, .. } = Patch::new(&before, &one).unwrap() else {
            panic!()
        };
        assert_eq!(
            patch,
            BrokerMutationConfigPatch {
                message_index_enable: Some(false),
                ..Default::default()
            }
        );
    }

    #[test]
    fn mode_uses_only_the_defaults_reviewed_on_that_broker() {
        let mode = |mode, pop_share_queue_num| {
            ConditionalState::RequestMode(Some(RequestModeValue {
                mode,
                pop_share_queue_num,
            }))
        };
        let absent = ConditionalState::RequestMode(None);
        let present = mode(RequestMode::Pull, 5);
        let mut new = reviewed(&absent, "group/orders", &[("mode", "pop")]);
        let edit = reviewed(&present, "group/orders", &[("mode", "pop")]);
        assert!(
            Patch::new(&absent, &new)
                .unwrap()
                .matches_after(&mode(RequestMode::Pop, 0))
        );
        assert!(
            Patch::new(&present, &edit)
                .unwrap()
                .matches_after(&mode(RequestMode::Pop, 5))
        );
        assert!(Patch::new(&present, &new).is_none());
        assert!(Patch::new(&absent, &edit).is_none());
        new.fields.remove("pop-share-queue-num");
        assert!(Patch::new(&absent, &new).is_none());
        let share = reviewed(&present, "group/orders", &[("pop-share-queue-num", "8")]);
        assert!(
            Patch::new(&present, &share)
                .unwrap()
                .matches_after(&mode(RequestMode::Pull, 8))
        );
    }
}
