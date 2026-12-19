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

//! Project only values supported by the conditional replacement types. A
//! property bag, arbitrary group attributes or a raw Broker reply never cross
//! this boundary, even when the caller asks for an unsupported field.

use std::fmt;

use rocketmq_admin_core::core::config_state::{ConditionalObject, ConditionalState};
use rocketmq_admin_core::core::supervised_mutation::{RequestMode, TopicMessageType};
use serde::{Deserialize, Serialize};

use super::Error;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub(in crate::next) enum Value {
    Toggle(bool),
    Number(u64),
    Negative(i32),
    Message(TopicMessageType),
    Mode(RequestMode),
    /// An explicit null target in a deletion plan. A missing current value
    /// is still represented by Option on the observation side.
    Absent,
}

impl From<i32> for Value {
    fn from(n: i32) -> Self {
        u64::try_from(n).map_or(Self::Negative(n), Self::Number)
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Absent => f.write_str("absent"),
            Self::Toggle(b) => b.fmt(f),
            Self::Number(n) => n.fmt(f),
            Self::Negative(n) => n.fmt(f),
            Self::Message(ty) => f.write_str(match ty {
                TopicMessageType::Normal => "normal",
                TopicMessageType::Fifo => "fifo",
                TopicMessageType::Delay => "delay",
                TopicMessageType::Transaction => "transaction",
                TopicMessageType::Unspecified => "unspecified",
            }),
            Self::Mode(RequestMode::Pull) => f.write_str("pull"),
            Self::Mode(RequestMode::Pop) => f.write_str("pop"),
        }
    }
}

#[derive(Clone, Copy)]
enum Domain {
    Toggle,
    Permission,
    Queues,
    Message,
    BrokerId,
    Signed(i32),
    Mode,
}

impl Domain {
    fn parse(self, input: &str) -> Result<Option<Value>, Error> {
        let invalid = Error::Usage("Invalid value for a conditional change.");
        let value = match self {
            Self::Toggle => Value::Toggle(input.parse().map_err(|_| invalid)?),
            Self::Permission | Self::Queues | Self::BrokerId => {
                let n = input
                    .parse()
                    .map_err(|_| Error::Usage("Expected a non-negative integer."))?;
                match self {
                    Self::Permission if !(2..=7).contains(&n) => return Err(invalid),
                    Self::Queues if !(1..=128).contains(&n) => return Err(invalid),
                    _ => Value::Number(n),
                }
            }
            Self::Signed(minimum) => {
                let n = input.parse::<i32>().ok().filter(|&n| n >= minimum).ok_or(invalid)?;
                Value::from(n)
            }
            Self::Message => Value::Message(match input.to_ascii_lowercase().as_str() {
                "normal" => TopicMessageType::Normal,
                "fifo" => TopicMessageType::Fifo,
                "delay" => TopicMessageType::Delay,
                "transaction" => TopicMessageType::Transaction,
                "unspecified" => TopicMessageType::Unspecified,
                "lite" | "mixed" | "priority" => return Ok(None),
                _ => return Err(invalid),
            }),
            Self::Mode => Value::Mode(match input.to_ascii_lowercase().as_str() {
                "pull" => RequestMode::Pull,
                "pop" => RequestMode::Pop,
                _ => return Err(invalid),
            }),
        };
        Ok(Some(value))
    }
}

// Keeping the input domain and the typed projection in the same entry prevents
// the allowlist for a target from drifting from the one used for current values.
pub(super) struct Field {
    domain: Domain,
    project: fn(&ConditionalState) -> Option<Value>,
}

impl Field {
    pub(super) fn parse(&self, input: &str) -> Result<Option<Value>, Error> {
        self.domain.parse(input)
    }

    pub(super) fn current(&self, state: &ConditionalState) -> Option<Value> {
        (self.project)(state)
    }
}

pub(super) fn field(object: &ConditionalObject, name: &str) -> Option<Field> {
    use ConditionalObject as Object;
    use ConditionalState as State;
    use Domain::*;
    use Value::{Message as Type, Mode as Request, Number, Toggle as Flag};

    macro_rules! project {
        ($domain:expr, $pattern:pat => $value:expr) => {
            Field {
                domain: $domain,
                project: |state| match state {
                    $pattern => Some($value),
                    _ => None,
                },
            }
        };
    }

    Some(match (object, name) {
        (Object::Topic(_), "read-queues") => {
            project!(Queues, State::Topic { config, .. } => Number(config.read_queue_nums.into()))
        }
        (Object::Topic(_), "write-queues") => {
            project!(Queues, State::Topic { config, .. } => Number(config.write_queue_nums.into()))
        }
        (Object::Topic(_), "perm") => project!(Permission, State::Topic { config, .. } => Number(config.perm.into())),
        (Object::Topic(_), "order") => project!(Toggle, State::Topic { config, .. } => Flag(config.order)),
        (Object::Topic(_), "message-type") => {
            project!(Message, State::Topic { config, .. } => Type(config.message_type))
        }

        (Object::Group(_), "consume-enable") => {
            project!(Toggle, State::Group { config, .. } => Flag(config.consume_enable))
        }
        (Object::Group(_), "consume-from-min-enable") => {
            project!(Toggle, State::Group { config, .. } => Flag(config.consume_from_min_enable))
        }
        (Object::Group(_), "consume-broadcast-enable") => {
            project!(Toggle, State::Group { config, .. } => Flag(config.consume_broadcast_enable))
        }
        (Object::Group(_), "consume-message-orderly") => {
            project!(Toggle, State::Group { config, .. } => Flag(config.consume_message_orderly))
        }
        (Object::Group(_), "retry-queues") => {
            project!(Signed(0), State::Group { config, .. } => Value::from(config.retry_queue_nums))
        }
        (Object::Group(_), "retry-max-times") => {
            project!(Signed(-1), State::Group { config, .. } => Value::from(config.retry_max_times))
        }
        (Object::Group(_), "broker-id") => project!(BrokerId, State::Group { config, .. } => Number(config.broker_id)),
        (Object::Group(_), "which-broker-when-consume-slowly") => {
            project!(BrokerId, State::Group { config, .. } => Number(config.which_broker_when_consume_slowly))
        }
        (Object::Group(_), "notify-consumer-ids-changed-enable") => {
            project!(Toggle, State::Group { config, .. } => Flag(config.notify_consumer_ids_changed_enable))
        }
        (Object::Group(_), "group-sys-flag") => {
            project!(Signed(i32::MIN), State::Group { config, .. } => Value::from(config.group_sys_flag))
        }
        (Object::Group(_), "consume-timeout-minutes") => {
            project!(Signed(1), State::Group { config, .. } => Value::from(config.consume_timeout_minute))
        }

        (Object::Broker, "auto-create-topic-enable") => {
            project!(Toggle, State::Broker(s) => Flag(s.auto_create_topic_enable))
        }
        (Object::Broker, "auto-create-subscription-group") => {
            project!(Toggle, State::Broker(s) => Flag(s.auto_create_subscription_group))
        }
        (Object::Broker, "broker-permission") => {
            project!(Permission, State::Broker(s) => Number(s.broker_permission.into()))
        }
        (Object::Broker, "default-topic-queues") => {
            project!(Queues, State::Broker(s) => Number(s.default_topic_queue_nums.into()))
        }
        (Object::Broker, "message-index-enable") => project!(Toggle, State::Broker(s) => Flag(s.message_index_enable)),
        (Object::Broker, "trace-topic-enable") => project!(Toggle, State::Broker(s) => Flag(s.trace_topic_enable)),

        (Object::RequestMode { .. }, "mode") => project!(Mode, State::RequestMode(Some(s)) => Request(s.mode)),
        (Object::RequestMode { .. }, "pop-share-queue-num") => {
            project!(Signed(0), State::RequestMode(Some(s)) => Value::from(s.pop_share_queue_num))
        }
        _ => return None,
    })
}
