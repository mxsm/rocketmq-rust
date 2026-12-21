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

//! The same normalized, per-master review and intent format as set. The only
//! extra durable data is a typed action and an opaque commitment. Bodies,
//! message IDs, property values and client endpoints cannot be serialized here.

use super::*;
use crate::next::address::Object;
use rocketmq_admin_core::core::config_state::ConditionalReview;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "kind",
    rename_all = "lowercase",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(in crate::next) enum Action {
    #[serde(rename = "log-level")]
    LogLevel(Box<LogLevelAction>),
    Offset(Box<OffsetAction>),
    Undo {
        source: String,
        step: Option<u8>,
    },
    New {
        like: Option<String>,
    },
    Rm {
        even_if_in_use: bool,
    },
    Run {
        operation: OneOff,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    tag = "name",
    rename_all = "kebab-case",
    rename_all_fields = "camelCase",
    deny_unknown_fields
)]
pub(in crate::next) enum OneOff {
    CleanCq {
        topic: Option<String>,
    },
    CleanTopics,
    CleanLog,
    ResetFlushOffset {
        offset: i64,
    },
    SwitchTimer {
        role: char,
    },
    LiteDispatch {
        topic: String,
        group: String,
        all_clients: bool,
    },
    Send {
        bytes: usize,
        queue: Option<i32>,
    },
    Deliver {
        group: String,
    },
    SendCheck {
        count: u32,
        size: u32,
    },
}

impl Action {
    pub(in crate::next) fn label(&self) -> &'static str {
        match self {
            Self::LogLevel(_) => "set",
            Self::Offset(offset) if offset.source.is_none() => "set",
            Self::Offset(_) | Self::Undo { .. } => "undo",
            Self::New { .. } => "new",
            Self::Rm { .. } => "rm",
            Self::Run { operation } => match operation {
                OneOff::CleanCq { .. } => "run clean-cq",
                OneOff::CleanTopics => "run clean-topics",
                OneOff::CleanLog => "run clean-log",
                OneOff::ResetFlushOffset { .. } => "run reset-flush-offset",
                OneOff::SwitchTimer { .. } => "run switch-timer",
                OneOff::LiteDispatch { .. } => "run lite-dispatch",
                OneOff::Send { .. } => "run send",
                OneOff::Deliver { .. } => "run deliver",
                OneOff::SendCheck { .. } => "run send-check",
            },
        }
    }
}

impl OneOff {
    pub(super) fn valid_for(&self, address: &Address, review: &Review) -> bool {
        let topic = |name: &String| ConditionalObject::Topic(name.clone()).validate().is_ok();
        let group = |name: &String| ConditionalObject::Group(name.clone()).validate().is_ok();
        match address.object() {
            Object::Topic(name) if topic(name) => match self {
                Self::Send { bytes, queue } => {
                    (1..=4194304).contains(bytes) && queue.is_none_or(|id| id >= 0 && review.brokers.len() == 1)
                }
                Self::Deliver { group: name } => group(name) && review.brokers.len() == 1,
                Self::SendCheck { count, size } => valid_probe(*count, *size) && *count >= 2,
                _ => false,
            },
            Object::Cluster(name) if *name == review.cluster => {
                matches!(self, Self::SendCheck{count,size} if valid_probe(*count,*size))
            }
            Object::Broker { name, id } if review.brokers.len() == 1 && review.brokers.contains_key(name) => {
                if let Self::ResetFlushOffset { offset } = self {
                    return id.is_some_and(|i| i > 0) && *offset >= 0;
                }
                if id.is_some_and(|i| i > 0) {
                    return false;
                }
                match self {
                    Self::CleanCq { topic: t } => t.as_ref().is_none_or(topic),
                    Self::CleanTopics | Self::CleanLog => true,
                    Self::SwitchTimer { role } => matches!(role, 'F' | 'R'),
                    Self::LiteDispatch { topic: t, group: g, .. } => topic(t) && group(g),
                    Self::SendCheck { count, size } => valid_probe(*count, *size),
                    _ => false,
                }
            }
            _ => false,
        }
    }
}

fn valid_probe(count: u32, size: u32) -> bool {
    (1..=1000).contains(&count) && (1..=1_048_576).contains(&size)
}

const TOPIC: &[&str] = &["read-queues", "write-queues", "perm", "order", "message-type"];
const GROUP: &[&str] = &[
    "consume-enable",
    "consume-from-min-enable",
    "consume-broadcast-enable",
    "consume-message-orderly",
    "retry-queues",
    "retry-max-times",
    "broker-id",
    "which-broker-when-consume-slowly",
    "notify-consumer-ids-changed-enable",
    "group-sys-flag",
    "consume-timeout-minutes",
];

pub(in crate::next) fn object(address: &Address) -> Result<ConditionalObject, Error> {
    let invalid = Error::Usage("Use a non-system Topic or consumer group without a facet.");
    if address.has_facet() {
        return Err(invalid);
    }
    let value = match address.object() {
        Object::Topic(name) => ConditionalObject::Topic(name.clone()),
        Object::Group(name) => ConditionalObject::Group(name.clone()),
        _ => return Err(invalid),
    };
    value.validate().map_err(|_| invalid)?;
    Ok(value)
}

pub(super) fn keys(target: &ConditionalObject) -> &'static [&'static str] {
    match target {
        ConditionalObject::Topic(_) => TOPIC,
        ConditionalObject::Group(_) => GROUP,
        _ => &[],
    }
}

pub(in crate::next) fn version(state: &ConditionalState) -> Option<u64> {
    match state {
        ConditionalState::Topic { version, .. } | ConditionalState::Group { version, .. } => Some(*version),
        _ => None,
    }
}

/// Copy only typed, representable configuration. Cross-environment cloning
/// cannot transfer retry policies, arbitrary attributes or table counters.
pub(in crate::next) fn configure(
    object: &ConditionalObject,
    base: &ConditionalState,
    overrides: &BTreeMap<String, Value>,
) -> Result<ConditionalState, Error> {
    let invalid = || Error::Usage("Unsupported configuration. Review the source and requested fields.");
    let mut row = BrokerChange {
        fields: BTreeMap::new(),
        blocked: None,
    };
    for (key, &target) in overrides {
        let current = field(object, key).and_then(|f| f.current(base)).ok_or_else(invalid)?;
        row.fields.insert(
            key.clone(),
            Change {
                current: Some(current),
                target,
            },
        );
    }
    if row.fields.is_empty() {
        return Ok(base.clone());
    }
    match patch::Patch::new(base, &row).ok_or_else(invalid)? {
        patch::Patch::Topic { mut current, patch } => {
            current.read_queue_nums = patch.read_queue_nums.unwrap_or(current.read_queue_nums);
            current.write_queue_nums = patch.write_queue_nums.unwrap_or(current.write_queue_nums);
            current.perm = patch.perm.unwrap_or(current.perm);
            current.order = patch.order.unwrap_or(current.order);
            current.message_type = patch.message_type.unwrap_or(current.message_type);
            Ok(ConditionalState::Topic {
                version: 0,
                config: current,
            })
        }
        patch::Patch::Group { desired, .. } => Ok(ConditionalState::Group {
            version: 0,
            config: desired,
        }),
        _ => Err(invalid()),
    }
}

pub(in crate::next) fn parse_fields(
    target: &ConditionalObject,
    args: &[String],
) -> Result<BTreeMap<String, Value>, Error> {
    let mut fields = BTreeMap::new();
    for arg in args {
        let (key, text) = arg
            .split_once('=')
            .ok_or(Error::Usage("Use FIELD=VALUE for each initial setting."))?;
        let value = field(target, key)
            .map(|f| f.parse(text))
            .transpose()?
            .flatten()
            .ok_or(Error::Usage(
                "Only the supported basic Topic or consumer group fields can be copied or created.",
            ))?;
        if fields.insert(key.to_owned(), value).is_some() {
            return Err(Error::Usage("Specify each field only once."));
        }
    }
    Ok(fields)
}

fn project(target: &ConditionalObject, state: &ConditionalState, create: bool) -> Result<BrokerChange, Error> {
    let mut fields = BTreeMap::new();
    for &key in keys(target) {
        let f = field(target, key).ok_or(Error::Usage("Unsupported field."))?;
        let value = f
            .current(state)
            .ok_or(Error::Unavailable("Could not read the full configuration."))?;
        if f.parse(&value.to_string())? != Some(value) {
            return Err(Error::Usage(
                "An existing field is outside the supported configuration range.",
            ));
        }
        fields.insert(
            key.to_owned(),
            if create {
                Change {
                    current: None,
                    target: value,
                }
            } else {
                Change {
                    current: Some(value),
                    target: Value::Absent,
                }
            },
        );
    }
    Ok(BrokerChange { fields, blocked: None })
}

impl Plan {
    /// A creation contains the complete proposed values. A deletion contains
    /// all original values, including differences across masters. One-off
    /// commands carry no pretend configuration change.
    pub(in crate::next) fn action(
        context: &NamedContext,
        address: &Address,
        action: Action,
        binding: Option<Digest>,
        states: BTreeMap<String, ConditionalReview>,
        legacy: Option<&'static str>,
    ) -> Result<Self, Error> {
        if !(1..=MAX_CONFIG_STATE_BROKERS).contains(&states.len()) {
            return Err(Error::Usage("Choose between 1 and 64 registered Brokers."));
        }
        let mut versions = BTreeMap::new();
        let mut group_attribute_keys = BTreeMap::new();
        let mut brokers = BTreeMap::new();
        let mut bases = BTreeMap::new();
        for (name, observed) in states {
            let row = if legacy.is_some() || matches!(action, Action::Run { .. }) {
                BrokerChange {
                    fields: BTreeMap::new(),
                    blocked: legacy.map(|_| Block::UnsupportedBroker),
                }
            } else {
                let create = matches!(action, Action::New { .. });
                if !create {
                    if let Some(n) = version(&observed.state) {
                        versions.insert(name.clone(), n);
                    }
                    if !observed.group_attribute_keys.is_empty() {
                        group_attribute_keys.insert(name.clone(), observed.group_attribute_keys);
                    }
                }
                project(&object(address)?, &observed.state, create)?
            };
            bases.insert(name.clone(), observed.state);
            brokers.insert(name, row);
        }
        let review = Review {
            environment: context.name().into(),
            cluster: context.request().cluster().into(),
            object: match address.object() {
                Object::Broker { name, id: Some(0) } => format!("broker/{name}"),
                object => object.to_string(),
            },
            mode_topic: None,
            action: Some(action),
            binding: binding.map(|v| v.0),
            brokers,
            unsupported_fields: false,
            undo: Undo::Unavailable,
        };
        Ok(Self {
            digest: Digest::of(&review)?,
            review,
            bases,
            versions,
            group_attribute_keys,
            pins: Some(recorded::pins(context)),
            legacy,
        })
    }

    pub(in crate::next) fn states(&self) -> &BTreeMap<String, ConditionalState> {
        &self.bases
    }
    pub(in crate::next) fn legacy(&self) -> Option<&'static str> {
        self.legacy
    }
    pub(in crate::next) fn absent(&self, name: &str) -> bool {
        matches!(self.bases.get(name), Some(ConditionalState::Absent))
    }
}
