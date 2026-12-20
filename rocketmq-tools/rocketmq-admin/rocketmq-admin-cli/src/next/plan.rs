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

//! Build a reviewable change from pinned reads. There is no mutation session,
//! session-bound preflight token or arbitrary configuration in a Plan.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use rocketmq_admin_core::core::config_state::{
    ConditionalObject, ConditionalState, ConfigStateQueryAdmin, MAX_CONFIG_STATE_BROKERS,
};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorStatus, ReadAdminSession};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use super::Address;
use super::address::Object;
use super::query::open_session;
use super::reads::Error;
use super::target::Target;
use super::verbs::lab::OrderCheck;
pub(super) use fields::Value;
use fields::field;

mod fields;
pub(super) mod operation;
mod output;
pub(super) mod patch;
mod recorded;
pub(super) mod restore;
pub(super) use recorded::{LogLevelAction, OffsetAction, RecordedPlan, offset_identity};
#[cfg(test)]
mod tests;
#[cfg(test)]
pub(super) mod wire;

pub(super) struct Request {
    address: Address,
    pub(super) object: ConditionalObject,
    brokers: BTreeSet<String>,
    targets: BTreeMap<String, Value>,
    unsupported_fields: bool,
}

impl Request {
    pub(super) fn new(
        address: &Address,
        mode_topic: Option<&str>,
        brokers: &[String],
        fields: &[(&str, &str)],
    ) -> Result<Self, Error> {
        if fields.is_empty()
            || address
                .facet()
                .is_some_and(|facet| facet != "config" || mode_topic.is_some())
        {
            return Err(Error::Usage("Provide a changeable object and at least one field."));
        }
        let mut selected: BTreeSet<_> = brokers.iter().cloned().collect();
        if selected.len() != brokers.len() || selected.len() > MAX_CONFIG_STATE_BROKERS {
            return Err(Error::Usage("Use --broker to select at most 64 distinct Brokers."));
        }
        let object = match (address.object(), mode_topic) {
            (Object::Topic(name), None) => ConditionalObject::Topic(name.clone()),
            (Object::Group(name), None) => ConditionalObject::Group(name.clone()),
            (Object::Group(group), Some(topic)) => ConditionalObject::RequestMode {
                topic: topic.to_owned(),
                group: group.clone(),
            },
            (
                Object::Broker {
                    name,
                    id: None | Some(0),
                },
                None,
            ) => {
                if selected.iter().any(|broker| broker != name) {
                    return Err(Error::Usage("The selected Broker must match the object."));
                }
                selected.insert(name.clone());
                ConditionalObject::Broker
            }
            _ => {
                return Err(Error::Usage(
                    "Expected a Topic, group, group request mode or primary Broker.",
                ));
            }
        };
        object
            .validate()
            .map_err(|_| Error::Usage("Invalid or reserved change target."))?;
        let mut targets = BTreeMap::new();
        let mut unsupported_fields = false;
        let mut seen = BTreeSet::new();
        for &(name, input) in fields {
            if !seen.insert(name) {
                return Err(Error::Usage("Specify each field only once."));
            }
            let Some(value) = field(&object, name).map(|f| f.parse(input)).transpose()?.flatten() else {
                // Do not retain even the name of an arbitrary configuration key.
                unsupported_fields = true;
                continue;
            };
            targets.insert(name.to_owned(), value);
        }
        Ok(Self {
            address: address.clone(),
            object,
            brokers: selected,
            targets,
            unsupported_fields,
        })
    }

    pub(super) fn require_supported(&self) -> Result<(), Error> {
        if self.unsupported_fields {
            return Err(Error::Usage("A rehearsal requires supported set fields."));
        }
        Ok(())
    }

    /// Only a change to the order flag or the write queue count can need a
    /// different NameServer order entry.
    pub(super) fn order_check(&self) -> Option<OrderCheck<'_>> {
        let ConditionalObject::Topic(topic) = &self.object else {
            return None;
        };
        let sets_order = self.targets.contains_key("order");
        (sets_order || self.targets.contains_key("write-queues")).then_some(OrderCheck { topic, sets_order })
    }

    fn scope<'a>(&self, context: &'a NamedContext, budget: usize) -> Result<BTreeMap<&'a str, &'a str>, Error> {
        if self.address.environment().is_some_and(|env| env != context.name()) {
            return Err(Error::Usage("The plan address and registered context must agree."));
        }
        let pinned = context.request();
        let masters = pinned
            .masters()
            .filter(|name| self.brokers.is_empty() || self.brokers.contains(*name))
            .filter_map(|name| pinned.master_address(name).map(|endpoint| (name, endpoint)))
            .collect::<BTreeMap<_, _>>();
        if masters.is_empty() || (!self.brokers.is_empty() && self.brokers.len() != masters.len()) {
            return Err(Error::Usage("A requested Broker is missing from this context."));
        }
        if masters.len() > MAX_CONFIG_STATE_BROKERS {
            return Err(Error::Usage("Narrow the scope to at most 64 Brokers with --broker."));
        }
        // One identity check plus the worst-case read count. A rejected
        // capability probe never leads to an individual group lookup.
        let per_master = match self.object {
            ConditionalObject::Topic(_) | ConditionalObject::Group(_) | ConditionalObject::RequestMode { .. } => 2,
            ConditionalObject::Broker => 1,
        };
        if 1 + masters.len() * per_master > budget {
            return Err(Error::Budget);
        }
        Ok(masters)
    }

    /// Reserve the whole command before connecting. The two observations
    /// each check the inventory and read at most two values per master.
    /// Each sealed review and commit checks the scope, then reads state.
    /// Include conflict refresh, CAS, verification and the pinned read-back.
    pub(super) fn reserve_apply(&self, context: &NamedContext, limit: usize) -> Result<usize, Error> {
        let count = self.scope(context, usize::MAX)?.len();
        // Three pinned observations, two inventory checks inside Core,
        // one before read-back and one possible write. In addition to its
        // preflight and recheck, Core may refresh after a CAS conflict.
        let (observation, core_reads) = match self.object {
            ConditionalObject::Broker => (1, 3),
            ConditionalObject::Group(_) => (2, 3),
            // Two state reads and up to three checks of the order map.
            ConditionalObject::Topic(_) => (2, 5),
            // A mode preflight, recheck and conflict refresh each read
            // the Topic, the subscription group and the mode.
            ConditionalObject::RequestMode { .. } => (2, 9),
        };
        let per_master = 3 * observation + 3 + 1 + core_reads;
        let required = 2 + per_master * count;
        if required > limit {
            return Err(super::filter::PlanError::Budget {
                required,
                limit,
                symbolic: false,
            }
            .into());
        }
        Ok(limit - required)
    }

    fn legacy_command(&self) -> &'static str {
        match self.object {
            ConditionalObject::Topic(_)
                if !self.unsupported_fields && self.targets.len() == 1 && self.targets.contains_key("perm") =>
            {
                "updateTopicPerm"
            }
            ConditionalObject::Topic(_) => "updateTopic",
            ConditionalObject::Group(_) => "updateSubGroup",
            ConditionalObject::Broker => "updateBrokerConfig",
            ConditionalObject::RequestMode { .. } => "setConsumeMode",
        }
    }
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Undo {
    Reversible,
    Conditional,
    Unavailable,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Block {
    UnsupportedBroker,
    UnsupportedTopicType,
    StaticTopic,
    MissingObject,
    MissingMode,
    Denied,
    Timeout,
    Unavailable,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Change {
    pub(super) current: Option<Value>,
    pub(super) target: Value,
}

#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BrokerChange {
    pub(super) fields: BTreeMap<String, Change>,
    blocked: Option<Block>,
}

/// The normalized review surface. Only the selected field values and logical
/// targets participate. No endpoints, versions, credentials, clocks or notes.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Review {
    pub(super) environment: String,
    pub(super) cluster: String,
    pub(super) object: String,
    pub(super) mode_topic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) action: Option<operation::Action>,
    // Bind confirmations to non-displayable arguments without saving any of them.
    #[serde(skip_serializing_if = "Option::is_none")]
    binding: Option<String>,
    pub(super) brokers: BTreeMap<String, BrokerChange>,
    unsupported_fields: bool,
    pub(super) undo: Undo,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct Digest(String);

pub(super) fn hex_digest(bytes: &[u8]) -> String {
    const DIGITS: &[u8] = b"0123456789abcdef";
    let mut hex = String::with_capacity(2 * bytes.len());
    for &byte in bytes {
        hex.push(DIGITS[(byte >> 4) as usize] as char);
        hex.push(DIGITS[(byte & 15) as usize] as char);
    }
    hex
}

impl Digest {
    pub(super) fn of(review: &impl Serialize) -> Result<Self, Error> {
        let invalid = |_| Error::Unavailable("Could not normalize the plan.");
        let mut canonical = serde_json::to_value(review).map_err(invalid)?;
        canonical.sort_all_objects();
        let bytes = serde_json::to_vec(&canonical).map_err(invalid)?;
        Ok(Self(hex_digest(&Sha256::digest(bytes))))
    }

    pub(super) fn short(&self) -> &str {
        &self.0[..6]
    }

    pub(super) fn full(&self) -> &str {
        &self.0
    }

    /// The operator's prefix selects a reviewed digest. Only the complete
    /// digest can be compared with a freshly observed plan.
    pub(super) fn validate_prefix(expected: &str) -> Result<(), Error> {
        if !(6..=64).contains(&expected.len()) || !expected.bytes().all(|c| c.is_ascii_hexdigit()) {
            return Err(Error::Usage("Use 6 to 64 hexadecimal characters for --expect."));
        }
        Ok(())
    }

    pub(super) fn check_prefix(&self, expected: &str) -> Result<(), Error> {
        Self::check_review(self.full(), expected)
    }

    pub(super) fn check_review(digest: &str, expected: &str) -> Result<(), Error> {
        Self::validate_prefix(expected)?;
        if !digest.starts_with(&expected.to_ascii_lowercase()) {
            return Err(Error::Usage("The digest does not match the reviewed plan."));
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Plan {
    pub(super) review: Review,
    // Ephemeral, typed bases for per-master replacements. Kept out of the
    // normalized review, digest and operation files.
    bases: BTreeMap<String, ConditionalState>,
    digest: Digest,
    // Opaque table counters are observations for the local operation log.
    // They cannot authorize a subsequent conditional write.
    versions: BTreeMap<String, u64>,
    group_attribute_keys: BTreeMap<String, Vec<String>>,
    pins: Option<String>,
    legacy: Option<&'static str>,
}

impl Plan {
    pub(super) async fn preview(
        client: Arc<ClientRuntime>,
        target: &Target,
        request: &Request,
        budget: usize,
    ) -> Result<Self, Error> {
        let Target::Registered(context) = target else {
            return Err(Error::Usage("A change plan requires a registered context. Remove -n."));
        };
        let masters = request.scope(context, budget)?;
        let mut session = open_session(client, target).await?;
        let result = Self::observe(&mut session, context, request, masters).await;
        Box::pin(session.shutdown()).await;
        result
    }

    pub(super) async fn refresh(
        session: &mut ReadAdminSession,
        context: &NamedContext,
        request: &Request,
        budget: usize,
    ) -> Result<Self, Error> {
        Self::observe(session, context, request, request.scope(context, budget)?).await
    }

    async fn observe(
        session: &mut ReadAdminSession,
        context: &NamedContext,
        request: &Request,
        masters: BTreeMap<&str, &str>,
    ) -> Result<Self, Error> {
        if matches!(
            session.check_context_identity(context.request()).await,
            Ok(DoctorStatus::Passed)
        ) {
            let mut states = BTreeMap::new();
            let mut keys = BTreeMap::new();
            for (name, endpoint) in masters {
                let state = session
                    .query_conditional_review_at(endpoint, &request.object)
                    .await
                    .map(|review| {
                        if !review.group_attribute_keys.is_empty() {
                            keys.insert(name.to_owned(), review.group_attribute_keys);
                        }
                        review.state
                    });
                // Preserve the reason without retaining remote diagnostics.
                states.insert(
                    name.to_owned(),
                    state.map_err(|error| {
                        use rocketmq_error::CanonicalCondition as Condition;
                        let condition = error.condition();
                        if matches!(condition, Condition::PermissionDenied | Condition::Unauthenticated) {
                            Block::Denied
                        } else if condition == Condition::DeadlineExceeded {
                            Block::Timeout
                        } else {
                            Block::Unavailable
                        }
                    }),
                );
            }
            Self::from_reads(context.name(), context.request().cluster(), request, states).map(|mut plan| {
                plan.group_attribute_keys = keys;
                plan.pins = Some(recorded::pins(context));
                plan
            })
        } else {
            Err(Error::InventoryChanged)
        }
    }

    fn from_reads(
        environment: &str,
        cluster: &str,
        request: &Request,
        states: BTreeMap<String, Result<ConditionalState, Block>>,
    ) -> Result<Self, Error> {
        if states.is_empty() {
            return Err(Error::InventoryChanged);
        }
        let mut versions = BTreeMap::new();
        let mut bases = BTreeMap::new();
        let mut brokers = BTreeMap::new();
        let mut undo = Undo::Reversible;
        let mut suggest_legacy = request.unsupported_fields;
        for (name, state) in states {
            use ConditionalState as State;
            let mut blocked = match &state {
                Ok(State::Topic { version, .. } | State::Group { version, .. }) => {
                    versions.insert(name.clone(), *version);
                    None
                }
                Ok(State::Broker(config)) => {
                    versions.insert(name.clone(), config.generation);
                    None
                }
                Ok(State::RequestMode(_)) => None,
                Ok(State::Unsupported) => Some(Block::UnsupportedBroker),
                Ok(State::UnsupportedTopicType) => Some(Block::UnsupportedTopicType),
                Ok(State::StaticTopic) => Some(Block::StaticTopic),
                Ok(State::Absent) => Some(Block::MissingObject),
                Err(reason) => Some(*reason),
            };
            let mut fields = BTreeMap::new();
            for (key, &target) in &request.targets {
                let current = state
                    .as_ref()
                    .ok()
                    .and_then(|state| field(&request.object, key)?.current(state));
                if blocked.is_none() && current.is_none() {
                    if matches!(
                        (&request.object, &state),
                        (ConditionalObject::RequestMode { .. }, Ok(State::RequestMode(None)))
                    ) {
                        // A replacement can set a mode, but cannot remove the override.
                        undo = Undo::Unavailable;
                    } else {
                        blocked = Some(Block::Unavailable);
                    }
                }
                if matches!(key.as_str(), "read-queues" | "write-queues")
                    && matches!((current, target), (Some(Value::Number(a)), Value::Number(b)) if b > a)
                {
                    undo = Undo::Conditional;
                }
                fields.insert(key.clone(), Change { current, target });
            }
            if matches!(state, Ok(State::RequestMode(None))) && blocked.is_none() {
                if !fields.contains_key("mode") {
                    blocked = Some(Block::MissingMode);
                } else {
                    // Creating an override requires a complete RequestModeValue.
                    // Show the same zero default as SetConsumeModeRequest, and
                    // include it in the digest only when the override is new.
                    fields.entry("pop-share-queue-num".to_owned()).or_insert(Change {
                        current: None,
                        target: Value::Number(0),
                    });
                }
            }
            suggest_legacy |= matches!(blocked, Some(Block::UnsupportedBroker | Block::UnsupportedTopicType));
            if let Ok(state) = state {
                bases.insert(name.clone(), state);
            }
            brokers.insert(name, BrokerChange { fields, blocked });
        }
        if request.unsupported_fields || brokers.values().any(|b| b.blocked.is_some()) {
            undo = Undo::Unavailable;
        }
        let legacy = if brokers.values().any(|row| row.blocked == Some(Block::StaticTopic))
            && matches!(request.object, ConditionalObject::Topic(_))
        {
            Some("updateStaticTopic")
        } else {
            suggest_legacy.then(|| request.legacy_command())
        };
        let review = Review {
            environment: environment.to_owned(),
            cluster: cluster.to_owned(),
            object: match request.address.object() {
                // The unqualified primary, ID zero and /config select one object.
                Object::Broker { name, .. } => format!("broker/{name}/config"),
                other => other.to_string(),
            },
            action: None,
            binding: None,
            mode_topic: match &request.object {
                ConditionalObject::RequestMode { topic, .. } => Some(topic.clone()),
                _ => None,
            },
            brokers,
            unsupported_fields: request.unsupported_fields,
            undo,
        };
        Ok(Self {
            digest: Digest::of(&review)?,
            review,
            bases,
            versions,
            group_attribute_keys: BTreeMap::new(),
            pins: None,
            legacy,
        })
    }

    pub(super) fn observed(&self, name: &str) -> Option<(&BrokerChange, Option<u64>)> {
        let row = self.review.brokers.get(name)?;
        matches!(row.blocked, None | Some(Block::MissingMode)).then_some((row, self.versions.get(name).copied()))
    }

    pub(super) fn digest(&self) -> &Digest {
        &self.digest
    }

    pub(super) fn is_executable(&self) -> bool {
        let blocked_undo =
            matches!(self.review.action, Some(operation::Action::Undo { .. })) && self.review.undo == Undo::Unavailable;
        !self.review.unsupported_fields
            && !blocked_undo
            && self.review.brokers.values().all(|row| row.blocked.is_none())
    }

    /// Preserve deterministic first-Broker order and compare complete typed
    /// bases, so different unselected fields never share a replacement.
    pub(super) fn groups(&self) -> Result<Vec<(patch::Patch, Vec<&str>)>, Error> {
        let mut groups: Vec<(patch::Patch, Vec<&str>)> = Vec::new();
        for (name, row) in &self.review.brokers {
            let patch = self
                .bases
                .get(name)
                .and_then(|state| patch::Patch::new(state, row))
                .ok_or(Error::Usage("The plan is blocked or changed. Review it again."))?;
            if let Some((_, group)) = groups.iter_mut().find(|(candidate, _)| *candidate == patch) {
                group.push(name);
            } else {
                groups.push((patch, vec![name]));
            }
        }
        Ok(groups)
    }

    pub(super) fn verify(&self, reviewed: &Digest, expected: &str) -> Result<(), Error> {
        reviewed.check_prefix(expected)?;
        if !self.is_executable() || self.digest() != reviewed {
            return Err(Error::Usage("The plan is blocked or changed. Review it again."));
        }
        Ok(())
    }
}
