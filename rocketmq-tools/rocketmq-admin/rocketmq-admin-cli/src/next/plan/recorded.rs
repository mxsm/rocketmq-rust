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

//! A durable projection of an executable review. A record is evidence only.
//! Reconstruct a *read* request from its allowlisted fields, never a Plan,
//! credential, endpoint, session or mutation token.

use rocketmq_admin_core::core::config_state::ConditionalReview;

use super::operation::Action;
use super::*;

mod log_level;
mod offsets;
pub(in crate::next) use log_level::LogLevelAction;
pub(in crate::next) use offsets::{OffsetAction, offset_identity};

/// Bind the log to the original registration without storing its endpoints.
/// A context with the same name but new pins must not redirect a recovery read.
pub(super) fn pins(context: &NamedContext) -> String {
    let request = context.request();
    let mut digest = Sha256::new();
    // All components are validated identifiers or canonical endpoints without
    // NUL. DoctorRequest enumerates masters in logical name order.
    digest.update([u8::from(context.requires_tls())]);
    for s in [context.name(), request.cluster(), request.nameserver(), request.topic()] {
        digest.update(s.as_bytes());
        digest.update([0]);
    }
    for name in request.masters() {
        digest.update(name.as_bytes());
        digest.update([0]);
        if let Some(endpoint) = request.master_address(name) {
            digest.update(endpoint.as_bytes());
        }
        digest.update([0]);
    }
    hex_digest(&digest.finalize())
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::next) struct RecordedPlan {
    pub(in crate::next) review: Review,
    pub(in crate::next) versions: BTreeMap<String, u64>,
    pub(in crate::next) group_attribute_keys: BTreeMap<String, Vec<String>>,
    digest: String,
    pins: String,
}

fn identifier(name: &str) -> bool {
    !name.is_empty() && name.len() <= 127 && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-%".contains(&b))
}

impl RecordedPlan {
    pub(in crate::next) fn capture(plan: &Plan) -> Option<Self> {
        if !plan.is_executable() {
            return None;
        }
        let saved = Self {
            review: plan.review.clone(),
            versions: plan.versions.clone(),
            digest: plan.digest.full().to_owned(),
            group_attribute_keys: plan.group_attribute_keys.clone(),
            pins: plan.pins.clone()?,
        };
        saved.valid().then_some(saved)
    }

    pub(in crate::next) fn matches(&self, context: &NamedContext) -> bool {
        context.name() == self.review.environment
            && context.request().cluster() == self.review.cluster
            && pins(context) == self.pins
    }

    pub(in crate::next) fn digest(&self) -> &str {
        &self.digest
    }

    // Validate file contents before displaying anything or resolving a context.
    // The digest checks consistency, not authorship of this local file.
    pub(in crate::next) fn valid(&self) -> bool {
        if let Some(action) = self.log_level_action() {
            return self.address().is_some()
                && self.versions.is_empty()
                && self.group_attribute_keys.is_empty()
                && action.valid(&self.review);
        }
        if let Some(action) = self.offset_action() {
            return self.address().is_some()
                && self.review.undo == Undo::Conditional
                && self.review.mode_topic.is_none()
                && self.versions.is_empty()
                && self.group_attribute_keys.is_empty()
                && action.valid(&self.review);
        }
        if let Some(Action::Run { operation }) = &self.review.action {
            return self.address().is_some_and(|address| {
                self.versions.is_empty()
                    && self.group_attribute_keys.is_empty()
                    && self.review.brokers.values().all(|row| row.fields.is_empty())
                    && operation.valid_for(&address, &self.review)
            });
        }
        self.request().is_some()
    }

    fn address(&self) -> Option<Address> {
        let review = &self.review;
        let qualified = format!("{}:{}", review.environment, review.object)
            .parse::<Address>()
            .ok()?;
        if qualified.environment() != Some(review.environment.as_str())
            || !identifier(&review.cluster)
            || review
                .brokers
                .iter()
                .any(|(name, row)| !identifier(name) || row.blocked.is_some())
            || review
                .binding
                .as_ref()
                .is_some_and(|s| s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()))
            || review.binding.is_some() != matches!(review.action, Some(Action::Run { .. } | Action::Rm { .. }))
            || (matches!(
                review.action,
                Some(Action::LogLevel(_) | Action::Run { .. } | Action::New { .. } | Action::Rm { .. })
            ) && (review.undo != Undo::Unavailable || review.mode_topic.is_some() || qualified.has_facet()))
            || review.unsupported_fields
            || !(1..=MAX_CONFIG_STATE_BROKERS).contains(&review.brokers.len())
            || self.pins.len() != 64
            || !self.pins.bytes().all(|b| b.is_ascii_hexdigit())
            || Digest::of(review).ok()?.full() != self.digest
        {
            return None;
        }
        Some(qualified)
    }

    pub(in crate::next) fn request(&self) -> Option<Request> {
        let review = &self.review;
        let qualified = self.address()?;
        let create = matches!(review.action, Some(Action::New { .. }));
        let remove = matches!(review.action, Some(Action::Rm { .. }));
        let inverse = matches!(review.action, Some(Action::Undo { .. }));
        if let Some(Action::Undo { source, step }) = &review.action {
            if source.len() != 8
                || !source.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                || review.undo == Undo::Unavailable
                || (step.is_some() && (!matches!(qualified.object(), Object::Topic(_)) || !matches!(step, Some(1 | 3))))
            {
                return None;
            }
        } else if let Some(action) = &review.action {
            let target = operation::object(&qualified).ok()?;
            if let Action::New { like: Some(source) } = action {
                let origin = source.parse::<Address>().ok()?;
                if origin.environment().is_none()
                    || std::mem::discriminant(&operation::object(&origin).ok()?) != std::mem::discriminant(&target)
                {
                    return None;
                }
            }
            if (!create && !remove) || (create && !self.group_attribute_keys.is_empty()) {
                return None;
            }
            for row in review.brokers.values() {
                if row.fields.len() != operation::keys(&target).len() {
                    return None;
                }
                for &key in operation::keys(&target) {
                    let change = row.fields.get(key)?;
                    if create {
                        if change.current.is_some()
                            || field(&target, key)?.parse(&change.target.to_string()).ok()?? != change.target
                        {
                            return None;
                        }
                    } else if change.current.is_none() || change.target != Value::Absent {
                        return None;
                    }
                }
            }
        }
        // A new request-mode override can have an implicit zero share count
        // on just one master. Read the union, then compare each master's own fields.
        let mut union = BTreeMap::new();
        for row in review.brokers.values() {
            if row.fields.is_empty() {
                return None;
            }
            for (key, change) in &row.fields {
                // A recovery read only uses the field names. Creates can copy
                // different configurations, deletions can have different bases.
                let value = if remove { change.current? } else { change.target };
                if union
                    .insert(key.as_str(), value)
                    .is_some_and(|v| review.action.is_none() && v != value)
                {
                    return None;
                }
            }
        }
        let values: Vec<_> = union.iter().map(|(key, value)| (*key, value.to_string())).collect();
        let targets: Vec<_> = values.iter().map(|(key, text)| (*key, text.as_str())).collect();
        let names: Vec<_> = review.brokers.keys().cloned().collect();
        let request = Request::new(&qualified, review.mode_topic.as_deref(), &names, &targets).ok()?;
        let mode = matches!(request.object, ConditionalObject::RequestMode { .. });
        if request.unsupported_fields
            || ((mode || create) && !self.versions.is_empty())
            || (!mode && !create && !self.versions.keys().eq(review.brokers.keys()))
            || (!matches!(request.object, ConditionalObject::Group(_)) && !self.group_attribute_keys.is_empty())
        {
            return None;
        }
        for (name, keys) in &self.group_attribute_keys {
            if !review.brokers.contains_key(name)
                || keys.len() > ConditionalReview::MAX_GROUP_ATTRIBUTE_KEYS
                || keys.windows(2).any(|pair| pair[0] >= pair[1])
                || !keys
                    .iter()
                    .all(|key| ConditionalReview::accepts_group_attribute_key(key))
            {
                return None;
            }
        }
        for row in review.brokers.values() {
            for (key, change) in &row.fields {
                if review.action.is_none() && request.targets.get(key) != Some(&change.target) {
                    return None;
                }
                if inverse
                    && (change.current.is_none()
                        || change.current == Some(change.target)
                        || field(&request.object, key)?.parse(&change.target.to_string()).ok()?? != change.target)
                {
                    return None;
                }
                if let Some(current) = change.current {
                    if field(&request.object, key)?.parse(&current.to_string()).ok()?? != current {
                        return None;
                    }
                } else if !mode && !create {
                    return None;
                }
            }
        }
        Some(request)
    }
}
