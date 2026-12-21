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

//! Reconstruct a read selection, never a write authorization, from a receipt.
//! Undo targets may differ per Broker even when the original set was uniform.

use std::ops::Range;

use super::operation::Action;
use super::*;
use crate::next::ops::{Outcome, Results};

pub(in crate::next) struct Baseline {
    pub(in crate::next) id: String,
    pub(in crate::next) request: Request,
    pub(in crate::next) excluded: BTreeMap<String, Outcome>,
    original: RecordedPlan,
}

impl Review {
    /// A failed attempt to install a first mode override must not hide
    /// reversible edits to existing overrides on the other primaries.
    pub(in crate::next) fn undo_after(&self, receipts: &Results) -> Undo {
        if self.undo == Undo::Unavailable
            && self.action.is_none()
            && self.mode_topic.is_some()
            && receipts.values().any(|r| r.outcome == Outcome::Verified)
            && receipts
                .iter()
                .filter(|(_, r)| r.outcome == Outcome::Verified)
                .all(|(name, _)| {
                    self.brokers
                        .get(name)
                        .is_some_and(|row| row.fields.values().all(|v| v.current.is_some()))
                })
        {
            Undo::Reversible
        } else {
            self.undo
        }
    }
}

impl Baseline {
    pub(in crate::next) fn new(id: String, original: RecordedPlan, receipts: Results) -> Result<Self, Error> {
        let saved = &original.review;
        if saved.undo_after(&receipts) == Undo::Unavailable || !matches!(saved.action, None | Some(Action::Undo { .. }))
        {
            return Err(Error::Usage(
                "This operation cannot be undone automatically. Inspect it with get op/ID.",
            ));
        }
        let mut request = original
            .request()
            .ok_or(Error::Unavailable("Cannot verify the recorded fields."))?;
        let mut excluded = BTreeMap::new();
        request.brokers.clear();
        for (name, row) in &saved.brokers {
            let outcome = receipts
                .get(name)
                .ok_or(Error::Unavailable("Incomplete operation receipt."))?
                .outcome;
            if outcome != Outcome::Verified {
                excluded.insert(name.clone(), outcome);
            } else if row.fields.values().all(|c| c.current == Some(c.target)) {
                excluded.insert(name.clone(), Outcome::Unchanged);
            } else if row.fields.values().any(|c| c.current.is_none()) {
                return Err(Error::Usage("Cannot remove a newly created request-mode override."));
            } else {
                request.brokers.insert(name.clone());
            }
        }
        // An empty selection means every master to set. Do not reinterpret it.
        if request.brokers.is_empty() {
            return Err(Error::Usage("The receipt has no verified field changes to undo."));
        }
        Ok(Self {
            id,
            request,
            excluded,
            original,
        })
    }

    pub(in crate::next) fn address(&self) -> &Address {
        &self.request.address
    }

    pub(in crate::next) fn budget(&self, context: &NamedContext, limit: usize, apply: bool) -> Result<usize, Error> {
        if !self.original.matches(context) {
            return Err(Error::InventoryChanged);
        }
        if apply {
            self.request.reserve_apply(context, limit)
        } else {
            let count = self.request.scope(context, limit)?.len();
            let per_master = if matches!(self.request.object, ConditionalObject::Broker) {
                1
            } else {
                2
            };
            Ok(limit - 1 - per_master * count)
        }
    }
}

#[derive(Serialize, Debug, Eq, PartialEq, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub(in crate::next) enum Decision {
    Restore,
    Skip,
    Conflict,
    Unknown,
}

#[derive(Serialize, Debug)]
pub(in crate::next) struct Comparison {
    pub(in crate::next) before: Value,
    pub(in crate::next) after: Value,
    pub(in crate::next) current: Option<Value>,
    pub(in crate::next) decision: Decision,
}

impl Comparison {
    fn new(before: Value, after: Value, current: Option<Value>) -> Self {
        let decision = match current {
            Some(value) if value == before => Decision::Skip,
            Some(value) if value == after => Decision::Restore,
            Some(_) => Decision::Conflict,
            None => Decision::Unknown,
        };
        Self {
            before,
            after,
            current,
            decision,
        }
    }
}

pub(in crate::next) struct Inverse {
    pub(in crate::next) plan: Plan,
    pub(in crate::next) comparisons: BTreeMap<String, BTreeMap<String, Comparison>>,
    pub(in crate::next) ranges: BTreeMap<String, Range<u32>>,
    pub(in crate::next) stop_writes: bool,
    pub(in crate::next) writes_stopped: bool,
    pub(in crate::next) need_step_three: bool,
}

impl Inverse {
    /// A blocked preview is useful evidence, never an approval for a later
    /// plan whose conflict disappeared or whose queues finished draining.
    pub(in crate::next) fn block(&mut self, reason: &str, queues: &impl Serialize) -> Result<(), Error> {
        let review = &mut self.plan.review;
        review.undo = Undo::Unavailable;
        review.binding = Some(Digest::of(&(reason, &self.comparisons, queues))?.0);
        self.plan.digest = Digest::of(review)?;
        Ok(())
    }
}

impl Plan {
    /// The original targets were used only to name fields for the read. Build
    /// new, per-master replacements exclusively from verified before values.
    pub(in crate::next) fn inverse(mut self, baseline: &Baseline, step: Option<u8>) -> Result<Inverse, Error> {
        let mut comparisons = BTreeMap::new();
        let mut ranges = BTreeMap::new();
        let mut stop_writes = true;
        let mut writes_stopped = true;
        let mut need_step_three = false;
        let mut undo = Undo::Reversible;
        for (name, row) in &mut self.review.brokers {
            let original = baseline
                .original
                .review
                .brokers
                .get(name)
                .ok_or(Error::InventoryChanged)?;
            let mut fields = BTreeMap::new();
            let mut compared = BTreeMap::new();
            for (key, change) in &original.fields {
                let before = change.current.ok_or(Error::Usage("No recorded value to restore."))?;
                if before == change.target {
                    continue;
                }
                let current = row.fields.get(key).and_then(|entry| entry.current);
                let check = Comparison::new(before, change.target, current);
                if check.decision == Decision::Restore {
                    fields.insert(
                        key.clone(),
                        Change {
                            current,
                            target: before,
                        },
                    );
                }
                compared.insert(key.clone(), check);
            }
            if let Some(ConditionalState::Topic { config, .. }) = self.bases.get(name)
                && let Some(Change {
                    target: Value::Number(count),
                    ..
                }) = fields.get("read-queues")
                && *count < u64::from(config.read_queue_nums)
            {
                let target = u32::try_from(*count).map_err(|_| Error::Usage("Invalid read queue count."))?;
                ranges.insert(name.clone(), target..config.read_queue_nums);
                let writes = config.write_queue_nums;
                let final_writes = match fields.get("write-queues") {
                    Some(Change {
                        target: Value::Number(end),
                        ..
                    }) => *end,
                    _ => u64::from(writes),
                };
                stop_writes &= final_writes <= *count;
                writes_stopped &= writes <= target;
                need_step_three |= compared
                    .get("write-queues")
                    .is_some_and(|v| v.decision == Decision::Skip && matches!(v.after,Value::Number(n) if n>*count));
            }
            if step == Some(1) {
                fields.retain(|key, change| {
                    key == "write-queues"
                        && ranges.contains_key(name)
                        && matches!((change.current, change.target), (Some(Value::Number(a)),Value::Number(b)) if a>b)
                });
            }
            if fields.iter().any(|(key, c)| {
                matches!(key.as_str(), "read-queues" | "write-queues")
                    && matches!((c.current,c.target),(Some(Value::Number(a)),Value::Number(b)) if a<b)
            }) {
                undo = Undo::Conditional;
            }
            row.fields = fields;
            comparisons.insert(name.clone(), compared);
        }

        self.review.brokers.retain(|_, row| !row.fields.is_empty());
        self.versions.retain(|name, _| self.review.brokers.contains_key(name));
        self.group_attribute_keys
            .retain(|name, _| self.review.brokers.contains_key(name));
        self.review.action = Some(Action::Undo {
            source: baseline.id.clone(),
            step,
        });
        self.review.undo = undo;
        self.digest = Digest::of(&self.review)?;
        Ok(Inverse {
            plan: self,
            comparisons,
            ranges,
            stop_writes,
            writes_stopped,
            need_step_three,
        })
    }
}
