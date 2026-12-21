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

//! Offset reviews have a distinct per-queue evidence set. Keep route identity
//! separate from positions so undo can compare the same masters after a write.

use rocketmq_admin_core::core::supervised_mutation::{MAX_OFFSET_RESET_TARGETS, OffsetResetPreviewRow};
use rocketmq_admin_core::diagnostics::OffsetPlan;
use rocketmq_admin_core::read_client_adapter::offset_plan::{QueuePreview, validate_rewind_scope};

use super::*;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::next) struct OffsetAction {
    pub(in crate::next) group: String,
    pub(in crate::next) topic: String,
    pub(in crate::next) requested: Option<String>,
    pub(in crate::next) source: Option<String>,
    pub(in crate::next) comparison: String,
    pub(in crate::next) identity: String,
    pub(in crate::next) rows: Vec<OffsetResetPreviewRow>,
}

fn hex(s: &str, len: usize) -> bool {
    s.len() == len && s.bytes().all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

pub(in crate::next) fn offset_identity(route: &str, rows: &[QueuePreview]) -> Result<String, Error> {
    if !hex(route, 64) || !(1..=MAX_OFFSET_RESET_TARGETS).contains(&rows.len()) {
        return Err(Error::InventoryChanged);
    }
    let mut masters = BTreeMap::new();
    for row in rows {
        let proof = row
            .master_fingerprint
            .as_deref()
            .filter(|s| hex(s, 64))
            .ok_or(Error::InventoryChanged)?;
        if masters.insert((&row.broker, row.queue_id), proof).is_some() {
            return Err(Error::InventoryChanged);
        }
    }
    let targets: Vec<_> = masters.into_iter().collect();
    Ok(Digest::of(&("offset-identity/v1", route, targets))?.full().to_owned())
}

impl OffsetAction {
    pub(super) fn valid(&self, review: &Review) -> bool {
        if review.object != format!("group/{}", self.group)
            || !hex(&self.identity, 64)
            || !hex(&self.comparison, 64)
            || !(1..=MAX_OFFSET_RESET_TARGETS).contains(&self.rows.len())
            || review.brokers.values().any(|b| !b.fields.is_empty())
        {
            return false;
        }
        let rewind = match (&self.requested, &self.source) {
            (Some(time), None) => {
                if OffsetPlan::try_new(&review.cluster, &self.group, &self.topic, time).is_err() {
                    return false;
                }
                true
            }
            (None, Some(id)) => {
                if !hex(id, 8) || validate_rewind_scope(&review.cluster, &self.group, &self.topic).is_err() {
                    return false;
                }
                false
            }
            _ => return false,
        };

        // The reset covers each readable queue. A restore can be sparse
        // when the original command only verified a subset of the writes.
        let mut expected = review.brokers.keys();
        let mut previous: Option<(&String, i32)> = None;
        for row in &self.rows {
            let key = (&row.broker_name, row.queue_id);
            if previous.is_some_and(|last| last >= key)
                || !(0..MAX_OFFSET_RESET_TARGETS as i32).contains(&row.queue_id)
                || row.current_offset < 0
                || row.planned_offset < 0
                || row.planned_offset.checked_sub(row.current_offset) != Some(row.delta)
                || row.changed != (row.delta != 0)
                || rewind && row.delta > 0
            {
                return false;
            }
            if let Some((_, id)) = previous.filter(|(name, _)| *name == key.0) {
                if rewind && row.queue_id != id + 1 {
                    return false;
                }
            } else if expected.next() != Some(key.0) || rewind && row.queue_id != 0 {
                return false;
            }
            previous = Some(key);
        }
        expected.next().is_none()
    }
}

impl RecordedPlan {
    pub(in crate::next) fn offsets(context: &NamedContext, action: OffsetAction) -> Result<Self, Error> {
        let mut brokers = BTreeMap::new();
        for row in &action.rows {
            if context.request().master_address(&row.broker_name).is_none() {
                return Err(Error::InventoryChanged);
            }
            brokers.entry(row.broker_name.clone()).or_insert_with(|| BrokerChange {
                fields: BTreeMap::new(),
                blocked: None,
            });
        }
        if action.source.is_none() && brokers.len() != context.request().masters().len() {
            return Err(Error::InventoryChanged);
        }
        let review = Review {
            environment: context.name().to_owned(),
            cluster: context.request().cluster().to_owned(),
            object: format!("group/{}", action.group),
            mode_topic: None,
            action: Some(Action::Offset(Box::new(action))),
            binding: None,
            brokers,
            unsupported_fields: false,
            undo: Undo::Conditional,
        };
        let saved = Self {
            digest: Digest::of(&review)?.full().to_owned(),
            review,
            versions: BTreeMap::new(),
            group_attribute_keys: BTreeMap::new(),
            pins: pins(context),
        };
        saved
            .valid()
            .then_some(saved)
            .ok_or(Error::Unavailable("The offset review is inconsistent."))
    }

    pub(in crate::next) fn offset_action(&self) -> Option<&OffsetAction> {
        match &self.review.action {
            Some(Action::Offset(action)) => Some(action),
            _ => None,
        }
    }
}
