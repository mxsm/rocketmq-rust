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

//! A NameServer order map is shared and has no CAS. Preserve unselected
//! entries and compare the reviewed map again immediately before writing.

use std::collections::BTreeMap;

use super::{
    classify, failed, DefaultMQAdminExt, DoctorRequest, MQAdminMutationExt, ReviewedTopicTarget,
    TopicConfigFieldsPatch, TopicReviewError, TopicUpdateOutcome, TopicUpdateStep, ACKNOWLEDGED, UNCHANGED,
};

/// Queue counts in the reviewed NameServer order map for one logical broker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewedOrderEntry {
    pub before: Option<u32>,
    pub desired: Option<u32>,
}

type Entries = BTreeMap<String, u32>;

pub(super) struct OrderReview {
    before: Entries,
    desired: Entries,
}

async fn read(admin: &DefaultMQAdminExt, topic: &str) -> Result<Entries, TopicReviewError> {
    let value = admin
        .mutation_order_topic_config(topic.into())
        .await
        .map_err(|_| TopicReviewError::Unavailable)?;
    // Only names present in scope.pins() can survive preflight. Use the
    // same parser as the field editor, including support for dotted names.
    crate::core::topic::parse_order(value.map(|value| value.to_string())).map_err(|_| TopicReviewError::OutOfScope)
}

impl OrderReview {
    pub(super) async fn prepare(
        admin: &DefaultMQAdminExt,
        scope: &DoctorRequest,
        topic: &str,
        targets: &mut [ReviewedTopicTarget],
        patch: TopicConfigFieldsPatch,
    ) -> Result<Option<Self>, TopicReviewError> {
        let needs_order = |row: &ReviewedTopicTarget| {
            patch.order.is_some() || row.desired.order && (row.current.is_none() || patch.write_queue_nums.is_some())
        };
        if !targets.iter().any(needs_order) {
            return Ok(None);
        }
        let before = read(admin, topic).await?;
        // A whole-map PUT must never include entries from a different cluster.
        if before.keys().any(|name| !scope.pins().contains_key(name)) {
            return Err(TopicReviewError::OutOfScope);
        }
        let mut desired = before.clone();
        for row in targets {
            // A queue-only patch on a mixed ordered/unordered cluster must
            // not repair unrelated map entries on the unordered brokers.
            if !needs_order(row) {
                continue;
            }
            let name = &row.broker_name;
            let queues = row.desired.order.then_some(row.desired.write_queue_nums);
            row.order = Some(ReviewedOrderEntry {
                before: before.get(name).copied(),
                desired: queues,
            });
            if let Some(count) = queues {
                desired.insert(name.clone(), count);
            } else {
                desired.remove(name);
            }
        }
        Ok(Some(Self { before, desired }))
    }

    pub(super) async fn check(&self, admin: &DefaultMQAdminExt, topic: &str) -> Result<(), TopicUpdateStep> {
        match read(admin, topic).await {
            Ok(current) if current == self.before => Ok(()),
            Ok(_) => Err(TopicUpdateStep {
                outcome: TopicUpdateOutcome::Conflict,
                detail: "Order map changed. Review it again.",
            }),
            Err(_) => Err(failed("Could not verify order map. Not sent.")),
        }
    }

    pub(super) async fn commit(&self, admin: &DefaultMQAdminExt, topic: &str) -> TopicUpdateStep {
        if let Err(step) = self.check(admin, topic).await {
            return step;
        }
        if self.desired == self.before {
            return UNCHANGED;
        }
        let outcome = if self.desired.is_empty() {
            admin.delete_order_topic_config(topic.into()).await
        } else {
            let value = self
                .desired
                .iter()
                .map(|(name, count)| format!("{name}:{count}"))
                .collect::<Vec<_>>()
                .join(";");
            admin.upsert_order_topic_config(topic.into(), value.into(), true).await
        };
        match outcome {
            Ok(()) => ACKNOWLEDGED,
            Err(error) => classify(&error),
        }
    }
}
