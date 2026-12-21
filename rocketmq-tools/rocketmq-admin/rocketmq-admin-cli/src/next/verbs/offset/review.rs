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

//! The read session is authoritative for retention, actual table positions
//! and peer identity. Discovery and all observations are repeated on approval.

use super::*;
use crate::next::plan::offset_identity;
use crate::next::verbs::clients;
use rocketmq_admin_core::core::supervised_mutation::OffsetResetPreviewRow;
use rocketmq_admin_core::read_client_adapter::offset_plan::{PlanError, QueuePreview};

const DRIFT: Error = Error::Unavailable("Offset evidence changed. Review every queue again before applying.");
const REVIEW: Error = Error::Unavailable("The offset review changed, does not match the live plan or expired.");

fn failure(error: PlanError) -> Error {
    match error {
        PlanError::Budget { .. } => Error::Budget,
        PlanError::Changed => DRIFT,
        PlanError::MasterMismatch | PlanError::RouteMismatch => Error::InventoryChanged,
        PlanError::TargetLimit => Error::Usage("Offset plans are limited to 1,000 queues."),
        PlanError::Invalid
        | PlanError::MissingTopic
        | PlanError::StaticTopic
        | PlanError::Denied
        | PlanError::Cancelled
        | PlanError::Timeout
        | PlanError::Unavailable
        | PlanError::Malformed => {
            Error::Unavailable("Cannot establish the complete pinned offset plan. No writes were sent.")
        }
    }
}

fn row(queue: &QueuePreview, target: i64) -> Result<OffsetResetPreviewRow, Error> {
    let current = queue.current.ok_or(DRIFT)?;
    let delta = target.checked_sub(current).ok_or(DRIFT)?;
    Ok(OffsetResetPreviewRow {
        broker_name: queue.broker.clone(),
        queue_id: queue.queue_id,
        current_offset: current,
        planned_offset: target,
        delta,
        changed: delta != 0,
    })
}

fn restore_rows(
    evidence: &[QueuePreview],
    verified: &[OffsetResetTargetReport],
) -> Result<Vec<OffsetResetPreviewRow>, Error> {
    let index = evidence
        .iter()
        .map(|q| ((&q.broker, q.queue_id), q))
        .collect::<BTreeMap<_, _>>();
    verified.iter().map(|report| {
        let q = *index.get(&(&report.broker_name, report.queue_id)).ok_or(DRIFT)?;
        let current = q.current.ok_or(DRIFT)?;
        if current != report.planned_offset && current != report.expected_offset {
            return Err(Error::Unavailable("A committed offset changed since the recorded write. Stop consumers and review the current positions."));
        }
        let (min, max) = q.minimum.zip(q.maximum).ok_or(DRIFT)?;
        if !(min..=max).contains(&report.expected_offset) {
            return Err(Error::Unavailable("A recorded offset is outside the retained queue range. No restoration is safe."));
        }
        row(q, report.expected_offset)
    }).collect()
}

impl Command<'_> {
    pub(super) async fn observe(&self, reader: &mut ReadAdminSession, limit: usize) -> Result<Preview, Error> {
        let pins = self.context().request();
        let issued = Utc::now().timestamp_millis();
        match &self.intent {
            Intent::Rewind { plan, review } => {
                let live = reader
                    .preview_rewind_budgeted(pins, plan.request(), limit, std::future::pending())
                    .await
                    .map_err(failure)?;
                let output = plan.output(&live);
                if !live.eligible() {
                    return Ok(Preview {
                        plan: Some(output),
                        check: Err(
                            "A queue lacks stable committed-offset, conditional-write or retention evidence. Inspect every blocker before planning again.",
                        ),
                    });
                }
                let expires = match review {
                    None => issued.saturating_add(300_000),
                    Some(file) => plan
                        .verify_review(
                            &live,
                            self.context().name(),
                            file.bytes.as_bytes(),
                            Utc::now().timestamp_millis(),
                        )
                        .map_err(|_| REVIEW)?,
                };
                let evidence = live.rows();
                let action = OffsetAction {
                    group: self.group.clone(),
                    topic: self.topic.clone(),
                    requested: Some(output.rewind_to.clone()),
                    source: None,
                    identity: offset_identity(live.route_fingerprint(), evidence)?,
                    comparison: live.comparison_digest().map_err(failure)?,
                    rows: evidence
                        .iter()
                        .map(|q| row(q, q.effective.ok_or(DRIFT)?))
                        .collect::<Result<_, _>>()?,
                };
                let check = self.check(action, evidence, issued, expires, 4 + 3 * evidence.len())?;
                Ok(Preview {
                    plan: Some(output),
                    check: Ok(check),
                })
            }
            Intent::Restore {
                source,
                identity,
                verified,
            } => {
                let masters = pins.masters().count();
                let live = reader
                    .observe_offset_positions(
                        pins,
                        &self.group,
                        &self.topic,
                        limit.checked_sub(masters).ok_or(Error::Budget)?,
                        std::future::pending(),
                    )
                    .await
                    .map_err(failure)?;
                if !live.eligible() {
                    return Err(Error::Unavailable(
                        "Cannot prove current committed offsets and retention on every pinned queue.",
                    ));
                }
                let evidence = live.rows();
                if offset_identity(live.route_fingerprint(), evidence)? != *identity {
                    return Err(Error::InventoryChanged);
                }
                let action = OffsetAction {
                    group: self.group.clone(),
                    topic: self.topic.clone(),
                    requested: None,
                    source: Some(source.clone()),
                    identity: identity.clone(),
                    comparison: live.comparison_digest().map_err(failure)?,
                    rows: restore_rows(evidence, verified)?,
                };
                // The conditional table probes already require an existing
                // group on every Broker. Check all clients, even on a Broker
                // with no successful writes in the original operation.
                let mut scope = change::pinned_scope(self.context(), masters);
                let active = clients::connections(reader, &mut scope, &self.group).await?;
                if active.partial || scope.truncated {
                    return Err(Error::Unavailable(
                        "Cannot prove that the group is offline on every Broker.",
                    ));
                }
                if !active.clients.is_empty() {
                    return Err(Error::Unavailable(
                        "The group has online clients. Stop all group members before undoing offsets.",
                    ));
                }
                let check = self.check(
                    action,
                    evidence,
                    issued,
                    issued.saturating_add(300_000),
                    4 + 3 * evidence.len() + masters,
                )?;
                Ok(Preview {
                    plan: None,
                    check: Ok(check),
                })
            }
        }
    }

    fn check(
        &self,
        mut action: OffsetAction,
        evidence: &[QueuePreview],
        issued: i64,
        expires: i64,
        calls: usize,
    ) -> Result<Check, Error> {
        let mut masters = BTreeMap::new();
        for q in evidence {
            let fingerprint = q.master_fingerprint.as_deref().ok_or(DRIFT)?;
            let entry = masters.entry(q.broker.clone()).or_insert_with(|| Master {
                queues: 0,
                fingerprint: fingerprint.to_owned(),
            });
            if entry.fingerprint != fingerprint {
                return Err(Error::InventoryChanged);
            }
            entry.queues += 1;
        }
        action
            .rows
            .sort_by(|a, b| (&a.broker_name, a.queue_id).cmp(&(&b.broker_name, b.queue_id)));
        Ok(Check {
            record: RecordedPlan::offsets(self.context(), action)?,
            masters,
            issued,
            expires,
            calls,
        })
    }
}
