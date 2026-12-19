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

//! Each plan covers exactly one validated master. Offset plans are split
//! into individual conditional writes only after rechecking every queue.

use super::super::topic_review::{CONFLICT, UNCHANGED};
use super::scope::Master;
use super::{
    supervised, ChangeDiff, ChangeReviewError, MutationAdminSession, ReviewChange, TopicUpdateStep, TopicUpdateTracker,
};
use crate::client_adapter::services::topic::report::{failed, ACKNOWLEDGED, UNCONFIRMED};
use crate::core::supervised_mutation::*;
use crate::read_client_adapter::{offset_plan, DoctorRequest};

pub(super) enum ReadError {
    Changed,
    Blocked(offset_plan::Blocker),
    Unavailable,
}

impl From<ReadError> for ChangeReviewError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Blocked(reason) => Self::OffsetBlocked(reason),
            ReadError::Changed | ReadError::Unavailable => Self::Unavailable,
        }
    }
}

pub(super) enum Plan {
    Group(SubscriptionGroupMutationPlan),
    Mode(RequestModeMutationPlan),
    Config(BrokerMutationConfigPlan, BrokerMutationConfigPatch),
    Offset(OffsetResetPlan, String),
}

impl Plan {
    pub(super) async fn read(
        session: &MutationAdminSession,
        pins: &DoctorRequest,
        master: &Master,
        change: &ReviewChange,
        instances: &mut offset_plan::MasterInstances,
    ) -> Result<Self, ReadError> {
        use ReadError::Unavailable;
        let admin = &session.inner.inner;
        let seal = session.plan_seal.clone();
        let cluster = pins.cluster().to_owned();
        let masters = vec![(master.name.clone(), master.address.as_str().into())];
        let plan = match change {
            ReviewChange::Group { group, replacement } => {
                let plan = supervised::preflight_group_on_masters(
                    admin,
                    seal,
                    cluster,
                    group.clone(),
                    replacement.clone(),
                    masters,
                )
                .await
                .map_err(|_| Unavailable)?;
                if !plan.failures.is_empty()
                    || plan
                        .targets
                        .iter()
                        .any(|target| matches!(target.state, ExpectedState::Absent) != target.current.is_none())
                {
                    return Err(Unavailable);
                }
                Self::Group(plan)
            }
            ReviewChange::Mode {
                topic,
                group,
                replacement,
            } => {
                let request = RequestModePreflightRequest {
                    cluster,
                    topic: topic.clone(),
                    consumer_group: group.clone(),
                    replacement: *replacement,
                };
                let plan = supervised::preflight_mode_on_masters(admin, seal, request, masters)
                    .await
                    .map_err(|_| Unavailable)?;
                if !plan.failures.is_empty() {
                    return Err(Unavailable);
                }
                Self::Mode(plan)
            }
            ReviewChange::Config(patch) => {
                let plan = supervised::preflight_config_on_masters(admin, seal, cluster, masters)
                    .await
                    .map_err(|_| Unavailable)?;
                if !plan.failures.is_empty() {
                    return Err(Unavailable);
                }
                Self::Config(plan, *patch)
            }
            ReviewChange::Offset {
                topic,
                group,
                timestamp,
                force,
            } => {
                let request = OffsetResetPreviewRequest {
                    cluster,
                    topic: topic.clone(),
                    consumer_group: group.clone(),
                    timestamp: *timestamp,
                    force: *force,
                };
                // The legacy stats preview can substitute a Topic minimum
                // for an absent committed offset. Only query 14 evidence can
                // establish the exact conditional table and master instance.
                let rows = offset_plan::preview_master(
                    admin,
                    pins,
                    &request,
                    &master.name,
                    master.queues.ok_or(Unavailable)?,
                    instances,
                )
                .await
                .map_err(|error| match error {
                    offset_plan::PlanError::Changed => ReadError::Changed,
                    _ => Unavailable,
                })?;
                if let Some(blocker) = rows.iter().find_map(|row| row.blocker) {
                    return Err(ReadError::Blocked(blocker));
                }
                let fingerprint = rows
                    .first()
                    .and_then(|row| row.master_fingerprint.clone())
                    .ok_or(Unavailable)?;
                let mut targets = Vec::with_capacity(rows.len());
                for row in rows {
                    if row.master_fingerprint.as_ref() != Some(&fingerprint) {
                        return Err(Unavailable);
                    }
                    let current_offset = row.current.ok_or(Unavailable)?;
                    let planned_offset =
                        supervised::planned_offset_for_force(current_offset, row.raw_candidate, *force);
                    targets.push(ResolvedOffsetResetTarget {
                        broker_addr: master.address.clone(),
                        row: OffsetResetPreviewRow {
                            broker_name: row.broker,
                            queue_id: row.queue_id,
                            current_offset,
                            planned_offset,
                            delta: planned_offset.checked_sub(current_offset).ok_or(Unavailable)?,
                            changed: planned_offset != current_offset,
                        },
                    });
                }
                let selection = OffsetSelection::from(&request);
                let plan = OffsetResetPlan::try_new(
                    seal,
                    request.cluster,
                    request.topic,
                    request.consumer_group,
                    selection,
                    targets,
                    Vec::new(),
                )
                .map_err(|_| Unavailable)?;
                Self::Offset(plan, fingerprint)
            }
        };
        if plan.len() != master.queues.unwrap_or(1) as usize {
            return Err(Unavailable);
        }
        Ok(plan)
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Group(plan) => plan.targets.len(),
            Self::Mode(plan) => plan.targets.len(),
            Self::Config(plan, _) => plan.targets.len(),
            Self::Offset(plan, _) => plan.target_count(),
        }
    }

    pub(super) fn rows(&self) -> Vec<ChangeDiff> {
        match self {
            Self::Group(plan) => plan
                .targets
                .iter()
                .map(|target| ChangeDiff::Group {
                    broker: target.broker_name.clone(),
                    current: target.current.clone(),
                    desired: plan.replacement.clone(),
                })
                .collect(),
            Self::Mode(plan) => plan
                .targets
                .iter()
                .map(|(name, _, current)| ChangeDiff::Mode {
                    broker: name.clone(),
                    current: *current,
                    desired: plan.replacement,
                })
                .collect(),
            Self::Config(plan, patch) => plan
                .targets
                .iter()
                .map(|(name, _, current)| ChangeDiff::Config {
                    broker: name.clone(),
                    current: *current,
                    patch: *patch,
                })
                .collect(),
            Self::Offset(plan, _) => plan
                .targets
                .iter()
                .map(|target| ChangeDiff::Offset(target.row.clone()))
                .collect(),
        }
    }

    pub(super) fn same_state(&self, latest: &Self) -> bool {
        // The group's version is intentionally private. The displayed values
        // may be identical after a concurrent edit and revert.
        let identity_match = match (self, latest) {
            (Self::Group(before), Self::Group(after)) => {
                before.targets.first().map(|target| target.state) == after.targets.first().map(|target| target.state)
            }
            (Self::Offset(_, before), Self::Offset(_, after)) => before == after,
            _ => true,
        };
        identity_match && self.rows() == latest.rows()
    }

    pub(super) fn writes(self) -> Vec<Self> {
        match self {
            Self::Offset(mut plan, fingerprint) => {
                let targets = std::mem::take(&mut plan.targets);
                targets
                    .into_iter()
                    .map(|target| {
                        let mut single = plan.clone();
                        single.targets.push(target);
                        Self::Offset(single, fingerprint.clone())
                    })
                    .collect()
            }
            other => vec![other],
        }
    }

    pub(super) async fn apply(
        self,
        session: &mut MutationAdminSession,
        tracker: &TopicUpdateTracker,
    ) -> TopicUpdateStep {
        self.try_apply(session, tracker)
            .await
            .unwrap_or_else(|| tracker.unresolved_write())
    }

    async fn try_apply(
        self,
        session: &mut MutationAdminSession,
        tracker: &TopicUpdateTracker,
    ) -> Option<TopicUpdateStep> {
        let (applied, failure, persistence) = match self {
            Self::Group(plan) => {
                if plan.targets.first()?.current.as_ref() == Some(&plan.replacement) {
                    return Some(UNCHANGED);
                }
                let row = session
                    .execute_subscription_group(&plan)
                    .await
                    .ok()?
                    .targets
                    .into_iter()
                    .next()?;
                (row.applied, row.failure, row.persistence)
            }
            Self::Mode(plan) => {
                if plan.targets.first()?.2 == Some(plan.replacement) {
                    return Some(UNCHANGED);
                }
                let row = session
                    .execute_request_mode(&plan)
                    .await
                    .ok()?
                    .targets
                    .into_iter()
                    .next()?;
                (row.applied, row.failure, row.persistence)
            }
            Self::Config(plan, patch) => {
                if !supervised::broker_patch_changes(plan.targets.first()?.2, patch) {
                    return Some(UNCHANGED);
                }
                let row = session
                    .execute_broker_config_patch_verified(&plan, patch)
                    .await
                    .ok()?
                    .targets
                    .into_iter()
                    .next()?;
                (row.applied, row.failure, row.persistence)
            }
            Self::Offset(plan, _) => {
                if !plan.targets.first()?.row.changed {
                    return Some(UNCHANGED);
                }
                let row = session
                    .execute_offset_reset(&plan)
                    .await
                    .ok()?
                    .targets
                    .into_iter()
                    .next()?;
                (row.applied?, row.failure, MutationPersistenceState::NotRequired)
            }
        };
        Some(outcome(tracker, applied, failure, persistence))
    }
}

fn outcome(
    tracker: &TopicUpdateTracker,
    applied: bool,
    failure: Option<MutationFailureCode>,
    persistence: MutationPersistenceState,
) -> TopicUpdateStep {
    match persistence {
        MutationPersistenceState::Unconfirmed => return UNCONFIRMED,
        MutationPersistenceState::Failed if applied => return failed("Applied in memory but persistence failed"),
        MutationPersistenceState::Failed => return failed("Persistence failed"),
        MutationPersistenceState::NotRequired | MutationPersistenceState::Persisted => {}
    }
    match failure {
        Some(MutationFailureCode::Conflict) => CONFLICT,
        Some(MutationFailureCode::InvalidData) => failed("Invalid configuration"),
        Some(MutationFailureCode::Unavailable) => tracker.unresolved_write(),
        Some(MutationFailureCode::PersistenceFailed) => failed("Persistence failed"),
        Some(MutationFailureCode::VerificationFailed) => TopicUpdateStep {
            detail: "Could not verify the resulting state",
            ..UNCONFIRMED
        },
        Some(MutationFailureCode::OrderReconciliationFailed) => failed("Reconciliation failed"),
        None if applied => ACKNOWLEDGED,
        None => tracker.unresolved_write(),
    }
}
