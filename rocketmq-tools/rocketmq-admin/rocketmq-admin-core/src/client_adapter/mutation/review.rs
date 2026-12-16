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

//! A local review owns the issuing session and consumes its sealed plan once.

#[path = "review/plan.rs"]
mod plan;
#[path = "review/scope.rs"]
mod scope;

use std::fmt;
use std::future::Future;

use super::supervised;
use super::topic_review::CONFLICT;
use super::{MutationAdminBuilder, MutationAdminSession};
use crate::client_adapter::services::topic::report::{failed, Destination, TopicUpdateTracker, NOT_SENT};
use crate::core::supervised_mutation::{
    BrokerMutationConfigPatch, BrokerMutationConfigState, OffsetResetPreviewRow, RequestModeValue,
    SubscriptionGroupReplacement,
};
use crate::core::topic::{TopicBrokerResult, TopicUpdateOutcome, TopicUpdateReport, TopicUpdateStep};
use crate::read_client_adapter::offset_plan::{Blocker, MasterInstances};
use crate::read_client_adapter::DoctorRequest;
use plan::{Plan, ReadError};
use scope::Scope;

/// Explicit cluster, one master address (or a pinned name), or the selected
/// Topic's route for an offset preview. An unpinned route must have one cluster.
#[derive(Clone, PartialEq, Eq)]
pub enum ReviewTarget {
    Cluster(String),
    Broker(String),
    TopicRoute,
}

impl fmt::Debug for ReviewTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Cluster(_) => "Cluster",
            Self::Broker(_) => "Broker",
            Self::TopicRoute => "TopicRoute",
        })
    }
}

/// A typed replacement, patch or offset reset. A patch only includes listed keys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReviewChange {
    Group {
        group: String,
        replacement: SubscriptionGroupReplacement,
    },
    Mode {
        topic: String,
        group: String,
        replacement: RequestModeValue,
    },
    Config(BrokerMutationConfigPatch),
    Offset {
        topic: String,
        group: String,
        timestamp: i64,
        force: bool,
    },
}

/// Local before and after values. An absent value means confirmed absence.
/// Neither transport addresses nor the authority to write are exported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ChangeDiff {
    Group {
        broker: String,
        current: Option<SubscriptionGroupReplacement>,
        desired: SubscriptionGroupReplacement,
    },
    Mode {
        broker: String,
        current: Option<RequestModeValue>,
        desired: RequestModeValue,
    },
    Config {
        broker: String,
        current: BrokerMutationConfigState,
        patch: BrokerMutationConfigPatch,
    },
    Offset(OffsetResetPreviewRow),
}

impl ChangeDiff {
    fn label(&self) -> String {
        match self {
            Self::Group { broker, .. } | Self::Mode { broker, .. } | Self::Config { broker, .. } => broker.clone(),
            Self::Offset(row) => format!("{} [queue {}]", row.broker_name, row.queue_id),
        }
    }
}

/// Closed preflight errors never include remote text or connection details.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChangeReviewError {
    Invalid,
    OutOfScope,
    OffsetBlocked(Blocker),
    Unavailable,
    Cancelled,
}

impl ReviewChange {
    fn validate(&mut self) -> Result<(), ChangeReviewError> {
        use ChangeReviewError::Invalid;
        match self {
            Self::Mode { replacement, .. } if replacement.pop_share_queue_num < 0 => return Err(Invalid),
            Self::Offset { timestamp, .. } if *timestamp < 0 => return Err(Invalid),
            Self::Group { group, replacement } => {
                *group = supervised::validate_supervised_group(group).map_err(|_| Invalid)?;
                supervised::validate_group_replacement(replacement).map_err(|_| Invalid)?;
            }
            Self::Mode { topic, group, .. } | Self::Offset { topic, group, .. } => {
                *topic = supervised::validate_supervised_topic(topic).map_err(|_| Invalid)?;
                *group = supervised::validate_supervised_group(group).map_err(|_| Invalid)?;
            }
            Self::Config(patch) => {
                supervised::broker_patch_properties(*patch).map_err(|_| Invalid)?;
            }
        }
        Ok(())
    }

    fn resource(&self) -> &str {
        match self {
            Self::Group { group, .. } => group,
            Self::Mode { topic, .. } | Self::Offset { topic, .. } => topic,
            Self::Config(_) => "Broker configuration",
        }
    }
}

struct Prepared {
    scope: Scope,
    plans: Vec<Plan>,
    rows: Vec<ChangeDiff>,
}

/// A single-use comparison bound to the issuing session. Keep this on the
/// session owner until a local decision, then call [Self::commit] or [Self::close].
#[must_use = "commit or close the review to shut down its session"]
pub struct ReviewedChange {
    session: MutationAdminSession,
    context: Option<DoctorRequest>,
    nameservers: Vec<String>,
    target: ReviewTarget,
    change: ReviewChange,
    prepared: Prepared,
    tracker: TopicUpdateTracker,
}

impl MutationAdminBuilder {
    /// Read the complete comparison, using explicit NameServers or the supplied
    /// context. All reads and writes use the same credentials and TLS policy.
    ///
    /// # Errors
    /// Rejects invalid requests, inconsistent discovery, unavailable targets or
    /// cancellation. Any partial preflight is discarded and the session drained.
    pub async fn review_change(
        self,
        scope: Option<&DoctorRequest>,
        target: ReviewTarget,
        mut change: ReviewChange,
        cancelled: impl Future<Output = ()>,
    ) -> Result<ReviewedChange, ChangeReviewError> {
        change.validate()?;
        target.validate(scope, &change)?;
        let nameservers = scope::nameservers(scope, self.inner.configured_nameserver())?;
        let tracker = TopicUpdateTracker::default();
        let mut session = self
            .namesrv_addr(nameservers.join(";"))
            .start_review(&tracker)
            .await
            .map_err(|_| ChangeReviewError::Unavailable)?;
        let result = tokio::select! {
            biased;
            _=cancelled=>Err(ChangeReviewError::Cancelled),
            result=prepare(&session,scope,&nameservers,&target,&change)=>result,
        };
        match result {
            Ok(prepared) => Ok(ReviewedChange {
                session,
                context: scope.cloned(),
                nameservers,
                target,
                change,
                prepared,
                tracker,
            }),
            Err(error) => {
                session.shutdown().await;
                Err(error)
            }
        }
    }
}

async fn prepare(
    session: &MutationAdminSession,
    context: Option<&DoctorRequest>,
    nameservers: &[String],
    target: &ReviewTarget,
    change: &ReviewChange,
) -> Result<Prepared, ChangeReviewError> {
    let scope = Scope::discover(&session.inner.inner, context, nameservers, target, change).await?;
    let mut plans = Vec::with_capacity(scope.masters.len());
    let mut rows = Vec::new();
    let mut instances = MasterInstances::default();
    for master in &scope.masters {
        let plan = Plan::read(session, &scope.pins, master, change, &mut instances).await?;
        rows.extend(plan.rows());
        plans.push(plan);
    }
    Ok(Prepared { scope, plans, rows })
}

impl ReviewedChange {
    pub fn targets(&self) -> &[ChangeDiff] {
        &self.prepared.rows
    }

    /// A cancellation handle. Stopping dispatch never retries an uncertain write.
    pub fn tracker(&self) -> TopicUpdateTracker {
        self.tracker.clone()
    }

    /// Discard the plan and drain its session without sending a write.
    pub async fn close(mut self) {
        self.session.shutdown().await;
    }

    /// Recheck the scope and all reviewed values of each master before its
    /// first write. Changing one queue skips the entire master. Conditional
    /// writes guard the remaining race and are never resubmitted.
    ///
    /// The report uses one entry per displayed row, in display order. The
    /// second value contains fresh comparisons for every readable conflict.
    pub async fn commit(mut self) -> (TopicUpdateReport, Vec<ChangeDiff>) {
        let mut report = TopicUpdateReport {
            topic: self.change.resource().to_owned(),
            brokers: self
                .targets()
                .iter()
                .map(|row| TopicBrokerResult {
                    broker: row.label(),
                    result: NOT_SENT,
                })
                .collect(),
            order: None,
        };
        let mut refresh = Vec::new();
        let current = Scope::discover(
            &self.session.inner.inner,
            self.context.as_ref(),
            &self.nameservers,
            &self.target,
            &self.change,
        )
        .await;
        if let Some(scope) = current.ok().filter(|scope| self.prepared.scope.same_masters(scope)) {
            if self.tracker.install(report.clone()).is_ok() {
                self.write(scope, &mut refresh).await;
                if let Ok(known) = self.tracker.finish() {
                    report = known;
                }
            }
        } else {
            for row in &mut report.brokers {
                row.result = failed("Scope unverified. Not sent.");
            }
        }
        self.session.shutdown().await;
        (report, refresh)
    }

    async fn write(&mut self, scope: Scope, refresh: &mut Vec<ChangeDiff>) {
        let mut start = 0;
        for (master, plan) in scope.masters.iter().zip(self.prepared.plans.drain(..)) {
            let end = start + plan.len();
            if !self.tracker.start(Destination::Broker(start)) {
                return;
            }
            // At commit every master must still match its own sealed
            // fingerprint. Do not let a changed peer replace the approved set.
            let mut instances = MasterInstances::default();
            let mut refresh_from = None;
            match Plan::read(&self.session, &scope.pins, master, &self.change, &mut instances).await {
                Err(ReadError::Changed | ReadError::Blocked(Blocker::PendingReset | Blocker::Uncommitted)) => {
                    refresh_from = Some(start);
                }
                Err(ReadError::Unavailable | ReadError::Blocked(_)) => self
                    .tracker
                    .skip(start..end, failed("Current state unavailable. Not sent.")),
                Ok(latest) if !plan.same_state(&latest) => {
                    refresh.extend(latest.rows());
                    self.tracker.skip(start..end, CONFLICT);
                }
                Ok(_) => {
                    for (index, write) in (start..end).zip(plan.writes()) {
                        let key = Destination::Broker(index);
                        if !self.tracker.start(key) {
                            return;
                        }
                        let step = write.apply(&mut self.session, &self.tracker).await;
                        self.tracker.record(key, step);
                        if step.outcome == TopicUpdateOutcome::Conflict {
                            refresh_from = Some(index);
                            break;
                        }
                    }
                }
            }
            if let Some(from) = refresh_from {
                // A race during observation or CAS permanently disqualifies
                // this master. The one extra read is only for the display.
                self.tracker.skip(from..end, CONFLICT);
                let current = Plan::read(
                    &self.session,
                    &scope.pins,
                    master,
                    &self.change,
                    &mut MasterInstances::default(),
                )
                .await;
                match current {
                    Ok(latest) => refresh.extend(latest.rows()),
                    Err(error) => {
                        let detail = match error {
                            ReadError::Blocked(Blocker::PendingReset) => {
                                "Offset reset pending. Current offset unavailable."
                            }
                            _ => "State changed. Current values unavailable.",
                        };
                        self.tracker.skip(from..end, TopicUpdateStep { detail, ..CONFLICT });
                    }
                }
            }
            start = end;
        }
    }
}

impl TopicUpdateTracker {
    fn skip(&self, rows: std::ops::Range<usize>, step: TopicUpdateStep) {
        for index in rows {
            self.record(Destination::Broker(index), step);
        }
    }
}

#[cfg(test)]
#[path = "review/tests.rs"]
mod tests;
