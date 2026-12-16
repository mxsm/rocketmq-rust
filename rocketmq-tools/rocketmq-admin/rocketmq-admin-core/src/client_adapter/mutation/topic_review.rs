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

//! An operator reviews one frozen set of broker identities and versions.
//! The review owns its mutation session from preflight through shutdown.
//! Only the full adapter can combine pinned discovery and supervised writes.

#[path = "topic_review/order.rs"]
mod order;
use order::OrderReview;
pub use order::ReviewedOrderEntry;

use super::supervised;
use super::topic_fields::ClientTopicConfigFieldsPatchOperations;
use super::{MutationAdminBuilder, MutationAdminSession};
use crate::client_adapter::services::cluster::verify_cluster;
use crate::client_adapter::services::topic::report::{
    classify, failed, Destination, TopicUpdateTracker, ACKNOWLEDGED, NOT_SENT, UNCONFIRMED,
};
use crate::core::supervised_mutation::{
    ExpectedState, MutationFailureCode, MutationPersistenceState, MutationPlanSeal, ResolvedMetadataTarget,
    TopicMutationPlan, TopicMutationPreflightRequest, TopicReplacement,
};
use crate::core::topic::{
    read_field_edit, write_field_edit, TopicBrokerResult, TopicConfigFieldsPatch, TopicConfigFieldsPatchRequest,
    TopicConfigFieldsTarget, TopicUpdateOutcome, TopicUpdateReport, TopicUpdateStep,
};
use crate::read_client_adapter::DoctorRequest;
use rocketmq_client_rust::{DefaultMQAdminExt, MQAdminMutationExt, MutationExpectedState};
use std::sync::Arc;

/// Preflight failures contain no discovery data, SDK text or secrets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopicReviewError {
    Invalid,
    OutOfScope,
    Unavailable,
    MixedPresence,
    Cancelled,
}

pub(super) const CONFLICT: TopicUpdateStep = TopicUpdateStep {
    outcome: TopicUpdateOutcome::Conflict,
    detail: "State changed. Review the current configuration.",
};
pub(super) const UNCHANGED: TopicUpdateStep = TopicUpdateStep {
    outcome: TopicUpdateOutcome::Unchanged,
    detail: "Already matches",
};

/// Closed broker values for a local diff. A missing current value means the
/// broker explicitly reported absence, never a failed read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReviewedTopicTarget {
    pub broker_name: String,
    pub state: ExpectedState,
    pub current: Option<TopicReplacement>,
    pub desired: TopicReplacement,
    pub order: Option<ReviewedOrderEntry>,
}

/// A one-shot plan bound to the exact admin session used for preflight.
/// Consume it with either [Self::commit] or [Self::close] on the owning task.
#[must_use = "commit or close the review to shut down its session"]
pub struct ReviewedTopic {
    session: MutationAdminSession,
    scope: DoctorRequest,
    plan: ReviewPlan,
    tracker: TopicUpdateTracker,
}

struct ReviewPlan {
    sealed: TopicMutationPlan,
    fields: Option<TopicConfigFieldsPatchRequest>,
    targets: Vec<ReviewedTopicTarget>,
    order: Option<OrderReview>,
}

impl MutationAdminBuilder {
    pub(super) async fn start_review(self, tracker: &TopicUpdateTracker) -> super::AdminResult<MutationAdminSession> {
        let inner = self
            .vip_channel_enabled(false)
            .inner
            .start_topic_review(tracker)
            .await?;
        Ok(MutationAdminSession {
            inner,
            plan_seal: Arc::new(MutationPlanSeal),
        })
    }

    /// Read a supervised Topic diff for the pinned cluster or one named master.
    /// A new Topic uses the caller's creation defaults for omitted fields.
    /// Existing Topics inherit those fields independently on each broker.
    /// No write RPC can be dispatched during preflight.
    ///
    /// # Errors
    /// Rejects invalid fields, ambiguous or moved masters, unavailable state
    /// and a selection mixing existing and missing configurations. Resolving
    /// `cancelled` interrupts the reads and drains the session before returning.
    pub async fn review_topic(
        self,
        scope: &DoctorRequest,
        broker: Option<&str>,
        topic: &str,
        patch: TopicConfigFieldsPatch,
        creation_defaults: &TopicReplacement,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> Result<ReviewedTopic, TopicReviewError> {
        if broker.is_some_and(|name| !scope.pins().contains_key(name)) {
            return Err(TopicReviewError::OutOfScope);
        }
        let topic = supervised::validate_supervised_topic(topic).map_err(|_| TopicReviewError::Invalid)?;
        let replacement = patch.apply(creation_defaults);
        supervised::validate_topic_replacement(&replacement).map_err(|_| TopicReviewError::Invalid)?;
        let request = TopicMutationPreflightRequest {
            cluster: scope.cluster().to_owned(),
            topic,
            replacement,
        };
        let tracker = TopicUpdateTracker::default();
        let mut session = self
            .namesrv_addr(scope.nameserver())
            .start_review(&tracker)
            .await
            .map_err(|_| TopicReviewError::Unavailable)?;
        let prepared = tokio::select! {
            biased;
            _ = cancelled => Err(TopicReviewError::Cancelled),
            result = prepare(&session, scope, broker, request, patch) => result,
        };
        let plan = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                session.shutdown().await;
                return Err(error);
            }
        };
        Ok(ReviewedTopic {
            session,
            scope: scope.clone(),
            plan,
            tracker,
        })
    }
}

async fn check_scope(admin: &DefaultMQAdminExt, scope: &DoctorRequest) -> Result<(), TopicReviewError> {
    let info = admin
        .mutation_cluster_info()
        .await
        .map_err(|_| TopicReviewError::Unavailable)?;
    verify_cluster(scope, &info).map_err(|_| TopicReviewError::OutOfScope)
}

async fn prepare(
    session: &MutationAdminSession,
    scope: &DoctorRequest,
    broker: Option<&str>,
    request: TopicMutationPreflightRequest,
    patch: TopicConfigFieldsPatch,
) -> Result<ReviewPlan, TopicReviewError> {
    let admin = &session.inner.inner;
    check_scope(admin, scope).await?;
    let masters = scope
        .pins()
        .iter()
        .filter(|(name, _)| broker.is_none_or(|b| b == name.as_str()))
        .map(|(name, address)| (name.clone(), address.as_str().into()))
        .collect();
    let plan = supervised::preflight_on_masters(admin, session.plan_seal.clone(), request, masters, None).await;
    if !plan.failures.is_empty() || plan.targets.is_empty() {
        return Err(TopicReviewError::Unavailable);
    }
    let mut existing = Vec::new();
    let mut targets = Vec::with_capacity(plan.targets.len());
    for target in &plan.targets {
        let desired = match (target.state, &target.current) {
            (ExpectedState::Absent, None) => plan.replacement.clone(),
            (ExpectedState::Present { version }, Some(config)) => {
                existing.push(TopicConfigFieldsTarget {
                    cluster_name: plan.cluster.clone(),
                    broker_name: target.broker_name.clone(),
                    broker_address: target.broker_addr.clone(),
                    expected_version: version,
                });
                patch.apply(config)
            }
            _ => return Err(TopicReviewError::Unavailable),
        };
        supervised::validate_topic_replacement(&desired).map_err(|_| TopicReviewError::Invalid)?;
        targets.push(ReviewedTopicTarget {
            broker_name: target.broker_name.clone(),
            state: target.state,
            current: target.current.clone(),
            desired,
            order: None,
        });
    }
    let fields = if existing.is_empty() {
        None
    } else if existing.len() == plan.targets.len() {
        Some(
            TopicConfigFieldsPatchRequest::try_new(plan.topic(), existing, patch)
                .map_err(|_| TopicReviewError::Invalid)?,
        )
    } else {
        return Err(TopicReviewError::MixedPresence);
    };
    let order = OrderReview::prepare(admin, scope, plan.topic(), &mut targets, patch).await?;
    Ok(ReviewPlan {
        sealed: plan,
        fields,
        targets,
        order,
    })
}

impl ReviewedTopic {
    pub fn targets(&self) -> &[ReviewedTopicTarget] {
        &self.plan.targets
    }

    /// A cancellation handle, never a second copy of the plan.
    pub fn tracker(&self) -> TopicUpdateTracker {
        self.tracker.clone()
    }

    /// Discard the sealed plan without writing.
    pub async fn close(mut self) {
        self.session.shutdown().await;
    }

    /// Revalidate scope and state before dispatch. Returns one terminal row
    /// per selected broker, plus refreshed local diffs for readable conflicts.
    /// This consumes the plan even on error, with no retries or rollback.
    pub async fn commit(mut self) -> (TopicUpdateReport, Vec<ReviewedTopicTarget>) {
        let mut report = TopicUpdateReport {
            topic: self.plan.sealed.topic.clone(),
            brokers: self
                .plan
                .targets
                .iter()
                .map(|row| TopicBrokerResult {
                    broker: row.broker_name.clone(),
                    result: NOT_SENT,
                })
                .collect(),
            order: self.plan.order.as_ref().map(|_| NOT_SENT),
        };
        let mut refresh = Vec::new();
        let admin = &self.session.inner.inner;
        if self.session.ensure_plan_owned(&self.plan.sealed.seal).is_err()
            || check_scope(admin, &self.scope).await.is_err()
        {
            for row in &mut report.brokers {
                row.result = failed("Scope unverified. Not sent.");
            }
        } else if let Err(step) = self.check_order().await {
            report.order = Some(step);
        } else if self.tracker.install(report.clone()).is_ok() {
            self.write(&mut refresh).await;
            if let Ok(known) = self.tracker.finish() {
                report = known;
            }
        }
        self.session.shutdown().await;
        (report, refresh)
    }

    async fn check_order(&self) -> Result<(), TopicUpdateStep> {
        if let Some(order) = &self.plan.order {
            order.check(&self.session.inner.inner, self.plan.sealed.topic()).await?;
        }
        Ok(())
    }

    async fn write(&self, refresh: &mut Vec<ReviewedTopicTarget>) {
        let mut complete = true;
        for (index, target) in self.plan.sealed.targets.iter().enumerate() {
            let key = Destination::Broker(index);
            if !self.tracker.start(key) {
                return;
            }
            let result = match &self.plan.fields {
                Some(request) => self.edit(index, request, refresh).await,
                None => self.create(index, target, refresh).await,
            };
            self.tracker.record(key, result);
            complete &= matches!(
                result.outcome,
                TopicUpdateOutcome::Applied | TopicUpdateOutcome::Unchanged
            );
        }
        if let Some(order) = &self.plan.order {
            if self.tracker.start(Destination::Order) {
                let result = if complete {
                    order.commit(&self.session.inner.inner, self.plan.sealed.topic()).await
                } else {
                    failed("Not sent. Broker updates incomplete.")
                };
                self.tracker.record(Destination::Order, result);
            }
        }
    }

    async fn edit(
        &self,
        index: usize,
        request: &TopicConfigFieldsPatchRequest,
        refresh: &mut Vec<ReviewedTopicTarget>,
    ) -> TopicUpdateStep {
        let mut operations = ClientTopicConfigFieldsPatchOperations(&self.session.inner.inner);
        let reviewed = &self.plan.targets[index];
        // Both lists are built from the same BTreeMap of unique master pins.
        let target = &request.targets()[index];
        let (mut row, replacement) = read_field_edit(&mut operations, request, target, reviewed.current.as_ref()).await;
        if let Some(config) = replacement {
            if reviewed.current.as_ref() == Some(&config) {
                return UNCHANGED;
            }
            if let Err(error) = write_field_edit(&mut operations, request.topic(), &mut row, &config).await {
                // A missing or inconsistent CAS receipt has the canonical
                // condition InvalidArgument. It is not evidence of rejection.
                return if error.code() == rocketmq_error::PROTOCOL_RESPONSE_FAILED.code()
                    || crate::core::topic::write_outcome_unknown(error.condition())
                {
                    UNCONFIRMED
                } else {
                    failed("Write rejected or not sent")
                };
            }
        }
        if row.failure == Some(MutationFailureCode::Conflict) {
            if let Some(latest) = &row.latest {
                let state = latest
                    .version
                    .map_or(ExpectedState::Absent, |version| ExpectedState::Present { version });
                refresh.push(reviewed.refreshed(state, latest.configuration.clone()));
            }
        }
        TopicBrokerResult::from(&row).result
    }

    async fn create(
        &self,
        index: usize,
        target: &ResolvedMetadataTarget<TopicReplacement>,
        refresh: &mut Vec<ReviewedTopicTarget>,
    ) -> TopicUpdateStep {
        let admin = &self.session.inner.inner;
        let current = || {
            admin.mutation_topic_config_state(
                target.broker_addr.as_str().into(),
                self.plan.sealed.topic.as_str().into(),
            )
        };
        let mut changed = |observed: rocketmq_client_rust::MutationTopicConfigState| {
            if let MutationExpectedState::Present { version } = observed.state {
                refresh.push(self.plan.targets[index].refreshed(
                    ExpectedState::Present { version },
                    observed.config.map(supervised::map_client_topic_config),
                ));
            }
        };
        match current().await {
            Ok(observed) if observed.state == MutationExpectedState::Absent && observed.config.is_none() => {}
            Ok(observed) => {
                changed(observed);
                return CONFLICT;
            }
            Err(_) => return failed("Could not recheck absence. Not sent."),
        }
        match supervised::replace_topic_target(admin, &self.plan.sealed, target).await {
            Err(error) if error.is(&rocketmq_error::PROTOCOL_RESPONSE_FAILED) => UNCONFIRMED,
            Err(error) => classify(&error),
            Ok(row) if row.persistence == MutationPersistenceState::Unconfirmed => UNCONFIRMED,
            Ok(row) if row.persistence == MutationPersistenceState::Failed => failed("Persistence failed"),
            Ok(row) if row.failure == Some(MutationFailureCode::Conflict) => {
                if let Ok(observed) = current().await {
                    changed(observed);
                }
                CONFLICT
            }
            Ok(row) if row.applied && row.changed => ACKNOWLEDGED,
            Ok(row) if row.applied => UNCHANGED,
            Ok(_) => failed("Write rejected"),
        }
    }
}

impl ReviewedTopicTarget {
    fn refreshed(&self, state: ExpectedState, current: Option<TopicReplacement>) -> Self {
        Self {
            broker_name: self.broker_name.clone(),
            state,
            current,
            desired: self.desired.clone(),
            order: None,
        }
    }
}

#[cfg(test)]
#[path = "topic_review/tests.rs"]
mod tests;
