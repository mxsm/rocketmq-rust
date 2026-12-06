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

use rocketmq_sre_contracts::ExecutionState;

use super::super::model::StoredExecutionProjection;
use super::*;

impl SupervisedExecutionService {
    pub(crate) async fn approve(
        &self,
        auth: &AuthContext,
        id: ActionPlanId,
        request: &ApprovalDecisionRequest,
        correlation_id: CorrelationId,
    ) -> Result<ApprovalDecisionResponse, ControlPlaneRequestFailure> {
        self.decide(auth, id, request, ApprovalDecision::Approved, correlation_id, None)
            .await
    }

    pub(crate) async fn reject(
        &self,
        auth: &AuthContext,
        id: ActionPlanId,
        request: &ApprovalDecisionRequest,
        correlation_id: CorrelationId,
    ) -> Result<ApprovalDecisionResponse, ControlPlaneRequestFailure> {
        self.decide(auth, id, request, ApprovalDecision::Rejected, correlation_id, None)
            .await
    }

    pub(crate) async fn decide_external(
        &self,
        auth: &AuthContext,
        id: ActionPlanId,
        request: &ApprovalDecisionRequest,
        source: &ExternalApprovalSource,
        correlation_id: CorrelationId,
    ) -> Result<ApprovalDecisionResponse, ControlPlaneRequestFailure> {
        self.decide(auth, id, request, source.input.decision, correlation_id, Some(source))
            .await
    }

    async fn decide(
        &self,
        auth: &AuthContext,
        id: ActionPlanId,
        request: &ApprovalDecisionRequest,
        decision: ApprovalDecision,
        correlation_id: CorrelationId,
        external_source: Option<&ExternalApprovalSource>,
    ) -> Result<ApprovalDecisionResponse, ControlPlaneRequestFailure> {
        self.policy.require_approver(auth)?;
        validate_reason(&request.reason)?;
        let projection = self.repository.supervised_plan(auth, id).await?;
        let persisted_risk = projection.risk;
        let plan = projection.plan;
        if auth.subject == plan.created_by {
            return Err(ControlPlaneRequestFailure::forbidden(
                "self_approval_forbidden",
                "a plan creator cannot approve or reject the same plan",
            ));
        }
        if request.plan_hash != plan.plan_hash {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "plan_hash_mismatch",
                "approval does not bind the current immutable plan hash",
            ));
        }
        let now = self.now();
        if plan.expires_at <= now {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "plan_expired",
                "plan expired before the approval decision",
            ));
        }
        let admission = if decision == ApprovalDecision::Approved {
            Some(self.admission_for_plan(auth, &plan).await?)
        } else {
            None
        };
        let approved_precondition_hash = if decision == ApprovalDecision::Approved {
            let live = self.live_plan_state(auth, &plan, now).await?;
            if aggregate_risk(&live.risks)? != persisted_risk {
                return Err(ControlPlaneRequestFailure::conflict_code(
                    "plan_risk_mismatch",
                    "persisted plan risk no longer matches its action descriptors",
                ));
            }
            if request.precondition_hash != live.precondition_hash || plan.evidence_hash != live.evidence_hash {
                return Err(ControlPlaneRequestFailure::conflict_code(
                    "precondition_changed",
                    "live evidence no longer matches the reviewed plan",
                ));
            }
            ensure_live_ready(live.facts)?;
            if persisted_risk == ActionRisk::R2 && self.repository.valid_critic_review(auth, &plan).await?.is_none() {
                return Err(ControlPlaneRequestFailure::conflict_code(
                    "critic_required",
                    "R2 plan requires a valid heterogeneous Critic review before approval",
                ));
            }
            if plan.status != PlanStatus::ReadyForApproval {
                return Err(ControlPlaneRequestFailure::conflict_code(
                    "plan_state_changed",
                    "plan is not ready for approval",
                ));
            }
            self.ensure_current_policy(auth, &plan).await?;
            Some(live.precondition_hash)
        } else {
            None
        };
        let validity = request
            .validity_seconds
            .unwrap_or(self.policy.approval_ttl_seconds())
            .min(self.policy.approval_ttl_seconds());
        if validity == 0 {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_approval_window",
                "approval validity must be greater than zero",
            ));
        }
        let mut expires_at = (now + duration_seconds(validity)?).min(plan.expires_at);
        if let Some(admission) = &admission {
            expires_at = expires_at.min(admission.valid_until);
        }
        let approval = ApprovalRecord {
            id: ApprovalId::new(),
            plan_id: plan.id,
            plan_hash: plan.plan_hash.clone(),
            tenant_id: plan.tenant_id,
            cluster_id: plan.cluster_id,
            requester_subject: plan.created_by.clone(),
            approver_subject: auth.subject.clone(),
            approver_role: "approver".to_owned(),
            decision,
            reason: request.reason.trim().to_owned(),
            decided_at: now,
            expires_at,
        };
        let (grant, next_status, expected_statuses) = match (decision, approved_precondition_hash) {
            (ApprovalDecision::Approved, Some(precondition_hash)) => {
                let mut grant = ApprovalGrant {
                    issuer: CONTROL_PLANE_ISSUER.to_owned(),
                    audience: self.policy.executor_audience().to_owned(),
                    approval_id: approval.id,
                    plan_id: plan.id,
                    plan_hash: plan.plan_hash.clone(),
                    precondition_hash,
                    tenant_id: plan.tenant_id,
                    cluster_id: plan.cluster_id,
                    approver_subject: auth.subject.clone(),
                    issued_at: now,
                    expires_at,
                    nonce: Uuid::new_v4().to_string(),
                    signature: String::new(),
                };
                self.signer.sign_approval(&mut grant)?;
                (Some(grant), PlanStatus::Approved, vec![PlanStatus::ReadyForApproval])
            }
            (ApprovalDecision::Rejected, None) => (
                None,
                PlanStatus::Rejected,
                vec![
                    PlanStatus::NeedsCritic,
                    PlanStatus::ReadyForApproval,
                    PlanStatus::InReview,
                    PlanStatus::Approved,
                ],
            ),
            _ => {
                return Err(ControlPlaneRequestFailure::configuration(
                    "approval precondition was inconsistent with the requested decision",
                ));
            }
        };
        let mut audits = approval_audits(auth, &plan, decision, correlation_id, now);
        if let Some(source) = external_source {
            if source.input.plan_id != plan.id
                || source.input.plan_hash != plan.plan_hash
                || source.input.subject != auth.subject
                || source.input.decision != decision
            {
                return Err(ControlPlaneRequestFailure::forbidden(
                    "external_approval_identity_mismatch",
                    "external approval identity, decision, plan, or hash does not match",
                ));
            }
            audits.push(audit_event(
                auth,
                plan.cluster_id,
                correlation_id,
                AuditEventKind::ExternalApprovalReceived,
                "approver",
                "action_plan",
                plan.id.to_string(),
                "ExternalApprovalValidated",
                json!({
                    "target_id": source.target_id,
                    "external_event_id": &source.input.external_event_id,
                    "external_ticket_key": &source.input.external_ticket_key,
                    "decision": decision,
                    "mfa_verified": source.input.mfa_verified,
                    "step_up_verified": source.input.step_up_verified,
                }),
                source.received_at,
            ));
        }
        let updated = self
            .repository
            .persist_approval_decision(
                &plan,
                super::super::repository::ApprovalPersistence {
                    approval: &approval,
                    grant: grant.as_ref(),
                    expected_statuses: &expected_statuses,
                    next_status,
                    audits: &audits,
                    external_source,
                    admission: admission.as_ref(),
                },
            )
            .await?;
        self.publish_audits(&audits);
        Ok(ApprovalDecisionResponse {
            plan: updated,
            approval,
            grant,
        })
    }

    pub(crate) async fn submit_execution(
        &self,
        auth: &AuthContext,
        request: &SubmitExecutionRequest,
        correlation_id: CorrelationId,
    ) -> Result<ExecutionSubmissionView, ControlPlaneRequestFailure> {
        self.policy.require_operator(auth)?;
        validate_idempotency_key(&request.idempotency_key)?;
        if let Some(existing) = self
            .repository
            .supervised_execution_by_idempotency(auth, &request.idempotency_key)
            .await?
        {
            return self.reconcile_submission(auth, request, existing).await;
        }
        let id = ExecutionId::new();
        let (stored, audit) = match self.prepare_submission(auth, request, correlation_id, id).await {
            Ok(prepared) => prepared,
            Err(error) => {
                // A competing request can commit between the initial lookup and a preflight check.
                if let Ok(Some(existing)) = self
                    .repository
                    .supervised_execution_by_idempotency(auth, &request.idempotency_key)
                    .await
                    && existing.request.id != id
                {
                    return self.reconcile_submission(auth, request, existing).await;
                }
                return Err(error);
            }
        };
        // A failed Executor submission has an unknown outcome. Only a new client request may retry it.
        if stored.request.id != id {
            return self.reconcile_submission(auth, request, stored).await;
        }
        self.publish_audits(std::slice::from_ref(&audit));
        self.dispatch_submission(auth, stored).await
    }

    async fn prepare_submission(
        &self,
        auth: &AuthContext,
        request: &SubmitExecutionRequest,
        correlation_id: CorrelationId,
        id: ExecutionId,
    ) -> Result<(StoredExecutionProjection, AuditEvent), ControlPlaneRequestFailure> {
        let projection = self.repository.supervised_plan(auth, request.plan_id).await?;
        let persisted_risk = projection.risk;
        let plan = projection.plan;
        if plan.status != PlanStatus::Approved {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "approval_required",
                "plan must have a current human approval before execution",
            ));
        }
        if request.plan_hash != plan.plan_hash {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "plan_hash_mismatch",
                "execution request does not bind the approved plan hash",
            ));
        }
        let now = self.now();
        let admission = self.admission_for_plan(auth, &plan).await?;
        let live = self.live_plan_state(auth, &plan, now).await?;
        if aggregate_risk(&live.risks)? != persisted_risk {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "plan_risk_mismatch",
                "persisted plan risk no longer matches its action descriptors",
            ));
        }
        self.ensure_governed_execution(&plan, now).await?;
        ensure_live_ready(live.facts)?;
        if request.precondition_hash != live.precondition_hash || plan.evidence_hash != live.evidence_hash {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "precondition_changed",
                "live state changed after approval",
            ));
        }
        self.ensure_current_policy(auth, &plan).await?;
        let grant = self
            .repository
            .current_approval_grant(auth, &plan, now)
            .await?
            .ok_or_else(|| {
                ControlPlaneRequestFailure::conflict_code(
                    "approval_expired",
                    "no current service-issued approval grant exists",
                )
            })?;
        self.signer.verify_approval(&grant)?;
        if grant.precondition_hash != live.precondition_hash
            || grant.audience != self.policy.executor_audience()
            || grant.expires_at <= now
        {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "approval_invalidated",
                "approval no longer binds the current plan and live state",
            ));
        }
        if !live.execution_supported {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "action_not_ready",
                "one or more typed action handlers are not enabled",
            ));
        }
        // This applies only to the first intent, after the existing precise
        // policy, live-state and grant checks. Accepted/finished receipts above
        // retain their original reconciliation linearization.
        let readiness_until = self.require_dispatch_readiness(auth, &plan).await?;
        let expires_at = (now + Duration::minutes(5))
            .min(grant.expires_at)
            .min(plan.expires_at)
            .min(readiness_until)
            .min(admission.valid_until);
        let mut execution = ExecutionRequest {
            schema_version: ExecutionRequest::SCHEMA_VERSION.to_owned(),
            id,
            tenant_id: plan.tenant_id,
            cluster_id: plan.cluster_id,
            correlation_id,
            plan: plan.clone(),
            approvals: vec![grant],
            autonomy_grant: None,
            requested_by: auth.subject.clone(),
            idempotency_key: request.idempotency_key.clone(),
            issuer: CONTROL_PLANE_ISSUER.to_owned(),
            audience: self.policy.executor_audience().to_owned(),
            issued_at: now,
            expires_at,
            nonce: Uuid::new_v4().to_string(),
            signature: String::new(),
        };
        self.signer.sign_execution(&mut execution)?;
        self.signer.verify_execution(&execution)?;
        execution
            .validate_at(now, self.policy.executor_audience())
            .map_err(|error| {
                ControlPlaneRequestFailure::contract(
                    crate::ControlPlaneFailure::Validation,
                    "invalid_execution_request",
                    error,
                )
            })?;
        let (resource_key, action_id) = execution_projection_keys(&plan);
        let audit = audit_event(
            auth,
            plan.cluster_id,
            correlation_id,
            AuditEventKind::ExecutionSubmitted,
            "operator",
            "execution",
            id.to_string(),
            "HumanApprovedExecutionSubmitted",
            json!({"plan_id": plan.id, "plan_hash": plan.plan_hash, "state": "pending"}),
            now,
        );
        let stored = self
            .admit_first_dispatch(
                auth,
                &NewExecutionProjection {
                    id,
                    tenant_id: plan.tenant_id,
                    cluster_id: plan.cluster_id,
                    correlation_id,
                    resource_key,
                    action_id,
                    request: execution,
                },
                &audit,
                &admission,
            )
            .await?;
        Ok((stored, audit))
    }

    async fn dispatch_submission(
        &self,
        auth: &AuthContext,
        stored: StoredExecutionProjection,
    ) -> Result<ExecutionSubmissionView, ControlPlaneRequestFailure> {
        let id = stored.request.id;
        let receipt = match self.executor.submit(&stored.request).await {
            Ok(receipt) => receipt,
            Err(error) if error.is_definitive_rejection() => {
                let rejected_at = self.now();
                let rejection_audit = audit_event(
                    auth,
                    stored.request.cluster_id,
                    stored.request.correlation_id,
                    AuditEventKind::StateChanged,
                    "executor",
                    "execution",
                    id.to_string(),
                    "ExecutorDispatchRejected",
                    json!({
                        "from": "pending",
                        "to": "escalated",
                        "reason_code": "executor_dispatch_rejected",
                    }),
                    rejected_at,
                );
                match self
                    .repository
                    .persist_execution_dispatch_rejection(id, rejected_at, &rejection_audit)
                    .await
                {
                    Ok(true) => self.publish_audits(std::slice::from_ref(&rejection_audit)),
                    Ok(false) => {
                        // The Executor may have durably advanced the shared
                        // execution before its HTTP response became an error.
                        // Preserve that newer state and return the original
                        // sanitized Executor failure.
                    }
                    Err(persistence_error) => return Err(persistence_error),
                }
                return Err(error.into_request_failure());
            }
            Err(error) => return Err(error.into_request_failure()),
        };
        Ok(ExecutionSubmissionView {
            execution: stored.request,
            state: receipt.state,
            submitted_at: stored.submitted_at,
        })
    }

    async fn reconcile_submission(
        &self,
        auth: &AuthContext,
        request: &SubmitExecutionRequest,
        existing: super::super::model::StoredExecutionProjection,
    ) -> Result<ExecutionSubmissionView, ControlPlaneRequestFailure> {
        if existing.request.plan.id != request.plan_id
            || existing.request.plan.plan_hash != request.plan_hash
            || existing.request.requested_by != auth.subject
            || existing.request.plan.compute_precondition_hash().ok().as_deref()
                != Some(request.precondition_hash.as_str())
        {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "idempotency_conflict",
                "idempotency key is bound to a different execution",
            ));
        }
        if matches!(
            existing.state,
            ExecutionState::Succeeded | ExecutionState::RolledBack | ExecutionState::Escalated
        ) {
            return Ok(ExecutionSubmissionView {
                execution: existing.request,
                state: existing.state,
                submitted_at: existing.submitted_at,
            });
        }
        self.ensure_governed_execution(&existing.request.plan, self.now())
            .await?;
        let receipt = self.executor.submit(&existing.request).await?;
        Ok(ExecutionSubmissionView {
            execution: existing.request,
            state: receipt.state,
            submitted_at: existing.submitted_at,
        })
    }

    async fn ensure_governed_execution(
        &self,
        plan: &ActionPlan,
        now: chrono::DateTime<Utc>,
    ) -> Result<(), ControlPlaneRequestFailure> {
        let requirements = self.governance_requirements(plan);
        self.governance
            .ensure_high_privilege_overrides(plan.tenant_id, plan.cluster_id, &requirements, now)
            .await
    }

    pub(super) fn governance_requirements<'a>(&'a self, plan: &'a ActionPlan) -> Vec<GovernanceRequirement<'a>> {
        let mut requirements = Vec::with_capacity(plan.steps.len() + 1);
        requirements.push(GovernanceRequirement {
            kind: GovernanceObjectKind::PolicyBundle,
            logical_key: "supervised-execution",
            version: self.policy.version(),
        });
        requirements.extend(plan.steps.iter().map(|step| GovernanceRequirement {
            kind: GovernanceObjectKind::ActionDescriptor,
            logical_key: step.action.id(),
            version: &step.descriptor_version,
        }));
        requirements
    }

    pub(crate) async fn execution(
        &self,
        auth: &AuthContext,
        id: ExecutionId,
    ) -> Result<ExecutionSubmissionView, ControlPlaneRequestFailure> {
        let stored = self.repository.supervised_execution(auth, id).await?;
        Ok(ExecutionSubmissionView {
            execution: stored.request,
            state: stored.state,
            submitted_at: stored.submitted_at,
        })
    }

    pub(crate) async fn audit(
        &self,
        auth: &AuthContext,
        correlation_id: CorrelationId,
    ) -> Result<AuditPage, ControlPlaneRequestFailure> {
        let mut items = self
            .repository
            .audit_timeline(auth, correlation_id, MAX_AUDIT_EVENTS)
            .await?;
        let partial = items.len() >= usize::try_from(MAX_AUDIT_EVENTS).unwrap_or(usize::MAX);
        items.truncate(usize::try_from(MAX_AUDIT_EVENTS - 1).unwrap_or(500));
        Ok(AuditPage {
            schema_version: "rocketmq-sre.audit-page.v1",
            correlation_id,
            items,
            partial,
        })
    }

    pub(crate) async fn quarantines(
        &self,
        auth: &AuthContext,
        query: &QuarantineListQuery,
    ) -> Result<QuarantinePage, ControlPlaneRequestFailure> {
        require_cluster(auth, query.cluster_id)?;
        let limit = query.limit.unwrap_or(50);
        if !(1..=MAX_QUARANTINES).contains(&limit) {
            return Err(ControlPlaneRequestFailure::validation(
                "invalid_request",
                "quarantine limit must be between 1 and 200",
            ));
        }
        let mut items = self
            .repository
            .resource_quarantines(
                auth,
                query.cluster_id,
                query.include_cleared.unwrap_or(false),
                i64::from(limit + 1),
            )
            .await?;
        let partial = items.len() > usize::try_from(limit).unwrap_or(usize::MAX);
        items.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        Ok(QuarantinePage {
            schema_version: "rocketmq-sre.resource-quarantine-page.v1",
            items,
            partial,
        })
    }

    pub(crate) async fn clear_quarantine(
        &self,
        auth: &AuthContext,
        id: ResourceQuarantineId,
        request: &ClearQuarantineRequest,
        correlation_id: CorrelationId,
    ) -> Result<ResourceQuarantine, ControlPlaneRequestFailure> {
        self.policy.require_approver(auth)?;
        validate_reason(&request.reason)?;
        if request.evidence_ids.is_empty() || request.evidence_ids.len() > 16 {
            return Err(ControlPlaneRequestFailure::validation(
                "verification_evidence_required",
                "quarantine clear requires between one and sixteen Evidence IDs",
            ));
        }
        let quarantine = self.repository.quarantine(auth, id).await?;
        if !quarantine.is_active() {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "quarantine_state_changed",
                "resource quarantine is already cleared",
            ));
        }
        let now = self.now();
        for evidence_id in &request.evidence_ids {
            let evidence = self.repository.evidence(auth, *evidence_id).await?;
            if evidence.cluster_id != quarantine.cluster_id || !self.evidence_is_current(&evidence, now)? {
                return Err(ControlPlaneRequestFailure::conflict_code(
                    "verification_evidence_invalid",
                    "quarantine clear evidence is stale or outside the target cluster",
                ));
            }
        }
        let requested = audit_event(
            auth,
            quarantine.cluster_id,
            correlation_id,
            AuditEventKind::QuarantineClearRequested,
            "approver",
            "resource_quarantine",
            quarantine.id.to_string(),
            "HumanVerificationSubmitted",
            json!({"evidence_ids": request.evidence_ids, "resource_key": quarantine.resource_key}),
            now,
        );
        let cleared = audit_event(
            auth,
            quarantine.cluster_id,
            correlation_id,
            AuditEventKind::QuarantineCleared,
            "approver",
            "resource_quarantine",
            quarantine.id.to_string(),
            "ResourceQuarantineCleared",
            json!({"evidence_ids": request.evidence_ids, "resource_key": quarantine.resource_key}),
            now,
        );
        let audits = [requested, cleared];
        let updated = self
            .repository
            .clear_resource_quarantine(
                &quarantine,
                &auth.subject,
                request.reason.trim(),
                &request.evidence_ids,
                now,
                &audits,
            )
            .await?;
        self.publish_audits(&audits);
        Ok(updated)
    }
}

#[cfg(test)]
mod tests {
    use crate::ControlPlaneRequestFailure;
    use crate::supervised_execution::executor_client::ExecutorDispatchFailure;

    #[test]
    fn definitive_executor_rejections_remain_distinct_from_unconfirmed_failures() {
        let rejection = ExecutorDispatchFailure::Rejected(ControlPlaneRequestFailure::forbidden(
            "executor_rejected",
            "request rejected",
        ));
        let unconfirmed = ExecutorDispatchFailure::Unconfirmed(ControlPlaneRequestFailure::conflict_code(
            "executor_unavailable",
            "executor unavailable",
        ));

        assert!(rejection.is_definitive_rejection());
        assert!(!unconfirmed.is_definitive_rejection());
    }
}
