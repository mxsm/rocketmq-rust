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

use chrono::DateTime;
use chrono::Utc;
use rocketmq_sre_contracts::ActionPlan;
use rocketmq_sre_contracts::ActionPlanId;
use rocketmq_sre_contracts::ActionRisk;
use rocketmq_sre_contracts::ApprovalDecision;
use rocketmq_sre_contracts::ApprovalGrant;
use rocketmq_sre_contracts::ApprovalRecord;
use rocketmq_sre_contracts::AuditEvent;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::CorrelationId;
use rocketmq_sre_contracts::DiagnosisRevisionId;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::ExecutionAction;
use rocketmq_sre_contracts::ExecutionId;
use rocketmq_sre_contracts::ExecutionState;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::PlanStatus;
use rocketmq_sre_contracts::PolicyDecision;
use rocketmq_sre_contracts::ResourceQuarantine;
use rocketmq_sre_contracts::ResourceQuarantineId;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sqlx::Postgres;
use sqlx::Row;
use sqlx::Transaction;
use uuid::Uuid;

use super::model::DiagnosisPlanContext;
use super::model::ExternalApprovalSource;
use super::model::NewExecutionProjection;
use super::model::PersistedPlanProjection;
use super::model::StoredExecutionProjection;
use crate::PostgresRepository;
use crate::auth::AuthContext;
use crate::{ControlPlaneError, ControlPlaneRequestFailure};

mod admission;
mod critic;
mod observation;
mod support;

pub(super) use observation::*;

pub(super) use admission::ActionAdmission;
pub(super) use admission::require_current_diagnosis;
use support::*;

pub(super) struct ApprovalPersistence<'a> {
    pub(super) approval: &'a ApprovalRecord,
    pub(super) grant: Option<&'a ApprovalGrant>,
    pub(super) expected_statuses: &'a [PlanStatus],
    pub(super) next_status: PlanStatus,
    pub(super) audits: &'a [AuditEvent],
    pub(super) external_source: Option<&'a ExternalApprovalSource>,
    pub(super) admission: Option<&'a ActionAdmission>,
}

impl PostgresRepository {
    /// Shared exact primary lineage for confirmed revisions retaining their
    /// source invocation. This does not grant current action admission.
    pub(crate) async fn action_primary_model_lineage_valid(
        &self,
        auth: &AuthContext,
        plan: &ActionPlan,
    ) -> Result<bool, ControlPlaneRequestFailure> {
        let context = self
            .diagnosis_plan_context(auth, plan.cluster_id, plan.incident_id, plan.diagnosis_revision)
            .await?;
        Ok(context.primary_model_lineage_valid
            && context.primary_model_invocation_id == Some(plan.primary_model_invocation_id))
    }

    pub(super) async fn diagnosis_plan_context(
        &self,
        auth: &AuthContext,
        cluster_id: ClusterId,
        incident_id: IncidentId,
        diagnosis_revision_id: DiagnosisRevisionId,
    ) -> Result<DiagnosisPlanContext, ControlPlaneRequestFailure> {
        let row = sqlx::query(admission::DIAGNOSIS_CONTEXT_SQL)
            .bind(diagnosis_revision_id.as_uuid())
            .bind(incident_id.as_uuid())
            .bind(auth.tenant_id.as_uuid())
            .bind(cluster_id.as_uuid())
            .fetch_optional(&self.pool)
            .await?
            .ok_or(ControlPlaneRequestFailure::not_found())?;
        admission::context_from_row(&row, incident_id, diagnosis_revision_id)
    }

    pub(super) async fn evidence_linked_to_incident(
        &self,
        auth: &AuthContext,
        incident_id: IncidentId,
        evidence_id: EvidenceId,
    ) -> Result<bool, ControlPlaneRequestFailure> {
        sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1
                FROM evidence_links l
                JOIN evidence_snapshots e ON e.id = l.evidence_id
                JOIN sre_incidents i ON i.id = l.incident_id
                WHERE l.incident_id = $1
                  AND l.evidence_id = $2
                  AND e.tenant_id = $3
                  AND i.tenant_id = $3
                  AND e.cluster_id = i.cluster_id
                  AND (e.expires_at IS NULL OR e.expires_at > NOW())
             )",
        )
        .bind(incident_id.as_uuid())
        .bind(evidence_id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .fetch_one(&self.pool)
        .await
        .map_err(|source| ControlPlaneRequestFailure::from(ControlPlaneError::from(source)))
    }

    pub(super) async fn next_action_plan_version(
        &self,
        auth: &AuthContext,
        incident_id: IncidentId,
    ) -> Result<u32, ControlPlaneRequestFailure> {
        let next: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(p.version), 0)::BIGINT + 1
             FROM action_plans p
             JOIN sre_incidents i ON i.id = p.incident_id
             WHERE p.incident_id = $1 AND p.tenant_id = $2
               AND i.tenant_id = $2",
        )
        .bind(incident_id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .fetch_one(&self.pool)
        .await?;
        u32::try_from(next).map_err(|source| {
            ControlPlaneRequestFailure::from(ControlPlaneError::validation_source("invalid_plan_version", source))
        })
    }

    pub(super) async fn persist_plan_bundle(
        &self,
        plan: &ActionPlan,
        risk: ActionRisk,
        decision: &PolicyDecision,
        audits: &[AuditEvent],
        admission: &ActionAdmission,
    ) -> Result<(), ControlPlaneRequestFailure> {
        let mut transaction = self.pool.begin().await?;
        admission.lock_and_check(&mut transaction).await?;
        let next_version: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(version),0)::BIGINT+1 FROM action_plans WHERE incident_id=$1 AND tenant_id=$2",
        )
        .bind(plan.incident_id.as_uuid())
        .bind(plan.tenant_id.as_uuid())
        .fetch_one(&mut *transaction)
        .await?;
        if next_version != i64::from(plan.version) {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "plan_revision_changed",
                "the immutable candidate version changed before admission",
            ));
        }
        sqlx::query(
            "INSERT INTO action_plans (
                id, tenant_id, cluster_id, incident_id, diagnosis_revision_id,
                primary_model_invocation_id, version, plan_hash, evidence_hash,
                risk, status, request_snapshot, created_by, created_at,
                expires_at, submitted_at
             ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, $9,
                $10, $11, $12, $13, $14,
                $15, $16
             )",
        )
        .bind(plan.id.as_uuid())
        .bind(plan.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(plan.incident_id.as_uuid())
        .bind(plan.diagnosis_revision.as_uuid())
        .bind(plan.primary_model_invocation_id.as_uuid())
        .bind(i32::try_from(plan.version).map_err(|_| {
            ControlPlaneRequestFailure::validation("invalid_plan_version", "plan version exceeds PostgreSQL INTEGER")
        })?)
        .bind(&plan.plan_hash)
        .bind(&plan.evidence_hash)
        .bind(risk_name(risk)?)
        .bind(plan_status_name(plan.status))
        .bind(json_value(plan)?)
        .bind(&plan.created_by)
        .bind(plan.created_at)
        .bind(plan.expires_at)
        .bind(plan.submitted_at)
        .execute(&mut *transaction)
        .await?;
        insert_policy(&mut transaction, decision).await?;
        for audit in audits {
            insert_audit(&mut transaction, audit).await?;
        }
        transaction.commit().await?;
        Ok(())
    }

    pub(super) async fn supervised_plan(
        &self,
        auth: &AuthContext,
        id: ActionPlanId,
    ) -> Result<PersistedPlanProjection, ControlPlaneRequestFailure> {
        let row = sqlx::query(
            "SELECT request_snapshot, risk, status, submitted_at
             FROM action_plans
             WHERE id = $1 AND tenant_id = $2",
        )
        .bind(id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(ControlPlaneRequestFailure::not_found())?;
        let mut plan: ActionPlan = from_json(row.try_get("request_snapshot")?)?;
        plan.status = parse_plan_status(row.try_get("status")?)?;
        plan.submitted_at = row.try_get("submitted_at")?;
        if !auth.clusters.contains(&plan.cluster_id) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "cluster_not_allowed",
                "plan cluster is outside the authenticated scope",
            ));
        }
        Ok(PersistedPlanProjection {
            plan,
            risk: parse_risk(row.try_get("risk")?)?,
        })
    }

    pub(super) async fn latest_policy_decision(
        &self,
        auth: &AuthContext,
        plan: &ActionPlan,
    ) -> Result<Option<PolicyDecision>, ControlPlaneRequestFailure> {
        let snapshot: Option<Value> = sqlx::query_scalar(
            "SELECT decision_snapshot
             FROM policy_decisions
             WHERE tenant_id = $1 AND cluster_id = $2
               AND plan_id = $3 AND plan_hash = $4
             ORDER BY evaluated_at DESC, id DESC
             LIMIT 1",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(plan.id.as_uuid())
        .bind(&plan.plan_hash)
        .fetch_optional(&self.pool)
        .await?;
        snapshot.map(from_json).transpose()
    }

    pub(super) async fn latest_approval(
        &self,
        auth: &AuthContext,
        plan: &ActionPlan,
    ) -> Result<Option<ApprovalRecord>, ControlPlaneRequestFailure> {
        let snapshot: Option<Value> = sqlx::query_scalar(
            "SELECT approval_snapshot
             FROM approvals
             WHERE tenant_id = $1 AND cluster_id = $2
               AND plan_id = $3 AND plan_hash = $4
             ORDER BY decided_at DESC, id DESC
             LIMIT 1",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(plan.id.as_uuid())
        .bind(&plan.plan_hash)
        .fetch_optional(&self.pool)
        .await?;
        snapshot.map(from_json).transpose()
    }

    pub(super) async fn plan_has_execution(&self, plan: &ActionPlan) -> Result<bool, ControlPlaneRequestFailure> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM executions WHERE tenant_id=$1 AND cluster_id=$2 AND plan_id=$3)",
        )
        .bind(plan.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(plan.id.as_uuid())
        .fetch_one(&self.pool)
        .await?)
    }

    pub(super) async fn current_approval_grant(
        &self,
        auth: &AuthContext,
        plan: &ActionPlan,
        now: DateTime<Utc>,
    ) -> Result<Option<ApprovalGrant>, ControlPlaneRequestFailure> {
        Self::latest_grant_on(&self.pool, auth, plan, now).await
    }

    pub(super) async fn latest_grant_on<'e>(
        connection: impl sqlx::PgExecutor<'e>,
        auth: &AuthContext,
        plan: &ActionPlan,
        now: DateTime<Utc>,
    ) -> Result<Option<ApprovalGrant>, ControlPlaneRequestFailure> {
        let snapshot: Option<Option<Value>> = sqlx::query_scalar(
            "SELECT CASE WHEN decision = 'approved' AND expires_at > $5 THEN approval_grant_snapshot END
             FROM approvals WHERE tenant_id = $1 AND cluster_id = $2 AND plan_id = $3 AND plan_hash = $4
             ORDER BY decided_at DESC, id DESC LIMIT 1",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(plan.id.as_uuid())
        .bind(&plan.plan_hash)
        .bind(now)
        .fetch_optional(connection)
        .await?;
        snapshot.flatten().map(from_json).transpose()
    }

    pub(super) async fn persist_approval_decision(
        &self,
        plan: &ActionPlan,
        input: ApprovalPersistence<'_>,
    ) -> Result<ActionPlan, ControlPlaneRequestFailure> {
        let ApprovalPersistence {
            approval,
            grant,
            expected_statuses,
            next_status,
            audits,
            external_source,
            admission,
        } = input;
        let expected = expected_statuses
            .iter()
            .map(|status| plan_status_name(*status))
            .collect::<Vec<_>>();
        let mut transaction = self.pool.begin().await?;
        if let Some(admission) = admission {
            admission.lock_incident(&mut transaction).await?;
        }
        sqlx::query(
            "SELECT id FROM action_plans WHERE id=$1 AND tenant_id=$2 AND cluster_id=$3 AND plan_hash=$4 FOR UPDATE",
        )
        .bind(plan.id.as_uuid())
        .bind(plan.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(&plan.plan_hash)
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or(ControlPlaneRequestFailure::not_found())?;
        let admission_time = if let Some(admission) = admission {
            admission.check_locked(&mut transaction).await?
        } else {
            approval.decided_at
        };
        if approval.expires_at <= admission_time {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "approval_expired",
                "approval expired before admission",
            ));
        }
        let changed = sqlx::query(
            "UPDATE action_plans
             SET status = $3
             WHERE id = $1 AND status = ANY($2)
               AND plan_hash = $4 AND expires_at > $5
               AND (status <> 'approved' OR NOT EXISTS (SELECT 1 FROM executions WHERE plan_id = $1))",
        )
        .bind(plan.id.as_uuid())
        .bind(&expected)
        .bind(plan_status_name(next_status))
        .bind(&plan.plan_hash)
        .bind(admission_time)
        .execute(&mut *transaction)
        .await?;
        if changed.rows_affected() != 1 {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "plan_state_changed",
                "plan is no longer in an approvable state",
            ));
        }
        sqlx::query(
            "INSERT INTO approvals (
                id, tenant_id, cluster_id, plan_id, plan_hash,
                requester_subject, approver_subject, approver_role,
                decision, reason, approval_snapshot, decided_at, expires_at,
                precondition_hash, approval_grant_snapshot
             ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8,
                $9, $10, $11, $12, $13,
                $14, $15
             )",
        )
        .bind(approval.id.as_uuid())
        .bind(approval.tenant_id.as_uuid())
        .bind(approval.cluster_id.as_uuid())
        .bind(approval.plan_id.as_uuid())
        .bind(&approval.plan_hash)
        .bind(&approval.requester_subject)
        .bind(&approval.approver_subject)
        .bind(&approval.approver_role)
        .bind(approval_decision_name(approval.decision))
        .bind(&approval.reason)
        .bind(json_value(approval)?)
        .bind(approval.decided_at)
        .bind(approval.expires_at)
        .bind(grant.map(|grant| grant.precondition_hash.as_str()))
        .bind(grant.map(json_value).transpose()?)
        .execute(&mut *transaction)
        .await?;
        if let Some(source) = external_source {
            sqlx::query(
                "INSERT INTO external_approval_events (
                    target_id, external_event_id, external_ticket_key,
                    plan_id, plan_hash, decision, subject, mfa_verified,
                    step_up_verified, approval_id, input_snapshot, received_at
                 ) VALUES (
                    $1, $2, $3,
                    $4, $5, $6, $7, $8,
                    $9, $10, $11, $12
                 )",
            )
            .bind(source.target_id.as_uuid())
            .bind(&source.input.external_event_id)
            .bind(&source.input.external_ticket_key)
            .bind(source.input.plan_id.as_uuid())
            .bind(&source.input.plan_hash)
            .bind(approval_decision_name(source.input.decision))
            .bind(&source.input.subject)
            .bind(source.input.mfa_verified)
            .bind(source.input.step_up_verified)
            .bind(approval.id.as_uuid())
            .bind(json_value(&source.input)?)
            .bind(source.received_at)
            .execute(&mut *transaction)
            .await
            .map_err(map_external_approval_error)?;
        }
        for audit in audits {
            insert_audit(&mut transaction, audit).await?;
        }
        transaction.commit().await?;
        let mut updated = plan.clone();
        updated.status = next_status;
        Ok(updated)
    }

    pub(super) async fn resource_is_quarantined(
        &self,
        auth: &AuthContext,
        cluster_id: ClusterId,
        resource_key: &str,
        action: ExecutionAction,
    ) -> Result<bool, ControlPlaneRequestFailure> {
        sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1
                FROM resource_quarantines
                WHERE tenant_id = $1 AND cluster_id = $2
                  AND resource_key = $3 AND cleared_at IS NULL
                  AND (action_id IS NULL OR action_id = $4)
             )",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster_id.as_uuid())
        .bind(resource_key)
        .bind(action.id())
        .fetch_one(&self.pool)
        .await
        .map_err(|source| ControlPlaneRequestFailure::from(ControlPlaneError::from(source)))
    }

    pub(super) async fn resource_has_active_change(
        &self,
        auth: &AuthContext,
        cluster_id: ClusterId,
        resource_key: &str,
    ) -> Result<bool, ControlPlaneRequestFailure> {
        sqlx::query_scalar(
            "SELECT EXISTS (
                SELECT 1
                FROM executions
                WHERE tenant_id = $1 AND cluster_id = $2
                  AND resource_key = $3
                  AND state NOT IN ('succeeded', 'rolled_back', 'escalated')
             )",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster_id.as_uuid())
        .bind(resource_key)
        .fetch_one(&self.pool)
        .await
        .map_err(|source| ControlPlaneRequestFailure::from(ControlPlaneError::from(source)))
    }

    pub(super) async fn persist_execution_submission(
        &self,
        projection: &NewExecutionProjection,
        audit: &AuditEvent,
        mut transaction: Transaction<'_, Postgres>,
        admitted_at: DateTime<Utc>,
    ) -> Result<StoredExecutionProjection, ControlPlaneRequestFailure> {
        if projection.request.expires_at <= admitted_at {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "execution_expired",
                "the new execution intent expired before admission",
            ));
        }
        let inserted = sqlx::query(
            "INSERT INTO executions (
                id, tenant_id, cluster_id, correlation_id, plan_id, plan_hash,
                resource_key, action_id, idempotency_key, state,
                request_snapshot, requested_by, started_at, completed_at, updated_at
             ) VALUES (
                $1, $2, $3, $4, $5, $6,
                $7, $8, $9, 'pending',
                $10, $11, $12, NULL, $12
             )
             ON CONFLICT (idempotency_key) DO NOTHING",
        )
        .bind(projection.id.as_uuid())
        .bind(projection.tenant_id.as_uuid())
        .bind(projection.cluster_id.as_uuid())
        .bind(projection.correlation_id.as_uuid())
        .bind(projection.request.plan.id.as_uuid())
        .bind(&projection.request.plan.plan_hash)
        .bind(&projection.resource_key)
        .bind(&projection.action_id)
        .bind(&projection.request.idempotency_key)
        .bind(json_value(&projection.request)?)
        .bind(&projection.request.requested_by)
        .bind(projection.request.issued_at)
        .execute(&mut *transaction)
        .await?;
        if inserted.rows_affected() == 1 {
            insert_audit(&mut transaction, audit).await?;
            transaction.commit().await?;
            return Ok(StoredExecutionProjection {
                request: projection.request.clone(),
                state: ExecutionState::Pending,
                submitted_at: projection.request.issued_at,
            });
        }
        transaction.rollback().await?;
        let existing = self
            .execution_by_idempotency(&projection.request.idempotency_key)
            .await?;
        if existing.request.tenant_id != projection.tenant_id
            || existing.request.cluster_id != projection.cluster_id
            || existing.request.plan.plan_hash != projection.request.plan.plan_hash
            || existing.request.requested_by != projection.request.requested_by
        {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "idempotency_conflict",
                "idempotency key is already bound to a different execution request",
            ));
        }
        Ok(existing)
    }

    pub(super) async fn persist_execution_dispatch_rejection(
        &self,
        execution_id: ExecutionId,
        rejected_at: DateTime<Utc>,
        audit: &AuditEvent,
    ) -> Result<bool, ControlPlaneRequestFailure> {
        let mut transaction = self.pool.begin().await?;
        let updated = sqlx::query(
            "UPDATE executions
             SET state = 'escalated', completed_at = $2, updated_at = $2
             WHERE id = $1 AND state = 'pending'",
        )
        .bind(execution_id.as_uuid())
        .bind(rejected_at)
        .execute(&mut *transaction)
        .await?;
        if updated.rows_affected() != 1 {
            transaction.rollback().await?;
            return Ok(false);
        }
        insert_audit(&mut transaction, audit).await?;
        transaction.commit().await?;
        Ok(true)
    }

    async fn execution_by_idempotency(
        &self,
        idempotency_key: &str,
    ) -> Result<StoredExecutionProjection, ControlPlaneRequestFailure> {
        let row = sqlx::query(
            "SELECT request_snapshot, state, started_at
             FROM executions
             WHERE idempotency_key = $1",
        )
        .bind(idempotency_key)
        .fetch_optional(&self.pool)
        .await?
        .ok_or(ControlPlaneRequestFailure::not_found())?;
        Ok(StoredExecutionProjection {
            request: from_json(row.try_get("request_snapshot")?)?,
            state: parse_execution_state(row.try_get("state")?)?,
            submitted_at: row.try_get("started_at")?,
        })
    }

    pub(super) async fn supervised_execution_by_idempotency(
        &self,
        auth: &AuthContext,
        idempotency_key: &str,
    ) -> Result<Option<StoredExecutionProjection>, ControlPlaneRequestFailure> {
        let row = sqlx::query(
            "SELECT request_snapshot, state, started_at
             FROM executions
             WHERE idempotency_key = $1 AND tenant_id = $2",
        )
        .bind(idempotency_key)
        .bind(auth.tenant_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let projection = StoredExecutionProjection {
            request: from_json(row.try_get("request_snapshot")?)?,
            state: parse_execution_state(row.try_get("state")?)?,
            submitted_at: row.try_get("started_at")?,
        };
        if !auth.clusters.contains(&projection.request.cluster_id) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "cluster_not_allowed",
                "execution cluster is outside the authenticated scope",
            ));
        }
        Ok(Some(projection))
    }

    pub(super) async fn supervised_execution(
        &self,
        auth: &AuthContext,
        id: ExecutionId,
    ) -> Result<StoredExecutionProjection, ControlPlaneRequestFailure> {
        let row = sqlx::query(
            "SELECT request_snapshot, state, started_at
             FROM executions
             WHERE id = $1 AND tenant_id = $2",
        )
        .bind(id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(ControlPlaneRequestFailure::not_found())?;
        let projection = StoredExecutionProjection {
            request: from_json(row.try_get("request_snapshot")?)?,
            state: parse_execution_state(row.try_get("state")?)?,
            submitted_at: row.try_get("started_at")?,
        };
        if !auth.clusters.contains(&projection.request.cluster_id) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "cluster_not_allowed",
                "execution cluster is outside the authenticated scope",
            ));
        }
        Ok(projection)
    }

    pub(super) async fn audit_timeline(
        &self,
        auth: &AuthContext,
        correlation_id: CorrelationId,
        limit: i64,
    ) -> Result<Vec<AuditEvent>, ControlPlaneRequestFailure> {
        let clusters = auth.clusters.iter().map(|id| id.as_uuid()).collect::<Vec<_>>();
        let snapshots: Vec<Value> = sqlx::query_scalar(
            "SELECT event_snapshot
             FROM audit_events
             WHERE tenant_id = $1 AND correlation_id = $2
               AND cluster_id = ANY($3)
             ORDER BY sequence_id ASC
             LIMIT $4",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(correlation_id.as_uuid())
        .bind(&clusters)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        snapshots.into_iter().map(from_json).collect()
    }

    pub(super) async fn resource_quarantines(
        &self,
        auth: &AuthContext,
        cluster_id: ClusterId,
        include_cleared: bool,
        limit: i64,
    ) -> Result<Vec<ResourceQuarantine>, ControlPlaneRequestFailure> {
        let rows = sqlx::query(
            "SELECT id, tenant_id, cluster_id, resource_key, action_id,
                    reason_code, source_execution_id, evidence_ids,
                    created_by, created_at, cleared_by, clear_reason,
                    clear_evidence_ids, cleared_at
             FROM resource_quarantines
             WHERE tenant_id = $1 AND cluster_id = $2
               AND ($3 OR cleared_at IS NULL)
             ORDER BY created_at DESC, id DESC
             LIMIT $4",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster_id.as_uuid())
        .bind(include_cleared)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        rows.iter().map(quarantine_from_row).collect()
    }

    pub(super) async fn quarantine(
        &self,
        auth: &AuthContext,
        id: ResourceQuarantineId,
    ) -> Result<ResourceQuarantine, ControlPlaneRequestFailure> {
        let row = sqlx::query(
            "SELECT id, tenant_id, cluster_id, resource_key, action_id,
                    reason_code, source_execution_id, evidence_ids,
                    created_by, created_at, cleared_by, clear_reason,
                    clear_evidence_ids, cleared_at
             FROM resource_quarantines
             WHERE id = $1 AND tenant_id = $2",
        )
        .bind(id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .fetch_optional(&self.pool)
        .await?
        .ok_or(ControlPlaneRequestFailure::not_found())?;
        let quarantine = quarantine_from_row(&row)?;
        if !auth.clusters.contains(&quarantine.cluster_id) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "cluster_not_allowed",
                "quarantine cluster is outside the authenticated scope",
            ));
        }
        Ok(quarantine)
    }

    pub(super) async fn clear_resource_quarantine(
        &self,
        quarantine: &ResourceQuarantine,
        cleared_by: &str,
        reason: &str,
        evidence_ids: &[EvidenceId],
        cleared_at: DateTime<Utc>,
        audits: &[AuditEvent],
    ) -> Result<ResourceQuarantine, ControlPlaneRequestFailure> {
        let evidence_ids = evidence_ids.iter().map(|id| id.as_uuid()).collect::<Vec<_>>();
        let mut transaction = self.pool.begin().await?;
        for audit in audits.iter().take(1) {
            insert_audit(&mut transaction, audit).await?;
        }
        let row = sqlx::query(
            "UPDATE resource_quarantines
             SET cleared_by = $2, clear_reason = $3,
                 clear_evidence_ids = $4, cleared_at = $5
             WHERE id = $1 AND cleared_at IS NULL
             RETURNING id, tenant_id, cluster_id, resource_key, action_id,
                       reason_code, source_execution_id, evidence_ids,
                       created_by, created_at, cleared_by, clear_reason,
                       clear_evidence_ids, cleared_at",
        )
        .bind(quarantine.id.as_uuid())
        .bind(cleared_by)
        .bind(reason)
        .bind(&evidence_ids)
        .bind(cleared_at)
        .fetch_optional(&mut *transaction)
        .await?
        .ok_or_else(|| {
            ControlPlaneRequestFailure::conflict_code(
                "quarantine_state_changed",
                "resource quarantine was already cleared",
            )
        })?;
        for audit in audits.iter().skip(1) {
            insert_audit(&mut transaction, audit).await?;
        }
        transaction.commit().await?;
        quarantine_from_row(&row)
    }
}

fn map_external_approval_error(error: sqlx::Error) -> ControlPlaneRequestFailure {
    if let sqlx::Error::Database(database) = &error
        && database.is_unique_violation()
    {
        return ControlPlaneRequestFailure::conflict_code(
            "external_approval_duplicate",
            "external approval event was already applied",
        );
    }
    ControlPlaneRequestFailure::from(ControlPlaneError::database(error))
}
