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

use rocketmq_sre_contracts::ExecutionAction;
use sqlx::{Postgres, Transaction};

use super::super::{logger_qualification, model::StoredExecutionProjection, repository::ActionAdmission};
use super::*;

impl SupervisedExecutionService {
    pub(super) async fn admit_first_dispatch(
        &self,
        auth: &AuthContext,
        projection: &NewExecutionProjection,
        audit: &AuditEvent,
        admission: &ActionAdmission,
    ) -> Result<StoredExecutionProjection, ControlPlaneRequestFailure> {
        let intent = &projection.request;
        let plan = &intent.plan;
        let mut tx = self.repository.pool.begin().await?;
        admission.lock_incident(&mut tx).await?;
        let status: String = sqlx::query_scalar(
            "SELECT status FROM action_plans WHERE id=$1 AND tenant_id=$2 AND cluster_id=$3 AND plan_hash=$4 FOR UPDATE",
        )
        .bind(plan.id.as_uuid()).bind(plan.tenant_id.as_uuid()).bind(plan.cluster_id.as_uuid()).bind(&plan.plan_hash)
        .fetch_optional(&mut *tx).await?.ok_or(ControlPlaneRequestFailure::not_found())?;
        // A concurrent retry owns the same signed intent even after its original proofs expire.
        let existing: Option<String> = sqlx::query_scalar(
            "SELECT idempotency_key FROM executions WHERE tenant_id=$1 AND cluster_id=$2 AND plan_id=$3
             ORDER BY started_at, id LIMIT 1",
        )
        .bind(plan.tenant_id.as_uuid())
        .bind(plan.cluster_id.as_uuid())
        .bind(plan.id.as_uuid())
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(key) = existing {
            tx.rollback().await?;
            if key != intent.idempotency_key {
                return Err(ControlPlaneRequestFailure::conflict_code(
                    "plan_already_dispatched",
                    "this plan already has a signed execution intent",
                ));
            }
            return self
                .repository
                .supervised_execution_by_idempotency(auth, &key)
                .await?
                .ok_or(ControlPlaneRequestFailure::not_found());
        }
        if status != "approved" || plan.steps.is_empty() || plan.steps.len() != admission.logger_targets.len() {
            return Err(not_ready());
        }
        logger_qualification::lock_ledger(&mut tx, plan.tenant_id, plan.cluster_id).await?;
        admission.check_locked(&mut tx).await?;
        let mut deadline = intent.expires_at;
        for step in &plan.steps {
            let (scope, target) = admission.logger_targets.get(&step.id).ok_or_else(not_ready)?;
            if step.action != ExecutionAction::ObservabilityLoggerLevelTtl {
                return Err(not_ready());
            }
            let before = self.now();
            let drill = logger_qualification::current(
                &mut *tx,
                auth,
                plan.cluster_id,
                scope,
                &step.descriptor_version,
                target,
                &plan.created_by,
                before,
            )
            .await?
            .ok_or_else(not_ready)?;
            deadline = deadline.min(drill.valid_until);
            // Only the bounded read endpoint is called inside the admission transaction.
            // The isolated Executor still owns the mutation and its resource fence after commit.
            let sample = self
                .executor
                .read_precondition(&AgentReadRequest {
                    schema_version: EXECUTION_AGENT_SCHEMA_VERSION.to_owned(),
                    tenant_id: plan.tenant_id,
                    cluster_id: plan.cluster_id,
                    execution_id: intent.id,
                    plan_step_id: step.id,
                    action: step.action,
                    descriptor_version: step.descriptor_version.clone(),
                    target: step.resource.clone(),
                    parameters: step.parameters.clone(),
                })
                .await?;
            if sample.logger_target.as_ref() != Some(target)
                || sample.precondition_hash != step.precondition_hash
                || sample.observed_at < super::preparation::persistence_time(before)?
                || sample.observed_at > self.now()
            {
                return Err(not_ready());
            }
        }
        let now = admission.check_locked(&mut tx).await?;
        let grant = PostgresRepository::latest_grant_on(&mut *tx, auth, plan, now).await?;
        if now >= deadline
            || !matches!((grant.as_ref(), intent.approvals.as_slice()), (Some(current), [signed]) if current == signed)
        {
            return Err(not_ready());
        }
        ensure_resources_available(&mut tx, plan).await?;
        // Registry writes are infrequent. Acquire compatible reader locks after the network reads so
        // activation, replacement or creation of an override cannot slip between verification and commit.
        sqlx::query("LOCK TABLE governance_artifacts, governance_versions IN SHARE MODE")
            .execute(&mut *tx)
            .await?;
        if let Some(until) = self
            .governance
            .check_dispatch_governance(
                &mut tx,
                plan.tenant_id,
                plan.cluster_id,
                &self.governance_requirements(plan),
                self.now(),
            )
            .await?
        {
            deadline = deadline.min(until);
        }
        let admitted_at = admission.check_locked(&mut tx).await?;
        if admitted_at >= deadline {
            return Err(not_ready());
        }
        self.repository
            .persist_execution_submission(projection, audit, tx, admitted_at)
            .await
    }
}

async fn ensure_resources_available(
    tx: &mut Transaction<'_, Postgres>,
    plan: &ActionPlan,
) -> Result<(), ControlPlaneRequestFailure> {
    for step in &plan.steps {
        let unavailable: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM resource_quarantines WHERE tenant_id=$1 AND cluster_id=$2 AND resource_key=$3
                AND cleared_at IS NULL AND (action_id IS NULL OR action_id=$4))
             OR EXISTS(SELECT 1 FROM executions WHERE tenant_id=$1 AND cluster_id=$2
                AND state NOT IN ('succeeded','rolled_back','escalated') AND (resource_key=$3 OR
                EXISTS (SELECT 1 FROM jsonb_array_elements(request_snapshot #> '{plan,steps}') s WHERE s->>'resource'=$3)))",
        ).bind(plan.tenant_id.as_uuid()).bind(plan.cluster_id.as_uuid()).bind(&step.resource).bind(step.action.id())
        .fetch_one(&mut **tx).await?;
        if unavailable {
            return Err(not_ready());
        }
    }
    Ok(())
}

fn not_ready() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::conflict_code(
        "action_readiness_blocked",
        "first dispatch requires current independent qualification, approval and matching live target state",
    )
}
