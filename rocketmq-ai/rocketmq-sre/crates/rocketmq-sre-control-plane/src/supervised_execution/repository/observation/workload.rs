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

use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{ExecutionRequest, ExecutionWorkloadEvidence, ExecutionWorkloadPhase, InvestigationId};
use sqlx::{Postgres, Transaction};
use uuid::Uuid;

use crate::ControlPlaneRequestFailure;
use crate::finops::measurements::{MeasurementFact, WorkloadWindowPhase, valid_reference};

#[derive(sqlx::FromRow)]
struct Measurement {
    id: Uuid,
    investigation_id: Uuid,
    source_ref: String,
    fact: serde_json::Value,
    window_start: Option<DateTime<Utc>>,
    effective_at: DateTime<Utc>,
}

pub(super) async fn read(
    tx: &mut Transaction<'_, Postgres>,
    request: &ExecutionRequest,
) -> Result<(Vec<ExecutionWorkloadEvidence>, bool), ControlPlaneRequestFailure> {
    let approvers: Vec<&str> = request
        .approvals
        .iter()
        .map(|grant| grant.approver_subject.as_str())
        .collect();
    let rows = sqlx::query_as::<_, Measurement>(
        "SELECT m.id,m.investigation_id,m.source_ref,m.fact,m.window_start,m.effective_at
         FROM investigation_measurements m JOIN investigations v ON v.id=m.investigation_id
          AND v.tenant_id=m.tenant_id AND v.cluster_id=m.cluster_id
         JOIN sre_incidents i ON i.id=$4 AND i.tenant_id=m.tenant_id AND i.cluster_id=m.cluster_id
          AND (v.incident_id=i.id OR i.investigation_id=v.id)
         WHERE m.tenant_id=$1 AND m.cluster_id=$2 AND m.kind IN ('workload_sli','workload_inapplicable')
          AND COALESCE(m.fact#>>'{execution,binding,execution_id}',m.fact#>>'{binding,execution_id}')=$3
          AND m.recorded_by<>$5 AND m.recorded_by<>$6 AND m.recorded_by<>v.created_by_subject AND m.recorded_by<>ALL($7)
         ORDER BY m.effective_at DESC,m.id DESC LIMIT 33",
    )
    .bind(request.tenant_id.as_uuid())
    .bind(request.cluster_id.as_uuid())
    .bind(request.id.to_string())
    .bind(request.plan.incident_id.as_uuid())
    .bind(&request.requested_by)
    .bind(&request.plan.created_by)
    .bind(approvers)
    .fetch_all(&mut **tx)
    .await?;
    let mut partial = rows.len() > 32;
    let mut out = Vec::new();
    for row in rows.into_iter().take(32) {
        let fact = serde_json::from_value::<MeasurementFact>(row.fact);
        let (binding, phase, objective_ref, good, total, target) = match fact {
            Ok(MeasurementFact::WorkloadSli {
                execution: Some(window),
                objective_ref,
                window_start,
                window_end,
                good,
                total,
                target_basis_points,
            }) if row
                .window_start
                .is_some_and(|t| t.timestamp_micros() == window_start.timestamp_micros())
                && row.effective_at.timestamp_micros() == window_end.timestamp_micros()
                && window_start < window_end
                && good <= total
                && (1..=10_000).contains(&target_basis_points) =>
            {
                let phase = match window.phase {
                    WorkloadWindowPhase::Baseline => ExecutionWorkloadPhase::Baseline,
                    WorkloadWindowPhase::Outcome => ExecutionWorkloadPhase::Outcome,
                };
                (
                    window.binding,
                    phase,
                    objective_ref,
                    Some(good),
                    Some(total),
                    Some(target_basis_points),
                )
            }
            Ok(MeasurementFact::WorkloadInapplicable {
                binding, objective_ref, ..
            }) => (
                binding,
                ExecutionWorkloadPhase::NotApplicable,
                objective_ref,
                None,
                None,
                None,
            ),
            _ => {
                partial = true;
                continue;
            }
        };
        if binding.execution_id != request.id
            || !request.plan.steps.iter().any(|s| s.id == binding.plan_step_id)
            || !valid_reference(&row.source_ref)
            || !valid_reference(&binding.population_ref)
            || !valid_reference(&objective_ref)
        {
            partial = true;
            continue;
        }
        out.push(ExecutionWorkloadEvidence {
            measurement_id: row.id,
            investigation_id: InvestigationId::from_uuid(row.investigation_id),
            plan_step_id: binding.plan_step_id,
            population_ref: binding.population_ref,
            objective_ref,
            source_ref: row.source_ref,
            phase,
            window_start: row.window_start,
            effective_at: row.effective_at,
            good,
            total,
            target_basis_points: target,
        });
    }
    Ok((out, partial))
}
