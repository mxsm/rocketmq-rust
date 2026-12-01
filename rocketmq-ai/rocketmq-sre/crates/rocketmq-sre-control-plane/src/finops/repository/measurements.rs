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

use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{ClusterId, InvestigationId};
use sqlx::{Postgres, Row, Transaction, postgres::PgRow, types::Json};
use uuid::Uuid;

use super::FinOpsRepository;
use crate::{
    ControlPlaneRequestFailure,
    auth::AuthContext,
    finops::measurements::{
        CaseMeasures, MeasurementFact, MeasurementHistory, MeasurementReceipt, MeasurementReport, MeasurementSummary,
        MeasurementWindow, RecordMeasurement, invalid_measurement, valid_reference,
    },
};

impl FinOpsRepository {
    pub(in crate::finops) async fn record_measurement(
        &self,
        auth: &AuthContext,
        request: &RecordMeasurement,
        now: DateTime<Utc>,
    ) -> Result<MeasurementReceipt, ControlPlaneRequestFailure> {
        if !valid_reference(&request.source_ref) {
            return Err(invalid_measurement());
        }
        let mut tx = self.pool.begin().await?;
        // Serialize edits to a case so an effort recorder cannot also become its independent reviewer.
        let case = sqlx::query(
            "SELECT created_at,created_by_subject FROM investigations
            WHERE id=$1 AND tenant_id=$2 AND cluster_id=$3 FOR UPDATE",
        )
        .bind(request.investigation_id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .bind(request.cluster_id.as_uuid())
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(ControlPlaneRequestFailure::not_found)?;
        if let Some(prior) = find_source(&mut tx, auth, request).await? {
            return matching_receipt(prior, auth, request);
        }
        let opened: DateTime<Utc> = case.try_get("created_at")?;
        let owner: String = case.try_get("created_by_subject")?;
        let kind = request.fact.kind();
        let independent = request.fact.needs_independent_reviewer();
        if independent || kind == "operator_time" {
            let incompatible = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS(SELECT FROM investigation_measurements WHERE investigation_id=$1 AND recorded_by=$2
                 AND ((kind='operator_time' AND $3) OR (kind IN ('useful_evidence','workload_sli','workload_inapplicable','actionability') AND NOT $3)))")
                .bind(request.investigation_id.as_uuid()).bind(&auth.subject).bind(independent).fetch_one(&mut *tx).await?;
            if incompatible || (independent && owner == auth.subject) {
                return Err(ControlPlaneRequestFailure::forbidden(
                    "independent_measurement_required",
                    "reviewer must be independent of the investigation owner and recorded work",
                ));
            }
        }
        if let Some(binding) = request.fact.execution_binding() {
            if !valid_reference(&binding.population_ref) {
                return Err(invalid_measurement());
            }
            let scoped: bool = sqlx::query_scalar(include_str!("execution_measurement_scope.sql"))
                .bind(auth.tenant_id.as_uuid())
                .bind(request.cluster_id.as_uuid())
                .bind(binding.execution_id.as_uuid())
                .bind(request.investigation_id.as_uuid())
                .bind(&auth.subject)
                .bind(binding.plan_step_id.to_string())
                .bind(matches!(&request.fact, MeasurementFact::WorkloadInapplicable { .. }))
                .fetch_one(&mut *tx)
                .await?;
            if !scoped {
                return Err(ControlPlaneRequestFailure::forbidden(
                    "independent_execution_measurement_required",
                    "an independent recorder and a case-linked accepted execution step are required",
                ));
            }
        }
        let (start, effective) = match &request.fact {
            MeasurementFact::UsefulEvidence { evidence_id } => {
                let collected = sqlx::query_scalar::<_, DateTime<Utc>>(
                    "SELECT e.collected_at FROM evidence_snapshots e JOIN investigations i ON i.id=$1
                     WHERE e.id=$2 AND e.tenant_id=i.tenant_id AND e.cluster_id=i.cluster_id AND (e.expires_at IS NULL OR e.expires_at>$3)
                     AND (e.investigation_id=i.id OR EXISTS(SELECT FROM evidence_links l WHERE l.evidence_id=e.id AND l.investigation_id=i.id)
                        OR EXISTS (SELECT FROM investigation_diagnosis_revisions r WHERE r.investigation_id=i.id AND e.id=ANY(r.evidence_ids))
                        OR EXISTS (SELECT FROM investigation_run_revisions r WHERE r.investigation_id=i.id AND r.revision_snapshot->'evidence_ids' ? e.id::text)
                        OR EXISTS (SELECT FROM sre_incidents inc WHERE inc.tenant_id=i.tenant_id AND inc.cluster_id=i.cluster_id
                            AND (inc.id=i.incident_id OR inc.investigation_id=i.id) AND (inc.id=e.incident_id OR EXISTS
                              (SELECT FROM evidence_links l WHERE l.evidence_id=e.id AND l.incident_id=inc.id))))")
                    .bind(request.investigation_id.as_uuid()).bind(evidence_id.as_uuid()).bind(now)
                    .fetch_optional(&mut *tx).await?.ok_or_else(ControlPlaneRequestFailure::not_found)?;
                (None, collected)
            }
            MeasurementFact::WorkloadSli {
                objective_ref,
                execution: _,
                window_start,
                window_end,
                good,
                total,
                target_basis_points,
            } => {
                if !valid_reference(objective_ref) || good > total || !(1..=10_000).contains(target_basis_points) {
                    return Err(invalid_measurement());
                }
                (Some(*window_start), *window_end)
            }
            MeasurementFact::OperatorTime { from, to } => {
                // One operator can record time on different cases concurrently. Prevent double counting across them.
                sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
                    .bind(format!("operator-time:{}:{}", auth.tenant_id, auth.subject))
                    .execute(&mut *tx)
                    .await?;
                let overlap = sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT FROM investigation_measurements
                    WHERE tenant_id=$1 AND recorded_by=$2 AND kind='operator_time' AND window_start<$4 AND effective_at>$3)")
                    .bind(auth.tenant_id.as_uuid()).bind(&auth.subject).bind(from).bind(to).fetch_one(&mut *tx).await?;
                if overlap {
                    return Err(ControlPlaneRequestFailure::conflict_code(
                        "operator_time_overlap",
                        "operator time overlaps a recorded interval",
                    ));
                }
                (Some(*from), *to)
            }
            MeasurementFact::ProviderInvoice { as_of, usd_micros } => {
                if !(0..=9_007_199_254_740_991).contains(usd_micros) {
                    return Err(invalid_measurement());
                }
                let exists = sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(SELECT FROM investigation_measurements WHERE investigation_id=$1
                      AND kind='provider_invoice' AND effective_at=$2)",
                )
                .bind(request.investigation_id.as_uuid())
                .bind(as_of)
                .fetch_one(&mut *tx)
                .await?;
                if exists {
                    return Err(ControlPlaneRequestFailure::conflict_code(
                        "invoice_as_of_conflict",
                        "a reconciled invoice already exists for this timestamp",
                    ));
                }
                (None, *as_of)
            }
            MeasurementFact::WorkloadInapplicable { objective_ref, .. } => {
                if !valid_reference(objective_ref) {
                    return Err(invalid_measurement());
                }
                (None, now)
            }
            MeasurementFact::Actionability { .. } => (None, now),
        };
        if effective > now
            || start.is_some_and(|start| start >= effective || start < opened)
            || (effective < opened && !matches!(request.fact, MeasurementFact::UsefulEvidence { .. }))
        {
            return Err(invalid_measurement());
        }
        // A second case can race on the same external source identity. Re-read the committed winner.
        sqlx::query("INSERT INTO investigation_measurements(id,tenant_id,cluster_id,investigation_id,kind,source_ref,fact,window_start,effective_at,recorded_by,recorded_at)
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) ON CONFLICT(tenant_id,cluster_id,kind,source_ref) DO NOTHING")
            .bind(Uuid::new_v4()).bind(auth.tenant_id.as_uuid()).bind(request.cluster_id.as_uuid()).bind(request.investigation_id.as_uuid())
            .bind(kind).bind(&request.source_ref).bind(Json(&request.fact)).bind(start).bind(effective).bind(&auth.subject).bind(now)
            .execute(&mut *tx).await?;
        let result = find_source(&mut tx, auth, request)
            .await?
            .ok_or_else(ControlPlaneRequestFailure::not_found)?;
        let receipt = matching_receipt(result, auth, request)?;
        tx.commit().await?;
        Ok(receipt)
    }

    pub(in crate::finops) async fn measured_report(
        &self,
        auth: &AuthContext,
        window: &MeasurementWindow,
        now: DateTime<Utc>,
    ) -> Result<MeasurementReport, ControlPlaneRequestFailure> {
        if window.from >= window.to || window.to - window.from > Duration::days(366) {
            return Err(invalid_measurement());
        }
        let row = sqlx::query(include_str!("measured_report.sql"))
            .bind(auth.tenant_id.as_uuid())
            .bind(window.cluster_id.as_uuid())
            .bind(window.from)
            .bind(window.to)
            .bind(now)
            .fetch_one(&self.pool)
            .await?;
        let summary = row.try_get::<Json<MeasurementSummary>, _>("summary")?.0;
        let cases = row.try_get::<Json<Vec<CaseMeasures>>, _>("cases")?.0;
        Ok(MeasurementReport {
            tenant_id: auth.tenant_id,
            cluster_id: window.cluster_id,
            from: window.from,
            to: window.to,
            observed_at: now,
            cases_truncated: summary.investigations > cases.len() as i64,
            summary,
            cases,
        })
    }

    pub(in crate::finops) async fn measurement_history(
        &self,
        auth: &AuthContext,
        cluster: ClusterId,
        case: InvestigationId,
    ) -> Result<MeasurementHistory, ControlPlaneRequestFailure> {
        let in_scope = sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT FROM investigations WHERE tenant_id=$1 AND cluster_id=$2 AND id=$3)",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(case.as_uuid())
        .fetch_one(&self.pool)
        .await?;
        if !in_scope {
            return Err(ControlPlaneRequestFailure::not_found());
        }
        let rows=sqlx::query("SELECT id, investigation_id, source_ref, fact, effective_at, recorded_at, recorded_by
            FROM investigation_measurements WHERE tenant_id=$1 AND cluster_id=$2 AND investigation_id=$3 ORDER BY recorded_at DESC,id DESC LIMIT 101")
            .bind(auth.tenant_id.as_uuid()).bind(cluster.as_uuid()).bind(case.as_uuid()).fetch_all(&self.pool).await?;
        let truncated = rows.len() > 100;
        let items = rows.iter().take(100).map(receipt).collect::<Result<_, _>>()?;
        Ok(MeasurementHistory {
            tenant_id: auth.tenant_id,
            cluster_id: cluster,
            investigation_id: case,
            items,
            truncated,
        })
    }
}

async fn find_source(
    tx: &mut Transaction<'_, Postgres>,
    auth: &AuthContext,
    r: &RecordMeasurement,
) -> Result<Option<MeasurementReceipt>, ControlPlaneRequestFailure> {
    let row=sqlx::query("SELECT id, investigation_id, source_ref, fact, effective_at, recorded_at, recorded_by FROM investigation_measurements
        WHERE tenant_id=$1 AND cluster_id=$2 AND kind=$3 AND source_ref=$4")
        .bind(auth.tenant_id.as_uuid()).bind(r.cluster_id.as_uuid()).bind(r.fact.kind()).bind(&r.source_ref)
        .fetch_optional(&mut **tx).await?;
    row.as_ref().map(receipt).transpose()
}

fn receipt(row: &PgRow) -> Result<MeasurementReceipt, ControlPlaneRequestFailure> {
    Ok(MeasurementReceipt {
        id: row.try_get("id")?,
        investigation_id: InvestigationId::from_uuid(row.try_get("investigation_id")?),
        source_ref: row.try_get("source_ref")?,
        fact: row.try_get::<Json<MeasurementFact>, _>("fact")?.0,
        effective_at: row.try_get("effective_at")?,
        recorded_at: row.try_get("recorded_at")?,
        recorded_by: row.try_get("recorded_by")?,
    })
}

fn matching_receipt(
    row: MeasurementReceipt,
    auth: &AuthContext,
    r: &RecordMeasurement,
) -> Result<MeasurementReceipt, ControlPlaneRequestFailure> {
    if row.investigation_id != r.investigation_id || row.fact != r.fact || row.recorded_by != auth.subject {
        return Err(ControlPlaneRequestFailure::conflict_code(
            "measurement_source_conflict",
            "source reference already records another fact",
        ));
    }
    Ok(row)
}
