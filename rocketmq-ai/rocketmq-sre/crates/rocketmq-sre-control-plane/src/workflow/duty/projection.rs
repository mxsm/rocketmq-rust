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

//! One statement snapshot. Only aggregate revisions for the bounded, authorized
//! incident IDs. Avoid returning evidence contents, resource names or hidden IDs.

use rocketmq_sre_core::diagnostics::full_registry;
use sqlx::Row;

use super::*;
use crate::ControlPlaneError;
use crate::workflow::repository::incident_from_row;

pub(super) const SQL: &str = "
WITH authorized AS MATERIALIZED (
    SELECT i.id, i.tenant_id, i.cluster_id, i.title, i.resource, i.symptom_family,
           i.fingerprint, i.status, i.severity, i.owner_name, i.occurrence_count,
           i.last_alert_at, i.reopened_from_incident_id, i.created_at, i.updated_at
    FROM sre_incidents i
    WHERE i.tenant_id = $1 AND i.cluster_id = $2
    ORDER BY i.created_at DESC, i.id DESC LIMIT $3
), latest AS MATERIALIZED (
    SELECT DISTINCT ON (r.incident_id) r.incident_id, r.id, r.evidence_ids,
           r.rule_result->>'pack_id' AS pack_id, r.rule_result->>'pack_version' AS pack_version,
           r.partial, count(*) OVER (PARTITION BY r.incident_id) AS revisions
    FROM authorized a JOIN diagnosis_revisions r ON r.incident_id = a.id
    ORDER BY r.incident_id, r.revision DESC
), quality AS (
    SELECT d.incident_id, count(e.id) AS visible, min(e.observed_at) AS oldest,
           max(e.observed_at) AS newest, min(e.expires_at) AS retained_until,
           bool_or(e.partial OR e.coverage <> 'available') AS incomplete
    FROM latest d CROSS JOIN LATERAL unnest(d.evidence_ids[1:256]) AS ref(evidence_id)
    JOIN evidence_snapshots e ON e.id = ref.evidence_id AND e.tenant_id = $1 AND e.cluster_id = $2
      AND (e.expires_at IS NULL OR e.expires_at > statement_timestamp())
    WHERE EXISTS (SELECT 1 FROM evidence_links l WHERE l.incident_id = d.incident_id AND l.evidence_id = e.id)
    GROUP BY d.incident_id
)
SELECT a.*, statement_timestamp() AS watermark,
       coalesce(d.revisions, 0) AS revisions, d.id AS revision_id, d.partial AS diagnosis_partial,
       d.pack_id, d.pack_version, cardinality(d.evidence_ids) AS refs,
       q.visible, q.oldest, q.newest, q.retained_until, q.incomplete
FROM authorized a LEFT JOIN latest d ON d.incident_id = a.id
LEFT JOIN quality q ON q.incident_id = a.id
ORDER BY a.created_at DESC, a.id DESC";

pub(super) async fn load(
    repo: &PostgresRepository,
    auth: &AuthContext,
    query: &DutyQuery,
    limit: usize,
) -> Result<Snapshot, ControlPlaneRequestFailure> {
    let rows = sqlx::query(SQL)
        .bind(auth.tenant_id.as_uuid())
        .bind(query.cluster_id.as_uuid())
        .bind(MAX_ROWS as i64 + 1)
        .fetch_all(&repo.pool)
        .await?;
    let now = rows
        .first()
        .map(|r| r.try_get("watermark"))
        .transpose()?
        .unwrap_or_else(Utc::now);
    let mut snapshot = Snapshot::new(auth, query.cluster_id, limit, now);
    let registry = full_registry().map_err(|_| ControlPlaneError::configuration("diagnostic registry rejected"))?;
    for row in rows {
        let incident = incident_from_row(&row)?;
        let count = u64::try_from(row.try_get::<i64, _>("revisions")?).ok();
        let mut summary = DutyDiagnosisSummary {
            revision_count: count,
            ..Default::default()
        };
        let visible = row.try_get::<Option<i64>, _>("visible")?.unwrap_or_default();
        let refs = i64::from(row.try_get::<Option<i32>, _>("refs")?.unwrap_or_default());
        if count == Some(0) {
            summary.source_gaps.push("no_diagnosis");
        } else if refs == 0 || refs != visible {
            summary.source_gaps.push("evidence_unavailable");
        } else if row.try_get::<DateTime<Utc>, _>("newest")? > now {
            summary.source_gaps.push("observation_in_future");
        } else {
            let pack = row.try_get::<Option<String>, _>("pack_id")?;
            let version = row.try_get::<Option<String>, _>("pack_version")?;
            let age = pack
                .as_deref()
                .and_then(|id| registry.resolve(id))
                .filter(|p| version.as_ref() == Some(&p.version().to_string()))
                .and_then(|p| i64::try_from(p.max_evidence_freshness_seconds()).ok());
            // The oldest referenced observation limits the collective result.
            // Retention can only shorten snapshot access, never extend freshness.
            let observed: DateTime<Utc> = row.try_get("oldest")?;
            summary.observed_at = Some(observed);
            summary.valid_until = age
                .and_then(chrono::Duration::try_seconds)
                .and_then(|d| observed.checked_add_signed(d));
            if summary.valid_until.is_none() {
                summary.source_gaps.push("unknown_freshness_policy");
            } else {
                summary.latest_diagnosis_partial = row.try_get("diagnosis_partial")?;
                if row.try_get::<bool, _>("incomplete")? {
                    summary.source_gaps.push("incomplete_evidence");
                }
            }
        }
        let revision_id = if summary.observed_at.is_some() {
            row.try_get("revision_id")?
        } else {
            None
        };
        let item = DutyIncidentRow {
            incident,
            diagnosis_summary: Some(summary),
            revision_id,
        };
        if !snapshot.push(item)? {
            break;
        }
        if let Some(until) = row.try_get::<Option<DateTime<Utc>>, _>("retained_until")? {
            snapshot.expires_at = snapshot.expires_at.min(until);
        }
    }
    Ok(snapshot)
}

// No object-level grant revision exists. Revalidate the frozen page and its
// original references in one trip, never substituting the current revision.
pub(super) async fn still_visible(
    repo: &PostgresRepository,
    snapshot: &Snapshot,
    page: &[DutyIncidentRow],
) -> Result<bool, ControlPlaneRequestFailure> {
    let incidents = page.iter().map(|r| r.incident.id.as_uuid()).collect::<Vec<_>>();
    let revisions = page.iter().map(|r| r.revision_id).collect::<Vec<_>>();
    Ok(sqlx::query_scalar(
        "SELECT NOT EXISTS (
          SELECT FROM unnest($1::uuid[], $2::uuid[]) AS ref(incident_id, revision_id)
          LEFT JOIN sre_incidents i ON i.id = ref.incident_id AND i.tenant_id = $3 AND i.cluster_id = $4
          LEFT JOIN diagnosis_revisions d ON d.incident_id = i.id AND d.id = ref.revision_id
          WHERE i.id IS NULL OR (ref.revision_id IS NOT NULL AND (d.id IS NULL OR EXISTS (
            SELECT FROM unnest(d.evidence_ids) AS ev(id) WHERE NOT EXISTS (
              SELECT FROM evidence_snapshots e JOIN evidence_links l ON l.evidence_id = e.id
              WHERE e.id = ev.id AND l.incident_id = i.id AND e.tenant_id = $3 AND e.cluster_id = $4
              AND (e.expires_at IS NULL OR e.expires_at > statement_timestamp())
            )
          )))
        )",
    )
    .bind(incidents)
    .bind(revisions)
    .bind(snapshot.auth.tenant_id.as_uuid())
    .bind(snapshot.cluster.as_uuid())
    .fetch_one(&repo.pool)
    .await?)
}
