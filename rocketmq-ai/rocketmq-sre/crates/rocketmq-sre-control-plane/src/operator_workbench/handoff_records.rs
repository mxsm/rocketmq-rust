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
use rocketmq_sre_contracts::{
    ClusterId, EvidenceId, HandoffEventKind, HandoffNotes, HandoffNotificationTarget, HandoffRevision,
    HandoffRevisionKind, IncidentHandoffCommand, IncidentHandoffPage, IncidentHandoffVersion, IncidentId,
    InvestigationId, InvestigationRunId, NotificationDeliveryId, NotificationTargetId, TenantId,
};
use sha2::{Digest, Sha256};
use sqlx::types::Json;
use sqlx::{PgConnection, PgPool, Row};
use uuid::Uuid;

use crate::ControlPlaneRequestFailure as Failure;
use crate::auth::AuthContext;

const PAGE_SIZE: usize = 20;

#[derive(Clone)]
pub(super) struct HandoffRepository(pub(super) PgPool);

impl HandoffRepository {
    pub(super) async fn page(
        &self,
        auth: &AuthContext,
        incident: IncidentId,
        before: Option<Uuid>,
    ) -> Result<IncidentHandoffPage, Failure> {
        let mut conn = self.0.acquire().await?;
        let cluster = incident_scope(&mut conn, auth, incident, false).await?;
        let cursor = if let Some(id) = before {
            Some(
                sqlx::query_scalar::<_, i64>(
                    "SELECT sequence_id FROM incident_shift_handoff_versions
                WHERE event_id=$1 AND tenant_id=$2 AND cluster_id=$3 AND incident_id=$4",
                )
                .bind(id)
                .bind(auth.tenant_id.as_uuid())
                .bind(cluster.as_uuid())
                .bind(incident.as_uuid())
                .fetch_optional(&mut *conn)
                .await?
                .ok_or_else(Failure::not_found)?,
            )
        } else {
            None
        };
        let mut versions: Vec<_> = sqlx::query_scalar::<_, Json<IncidentHandoffVersion>>(
            "SELECT snapshot FROM incident_shift_handoff_versions
            WHERE tenant_id=$1 AND cluster_id=$2 AND incident_id=$3 AND ($4::bigint IS NULL OR sequence_id < $4)
            ORDER BY sequence_id DESC LIMIT $5",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(incident.as_uuid())
        .bind(cursor)
        .bind(PAGE_SIZE as i64 + 1)
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .map(|value| value.0)
        .collect();
        let next_before = if versions.len() > PAGE_SIZE {
            versions.truncate(PAGE_SIZE);
            versions.last().map(|v| v.event_id)
        } else {
            None
        };
        let targets = sqlx::query(
            "SELECT id, name FROM notification_targets WHERE tenant_id=$1 AND (cluster_id=$2 OR cluster_id IS NULL)
            AND enabled AND channel='signed_webhook' ORDER BY name, id LIMIT 33",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .fetch_all(&mut *conn)
        .await?;
        let targets_truncated = targets.len() > 32;
        let notification_targets = targets
            .into_iter()
            .take(32)
            .map(|row| {
                Ok(HandoffNotificationTarget {
                    id: NotificationTargetId::from_uuid(row.try_get("id")?),
                    name: row.try_get("name")?,
                })
            })
            .collect::<Result<_, sqlx::Error>>()?;
        Ok(IncidentHandoffPage {
            tenant_id: auth.tenant_id,
            cluster_id: cluster,
            incident_id: incident,
            current_basis: latest_basis(&mut conn, auth.tenant_id, cluster, incident).await?,
            versions,
            next_before,
            notification_targets,
            targets_truncated,
        })
    }

    pub(super) async fn apply(
        &self,
        auth: &AuthContext,
        incident: IncidentId,
        cmd: &IncidentHandoffCommand,
    ) -> Result<IncidentHandoffVersion, Failure> {
        let mut tx = self.0.begin().await?;
        let cluster = incident_scope(&mut tx, auth, incident, true).await?;
        let (id, handoff, expected) = match cmd {
            IncidentHandoffCommand::Create { event_id, .. } => (*event_id, *event_id, None),
            IncidentHandoffCommand::Correct {
                event_id,
                handoff_id,
                expected_version,
                ..
            }
            | IncidentHandoffCommand::Accept {
                event_id,
                handoff_id,
                expected_version,
            } => (*event_id, *handoff_id, Some(*expected_version)),
        };
        if id.is_nil() || handoff.is_nil() {
            return Err(invalid("invalid handoff identifier"));
        }
        let hash = Sha256::digest(serde_json::to_vec(cmd).map_err(Failure::configuration_source)?).to_vec();
        if let Some(row) = sqlx::query(
            "SELECT snapshot,command_hash FROM incident_shift_handoff_versions WHERE event_id=$1
            AND tenant_id=$2 AND cluster_id=$3 AND incident_id=$4",
        )
        .bind(id)
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(incident.as_uuid())
        .fetch_optional(&mut *tx)
        .await?
        {
            let saved: Json<IncidentHandoffVersion> = row.try_get("snapshot")?;
            if saved.actor == auth.subject && row.try_get::<Vec<u8>, _>("command_hash")? == hash {
                return Ok(saved.0);
            }
            return Err(conflict("the command identifier is already bound"));
        }
        let now = Utc::now();
        let record = match cmd {
            IncidentHandoffCommand::Create {
                expected_revision_id,
                notes,
                notification_target_id,
                ..
            } => {
                validate_notes(notes, now)?;
                let basis = latest_basis(&mut tx, auth.tenant_id, cluster, incident).await?;
                if basis.as_ref().map(|r| r.revision_id) != *expected_revision_id {
                    return Err(conflict("the saved investigation revision changed"));
                }
                let delivery_id = if let Some(target) = notification_target_id {
                    Some(enqueue(&mut tx, auth.tenant_id, cluster, incident, id, *target).await?)
                } else {
                    None
                };
                IncidentHandoffVersion {
                    handoff_id: handoff,
                    event_id: id,
                    version: 1,
                    kind: HandoffEventKind::Created,
                    actor: auth.subject.clone(),
                    occurred_at: now,
                    notes: notes.clone(),
                    basis,
                    correction_reason: None,
                    accepted_by: None,
                    accepted_at: None,
                    delivery_id,
                }
            }
            IncidentHandoffCommand::Accept { .. } | IncidentHandoffCommand::Correct { .. } => {
                let Json(mut last) = sqlx::query_scalar::<_, Json<IncidentHandoffVersion>>(
                    "SELECT snapshot FROM incident_shift_handoff_versions
                    WHERE tenant_id=$1 AND cluster_id=$2 AND incident_id=$3 AND handoff_id=$4 ORDER BY version DESC LIMIT 1",
                )
                    .bind(auth.tenant_id.as_uuid()).bind(cluster.as_uuid()).bind(incident.as_uuid()).bind(handoff)
                    .fetch_optional(&mut *tx).await?.ok_or_else(Failure::not_found)?;
                if Some(last.version) != expected {
                    return Err(conflict("handoff version changed"));
                }
                if let IncidentHandoffCommand::Correct { notes, reason, .. } = cmd {
                    validate_notes(notes, now)?;
                    if !valid_text(reason, 512) {
                        return Err(invalid("a bounded correction reason is required"));
                    }
                    if last.accepted_by.is_some() && notes.owner != last.notes.owner {
                        return Err(conflict("create a new handoff to transfer accepted ownership"));
                    }
                    last.notes = notes.clone();
                    last.kind = HandoffEventKind::Corrected;
                    last.correction_reason = Some(reason.clone());
                } else {
                    if last.accepted_by.is_some() {
                        return Err(conflict("this handoff already has an acceptance"));
                    }
                    if last.notes.owner != auth.subject {
                        return Err(Failure::forbidden(
                            "handoff_owner_mismatch",
                            "only the named recipient may accept",
                        ));
                    }
                    last.kind = HandoffEventKind::Accepted;
                    last.accepted_by = Some(auth.subject.clone());
                    last.accepted_at = Some(now);
                    last.correction_reason = None;
                }
                last.version = last
                    .version
                    .checked_add(1)
                    .ok_or_else(|| conflict("handoff version exhausted"))?;
                last.event_id = id;
                last.occurred_at = now;
                last.actor = auth.subject.clone();
                last
            }
        };
        let kind = match record.kind {
            HandoffEventKind::Created => "created",
            HandoffEventKind::Accepted => "accepted",
            HandoffEventKind::Corrected => "corrected",
        };
        let written = sqlx::query(
            "INSERT INTO incident_shift_handoff_versions (event_id, tenant_id, cluster_id, incident_id,
                 handoff_id, version, kind, command_hash, snapshot, occurred_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) ON CONFLICT(event_id) DO NOTHING",
        )
        .bind(id)
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(incident.as_uuid())
        .bind(handoff)
        .bind(record.version)
        .bind(kind)
        .bind(hash)
        .bind(Json(&record))
        .bind(now)
        .execute(&mut *tx)
        .await?;
        if written.rows_affected() != 1 {
            return Err(conflict("the command identifier is already bound"));
        }
        tx.commit().await?;
        Ok(record)
    }
}

/// Named transfers remain discoverable after the incident leaves the current shift window.
pub(super) async fn assigned_transfers(
    pool: &PgPool,
    auth: &AuthContext,
    clusters: &[Uuid],
) -> Result<super::report_support::ReportSection, Failure> {
    let rows = sqlx::query(
        "SELECT i.id, i.cluster_id, i.title, i.severity, i.resource,
                MIN((v.snapshot #>> '{notes,next_check_at}')::timestamptz) AS next_check,
                MAX(v.occurred_at) AS updated_at
         FROM incident_shift_handoff_versions v JOIN sre_incidents i ON i.id=v.incident_id
           AND i.tenant_id=v.tenant_id AND i.cluster_id=v.cluster_id
         WHERE v.tenant_id=$1 AND v.cluster_id=ANY($2) AND v.snapshot #>> '{notes,owner}'=$3
           AND v.snapshot->>'accepted_at' IS NULL
           AND NOT EXISTS (SELECT 1 FROM incident_shift_handoff_versions newer WHERE
               (newer.tenant_id,newer.cluster_id,newer.incident_id,newer.handoff_id) =
               (v.tenant_id,v.cluster_id,v.incident_id,v.handoff_id) AND newer.version > v.version)
         GROUP BY i.id ORDER BY next_check, i.id LIMIT $4",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(clusters)
    .bind(&auth.subject)
    .bind(super::report_support::FETCH_LIMIT)
    .fetch_all(pool)
    .await?;
    super::report_support::bounded_rows(rows, "assigned_transfers", |row| {
        let incident = IncidentId::from_uuid(row.try_get("id")?);
        let cluster = ClusterId::from_uuid(row.try_get("cluster_id")?);
        let check: DateTime<Utc> = row.try_get("next_check")?;
        Ok(rocketmq_sre_contracts::OperationsFinding {
            category: "shift_handoff".to_owned(),
            severity: row
                .try_get::<Option<String>, _>("severity")?
                .unwrap_or_else(|| "info".to_owned()),
            title: row.try_get("title")?,
            cluster_id: cluster,
            incident_id: Some(incident),
            resource: row.try_get("resource")?,
            detail: format!("next_check_at={}", check.to_rfc3339()),
            suggested_owner: auth.subject.clone(),
            observed_at: row.try_get("updated_at")?,
            deep_link: format!("/incidents/{incident}?cluster_id={cluster}#shift-handoffs"),
        })
    })
}

async fn incident_scope(
    conn: &mut PgConnection,
    auth: &AuthContext,
    id: IncidentId,
    lock: bool,
) -> Result<ClusterId, Failure> {
    let query = if lock {
        "SELECT cluster_id FROM sre_incidents WHERE id=$1 AND tenant_id=$2 FOR UPDATE"
    } else {
        "SELECT cluster_id FROM sre_incidents WHERE id=$1 AND tenant_id=$2"
    };
    let cluster = sqlx::query_scalar::<_, Uuid>(query)
        .bind(id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .fetch_optional(conn)
        .await?
        .map(ClusterId::from_uuid)
        .ok_or_else(Failure::not_found)?;
    if !auth.clusters.contains(&cluster) {
        return Err(Failure::forbidden(
            "cluster_not_allowed",
            "incident is outside the authenticated scope",
        ));
    }
    Ok(cluster)
}

async fn latest_basis(
    conn: &mut PgConnection,
    tenant: TenantId,
    cluster: ClusterId,
    incident: IncidentId,
) -> Result<Option<HandoffRevision>, Failure> {
    let Some(row) = sqlx::query(include_str!("handoff_basis.sql"))
        .bind(tenant.as_uuid())
        .bind(cluster.as_uuid())
        .bind(incident.as_uuid())
        .fetch_optional(conn)
        .await?
    else {
        return Ok(None);
    };
    let kind = match row.try_get::<&str, _>("kind")? {
        "incident" => HandoffRevisionKind::Incident,
        "conversation" => HandoffRevisionKind::Conversation,
        "run" => HandoffRevisionKind::Run,
        _ => return Err(Failure::configuration("unexpected diagnosis origin")),
    };
    let ids: Vec<Uuid> = row.try_get("evidence_ids")?;
    let evidence_partial = ids.len() as i32 != row.try_get::<i32, _>("original_count")?;
    Ok(Some(HandoffRevision {
        kind,
        revision_id: row.try_get("id")?,
        investigation_id: row
            .try_get::<Option<Uuid>, _>("investigation_id")?
            .map(InvestigationId::from_uuid),
        run_id: row
            .try_get::<Option<Uuid>, _>("run_id")?
            .map(InvestigationRunId::from_uuid),
        recorded_at: row.try_get("created_at")?,
        evidence_ids: ids.into_iter().map(EvidenceId::from_uuid).collect(),
        evidence_partial,
    }))
}

async fn enqueue(
    conn: &mut PgConnection,
    tenant: TenantId,
    cluster: ClusterId,
    incident: IncidentId,
    handoff: Uuid,
    target: NotificationTargetId,
) -> Result<NotificationDeliveryId, Failure> {
    let id = NotificationDeliveryId::new();
    let result = sqlx::query(
        "INSERT INTO notification_outbox (id,target_id,tenant_id,cluster_id,incident_id,delivery_key,
             status,sanitized_summary,deep_link,attempt_count,next_attempt_at,created_at)
        SELECT $1,t.id,$2,$3,$4,$5,'pending','An incident shift handoff awaits review',$6,0,now(),now() FROM notification_targets t
        WHERE t.id=$7 AND t.tenant_id=$2 AND (t.cluster_id IS NULL OR t.cluster_id=$3) AND t.enabled AND t.channel='signed_webhook' FOR SHARE OF t",
    )
        .bind(id.as_uuid()).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(incident.as_uuid()).bind(format!("shift-handoff:{incident}:{handoff}"))
        .bind(format!("/incidents/{incident}#shift-handoffs")).bind(target.as_uuid()).execute(conn).await?;
    if result.rows_affected() != 1 {
        return Err(invalid("notification target is unavailable in this scope"));
    }
    Ok(id)
}

fn validate_notes(notes: &HandoffNotes, now: DateTime<Utc>) -> Result<(), Failure> {
    if !valid_text(&notes.owner, 256)
        || notes.owner.trim() != notes.owner
        || notes.owner.chars().any(char::is_control)
        || !valid_text(&notes.open_questions, 1024)
        || notes.ruled_out.chars().count() > 1024
        || has_invalid_control(&notes.ruled_out)
        || notes.next_check_at <= now
    {
        return Err(invalid(
            "the handoff requires an owner, bounded notes and a future checkpoint",
        ));
    }
    Ok(())
}

fn has_invalid_control(text: &str) -> bool {
    text.chars().any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
}

fn valid_text(s: &str, max: usize) -> bool {
    !s.trim().is_empty() && s.chars().count() <= max && !has_invalid_control(s)
}

fn invalid(message: &'static str) -> Failure {
    Failure::validation("invalid_handoff", message)
}

fn conflict(message: &'static str) -> Failure {
    Failure::conflict_code("handoff_conflict", message)
}
