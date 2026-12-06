// Copyright 2023 The RocketMQ Rust Authors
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

//! Replays immutable point reads by actual acquisition time and authorized incident scope.
use crate::{ControlPlaneRequestFailure, PostgresRepository, api::AppState, auth::AuthContext};
use axum::{
    Json,
    extract::{Path, Query, State},
    http::HeaderMap,
};
use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{ClusterId, EvidenceId, IncidentId, TenantId, TimeRange};
use serde::{Deserialize, Serialize};
use sqlx::Row;

mod observation;
use observation::{Capture, Point};
#[cfg(test)]
mod tests;

use super::repository::EVIDENCE_RETENTION_DAYS;
const MAX_POINTS: usize = 16;
const MAX_CAPTURE_BYTES: i64 = 262144;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HistoryQuery {
    cluster_id: ClusterId,
    topic: String,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
}

#[derive(Serialize)]
pub(crate) struct History {
    tenant_id: TenantId,
    cluster_id: ClusterId,
    incident_id: IncidentId,
    topic: String,
    window: TimeRange,
    retained_from: DateTime<Utc>,
    retained_until: DateTime<Utc>,
    retention_days: i64,
    state: &'static str,
    truncated: bool,
    points: Vec<Point>,
    current: Option<Point>,
}

pub(crate) async fn get(
    State(state): State<AppState>,
    Path(id): Path<IncidentId>,
    Query(q): Query<HistoryQuery>,
    headers: HeaderMap,
) -> Result<Json<History>, ControlPlaneRequestFailure> {
    let auth = state.auth.authorize(&headers, Some(q.cluster_id)).await?;
    read(&state.repository, &state.evidence, &auth, id, &q, Utc::now())
        .await
        .map(Json)
}

async fn read(
    repo: &PostgresRepository,
    service: &super::EvidenceService,
    auth: &AuthContext,
    id: IncidentId,
    q: &HistoryQuery,
    now: DateTime<Utc>,
) -> Result<History, ControlPlaneRequestFailure> {
    if !auth.clusters.contains(&q.cluster_id) {
        return Err(ControlPlaneRequestFailure::not_found());
    }
    if q.topic.is_empty()
        || q.topic.len() > 255
        || !q
            .topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_%.-".contains(&b))
        || q.start >= q.end
        || q.end > now
        || q.end - q.start > Duration::days(7)
    {
        return Err(ControlPlaneRequestFailure::validation(
            "invalid_nameserver_history",
            "select one exact topic and a past window of at most seven days",
        ));
    }
    let resource = format!("namesrv-route/{}", q.topic);
    let visible: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM sre_incidents i
             JOIN clusters c ON c.id = i.cluster_id AND c.tenant_id = i.tenant_id::text
             WHERE i.id = $1 AND i.tenant_id = $2 AND i.cluster_id = $3
               AND c.onboarding_state <> 'offboarded'
               AND (i.resource IN ($4, $5) OR EXISTS (
                   SELECT 1 FROM evidence_links l JOIN evidence_snapshots e ON e.id = l.evidence_id
                   WHERE l.incident_id = i.id AND e.tenant_id = i.tenant_id AND e.cluster_id = i.cluster_id
                     AND e.source = 'admin-query' AND e.resource = $4
                     AND (e.expires_at IS NULL OR e.expires_at > $6)
               ))
         )",
    )
    .bind(id.as_uuid())
    .bind(auth.tenant_id.as_uuid())
    .bind(q.cluster_id.as_uuid())
    .bind(&resource)
    .bind(format!("topic/{}", q.topic))
    .bind(now)
    .fetch_one(&repo.pool)
    .await?;
    if !visible {
        return Err(ControlPlaneRequestFailure::not_found());
    }
    let retained = now - Duration::days(EVIDENCE_RETENTION_DAYS);
    let reader = CaptureReader {
        repo,
        service,
        auth,
        cluster: q.cluster_id,
        resource: &resource,
        now,
    };
    let captures = reader.load(q.start.max(retained), q.end, MAX_POINTS).await?;
    let mut result = observation::classify(&captures.accepted);
    if q.end <= retained {
        result = "history_expired";
    } else if captures.truncated || captures.rejected || q.start < retained {
        result = "incomplete";
    }
    let current = if matches!(result, "no_observations" | "history_expired" | "incomplete") {
        // A separately labeled current point always comes from stored evidence.
        reader
            .load(now - Duration::minutes(5), now, 1)
            .await?
            .accepted
            .pop()
            .map(|capture| capture.point)
    } else {
        None
    };
    if result == "no_observations" && current.is_some() {
        result = "current_only";
    }
    Ok(History {
        tenant_id: auth.tenant_id,
        cluster_id: q.cluster_id,
        incident_id: id,
        topic: q.topic.clone(),
        window: TimeRange {
            start: q.start,
            end: q.end,
        },
        retained_from: retained,
        retained_until: now,
        retention_days: EVIDENCE_RETENTION_DAYS,
        state: result,
        truncated: captures.truncated,
        points: captures.accepted.into_iter().map(|capture| capture.point).collect(),
        current,
    })
}

struct CaptureBatch {
    accepted: Vec<Capture>,
    truncated: bool,
    rejected: bool,
}

struct CaptureReader<'a> {
    repo: &'a PostgresRepository,
    service: &'a super::EvidenceService,
    auth: &'a AuthContext,
    cluster: ClusterId,
    resource: &'a str,
    now: DateTime<Utc>,
}

impl CaptureReader<'_> {
    async fn load(
        &self,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
        limit: usize,
    ) -> Result<CaptureBatch, ControlPlaneRequestFailure> {
        let rows = sqlx::query(
            "SELECT id, CASE WHEN inline_content IS NULL
                        THEN COALESCE(content_size_bytes BETWEEN 1 AND $7::bigint, false)
                        ELSE pg_column_size(inline_content) <= $7 AND octet_length(inline_content::text) <= $7
                    END AS bounded
         FROM evidence_snapshots
         WHERE tenant_id = $1 AND cluster_id = $2 AND source = 'admin-query'
           AND resource LIKE 'namesrv-route/%' AND resource = $3
           AND observed_at BETWEEN $4 AND $5 AND (expires_at IS NULL OR expires_at > $6)
         ORDER BY observed_at DESC, id DESC LIMIT $8",
        )
        .bind(self.auth.tenant_id.as_uuid())
        .bind(self.cluster.as_uuid())
        .bind(self.resource)
        .bind(start)
        .bind(end)
        .bind(self.now)
        .bind(MAX_CAPTURE_BYTES)
        .bind((limit + 1) as i64)
        .fetch_all(&self.repo.pool)
        .await?;
        let truncated = rows.len() > limit;
        let mut rejected = false;
        let mut accepted = Vec::new();
        for row in rows.into_iter().take(limit).rev() {
            if !row.try_get::<bool, _>("bounded")? {
                rejected = true;
                continue;
            }
            let id = EvidenceId::from_uuid(row.try_get("id")?);
            let mut evidence = match self.repo.evidence(self.auth, id).await {
                Ok(snapshot) => snapshot,
                Err(ControlPlaneRequestFailure::Rejected(rejection))
                    if rejection.kind() == crate::error::ControlPlaneRejectionKind::NotFound =>
                {
                    // Retention can expire an observation after the index scan.
                    rejected = true;
                    continue;
                }
                Err(error) => return Err(error),
            };
            if matches!(&evidence.content, rocketmq_sre_contracts::EvidenceContent::Reference(_)) {
                let bytes = self
                    .service
                    .verified_content(self.auth, &evidence, MAX_CAPTURE_BYTES as usize)
                    .await?;
                let Ok(value) = serde_json::from_slice(&bytes) else {
                    rejected = true;
                    continue;
                };
                evidence.content = rocketmq_sre_contracts::EvidenceContent::Inline(value);
                // The persisted reference hash and blob digest were verified separately. Compute the
                // equivalent inline hash for the point-observation validator without mutating storage.
                evidence.content_hash = evidence
                    .compute_content_hash()
                    .map_err(ControlPlaneRequestFailure::configuration_source)?;
            }
            match observation::project(&evidence, start, end) {
                Some(point) => accepted.push(point),
                None => rejected = true,
            }
        }
        Ok(CaptureBatch {
            accepted,
            truncated,
            rejected,
        })
    }
}
