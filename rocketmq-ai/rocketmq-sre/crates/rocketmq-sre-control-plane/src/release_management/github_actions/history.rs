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

use crate::ControlPlaneRequestFailure;
use crate::api::AppState;
use axum::Json;
use axum::extract::{Query, State};
use axum::http::HeaderMap;
use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::ClusterId;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ContextQuery {
    cluster_id: ClusterId,
    incident_id: Option<Uuid>,
    investigation_id: Option<Uuid>,
    limit: Option<u32>,
}
#[derive(Serialize, FromRow)]
pub(super) struct RunObservation {
    id: Uuid,
    source_id: Uuid,
    mapping_revision: i32,
    repository: String,
    workflow_path: String,
    environment: String,
    run_id: String,
    run_attempt: i32,
    head_sha: String,
    head_branch: String,
    trigger_kind: String,
    lifecycle: String,
    conclusion: Option<String>,
    source_at: DateTime<Utc>,
    received_at: DateTime<Utc>,
    source_url: String,
}
#[derive(Serialize, FromRow)]
pub(super) struct DeploymentEvidence {
    event_id: Uuid,
    target_id: Uuid,
    event_kind: String,
    occurred_at: DateTime<Utc>,
    artifact: String,
    repository: Option<String>,
    run_id: Option<String>,
    run_attempt: Option<i32>,
    head_sha: Option<String>,
    observation_id: Option<Uuid>,
    resource: Option<String>,
    observed_at: Option<DateTime<Utc>>,
    previous_at: Option<DateTime<Utc>>,
    previous_digest: Option<String>,
    assessment: String,
    peer_id: Option<Uuid>,
    peer_resource: Option<String>,
    peer_at: Option<DateTime<Utc>>,
    same_rollout: bool,
}

#[derive(Serialize)]
pub(super) struct WorkflowPage {
    tenant_id: Uuid,
    cluster_id: ClusterId,
    object_id: Uuid,
    object_kind: &'static str,
    resource: Option<String>,
    window_start: DateTime<Utc>,
    window_end: DateTime<Utc>,
    items: Vec<RunObservation>,
    deployments: Vec<DeploymentEvidence>,
    deployments_partial: bool,
    partial: bool,
}

pub(super) async fn observations(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(q): Query<ContextQuery>,
) -> Result<Json<WorkflowPage>, ControlPlaneRequestFailure> {
    let auth = state.auth.authorize(&headers, Some(q.cluster_id)).await?;
    let (id, kind, lookup) = match (q.incident_id, q.investigation_id) {
        (Some(id), None) => (
            id,
            "incident",
            "SELECT resource,created_at,updated_at FROM sre_incidents WHERE id=$1 AND tenant_id=$2 AND cluster_id=$3",
        ),
        (None, Some(id)) => (
            id,
            "investigation",
            "SELECT resource,created_at,updated_at FROM investigations WHERE id=$1 AND tenant_id=$2 AND cluster_id=$3",
        ),
        _ => {
            return Err(ControlPlaneRequestFailure::validation(
                "github_context_invalid",
                "select an existing scoped incident or investigation",
            ));
        }
    };
    let (resource, created, updated): (Option<String>, DateTime<Utc>, DateTime<Utc>) = sqlx::query_as(lookup)
        .bind(id)
        .bind(auth.tenant_id.as_uuid())
        .bind(q.cluster_id.as_uuid())
        .fetch_optional(&state.repository.pool)
        .await?
        .ok_or_else(ControlPlaneRequestFailure::not_found)?;
    let window_start = created - Duration::hours(24);
    let window_end = Utc::now().min(updated + Duration::hours(1));
    let limit = i64::from(q.limit.unwrap_or(25).clamp(1, 100));
    let mut items = match resource.as_deref() {
        Some(resource) => {
            sqlx::query_as::<_, RunObservation>(include_str!("history.sql"))
                .bind(auth.tenant_id.as_uuid())
                .bind(q.cluster_id.as_uuid())
                .bind(resource)
                .bind(window_start)
                .bind(window_end)
                .bind(limit + 1)
                .fetch_all(&state.repository.pool)
                .await?
        }
        None => Vec::new(),
    };
    let partial = items.len() > limit as usize;
    items.truncate(limit as usize);
    let mut deployments = match resource.as_deref() {
        Some(resource) => {
            sqlx::query_as::<_, DeploymentEvidence>(include_str!("deployments.sql"))
                .bind(auth.tenant_id.as_uuid())
                .bind(q.cluster_id.as_uuid())
                .bind(resource)
                .bind(window_start)
                .bind(window_end)
                .bind(created)
                .bind(limit + 1)
                .fetch_all(&state.repository.pool)
                .await?
        }
        None => Vec::new(),
    };
    let deployments_partial = deployments.len() > limit as usize;
    deployments.truncate(limit as usize);
    Ok(Json(WorkflowPage {
        tenant_id: auth.tenant_id.as_uuid(),
        cluster_id: q.cluster_id,
        object_id: id,
        object_kind: kind,
        resource,
        window_start,
        window_end,
        items,
        partial,
        deployments,
        deployments_partial,
    }))
}

#[cfg(test)]
mod tests;
