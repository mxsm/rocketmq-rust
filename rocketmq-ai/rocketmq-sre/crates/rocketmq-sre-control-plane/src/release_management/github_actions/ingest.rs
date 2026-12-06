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

use axum::Json;
use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::HeaderMap;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::source::Mapping;
#[cfg(test)]
mod tests;
use super::super::secret_provider::{hmac_sha256, signature_matches};
use crate::api::AppState;
use crate::{ControlPlaneRequestFailure, PostgresRepository};

#[derive(Deserialize)]
struct Payload {
    action: String,
    repository: Repository,
    workflow: Workflow,
    workflow_run: Run,
}
#[derive(Deserialize)]
struct Repository {
    id: i64,
    full_name: String,
}
#[derive(Deserialize)]
struct Workflow {
    id: i64,
    path: String,
}
#[derive(Deserialize)]
struct Run {
    id: i64,
    workflow_id: i64,
    run_attempt: i32,
    status: String,
    conclusion: Option<String>,
    head_branch: String,
    head_sha: String,
    event: String,
    repository: Repository,
    head_repository: Repository,
    updated_at: DateTime<Utc>,
}

#[derive(Serialize)]
pub(super) struct DeliveryResult {
    observation_id: Uuid,
    duplicate: bool,
}

pub(super) async fn receive(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<DeliveryResult>, ControlPlaneRequestFailure> {
    let m = state
        .github_sources
        .get(&id)
        .ok_or_else(ControlPlaneRequestFailure::not_found)?;
    if header(&headers, "x-github-event") != Some("workflow_run")
        || header(&headers, "content-type")
            .and_then(|v| v.split(';').next())
            .map(str::trim)
            != Some("application/json")
    {
        return Err(invalid());
    }
    let delivery = header(&headers, "x-github-delivery")
        .and_then(|s| s.parse::<Uuid>().ok())
        .filter(|id| !id.is_nil())
        .ok_or_else(invalid)?;
    let signature = header(&headers, "x-hub-signature-256")
        .and_then(|s| s.strip_prefix("sha256="))
        .filter(|hex| hex.len() == 64 && hex.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f')))
        .ok_or_else(ControlPlaneRequestFailure::unauthorized)?;
    let key = state.release_management.secrets.resolve(&m.secret_reference)?;
    if !signature_matches(&hmac_sha256(&key, &body)?, signature) {
        return Err(ControlPlaneRequestFailure::unauthorized());
    }
    let event: Payload = serde_json::from_slice(&body).map_err(|_| invalid())?;
    validate(m, &event)?;
    persist(&state.repository, m, delivery, &event, &digest(&body))
        .await
        .map(Json)
}

fn header<'a>(h: &'a HeaderMap, name: &str) -> Option<&'a str> {
    let mut values = h.get_all(name).iter();
    let first = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(first)
}
fn invalid() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation("github_workflow_invalid", "unsupported GitHub workflow delivery")
}
fn digest(bytes: &[u8]) -> String {
    rocketmq_sre_contracts::encode_lower_hex(Sha256::digest(bytes))
}
fn validate(m: &Mapping, p: &Payload) -> Result<(), ControlPlaneRequestFailure> {
    let run = &p.workflow_run;
    for repo in [&p.repository, &run.repository, &run.head_repository] {
        if repo.id != m.repository_id || !repo.full_name.eq_ignore_ascii_case(&m.repository) {
            return Err(ControlPlaneRequestFailure::forbidden(
                "github_workflow_scope",
                "repository scope mismatch",
            ));
        }
    }
    if p.workflow.id != m.workflow_id
        || run.workflow_id != m.workflow_id
        || p.workflow.path != m.workflow_path
        || run.head_branch != m.branch
        || run.event != m.trigger
    {
        return Err(ControlPlaneRequestFailure::forbidden(
            "github_workflow_scope",
            "workflow scope mismatch",
        ));
    }
    let valid_phase = matches!(
        (p.action.as_str(), run.status.as_str()),
        ("requested", "queued" | "requested" | "waiting" | "pending")
            | ("in_progress", "in_progress")
            | ("completed", "completed")
    );
    if !valid_phase
        || run.id <= 0
        || run.run_attempt <= 0
        || !matches!(run.head_sha.len(), 40 | 64)
        || !run
            .head_sha
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
        || (p.action != "completed" && run.conclusion.is_some())
    {
        return Err(invalid());
    }
    Ok(())
}
fn known_conclusion(value: Option<&str>) -> Option<&str> {
    value.filter(|v| {
        matches!(
            *v,
            "success"
                | "failure"
                | "cancelled"
                | "skipped"
                | "neutral"
                | "timed_out"
                | "action_required"
                | "stale"
                | "startup_failure"
        )
    })
}
async fn persist(
    repo: &PostgresRepository,
    m: &Mapping,
    delivery: Uuid,
    p: &Payload,
    raw: &str,
) -> Result<DeliveryResult, ControlPlaneRequestFailure> {
    let run = &p.workflow_run;
    let conclusion = known_conclusion(run.conclusion.as_deref());
    let semantic = serde_json::to_vec(&(
        m.repository_id,
        m.workflow_id,
        run.id,
        run.run_attempt,
        &p.action,
        conclusion,
        &run.head_sha,
        run.updated_at,
    ))
    .map_err(ControlPlaneRequestFailure::configuration_source)?;
    let semantic = digest(&semantic);
    let mut tx = repo.pool.begin().await?;
    let cluster: Option<Uuid> = sqlx::query_scalar("SELECT id FROM clusters WHERE id=$1 AND tenant_id=$2 FOR SHARE")
        .bind(m.cluster_id)
        .bind(m.tenant_id.to_string())
        .fetch_optional(&mut *tx)
        .await?;
    if cluster.is_none() {
        return Err(ControlPlaneRequestFailure::not_found());
    }
    let id = Uuid::new_v4();
    let inserted=sqlx::query("INSERT INTO github_workflow_observations(id,source_id,mapping_revision,tenant_id,cluster_id,resource,environment,
          repository_id,repository,workflow_id,workflow_path,head_branch,trigger_kind,delivery_id,raw_digest,semantic_digest,
          run_id,run_attempt,head_sha,lifecycle,conclusion,source_at)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22) ON CONFLICT DO NOTHING")
        .bind(id).bind(m.id).bind(m.revision).bind(m.tenant_id).bind(m.cluster_id).bind(&m.resource).bind(&m.environment)
        .bind(m.repository_id).bind(&m.repository).bind(m.workflow_id).bind(&m.workflow_path).bind(&m.branch).bind(&m.trigger)
        .bind(delivery).bind(raw).bind(&semantic).bind(run.id).bind(run.run_attempt).bind(&run.head_sha).bind(&p.action).bind(conclusion).bind(run.updated_at)
        .execute(&mut *tx).await?.rows_affected()==1;
    let observation_id = if inserted {
        id
    } else {
        sqlx::query_scalar("SELECT id FROM github_workflow_observations WHERE source_id=$1 AND delivery_id=$2 AND raw_digest=$3 AND semantic_digest=$4")
            .bind(m.id).bind(delivery).bind(raw).bind(semantic).fetch_optional(&mut *tx).await?.ok_or_else(||
            ControlPlaneRequestFailure::conflict_code("github_delivery_conflict","delivery or observation identity already belongs to another record"))?
    };
    tx.commit().await?;
    Ok(DeliveryResult {
        observation_id,
        duplicate: !inserted,
    })
}
