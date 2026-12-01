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

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State},
    http::HeaderMap,
    routing::post,
};
use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{ClusterId, LoggerTargetIdentity, TenantId, canonical_sha256};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

use crate::{
    ControlPlaneRequestFailure, PostgresRepository, api::AppState, auth::AuthContext, repository::ClusterRepository,
};

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct LoggerQualificationReport {
    tenant_id: TenantId,
    cluster_id: ClusterId,
    report_id: Uuid,
    descriptor_version: String,
    target_scope_digest: String,
    target: LoggerTargetIdentity,
    report_digest: String,
    observed_at: DateTime<Utc>,
    outcome: Verification,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields, tag = "status", rename_all = "snake_case")]
enum Verification {
    Passed {
        valid_until: DateTime<Utc>,
        drill: RestoreDrill,
    },
    Revoked,
}

/// The verifier reads the actual overriding operation and its completion from the target.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RestoreDrill {
    performed_by: String,
    before_level: String,
    override_level: String,
    restored_level: String,
    active_operation_id: String,
    last_completed_operation_id: String,
    override_active_after_restore: bool,
    applied_at: DateTime<Utc>,
    restored_at: DateTime<Utc>,
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/internal/v1/logger-target-qualifications", post(ingest))
        .layer(DefaultBodyLimit::max(8192))
}

async fn ingest(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(report): Json<LoggerQualificationReport>,
) -> Result<Json<Uuid>, ControlPlaneRequestFailure> {
    let auth = state.auth.authorize(&headers, Some(report.cluster_id)).await?;
    if state.auth.is_development() {
        return Err(ControlPlaneRequestFailure::forbidden(
            "qualification_requires_oidc",
            "an independent verifier workload is required",
        ));
    }
    authorize(&auth, &report)?;
    crate::api::ensure_cluster_authorized(&auth, &state.repository.get(report.cluster_id).await?)?;
    record(&state.repository, &auth, &report, Utc::now()).await?;
    Ok(Json(report.report_id))
}

fn authorize(auth: &AuthContext, report: &LoggerQualificationReport) -> Result<(), ControlPlaneRequestFailure> {
    if auth.roles.len() != 1
        || !auth.roles.contains("logger_qualification_verifier")
        || !subject(&auth.subject)
        || auth.subject.starts_with("model:")
        || auth.subject.starts_with("provider:")
        || auth.tenant_id != report.tenant_id
        || !auth.clusters.contains(&report.cluster_id)
    {
        return Err(ControlPlaneRequestFailure::forbidden(
            "logger_verifier_forbidden",
            "a dedicated verifier in this cluster is required",
        ));
    }
    if let Verification::Passed { drill, .. } = &report.outcome
        && drill.performed_by == auth.subject
    {
        return Err(ControlPlaneRequestFailure::forbidden(
            "self_qualification",
            "the drill operator cannot verify their own work",
        ));
    }
    Ok(())
}

fn subject(value: &str) -> bool {
    !value.is_empty() && value.len() <= 256 && value == value.trim() && !value.chars().any(char::is_control)
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_' | b'+'))
}

fn digest(value: &str) -> bool {
    value
        .strip_prefix("sha256:")
        .is_some_and(|hex| hex.len() == 64 && hex.bytes().all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)))
}

fn validate(report: &LoggerQualificationReport, now: DateTime<Utc>) -> Result<(), ControlPlaneRequestFailure> {
    let target = &report.target;
    let generation = u128::from_str_radix(&target.generation, 16).ok();
    if report.report_id.is_nil()
        || !identifier(&report.descriptor_version)
        || !identifier(&target.instance_id)
        || !identifier(&target.software_version)
        || target.generation.len() != 32
        || generation.is_none_or(|n| n == 0)
        || !digest(&report.target_scope_digest)
        || !digest(&report.report_digest)
        || report.observed_at > now
        || report.observed_at < now - Duration::days(1)
    {
        return Err(invalid());
    }
    if let Verification::Passed { valid_until, drill } = &report.outcome {
        if *valid_until <= now
            || *valid_until > report.observed_at + Duration::days(7)
            || !subject(&drill.performed_by)
            || !matches!(
                drill.before_level.as_str(),
                "OFF" | "ERROR" | "WARN" | "INFO" | "DEBUG" | "TRACE"
            )
            || !matches!(drill.override_level.as_str(), "INFO" | "DEBUG")
            || drill.before_level == drill.override_level
            || drill.restored_level != drill.before_level
            || !identifier(&drill.active_operation_id)
            || drill.active_operation_id != drill.last_completed_operation_id
            || drill.override_active_after_restore
            || drill.applied_at < report.observed_at - Duration::days(1)
            || drill.applied_at >= drill.restored_at
            || drill.restored_at > report.observed_at
        {
            return Err(invalid());
        }
    }
    Ok(())
}

fn invalid() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation(
        "invalid_logger_qualification",
        "a bounded exact-target observation and a completed independent drill are required",
    )
}

async fn record(
    repo: &PostgresRepository,
    auth: &AuthContext,
    report: &LoggerQualificationReport,
    now: DateTime<Utc>,
) -> Result<(), ControlPlaneRequestFailure> {
    let assessment = serde_json::to_value(report).map_err(ControlPlaneRequestFailure::configuration_source)?;
    let mut tx = repo.pool.begin().await?;
    lock_ledger(&mut tx, report.tenant_id, report.cluster_id).await?;
    let existing: Option<bool> = sqlx::query_scalar(
        "SELECT verified_by = $4 AND assessment = $5 FROM logger_target_qualifications
         WHERE tenant_id = $1 AND cluster_id = $2 AND report_id = $3",
    )
    .bind(report.tenant_id.as_uuid())
    .bind(report.cluster_id.as_uuid())
    .bind(report.report_id)
    .bind(&auth.subject)
    .bind(&assessment)
    .fetch_optional(&mut *tx)
    .await?;
    if let Some(same) = existing {
        tx.commit().await?;
        return if same {
            Ok(())
        } else {
            Err(ControlPlaneRequestFailure::conflict_code(
                "qualification_report_conflict",
                "this report ID already identifies a different observation",
            ))
        };
    }
    validate(report, now)?;
    let identity = canonical_sha256(&report.target).map_err(ControlPlaneRequestFailure::configuration_source)?;
    let until = match &report.outcome {
        Verification::Passed { valid_until, .. } => Some(*valid_until),
        Verification::Revoked => None,
    };
    sqlx::query(
        "INSERT INTO logger_target_qualifications
            (tenant_id, cluster_id, report_id, target_scope_digest, target_identity_digest,
             descriptor_version, observed_at, valid_until, revoked, verified_by, assessment)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)",
    )
    .bind(report.tenant_id.as_uuid())
    .bind(report.cluster_id.as_uuid())
    .bind(report.report_id)
    .bind(&report.target_scope_digest)
    .bind(identity)
    .bind(&report.descriptor_version)
    .bind(report.observed_at)
    .bind(until)
    .bind(until.is_none())
    .bind(&auth.subject)
    .bind(assessment)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

pub(super) async fn lock_ledger(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    tenant: TenantId,
    cluster: ClusterId,
) -> Result<(), ControlPlaneRequestFailure> {
    // Serialize publication and retries within the independently managed cluster ledger.
    let key = format!("sre.logger.qualification/{}/{}", tenant, cluster);
    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
        .bind(key)
        .execute(&mut **tx)
        .await?;
    Ok(())
}

pub(super) struct CurrentQualification {
    pub(super) id: Uuid,
    pub(super) observed_at: DateTime<Utc>,
    pub(super) valid_until: DateTime<Utc>,
}

pub(super) async fn current<'e>(
    connection: impl sqlx::PgExecutor<'e>,
    auth: &AuthContext,
    cluster: ClusterId,
    scope: &str,
    version: &str,
    target: &LoggerTargetIdentity,
    requester: &str,
    now: DateTime<Utc>,
) -> Result<Option<CurrentQualification>, ControlPlaneRequestFailure> {
    let identity = canonical_sha256(target).map_err(ControlPlaneRequestFailure::configuration_source)?;
    let row = sqlx::query(
        "SELECT report_id, observed_at, valid_until, verified_by FROM logger_target_qualifications
         WHERE tenant_id=$1 AND cluster_id=$2 AND target_scope_digest=$3 AND descriptor_version=$4 AND target_identity_digest=$5
         ORDER BY observed_at DESC, revoked DESC, recorded_at DESC, report_id DESC LIMIT 1",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(cluster.as_uuid())
    .bind(scope)
    .bind(version)
    .bind(identity)
    .fetch_optional(connection)
    .await?;
    let Some(row) = row else { return Ok(None) };
    let Some(until) = row.try_get::<Option<DateTime<Utc>>, _>("valid_until")? else {
        return Ok(None);
    };
    let observed = row.try_get("observed_at")?;
    let verifier = row.try_get::<String, _>("verified_by")?;
    if until <= now || observed > now || verifier == requester || verifier == auth.subject {
        return Ok(None);
    }
    Ok(Some(CurrentQualification {
        id: row.try_get("report_id")?,
        observed_at: observed,
        valid_until: until,
    }))
}
