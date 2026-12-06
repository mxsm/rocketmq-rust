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

use axum::extract::{Query, State};
use axum::http::HeaderMap;
use axum::routing::get;
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::IntegrationAdapterKind;
use rocketmq_sre_contracts::{ClusterId, IncidentId, NotificationTargetId, TenantId};
use rocketmq_sre_core::IntegrationValidator;
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;

use super::model::IntegrationTargetView;
use crate::api::AppState;
use crate::{ControlPlaneRequestFailure, PostgresRepository};

pub(super) fn routes() -> Router<AppState> {
    Router::new().route("/v1/notifications/attempts", get(notification_attempts))
}

#[derive(Deserialize)]
struct QueryScope {
    cluster_id: ClusterId,
    incident_id: Option<IncidentId>,
    limit: Option<u32>,
}

#[derive(Serialize, FromRow)]
struct TargetChoice {
    id: Uuid,
    name: String,
    channel: String,
    enabled: bool,
    last_transport: Option<String>,
    #[sqlx(skip)]
    selectable: bool,
}

#[derive(FromRow)]
struct ChoiceConnection {
    #[sqlx(flatten)]
    choice: TargetChoice,
    endpoint: String,
    secret_reference: Option<String>,
}

impl ChoiceConnection {
    fn into_choice(self) -> TargetChoice {
        let kind = match self.choice.channel.as_str() {
            "signed_webhook" => Some(IntegrationAdapterKind::ChatOpsWebhook),
            "email" => Some(IntegrationAdapterKind::Email),
            "pager" => Some(IntegrationAdapterKind::Pager),
            _ => None,
        };
        let selectable = self.choice.enabled
            && kind.is_some_and(|kind| {
                IntegrationValidator::validate_target_connection(kind, &self.endpoint, self.secret_reference.as_deref())
                    .is_ok()
            });
        TargetChoice {
            selectable,
            ..self.choice
        }
    }
}

#[derive(Serialize, FromRow)]
struct ConfigCheck {
    target_id: Uuid,
    valid: bool,
    observed_at: DateTime<Utc>,
}

#[derive(Clone, Debug, Serialize, FromRow)]
pub(super) struct NotificationAttempt {
    pub(super) delivery_id: Uuid,
    event_id: Option<Uuid>,
    target_id: Uuid,
    incident_id: Uuid,
    pub(super) transport_status: String,
    channel: Option<String>,
    http_status: Option<i32>,
    attempt_count: Option<i32>,
    pub(super) observed_at: DateTime<Utc>,
    signed_received_at: Option<DateTime<Utc>>,
    human_acknowledged_at: Option<DateTime<Utc>>,
    can_acknowledge: bool,
    #[serde(skip)]
    #[sqlx(default)]
    pub(super) last_verified_at: Option<DateTime<Utc>>,
}

#[derive(Serialize)]
struct NotificationPage {
    schema_version: &'static str,
    tenant_id: TenantId,
    cluster_id: ClusterId,
    incident_id: Option<IncidentId>,
    items: Vec<NotificationAttempt>,
    targets: Vec<TargetChoice>,
    config_checks: Vec<ConfigCheck>,
    partial: bool,
}

async fn notification_attempts(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(scope): Query<QueryScope>,
) -> Result<Json<NotificationPage>, ControlPlaneRequestFailure> {
    let auth = state.auth.authorize(&headers, Some(scope.cluster_id)).await?;
    let repo = &state.release_management.repository;
    let limit = scope.limit.unwrap_or(50).clamp(1, 200) as usize;
    if let Some(id) = scope.incident_id {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM sre_incidents WHERE tenant_id=$1 AND cluster_id=$2 AND id=$3)",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(scope.cluster_id.as_uuid())
        .bind(id.as_uuid())
        .fetch_one(&repo.pool)
        .await?;
        if !exists {
            return Err(ControlPlaneRequestFailure::not_found());
        }
    }
    let mut items = repo
        .notification_observations(
            auth.tenant_id,
            scope.cluster_id,
            scope.incident_id,
            None,
            (limit + 1) as i64,
        )
        .await?;
    let mut targets = sqlx::query_as::<_, ChoiceConnection>(
        "SELECT t.id, t.name, t.channel, t.enabled, t.endpoint, t.secret_reference,
              (SELECT a.transport_status FROM notification_attempt_observations a
               WHERE a.target_id=t.id AND a.tenant_id=$1 AND a.cluster_id=$2
               ORDER BY a.observed_at DESC, a.delivery_id DESC, a.event_id DESC LIMIT 1) AS last_transport
         FROM notification_targets t WHERE t.tenant_id=$1 AND (t.cluster_id=$2 OR t.cluster_id IS NULL)
         ORDER BY t.enabled DESC, t.name, t.id LIMIT 201",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(scope.cluster_id.as_uuid())
    .fetch_all(&repo.pool)
    .await?;
    let mut config_checks = sqlx::query_as::<_,ConfigCheck>(
        "SELECT DISTINCT ON (t.id) t.id AS target_id, (h.config_valid AND h.secret_available AND h.endpoint_valid) AS valid,h.observed_at
         FROM integration_targets t JOIN integration_health_observations h ON h.target_id=t.id
         WHERE t.tenant_id=$1 AND t.cluster_id=$2 AND t.notification_target_id IS NOT NULL
         ORDER BY t.id,h.observed_at DESC,h.id DESC LIMIT 201"
    ).bind(auth.tenant_id.as_uuid()).bind(scope.cluster_id.as_uuid()).fetch_all(&repo.pool).await?;
    let partial = items.len() > limit || targets.len() > 200 || config_checks.len() > 200;
    config_checks.truncate(200);
    targets.truncate(200);
    items.truncate(limit);
    Ok(Json(NotificationPage {
        schema_version: "rocketmq-sre.notification-attempt-page.v1",
        tenant_id: auth.tenant_id,
        cluster_id: scope.cluster_id,
        incident_id: scope.incident_id,
        targets: targets.into_iter().map(ChoiceConnection::into_choice).collect(),
        items,
        config_checks,
        partial,
    }))
}

impl PostgresRepository {
    pub(super) async fn notification_observations(
        &self,
        tenant: TenantId,
        cluster: ClusterId,
        incident: Option<IncidentId>,
        target: Option<NotificationTargetId>,
        limit: i64,
    ) -> Result<Vec<NotificationAttempt>, ControlPlaneRequestFailure> {
        Ok(sqlx::query_as(
            "SELECT delivery_id, event_id, target_id, incident_id, transport_status, channel, http_status, attempt_count, observed_at, signed_received_at, human_acknowledged_at, can_acknowledge
             FROM notification_attempt_observations JOIN notification_delivery_confirmations USING(delivery_id) WHERE tenant_id=$1 AND cluster_id=$2
                 AND ($3::uuid IS NULL OR incident_id=$3) AND ($4::uuid IS NULL OR target_id=$4)
             ORDER BY observed_at DESC, delivery_id DESC, event_id DESC LIMIT $5"
        ).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(incident.map(IncidentId::as_uuid))
        .bind(target.map(NotificationTargetId::as_uuid)).bind(limit).fetch_all(&self.pool).await?)
    }

    pub(super) async fn latest_notification_observation(
        &self,
        view: &IntegrationTargetView,
    ) -> Result<Option<NotificationAttempt>, ControlPlaneRequestFailure> {
        let (Some(target), Some(cluster)) = (view.notification_target_id, view.target.cluster_id) else {
            return Ok(None);
        };
        Ok(sqlx::query_as(
            "SELECT delivery_id, event_id, target_id, incident_id, transport_status, channel, http_status,
                    attempt_count, observed_at, signed_received_at, human_acknowledged_at, can_acknowledge,
                    MAX(observed_at) FILTER (WHERE transport_status='receiver_accepted') OVER () AS last_verified_at
             FROM notification_attempt_observations JOIN notification_delivery_confirmations USING(delivery_id) WHERE tenant_id=$1 AND cluster_id=$2 AND target_id=$3
             ORDER BY observed_at DESC, delivery_id DESC, event_id DESC LIMIT 1",
        )
        .bind(view.target.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(target.as_uuid())
        .fetch_optional(&self.pool)
        .await?)
    }

    pub(super) async fn selected_notification_endpoint(
        &self,
        tenant: TenantId,
        cluster: ClusterId,
        target: NotificationTargetId,
    ) -> Result<(String, Option<String>), ControlPlaneRequestFailure> {
        sqlx::query_as("SELECT endpoint, secret_reference FROM notification_targets WHERE id=$1 AND tenant_id=$2 AND (cluster_id=$3 OR cluster_id IS NULL) AND enabled")
            .bind(target.as_uuid()).bind(tenant.as_uuid()).bind(cluster.as_uuid()).fetch_optional(&self.pool).await?
            .ok_or_else(ControlPlaneRequestFailure::not_found)
    }
}
