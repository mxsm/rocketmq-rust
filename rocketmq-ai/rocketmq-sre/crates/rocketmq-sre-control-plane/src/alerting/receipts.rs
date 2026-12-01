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

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::HeaderMap;
use axum::routing::post;
use axum::{Json, Router};
use chrono::{DateTime, Duration, Utc};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::Sha256;
use sqlx::Row;
use subtle::ConstantTimeEq;
use uuid::Uuid;

use super::notification::resolve_secret_reference;
use crate::ControlPlaneRequestFailure;
use crate::api::AppState;

pub(crate) fn routes() -> Router<AppState> {
    Router::new().route(
        "/v1/notifications/deliveries/{id}/receipts",
        post(record_receipt).layer(DefaultBodyLimit::max(4096)),
    )
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReceiverReceipt {
    delivery_id: Uuid,
    incident_id: Uuid,
    tenant_id: Uuid,
    cluster_id: Uuid,
    target_id: Uuid,
    receipt_id: Uuid,
    received_at: DateTime<Utc>,
    signed_at: DateTime<Utc>,
}

#[derive(Serialize)]
pub(super) struct ReceiptView {
    delivery_id: Uuid,
    receipt_id: Uuid,
    pub(super) duplicate: bool,
}

async fn record_receipt(
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<Json<ReceiptView>, ControlPlaneRequestFailure> {
    let auth = state.auth.authorize(&headers, None).await?;
    accept_receipt(&state.repository, &auth, id, &headers, &body)
        .await
        .map(Json)
}

pub(super) async fn accept_receipt(
    repository: &crate::PostgresRepository,
    auth: &crate::auth::AuthContext,
    id: Uuid,
    headers: &HeaderMap,
    body: &[u8],
) -> Result<ReceiptView, ControlPlaneRequestFailure> {
    let rejected = ControlPlaneRequestFailure::unauthorized;
    let signature = headers
        .get("x-rocketmq-sre-receipt-signature")
        .and_then(|h| h.to_str().ok())
        .and_then(|s| s.strip_prefix("sha256="))
        .filter(|s| s.len() == 64)
        .ok_or_else(rejected)?;
    let receipt: ReceiverReceipt = serde_json::from_slice(body).map_err(|_| rejected())?;
    let now = Utc::now();
    let skew = Duration::minutes(5);
    if receipt.tenant_id != auth.tenant_id.as_uuid()
        || !auth
            .clusters
            .contains(&rocketmq_sre_contracts::ClusterId::from_uuid(receipt.cluster_id))
        || receipt.delivery_id != id
        || receipt.receipt_id.is_nil()
        || receipt.signed_at < now - skew
        || receipt.signed_at > now + skew
        || receipt.received_at > receipt.signed_at + skew
    {
        return Err(rejected());
    }
    let mut tx = repository.pool.begin().await?;
    let source = sqlx::query(
        "SELECT o.receipt_secret_reference, o.created_at FROM notification_outbox o JOIN notification_targets t ON t.id=o.target_id
         WHERE o.id=$1 AND o.tenant_id=$2 AND o.cluster_id=$3 AND o.incident_id=$4 AND o.target_id=$5
           AND t.tenant_id=o.tenant_id AND (t.cluster_id IS NULL OR t.cluster_id=o.cluster_id) AND t.enabled
           AND t.channel='signed_webhook' AND o.receipt_secret_reference IS NOT NULL FOR SHARE OF o,t",
    ).bind(id).bind(receipt.tenant_id).bind(receipt.cluster_id).bind(receipt.incident_id).bind(receipt.target_id)
        .fetch_optional(&mut *tx).await?.ok_or_else(rejected)?;
    let created_at: DateTime<Utc> = source.try_get("created_at")?;
    let reference: String = source.try_get("receipt_secret_reference")?;
    let key = resolve_secret_reference(&reference).map_err(|_| rejected())?;
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).map_err(|_| rejected())?;
    mac.update(b"rocketmq-sre.notification-receipt.v1\n");
    mac.update(body);
    let expected = rocketmq_sre_contracts::encode_lower_hex(mac.finalize().into_bytes());
    if !bool::from(expected.as_bytes().ct_eq(signature.as_bytes())) || receipt.received_at < created_at - skew {
        return Err(rejected());
    }
    let inserted = sqlx::query(
        "INSERT INTO notification_receiver_receipts(target_id,receipt_id,delivery_id,received_at)
         VALUES($1,$2,$3,$4) ON CONFLICT(target_id,receipt_id) DO NOTHING",
    )
    .bind(receipt.target_id)
    .bind(receipt.receipt_id)
    .bind(id)
    .bind(receipt.received_at)
    .execute(&mut *tx)
    .await?
    .rows_affected()
        == 1;
    if inserted {
        sqlx::query("INSERT INTO incident_timeline(event_id,tenant_id,cluster_id,incident_id,event_type,summary,details,correlation_id,actor_subject,occurred_at)
             VALUES($1,$2,$3,$4,'notification_receiver_receipt','Signed notification receipt recorded',$5,$6,'system:notification-receipt',NOW())")
            .bind(Uuid::new_v4()).bind(receipt.tenant_id).bind(receipt.cluster_id).bind(receipt.incident_id)
            .bind(serde_json::json!({"delivery_id":id,"receipt_id":receipt.receipt_id,"received_at":receipt.received_at}))
            .bind(id).execute(&mut *tx).await?;
    } else {
        let matches:bool = sqlx::query_scalar("SELECT delivery_id=$3 AND received_at=$4 FROM notification_receiver_receipts WHERE target_id=$1 AND receipt_id=$2")
            .bind(receipt.target_id).bind(receipt.receipt_id).bind(id).bind(receipt.received_at).fetch_one(&mut *tx).await?;
        if !matches {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "notification_receipt_conflict",
                "receipt identity already binds another observation",
            ));
        }
    }
    tx.commit().await?;
    Ok(ReceiptView {
        delivery_id: id,
        receipt_id: receipt.receipt_id,
        duplicate: !inserted,
    })
}
