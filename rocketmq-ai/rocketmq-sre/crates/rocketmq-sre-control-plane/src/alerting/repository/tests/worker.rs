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

use std::sync::{Arc, Mutex};

use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::any;
use hmac::{Hmac, KeyInit, Mac};

use super::*;
use crate::alerting::NotificationOutboxWorker;

#[derive(Clone, Default)]
struct Receiver {
    deliveries: Arc<Mutex<Vec<(String, String)>>>,
}

async fn receive(
    State(receiver): State<Receiver>,
    Path(route): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut deliveries = receiver.deliveries.lock().unwrap();
    let first = !deliveries.iter().any(|(path, _)| path == &route);
    let id = headers
        .get("x-rocketmq-sre-delivery")
        .and_then(|h| h.to_str().ok())
        .unwrap_or("");
    deliveries.push((route.clone(), id.to_owned()));
    if route == "unexpected" {
        return StatusCode::INTERNAL_SERVER_ERROR.into_response();
    }
    let key = std::env::var("ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET").expect("set a disposable signing key");
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(&body);
    let signature = format!(
        "sha256={}",
        rocketmq_sre_contracts::encode_lower_hex(mac.finalize().into_bytes())
    );
    assert_eq!(headers["x-rocketmq-sre-signature"], signature);
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["delivery_id"], id);
    assert_eq!(payload.as_object().unwrap().len(), 5);
    assert_eq!(payload["schema_version"], "rocketmq-sre.notification.v1");
    match route.as_str() {
        "redirect" => (StatusCode::FOUND, [(header::LOCATION, "/unexpected")]).into_response(),
        "denied" => StatusCode::FORBIDDEN.into_response(),
        "retry" if first => StatusCode::SERVICE_UNAVAILABLE.into_response(),
        "exhaust" => StatusCode::TOO_MANY_REQUESTS.into_response(),
        _ => StatusCode::NO_CONTENT.into_response(),
    }
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_worker_records_only_observed_acceptance() {
    let database_url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").expect("explicit isolated database");
    assert!(
        !std::env::var("ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET")
            .expect("disposable signing key")
            .is_empty()
    );
    let repository = PostgresRepository::connect(&database_url, 4).await.unwrap();
    let tenant = TenantId::new();
    let cluster = ClusterId::new();
    insert_test_cluster(&repository, tenant, cluster).await;
    let receiver = Receiver::default();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    for (name, channel) in [
        ("email", "email"),
        ("pager", "pager"),
        ("redirect", "signed_webhook"),
        ("denied", "signed_webhook"),
        ("retry", "signed_webhook"),
        ("exhaust", "signed_webhook"),
    ] {
        sqlx::query("INSERT INTO notification_targets (id,tenant_id,cluster_id,name,channel,endpoint,secret_reference,enabled,created_at,updated_at)
                     VALUES ($1,$2,$3,$4,$5,$6,'env:ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET',TRUE,NOW(),NOW())")
            .bind(Uuid::new_v4()).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(name)
            .bind(channel).bind(format!("{endpoint}/{name}")).execute(&repository.pool).await.unwrap();
    }
    let auth = AuthContext {
        tenant_id: tenant,
        subject: "notification-test".into(),
        clusters: BTreeSet::from([cluster]),
        roles: BTreeSet::new(),
    };
    let event = fixture_event(tenant, cluster, Utc::now());
    let alert_id = AlertEventId::from_uuid(repository.store_alert(&event).await.unwrap());
    let incident = repository
        .correlate_alert(&auth, &event, alert_id, CorrelationId::new(), "http://localhost:3004")
        .await
        .unwrap()
        .incident_id;
    let worker = NotificationOutboxWorker::new(repository.clone()).unwrap();
    let (stop, done) = tokio::sync::oneshot::channel();
    let app = axum::Router::new()
        .route("/{route}", any(receive))
        .with_state(receiver.clone());
    let server = axum::serve(listener, app).with_graceful_shutdown(async {
        let _ = done.await;
    });
    tokio::join!(async { server.await.unwrap() }, async {
        worker.run_due().await;
        for (name, code) in [
            ("email", "channel_transport_unavailable"),
            ("pager", "channel_transport_unavailable"),
            ("redirect", "remote_redirect"),
            ("denied", "remote_rejected"),
        ] {
            assert_attempt(&repository, incident, name, "failed", 1, Some(code)).await;
        }
        assert_attempt(
            &repository,
            incident,
            "retry",
            "retry_scheduled",
            1,
            Some("remote_unavailable"),
        )
        .await;
        assert_attempt(
            &repository,
            incident,
            "exhaust",
            "retry_scheduled",
            1,
            Some("remote_unavailable"),
        )
        .await;
        sqlx::query("UPDATE notification_outbox o SET next_attempt_at=NOW(),
                     attempt_count=CASE WHEN t.name='exhaust' THEN $2 ELSE o.attempt_count END
                     FROM notification_targets t WHERE o.target_id=t.id AND o.incident_id=$1 AND o.status='retry_scheduled'")
            .bind(incident.as_uuid()).bind(i32::from(NOTIFICATION_MAX_ATTEMPTS-1)).execute(&repository.pool).await.unwrap();
        worker.run_due().await;
        worker.run_due().await;
        assert_attempt(&repository, incident, "retry", "delivered", 2, None).await;
        assert_attempt(
            &repository,
            incident,
            "exhaust",
            "failed",
            i32::from(NOTIFICATION_MAX_ATTEMPTS),
            Some("remote_unavailable"),
        )
        .await;
        let receipts = receiver.deliveries.lock().unwrap();
        let retry_ids: Vec<_> = receipts
            .iter()
            .filter_map(|(route, id)| (route == "retry").then_some(id))
            .collect();
        assert_eq!(retry_ids.len(), 2);
        assert_eq!(retry_ids[0], retry_ids[1]);
        assert_eq!(receipts.len(), 6);
        assert!(
            receipts
                .iter()
                .all(|(route, _)| matches!(route.as_str(), "redirect" | "denied" | "retry" | "exhaust"))
        );
        stop.send(()).unwrap();
    });
    let (delivery_id,target_id): (Uuid,Uuid) = sqlx::query_as("SELECT o.id,t.id FROM notification_outbox o JOIN notification_targets t ON t.id=o.target_id WHERE o.incident_id=$1 AND t.name='retry'")
        .bind(incident.as_uuid()).fetch_one(&repository.pool).await.unwrap();
    let now = Utc::now();
    let receipt = json!({"tenant_id":tenant,"cluster_id":cluster,"incident_id":incident,"delivery_id":delivery_id,"target_id":target_id,
        "receipt_id":Uuid::new_v4(),"received_at":now,"signed_at":now});
    assert!(
        !submit_receipt(&repository, &auth, delivery_id, &receipt, true)
            .await
            .unwrap()
    );
    assert!(
        submit_receipt(&repository, &auth, delivery_id, &receipt, true)
            .await
            .unwrap()
    );
    let mut conflict = receipt.clone();
    conflict["received_at"] = json!(now - chrono::Duration::seconds(1));
    assert!(
        submit_receipt(&repository, &auth, delivery_id, &conflict, true)
            .await
            .is_err()
    );
    conflict["receipt_id"] = json!(Uuid::new_v4());
    assert!(
        !submit_receipt(&repository, &auth, delivery_id, &conflict, true)
            .await
            .unwrap()
    );
    assert!(
        submit_receipt(&repository, &auth, delivery_id, &receipt, false)
            .await
            .is_err()
    );
    let mut stale = receipt.clone();
    stale["signed_at"] = json!(now - chrono::Duration::minutes(6));
    assert!(
        submit_receipt(&repository, &auth, delivery_id, &stale, true)
            .await
            .is_err()
    );
    for field in ["tenant_id", "cluster_id", "incident_id", "target_id", "delivery_id"] {
        let mut foreign = receipt.clone();
        foreign[field] = json!(Uuid::new_v4());
        assert!(
            submit_receipt(&repository, &auth, delivery_id, &foreign, true)
                .await
                .is_err()
        );
    }
    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM incident_timeline WHERE incident_id=$1 AND event_type='notification_receiver_receipt'",
    )
    .bind(incident.as_uuid())
    .fetch_one(&repository.pool)
    .await
    .unwrap();
    assert_eq!(count, 2);
}

async fn submit_receipt(
    repository: &PostgresRepository,
    auth: &AuthContext,
    id: Uuid,
    receipt: &Value,
    valid: bool,
) -> Result<bool, crate::ControlPlaneRequestFailure> {
    let body = serde_json::to_vec(receipt).unwrap();
    let key = if valid {
        std::env::var("ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET").unwrap()
    } else {
        "wrong-receiver".into()
    };
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(b"rocketmq-sre.notification-receipt.v1\n");
    mac.update(&body);
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-rocketmq-sre-receipt-signature",
        format!(
            "sha256={}",
            rocketmq_sre_contracts::encode_lower_hex(mac.finalize().into_bytes())
        )
        .parse()
        .unwrap(),
    );
    Ok(
        crate::alerting::receipts::accept_receipt(repository, auth, id, &headers, &body)
            .await?
            .duplicate,
    )
}

async fn assert_attempt(
    repository: &PostgresRepository,
    incident: IncidentId,
    name: &str,
    status: &str,
    attempts: i32,
    error: Option<&str>,
) {
    let row = sqlx::query(
        "SELECT o.status,o.attempt_count,o.last_error_code,o.delivered_at IS NOT NULL AS sent,
                    o.next_attempt_at IS NOT NULL AS scheduled,e.summary,e.details
                FROM notification_outbox o JOIN notification_targets t ON o.target_id=t.id
                JOIN incident_timeline e ON e.incident_id=o.incident_id AND e.event_type='notification_delivery'
                    AND e.details->>'delivery_id'=o.id::text AND (e.details->>'attempt_count')::int=o.attempt_count
                WHERE o.incident_id=$1 AND t.name=$2",
    )
    .bind(incident.as_uuid())
    .bind(name)
    .fetch_one(&repository.pool)
    .await
    .unwrap();
    assert_eq!(row.get::<String, _>("status"), status, "{name}");
    assert_eq!(row.get::<i32, _>("attempt_count"), attempts, "{name}");
    assert_eq!(
        row.get::<Option<String>, _>("last_error_code").as_deref(),
        error,
        "{name}"
    );
    assert_eq!(row.get::<bool, _>("sent"), status == "delivered", "{name}");
    assert_eq!(row.get::<bool, _>("scheduled"), status == "retry_scheduled", "{name}");
    let expected_summary = match status {
        "delivered" => "Notification accepted by webhook receiver",
        "retry_scheduled" => "Notification delivery deferred",
        _ => "Notification delivery failed",
    };
    assert_eq!(row.get::<String, _>("summary"), expected_summary, "{name}");
    let details: Value = row.get("details");
    assert_eq!(details["status"], status);
    if status == "delivered" {
        assert_eq!(details["channel"], "signed_webhook");
        assert_eq!(details["http_status"], 204);
    }
}
