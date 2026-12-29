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

//! Run the real outbox worker against one disposable, signed loopback receiver.

use std::collections::BTreeSet;
use std::sync::Mutex;

use axum::body::Bytes;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use hmac::{Hmac, KeyInit, Mac};
use tokio::time::Instant;

use super::*;
use crate::alerting::NotificationOutboxWorker;

type Received = Arc<Mutex<Vec<Uuid>>>;

async fn receive(State(received): State<Received>, headers: HeaderMap, body: Bytes) -> StatusCode {
    let key = std::env::var("ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET").unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(&body);
    let expected = format!(
        "sha256={}",
        rocketmq_sre_contracts::encode_lower_hex(mac.finalize().into_bytes())
    );
    assert!(headers["x-rocketmq-sre-signature"] == expected);
    let id: Uuid = headers["x-rocketmq-sre-delivery"].to_str().unwrap().parse().unwrap();
    let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["delivery_id"], id.to_string());
    received.lock().unwrap().push(id);
    StatusCode::NO_CONTENT
}

async fn drain(f: &Fixture, received: &Received, expected: usize) {
    let worker = NotificationOutboxWorker::new(f.db.clone()).unwrap();
    worker
        .run_due(Instant::now() + NotificationOutboxWorker::ROUND_TIMEOUT)
        .await;
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM notification_outbox WHERE status='delivered' AND attempt_count=1 AND claim_token IS NULL",
    )
    .fetch_all(&f.db.pool)
    .await
    .unwrap();
    let observed = received.lock().unwrap().clone();
    assert_eq!(observed.len(), expected);
    assert_eq!(ids.len(), expected);
    assert_eq!(observed.into_iter().collect::<BTreeSet<_>>(), ids.into_iter().collect());
}

// Hold the receipt insert after correlation and intent creation. Drop the
// client future while SQL is blocked, then let PostgreSQL process rollback.
async fn interrupt_before_commit(f: &Fixture, batch: &AlertmanagerWebhook) {
    let caller = instance(f).await;
    let mut barrier = f.db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE alert_shadow_details IN SHARE MODE")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let before = (f.effects().await, f.totals().await);
    {
        let request = caller.ingest_alertmanager_v2(&f.auth, batch, CorrelationId::new());
        tokio::select! {
            result=request => panic!("interruption point skipped: {result:?}"),
            ()=wait_for(&mut barrier,"alert_shadow_details",1) => {}
        }
    }
    barrier.commit().await.unwrap();
    timeout(Duration::from_secs(10), caller.repository.pool.close())
        .await
        .expect("cancelled client retained its transaction");
    assert_eq!((f.effects().await, f.totals().await), before);
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_alert_recovery_upgrade_interruption_and_rollback_never_resend_to_receiver() {
    let f = Fixture::new(78).await;
    let pool = &f.db.pool;
    let alias = format!(
        "sha256:{}",
        rocketmq_sre_contracts::encode_lower_hex(Sha256::digest(
            format!("{}|ConsumerLag|orders|{}", f.cluster, at(0).timestamp_millis()).as_bytes()
        ))
    );
    let mut old = webhook(0, None);
    old.alerts[0].fingerprint = alias.clone();
    let legacy_id = f.db.store_alert(&normalized(&old, 1)).await.unwrap();
    sqlx::migrate!("../../migrations").run_to(82, pool).await.unwrap();
    assert_eq!(f.backfill().await, 0);
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    f.enable().await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    sqlx::query(
        "UPDATE notification_targets SET channel='signed_webhook',endpoint=$1,
         secret_reference='env:ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET'",
    )
    .bind(format!("http://{}/receive", listener.local_addr().unwrap()))
    .execute(pool)
    .await
    .unwrap();
    let service = f.alerting();
    for (group, end) in [
        ("billing", None),
        ("billing", Some(5)),
        ("shipping", Some(5)),
        ("shipping", None),
    ] {
        service
            .ingest_alertmanager(&f.auth, &paired(0, end, group), CorrelationId::new())
            .await
            .unwrap();
    }
    assert_eq!(f.effects().await, (2, 2, 4, 4));
    let reasons = differences(&f).await;
    assert_eq!(
        reasons,
        vec![
            ("ambiguous_alias".into(), 1),
            ("status_mismatch".into(), 2),
            ("unknown_history".into(), 1),
            ("unmatched_recovery".into(), 1),
        ]
    );
    let unresolved: (Uuid, Option<Uuid>, String) = sqlx::query_as(
        "SELECT h.legacy_alert_id,r.stream_id,r.reason
         FROM alert_shadow_legacy h JOIN alert_shadow_alias_resolution r
           ON h.tenant_id=r.tenant_id AND h.cluster_id=r.cluster_id AND h.source=r.source
          AND h.source_event_id=r.legacy_source_event_id
         WHERE h.source_event_id=$1 AND h.processing_state='unverified'
           AND NOT EXISTS(SELECT 1 FROM incident_alerts WHERE alert_id=h.legacy_alert_id)",
    )
    .bind(&alias)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(unresolved, (legacy_id, None, "ambiguous_alias".into()));
    let received = Received::default();
    let (stop, done) = tokio::sync::oneshot::channel();
    let router = axum::Router::new()
        .route("/receive", axum::routing::post(receive))
        .with_state(received.clone());
    let server = axum::serve(listener, router).with_graceful_shutdown(async {
        let _ = done.await;
    });
    let exercise = async {
        drain(&f, &received, 4).await;
        let committed = (f.effects().await, f.totals().await);
        f.promote("alertmanager", "event_time").await;
        let mut batch = paired(0, None, "billing");
        batch.alerts.push(paired(0, Some(5), "shipping").alerts.remove(0));
        let replay = service
            .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
            .await
            .unwrap();
        assert_eq!(replay[0].original_outcome, ReceiptOutcome::Linked);
        assert_eq!(replay[1].original_outcome, ReceiptOutcome::Unmatched);
        assert!(
            replay
                .iter()
                .all(|r| r.outcome == ReceiptOutcome::Replayed && !r.created)
        );
        let unknown = service
            .ingest_alertmanager_v2(&f.auth, &paired(0, Some(6), "shipping"), CorrelationId::new())
            .await
            .unwrap_err();
        assert_eq!(unknown.code(), "unverified_alert_history");
        drain(&f, &received, 4).await;
        assert_eq!((f.effects().await, f.totals().await), committed);

        let mut fresh = webhook(60, None).alerts.remove(0);
        fresh.labels.insert("consumer_group".into(), "audit".into());
        fresh.fingerprint = "new-after-cutover".into();
        batch.alerts.push(fresh);
        interrupt_before_commit(&f, &batch).await;
        let first = timeout(
            Duration::from_secs(10),
            service.ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new()),
        )
        .await
        .expect("orphan transaction blocked the retry")
        .unwrap();
        assert!(first[2].created);
        drain(&f, &received, 5).await;
        let after = (f.effects().await, f.totals().await);
        assert_eq!(after.0, (3, 3, 5, 5));
        assert_eq!((after.1.0, after.1.1), (6, 5));

        // Lose the committed response, retry the whole batch on a fresh
        // instance, then pause new admissions while retaining exact receipts.
        let retry = f.alerting();
        for mode in ["active", "replay_only", "active"] {
            sqlx::query("UPDATE alert_occurrence_writers SET mode=$1")
                .bind(mode)
                .execute(pool)
                .await
                .unwrap();
            let rows = retry
                .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
                .await
                .unwrap();
            assert_eq!(rows.len(), 3);
            for (row, original) in rows.iter().zip(&first) {
                assert_eq!(row.outcome, ReceiptOutcome::Replayed);
                assert!(!row.created);
                assert_eq!(row.occurrence_id, original.occurrence_id);
                assert_eq!(row.incident_id, original.incident_id);
                assert_eq!(row.original_outcome, original.original_outcome);
            }
            if mode == "replay_only" {
                let error = retry
                    .ingest_alertmanager_v2(&f.auth, &webhook(120, None), CorrelationId::new())
                    .await
                    .unwrap_err();
                assert_eq!(error.code(), "alert_writer_paused");
                assert!(
                    sqlx::query("DELETE FROM alert_occurrence_writers")
                        .execute(pool)
                        .await
                        .is_err()
                );
            }
            assert_eq!(
                retry
                    .ingest_alertmanager(&f.auth, &batch, CorrelationId::new())
                    .await
                    .unwrap_err()
                    .code(),
                "alert_receipt_version_mismatch"
            );
            drain(&f, &received, 5).await;
            assert_eq!((f.effects().await, f.totals().await), after);
            assert_eq!(differences(&f).await, reasons);
            eprintln!(
                "F3 mode={mode} effects={:?} totals={:?} replays=3 receiver=5 reasons={reasons:?}",
                after.0, after.1
            );
        }
        stop.send(()).unwrap();
    };
    timeout(Duration::from_secs(90), async {
        tokio::join!(async { server.await.unwrap() }, exercise);
    })
    .await
    .expect("receiver or recovery exercise did not finish");
    f.close().await;
}
