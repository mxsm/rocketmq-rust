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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio::time::Instant;

use super::*;

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_budget_checks_before_claim_after_claim_and_before_send() {
    let fixture = OutboxFixture::new().await;
    let repository = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(repository, &listener, &[("budget", "signed_webhook")]).await;
    let worker = NotificationOutboxWorker::new(repository.clone()).unwrap();
    let boundary = Instant::now();
    let deadline = boundary + Duration::from_secs(11);

    // Advance just past the boundary at each successive gate without pausing SQLx I/O.
    for gate in 0..4 {
        let before: String = sqlx::query_scalar("SELECT xmin::text FROM notification_outbox")
            .fetch_one(&repository.pool)
            .await
            .unwrap();
        let checks = AtomicUsize::new(0);
        let clock = || {
            if checks.fetch_add(1, Ordering::Relaxed) < gate {
                boundary
            } else {
                boundary + Duration::from_nanos(1)
            }
        };
        tokio::select! {
            biased;
            _ = listener.accept() => panic!("transport started without sufficient budget"),
            () = worker.run_with_clock(deadline, clock) => {}
        }
        assert_eq!(checks.load(Ordering::Relaxed), gate + 1);
        let (after, intact): (String, bool) = sqlx::query_as(
            "SELECT xmin::text, status = 'pending' AND attempt_count = 0 AND claimed_at IS NULL AND claim_token IS NULL
                AND receipt_secret_reference IS NULL AND delivered_at IS NULL
                AND NOT EXISTS (SELECT 1 FROM incident_timeline WHERE event_type='notification_delivery')
             FROM notification_outbox",
        )
        .fetch_one(&repository.pool)
        .await
        .unwrap();
        // Admission refusal and pre-commit rollback leave the original row untouched.
        assert_eq!(before == after, gate < 2);
        assert!(intact, "an unsent claim leaked state at gate {gate}");
    }

    // A retry may already have a receipt key from a previous dispatch.
    sqlx::query(
        "UPDATE notification_outbox SET status='retry_scheduled', attempt_count=1,
        receipt_secret_reference='env:PREVIOUS', last_error_code='remote_unavailable'",
    )
    .execute(&repository.pool)
    .await
    .unwrap();
    let old = repository.claim_notification(|| true).await.unwrap().unwrap();
    assert!(repository.release_notification(&old).await.unwrap());
    let restored: bool = sqlx::query_scalar(
        "SELECT status='retry_scheduled' AND attempt_count=1 AND last_error_code='remote_unavailable'
            AND receipt_secret_reference='env:PREVIOUS' AND claimed_at IS NULL AND claim_token IS NULL
         FROM notification_outbox",
    )
    .fetch_one(&repository.pool)
    .await
    .unwrap();
    assert!(restored);
    let current = repository.claim_notification(|| true).await.unwrap().unwrap();
    assert_eq!(old.delivery_id, current.delivery_id);
    assert!(old.claim_token != current.claim_token);
    assert!(!repository.release_notification(&old).await.unwrap());
    assert!(repository.release_notification(&current).await.unwrap());
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_cancel_after_send_does_not_report_acceptance() {
    let fixture = OutboxFixture::new().await;
    let repository = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(repository, &listener, &[("pending", "signed_webhook")]).await;
    let worker = NotificationOutboxWorker::new(repository.clone()).unwrap();
    let received = Arc::new(Notify::new());
    let respond = Arc::new(Notify::new());
    let app = axum::Router::new().route(
        "/pending",
        any({
            let received = received.clone();
            let respond = respond.clone();
            move |_: Bytes| async move {
                received.notify_one();
                respond.notified().await;
                StatusCode::NO_CONTENT
            }
        }),
    );
    let (stop, done) = tokio::sync::oneshot::channel();
    let server = axum::serve(listener, app).with_graceful_shutdown(async {
        let _ = done.await;
    });
    // Drop the scheduled future only after the receiver has read the body.
    // The response is still pending, so recovery must use the existing lease.
    let run = async {
        let boundary = Instant::now();
        tokio::select! {
            () = received.notified() => {}
            () = worker.run_with_clock(boundary + Duration::from_secs(11), || boundary) => {
                panic!("worker finished before receiver acknowledgement");
            }
        }
        respond.notify_one();
        stop.send(()).unwrap();
    };
    tokio::time::timeout(Duration::from_secs(15), async {
        tokio::join!(async { server.await.unwrap() }, run);
    })
    .await
    .unwrap();
    let unknown: bool = sqlx::query_scalar(
        "SELECT status='delivering' AND attempt_count=0 AND claim_token IS NOT NULL AND claimed_at IS NOT NULL
            AND delivered_at IS NULL
            AND NOT EXISTS (SELECT 1 FROM incident_timeline WHERE event_type='notification_delivery')
         FROM notification_outbox",
    )
    .fetch_one(&repository.pool)
    .await
    .unwrap();
    assert!(unknown);
    assert!(repository.claim_notification(|| true).await.unwrap().is_none());
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_preflight_retries_are_bounded_and_respect_target_scope() {
    let fixture = OutboxFixture::new().await;
    let repository = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (auth, cluster, incident) = enqueue_targets(repository, &listener, &[("local", "signed_webhook")]).await;
    sqlx::query("UPDATE notification_targets SET tenant_id=$1")
        .bind(TenantId::new().as_uuid())
        .execute(&repository.pool)
        .await
        .unwrap();
    assert!(repository.claim_notification(|| true).await.unwrap().is_none());
    let other = ClusterId::new();
    insert_test_cluster(repository, auth.tenant_id, other).await;
    sqlx::query("UPDATE notification_targets SET tenant_id=$1, cluster_id=$2")
        .bind(auth.tenant_id.as_uuid())
        .bind(other.as_uuid())
        .execute(&repository.pool)
        .await
        .unwrap();
    assert!(repository.claim_notification(|| true).await.unwrap().is_none());
    sqlx::query("UPDATE notification_targets SET cluster_id=$1, secret_reference=$2")
        .bind(cluster.as_uuid())
        .bind(format!(
            "env:SRE_MISSING_{}",
            Uuid::new_v4().simple().to_string().to_ascii_uppercase()
        ))
        .execute(&repository.pool)
        .await
        .unwrap();
    for attempt in 1..=NOTIFICATION_MAX_ATTEMPTS {
        let worker = NotificationOutboxWorker::new(repository.clone()).unwrap();
        tokio::select! {
            biased;
            _ = listener.accept() => panic!("unexpected outbound connection"),
            () = worker.run_due(Instant::now()+NotificationOutboxWorker::ROUND_TIMEOUT) => {}
        }
        let status = if attempt < NOTIFICATION_MAX_ATTEMPTS {
            "retry_scheduled"
        } else {
            "failed"
        };
        let valid:bool = sqlx::query_scalar(
            "SELECT status=$1 AND attempt_count=0 AND last_error_code='secret_unavailable'
               AND receipt_secret_reference IS NULL AND claim_token IS NULL
               AND (SELECT count(*) FROM incident_timeline WHERE incident_id=$2 AND event_type='notification_delivery')=$3
             FROM notification_outbox")
             .bind(status).bind(incident.as_uuid()).bind(i64::from(attempt)).fetch_one(&repository.pool).await.unwrap();
        assert!(valid);
        if attempt < NOTIFICATION_MAX_ATTEMPTS {
            sqlx::query("UPDATE notification_outbox SET next_attempt_at=NOW()")
                .execute(&repository.pool)
                .await
                .unwrap();
        }
    }
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_round_shares_one_budget_in_parallel_and_serial_modes() {
    let fixture = OutboxFixture::new().await;
    let repository = fixture.repository.clone();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let worker = NotificationOutboxWorker::new(repository.clone()).unwrap();
    // Unsupported transports settle locally and exercise repeated slot refills.
    let targets = [
        ("one", "email"),
        ("two", "email"),
        ("three", "email"),
        ("four", "email"),
        ("five", "email"),
        ("six", "email"),
    ];
    for slots in [4, 1] {
        for _ in 0..3 {
            enqueue_targets(&repository, &listener, &targets).await;
        }
        let round = worker.clone().with_concurrency(slots);
        for (cancelled, expected_pending) in [(true, 18_i64), (false, 2), (false, 0)] {
            round.run_until_stopped(deadline(), || cancelled).await;
            let counts: (i64, i64) = sqlx::query_as(
                "SELECT count(*) FILTER (WHERE status='pending'),
                        count(*) FILTER (WHERE status='delivering' OR claim_token IS NOT NULL)
                   FROM notification_outbox",
            )
            .fetch_one(&repository.pool)
            .await
            .unwrap();
            assert_eq!(counts, (expected_pending, 0), "concurrency {slots}");
        }
    }
    fixture.close().await;
}
