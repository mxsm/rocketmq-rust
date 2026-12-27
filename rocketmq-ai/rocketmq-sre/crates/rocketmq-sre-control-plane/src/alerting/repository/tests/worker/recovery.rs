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

//! Exercise loss between receiver acceptance and database settlement using
//! the real HTTP worker. Physical attempts and accepted business IDs differ.

use std::io::Write;
use std::time::Duration as WallDuration;

use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout};
use tracing::instrument::WithSubscriber;

use super::*;

mod ack;

// These values are compared only in memory. Never derive Debug for them.
struct Attempt {
    delivery: Uuid,
    token: Uuid,
    signature: String,
}

#[derive(Default)]
struct Journal {
    attempts: Vec<Attempt>,
    accepted: BTreeSet<Uuid>,
}

type Log = Arc<Mutex<Journal>>;

async fn record(
    State((db, log)): State<(PostgresRepository, Log)>,
    Path(target): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let key = std::env::var("ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET").unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(key.as_bytes()).unwrap();
    mac.update(&body);
    let signature = format!(
        "sha256={}",
        rocketmq_sre_contracts::encode_lower_hex(mac.finalize().into_bytes())
    );
    assert!(headers["x-rocketmq-sre-signature"] == signature);
    let id: Uuid = headers["x-rocketmq-sre-delivery"].to_str().unwrap().parse().unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert!(payload["delivery_id"] == id.to_string());
    let token: Uuid = sqlx::query_scalar(
        "SELECT claim_token FROM notification_outbox WHERE id=$1 AND target_lease AND status='delivering'",
    )
    .bind(id)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let mut journal = log.lock().unwrap();
    journal.attempts.push(Attempt {
        delivery: id,
        token,
        signature,
    });
    if target == "retry" {
        return StatusCode::SERVICE_UNAVAILABLE;
    }
    // The insert models the receiver's idempotent business action. A
    // repeated request still receives 204 even though it applied no change.
    journal.accepted.insert(id);
    StatusCode::NO_CONTENT
}

async fn serve(listener: TcpListener, db: &PostgresRepository, log: Log, done: oneshot::Receiver<()>) {
    let app = axum::Router::new()
        .route("/{target}", axum::routing::post(record))
        .with_state((db.clone(), log));
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = done.await;
        })
        .await
        .unwrap();
}

#[derive(Clone, Default)]
struct Diagnostics(Arc<Mutex<Vec<u8>>>);

impl Write for Diagnostics {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Diagnostics {
    fn verify(&self, journal: &Journal) {
        let bytes = self.0.lock().unwrap();
        let text = std::str::from_utf8(&bytes).unwrap();
        // A nonempty warning proves the redaction assertion exercised the
        // real error branch and did not inspect an empty sink.
        assert!(text.contains("notification outbox completion could not be persisted"));
        let key = std::env::var("ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET").unwrap();
        for private in [
            key.as_str(),
            "env:",
            "ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET",
            "http://",
            "https://",
            "claim_token",
            "signature",
            "sha256=",
            "delivery-private-body",
            "settlement-private-error",
        ] {
            assert!(!text.contains(private), "sensitive material in worker diagnostics");
        }
        for attempt in &journal.attempts {
            assert!(!text.contains(&attempt.token.to_string()));
            assert!(!text.contains(&attempt.signature));
        }
    }
}

async fn expire(db: &PostgresRepository, id: Uuid) {
    let mut tx = db.pool.begin().await.unwrap();
    let changed = sqlx::query(
        "UPDATE notification_outbox SET claimed_at=NOW()-INTERVAL '3 minutes'
         WHERE id=$1 AND status='delivering' AND target_lease",
    )
    .bind(id)
    .execute(&mut *tx)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    tx.commit().await.unwrap();
}

async fn no_effect(db: &PostgresRepository, claim: &NotificationClaim) {
    let snapshot = || {
        sqlx::query_as::<_, (String, i64)>(
            "SELECT xmin::text,(SELECT count(*) FROM incident_timeline WHERE event_type='notification_delivery')
         FROM notification_outbox WHERE id=$1",
        )
        .bind(claim.delivery_id.as_uuid())
        .fetch_one(&db.pool)
    };
    let before = snapshot().await.unwrap();
    db.finish_notification(claim, Ok(reqwest::StatusCode::NO_CONTENT))
        .await
        .unwrap();
    assert!(!db.release_notification(claim).await.unwrap());
    assert_eq!(snapshot().await.unwrap(), before);
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_recovery_preserves_delivery_across_claim_acceptance_and_commit_loss() {
    let fixture = OutboxFixture::new().await;
    let db = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (auth, _, incident) = enqueue_targets(db, &listener, &[("accept", "signed_webhook")]).await;
    sqlx::query(
        "UPDATE notification_outbox SET sanitized_summary='delivery-private-body',
          deep_link='https://console.invalid/delivery-private-body'",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let log = Log::default();
    let (stop, done) = oneshot::channel();
    let run = async {
        // A process disappears immediately after claim commit, with zero sends.
        let before_send = db.claim_notification(|| true).await.unwrap().unwrap();
        let id = before_send.delivery_id.as_uuid();
        let worker = NotificationOutboxWorker::new(db.clone()).unwrap();
        let tick = Instant::now() + WallDuration::from_secs(5);
        worker.run_with_clock(tick + WallDuration::from_secs(11), || tick).await;
        assert!(log.lock().unwrap().attempts.is_empty());
        assert!(db.claim_notification(|| true).await.unwrap().is_none());
        expire(db, id).await;
        no_effect(db, &before_send).await;
        // Fail the timeline write after the 204 and the outbox UPDATE. Both
        // writes must roll back before the next process can retry the send.
        sqlx::raw_sql(
            "CREATE FUNCTION abort_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN RAISE EXCEPTION 'settlement-private-error'; END; $$;
             CREATE TRIGGER reject_settlement BEFORE INSERT ON incident_timeline
             FOR EACH ROW WHEN (NEW.event_type='notification_delivery') EXECUTE FUNCTION abort_settlement();",
        )
        .execute(&db.pool)
        .await
        .unwrap();
        let diagnostics = Diagnostics::default();
        let writer = diagnostics.clone();
        let subscriber = tracing_subscriber::fmt()
            .without_time()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();
        worker.run_due(deadline()).with_subscriber(subscriber).await;
        let failed_token = {
            let journal = log.lock().unwrap();
            assert_eq!((journal.attempts.len(), journal.accepted.len()), (1, 1));
            assert!(journal.attempts[0].token != before_send.claim_token);
            journal.attempts[0].token
        };
        no_effect(db, &before_send).await;
        let uncertain: (String, i32, Option<Uuid>, Option<i32>) = sqlx::query_as(
            "SELECT transport_status,attempt_count,event_id,http_status FROM notification_attempt_observations
             WHERE delivery_id=$1",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(uncertain, ("delivering".into(), 0, None, None));
        let callback = ack::Callback::before_settlement(db, &auth, &before_send).await;
        sqlx::query("DROP TRIGGER reject_settlement ON incident_timeline")
            .execute(&db.pool)
            .await
            .unwrap();
        let next = NotificationOutboxWorker::new(db.clone()).unwrap();
        next.run_due(deadline()).await;
        assert_eq!(log.lock().unwrap().attempts.len(), 1);
        expire(db, id).await;
        let mut delayed = NotificationClaim {
            claim_token: failed_token,
            ..before_send
        };
        no_effect(db, &delayed).await;

        // The replacement commits, then disappears without relaying a
        // result. A third process must reconstruct success from storage.
        next.run_due(deadline()).await;
        drop(next);
        {
            let journal = log.lock().unwrap();
            diagnostics.verify(&journal);
            assert_eq!(journal.attempts.len(), 2);
            assert!(journal.attempts.iter().all(|a| a.delivery == id));
            assert!(journal.attempts[1].token != failed_token);
            assert_eq!(journal.accepted, BTreeSet::from([id]));
        }
        no_effect(db, &delayed).await;
        delayed.claim_token = log.lock().unwrap().attempts[1].token;
        no_effect(db, &delayed).await;
        let restart = NotificationOutboxWorker::new(db.clone()).unwrap();
        restart.run_due(deadline()).await;
        assert_eq!(log.lock().unwrap().attempts.len(), 2);
        assert_attempt(db, incident, "accept", "delivered", 1, None).await;
        callback.after_settlement(db, &auth).await;
        let rows: Vec<(String, i32, Option<i32>, bool)> = sqlx::query_as(
            "SELECT transport_status,attempt_count,http_status,event_id IS NOT NULL
             FROM notification_attempt_observations WHERE delivery_id=$1",
        )
        .bind(id)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(rows, vec![("receiver_accepted".into(), 1, Some(204), true)]);
        eprintln!("F6 claims=3 HTTP=2 logical=1 receiver_actions=1 settled=1 signed_callbacks=2 human_ack=1");
        stop.send(()).unwrap();
    };
    timeout(WallDuration::from_secs(40), async {
        tokio::join!(serve(listener, db, log.clone(), done), run);
    })
    .await
    .expect("notification recovery did not complete");
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_recovery_four_real_retryable_failures_exhaust_one_delivery() {
    let fixture = OutboxFixture::new().await;
    let db = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_, _, incident) = enqueue_targets(db, &listener, &[("retry", "signed_webhook")]).await;
    let log = Log::default();
    let (stop, done) = oneshot::channel();
    let run = async {
        let id: Uuid = sqlx::query_scalar("SELECT id FROM notification_outbox")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        for (offset, delay) in [Some(60), Some(120), Some(240), None].into_iter().enumerate() {
            let number = i32::try_from(offset + 1).unwrap();
            let worker = NotificationOutboxWorker::new(db.clone()).unwrap();
            let started = Utc::now();
            worker.run_due(deadline()).await;
            let finished = Utc::now();
            let state = if number == 4 { "failed" } else { "retry_scheduled" };
            assert_attempt(db, incident, "retry", state, number, Some("remote_unavailable")).await;
            // The next tick cannot spend an attempt ahead of its deadline.
            let tick = Instant::now() + WallDuration::from_secs(5);
            worker.run_with_clock(tick + WallDuration::from_secs(11), || tick).await;
            assert_eq!(log.lock().unwrap().attempts.len(), offset + 1);
            if let Some(seconds) = delay {
                let due: chrono::DateTime<Utc> =
                    sqlx::query_scalar("SELECT next_attempt_at FROM notification_outbox WHERE id=$1")
                        .bind(id)
                        .fetch_one(&db.pool)
                        .await
                        .unwrap();
                // Both bounds use the same application clock as settlement.
                let base = due - chrono::Duration::seconds(seconds);
                assert!(base >= started - chrono::Duration::microseconds(1) && base <= finished);
                // Move only the retry deadline, never the accumulated count.
                sqlx::query("UPDATE notification_outbox SET next_attempt_at=NOW() WHERE id=$1")
                    .bind(id)
                    .execute(&db.pool)
                    .await
                    .unwrap();
            }
        }
        assert!(db.claim_notification(|| true).await.unwrap().is_none());
        let observed: Vec<(i32, String, bool)> = sqlx::query_as(
            "SELECT attempt_count,transport_status,event_id IS NOT NULL FROM notification_attempt_observations
             WHERE delivery_id=$1 ORDER BY attempt_count",
        )
        .bind(id)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert_eq!(
            observed,
            vec![
                (1, "retry_scheduled".into(), true),
                (2, "retry_scheduled".into(), true),
                (3, "retry_scheduled".into(), true),
                (4, "failed".into(), true),
            ]
        );
        let unconfirmed: bool = sqlx::query_scalar(
            "SELECT signed_received_at IS NULL AND human_acknowledged_at IS NULL
             FROM notification_delivery_confirmations WHERE delivery_id=$1",
        )
        .bind(id)
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert!(unconfirmed);
        let journal = log.lock().unwrap();
        assert_eq!(journal.attempts.len(), 4);
        assert!(journal.accepted.is_empty());
        assert!(journal.attempts.iter().all(|a| a.delivery == id));
        assert_eq!(
            journal.attempts.iter().map(|a| a.token).collect::<BTreeSet<_>>().len(),
            4
        );
        eprintln!("F6 retryable HTTP=4 distinct_claims=4 logical=1 settled_attempts=4 terminal=failed");
        stop.send(()).unwrap();
    };
    timeout(WallDuration::from_secs(40), async {
        tokio::join!(serve(listener, db, log.clone(), done), run);
    })
    .await
    .expect("notification retry exercise did not complete");
    fixture.close().await;
}
