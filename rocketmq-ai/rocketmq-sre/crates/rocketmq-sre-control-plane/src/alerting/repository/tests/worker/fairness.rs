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

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout};

use super::*;

mod recovery;

struct InFlight {
    target: String,
    id: Uuid,
    accept: oneshot::Sender<()>,
}

async fn hold(
    State(tx): State<mpsc::Sender<InFlight>>,
    Path(target): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> StatusCode {
    let id = Uuid::parse_str(headers["x-rocketmq-sre-delivery"].to_str().unwrap()).unwrap();
    let payload: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(payload["delivery_id"], id.to_string());
    let (accept, released) = oneshot::channel();
    if tx.send(InFlight { target, id, accept }).await.is_ok() && released.await.is_ok() {
        StatusCode::NO_CONTENT
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn serve(listener: TcpListener, tx: mpsc::Sender<InFlight>, done: oneshot::Receiver<()>) {
    let app = axum::Router::new().route("/{target}", any(hold)).with_state(tx);
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = done.await;
        })
        .await
        .unwrap();
}

// All copies are independently due. Keep their logical keys distinct even
// though they share the fixture incident and notification target.
async fn backlog(db: &PostgresRepository, target: Option<&str>, copies: i32) -> u64 {
    sqlx::query(
        "INSERT INTO notification_outbox (id,target_id,tenant_id,cluster_id,incident_id,delivery_key,
             status,sanitized_summary,deep_link,attempt_count,next_attempt_at,created_at)
         SELECT gen_random_uuid(),o.target_id,o.tenant_id,o.cluster_id,o.incident_id,o.delivery_key || '-' || n,
                'pending',o.sanitized_summary,o.deep_link,0,now()-interval '1 hour',now()-interval '1 hour'
         FROM notification_outbox o JOIN notification_targets t ON t.id=o.target_id
         CROSS JOIN generate_series(1,$2::int) n WHERE $1::text IS NULL OR t.name=$1",
    )
    .bind(target)
    .bind(copies)
    .execute(&db.pool)
    .await
    .unwrap()
    .rows_affected()
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_fast_target_settles_before_the_first_slow_timeout() {
    let fixture = OutboxFixture::new().await;
    let db = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_, _, incident) =
        enqueue_targets(db, &listener, &[("slow", "signed_webhook"), ("fast", "signed_webhook")]).await;
    let oldest: Uuid = sqlx::query_scalar(
        "UPDATE notification_outbox o SET next_attempt_at=now()-interval '2 hours', created_at=now()-interval '2 hours'
         FROM notification_targets t WHERE t.id=o.target_id AND t.name='slow' RETURNING o.id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(backlog(db, Some("slow"), 15).await, 15);
    let worker = NotificationOutboxWorker::new(db.clone()).unwrap();
    let stopped = AtomicBool::new(false);
    let (tx, mut rx) = mpsc::channel::<InFlight>(17);
    let (stop, done) = oneshot::channel();
    let run = async {
        let started = Instant::now();
        let observe = async {
            let a = rx.recv().await.unwrap();
            let b = rx.recv().await.unwrap();
            let (slow, fast) = if a.target == "slow" { (a, b) } else { (b, a) };
            assert_eq!(slow.id, oldest);
            assert_eq!(fast.target, "fast");
            fast.accept.send(()).unwrap();
            // Observe the committed fast settlement while the first slow
            // request is still held open, then forbid any further admission.
            loop {
                let (fast_done, slow_live): (bool, bool) = sqlx::query_as(
                    "SELECT f.status='delivered', s.status='delivering' AND s.target_lease
                     FROM notification_outbox f, notification_outbox s WHERE f.id=$1 AND s.id=$2",
                )
                .bind(fast.id)
                .bind(slow.id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
                assert!(slow_live);
                if fast_done {
                    stopped.store(true, Ordering::Release);
                    return (slow, started.elapsed());
                }
                tokio::task::yield_now().await;
            }
        };
        // Keep the slow response sender alive until reqwest times out.
        let ((), (slow, fast_elapsed)) = tokio::join!(
            worker.run_until_stopped(deadline(), || stopped.load(Ordering::Acquire)),
            observe
        );
        let elapsed = started.elapsed();
        drop(slow);
        assert!(fast_elapsed < Duration::from_secs(8));
        assert!(elapsed >= Duration::from_secs(8));
        assert!(rx.try_recv().is_err());
        println!("first round: 16 slow + 1 fast, fast committed at {fast_elapsed:?}, slow timed out by {elapsed:?}");
        stop.send(()).unwrap();
    };
    timeout(Duration::from_secs(20), async {
        tokio::join!(serve(listener, tx, done), run);
    })
    .await
    .unwrap();
    assert_attempt(db, incident, "fast", "delivered", 1, None).await;
    assert_attempt(
        db,
        incident,
        "slow",
        "retry_scheduled",
        1,
        Some("transport_unavailable"),
    )
    .await;
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM notification_outbox WHERE status='pending' AND attempt_count=0 AND NOT target_lease",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(pending, 15);
    fixture.close().await;
}

// Attribute claims independently of socket arrival order. Each pool keeps the
// fixture's isolated search_path and labels its own PostgreSQL sessions.
async fn worker_pool(db: &PostgresRepository, name: &str) -> sqlx::PgPool {
    let options = db.pool.connect_options().as_ref().clone().application_name(name);
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(4)
        .connect_with(options)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_two_workers_hold_four_distinct_targets_each_and_drain_without_refilling() {
    let fixture = OutboxFixture::new().await;
    let db = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    for names in [["a", "b", "c", "d", "e"], ["f", "g", "h", "i", "j"]] {
        enqueue_targets(db, &listener, &names.map(|name| (name, "signed_webhook"))).await;
    }
    assert_eq!(backlog(db, None, 1).await, 10);
    // Log even claims that would be immediately released. Each row belongs
    // to this test schema and is written by the actual claim transaction.
    sqlx::raw_sql(
        "CREATE TABLE test_claims (delivery uuid, worker text);
         CREATE FUNCTION capture_claim() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
            INSERT INTO test_claims VALUES (NEW.id, current_setting('application_name'));
            RETURN NEW;
         END $$;
         CREATE TRIGGER track_claim AFTER UPDATE ON notification_outbox FOR EACH ROW
         WHEN (NEW.status='delivering' AND OLD.status<>'delivering') EXECUTE FUNCTION capture_claim();",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let first = format!("{}-1", fixture.schema);
    let second = format!("{}-2", fixture.schema);
    let pool_a = worker_pool(db, &first).await;
    let pool_b = worker_pool(db, &second).await;
    let worker_a = NotificationOutboxWorker::new(PostgresRepository::from_pool(pool_a.clone())).unwrap();
    let worker_b = NotificationOutboxWorker::new(PostgresRepository::from_pool(pool_b.clone())).unwrap();
    let stopped = AtomicBool::new(false);
    let (tx, mut rx) = mpsc::channel::<InFlight>(20);
    let (stop, done) = oneshot::channel();
    let (start_b, ready) = oneshot::channel();
    let run = async {
        let started = Instant::now();
        let observe = async {
            let mut held = Vec::new();
            for _ in 0..4 {
                held.push(rx.recv().await.unwrap());
            }
            start_b.send(()).unwrap();
            for _ in 0..4 {
                held.push(rx.recv().await.unwrap());
            }
            // Neither the outbox nor its target may remain locked across HTTP.
            let rows: Vec<(Uuid, String, String)> = sqlx::query_as(
                "SELECT o.id,t.name,c.worker FROM notification_outbox o
                 JOIN notification_targets t ON t.id=o.target_id JOIN test_claims c ON c.delivery=o.id
                 WHERE o.status='delivering' AND o.target_lease AND o.claim_token IS NOT NULL
                   AND t.last_served_at IS NOT NULL FOR UPDATE OF o,t NOWAIT",
            )
            .fetch_all(&db.pool)
            .await
            .unwrap();
            assert_eq!(rows.len(), 8);
            let targets: BTreeSet<_> = rows.iter().map(|(_, name, _)| name).collect();
            assert_eq!(targets.len(), 8);
            for request in &held {
                assert!(
                    rows.iter()
                        .any(|(id, name, _)| *id == request.id && *name == request.target)
                );
            }
            let peak_a = rows.iter().filter(|(_, _, name)| *name == first).count();
            let peak_b = rows.iter().filter(|(_, _, name)| *name == second).count();
            assert_eq!((peak_a, peak_b), (4, 4));
            let open: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE application_name IN ($1,$2) AND xact_start IS NOT NULL",
            )
            .bind(&first)
            .bind(&second)
            .fetch_one(&db.pool)
            .await
            .unwrap();
            assert_eq!(open, 0);
            stopped.store(true, Ordering::Release);
            for request in held {
                request.accept.send(()).unwrap();
            }
            println!("in-flight peaks: workers={peak_a},{peak_b} per target=1 open transactions={open}");
        };
        tokio::join!(
            worker_a.run_until_stopped(deadline(), || stopped.load(Ordering::Acquire)),
            async {
                ready.await.unwrap();
                worker_b
                    .run_until_stopped(deadline(), || stopped.load(Ordering::Acquire))
                    .await;
            },
            observe
        );
        assert!(rx.try_recv().is_err());
        println!("two workers drained in {:?} from round start", started.elapsed());
        stop.send(()).unwrap();
    };
    timeout(Duration::from_secs(20), async {
        tokio::join!(serve(listener, tx, done), run);
    })
    .await
    .unwrap();
    let final_counts: (i64, i64, i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM test_claims),
            count(*) FILTER (WHERE status='delivered' AND attempt_count=1),
            count(*) FILTER (WHERE status='pending' AND attempt_count=0),
            count(*) FILTER (WHERE claim_token IS NOT NULL OR target_lease),
            (SELECT count(*) FROM incident_timeline WHERE event_type='notification_delivery')
         FROM notification_outbox",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(final_counts, (8, 8, 12, 0, 8));
    pool_a.close().await;
    pool_b.close().await;
    fixture.close().await;
}
