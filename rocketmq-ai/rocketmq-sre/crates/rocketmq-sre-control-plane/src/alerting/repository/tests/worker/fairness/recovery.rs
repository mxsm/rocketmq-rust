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

//! F6: stop a stalled round while both independent workers share the queue.
//! The adjacent timeout test covers the complete eight-second HTTP timeout.

use super::*;

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_recovery_stalled_round_releases_fast_target_and_restarts_after_expiry() {
    let fixture = OutboxFixture::new().await;
    let db = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(db, &listener, &[("slow", "signed_webhook"), ("fast", "signed_webhook")]).await;
    let oldest: Uuid = sqlx::query_scalar(
        "UPDATE notification_outbox o SET created_at=NOW()-INTERVAL '2 hours',next_attempt_at=NOW()-INTERVAL '2 hours'
         FROM notification_targets t WHERE t.id=o.target_id AND t.name='slow' RETURNING o.id",
    )
    .fetch_one(&db.pool)
    .await
    .unwrap();
    assert_eq!(backlog(db, Some("slow"), 15).await, 15);
    let one = worker_pool(db, "f6-recovery-one").await;
    let two = worker_pool(db, "f6-recovery-two").await;
    let first = NotificationOutboxWorker::new(PostgresRepository::from_pool(one.clone())).unwrap();
    let second = NotificationOutboxWorker::new(PostgresRepository::from_pool(two.clone())).unwrap();
    let (tx, mut rx) = mpsc::channel::<InFlight>(17);
    let (stop, done) = oneshot::channel();
    let run = async {
        let start = Instant::now();
        let observe = async {
            let a = rx.recv().await.unwrap();
            let b = rx.recv().await.unwrap();
            let (slow, fast) = if a.target == "slow" { (a, b) } else { (b, a) };
            assert_eq!(slow.id, oldest);
            assert_eq!(fast.target, "fast");
            let leases:Vec<i64>=sqlx::query_scalar(
                "SELECT count(*) FROM notification_outbox WHERE target_lease AND status='delivering' GROUP BY target_id",
            ).fetch_all(&db.pool).await.unwrap();
            assert_eq!(leases, [1, 1]);
            fast.accept.send(()).unwrap();
            loop {
                let settled: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT FROM notification_attempt_observations
                       WHERE delivery_id=$1 AND transport_status='receiver_accepted' AND http_status=204)",
                )
                .bind(fast.id)
                .fetch_one(&db.pool)
                .await
                .unwrap();
                if settled {
                    break;
                }
                tokio::task::yield_now().await;
            }
            (slow, start.elapsed())
        };
        // Abort the round only after the fast settlement is durable. The
        // first slow request is still held at the remote boundary.
        let (slow, fast_elapsed) = tokio::select! {
            seen = observe => seen,
            () = async {
                tokio::join!(first.run_due(deadline()), second.run_due(deadline()));
            } => {
                panic!("both workers ended before the held request was cancelled")
            }
        };
        assert!(fast_elapsed < Duration::from_secs(8));
        drop(slow);
        let counts = || {
            sqlx::query_as::<_, (i64, i64, i64)>(
                "SELECT count(*) FILTER(WHERE status='pending'),
                        count(*) FILTER(WHERE status='delivering' AND target_lease),
                        count(*) FILTER(WHERE status='delivered' AND attempt_count=1)
                 FROM notification_outbox",
            )
            .fetch_one(&db.pool)
        };
        assert_eq!(counts().await.unwrap(), (15, 1, 1));
        // Simulate a missed deadline, then a fresh tick before lease expiry.
        let end = start + NotificationOutboxWorker::ROUND_TIMEOUT;
        first.run_with_clock(end, || end).await;
        second.run_with_clock(end + Duration::from_secs(11), || end).await;
        assert!(rx.try_recv().is_err());
        assert_eq!(counts().await.unwrap(), (15, 1, 1));
        let mut tx = db.pool.begin().await.unwrap();
        assert_eq!(
            sqlx::query(
                "UPDATE notification_outbox SET claimed_at=NOW()-INTERVAL '3 minutes'
             WHERE id=$1 AND status='delivering' AND target_lease",
            )
            .bind(oldest)
            .execute(&mut *tx)
            .await
            .unwrap()
            .rows_affected(),
            1
        );
        tx.commit().await.unwrap();

        let responses = async {
            let mut deliveries = BTreeSet::new();
            for _ in 0..16 {
                let retry = rx.recv().await.unwrap();
                assert_eq!(retry.target, "slow");
                assert!(deliveries.insert(retry.id));
                retry.accept.send(()).unwrap();
            }
            assert!(deliveries.contains(&oldest));
        };
        tokio::join!(first.run_due(deadline()), second.run_due(deadline()), responses);
        assert_eq!(counts().await.unwrap(), (0, 0, 17));
        let accepted: (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*),count(DISTINCT delivery_id),count(event_id)
             FROM notification_attempt_observations WHERE transport_status='receiver_accepted' AND attempt_count=1",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap();
        assert_eq!(accepted, (17, 17, 17));
        assert!(rx.try_recv().is_err());
        eprintln!(
            "F6 fast={fast_elapsed:?} active_per_target=1 interrupted_pending=15 recovered=17 logical=17 HTTP=18"
        );
        stop.send(()).unwrap();
    };
    timeout(Duration::from_secs(40), async {
        tokio::join!(serve(listener, tx, done), run);
    })
    .await
    .expect("stalled round did not recover");
    one.close().await;
    two.close().await;
    fixture.close().await;
}
