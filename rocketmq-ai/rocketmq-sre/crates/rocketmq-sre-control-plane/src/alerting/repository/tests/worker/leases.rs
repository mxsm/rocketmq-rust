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

use tokio::net::TcpListener;

use super::*;

async fn pending_copy(tx: &mut Transaction<'_, Postgres>, original: Uuid) -> Uuid {
    sqlx::query_scalar(
        "INSERT INTO notification_outbox (id, target_id, tenant_id, cluster_id, incident_id, delivery_key,
                                          status, sanitized_summary, deep_link, created_at)
         SELECT gen_random_uuid(), target_id, tenant_id, cluster_id, incident_id, delivery_key || ':copy',
                'pending', sanitized_summary, deep_link, NOW() - INTERVAL '8 hours'
         FROM notification_outbox WHERE id=$1 RETURNING id",
    )
    .bind(original)
    .fetch_one(&mut **tx)
    .await
    .unwrap()
}

async fn delivery(repo: &PostgresRepository, name: &str) -> Uuid {
    sqlx::query_scalar(
        "SELECT o.id FROM notification_outbox o JOIN notification_targets t ON t.id=o.target_id WHERE t.name=$1",
    )
    .bind(name)
    .fetch_one(&repo.pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_fairness_rotates_due_targets_and_prefers_the_earliest_due_delivery() {
    let fixture = OutboxFixture::new().await;
    let repo = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(
        repo,
        &listener,
        &[("slow", "signed_webhook"), ("peer", "signed_webhook")],
    )
    .await;
    enqueue_targets(repo, &listener, &[("another-tenant", "signed_webhook")]).await;
    let slow = delivery(repo, "slow").await;
    let peer = delivery(repo, "peer").await;
    let other = delivery(repo, "another-tenant").await;

    // The oldest row was rescheduled. Its younger sibling has been due longer.
    sqlx::query(
        "UPDATE notification_outbox SET status='retry_scheduled', created_at=NOW()-INTERVAL '1 day',
         next_attempt_at=NOW()-CASE id WHEN $1 THEN INTERVAL '3 hours' WHEN $2 THEN INTERVAL '2 hours'
                                      ELSE INTERVAL '1 hour' END",
    )
    .bind(slow)
    .bind(peer)
    .execute(&repo.pool)
    .await
    .unwrap();
    let mut tx = repo.pool.begin().await.unwrap();
    let first = pending_copy(&mut tx, slow).await;
    tx.commit().await.unwrap();

    for expected in [first, peer, other, slow, peer, other, slow, peer, other] {
        let claim = repo.claim_notification(|| true).await.unwrap().unwrap();
        assert_eq!(claim.delivery_id.as_uuid(), expected);
        let result = if expected == first {
            Ok(reqwest::StatusCode::NO_CONTENT)
        } else {
            Err(NotificationDeliveryFailure::TransportUnknown("transport_unavailable"))
        };
        repo.finish_notification(&claim, result).await.unwrap();
        // Keep every retry due, with the slow target always first by deadline.
        sqlx::query(
            "UPDATE notification_outbox SET next_attempt_at=NOW()-CASE id
                WHEN $1 THEN INTERVAL '3 hours' WHEN $2 THEN INTERVAL '2 hours' ELSE INTERVAL '1 hour' END
             WHERE status='retry_scheduled'",
        )
        .bind(slow)
        .bind(peer)
        .execute(&repo.pool)
        .await
        .unwrap();
        // Separate service times deterministically, even on a coarse system clock.
        sqlx::query("UPDATE notification_targets SET last_served_at=last_served_at-INTERVAL '1 minute'")
            .execute(&repo.pool)
            .await
            .unwrap();
    }
    fixture.close().await;
}

async fn assert_fenced(repo: &PostgresRepository, stale: &NotificationClaim) {
    let state = || {
        sqlx::query_as::<_, (String, String, i64)>(
            "SELECT o.xmin::text, t.xmin::text,
                    (SELECT count(*) FROM incident_timeline WHERE event_type='notification_delivery')
             FROM notification_outbox o JOIN notification_targets t ON o.target_id=t.id WHERE o.id=$1",
        )
        .bind(stale.delivery_id.as_uuid())
        .fetch_one(&repo.pool)
    };
    let before = state().await.unwrap();
    assert_eq!(before.2, 0);
    assert!(!repo.release_notification(stale).await.unwrap());
    repo.finish_notification(stale, Ok(reqwest::StatusCode::NO_CONTENT))
        .await
        .unwrap();
    assert_eq!(state().await.unwrap(), before);
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_expired_and_replaced_tokens_cannot_settle_or_release() {
    let fixture = OutboxFixture::new().await;
    let repo = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let (_, _, incident) = enqueue_targets(repo, &listener, &[("recover", "signed_webhook")]).await;
    let old = repo.claim_notification(|| true).await.unwrap().unwrap();
    sqlx::query("UPDATE notification_outbox SET claimed_at=NOW()-INTERVAL '3 minutes'")
        .execute(&repo.pool)
        .await
        .unwrap();
    assert_fenced(repo, &old).await;
    let next = repo.claim_notification(|| true).await.unwrap().unwrap();
    assert_eq!(next.delivery_id, old.delivery_id);
    assert_ne!(next.claim_token, old.claim_token);
    assert_eq!(next.attempt_count, 0);
    assert_fenced(repo, &old).await;
    assert!(repo.claim_notification(|| true).await.unwrap().is_none());
    repo.finish_notification(&next, Ok(reqwest::StatusCode::NO_CONTENT))
        .await
        .unwrap();
    assert_attempt(repo, incident, "recover", "delivered", 1, None).await;
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_legacy_in_flight_rows_block_new_target_leases_until_recovered() {
    let fixture = OutboxFixture::migrated_through(Some(79)).await;
    let repo = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(repo, &listener, &[("legacy", "signed_webhook")]).await;
    let original = delivery(repo, "legacy").await;
    let mut tx = repo.pool.begin().await.unwrap();
    let undated = pending_copy(&mut tx, original).await;
    let sibling = pending_copy(&mut tx, undated).await;
    // Older workers could have two claims on one target. One may predate
    // the claimed_at column entirely. Do not replay either on upgrade.
    let old_token = Uuid::new_v4();
    sqlx::query(
        "UPDATE notification_outbox SET status='delivering',
         claim_token=CASE WHEN id=$1 THEN $2::uuid END,
         claimed_at=CASE WHEN id=$1 THEN NOW()-INTERVAL '1 minute' END WHERE id<>$3",
    )
    .bind(original)
    .bind(old_token)
    .bind(sibling)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    sqlx::migrate!("../../migrations").run_to(80, &repo.pool).await.unwrap();
    let preserved: bool = sqlx::query_scalar(
        "SELECT count(*) = 2 AND bool_and(NOT target_lease AND claimed_at IS NOT NULL)
           AND count(*) FILTER (WHERE claim_token=$1) = 1
         FROM notification_outbox WHERE status='delivering'",
    )
    .bind(old_token)
    .fetch_one(&repo.pool)
    .await
    .unwrap();
    assert!(preserved);
    for id in [original, undated] {
        assert!(repo.claim_notification(|| true).await.unwrap().is_none());
        sqlx::query("UPDATE notification_outbox SET claimed_at=NOW()-INTERVAL '3 minutes' WHERE id=$1")
            .bind(id)
            .execute(&repo.pool)
            .await
            .unwrap();
    }
    let active = repo.claim_notification(|| true).await.unwrap().unwrap();
    assert_eq!(active.delivery_id.as_uuid(), sibling);
    assert!(repo.claim_notification(|| true).await.unwrap().is_none());
    // Even a writer bypassing the scheduler cannot acquire a second marked lease.
    let err = sqlx::query(
        "UPDATE notification_outbox SET status='delivering', target_lease=true,
         claimed_at=NOW(), claim_token=gen_random_uuid() WHERE id=$1",
    )
    .bind(original)
    .execute(&repo.pool)
    .await
    .unwrap_err();
    assert_eq!(
        err.as_database_error().unwrap().constraint(),
        Some("notification_outbox_target_lease_uq")
    );
    repo.finish_notification(&active, Ok(reqwest::StatusCode::NO_CONTENT))
        .await
        .unwrap();
    let mut recovered_ids = BTreeSet::new();
    for _ in 0..2 {
        let recovered = repo.claim_notification(|| true).await.unwrap().unwrap();
        recovered_ids.insert(recovered.delivery_id.as_uuid());
        assert_eq!(recovered.attempt_count, 0);
        repo.finish_notification(&recovered, Ok(reqwest::StatusCode::NO_CONTENT))
            .await
            .unwrap();
    }
    assert_eq!(recovered_ids, BTreeSet::from([original, undated]));
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_new_intent_becomes_claimable_only_after_commit() {
    let fixture = OutboxFixture::new().await;
    let repo = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(repo, &listener, &[("commit", "signed_webhook")]).await;
    let seed = repo.claim_notification(|| true).await.unwrap().unwrap();
    repo.finish_notification(&seed, Ok(reqwest::StatusCode::NO_CONTENT))
        .await
        .unwrap();
    let mut writer = repo.pool.begin().await.unwrap();
    let intent = pending_copy(&mut writer, seed.delivery_id.as_uuid()).await;
    let invisible = tokio::time::timeout(std::time::Duration::from_secs(5), repo.claim_notification(|| true))
        .await
        .expect("a claim must not wait for an uncommitted intent")
        .unwrap();
    assert!(invisible.is_none());
    writer.commit().await.unwrap();
    let claim = repo.claim_notification(|| true).await.unwrap().unwrap();
    assert_eq!(claim.delivery_id.as_uuid(), intent);
    assert!(repo.release_notification(&claim).await.unwrap());
    fixture.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and ROCKETMQ_SRE_TEST_NOTIFICATION_SECRET"]
async fn postgres_notification_concurrent_claims_skip_locked_heads_without_overtaking() {
    let fixture = OutboxFixture::new().await;
    let repo = &fixture.repository;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    enqueue_targets(repo, &listener, &[("contended", "signed_webhook")]).await;
    let original = delivery(repo, "contended").await;
    let mut tx = repo.pool.begin().await.unwrap();
    let head = pending_copy(&mut tx, original).await;
    tx.commit().await.unwrap();

    let mut lock = repo.pool.begin().await.unwrap();
    sqlx::query("SELECT id FROM notification_outbox WHERE id=$1 FOR UPDATE")
        .bind(head)
        .fetch_one(&mut *lock)
        .await
        .unwrap();
    let skipped = tokio::time::timeout(std::time::Duration::from_secs(3), repo.claim_notification(|| true))
        .await
        .expect("the locked head must be skipped")
        .unwrap();
    assert!(skipped.is_none());
    lock.rollback().await.unwrap();

    for _ in 0..10 {
        let (a, b) = tokio::join!(repo.claim_notification(|| true), repo.claim_notification(|| true));
        let winners: Vec<_> = [a.unwrap(), b.unwrap()].into_iter().flatten().collect();
        assert_eq!(winners.len(), 1);
        assert_eq!(winners[0].delivery_id.as_uuid(), head);
        assert!(repo.release_notification(&winners[0]).await.unwrap());
    }
    fixture.close().await;
}
