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

use sqlx::postgres::PgPoolOptions;

use super::*;
use crate::alerting::service::occurrence::shadow::record;
use crate::workflow::WorkflowEventBus;

mod atomic;

struct Fixture {
    admin: sqlx::PgPool,
    db: PostgresRepository,
    schema: String,
    auth: AuthContext,
    cluster: ClusterId,
}

impl Fixture {
    async fn new(version: i64) -> Self {
        let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").expect("explicit isolated PostgreSQL required");
        let admin = PgPoolOptions::new().max_connections(1).connect(&url).await.unwrap();
        // Never rewind a shared migration ledger. Each upgrade starts in a fresh schema.
        let schema = format!("alert_upgrade_{}", Uuid::new_v4().simple());
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE SCHEMA {schema}")))
            .execute(&admin)
            .await
            .unwrap();
        let options = admin
            .connect_options()
            .as_ref()
            .clone()
            .options([("search_path", &schema)]);
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect_with(options)
            .await
            .unwrap();
        sqlx::migrate!("../../migrations").run_to(version, &pool).await.unwrap();

        let event = normalized(&webhook(0, None), 0);
        let cluster = event.cluster_id;
        let auth = AuthContext {
            tenant_id: event.tenant_id,
            subject: "fixture".into(),
            clusters: [cluster].into(),
            roles: ["operator".to_owned()].into(),
        };
        sqlx::query(
            "INSERT INTO clusters (id, tenant_id, external_cluster_key, environment, region, rocketmq_version,
                  deployment_mode, owner_name, requested_access_profile, effective_access_profile, onboarding_state)
             VALUES ($1, $2, 'upgrade', 'test', 'local', 'test', 'test', 'fixture',
                     'read_only', 'read_only', 'ready_read_only')",
        )
        .bind(cluster.as_uuid())
        .bind(auth.tenant_id.to_string())
        .execute(&pool)
        .await
        .unwrap();
        // A real target makes a spurious backfill delivery observable. No worker runs in this fixture.
        sqlx::query(
            "INSERT INTO notification_targets (id, tenant_id, cluster_id, name, channel, endpoint, created_at, updated_at)
             VALUES (gen_random_uuid(), $1, $2, 'fixture', 'email', 'fixture@example.invalid', now(), now())",
        )
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .execute(&pool)
        .await
        .unwrap();
        Self {
            admin,
            db: PostgresRepository::from_pool(pool),
            schema,
            auth,
            cluster,
        }
    }

    async fn enable(&self) {
        sqlx::query(
            "INSERT INTO alert_shadow_generations (tenant_id, cluster_id, source, generation, ordering_mode, enabled)
             VALUES ($1, $2, 'alertmanager', 1, 'event_time', true)",
        )
        .bind(self.auth.tenant_id.as_uuid())
        .bind(self.cluster.as_uuid())
        .execute(&self.db.pool)
        .await
        .unwrap();
    }

    async fn backfill(&self) -> i64 {
        sqlx::query_scalar("SELECT backfill_alert_shadow_legacy()")
            .fetch_one(&self.db.pool)
            .await
            .unwrap()
    }

    async fn effects(&self) -> (i64, i64, i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT count(*) FROM sre_incidents), (SELECT count(*) FROM incident_alerts),
                    (SELECT count(*) FROM incident_timeline WHERE event_type = 'alert'),
                    (SELECT count(*) FROM notification_outbox)",
        )
        .fetch_one(&self.db.pool)
        .await
        .unwrap()
    }

    async fn close(self) {
        // Each cascade locks the full migrated schema. Keep the tests concurrent
        // without exhausting PostgreSQL's shared lock table during teardown.
        static DROP_SCHEMA: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

        self.db.pool.close().await;
        {
            let _guard = DROP_SCHEMA.lock().await;
            sqlx::query(sqlx::AssertSqlSafe(format!("DROP SCHEMA {} CASCADE", self.schema)))
                .execute(&self.admin)
                .await
                .unwrap();
        }
        self.admin.close().await;
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_migration_keeps_legacy_ids_without_guessing_cycles_or_replaying_side_effects() {
    let f = Fixture::new(78).await;
    let input = webhook(0, None);
    let firing = normalized(&input, 1);
    let resolved = normalized(&webhook(0, Some(5)), 6);
    let id = f.db.store_alert(&firing).await.unwrap();
    assert_eq!(f.db.store_alert(&resolved).await.unwrap(), id);
    let pool = &f.db.pool;
    let before: Vec<i64> = sqlx::query_scalar("SELECT sequence_id FROM alert_occurrences ORDER BY sequence_id")
        .fetch_all(pool)
        .await
        .unwrap();
    assert_eq!(before.len(), 2);
    sqlx::migrate!("../../migrations").run_to(79, pool).await.unwrap();
    assert_eq!(f.backfill().await, 0, "the migration already imported both occurrences");
    let copied: Vec<i64> = sqlx::query_scalar(
        "SELECT h.legacy_sequence_id FROM alert_shadow_legacy h
         JOIN alert_occurrences o ON o.sequence_id = h.legacy_sequence_id AND o.alert_id = h.legacy_alert_id
         WHERE h.legacy_alert_id = $1 AND h.tenant_id = $2 AND h.cluster_id = $3 AND h.source = 'alertmanager'
           AND h.source_event_id = $4 AND h.cycle_start IS NULL AND h.ordering_mode = 'unknown'
           AND h.processing_state = 'unverified' AND h.occurred_at = o.occurred_at ORDER BY h.legacy_sequence_id",
    )
    .bind(id)
    .bind(f.auth.tenant_id.as_uuid())
    .bind(f.cluster.as_uuid())
    .bind(&firing.source_event_id)
    .fetch_all(pool)
    .await
    .unwrap();
    assert_eq!(copied, before);
    // During a rolling upgrade a legacy writer can still append and retry.
    assert_eq!(f.db.store_alert(&resolved).await.unwrap(), id);
    let mut extra = webhook(10, None);
    extra.alerts[0].fingerprint = "another".into();
    let other = f.db.store_alert(&normalized(&extra, 11)).await.unwrap();
    assert_ne!(id, other);
    assert_eq!(f.backfill().await, 1);
    assert_eq!(f.backfill().await, 0);
    let old: (i32, i64, String) =
        sqlx::query_as("SELECT occurrence_count, last_sequence, status FROM alert_events WHERE id = $1")
            .bind(id)
            .fetch_one(pool)
            .await
            .unwrap();
    assert_eq!(old, (2, i64::try_from(firing.sequence).unwrap(), "firing".to_owned()));
    let history: (i64, i64, i64) = sqlx::query_as(
        "SELECT total, (SELECT count(*) FROM alert_shadow_streams), (SELECT count(*) FROM alert_shadow_details)
         FROM alert_shadow_differences WHERE generation IS NULL AND reason = 'unknown_history'",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(history, (3, 0, 0));
    assert_eq!(f.effects().await, (0, 0, 0, 0));

    // A verified replay resolves the unknown in the projection only. Keep the
    // original unverified provenance and never replay business side effects.
    f.enable().await;
    record(&f.db, &firing, id, None, Some((&input, &input.alerts[0])))
        .await
        .unwrap();
    assert_eq!(f.backfill().await, 0);
    let after: (i64, i64, i64) = sqlx::query_as(
        "SELECT total,
                (SELECT count(*) FROM alert_shadow_legacy WHERE processing_state = 'unverified'
                   AND cycle_start IS NULL AND ordering_mode = 'unknown'),
                (SELECT count(*) FROM alert_shadow_details WHERE legacy_sequence_id = $1 AND legacy_alert_id = $2)
         FROM alert_shadow_differences WHERE generation IS NULL AND reason = 'unknown_history'",
    )
    .bind(before[0])
    .bind(id)
    .fetch_one(pool)
    .await
    .unwrap();
    assert_eq!(after, (2, 3, 1));
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_service_opt_in_shares_legacy_receipts_without_duplicate_correlation_or_notification() {
    let f = Fixture::new(82).await;
    let pool = &f.db.pool;
    let workflow = WorkflowService::new(f.db.clone(), WorkflowEventBus::new(16));
    let service = AlertingService::new(f.db.clone(), workflow).unwrap();
    let mut disabled = webhook(0, None);
    disabled.alerts[0].fingerprint = "disabled".into();
    let initial = service
        .ingest_alertmanager(&f.auth, &disabled, CorrelationId::new())
        .await
        .unwrap();
    assert!(initial[0].created);
    let streams: i64 = sqlx::query_scalar("SELECT count(*) FROM alert_shadow_streams")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(streams, 0);
    assert_eq!(f.effects().await, (1, 1, 1, 1));

    f.enable().await;
    let active = webhook(1440, None);
    let first = service
        .ingest_alertmanager(&f.auth, &active, CorrelationId::new())
        .await
        .unwrap();
    let retry = service
        .ingest_alertmanager(&f.auth, &active, CorrelationId::new())
        .await
        .unwrap();
    assert!(first[0].created && !retry[0].created);
    assert_eq!(first[0].alert_ids, retry[0].alert_ids);
    assert_eq!(first[0].incident_id, retry[0].incident_id);
    assert_eq!(retry[0].occurrence_count, 1);
    let linked: Vec<(Uuid, Uuid, i64, i64)> = sqlx::query_as(
        "SELECT a.id, d.incident_id, s.occurrence_count, d.ordering_id FROM alert_shadow_streams s
         JOIN alert_shadow_details d ON d.stream_id = s.id AND d.id = s.head_id
         JOIN alert_events a ON a.id = d.legacy_alert_id AND a.tenant_id = s.tenant_id AND a.cluster_id = s.cluster_id
         JOIN alert_occurrences o ON o.sequence_id = d.legacy_sequence_id AND o.alert_id = a.id
         WHERE s.generation = 1 AND s.source = 'alertmanager' AND d.cycle_start = $1
           AND d.processing_state = 'advanced' AND d.correlation_result = 'linked' AND d.status = 'firing'",
    )
    .bind(at(1440))
    .fetch_all(pool)
    .await
    .unwrap();
    let sequence = i64::try_from(normalized(&active, 1441).sequence).unwrap();
    assert_eq!(
        linked,
        [(
            first[0].alert_ids[0].as_uuid(),
            first[0].incident_id.as_uuid(),
            1,
            sequence
        )]
    );
    let before = f.effects().await;
    assert_eq!(before, (2, 2, 2, 2));
    assert_eq!(f.backfill().await, 1, "only the disabled occurrence has no detail");
    assert_eq!(f.backfill().await, 0);
    assert_eq!(f.effects().await, before);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_generation_lock_does_not_block_legacy_batch_or_disable_future_capture() {
    let f = Fixture::new(82).await;
    f.enable().await;
    let workflow = WorkflowService::new(f.db.clone(), WorkflowEventBus::new(16));
    let service = AlertingService::new(f.db.clone(), workflow).unwrap();
    let mut batch = webhook(0, None);
    for n in 1..12 {
        let mut next = webhook(n * 30, None);
        next.alerts[0].fingerprint = format!("blocked-{n}");
        batch.alerts.extend(next.alerts);
    }
    // One connection holds the lock until ingestion returns, leaving the
    // other for production writes. The timeout only guards against deadlock.
    let mut blocker = f.db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE alert_shadow_generations IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        service.ingest_alertmanager(&f.auth, &batch, CorrelationId::new()),
    )
    .await;
    blocker.rollback().await.unwrap();
    let receipts = result
        .expect("legacy ingestion waited for shadow configuration")
        .unwrap();
    assert_eq!(receipts.len(), batch.alerts.len());
    assert!(receipts.iter().all(|row| row.created));
    assert_eq!(f.effects().await, (12, 12, 12, 12));
    let empty: (i64, i64, i64) = sqlx::query_as(
        "SELECT (SELECT count(*) FROM alert_shadow_streams), (SELECT count(*) FROM alert_shadow_details),
                (SELECT count(*) FROM alert_shadow_reviews)",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(empty, (0, 0, 0));

    let mut next = webhook(1440, None);
    next.alerts[0].fingerprint = "unblocked".into();
    let captured = service
        .ingest_alertmanager(&f.auth, &next, CorrelationId::new())
        .await
        .unwrap();
    let links: Vec<Uuid> = sqlx::query_scalar("SELECT legacy_alert_id FROM alert_shadow_details")
        .fetch_all(&f.db.pool)
        .await
        .unwrap();
    assert_eq!(links, [captured[0].alert_ids[0].as_uuid()]);
    assert_eq!(f.effects().await, (13, 13, 13, 13));
    f.close().await;
}
