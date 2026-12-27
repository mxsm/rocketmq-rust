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

use std::sync::Arc;

use sqlx::postgres::PgPoolOptions;
use tokio::sync::Barrier;
use tokio::task::JoinSet;

use super::*;
use crate::alerting::service::occurrence::shadow::record;

struct Fixture {
    repo: PostgresRepository,
    auth: AuthContext,
    cluster: ClusterId,
}

impl Fixture {
    async fn new(mode: &str) -> Self {
        let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
        let repo = PostgresRepository::connect(&url, 4).await.unwrap();
        let tenant = TenantId::new();
        let cluster = ClusterId::new();
        sqlx::query(
            "INSERT INTO clusters (
                id, tenant_id, external_cluster_key, environment, region,
                rocketmq_version, deployment_mode, owner_name,
                requested_access_profile, effective_access_profile, onboarding_state
             ) VALUES ($1, $2, $3, 'test', 'local', 'test', 'test', 'shadow-test',
                       'read_only', 'read_only', 'ready_read_only')",
        )
        .bind(cluster.as_uuid())
        .bind(tenant.to_string())
        .bind(format!("shadow-{cluster}"))
        .execute(&repo.pool)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO alert_shadow_generations
                (tenant_id, cluster_id, source, generation, ordering_mode, enabled)
             VALUES ($1, $2, 'alertmanager', 1, $3, true)",
        )
        .bind(tenant.as_uuid())
        .bind(cluster.as_uuid())
        .bind(mode)
        .execute(&repo.pool)
        .await
        .unwrap();
        let auth = AuthContext {
            tenant_id: tenant,
            clusters: [cluster].into(),
            subject: "shadow-test".into(),
            roles: Default::default(),
        };
        Self { repo, auth, cluster }
    }

    fn input(&self, start: i64, end: Option<i64>) -> AlertmanagerWebhook {
        let mut input = webhook(start, end);
        input.cluster_id = self.cluster;
        input
    }

    fn event(&self, input: &AlertmanagerWebhook, received: i64) -> AlertEvent {
        normalize_alertmanager(&self.auth, input, &input.alerts[0], at(received)).unwrap()
    }

    async fn write(&self, input: &AlertmanagerWebhook, received: i64) -> Uuid {
        let event = self.event(input, received);
        let legacy_id = self.repo.store_alert(&event).await.unwrap();
        record(&self.repo, &event, legacy_id, None, Some((input, &input.alerts[0])))
            .await
            .unwrap();
        self.assert_isolated().await;
        legacy_id
    }

    async fn assert_isolated(&self) {
        let counts: (i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM sre_incidents WHERE cluster_id = $1),
                    (SELECT count(*) FROM incident_alerts WHERE cluster_id = $1),
                    (SELECT count(*) FROM incident_timeline WHERE cluster_id = $1),
                    (SELECT count(*) FROM notification_outbox WHERE cluster_id = $1)",
        )
        .bind(self.cluster.as_uuid())
        .fetch_one(&self.repo.pool)
        .await
        .unwrap();
        assert_eq!(counts, (0, 0, 0, 0));
    }

    async fn head(&self, count: i64, start: i64, status: &str) -> (i64, String) {
        let (total, actual, cycle, state, id, outcome): (i64, i64, DateTime<Utc>, String, i64, String) =
            sqlx::query_as(
                "SELECT s.occurrence_count::bigint,
                        (SELECT count(*) FROM alert_shadow_details WHERE stream_id = s.id),
                        d.cycle_start, d.status, d.ordering_id, d.correlation_result
                 FROM alert_shadow_streams s JOIN alert_shadow_details d ON d.id = s.head_id AND d.stream_id = s.id
                 WHERE s.cluster_id = $1 AND d.processing_state = 'advanced'",
            )
            .bind(self.cluster.as_uuid())
            .fetch_one(&self.repo.pool)
            .await
            .unwrap();
        assert_eq!(
            (total, actual, cycle, state.as_str()),
            (count, count, at(start), status)
        );
        (id, outcome)
    }

    async fn difference(&self, reason: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT coalesce(sum(total), 0)::bigint FROM alert_shadow_differences
             WHERE tenant_id = $1 AND cluster_id = $2 AND source = 'alertmanager' AND reason = $3",
        )
        .bind(self.auth.tenant_id.as_uuid())
        .bind(self.cluster.as_uuid())
        .bind(reason)
        .fetch_one(&self.repo.pool)
        .await
        .unwrap()
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_event_time_converges_across_replays_and_later_cycles() {
    const FIRING: i64 = 7_606_981_514_402_215_883;
    const RESOLVED: i64 = 6_719_037_203_356_261_147;
    for recovery_first in [false, true] {
        let fixture = Fixture::new("event_time").await;
        let a = fixture.input(0, None);
        let b = fixture.input(0, Some(5));
        assert_eq!(normalized(&a, 6).sequence, FIRING as u64);
        assert_eq!(normalized(&b, 6).sequence, RESOLVED as u64);
        let (first, second) = if recovery_first { (&b, &a) } else { (&a, &b) };
        let legacy = fixture.write(first, 6).await;
        if recovery_first {
            assert_eq!(fixture.head(1, 0, "resolved").await, (RESOLVED, "unmatched".into()));
        } else {
            assert_eq!(fixture.head(1, 0, "firing").await.0, FIRING);
        }
        assert_eq!(legacy, fixture.write(second, 7).await);
        let resolved = fixture.head(2, 0, "resolved").await;
        assert_eq!(resolved.0, RESOLVED);
        let old: (String, i64, i32) =
            sqlx::query_as("SELECT status, last_sequence, occurrence_count FROM alert_events WHERE id = $1")
                .bind(legacy)
                .fetch_one(&fixture.repo.pool)
                .await
                .unwrap();
        assert_eq!(old, ("firing".into(), FIRING, 2));
        let differences = fixture.difference("status_mismatch").await;
        assert!(differences > 0);
        fixture.write(&a, 8).await;
        fixture.write(&b, 9).await;
        assert_eq!(fixture.head(2, 0, "resolved").await, resolved);
        assert_eq!(fixture.difference("status_mismatch").await, differences);

        fixture.write(&fixture.input(10, None), 11).await;
        fixture.head(3, 10, "firing").await;
        fixture.write(&fixture.input(10, Some(15)), 16).await;
        fixture.head(4, 10, "resolved").await;
        fixture.write(&fixture.input(20, None), 21).await;
        let head = fixture.head(5, 20, "firing").await;
        fixture.write(&fixture.input(0, Some(25)), 26).await;
        assert_eq!(fixture.head(6, 20, "firing").await, head);
        let historical: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM alert_shadow_details WHERE legacy_alert_id = $1
             AND processing_state = 'historical' AND correlation_result = 'historical'",
        )
        .bind(legacy)
        .fetch_one(&fixture.repo.pool)
        .await
        .unwrap();
        assert_eq!(historical, if recovery_first { 2 } else { 1 });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_concurrent_first_writers_share_a_single_detail() {
    let fixture = Fixture::new("event_time").await;
    let barrier = Arc::new(Barrier::new(2));
    let mut writers = JoinSet::new();
    for received in [1, 2] {
        let input = fixture.input(0, None);
        let event = fixture.event(&input, received);
        let barrier = Arc::clone(&barrier);
        let options = fixture.repo.pool.connect_options().as_ref().clone();
        writers.spawn(async move {
            // Keep independent PostgreSQL sessions even if both tasks become ready together.
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .connect_with(options)
                .await
                .unwrap();
            let repo = PostgresRepository::from_pool(pool);
            // Also race creation of the legacy aggregate: its deterministic
            // primary key and scoped uniqueness constraint can both conflict.
            barrier.wait().await;
            let legacy = repo.store_alert(&event).await.unwrap();
            barrier.wait().await;
            record(&repo, &event, legacy, None, Some((&input, &input.alerts[0])))
                .await
                .unwrap();
            legacy
        });
    }
    let first = writers.join_next().await.unwrap().unwrap();
    assert_eq!(writers.join_next().await.unwrap().unwrap(), first);
    let legacy: (i32, i64) = sqlx::query_as(
        "SELECT occurrence_count, (SELECT count(*) FROM alert_occurrences WHERE alert_id = $1)
         FROM alert_events WHERE id = $1",
    )
    .bind(first)
    .fetch_one(&fixture.repo.pool)
    .await
    .unwrap();
    assert_eq!(legacy, (1, 1));
    fixture.head(1, 0, "firing").await;
    assert_eq!(fixture.difference("conflicting_content").await, 0);
    fixture.assert_isolated().await;
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_strict_sequence_rejects_conflicting_content_and_missing_sequence() {
    let fixture = Fixture::new("strict_sequence").await;
    let numbered = |number: &str| {
        let mut input = fixture.input(0, None);
        input.common_labels.insert("rocketmq_sequence".into(), number.into());
        input
    };
    fixture.write(&numbered("8"), 1).await;
    fixture.write(&numbered("7"), 2).await;
    assert_eq!(fixture.head(2, 0, "firing").await.0, 8);
    let mut conflict = numbered("8");
    conflict.alerts[0].labels.insert("severity".into(), "critical".into());
    fixture.write(&conflict, 3).await;
    assert_eq!(fixture.difference("conflicting_content").await, 1);
    fixture.write(&fixture.input(0, None), 4).await;
    assert_eq!(fixture.difference("invalid_sequence").await, 1);
    assert_eq!(fixture.head(2, 0, "firing").await.0, 8);

    // A legitimate counter reset may collide in the old (alert, sequence)
    // key. A distinct source cycle is still distinct below SQL timestamp precision.
    let mut restarted = numbered("7");
    restarted.alerts[0].starts_at = at(0) + TimeDelta::nanoseconds(100);
    fixture.write(&restarted, 5).await;
    assert_eq!(fixture.head(3, 0, "firing").await.0, 7);
    fixture.write(&restarted, 6).await;
    assert_eq!(fixture.head(3, 0, "firing").await.0, 7);
    assert_eq!(fixture.difference("conflicting_content").await, 1);
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shadow_fallback_keeps_consumer_groups_separate_and_revokes_ambiguous_alias() {
    let fixture = Fixture::new("event_time").await;
    let mut input = fixture.input(0, None);
    input.alerts[0].fingerprint.clear();
    let alias = format!(
        "sha256:{}",
        rocketmq_sre_contracts::encode_lower_hex(Sha256::digest(
            format!("{}|ConsumerLag|orders|{}", fixture.cluster, at(0).timestamp_millis()).as_bytes()
        ))
    );
    let resolution = || {
        sqlx::query_as::<_, (Option<Uuid>, Option<String>)>(
            "SELECT stream_id, reason FROM alert_shadow_alias_resolution
             WHERE tenant_id = $1 AND cluster_id = $2 AND source = 'alertmanager' AND legacy_source_event_id = $3",
        )
        .bind(fixture.auth.tenant_id.as_uuid())
        .bind(fixture.cluster.as_uuid())
        .bind(&alias)
        .fetch_one(&fixture.repo.pool)
    };
    let billing = fixture.write(&input, 1).await;
    let (mapped, reason) = resolution().await.unwrap();
    assert!(mapped.is_some());
    assert_eq!(reason, None);
    input.alerts[0].labels.insert("consumer_group".into(), "search".into());
    let search = fixture.write(&input, 2).await;
    assert_ne!(billing, search);
    assert_eq!(resolution().await.unwrap(), (None, Some("ambiguous_alias".into())));
    fixture.write(&input, 3).await;
    assert_eq!(fixture.difference("ambiguous_alias").await, 1);
    let heads: Vec<Uuid> = sqlx::query_scalar(
        "SELECT d.legacy_alert_id FROM alert_shadow_streams s JOIN alert_shadow_details d ON s.head_id = d.id
         WHERE s.cluster_id = $1 AND s.occurrence_count = 1",
    )
    .bind(fixture.cluster.as_uuid())
    .fetch_all(&fixture.repo.pool)
    .await
    .unwrap();
    assert_eq!(heads.len(), 2);
    assert!(heads.contains(&billing) && heads.contains(&search));
}
