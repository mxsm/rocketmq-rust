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

//! Cross-instance races, migration and receiver counts for the F3 vectors.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Barrier;
use tokio::task::JoinSet;
use tokio::time::timeout;

use super::*;

mod receiver;

// Observe actual lock waiters in this fixture's private schema. The deadline
// bounds a failed test and is never used as evidence that writers overlapped.
async fn wait_for(tx: &mut sqlx::Transaction<'_, sqlx::Postgres>, table: &str, expected: i64) {
    timeout(Duration::from_secs(30), async {
        loop {
            let waiters: i64 = sqlx::query_scalar(
                "SELECT count(DISTINCT pid) FROM pg_locks
                 WHERE relation=to_regclass($1) AND NOT granted AND locktype='relation'
                   AND database=(SELECT oid FROM pg_database WHERE datname=current_database())",
            )
            .bind(table)
            .fetch_one(&mut **tx)
            .await
            .unwrap();
            if waiters == expected {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("not every independent database session reached the write barrier");
}

async fn instance(f: &Fixture) -> AlertingService {
    let options = f.db.pool.connect_options().as_ref().clone();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect_with(options)
        .await
        .unwrap();
    let repository = PostgresRepository::from_pool(pool);
    let workflow = WorkflowService::new(repository.clone(), WorkflowEventBus::new(32));
    AlertingService::new(repository, workflow).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL and 23 available PostgreSQL sessions"]
async fn postgres_alert_recovery_two_instances_twenty_simultaneous_submissions_then_successors() {
    let f = Fixture::new(82).await;
    f.promote("alertmanager", "event_time").await;
    sqlx::query(
        "INSERT INTO notification_targets (id, tenant_id, cluster_id, name, channel, endpoint, created_at, updated_at)
         VALUES (gen_random_uuid(),$1,$2,'second','email','second@example.invalid',NOW(),NOW())",
    )
    .bind(f.auth.tenant_id.as_uuid())
    .bind(f.cluster.as_uuid())
    .execute(&f.db.pool)
    .await
    .unwrap();
    let instances = [instance(&f).await, instance(&f).await];
    let mut bus = [instances[0].workflow.subscribe(), instances[1].workflow.subscribe()];
    let mut barrier = f.db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE alert_occurrence_writers IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *barrier)
        .await
        .unwrap();
    let start = Arc::new(Barrier::new(21));
    let mut tasks = JoinSet::new();
    for n in 0..20 {
        let instance = instances[n % 2].clone();
        let auth = f.auth.clone();
        let start = Arc::clone(&start);
        tasks.spawn(async move {
            let input = webhook(0, None);
            start.wait().await;
            instance
                .ingest_alertmanager_v2(&auth, &input, CorrelationId::new())
                .await
                .unwrap()
                .remove(0)
        });
    }
    start.wait().await;
    wait_for(&mut barrier, "alert_occurrence_writers", 20).await;
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    barrier.commit().await.unwrap();
    let mut responses = Vec::new();
    timeout(Duration::from_secs(30), async {
        while let Some(task) = tasks.join_next().await {
            responses.push(task.unwrap());
        }
    })
    .await
    .expect("blocked source was not released");
    assert_eq!(responses.len(), 20);
    let original = responses.iter().find(|row| row.created).unwrap();
    assert_eq!(original.outcome, ReceiptOutcome::Linked);
    let mut predecessor = original.incident_id.unwrap();
    for row in &responses {
        assert_eq!(row.occurrence_id, original.occurrence_id);
        assert_eq!(row.incident_id, Some(predecessor));
        assert_eq!(row.original_outcome, ReceiptOutcome::Linked);
        assert_eq!(row.created, row.outcome == ReceiptOutcome::Linked);
        assert!(!row.recurrence);
    }
    let replays = responses
        .iter()
        .filter(|row| row.outcome == ReceiptOutcome::Replayed)
        .count();
    assert_eq!(replays, 19);
    let mut published = 0;
    for rx in &mut bus {
        while let Ok(event) = rx.try_recv() {
            assert_eq!(event.aggregate_id, predecessor.to_string());
            published += 1;
        }
    }
    assert_eq!(published, 1);
    for cycle in [0, 10, 20] {
        if cycle > 0 {
            sqlx::query("UPDATE sre_incidents SET status='resolved' WHERE id=$1")
                .bind(predecessor.as_uuid())
                .execute(&f.db.pool)
                .await
                .unwrap();
            let result = f.one(&instances[1], cycle, None).await;
            let successor = result.incident_id.unwrap();
            assert!(result.created && result.recurrence);
            assert_ne!(successor, predecessor);
            predecessor = successor;
        }
        let count = cycle / 10 + 1;
        assert_eq!(f.effects().await, (count, count, count, 2 * count));
        let totals = f.totals().await;
        assert_eq!((totals.0, totals.1, totals.2), (count, count, count - 1));
        let per_target: Vec<(i64, i64)> =
            sqlx::query_as("SELECT count(*),count(DISTINCT delivery_key) FROM notification_outbox GROUP BY target_id")
                .fetch_all(&f.db.pool)
                .await
                .unwrap();
        assert_eq!(per_target, vec![(count, count); 2]);
        let projected: (i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM alert_events), (SELECT count(*) FROM alert_shadow_streams),
                    (SELECT occurrence_count FROM alert_shadow_streams)",
        )
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
        assert_eq!(projected, (1, 1, count));
        eprintln!(
            "F3 cycle={cycle} incidents={count} observations={count} alert_timeline={count} per_target={per_target:?} initial_replays={replays}"
        );
    }
    for service in instances {
        service.repository.pool.close().await;
    }
    f.close().await;
}

fn paired(start: i64, end: Option<i64>, group: &str) -> AlertmanagerWebhook {
    let mut input = webhook(start, end);
    input.alerts[0].fingerprint.clear();
    input.alerts[0].labels.insert("consumer_group".into(), group.into());
    input
}

async fn differences(f: &Fixture) -> Vec<(String, i64)> {
    sqlx::query_as(
        "SELECT reason,total FROM alert_shadow_differences
         WHERE tenant_id=$1 AND cluster_id=$2 AND source='alertmanager' ORDER BY reason",
    )
    .bind(f.auth.tenant_id.as_uuid())
    .bind(f.cluster.as_uuid())
    .fetch_all(&f.db.pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_alert_recovery_f3_orders_converge_with_distinct_consumer_groups() {
    let f = Fixture::new(82).await;
    f.promote("alertmanager", "event_time").await;
    let service = f.alerting();
    // One scope, one alert name and topic, no fingerprint. Arrival order
    // changes historical links, but never the final source state.
    let cases = [
        ("billing", None, ReceiptOutcome::Linked, 1),
        ("shipping", Some(5), ReceiptOutcome::Unmatched, 1),
        ("billing", Some(5), ReceiptOutcome::Linked, 2),
        ("shipping", None, ReceiptOutcome::Historical, 2),
    ];
    let mut incident = None;
    for (index, (group, end, expected, links)) in cases.into_iter().enumerate() {
        let request = paired(0, end, group);
        let receipt = service
            .ingest_alertmanager_v2(&f.auth, &request, CorrelationId::new())
            .await
            .unwrap()
            .remove(0);
        assert_eq!(receipt.outcome, expected);
        if index == 0 {
            incident = receipt.incident_id;
        }
        assert_eq!(receipt.incident_id, if group == "billing" { incident } else { None });
        let replay = service
            .ingest_alertmanager_v2(&f.auth, &request, CorrelationId::new())
            .await
            .unwrap()
            .remove(0);
        assert_eq!(replay.original_outcome, expected);
        assert_eq!(replay.outcome, ReceiptOutcome::Replayed);
        assert_eq!(replay.occurrence_id, receipt.occurrence_id);
        assert!(!replay.created);
        assert_eq!(f.effects().await, (1, 1, links, links));
        let totals = f.totals().await;
        let unique = i64::try_from(index + 1).unwrap();
        assert_eq!((totals.0, totals.1), (unique, unique));
    }
    let heads: Vec<(String, String, i64, i64)> = sqlx::query_as(
        "SELECT a.status,d.status,d.ordering_id,s.occurrence_count
         FROM alert_shadow_streams s JOIN alert_shadow_details d ON d.id=s.head_id
         JOIN alert_events a ON a.id=d.legacy_alert_id",
    )
    .fetch_all(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(
        heads,
        vec![("resolved".into(), "resolved".into(), 6_719_037_203_356_261_147, 2); 2]
    );
    let firings: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM alert_shadow_details WHERE status='firing' AND ordering_id=7606981514402215883",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(firings, 2);
    assert_eq!(differences(&f).await, vec![("ambiguous_alias".into(), 1)]);
    // Once both groups fire in a later window, the old orphan cannot
    // inherit the billing incident through topology or the old topic ID.
    let mut batch = paired(10, None, "billing");
    batch.alerts.push(paired(10, None, "shipping").alerts.remove(0));
    let next = service
        .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(next[0].incident_id, incident);
    assert!(next[1].created && next[1].incident_id != incident);
    assert_eq!(f.effects().await, (2, 3, 4, 3));
    f.close().await;
}
