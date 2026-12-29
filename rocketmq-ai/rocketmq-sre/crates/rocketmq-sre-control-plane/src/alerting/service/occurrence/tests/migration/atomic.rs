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

//! Real transaction boundaries, including a failure after notification intent.

use super::*;
use crate::alerting::AlertOccurrenceReceipt;
use crate::alerting::model::ReceiptOutcome;
use crate::workflow::UnifiedEventEntryRequest;
use crate::workflow::UnifiedEventEntryService;

mod recovery;

impl Fixture {
    fn alerting(&self) -> AlertingService {
        let workflow = WorkflowService::new(self.db.clone(), WorkflowEventBus::new(32));
        AlertingService::new(self.db.clone(), workflow).unwrap()
    }

    async fn promote(&self, source: &str, ordering: &str) {
        let mut tx = self.db.pool.begin().await.unwrap();
        sqlx::query(
            "INSERT INTO alert_shadow_generations (tenant_id,cluster_id,source,generation,ordering_mode,enabled)
             VALUES ($1,$2,$3,1,$4,FALSE)
             ON CONFLICT (tenant_id,cluster_id,source,generation) DO UPDATE SET enabled=FALSE",
        )
        .bind(self.auth.tenant_id.as_uuid())
        .bind(self.cluster.as_uuid())
        .bind(source)
        .bind(ordering)
        .execute(&mut *tx)
        .await
        .unwrap();
        sqlx::query(
            "INSERT INTO alert_occurrence_writers (tenant_id,cluster_id,source,generation,mode)
             VALUES ($1,$2,$3,1,'active')",
        )
        .bind(self.auth.tenant_id.as_uuid())
        .bind(self.cluster.as_uuid())
        .bind(source)
        .execute(&mut *tx)
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    async fn totals(&self) -> (i64, i64, i64, i64, i64, i64) {
        sqlx::query_as(
            "SELECT (SELECT count(*) FROM alert_occurrences), (SELECT count(*) FROM alert_shadow_details),
                    (SELECT count(*) FROM incident_relations), (SELECT count(*) FROM incident_timeline),
                    (SELECT count(*) FROM workflow_event_entries), (SELECT count(*) FROM alert_entry_receipts)",
        )
        .fetch_one(&self.db.pool)
        .await
        .unwrap()
    }

    async fn one(&self, service: &AlertingService, start: i64, end: Option<i64>) -> AlertOccurrenceReceipt {
        service
            .ingest_alertmanager_v2(&self.auth, &webhook(start, end), CorrelationId::new())
            .await
            .unwrap()
            .remove(0)
    }
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_atomic_alert_replay_after_close_and_two_distinct_successors() {
    let f = Fixture::new(82).await;
    let service = f.alerting();
    let input = webhook(0, None);
    let error = service
        .ingest_alertmanager_v2(&f.auth, &input, CorrelationId::new())
        .await
        .unwrap_err();
    assert_eq!(error.code(), "alert_receipt_version_mismatch");
    f.promote("alertmanager", "event_time").await;
    let error = service
        .ingest_alertmanager(&f.auth, &input, CorrelationId::new())
        .await
        .unwrap_err();
    assert_eq!(error.code(), "alert_receipt_version_mismatch");
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    let first = f.one(&service, 0, None).await;
    assert!(first.created && !first.recurrence);
    let original = first.incident_id.unwrap();
    let mut last = original;
    for cycle in [1, 2] {
        sqlx::query("UPDATE sre_incidents SET status='resolved' WHERE id=$1")
            .bind(last.as_uuid())
            .execute(&f.db.pool)
            .await
            .unwrap();
        let before = f.totals().await;
        let replay = f.one(&service, 0, None).await;
        assert_eq!(replay.occurrence_id, first.occurrence_id);
        assert_eq!(replay.incident_id, Some(original));
        assert_eq!(replay.outcome, ReceiptOutcome::Replayed);
        assert_eq!(replay.original_outcome, ReceiptOutcome::Linked);
        assert!(!replay.created);
        assert_eq!(f.totals().await, before);
        let next = f.one(&service, cycle, None).await;
        assert!(next.created && next.recurrence);
        let successor = next.incident_id.unwrap();
        assert_ne!(successor, last);
        assert_ne!(successor, original);
        let parent: Uuid = sqlx::query_scalar("SELECT reopened_from_incident_id FROM sre_incidents WHERE id=$1")
            .bind(successor.as_uuid())
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
        assert_eq!(parent, last.as_uuid());
        last = successor;
    }
    assert_eq!(f.effects().await, (3, 3, 3, 3));
    assert_eq!(f.totals().await.2, 2);
    let recovery = f.one(&service, 2, Some(3)).await;
    assert_eq!(recovery.incident_id, Some(last));
    let status: String = sqlx::query_scalar("SELECT status FROM sre_incidents WHERE id=$1")
        .bind(last.as_uuid())
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    assert_eq!(status, "new");
    assert_eq!(f.effects().await, (3, 3, 4, 4));
    let old = f.one(&service, 0, Some(5)).await;
    assert_eq!(old.outcome, ReceiptOutcome::Historical);
    assert!(old.incident_id.is_none());
    assert_eq!(f.effects().await, (3, 3, 4, 4));
    assert_eq!(f.totals().await.0, 5);
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_atomic_alert_faults_rollback_then_retry_a_partially_committed_batch() {
    let f = Fixture::new(82).await;
    f.promote("alertmanager", "event_time").await;
    let service = f.alerting();
    let pool = &f.db.pool;
    let mut stream = service.workflow.subscribe();
    let mut batch = webhook(0, None);
    sqlx::raw_sql(
        "CREATE FUNCTION abort_alert() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'injected alert interruption'; END; $$;
         CREATE TRIGGER before_association BEFORE INSERT ON sre_incidents
         FOR EACH ROW EXECUTE FUNCTION abort_alert();",
    )
    .execute(pool)
    .await
    .unwrap();
    assert!(
        service
            .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
            .await
            .is_err()
    );
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    assert_eq!(f.totals().await, (0, 0, 0, 0, 0, 0));
    let empty: bool = sqlx::query_scalar(
        "SELECT NOT EXISTS(SELECT FROM alert_events) AND NOT EXISTS(SELECT FROM alert_shadow_streams)",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    assert!(empty && stream.try_recv().is_err());
    sqlx::raw_sql(
        "DROP TRIGGER before_association ON sre_incidents;
         CREATE TRIGGER after_intent BEFORE INSERT ON alert_shadow_details
         FOR EACH ROW WHEN (NEW.cycle_start > '2026-12-01 00:00:00+00') EXECUTE FUNCTION abort_alert();",
    )
    .execute(pool)
    .await
    .unwrap();
    let mut second = webhook(1, None).alerts.remove(0);
    second.fingerprint = "another-source".into();
    second.labels.insert("consumer_group".into(), "shipping".into());
    batch.alerts.push(second);
    assert!(
        service
            .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
            .await
            .is_err()
    );
    assert_eq!(f.effects().await, (1, 1, 1, 1));
    assert_eq!(f.totals().await.0, 1);
    let published = stream.try_recv().unwrap();
    assert!(stream.try_recv().is_err());
    sqlx::query("DROP TRIGGER after_intent ON alert_shadow_details")
        .execute(pool)
        .await
        .unwrap();

    let receipts = service
        .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(receipts[0].outcome, ReceiptOutcome::Replayed);
    assert!(!receipts[0].created && receipts[1].created);
    assert_eq!(receipts[0].incident_id.unwrap().to_string(), published.aggregate_id);
    assert_ne!(receipts[0].incident_id, receipts[1].incident_id);
    assert!(stream.try_recv().is_ok());
    assert_eq!(f.effects().await, (2, 2, 2, 2));
    let before = f.totals().await;
    // Treat the HTTP response as lost after commit, including on a new instance.
    let retry = f
        .alerting()
        .ingest_alertmanager_v2(&f.auth, &batch, CorrelationId::new())
        .await
        .unwrap();
    for (old, new) in receipts.iter().zip(&retry) {
        assert_eq!(old.occurrence_id, new.occurrence_id);
        assert_eq!(old.incident_id, new.incident_id);
        assert!(!new.created);
        assert_eq!(new.outcome, ReceiptOutcome::Replayed);
    }
    assert_eq!(before, f.totals().await);
    assert_eq!(f.effects().await, (2, 2, 2, 2));
    assert!(stream.try_recv().is_err());
    let keys: i64 = sqlx::query_scalar("SELECT count(DISTINCT delivery_key) FROM notification_outbox")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(keys, 2);
    f.close().await;
}

fn envelope(cluster: ClusterId, status: &str) -> serde_json::Value {
    json!({
        "schema_version":"rocketmq-sre.event-entry.v1", "source_kind":"alert",
        "cluster_id":cluster, "idempotency_key":"probe-entry-1",
        "source":"health_probe", "source_event_id":"probe-42",
        "resource_kind":"broker", "resource_key":"broker-a",
        "symptom_family":"broker_unavailable", "summary":"Broker unreachable",
        "severity":"critical", "status":status, "sequence":1,
        "starts_at":at(0), "occurred_at":at(1),
    })
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_atomic_alert_orphan_first_recovery_and_unified_unmatched_have_no_target() {
    let f = Fixture::new(82).await;
    f.promote("alertmanager", "event_time").await;
    f.promote("health_probe", "event_time").await;
    let service = f.alerting();
    let recovery = f.one(&service, 0, Some(0)).await;
    assert_eq!(recovery.outcome, ReceiptOutcome::Unmatched);
    assert!(!recovery.created && recovery.incident_id.is_none());
    let replay = f.one(&service, 0, Some(0)).await;
    assert_eq!(replay.outcome, ReceiptOutcome::Replayed);
    assert_eq!(replay.original_outcome, ReceiptOutcome::Unmatched);
    assert_eq!(replay.occurrence_id, recovery.occurrence_id);
    let late = f.one(&service, 0, None).await;
    assert_eq!(late.outcome, ReceiptOutcome::Historical);
    let projected: (String, i32) = sqlx::query_as("SELECT status, occurrence_count FROM alert_events")
        .fetch_one(&f.db.pool)
        .await
        .unwrap();
    assert_eq!(projected, ("resolved".into(), 2));
    let unified = UnifiedEventEntryService::new(f.db.clone(), service.workflow.clone(), service.clone());
    let value = envelope(f.cluster, "resolved");
    let entry: UnifiedEventEntryRequest = serde_json::from_value(value.clone()).unwrap();
    let result = unified
        .ingest_alert_v2(&f.auth, &entry, CorrelationId::new())
        .await
        .unwrap();
    let serialized = serde_json::to_value(&result).unwrap();
    assert!(serialized.get("incident_id").is_none() && result.entry_id.is_some());
    assert_eq!(result.outcome, ReceiptOutcome::Unmatched);
    let repeat = unified
        .ingest_alert_v2(&f.auth, &entry, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(result.entry_id, repeat.entry_id);
    assert_eq!(repeat.original_outcome, ReceiptOutcome::Unmatched);
    let integration: IntegrationEventRequest = serde_json::from_value(value).unwrap();
    let inner = service
        .ingest_integration_v2(&f.auth, &integration, CorrelationId::new(), None)
        .await
        .unwrap();
    assert_eq!(inner.occurrence_id, result.occurrence_id);
    assert!(inner.entry_id.is_none() && inner.incident_id.is_none());
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    assert_eq!(f.totals().await, (3, 3, 0, 0, 0, 1));
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_atomic_alert_unified_outer_and_inner_retries_share_scoped_results() {
    let f = Fixture::new(82).await;
    f.promote("health_probe", "strict_sequence").await;
    let service = f.alerting();
    let unified = UnifiedEventEntryService::new(f.db.clone(), service.workflow.clone(), service.clone());
    let mut value = envelope(f.cluster, "firing");
    let entry: UnifiedEventEntryRequest = serde_json::from_value(value.clone()).unwrap();
    let integration: IntegrationEventRequest = serde_json::from_value(value.clone()).unwrap();
    assert_eq!(
        unified
            .ingest(&f.auth, &entry, CorrelationId::new())
            .await
            .unwrap_err()
            .code(),
        "alert_receipt_version_mismatch"
    );
    assert_eq!(
        service
            .ingest_integration_event(&f.auth, &integration, CorrelationId::new())
            .await
            .unwrap_err()
            .code(),
        "alert_receipt_version_mismatch"
    );
    let mut other = f.auth.clone();
    other.tenant_id = TenantId::new();
    assert!(
        unified
            .ingest_alert_v2(&other, &entry, CorrelationId::new())
            .await
            .is_err()
    );
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    sqlx::raw_sql(
        "CREATE FUNCTION abort_entry() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN RAISE EXCEPTION 'injected entry interruption'; END; $$;
         CREATE TRIGGER reject_entry BEFORE INSERT ON alert_entry_receipts
         FOR EACH ROW EXECUTE FUNCTION abort_entry();",
    )
    .execute(&f.db.pool)
    .await
    .unwrap();
    assert!(
        unified
            .ingest_alert_v2(&f.auth, &entry, CorrelationId::new())
            .await
            .is_err()
    );
    assert_eq!(f.effects().await, (0, 0, 0, 0));
    assert_eq!(f.totals().await, (0, 0, 0, 0, 0, 0));
    sqlx::query("DROP TRIGGER reject_entry ON alert_entry_receipts")
        .execute(&f.db.pool)
        .await
        .unwrap();

    let first = unified
        .ingest_alert_v2(&f.auth, &entry, CorrelationId::new())
        .await
        .unwrap();
    assert!(first.created && first.entry_id.is_some());
    let repeat = unified
        .ingest_alert_v2(&f.auth, &entry, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(first.entry_id, repeat.entry_id);
    assert_eq!(first.incident_id, repeat.incident_id);
    assert!(!repeat.created);
    let direct = service
        .ingest_integration_v2(&f.auth, &integration, CorrelationId::new(), None)
        .await
        .unwrap();
    assert_eq!(direct.outcome, ReceiptOutcome::Replayed);
    assert_eq!(direct.occurrence_id, first.occurrence_id);
    assert_eq!(direct.incident_id, first.incident_id);
    value["idempotency_key"] = json!("probe-entry-2");
    let second: UnifiedEventEntryRequest = serde_json::from_value(value.clone()).unwrap();
    let inner = unified
        .ingest_alert_v2(&f.auth, &second, CorrelationId::new())
        .await
        .unwrap();
    assert_ne!(inner.entry_id, first.entry_id);
    assert_eq!(inner.occurrence_id, first.occurrence_id);
    assert_eq!(inner.outcome, ReceiptOutcome::Replayed);
    assert!(!inner.created);
    let linked: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM workflow_event_entries w
         JOIN alert_entry_receipts r ON w.id=r.entry_id AND w.request_hash=r.request_hash
         JOIN alert_shadow_details d ON d.id=r.occurrence_id AND d.incident_id=w.target_id
         WHERE w.tenant_id=r.tenant_id AND w.cluster_id=r.cluster_id AND w.idempotency_key=r.idempotency_key",
    )
    .fetch_one(&f.db.pool)
    .await
    .unwrap();
    assert_eq!(linked, 2);
    value["sequence"] = json!(2);
    let changed: UnifiedEventEntryRequest = serde_json::from_value(value).unwrap();
    let conflict = unified
        .ingest_alert_v2(&f.auth, &changed, CorrelationId::new())
        .await
        .unwrap_err();
    assert_eq!(conflict.code(), "event_entry_idempotency_conflict");
    let mut modified = integration.clone();
    modified.severity = AlertSeverity::Info;
    let effects_before = f.totals().await;
    for _ in 0..2 {
        assert_eq!(
            service
                .ingest_integration_v2(&f.auth, &modified, CorrelationId::new(), None)
                .await
                .unwrap_err()
                .code(),
            "conflicting_alert_content"
        );
    }
    assert_eq!(effects_before, f.totals().await);
    let reviews: i64 =
        sqlx::query_scalar("SELECT count(*) FROM alert_shadow_reviews WHERE reason='conflicting_content'")
            .fetch_one(&f.db.pool)
            .await
            .unwrap();
    assert_eq!(reviews, 1);
    sqlx::query("UPDATE alert_occurrence_writers SET mode='replay_only'")
        .execute(&f.db.pool)
        .await
        .unwrap();
    let read = unified
        .ingest_alert_v2(&f.auth, &entry, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(read.entry_id, first.entry_id);
    modified.sequence = 2;
    assert_eq!(
        service
            .ingest_integration_v2(&f.auth, &modified, CorrelationId::new(), None)
            .await
            .unwrap_err()
            .code(),
        "alert_writer_paused"
    );
    let counts = f.totals().await;
    assert_eq!((counts.0, counts.1, counts.4, counts.5), (1, 1, 2, 2));
    assert_eq!(f.effects().await, (1, 1, 1, 1));
    f.close().await;
}

#[tokio::test]
#[ignore = "requires isolated ROCKETMQ_SRE_TEST_DATABASE_URL"]
async fn postgres_atomic_alert_cutover_rereads_verified_shadow_and_refuses_unknown_history() {
    let f = Fixture::new(82).await;
    let service = f.alerting();
    let mut unknown = webhook(0, None);
    unknown.alerts[0].fingerprint = "before-comparison".into();
    service
        .ingest_alertmanager(&f.auth, &unknown, CorrelationId::new())
        .await
        .unwrap();
    f.enable().await;
    let active = webhook(1440, None);
    let legacy = service
        .ingest_alertmanager(&f.auth, &active, CorrelationId::new())
        .await
        .unwrap();
    let before = (f.effects().await, f.totals().await);
    f.promote("alertmanager", "event_time").await;
    let replay = f.one(&service, 1440, None).await;
    assert_eq!(replay.incident_id, Some(legacy[0].incident_id));
    assert_eq!(replay.outcome, ReceiptOutcome::Replayed);
    assert!(!replay.created);
    assert_eq!(
        service
            .ingest_alertmanager_v2(&f.auth, &unknown, CorrelationId::new())
            .await
            .unwrap_err()
            .code(),
        "unverified_alert_history"
    );
    assert_eq!(before, (f.effects().await, f.totals().await));
    f.close().await;
}
