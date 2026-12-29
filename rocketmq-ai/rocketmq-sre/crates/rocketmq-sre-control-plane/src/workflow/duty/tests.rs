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

use std::collections::BTreeSet;

use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{ClusterId, Incident, TenantId};
use uuid::Uuid;

use super::*;
use crate::workflow::WorkflowListQuery;

mod queue;

async fn database() -> PostgresRepository {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").expect("explicit isolated PostgreSQL required");
    PostgresRepository::connect(&url, 2).await.unwrap()
}

async fn cluster(db: &PostgresRepository, tenant: TenantId) -> ClusterId {
    let id = ClusterId::new();
    sqlx::query(
        "INSERT INTO clusters (id, tenant_id, external_cluster_key, environment, region, rocketmq_version,
             deployment_mode, owner_name, requested_access_profile, effective_access_profile, onboarding_state)
         VALUES ($1, $2, $3, 'test', 'local', 'test', 'test', 'duty', 'read_only', 'read_only', 'ready_read_only')",
    )
    .bind(id.as_uuid())
    .bind(tenant.to_string())
    .bind(format!("duty-{id}"))
    .execute(&db.pool)
    .await
    .unwrap();
    id
}

async fn scope(db: &PostgresRepository, limit: u32) -> (AuthContext, DutyQuery) {
    let tenant_id = TenantId::new();
    let cluster_id = cluster(db, tenant_id).await;
    let auth = AuthContext {
        tenant_id,
        subject: "duty-reader".to_owned(),
        clusters: BTreeSet::from([cluster_id]),
        roles: BTreeSet::from(["operator".to_owned()]),
    };
    let query = DutyQuery {
        cluster_id,
        limit: Some(limit),
        cursor: None,
    };
    (auth, query)
}

async fn incidents(db: &PostgresRepository, tenant: TenantId, cluster: ClusterId, count: u32) -> Vec<Uuid> {
    sqlx::query_scalar(
        "INSERT INTO sre_incidents (id, tenant_id, cluster_id, title, symptom_family, resource, fingerprint,
             status, severity, created_by_subject, created_at, updated_at, last_alert_at)
         SELECT gen_random_uuid(), $1, $2, 'fixture', 'consumer_lag', 'consumer_group:billing/orders',
                gen_random_uuid()::text, 'new', 'warning', 'fixture', now() - interval '1 hour', now(), now()
         FROM generate_series(1::bigint, $3::bigint) RETURNING id",
    )
    .bind(tenant.as_uuid())
    .bind(cluster.as_uuid())
    .bind(i64::from(count))
    .fetch_all(&db.pool)
    .await
    .unwrap()
}

async fn evidence(
    db: &PostgresRepository,
    tenant: TenantId,
    cluster: ClusterId,
    incident: Uuid,
    age_seconds: i32,
) -> (Uuid, DateTime<Utc>) {
    sqlx::query_as(
        "WITH sample AS (
           INSERT INTO evidence_snapshots (id, query_id, correlation_id, tenant_id, cluster_id, incident_id,
             schema_family, schema_major, schema_minor, source, resource, time_range_start, time_range_end,
             observed_at, collected_at, freshness_seconds, coverage, sensitivity, exposure, partial,
             inline_content, content_hash, content_digest, query_hash, expires_at)
           VALUES (gen_random_uuid(), gen_random_uuid(), gen_random_uuid(), $1, $2, $3,
             'test', 1, 0, 'rocketmq-mcp', 'consumer-lag/billing/orders', now() - interval '1 hour', now(),
             now() - $4::int * interval '1 second', now(), 0, 'available', 'internal', 'mcp_tool', false,
             '{}', 'sha256:' || repeat('a',64), 'sha256:' || repeat('b',64), 'sha256:' || repeat('c',64),
             now() + interval '1 day') RETURNING id, observed_at
         ), linked AS (
           INSERT INTO evidence_links (id, evidence_id, incident_id, linked_at)
           SELECT gen_random_uuid(), id, $3, now() FROM sample
         ) SELECT id, observed_at FROM sample",
    )
    .bind(tenant.as_uuid())
    .bind(cluster.as_uuid())
    .bind(incident)
    .bind(age_seconds)
    .fetch_one(&db.pool)
    .await
    .unwrap()
}

async fn revision(db: &PostgresRepository, incident: Uuid, number: i32, refs: &[Uuid], partial: bool) {
    // Reverse wall-clock order so only the highest revision can supply quality and citations.
    sqlx::query(
        r#"INSERT INTO diagnosis_revisions (id, incident_id, revision, status, rule_result, hypotheses,
              evidence_ids, partial, created_at)
           VALUES (gen_random_uuid(), $1, $2, 'monitoring', '{"pack_id":"consumer-lag.v2","pack_version":"2.0.0"}',
                   '[]', $3, $4, now() - $2::int * interval '1 second')"#,
    )
    .bind(incident)
    .bind(number)
    .bind(refs)
    .bind(partial)
    .execute(&db.pool)
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_summaries_use_only_the_latest_visible_citations_and_preserve_the_legacy_page() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let tenant = auth.tenant_id;
    let selected = query.cluster_id;
    let other = cluster(&db, tenant).await;
    let ids = incidents(&db, tenant, selected, 7).await;
    let (older, _) = evidence(&db, tenant, selected, ids[0], 600).await;
    let (fresh, observed) = evidence(&db, tenant, selected, ids[0], 60).await;
    revision(&db, ids[0], 1, &[older], false).await;
    revision(&db, ids[0], 2, &[fresh], true).await;
    evidence(&db, tenant, selected, ids[0], 5).await; // Linked but not cited.
    let (stale, past) = evidence(&db, tenant, selected, ids[2], 600).await;
    revision(&db, ids[2], 1, &[stale], false).await;
    // Deliberately inconsistent links must not grant visibility across either boundary.
    let (foreign, _) = evidence(&db, TenantId::new(), selected, ids[3], 60).await;
    let (excluded, _) = evidence(&db, tenant, other, ids[4], 60).await;
    let (expired, _) = evidence(&db, tenant, selected, ids[5], 60).await;
    sqlx::query("UPDATE evidence_snapshots SET expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(expired)
        .execute(&db.pool)
        .await
        .unwrap();
    let missing = Uuid::new_v4();
    for (id, reference) in ids[3..].iter().zip([foreign, excluded, expired, missing]) {
        revision(&db, *id, 1, &[reference], false).await;
    }

    let service = DutyIncidents::new(db.clone());
    let page = service.page(&auth, &query).await.unwrap();
    assert_eq!(page.items.len(), ids.len());
    let summary = |id| {
        page.items
            .iter()
            .find(|row| row.incident.id.as_uuid() == id)
            .unwrap()
            .diagnosis_summary
            .as_ref()
            .unwrap()
    };
    let latest = summary(ids[0]);
    assert_eq!(latest.revision_count, Some(2));
    assert_eq!(latest.latest_diagnosis_partial, Some(true));
    assert_eq!(latest.observed_at, Some(observed));
    assert_eq!(latest.valid_until, Some(observed + Duration::seconds(300)));
    let none = summary(ids[1]);
    assert_eq!(none.revision_count, Some(0));
    assert!(none.latest_diagnosis_partial.is_none());
    assert!(none.observed_at.is_none() && none.valid_until.is_none());
    let stale = summary(ids[2]);
    assert_eq!(stale.observed_at, Some(past));
    assert_eq!(stale.valid_until, Some(past + Duration::seconds(300)));
    assert!(stale.latest_diagnosis_partial.is_none());
    assert!(stale.source_gaps.iter().any(|gap| gap == "evidence_stale"));
    for id in &ids[3..] {
        let unavailable = summary(*id);
        assert_eq!(unavailable.revision_count, Some(1));
        assert!(unavailable.observed_at.is_none() && unavailable.valid_until.is_none());
        assert!(unavailable.latest_diagnosis_partial.is_none());
        assert!(!unavailable.source_gaps.is_empty());
        assert_eq!(unavailable.source_gaps, summary(ids[6]).source_gaps);
    }
    let json = serde_json::to_string(&page).unwrap();
    for hidden in [foreign, excluded, expired, missing] {
        assert!(!json.contains(&hidden.to_string()));
    }

    let legacy = WorkflowListQuery {
        cluster_id: selected,
        cursor: None,
        limit: None,
    };
    let wire = serde_json::to_value(db.list_incidents(&auth, &legacy).await.unwrap()).unwrap();
    assert_eq!(wire["schema_version"], "rocketmq-sre.workflow-page.v1");
    let rows = wire["items"].as_array().unwrap();
    assert_eq!(rows.len(), ids.len());
    for row in rows {
        let incident: Incident = serde_json::from_value(row["incident"].clone()).unwrap();
        assert!(ids.contains(&incident.id.as_uuid()));
        assert_eq!(row["diagnosis_revisions"], serde_json::json!([]));
        assert!(row.get("diagnosis_summary").is_none());
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_cursor_replays_the_frozen_summary_only_in_the_original_scope() {
    let db = database().await;
    let (auth, query) = scope(&db, 1).await;
    let ids = incidents(&db, auth.tenant_id, query.cluster_id, 2).await;
    let service = DutyIncidents::new(db.clone());
    let first = service.page(&auth, &query).await.unwrap();
    let next = DutyQuery {
        cursor: Some(first.next_cursor.clone().unwrap()),
        ..query.clone()
    };
    let id = *ids
        .iter()
        .find(|id| **id != first.items[0].incident.id.as_uuid())
        .unwrap();
    revision(&db, id, 1, &[], true).await;
    incidents(&db, auth.tenant_id, query.cluster_id, 1).await;
    sqlx::query("UPDATE sre_incidents SET title = 'changed', updated_at = now() WHERE id = $1")
        .bind(id)
        .execute(&db.pool)
        .await
        .unwrap();
    let second = service.page(&auth, &next).await.unwrap();
    assert_eq!(second.items.len(), 1);
    assert!(second.next_cursor.is_none());
    assert_eq!(second.observed_at, first.observed_at);
    assert_eq!(second.expires_at, first.expires_at);
    let frozen = &second.items[0];
    assert_eq!(frozen.incident.id.as_uuid(), id);
    assert_eq!(frozen.incident.title, "fixture");
    assert_eq!(frozen.diagnosis_summary.as_ref().unwrap().revision_count, Some(0));
    let retry = service.page(&auth, &next).await.unwrap();
    assert_eq!(
        serde_json::to_value(retry).unwrap(),
        serde_json::to_value(second).unwrap()
    );
    let refresh = DutyQuery {
        limit: Some(50),
        ..query.clone()
    };
    let updated = service.page(&auth, &refresh).await.unwrap();
    assert_eq!(updated.items.len(), 3);
    let current = updated
        .items
        .iter()
        .find(|row| row.incident.id.as_uuid() == id)
        .unwrap();
    assert_eq!(current.incident.title, "changed");
    assert_eq!(current.diagnosis_summary.as_ref().unwrap().revision_count, Some(1));

    let mut changed = auth.clone();
    changed.subject = "another-reader".to_owned();
    assert!(service.page(&changed, &next).await.is_err());
    let mut different_tenant = auth.clone();
    different_tenant.tenant_id = TenantId::new();
    assert!(service.page(&different_tenant, &next).await.is_err());
    let mut narrowed = auth.clone();
    narrowed.roles.clear();
    assert!(service.page(&narrowed, &next).await.is_err());
    let mut revoked = auth.clone();
    revoked.clusters.clear();
    for request in [&query, &next] {
        let result = service.page(&revoked, request).await;
        assert!(result.is_err_and(|failure| failure.failure() == crate::ControlPlaneFailure::Forbidden));
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_cursor_cannot_reuse_evidence_after_link_revocation() {
    let db = database().await;
    let (auth, query) = scope(&db, 1).await;
    for id in incidents(&db, auth.tenant_id, query.cluster_id, 2).await {
        let (sample, _) = evidence(&db, auth.tenant_id, query.cluster_id, id, 60).await;
        revision(&db, id, 1, &[sample], false).await;
    }
    let service = DutyIncidents::new(db.clone());
    let first = service.page(&auth, &query).await.unwrap();
    let next = DutyQuery {
        cursor: Some(first.next_cursor.unwrap()),
        ..query
    };
    let second = service.page(&auth, &next).await.unwrap();
    let row = &second.items[0];
    assert_eq!(
        row.diagnosis_summary.as_ref().unwrap().latest_diagnosis_partial,
        Some(false)
    );
    let removed = sqlx::query("DELETE FROM evidence_links WHERE incident_id = $1")
        .bind(row.incident.id.as_uuid())
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(removed.rows_affected(), 1);
    assert!(service.page(&auth, &next).await.is_err());
}

// Opt in only on a dedicated instance with pg_stat_statements and --test-threads=1.
// Count all top-level calls from this database user except this measurement itself.
async fn calls(db: &PostgresRepository) -> Option<i64> {
    if std::env::var("SRE_TEST_QUERY_STATS").as_deref() != Ok("1") {
        return None;
    }
    Some(
        sqlx::query_scalar(
            "SELECT COALESCE(sum(calls), 0)::bigint FROM pg_stat_statements
             WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND userid = (SELECT usesysid FROM pg_user WHERE usename = current_user)
               AND toplevel AND query NOT LIKE '%pg_stat_statements%'",
        )
        .fetch_one(&db.pool)
        .await
        .unwrap(),
    )
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_first_pages_project_only_authorized_ids_in_one_statement() {
    let db = database().await;
    let service = DutyIncidents::new(db.clone());
    for size in [1, 50, 200] {
        let (auth, query) = scope(&db, size).await;
        let ids = incidents(&db, auth.tenant_id, query.cluster_id, size).await;
        let other = cluster(&db, auth.tenant_id).await;
        let outside_cluster = incidents(&db, auth.tenant_id, other, 1).await;
        let outside_tenant = incidents(&db, TenantId::new(), query.cluster_id, 1).await;
        for id in [outside_cluster[0], outside_tenant[0], ids[0]] {
            revision(&db, id, 1, &[], true).await;
        }
        let before = calls(&db).await;
        let page = service.page(&auth, &query).await.unwrap();
        if let Some((start, stop)) = before.zip(calls(&db).await) {
            assert_eq!(stop - start, 1, "first page with {size} incidents");
            println!("duty page: {size} incidents, {} SQL statement", stop - start);
        }
        assert_eq!(page.items.len(), ids.len());
        assert!(page.next_cursor.is_none());
        let actual: BTreeSet<_> = page.items.iter().map(|row| row.incident.id.as_uuid()).collect();
        assert_eq!(actual, ids.iter().copied().collect());
        for row in &page.items {
            let expected = u64::from(row.incident.id.as_uuid() == ids[0]);
            assert_eq!(row.diagnosis_summary.as_ref().unwrap().revision_count, Some(expected));
        }
    }
}
