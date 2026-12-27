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

use serde_json::{Value, json};

use super::*;
use crate::workflow::duty::queue::QueueQuery;

mod snapshots;

fn request(cluster: ClusterId, mut filters: Value) -> QueueQuery {
    filters["cluster_id"] = json!(cluster);
    serde_json::from_value(filters).unwrap()
}

async fn read(db: &PostgresRepository, auth: &AuthContext, cluster: ClusterId, filters: Value) -> Value {
    let service = DutyIncidents::new(db.clone());
    let page = service.queue(auth, &request(cluster, filters)).await.unwrap();
    serde_json::to_value(page).unwrap()
}

fn ids(page: &Value) -> Vec<Uuid> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| serde_json::from_value(row["id"].clone()).unwrap())
        .collect()
}

fn assert_counts(page: &Value, expected: &[(&str, bool, u64)]) {
    let rows = page["counts"].as_array().unwrap();
    let actual: BTreeSet<_> = rows
        .iter()
        .map(|row| {
            (
                row["group"].as_str().unwrap(),
                row["carry_over"].as_bool().unwrap(),
                row["total"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(rows.len(), expected.len());
    assert_eq!(actual, expected.iter().copied().collect());
}

async fn investigations(db: &PostgresRepository, auth: &AuthContext, cluster: ClusterId) -> Vec<Uuid> {
    let mut rows: Vec<Uuid> = sqlx::query_scalar(
        "WITH seeded AS (
            INSERT INTO investigations (id, tenant_id, cluster_id, title, symptom_family, fingerprint,
                status, created_by_subject, created_at, updated_at)
            SELECT gen_random_uuid(), $1, $2, 'fixture', 'consumer_lag', gen_random_uuid()::text,
                CASE n WHEN 9 THEN 'promoted' WHEN 10 THEN 'closed' ELSE 'needs_evidence' END,
                'fixture', now(), now() FROM generate_series(1, 10) n
            RETURNING id, status
         ) SELECT id FROM seeded WHERE status = 'needs_evidence'",
    )
    .bind(auth.tenant_id.as_uuid())
    .bind(cluster.as_uuid())
    .fetch_all(&db.pool)
    .await
    .unwrap();
    rows.sort_unstable();
    assert_eq!(rows.len(), 8);
    rows
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_prioritizes_the_51st_and_201st_incident_before_eight_investigations() {
    let db = database().await;
    for size in [51, 201] {
        let (auth, query) = scope(&db, size).await;
        let cluster = query.cluster_id;
        let mut fixture = incidents(&db, auth.tenant_id, cluster, size).await;
        let critical = fixture.pop().unwrap();
        sqlx::query(
            "UPDATE sre_incidents SET
                created_at = CASE WHEN id = $1 THEN now() - interval '2 days' ELSE created_at END,
                status = CASE WHEN id = $1 THEN 'new' ELSE 'resolved' END,
                severity = CASE WHEN id = $1 THEN 'critical' ELSE 'warning' END,
                assigned_at = now(), owner_name = 'on-call'
             WHERE cluster_id = $2",
        )
        .bind(critical)
        .bind(cluster.as_uuid())
        .execute(&db.pool)
        .await
        .unwrap();
        revision(&db, critical, 1, &[], true).await;
        let evidence = investigations(&db, &auth, cluster).await;

        // The expected first eight IDs come from fixture construction, independently of the queue SQL.
        let before = calls(&db).await;
        let page = read(&db, &auth, cluster, json!({})).await;
        if let Some((start, end)) = before.zip(calls(&db).await) {
            // One source read, an advisory lock and one eviction/insertion
            // statement. pg_stat_statements can also count BEGIN and COMMIT.
            assert!(matches!(end - start, 3 | 5), "unexpected SQL count {}", end - start);
            println!("queue: {size} incidents, {} statements including storage", end - start);
        }
        let mut expected = vec![critical];
        expected.extend_from_slice(&evidence[..7]);
        assert_eq!(ids(&page), expected);
        assert_eq!(page["items"][0]["kind"], "incident");
        assert_eq!(page["items"][0]["owner"], "on-call");
        assert_eq!(page["items"][0]["group"], "critical_unacked");
        assert_eq!(page["items"][0]["diagnosis_summary"]["revision_count"], 1);
        assert_eq!(page["items"][1]["kind"], "investigation");
        assert!(page["items"][1]["diagnosis_summary"].is_null());
        assert_counts(&page, &[("critical_unacked", false, 1), ("needs_evidence", false, 8)]);
        assert_eq!(page["partial"], false);
        assert!(page["next_cursor"].is_string());

        let active = read(&db, &auth, cluster, json!({"view":"incidents"})).await;
        assert_eq!(ids(&active), [critical]);
        assert_counts(&active, &[("critical_unacked", false, 1)]);
        assert_eq!(active["partial"], false);

        // The legacy endpoint returns all statuses in creation order and breaks ties by descending ID.
        fixture.sort_unstable_by(|a, b| b.cmp(a));
        for limit in [None, Some(200)] {
            let query = WorkflowListQuery {
                cluster_id: cluster,
                cursor: None,
                limit,
            };
            let legacy = db.list_incidents(&auth, &query).await.unwrap();
            let rows: Vec<_> = legacy.items.iter().map(|row| row.incident.id.as_uuid()).collect();
            let mut expected = fixture.clone();
            expected.push(critical);
            expected.truncate(limit.unwrap_or(50) as usize);
            assert_eq!(rows, expected);
            assert_eq!(legacy.partial, rows.len() < size as usize);
            assert_eq!(
                legacy.next_cursor,
                legacy.partial.then(|| rows.last().unwrap().to_string())
            );
            let wire = serde_json::to_value(legacy).unwrap();
            assert_eq!(wire["schema_version"], "rocketmq-sre.workflow-page.v1");
            assert_eq!(wire["items"][0]["diagnosis_revisions"], json!([]));
            assert!(wire["items"][0].get("diagnosis_summary").is_none());
        }

        if size == 201 {
            // Compete with a full page of live incidents and two invisible
            // critical sentinels. This catches ranking after an early LIMIT.
            sqlx::query("UPDATE sre_incidents SET status = 'new' WHERE cluster_id = $1")
                .bind(cluster.as_uuid())
                .execute(&db.pool)
                .await
                .unwrap();
            let other_cluster = super::cluster(&db, auth.tenant_id).await;
            let outside = [
                incidents(&db, TenantId::new(), cluster, 1).await[0],
                incidents(&db, auth.tenant_id, other_cluster, 1).await[0],
            ];
            sqlx::query("UPDATE sre_incidents SET severity = 'critical' WHERE id = ANY($1)")
                .bind(&outside[..])
                .execute(&db.pool)
                .await
                .unwrap();
            let full = read(&db, &auth, cluster, json!({"view":"incidents","limit":200})).await;
            fixture.sort_unstable();
            let mut ordered = vec![critical];
            ordered.extend_from_slice(&fixture[..199]);
            assert_eq!(ids(&full), ordered);
            assert_counts(&full, &[("critical_unacked", false, 1), ("unacked", false, 200)]);
            assert_eq!(full["partial"], false);
            assert!(full["next_cursor"].is_string());
            assert_eq!(ids(&read(&db, &auth, cluster, json!({})).await), ordered[..8]);
        }
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_groups_are_exclusive_and_suppression_expires() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let cluster = query.cluster_id;
    let x = incidents(&db, auth.tenant_id, cluster, 11).await;
    sqlx::query(
        "WITH fixture AS (
            SELECT id, ord - 1 AS n FROM unnest($1::uuid[]) WITH ORDINALITY AS f(id, ord)
         ) UPDATE sre_incidents i SET
            severity = CASE WHEN n = 0 THEN 'critical' WHEN n IN (9,10) THEN 'error' ELSE 'warning' END,
            acknowledged_at = CASE WHEN n IN (2,4) THEN now() END,
            sla_ack_due_at = CASE WHEN n IN (0,1,2,10) THEN now() - interval '40 minutes'
                                  WHEN n = 9 THEN now() - interval '10 minutes' ELSE i.sla_ack_due_at END,
            sla_resolve_due_at = CASE WHEN n IN (0,1,2) THEN now() - interval '5 minutes'
                                      ELSE i.sla_resolve_due_at END,
            merged_into_incident_id = CASE WHEN n = 5 THEN $2 END,
            suppressed_until = CASE WHEN n = 6 THEN now() + interval '10 minutes' END,
            status = CASE n WHEN 7 THEN 'resolved' WHEN 8 THEN 'escalated' ELSE 'new' END,
            resource = CASE WHEN n = 10 THEN 'consumer_group:search/orders' ELSE i.resource END,
            owner_name = 'pager'
         FROM fixture WHERE i.id = fixture.id",
    )
    .bind(&x)
    .bind(x[0])
    .execute(&db.pool)
    .await
    .unwrap();

    let page = read(&db, &auth, cluster, json!({})).await;
    assert_eq!(ids(&page), [x[0], x[10], x[9], x[1], x[2], x[3], x[4]]);
    assert_counts(
        &page,
        &[
            ("critical_unacked", false, 1),
            ("ack_overdue", false, 3),
            ("resolve_overdue", false, 1),
            ("unacked", false, 1),
            ("other", false, 1),
        ],
    );
    assert_eq!(page["items"][4]["group"], "resolve_overdue");
    assert_eq!(page["items"][5]["group"], "unacked");
    assert_eq!(page["items"][6]["group"], "other");
    let filters = json!({"owner":"pager","resource":"consumer_group:billing/orders","severity":"error","status":"new"});
    let filtered = read(&db, &auth, cluster, filters).await;
    assert_eq!(ids(&filtered), [x[9]]);
    assert_counts(&filtered, &[("ack_overdue", false, 1)]);
    let other = read(&db, &auth, cluster, json!({"owner":"someone-else"})).await;
    assert!(ids(&other).is_empty());
    assert_counts(&other, &[]);
    for (status, id) in [("resolved", x[7]), ("escalated", x[8])] {
        let history = read(&db, &auth, cluster, json!({"status":status,"history":true})).await;
        assert_eq!(ids(&history), [id]);
        assert_counts(&history, &[("history", false, 1)]);
    }

    sqlx::query("UPDATE sre_incidents SET suppressed_until = now() - interval '1 minute' WHERE id = $1")
        .bind(x[6])
        .execute(&db.pool)
        .await
        .unwrap();
    let refreshed = read(&db, &auth, cluster, json!({})).await;
    let mut unacked = [x[3], x[6]];
    unacked.sort_unstable();
    assert_eq!(
        ids(&refreshed),
        [x[0], x[10], x[9], x[1], x[2], unacked[0], unacked[1], x[4]]
    );
    assert_eq!(refreshed["partial"], false);
}

fn timestamp(page: &Value, key: &str) -> DateTime<Utc> {
    serde_json::from_value(page[key].clone()).unwrap()
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_separates_carry_over_and_respects_each_window_boundary() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let cluster = query.cluster_id;
    let x = incidents(&db, auth.tenant_id, cluster, 7).await;
    let end: DateTime<Utc> = sqlx::query_scalar("SELECT now() - interval '2 hours'")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    let start = end - Duration::hours(24);
    sqlx::query(
        "WITH fixture AS (
            SELECT id, ord - 1 AS n FROM unnest($1::uuid[]) WITH ORDINALITY AS f(id, ord)
         ) UPDATE sre_incidents i SET
            created_at = $2::timestamptz - interval '3 days',
            updated_at = CASE n WHEN 1 THEN $2 WHEN 3 THEN $3::timestamptz
                                WHEN 4 THEN $3 + interval '1 minute' ELSE $2 - interval '1 minute' END,
            severity = CASE WHEN n IN (0,1,4,5) THEN 'critical' ELSE 'warning' END,
            status = CASE WHEN n = 5 THEN 'resolved' ELSE 'new' END,
            sla_ack_due_at = CASE WHEN n IN (0,6) THEN $2 - interval '1 hour' ELSE i.sla_ack_due_at END,
            sla_resolve_due_at = CASE WHEN n IN (0,6) THEN $2 ELSE i.sla_resolve_due_at END
         FROM fixture WHERE i.id = fixture.id",
    )
    .bind(&x)
    .bind(start)
    .bind(end)
    .execute(&db.pool)
    .await
    .unwrap();
    let absolute = json!({"mode":"absolute","from":start,"to":end});
    let page = read(&db, &auth, cluster, absolute.clone()).await;
    assert_eq!(timestamp(&page, "window_start"), start);
    assert_eq!(timestamp(&page, "window_end"), end);
    assert_eq!(ids(&page), [x[0], x[1], x[6], x[3]]);
    assert_counts(
        &page,
        &[
            ("critical_unacked", true, 1),
            ("critical_unacked", false, 1),
            ("ack_overdue", true, 1),
            ("unacked", false, 1),
        ],
    );
    assert_eq!(page["items"][0]["carry_over"], true);
    assert_eq!(page["items"][1]["carry_over"], false);
    let mut history = absolute;
    history["history"] = json!(true);
    history["status"] = json!("resolved");
    let old = read(&db, &auth, cluster, history).await;
    assert!(ids(&old).is_empty());
    assert_counts(&old, &[]);

    let calendar = json!({"mode":"calendar","from":start,"to":end});
    assert_eq!(ids(&read(&db, &auth, cluster, calendar).await), [x[0], x[1], x[6]]);
    let follow = read(&db, &auth, cluster, json!({"mode":"follow"})).await;
    let observed = timestamp(&follow, "observed_at");
    assert_eq!(timestamp(&follow, "window_start"), observed - Duration::hours(24));
    assert_eq!(timestamp(&follow, "window_end"), observed);
    assert_eq!(ids(&follow), [x[0], x[4], x[1], x[6], x[3]]);
    assert_counts(
        &follow,
        &[
            ("critical_unacked", true, 2),
            ("critical_unacked", false, 1),
            ("ack_overdue", true, 1),
            ("unacked", false, 1),
        ],
    );
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_excludes_foreign_rows_and_rejects_before_repository_access() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let selected = query.cluster_id;
    let other = cluster(&db, auth.tenant_id).await;
    let visible = incidents(&db, auth.tenant_id, selected, 1).await;
    let mut alien = auth.clone();
    alien.tenant_id = TenantId::new();
    for (actor, cluster) in [(&auth, other), (&alien, selected)] {
        incidents(&db, actor.tenant_id, cluster, 2).await;
        investigations(&db, actor, cluster).await;
    }
    let page = read(&db, &auth, selected, json!({})).await;
    assert_eq!(ids(&page), visible);
    assert_counts(&page, &[("unacked", false, 1)]);
    assert_eq!(page["partial"], false);

    // A query that reaches this closed pool cannot produce a successful authorization failure.
    let service = DutyIncidents::new(db.clone());
    db.pool.close().await;
    let result = service.queue(&auth, &request(other, json!({}))).await;
    assert!(result.is_err_and(|error| {
        error.failure() == crate::ControlPlaneFailure::Forbidden && error.code() == "cluster_not_allowed"
    }));
}
