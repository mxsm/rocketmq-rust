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

//! PostgreSQL contract tests. Every read uses a new service instance, so
//! process-local caches cannot make a broken distributed cursor pass.

use super::*;
use crate::workflow::duty::queue::{QUEUE, sweep};

async fn reject(db: &PostgresRepository, auth: &AuthContext, cluster: ClusterId, filters: Value, code: &str) {
    let error = DutyIncidents::new(db.clone())
        .queue(auth, &request(cluster, filters))
        .await
        .unwrap_err();
    assert_eq!(error.code(), code);
}

async fn space(db: &PostgresRepository, cluster: ClusterId, page: &Value) -> (i32, i32) {
    let handle = Uuid::parse_str(page["first_cursor"].as_str().unwrap().strip_prefix("dq1.").unwrap()).unwrap();
    let (count, bytes, stored): (i32, i32, i32) = sqlx::query_as(
        "SELECT row_count, octet_length(projection) + 16 * cardinality(handles), pg_column_size(s)
         FROM duty_queue_snapshots s WHERE cluster_id = $1 AND $2 = ANY(handles)",
    )
    .bind(cluster.as_uuid())
    .bind(handle)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    println!("duty snapshot rows={count}, projection and handles={bytes} bytes, pg_column_size={stored} bytes");
    assert!((0..=MAX_ROWS as i32).contains(&count));
    assert!((1..=MAX_BYTES as i32).contains(&bytes));
    (count, bytes)
}

async fn explain(db: &PostgresRepository, auth: &AuthContext, cluster: ClusterId, rows: u64) {
    // The statement under EXPLAIN is exactly the production SQL, with all
    // parameters still bound. Fixtures contain no production identifiers.
    let plan: Value = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) {QUEUE}"
    )))
    .bind(auth.tenant_id.as_uuid())
    .bind(cluster.as_uuid())
    .bind(MAX_ROWS as i64 + 1)
    .bind("incidents")
    .bind("all")
    .bind(None::<DateTime<Utc>>)
    .bind(None::<DateTime<Utc>>)
    .bind(None::<String>)
    .bind(None::<String>)
    .bind(None::<String>)
    .bind(None::<String>)
    .bind(false)
    .fetch_one(&db.pool)
    .await
    .unwrap();
    let stats = &plan[0];
    assert_eq!(stats["Plan"]["Actual Rows"], rows);
    println!(
        "duty query plan rows={rows}, root={}, time_ms={}, shared_hits={}, temp_writes={}",
        stats["Plan"]["Node Type"],
        stats["Execution Time"],
        stats["Plan"]["Shared Hit Blocks"],
        stats["Plan"]["Temp Written Blocks"],
    );
    println!("duty EXPLAIN: {plan}");
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_freezes_201_ties_and_revisions_across_writes_and_replay() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let cluster = query.cluster_id;
    let mut expected = incidents(&db, auth.tenant_id, cluster, 201).await;
    // Same statement, timestamps, priority and deadlines. UUID alone breaks ties.
    expected.sort_unstable();
    let promoted = expected[200];
    let (sample, _) = evidence(&db, auth.tenant_id, cluster, promoted, 10).await;
    revision(&db, promoted, 1, &[sample], false).await;
    explain(&db, &auth, cluster, 201).await;
    let first = read(&db, &auth, cluster, json!({"view":"incidents","limit":50})).await;
    assert_eq!(space(&db, cluster, &first).await.0, 201);
    assert_counts(&first, &[("unacked", false, 201)]);
    assert_eq!(
        timestamp(&first, "expires_at") - timestamp(&first, "observed_at"),
        SNAPSHOT_TTL
    );

    let (inserted, ()) = tokio::join!(incidents(&db, auth.tenant_id, cluster, 1), async {
        sqlx::query("UPDATE sre_incidents SET severity='critical', title='changed', updated_at=now() WHERE id=$1")
            .bind(promoted)
            .execute(&db.pool)
            .await
            .unwrap();
        revision(&db, promoted, 2, &[sample], true).await;
    });

    let mut observed = Vec::new();
    let mut pages = Vec::new();
    let mut cursor = first["first_cursor"].clone();
    while !cursor.is_null() {
        assert!(pages.len() < 5, "cursor loop");
        let filters = json!({"view":"incidents", "cursor":cursor});
        let page = read(&db, &auth, cluster, filters.clone()).await;
        assert_eq!(page, read(&db, &auth, cluster, filters).await);
        if pages.is_empty() {
            assert_eq!(page, first);
        }
        assert_eq!(page["partial"], false);
        assert_eq!(page["counts"], first["counts"]);
        assert_eq!(page["observed_at"], first["observed_at"]);
        let batch = ids(&page);
        pages.push(batch.len());
        observed.extend(batch);
        cursor = page["next_cursor"].clone();
        if cursor.is_null() {
            let item = &page["items"][0];
            assert_eq!(item["title"], "fixture");
            assert_eq!(item["diagnosis_summary"]["revision_count"], 1);
            assert_eq!(item["diagnosis_summary"]["latest_diagnosis_partial"], false);
        }
    }
    assert_eq!(pages, [50, 50, 50, 50, 1]);
    assert_eq!(observed, expected);
    assert_eq!(observed.iter().collect::<BTreeSet<_>>().len(), 201);
    let refreshed = read(&db, &auth, cluster, json!({"view":"incidents","limit":200})).await;
    assert_counts(&refreshed, &[("critical_unacked", false, 1), ("unacked", false, 201)]);
    assert_eq!(ids(&refreshed)[0], promoted);
    assert_eq!(refreshed["items"][0]["title"], "changed");
    assert_eq!(refreshed["items"][0]["diagnosis_summary"]["revision_count"], 2);
    assert_eq!(
        refreshed["items"][0]["diagnosis_summary"]["latest_diagnosis_partial"],
        true
    );
    let last = read(
        &db,
        &auth,
        cluster,
        json!({"view":"incidents","cursor":refreshed["next_cursor"]}),
    )
    .await;
    assert!(ids(&last).contains(&inserted[0]));
    assert!(last["next_cursor"].is_null());
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_switches_view_and_group_without_refreshing_the_window_or_counts() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let cluster = query.cluster_id;
    let mut expected = incidents(&db, auth.tenant_id, cluster, 51).await;
    expected.sort_unstable();
    let needs = investigations(&db, &auth, cluster).await;
    let first = read(&db, &auth, cluster, json!({"mode":"follow"})).await;
    assert_eq!(ids(&first), expected[..8]);
    assert_counts(&first, &[("unacked", false, 51), ("needs_evidence", false, 8)]);
    let group = first["counts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["group"] == "needs_evidence")
        .unwrap();
    sqlx::query("UPDATE investigations SET status='closed' WHERE id=ANY($1)")
        .bind(&needs)
        .execute(&db.pool)
        .await
        .unwrap();
    let partition = read(
        &db,
        &auth,
        cluster,
        json!({"mode":"follow","cursor":group["first_cursor"]}),
    )
    .await;
    assert_eq!(ids(&partition), needs);
    assert!(partition["next_cursor"].is_null());
    assert_eq!(partition["first_cursor"], group["first_cursor"]);
    let page = read(
        &db,
        &auth,
        cluster,
        json!({"mode":"follow","view":"incidents","cursor":first["incidents_cursor"]}),
    )
    .await;
    assert_eq!(ids(&page), expected[..50]);
    assert_counts(&page, &[("unacked", false, 51)]);
    assert_eq!(page["first_cursor"], first["incidents_cursor"]);
    let tail = read(
        &db,
        &auth,
        cluster,
        json!({"mode":"follow","view":"incidents","cursor":page["next_cursor"]}),
    )
    .await;
    assert_eq!(ids(&tail), expected[50..]);
    for replay in [partition, page, tail] {
        for key in ["observed_at", "window_start", "window_end", "expires_at"] {
            assert_eq!(replay[key], first[key]);
        }
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_binds_scope_query_and_authority_and_rejects_modified_or_legacy_handles() {
    let db = database().await;
    let (mut auth, query) = scope(&db, 50).await;
    let selected = query.cluster_id;
    let other = cluster(&db, auth.tenant_id).await;
    auth.clusters.insert(other);
    incidents(&db, auth.tenant_id, selected, 2).await;
    let first = read(&db, &auth, selected, json!({"limit":1})).await;
    let cursor = first["next_cursor"].as_str().unwrap();
    let replay = json!({"cursor":cursor});
    for (key, value) in [
        ("mode", json!("follow")),
        ("view", json!("incidents")),
        ("owner", json!("other")),
        ("resource", json!("other")),
        ("severity", json!("critical")),
        ("status", json!("monitoring")),
        ("limit", json!(2)),
        ("history", json!(true)),
    ] {
        let mut filters = replay.clone();
        filters[key] = value;
        reject(&db, &auth, selected, filters, "duty_query_mismatch").await;
    }
    let prefix = &cursor[..cursor.len() - 1];
    let changed = format!("{prefix}{}", if cursor.ends_with('0') { '1' } else { '0' });
    for invalid in [changed, cursor[4..].to_owned(), cursor.replace("dq1.", "duty.")] {
        reject(&db, &auth, selected, json!({"cursor":invalid}), "duty_snapshot_expired").await;
    }
    let legacy = WorkflowListQuery {
        cluster_id: selected,
        cursor: Some(cursor.to_owned()),
        limit: None,
    };
    assert_eq!(legacy.cursor_uuid().unwrap_err().code(), "invalid_request");
    reject(&db, &auth, other, replay.clone(), "duty_scope_mismatch").await;
    let mut alien = auth.clone();
    alien.subject = "someone-else".into();
    reject(&db, &alien, selected, replay.clone(), "duty_snapshot_expired").await;
    alien = auth.clone();
    alien.tenant_id = TenantId::new();
    reject(&db, &alien, selected, replay.clone(), "duty_snapshot_expired").await;
    assert_eq!(ids(&read(&db, &auth, selected, replay.clone()).await).len(), 1);

    let mut changed = auth.clone();
    changed.roles.clear();
    reject(&db, &changed, selected, replay.clone(), "duty_scope_mismatch").await;
    reject(&db, &auth, selected, replay, "duty_snapshot_expired").await;

    let page = read(&db, &auth, selected, json!({})).await;
    let replay = json!({"cursor":page["first_cursor"]});
    changed = auth.clone();
    changed.clusters.remove(&selected);
    reject(&db, &changed, selected, replay.clone(), "cluster_not_allowed").await;
    reject(&db, &auth, selected, replay, "duty_snapshot_expired").await;
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_rechecks_unseen_evidence_and_investigations_before_releasing_any_page() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let selected = query.cluster_id;
    let mut expected = incidents(&db, auth.tenant_id, selected, 2).await;
    expected.sort_unstable();
    let needs = investigations(&db, &auth, selected).await;
    let (sample, _) = evidence(&db, auth.tenant_id, selected, expected[1], 10).await;
    revision(&db, expected[1], 1, &[sample], false).await;
    let page = read(&db, &auth, selected, json!({"limit":1})).await;
    assert_eq!(ids(&page), [expected[0]]);
    let replay = json!({"cursor":page["first_cursor"]});
    sqlx::query("DELETE FROM evidence_links WHERE evidence_id=$1")
        .bind(sample)
        .execute(&db.pool)
        .await
        .unwrap();
    reject(&db, &auth, selected, replay.clone(), "duty_scope_mismatch").await;
    reject(&db, &auth, selected, replay, "duty_snapshot_expired").await;

    // A new snapshot with genuinely unavailable citations carries no
    // protected evidence metadata and must remain replayable.
    let fresh = read(&db, &auth, selected, json!({"limit":1})).await;
    let replay = json!({"cursor":fresh["next_cursor"]});
    let next = read(&db, &auth, selected, replay.clone()).await;
    assert!(next["items"][0]["diagnosis_summary"]["observed_at"].is_null());
    sqlx::query("UPDATE investigations SET tenant_id=$1 WHERE id=$2")
        .bind(TenantId::new().as_uuid())
        .bind(needs[7])
        .execute(&db.pool)
        .await
        .unwrap();
    reject(&db, &auth, selected, replay.clone(), "duty_scope_mismatch").await;
    reject(&db, &auth, selected, replay, "duty_snapshot_expired").await;
}

async fn stored(db: &PostgresRepository, tenant: TenantId) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM duty_queue_snapshots WHERE tenant_id=$1")
        .bind(tenant.as_uuid())
        .fetch_one(&db.pool)
        .await
        .unwrap()
}

async fn backdate(db: &PostgresRepository, tenant: TenantId) {
    sqlx::query(
        "UPDATE duty_queue_snapshots SET observed_at=now() - interval '121 seconds',
             expires_at=now() - interval '1 second' WHERE tenant_id=$1",
    )
    .bind(tenant.as_uuid())
    .execute(&db.pool)
    .await
    .unwrap();
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_live_tool_preserves_the_reauthorized_root_inside_the_quota() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let selected = query.cluster_id;
    incidents(&db, auth.tenant_id, selected, 51).await;
    let filters = json!({"mode":"follow","view":"incidents"});
    let first = read(&db, &auth, selected, filters.clone()).await;
    assert!(first["next_cursor"].is_string());
    let mut tool = filters.clone();
    tool["preserve_cursor"] = first["first_cursor"].clone();
    let mut other = auth.clone();
    other.subject = "another-reader".into();
    reject(&db, &other, selected, tool.clone(), "duty_snapshot_expired").await;
    for (key, value, code) in [
        ("cursor", first["next_cursor"].clone(), "invalid_request"),
        ("history", json!(true), "invalid_request"),
        ("compare", json!(true), "invalid_request"),
        ("mode", json!("all"), "invalid_request"),
        ("owner", json!("another"), "duty_query_mismatch"),
        ("preserve_cursor", first["next_cursor"].clone(), "duty_query_mismatch"),
    ] {
        let mut invalid = tool.clone();
        invalid[key] = value;
        reject(&db, &auth, selected, invalid, code).await;
    }
    assert_eq!(stored(&db, auth.tenant_id).await, 1);
    sqlx::query("UPDATE sre_incidents SET title='live update' WHERE cluster_id=$1")
        .bind(selected.as_uuid())
        .execute(&db.pool)
        .await
        .unwrap();
    let refresh = || read(&db, &auth, selected, tool.clone());
    let (a, b, c, d) = tokio::join!(refresh(), refresh(), refresh(), refresh());
    for page in [a, b, c, d] {
        assert_eq!(page["items"][0]["title"], "live update");
        assert_ne!(page["first_cursor"], first["first_cursor"]);
    }
    assert_eq!(stored(&db, auth.tenant_id).await, 3);
    let mut replay = filters;
    replay["cursor"] = first["first_cursor"].clone();
    assert_eq!(read(&db, &auth, selected, replay.clone()).await, first);
    replay["cursor"] = first["next_cursor"].clone();
    let tail = read(&db, &auth, selected, replay.clone()).await;
    assert_eq!(ids(&tail).len(), 1);
    assert_ne!(tail["items"][0]["title"], "live update");
    assert_eq!(tail["observed_at"], first["observed_at"]);
    assert_eq!(tail["expires_at"], first["expires_at"]);

    // Losing even a later row invalidates the reference before another allocation.
    sqlx::query("UPDATE sre_incidents SET tenant_id=$1 WHERE id=$2")
        .bind(TenantId::new().as_uuid())
        .bind(ids(&tail)[0])
        .execute(&db.pool)
        .await
        .unwrap();
    reject(&db, &auth, selected, tool, "duty_scope_mismatch").await;
    reject(&db, &auth, selected, replay, "duty_snapshot_expired").await;
    assert_eq!(stored(&db, auth.tenant_id).await, 2);
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_enforces_concurrent_quota_and_expires_without_pinning_connections() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let selected = query.cluster_id;
    let first = read(&db, &auth, selected, json!({})).await;
    assert!(ids(&first).is_empty());
    assert!(first["next_cursor"].is_null());
    let refresh = || read(&db, &auth, selected, json!({}));
    tokio::join!(refresh(), refresh(), refresh(), refresh());
    assert_eq!(stored(&db, auth.tenant_id).await, 3);
    reject(
        &db,
        &auth,
        selected,
        json!({"cursor":first["first_cursor"]}),
        "duty_snapshot_expired",
    )
    .await;
    let mut other = auth.clone();
    other.subject = "another-reader".into();
    let page = read(&db, &other, selected, json!({})).await;
    assert_eq!(stored(&db, auth.tenant_id).await, 4);
    backdate(&db, auth.tenant_id).await;
    reject(
        &db,
        &other,
        selected,
        json!({"cursor":page["first_cursor"]}),
        "duty_snapshot_expired",
    )
    .await;
    assert_eq!(stored(&db, auth.tenant_id).await, 3);
    refresh().await;
    assert_eq!(stored(&db, auth.tenant_id).await, 1, "lazy cleanup");
    backdate(&db, auth.tenant_id).await;
    let current = read(&db, &other, selected, json!({})).await;
    let deleted = sweep(&db).await.unwrap();
    assert!((1..=256).contains(&deleted));
    assert_eq!(stored(&db, auth.tenant_id).await, 1);
    assert_eq!(
        current,
        read(&db, &other, selected, json!({"cursor":current["first_cursor"]})).await
    );
    // The fixture pool has two connections. Both must return to the pool
    // even while a snapshot is live, after expiry and after revocation.
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let _one = db.pool.acquire().await.unwrap();
        let _two = db.pool.acquire().await.unwrap();
    })
    .await
    .expect("no snapshot should retain a connection");
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_reports_truncation_at_row_and_byte_limits_with_a_narrower_read() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let cluster = query.cluster_id;
    let fixtures = incidents(&db, auth.tenant_id, cluster, 2002).await;
    let urgent = fixtures[2001];
    sqlx::query("UPDATE sre_incidents SET severity='critical' WHERE id=$1")
        .bind(urgent)
        .execute(&db.pool)
        .await
        .unwrap();
    explain(&db, &auth, cluster, MAX_ROWS as u64 + 1).await;
    let filters = json!({"view":"incidents","limit":200});
    let first = read(&db, &auth, cluster, filters.clone()).await;
    assert_eq!(space(&db, cluster, &first).await.0, 2000);
    assert_eq!(ids(&first)[0], urgent);
    assert_eq!(first["partial"], true);
    assert_eq!(first["warnings"], json!(["duty_snapshot_truncated_narrow_filters"]));
    assert_counts(&first, &[("critical_unacked", false, 1), ("unacked", false, 2001)]);
    let mut page = first;
    let mut seen = ids(&page);
    while page["next_cursor"].is_string() {
        assert!(seen.len() < MAX_ROWS);
        page = read(
            &db,
            &auth,
            cluster,
            json!({"view":"incidents","cursor":page["next_cursor"]}),
        )
        .await;
        assert_eq!(page["partial"], true);
        seen.extend(ids(&page));
    }
    assert_eq!(seen.len(), MAX_ROWS);
    assert_eq!(seen.iter().collect::<BTreeSet<_>>().len(), MAX_ROWS);

    sqlx::query("UPDATE sre_incidents SET title = repeat(chr(27979), 512) WHERE cluster_id=$1")
        .bind(cluster.as_uuid())
        .execute(&db.pool)
        .await
        .unwrap();
    let large = read(&db, &auth, cluster, filters).await;
    let (rows, bytes) = space(&db, cluster, &large).await;
    assert!((1..MAX_ROWS as i32).contains(&rows));
    assert!(bytes > 1_800_000);
    assert_eq!(ids(&large)[0], urgent);
    assert_eq!(large["partial"], true);
    assert_eq!(large["warnings"], json!(["duty_snapshot_truncated_narrow_filters"]));
    let narrow = read(&db, &auth, cluster, json!({"view":"incidents","severity":"critical"})).await;
    assert_eq!(ids(&narrow), [urgent]);
    assert_eq!(narrow["partial"], false);
    assert_eq!(narrow["warnings"], json!([]));
    assert!(narrow["next_cursor"].is_null());
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_duty_queue_compares_only_visible_follow_rows_without_moving_the_snapshot_or_allocating_slots() {
    let db = database().await;
    let (auth, query) = scope(&db, 50).await;
    let selected = query.cluster_id;
    let mut expected = incidents(&db, auth.tenant_id, selected, 51).await;
    expected.sort_unstable();
    let needs = investigations(&db, &auth, selected).await;
    let first = read(&db, &auth, selected, json!({"mode":"follow"})).await;
    let group = first["counts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["group"] == "unacked")
        .unwrap();
    let replay = json!({"mode":"follow","cursor":group["first_cursor"]});
    let frozen = read(&db, &auth, selected, replay.clone()).await;
    assert_eq!(ids(&frozen), expected[..8]);
    assert!(frozen.get("has_updates").is_none());
    let mut check = replay.clone();
    check["compare"] = json!(true);
    reject(
        &db,
        &auth,
        selected,
        json!({"mode":"follow","compare":true}),
        "invalid_request",
    )
    .await;
    reject(
        &db,
        &auth,
        selected,
        json!({"cursor":group["first_cursor"],"compare":true}),
        "invalid_request",
    )
    .await;

    // Other scopes and other partitions cannot influence the group flag.
    incidents(&db, TenantId::new(), selected, 1).await;
    sqlx::query("UPDATE investigations SET title='other group' WHERE id=$1")
        .bind(needs[0])
        .execute(&db.pool)
        .await
        .unwrap();
    for _ in 0..4 {
        let page = read(&db, &auth, selected, check.clone()).await;
        assert_eq!(page["has_updates"], false);
        assert_eq!(page["observed_at"], frozen["observed_at"]);
        assert_eq!(page["items"], frozen["items"]);
    }
    // Even a later-page edit preserving every count and sort key is detected.
    sqlx::query("UPDATE sre_incidents SET title='new content outside the visible page' WHERE id=$1")
        .bind(expected[50])
        .execute(&db.pool)
        .await
        .unwrap();
    let mut changed = read(&db, &auth, selected, check.clone()).await;
    assert_eq!(
        changed.as_object_mut().unwrap().remove("has_updates"),
        Some(json!(true))
    );
    assert_eq!(changed, frozen);
    assert_eq!(read(&db, &auth, selected, replay).await, frozen);
    assert_eq!(stored(&db, auth.tenant_id).await, 1);
    sqlx::query("UPDATE sre_incidents SET tenant_id=$1 WHERE id=$2")
        .bind(TenantId::new().as_uuid())
        .bind(expected[50])
        .execute(&db.pool)
        .await
        .unwrap();
    reject(&db, &auth, selected, check, "duty_scope_mismatch").await;
    assert_eq!(stored(&db, auth.tenant_id).await, 0);
}
