// Copyright 2023 The RocketMQ Rust Authors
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

use super::*;
use crate::evidence::{EvidenceBlobStore, EvidenceService};
use rocketmq_sre_contracts::{
    CorrelationId, EvidenceContent, EvidenceExposure, EvidenceQuery, EvidenceSnapshot, QueryId, current_evidence_schema,
};
use rocketmq_sre_core::diagnostics::packs::compare_namesrv_route_content;
use serde_json::{Value, json};

async fn scope(repo: &PostgresRepository, tenant: TenantId) -> (AuthContext, IncidentId, ClusterId) {
    let cluster = ClusterId::new();
    let id = IncidentId::new();
    sqlx::query("INSERT INTO clusters(id,tenant_id,external_cluster_key,environment,region,rocketmq_version,deployment_mode,owner_name,
        requested_access_profile,effective_access_profile,onboarding_state) VALUES($1,$2,$3,'test','local','test','docker','observer','read_only','read_only','ready_read_only')")
        .bind(cluster.as_uuid()).bind(tenant.to_string()).bind(cluster.to_string()).execute(&repo.pool).await.unwrap();
    sqlx::query("INSERT INTO sre_incidents(id,tenant_id,cluster_id,title,resource,symptom_family,fingerprint,status,workflow_checkpoint,created_by_subject,created_at,updated_at)
        VALUES($1,$2,$3,'Route divergence','topic/orders','namesrv_route',$4,'monitoring','{}','observer',NOW(),NOW())")
        .bind(id.as_uuid()).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(format!("route-{id}")).execute(&repo.pool).await.unwrap();
    (
        AuthContext {
            tenant_id: tenant,
            subject: "route-reader".into(),
            clusters: [cluster].into_iter().collect(),
            roles: ["operator".into()].into_iter().collect(),
        },
        id,
        cluster,
    )
}

fn shift_times(v: &mut Value, by: Duration) {
    match v {
        Value::String(text) => {
            if let Ok(t) = text.parse::<DateTime<Utc>>() {
                *text = (t + by).to_rfc3339();
            }
        }
        Value::Array(a) => a.iter_mut().for_each(|item| shift_times(item, by)),
        Value::Object(o) => o.values_mut().for_each(|item| shift_times(item, by)),
        _ => {}
    }
}

fn sample(tenant: TenantId, cluster: ClusterId, at: DateTime<Utc>, change: &str) -> EvidenceSnapshot {
    let mut v: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/diagnostics/namesrv-route-observation.v1.json"
    ))
    .unwrap();
    let origin_time: DateTime<Utc> = v["collected_at"].as_str().unwrap().parse().unwrap();
    shift_times(&mut v, at - origin_time);
    v["tenant_id"] = json!(tenant);
    v["cluster_id"] = json!(cluster);
    let mut known_bytes = 0;
    let mut unknown_responses = 0;
    for round in v["rounds"].as_array_mut().unwrap() {
        let baseline = round["peers"][0]["route"].clone();
        for (n, peer) in round["peers"].as_array_mut().unwrap().iter_mut().enumerate() {
            known_bytes += peer["configuration"]["received_body_bytes"].as_u64().unwrap();
            let route = &mut peer["route"];
            let t = route["finished_at"]
                .as_str()
                .unwrap()
                .parse::<DateTime<Utc>>()
                .unwrap()
                .timestamp_millis();
            route["status"] = baseline["status"].clone();
            route["received_body_bytes"] = baseline["received_body_bytes"].clone();
            route["reason_code"] = baseline["reason_code"].clone();
            route["normalized"] = baseline["normalized"].clone();
            if n == 1 && change != "equal" {
                route["normalized"]["queues"]["broker-a"]["read_queue_nums"] = json!(8);
            }
            if change == "missing" && n == 1 {
                route["status"] = json!("unavailable");
                route["reason_code"] = json!("source_unavailable");
                route["received_body_bytes"] = Value::Null;
                route["normalized"] = Value::Null;
            }
            if change != "legacy" && route["status"] == "found" {
                let tag = match (n, change) {
                    (0, "restarted") => 'c',
                    (0, _) => 'a',
                    _ => 'b',
                };
                route["source_origin_v1"] = json!({
                    "instance": format!("sha256:{}", tag.to_string().repeat(64)),
                    "generation": if change == "rewound" { 3 } else { 7 },
                    "published_at_ms": t - 60000,
                    "sampled_at_ms": t,
                    "oldest_broker_refresh_ms": t - 2000,
                    "newest_broker_refresh_ms": t - 1000,
                    "broker_endpoints": 1
                });
            }
            if let Some(bytes) = route["received_body_bytes"].as_u64() {
                known_bytes += bytes;
            } else {
                unknown_responses += 1;
            }
        }
    }
    v["read_statistics"]["known_received_body_bytes"] = json!(known_bytes);
    v["read_statistics"]["accepted_body_bytes"] = json!(known_bytes);
    v["read_statistics"]["unknown_response_byte_count"] = json!(unknown_responses);
    v["comparison"] = compare_namesrv_route_content(&v).unwrap().comparison_json();
    let query = EvidenceQuery {
        query_id: QueryId::new(),
        correlation_id: CorrelationId::new(),
        tenant_id: tenant,
        cluster_id: cluster,
        source: "admin-query".into(),
        resource: "namesrv-route/orders".into(),
        time_range: TimeRange {
            start: v["requested_window"]["start"].as_str().unwrap().parse().unwrap(),
            end: v["requested_window"]["end"].as_str().unwrap().parse().unwrap(),
        },
    };
    let mut snapshot =
        EvidenceSnapshot::capture(query, current_evidence_schema(), at, EvidenceContent::Inline(v)).unwrap();
    snapshot.exposure = EvidenceExposure::AdminRpc;
    snapshot.freshness_seconds = 1;
    snapshot
}

#[test]
fn route_history_requires_continuous_peer_identity_and_nondecreasing_generation() {
    let tenant = TenantId::new();
    let cluster = ClusterId::new();
    let start = Utc::now() - Duration::minutes(1);
    let end = start + Duration::minutes(2);
    let point = |seconds, kind| {
        observation::project(
            &sample(tenant, cluster, start + Duration::seconds(seconds), kind),
            start,
            end,
        )
        .unwrap()
    };
    for transition in ["restarted", "rewound"] {
        assert_eq!(
            observation::classify(&[point(5, "different"), point(10, transition)]),
            "incomplete"
        );
    }
    assert_eq!(
        observation::classify(&[point(5, "different"), point(10, "different")]),
        "stable_difference"
    );
}

#[tokio::test]
#[ignore = "uses a disposable PostgreSQL database and the digest-verified evidence blob path"]
async fn postgres_nameserver_route_history_replays_actual_capture_windows_and_isolates_same_topics() {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let repo = PostgresRepository::connect(&url, 5).await.unwrap();
    let service = EvidenceService::new(repo.clone(), EvidenceBlobStore::in_memory(1));
    let tenant = TenantId::new();
    let (mut actor, id, cluster) = scope(&repo, tenant).await;
    let (other, other_id, foreign) = scope(&repo, tenant).await;
    actor.clusters.insert(foreign);
    let now = DateTime::from_timestamp_millis(Utc::now().timestamp_millis()).unwrap();
    let t = now - Duration::hours(1);
    let mut q = HistoryQuery {
        cluster_id: cluster,
        topic: "orders".into(),
        start: t - Duration::seconds(2),
        end: t + Duration::seconds(2),
    };
    let persist = |s| service.persist_cluster(&actor, s);
    let h = persist(sample(tenant, cluster, t, "different")).await.unwrap();
    assert!(matches!(h.content, EvidenceContent::Reference(_)));
    let different = read(&repo, &service, &actor, id, &q, now).await.unwrap();
    assert_eq!(different.state, "stable_difference");
    assert_eq!(different.points[0].evidence_id, h.evidence_id);
    service
        .persist_cluster(&other, sample(tenant, foreign, t, "equal"))
        .await
        .unwrap();
    assert_eq!(
        read(&repo, &service, &actor, id, &q, now).await.unwrap().points.len(),
        1
    );
    q.cluster_id = foreign;
    assert!(read(&repo, &service, &actor, id, &q, now).await.is_err());
    assert_eq!(
        read(&repo, &service, &actor, other_id, &q, now).await.unwrap().state,
        "equal"
    );
    q.cluster_id = cluster;
    persist(sample(tenant, cluster, t + Duration::seconds(4), "equal"))
        .await
        .unwrap();
    q.end = t + Duration::seconds(5);
    assert_eq!(
        read(&repo, &service, &actor, id, &q, now).await.unwrap().state,
        "transient_change"
    );
    persist(sample(tenant, cluster, t + Duration::seconds(7), "missing"))
        .await
        .unwrap();
    q.end = t + Duration::seconds(8);
    assert_eq!(
        read(&repo, &service, &actor, id, &q, now).await.unwrap().state,
        "incomplete"
    );
    let live = persist(sample(tenant, cluster, now - Duration::seconds(10), "legacy"))
        .await
        .unwrap();
    q.start = t - Duration::minutes(45);
    q.end = t - Duration::minutes(40);
    let fallback = read(&repo, &service, &actor, id, &q, now).await.unwrap();
    assert_eq!(fallback.state, "current_only");
    assert!(fallback.points.is_empty());
    assert_eq!(fallback.current.unwrap().evidence_id, live.evidence_id);
    q.start = now - Duration::days(32);
    q.end = now - Duration::days(31);
    assert_eq!(
        read(&repo, &service, &actor, id, &q, now).await.unwrap().state,
        "history_expired"
    );
    q.start = t - Duration::minutes(16);
    q.end = t - Duration::minutes(14);
    for i in 0..=MAX_POINTS {
        let at = t - Duration::minutes(15) + Duration::seconds(i as i64);
        persist(sample(tenant, cluster, at, "equal")).await.unwrap();
    }
    let capped = read(&repo, &service, &actor, id, &q, now).await.unwrap();
    assert!(capped.truncated);
    assert_eq!(capped.points.len(), MAX_POINTS);
    assert_eq!(capped.state, "incomplete");
    q.topic = "unrelated".into();
    assert!(read(&repo, &service, &actor, id, &q, now).await.is_err());
}
