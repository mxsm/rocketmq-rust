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

use super::*;
use crate::{
    PostgresRepository,
    api::{CapabilityDocuments, build_router},
    auth::AuthContext,
    coverage::postgres_tests::seed_revision_with_pack,
};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::json;
use tower::ServiceExt;

const FIELD: &str = "send-latency.proxy_exact_topic_latency";
const PACK: &str = "send-latency.v2";

#[test]
fn collection_failure_expiry_and_missing_generation_are_independent() {
    let registry = full_registry().unwrap();
    let pack = registry.resolve(PACK).unwrap();
    let req = &pack.required_evidence()[0];
    let now = Utc::now();
    let receipt = json!({"source":"prometheus","resource":"send-latency/orders",
        "refs":[{"requirement_id":req.key,"pack":{"pack_id":PACK,"pack_version":pack.version().to_string()}}]});
    let sample = |receipt: Value, expired: bool| Sample {
        subject: None,
        parent: None,
        intent: None,
        evidence: json!([{"id":Uuid::new_v4(),"source":"prometheus","resource":"send-latency/orders","start":now,"end":now,"expired":expired}]),
        reads: json!([receipt]),
        window: Some(TimeRange::new(now, now).unwrap()),
    };
    for (denied, failure, status) in [
        (true, "source_rejected", "unauthorized"),
        (false, "source_rejected", "rejected"),
        (false, "source_unavailable", "unavailable"),
    ] {
        let mut proof = receipt.clone();
        proof["denied"] = json!(denied);
        proof["failure"] = json!(failure);
        let result = sample(proof, false).task(pack, req, FIELD, "missing");
        assert_eq!(result.status, status);
        assert_eq!(result.owner, "Proxy");
        assert!(result.source_generation.is_none());
        assert_eq!(result.next_read.unwrap().resource, "send-latency/orders");
    }
    assert_eq!(
        sample(receipt.clone(), true).task(pack, req, FIELD, "missing").status,
        "expired"
    );
    assert_eq!(
        sample(receipt.clone(), false).task(pack, req, FIELD, "stale").status,
        "stale"
    );
    assert_eq!(
        sample(receipt, false).task(pack, req, FIELD, "unsupported").status,
        "unsupported"
    );
}

#[tokio::test]
#[ignore = "requires an isolated PostgreSQL database and local object store"]
async fn saved_run_and_conversation_gaps_count_scoped_incidents_once() {
    let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let repo = PostgresRepository::connect(&url, 3).await.unwrap();
    let tenant = TenantId::new();
    let cluster = ClusterId::new();
    let other = ClusterId::new();
    for id in [cluster, other] {
        sqlx::query("INSERT INTO clusters (id,tenant_id,external_cluster_key,environment,region,rocketmq_version,deployment_mode,owner_name,requested_access_profile,effective_access_profile,onboarding_state) VALUES($1,$2,$3,'dev','local','5','test','qa','read_only','read_only','ready_read_only')")
          .bind(id.as_uuid()).bind(tenant.to_string()).bind(format!("evidence-task-{id}")).execute(&repo.pool).await.unwrap();
    }
    let auth = AuthContext {
        tenant_id: tenant,
        subject: "gap-reader".into(),
        clusters: BTreeSet::from([cluster, other]),
        roles: BTreeSet::from(["rocketmq:read".into()]),
    };
    let (incident_a, incident_b) = (Uuid::new_v4(), Uuid::new_v4());
    for id in [incident_a, incident_b] {
        sqlx::query("INSERT INTO sre_incidents(id,tenant_id,cluster_id,title,symptom_family,fingerprint,status,created_by_subject,created_at,updated_at) VALUES($1,$2,$3,'Gap','gap','test','new','qa',now(),now())")
          .bind(id).bind(tenant.as_uuid()).bind(cluster.as_uuid()).execute(&repo.pool).await.unwrap();
    }
    let mut selected = None;
    for (id, link) in [
        (cluster, Some(incident_a)),
        (cluster, Some(incident_a)),
        (cluster, Some(incident_b)),
        (cluster, None),
        (other, None),
    ] {
        let (parent, revision, _) = seed_revision_with_pack(&repo, &auth, id, &[], (PACK, "2.0.0")).await;
        sqlx::query("UPDATE investigations SET incident_id=$2 WHERE id=$1")
            .bind(parent.as_uuid())
            .bind(link)
            .execute(&repo.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE investigation_diagnosis_revisions SET rule_result=$2 WHERE id=$1")
            .bind(revision.as_uuid())
            .bind(json!({"missing_required_evidence":[FIELD],"findings":[{"missing_evidence":[FIELD]}]}))
            .execute(&repo.pool)
            .await
            .unwrap();
        sqlx::query("UPDATE conversation_turns t SET query_intent=$2 FROM investigation_diagnosis_revisions r WHERE t.id=r.turn_id AND r.id=$1")
            .bind(revision.as_uuid()).bind(json!({"source":"prometheus","resource":"send-latency/orders"})).execute(&repo.pool).await.unwrap();
        if id == cluster {
            selected = Some((parent, revision));
        }
    }
    let (parent, _) = selected.unwrap();
    let (run, rev, step, attempt) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    let now = Utc::now();
    let window = TimeRange::new(now - Duration::minutes(2), now).unwrap();
    let scope = json!({"tenant_id":tenant,"cluster_id":cluster,"investigation_id":parent,"resource":{"kind":"topic","key":"orders"},"time_range":window});
    let pack = json!({"pack_id":PACK,"pack_version":"2.0.0"});
    sqlx::query("INSERT INTO investigation_runs(id,tenant_id,cluster_id,investigation_id,run_snapshot,revision,status,created_at,updated_at) VALUES($1,$2,$3,$4,$5,'1','inconclusive',$6,$6)")
        .bind(run).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(parent.as_uuid()).bind(json!({"id":run,"initial_scope":scope,"revision":"1","status":"inconclusive","steps":[]})).bind(now).execute(&repo.pool).await.unwrap();
    sqlx::query("INSERT INTO investigation_run_revisions(id,tenant_id,cluster_id,investigation_id,run_id,step_id,attempt_id,revision_snapshot,created_at) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9)")
        .bind(rev).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(parent.as_uuid()).bind(run).bind(step).bind(attempt)
        .bind(json!({"id":rev,"run_id":run,"scope":scope,"pack":pack,"step_id":step,"attempt_id":attempt,"evidence_ids":[],
              "requirements":[{"id":"send-latency","quality":"stale","missing_fields":[FIELD]}]})).bind(now).execute(&repo.pool).await.unwrap();
    let proof = json!({"scope":scope,"requirement":{"requirement_id":"send-latency","pack":pack},"consumers":[],
           "query":{"source":"prometheus","resource":"send-latency/orders","time_range":window,"tenant_id":tenant,"cluster_id":cluster,"query_id":Uuid::new_v4(),"correlation_id":Uuid::new_v4()}});
    sqlx::query("INSERT INTO investigation_run_reads(tenant_id,run_id,attempt_id,read_snapshot,recorded_at) VALUES($1,$2,$3,$4,$5)")
        .bind(tenant.as_uuid()).bind(run).bind(Uuid::new_v4()).bind(proof).bind(now).execute(&repo.pool).await.unwrap();
    let router = build_router(
        repo.clone(),
        CapabilityDocuments::embedded().unwrap(),
        "evidence-task-qualification-local-token",
    )
    .unwrap();
    let request = |tenant: TenantId, uri: String| {
        Request::builder()
            .uri(uri)
            .header("authorization", "Bearer evidence-task-qualification-local-token")
            .header("x-rocketmq-tenant", tenant.to_string())
            .header("x-rocketmq-clusters", cluster.to_string())
            .header("x-rocketmq-subject", "gap-reader")
            .body(Body::empty())
            .unwrap()
    };
    let path = format!("/v1/capabilities/evidence-tasks?cluster_id={cluster}");
    for uri in [
        path.clone(),
        format!("{path}&investigation_id={parent}&revision_id={rev}"),
    ] {
        let res = router.clone().oneshot(request(tenant, uri)).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let page: Value = serde_json::from_slice(&to_bytes(res.into_body(), 65536).await.unwrap()).unwrap();
        let task = &page["tasks"][0];
        assert_eq!(page["tasks"].as_array().unwrap().len(), 1);
        assert_eq!(task["field"], FIELD);
        assert_eq!(task["known_incidents"], 2);
        assert_eq!(task["unlinked_investigations"], 1);
        assert_eq!(task["status"], "stale");
        assert_eq!(task["next_read"]["resource"], "send-latency/orders");
        assert_eq!(task["next_read"]["limit"], 5);
        assert!(task["source_generation"].is_null());
        assert_eq!(page["partial"], false);
    }
    let stamp = |at: DateTime<Utc>| at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true);
    for (from, to, clipped, count) in [
        (now - Duration::days(9), now, true, 1),
        (now - Duration::days(2), now - Duration::days(1), false, 0),
    ] {
        let uri = format!("{path}&window_start={}&window_end={}", stamp(from), stamp(to));
        let res = router.clone().oneshot(request(tenant, uri)).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let page: Value = serde_json::from_slice(&to_bytes(res.into_body(), 65536).await.unwrap()).unwrap();
        assert_eq!(page["partial"], clipped);
        assert_eq!(page["tasks"].as_array().unwrap().len(), count);
    }
    for (who, uri, status) in [
        (TenantId::new(), path.clone(), StatusCode::FORBIDDEN),
        (
            tenant,
            format!("/v1/capabilities/evidence-tasks?cluster_id={other}"),
            StatusCode::FORBIDDEN,
        ),
        (
            tenant,
            format!("{path}&investigation_id={parent}&revision_id={}", Uuid::new_v4()),
            StatusCode::NOT_FOUND,
        ),
        (tenant, format!("{path}&revision_id={rev}"), StatusCode::BAD_REQUEST),
    ] {
        let res = router.clone().oneshot(request(who, uri)).await.unwrap();
        assert_eq!(res.status(), status);
    }
}
