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
use crate::evidence::PersistEvidenceRequest;
use crate::inspection::InspectionService;
use crate::orchestrator::OrchestratorService;
use crate::workflow::InspectionCreateRequest;

const BILLING: &str = "consumer-lag/billing/orders";
const SEARCH: &str = "consumer-lag/search/orders";

fn lag_content() -> serde_json::Value {
    json!({"total_lag":0,"lag_slope_per_min":0,"queue_skew_ratio":1,"consume_rate_per_sec":2,"produce_rate_per_sec":2})
}

async fn seed_incident(f: &Fixture) -> IncidentId {
    let id = IncidentId::new();
    sqlx::query(
        "INSERT INTO sre_incidents (id,tenant_id,cluster_id,title,resource,symptom_family,fingerprint,status,
             created_by_subject,created_at,updated_at)
         VALUES ($1,$2,$3,'Lag','consumer_group:billing/orders','consumer_lag',$4,'new',
             'fixture',NOW()-INTERVAL '1 minute',NOW())",
    )
    .bind(id.as_uuid())
    .bind(f.auth.tenant_id.as_uuid())
    .bind(f.request.scope.cluster_id.as_uuid())
    .bind(id.to_string())
    .execute(&f.repository.pool)
    .await
    .unwrap();
    id
}

async fn link(f: &Fixture, id: IncidentId, sample: EvidenceSnapshot) -> EvidenceSnapshot {
    f.state
        .evidence
        .persist(
            &f.auth,
            PersistEvidenceRequest {
                investigation_id: None,
                incident_id: Some(id),
                evidence: sample,
            },
        )
        .await
        .unwrap()
}

async fn inspect(f: &Fixture) -> (InspectionRun, serde_json::Value, Vec<uuid::Uuid>) {
    let service =
        InspectionService::new(f.repository.clone(), f.state.workflow.clone(), f.state.evidence.clone()).unwrap();
    let view = service
        .create(
            &f.auth,
            &InspectionCreateRequest {
                cluster_id: f.request.scope.cluster_id,
                template: InspectionTemplate::Consumer,
                schedule: None,
            },
            CorrelationId::new(),
        )
        .await
        .unwrap();
    let (value, ids) = sqlx::query_as(
        "SELECT output,input_evidence_ids FROM diagnostic_pack_runs
         WHERE inspection_run_id=$1 AND pack_id='consumer-lag.v2'",
    )
    .bind(view.run.id.as_uuid())
    .fetch_one(&f.repository.pool)
    .await
    .unwrap();
    (view.run, value, ids)
}

fn orchestrator(f: &Fixture) -> OrchestratorService {
    OrchestratorService::new(
        f.state.workflow.clone(),
        f.state.evidence.clone(),
        f.state.observability.clone(),
    )
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL and durable connector fixtures"]
async fn postgres_scoped_evidence_billing_gap_matches_incident_inspection_and_dispatched_run() {
    let (mut f, principal, session) = prepared().await;
    let end = Utc::now() - chrono::Duration::seconds(1);
    f.request.scope.time_range = TimeRange::new(end - chrono::Duration::seconds(30), end).unwrap();
    f.request.scope.resource = Some(InvestigationResource {
        kind: ResourceKind::ConsumerGroup,
        key: "billing/orders".into(),
    });
    f.request.packs = vec![InvestigationPackRef {
        pack_id: "consumer-lag.v2".into(),
        pack_version: "2.0.0".into(),
    }];
    let run_id = f.create().await.run.id;
    let owner = RuntimeContext::from_current("scoped-evidence-regression").service_context("dispatch");
    let drive = f.state.investigation_runs.dispatch_one(owner.task_group(), run_id);
    let wire = async {
        let mut sequence = 0;
        for resource in [BILLING, "consumer-runtime/billing"] {
            let envelope = next_query(&f, &principal, session, sequence).await;
            assert_eq!(envelope.query.resource, resource);
            sequence = envelope.sequence;
            let mut sample = EvidenceSnapshot::capture(
                envelope.query.clone(),
                current_evidence_schema(),
                end,
                EvidenceContent::Inline(json!({"total_lag":7})),
            )
            .unwrap();
            sample.partial = true;
            sample.coverage = CoverageStatus::Partial;
            respond(&f, &principal, &envelope, sample).await;
        }
        sequence
    };
    let (result, after) = tokio::time::timeout(Duration::from_secs(15), async { tokio::join!(drive, wire) })
        .await
        .unwrap();
    result.unwrap();
    let run = f.state.investigation_runs.get(&f.auth, run_id).await.unwrap();
    assert_eq!(charged_reads(&run), 2);
    assert_eq!(run.status, InvestigationRunStatus::Inconclusive);
    let saved = f
        .repository
        .investigation_run_revision(&f.auth, run.id, run.pack_results[0].run_revision_id)
        .await
        .unwrap();
    let required = saved
        .requirements
        .iter()
        .find(|item| item.id == "consumer-lag")
        .unwrap();
    assert_eq!(required.quality, DiagnosticEvidenceQuality::Partial);
    assert_eq!(required.reason_code, "required_fields_missing");
    assert_eq!(required.evidence_ids.len(), 1);
    let newer = f.state.evidence.get(&f.auth, required.evidence_ids[0]).await.unwrap();
    let incident = seed_incident(&f).await;
    assert_eq!(link(&f, incident, newer.clone()).await.evidence_id, newer.evidence_id);
    for (resource, offset) in [(BILLING, -1), (SEARCH, 0)] {
        let mut row = newer.clone();
        row.query_id = QueryId::new();
        row.evidence_id = EvidenceId::new();
        row.resource = resource.into();
        row.observed_at += chrono::Duration::seconds(offset);
        row.partial = false;
        row.coverage = CoverageStatus::Available;
        row.content = EvidenceContent::Inline(lag_content());
        row.content_hash = row.compute_content_hash().unwrap();
        link(&f, incident, row).await;
    }
    let receipt = orchestrator(&f)
        .diagnose(&f.auth, incident, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(receipt.budget.tool_calls_used, 1);
    assert_eq!(receipt.revision.status, IncidentStatus::NeedsEvidence);
    assert_eq!(receipt.revision.evidence_ids, [newer.evidence_id]);
    let (_, inspection, _) = inspect(&f).await;
    let objects = inspection["objects"].as_array().unwrap();
    let billing = objects.iter().find(|row| row["resource"] == BILLING).unwrap();
    let search = objects.iter().find(|row| row["resource"] == SEARCH).unwrap();
    assert_eq!(billing["partial"], true);
    assert_eq!(search["partial"], false);
    assert_eq!(search["status"], "healthy");
    for decision in [
        &receipt.revision.rule_result["evidence_selection"]["requirements"][0],
        &billing["requirements"][0],
    ] {
        assert_eq!(decision["quality"], "partial");
        assert_eq!(decision["reason_code"], required.reason_code);
        assert_eq!(decision["evidence_ids"], json!(required.evidence_ids));
        assert_eq!(decision["missing_fields"], json!(required.missing_fields));
        assert!(decision["rule_input"].is_null());
    }

    // Re-enable the channel. Neither the other group nor the old green
    // observation suppresses the one required refresh.
    let live = orchestrator(&f).with_connector_channel(f.state.connector_channel.clone());
    let refresh = live.diagnose(&f.auth, incident, CorrelationId::new());
    let peer = async {
        let mut sequence = after;
        for resource in [BILLING, "consumer-runtime/billing"] {
            let envelope = next_query(&f, &principal, session, sequence).await;
            assert_eq!(envelope.query.resource, resource);
            sequence = envelope.sequence;
            // A newly collected point is outside the already ended window.
            let sample = EvidenceSnapshot::capture(
                envelope.query.clone(),
                current_evidence_schema(),
                Utc::now(),
                EvidenceContent::Inline(lag_content()),
            )
            .unwrap();
            respond(&f, &principal, &envelope, sample).await;
        }
    };
    let (response, ()) = tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(refresh, peer) })
        .await
        .unwrap();
    let response = response.unwrap();
    assert_eq!(response.budget.tool_calls_used, 3);
    assert_eq!(response.revision.status, IncidentStatus::NeedsEvidence);
    assert_eq!(
        response.revision.rule_result["evidence_selection"]["requirements"][0]["evidence_ids"],
        json!([newer.evidence_id])
    );
    assert_eq!(
        response.revision.rule_result["evidence_selection"]["requirements"][1]["reason_code"],
        "instant_observation_outside_requested_window"
    );
    owner.task_group().cancel();
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL"]
async fn postgres_scoped_evidence_limit_201_never_certifies_an_unseen_target_or_hides_incident_evidence() {
    let f = fixture().await;
    let incident = seed_incident(&f).await;
    let at = Utc::now();
    let mut oldest = None;
    for i in 0..=200 {
        let resource = match i {
            0 => BILLING.to_owned(),
            1 => SEARCH.to_owned(),
            _ => format!("broker-runtime/unrelated-{i}"),
        };
        let mut row = EvidenceSnapshot::capture(
            EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id: f.auth.tenant_id,
                cluster_id: f.request.scope.cluster_id,
                source: "rocketmq-mcp".into(),
                resource,
                time_range: TimeRange::new(at - chrono::Duration::minutes(1), at).unwrap(),
            },
            current_evidence_schema(),
            at - chrono::Duration::milliseconds(201 - i),
            EvidenceContent::Inline(lag_content()),
        )
        .unwrap();
        row.partial = i > 1;
        let saved = link(&f, incident, row).await;
        if i == 0 {
            oldest = Some(saved.evidence_id);
        }
    }
    let oldest = oldest.unwrap();
    let (run, inspection, ids) = inspect(&f).await;
    assert_eq!(run.status, InspectionStatus::NeedsEvidence);
    assert_eq!(inspection["truncated"], true);
    assert_eq!(inspection["status"], "inconclusive");
    assert_eq!(inspection["objects"].as_array().unwrap().len(), 1);
    assert_eq!(inspection["objects"][0]["resource"], SEARCH);
    assert_eq!(inspection["objects"][0]["status"], "healthy");
    assert_eq!(ids.len(), 1);
    assert!(!ids.contains(&oldest.as_uuid()));
    let receipt = orchestrator(&f)
        .diagnose(&f.auth, incident, CorrelationId::new())
        .await
        .unwrap();
    assert_eq!(receipt.revision.evidence_ids, [oldest]);
    assert_eq!(receipt.revision.status, IncidentStatus::Monitoring);
    assert!(!receipt.revision.partial);
    assert_eq!(receipt.revision.rule_result["evidence_selection"]["truncated"], false);
}
