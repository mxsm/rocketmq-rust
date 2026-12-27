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

use std::time::Duration;

use rocketmq_sre_contracts::{EvidenceExposure, InspectionTemplate};

use super::*;
use crate::connector_channel::{ConnectorCommand, PollRequest};
use crate::evidence::diagnostic::ContentBudget;
use crate::inspection::InspectionService;
use crate::workflow::InspectionCreateRequest;

async fn command_count(f: &Fixture) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM connector_channel_commands
         JOIN connector_channel_sessions USING(session_id) WHERE cluster_id=$1",
    )
    .bind(f.cluster.as_uuid())
    .fetch_one(&f.repo.pool)
    .await
    .unwrap()
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL and a durable connector"]
async fn postgres_scoped_evidence_cancelled_wait_is_fenced_without_holding_the_incident_lock() {
    let f = Fixture::new().await;
    let id = f
        .seed_incident("needs_evidence", "consumer_lag", "Lag", "consumer_group:billing/orders")
        .await;
    let channel = f.service.connector_channel.as_ref().unwrap();
    let session = channel
        .status(f.auth.tenant_id, f.cluster)
        .await
        .unwrap()
        .unwrap()
        .session_id;
    let principal = ConnectorPrincipal {
        subject: format!("selection-{}", f.cluster),
        issuer: "selection-fixture".into(),
    };
    let poll = PollRequest {
        schema: channel_schema(),
        session_id: session,
        after_sequence: 0,
        wait_millis: 5000,
        max_commands: 1,
    };
    let wait = async {
        let response = channel.poll(&principal, session, &poll).await.unwrap();
        let [ConnectorCommand::Query { envelope }] = response.commands.as_slice() else {
            panic!("expected one billing query")
        };
        assert_eq!(envelope.query.resource, "consumer-lag/billing/orders");
        // A separate connection can acquire the row while the connector is waiting.
        let mut tx = f.repo.pool.begin().await.unwrap();
        sqlx::query("SELECT id FROM sre_incidents WHERE id=$1 FOR UPDATE NOWAIT")
            .bind(id.as_uuid())
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        tx.rollback().await.unwrap();
    };
    tokio::time::timeout(Duration::from_secs(8), async {
        tokio::select! {
            () = wait => {},
            response = f.service.diagnose(&f.auth,id,CorrelationId::new()) => panic!("diagnosis did not wait: {response:?}"),
        }
    }).await.unwrap();
    let state = f.service.workflow.incident(&f.auth, id).await.unwrap();
    assert_eq!(state.incident.status, IncidentStatus::NeedsEvidence);
    assert!(state.diagnosis_revisions.is_empty());
    let error = f.service.diagnose(&f.auth, id, CorrelationId::new()).await.unwrap_err();
    assert_eq!(error.failure(), ControlPlaneFailure::Conflict);
    assert_eq!(command_count(&f).await, 1);
    // Expiry is controlled by the database clock, not a test sleep.
    sqlx::query(
        "UPDATE sre_incidents SET workflow_checkpoint = workflow_checkpoint ||
        jsonb_build_object('diagnosis_until', NOW() - INTERVAL '1 second') WHERE id=$1",
    )
    .bind(id.as_uuid())
    .execute(&f.repo.pool)
    .await
    .unwrap();
    let token = f
        .service
        .workflow
        .reserve_diagnosis(&f.auth, &state.incident)
        .await
        .unwrap();
    let stale = f
        .repo
        .persist_diagnosis_revision(
            &f.auth,
            id,
            Some(Uuid::new_v4()),
            IncidentStatus::Monitoring,
            json!({}),
            json!([]),
            vec![],
            false,
            None,
            "rules_only",
            CorrelationId::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(stale.failure(), ControlPlaneFailure::Conflict);
    f.repo
        .persist_diagnosis_revision(
            &f.auth,
            id,
            Some(token),
            IncidentStatus::NeedsEvidence,
            json!({}),
            json!([]),
            vec![],
            true,
            None,
            "rules_only",
            CorrelationId::new(),
        )
        .await
        .unwrap();
    assert_eq!(command_count(&f).await, 1);
}

#[tokio::test]
#[ignore = "requires isolated PostgreSQL and task-local in-memory blob storage"]
async fn postgres_scoped_evidence_unavailable_reference_and_budget_stop_without_redispatch() {
    let mut f = Fixture::new().await;
    f.service.limits.max_tool_calls = 1;
    let id = f
        .seed_incident("new", "consumer_lag", "Lag", "consumer_group:billing/orders")
        .await;
    let first = f.service.diagnose(&f.auth, id, CorrelationId::new()).await.unwrap();
    assert_eq!(first.budget.tool_calls_used, 1);
    assert_eq!(first.revision.status, IncidentStatus::NeedsEvidence);
    assert_eq!(
        first.revision.rule_result["evidence_selection"]["collection_gaps"],
        json!(["evidence_budget_exhausted"])
    );
    let at = Utc::now();
    let query = EvidenceQuery {
        query_id: QueryId::new(),
        correlation_id: CorrelationId::new(),
        tenant_id: f.auth.tenant_id,
        cluster_id: f.cluster,
        source: "rocketmq-mcp".into(),
        resource: "consumer-lag/billing/orders".into(),
        time_range: TimeRange::new(at, at).unwrap(),
    };
    let mut evidence = EvidenceSnapshot::capture(
        query,
        current_evidence_schema(),
        at,
        EvidenceContent::Inline(json!({
            "total_lag":0, "lag_slope_per_min":0, "queue_skew_ratio":1,
            "consume_rate_per_sec":2, "produce_rate_per_sec":2, "extra":"x".repeat(2048)
        })),
    )
    .unwrap();
    evidence.exposure = EvidenceExposure::McpTool;
    evidence.freshness_seconds = 301;
    evidence.content_hash = evidence.compute_content_hash().unwrap();
    let isolated = EvidenceService::new(f.repo.clone(), EvidenceBlobStore::in_memory(1024));
    let stored = isolated
        .persist(
            &f.auth,
            PersistEvidenceRequest {
                investigation_id: None,
                incident_id: Some(id),
                evidence,
            },
        )
        .await
        .unwrap();
    assert!(matches!(stored.content, EvidenceContent::Reference(_)));
    assert!(isolated.content(&f.auth, stored.evidence_id).await.is_ok());
    assert!(f.service.evidence.content(&f.auth, stored.evidence_id).await.is_err());
    let receipt = f.service.diagnose(&f.auth, id, CorrelationId::new()).await.unwrap();
    assert_eq!(receipt.revision.evidence_ids, [stored.evidence_id]);
    assert_eq!(
        receipt.revision.rule_result["evidence_selection"]["requirements"][0]["reason_code"],
        "referenced_content_not_materialized"
    );
    assert_eq!(receipt.revision.status, IncidentStatus::NeedsEvidence);
    assert!(receipt.revision.partial);
    let state = f.service.workflow.incident(&f.auth, id).await.unwrap();
    assert_eq!(state.incident.status, IncidentStatus::NeedsEvidence);
    assert_eq!(state.diagnosis_revisions.len(), 2);
    assert_eq!(command_count(&f).await, 0);
    assert_eq!(f.transport.0.load(Ordering::SeqCst), 0);

    // Even a reachable object must not start another read after expiry.
    let mut rows = [stored.clone()];
    isolated
        .materialize_selected(
            &f.auth,
            &mut ContentBudget::new(tokio::time::Instant::now()),
            &mut rows,
            &[stored.evidence_id].into(),
        )
        .await
        .unwrap();
    assert!(matches!(rows[0].content, EvidenceContent::Reference(_)));

    // Recover using the very same verified reference, without changing the
    // stored observation, charging another query or invoking the model.
    f.service.evidence = isolated;
    f.service.model_gateway = None;
    let recovered = f.service.diagnose(&f.auth, id, CorrelationId::new()).await.unwrap();
    assert_eq!(recovered.budget.tool_calls_used, 1);
    assert_eq!(recovered.revision.evidence_ids, [stored.evidence_id]);
    assert_eq!(recovered.revision.status, IncidentStatus::Monitoring);
    assert!(!recovered.revision.partial);
    let selected = &recovered.revision.rule_result["evidence_selection"]["requirements"][0];
    assert_eq!(selected["quality"], "available");
    assert_eq!(selected["rule_input"], json!(stored.evidence_id));
    let service =
        InspectionService::new(f.repo.clone(), f.service.workflow.clone(), f.service.evidence.clone()).unwrap();
    let inspection = service
        .create(
            &f.auth,
            &InspectionCreateRequest {
                cluster_id: f.cluster,
                template: InspectionTemplate::Consumer,
                schedule: None,
            },
            CorrelationId::new(),
        )
        .await
        .unwrap();
    let output: Value = sqlx::query_scalar(
        "SELECT output FROM diagnostic_pack_runs WHERE inspection_run_id=$1 AND pack_id='consumer-lag.v2'",
    )
    .bind(inspection.run.id.as_uuid())
    .fetch_one(&f.repo.pool)
    .await
    .unwrap();
    let object = &output["objects"][0];
    assert_eq!(object["status"], "healthy");
    assert_eq!(object["requirements"][0], *selected);
    let raw = f.service.evidence.get(&f.auth, stored.evidence_id).await.unwrap();
    assert_eq!(raw.freshness_seconds, 301);
    assert!(matches!(raw.content, EvidenceContent::Reference(_)));
    assert_eq!(command_count(&f).await, 0);
}
