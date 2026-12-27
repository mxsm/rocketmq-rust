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

use axum::Json;
use axum::body::to_bytes;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use rocketmq_sre_contracts::ActionReadinessDiagnosis;
use rocketmq_sre_contracts::DiagnosisRevisionId;
use rocketmq_sre_contracts::DiagnosticEvidence;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::ModelInvocationId;
use rocketmq_sre_contracts::SchemaVersion;
use rocketmq_sre_core::diagnostics::ConfidenceScore;
use rocketmq_sre_core::diagnostics::DiagnosticFinding;
use rocketmq_sre_core::diagnostics::PackVersion;
use uuid::Uuid;

use super::*;

fn receipt(status: DiagnosticStatus, missing: bool) -> DiagnosisResponse {
    let incident_id = IncidentId::from_uuid(Uuid::from_u128(10));
    let counter = EvidenceId::from_uuid(Uuid::from_u128(1));
    let mut report = DiagnosticReport {
        pack_id: "consumer-lag.v2".into(),
        pack_version: PackVersion::new(2, 0, 0),
        output_schema: SchemaVersion::new("rocketmq-sre.diagnostic-result", 1, 0),
        status,
        findings: vec![],
        missing_required_evidence: vec![],
        missing_optional_evidence: vec![],
        follow_up_queries: vec![],
    };
    if missing {
        report.missing_required_evidence.push("consumer-lag".into());
    }
    if status == DiagnosticStatus::Healthy {
        report.findings.push(DiagnosticFinding {
            reason_code: "lag_cleared".into(),
            root_cause: "Consumer backlog is growing".into(),
            severity: Severity::Info,
            outcome: FindingVerdict::Healthy,
            confidence: ConfidenceScore {
                percent: 72,
                band: ConfidenceBand::Medium,
                explanation: "Two samples available".into(),
            },
            supporting_evidence: vec![],
            counter_evidence: vec![DiagnosticEvidence {
                evidence_id: counter,
                relation: EvidenceRelation::Contradicts,
                rationale: "E-1: the second lag sample is lower".into(),
                confidence_percent: 72,
            }],
            missing_evidence: vec![],
        });
    }
    let decision = ModelDiagnosisDecision::rules_only();
    DiagnosisResponse {
        schema_version: DIAGNOSIS_SCHEMA,
        incident_id,
        revision: DiagnosisRevision {
            id: DiagnosisRevisionId::from_uuid(Uuid::from_u128(20)),
            incident_id,
            revision: 2,
            status: terminal_status(&report),
            rule_result: report_json(&report),
            hypotheses: hypotheses_json(&report),
            evidence_ids: if report.findings.is_empty() {
                vec![]
            } else {
                vec![counter]
            },
            primary_model_invocation_id: None,
            execution_eligible: false,
            partial: missing || status == DiagnosticStatus::Inconclusive,
            created_at: "2026-12-01T00:00:00Z".parse().unwrap(),
        },
        pack_id: report.pack_id,
        mode: decision.mode,
        reason: decision.reason,
        budget: BudgetUsage::rules_only(OrchestratorLimits::default(), 1, 0),
        execution_eligible: false,
    }
}

async fn response_json(response: impl IntoResponse, status: StatusCode) -> Value {
    let response = response.into_response();
    assert_eq!(response.status(), status);
    let bytes = to_bytes(response.into_body(), 32 * 1024).await.unwrap();
    serde_json::from_slice(&bytes).unwrap()
}

fn confirmed_projection() -> Value {
    // Only project the readiness fields needed to bind the confirmation to a revision.
    let mut revision = receipt(DiagnosticStatus::Healthy, false).revision;
    let source_id = revision.id;
    revision.id = DiagnosisRevisionId::from_uuid(Uuid::from_u128(21));
    revision.revision += 1;
    revision.created_at = "2026-12-01T00:01:00Z".parse().unwrap();
    revision.primary_model_invocation_id = Some(ModelInvocationId::from_uuid(Uuid::from_u128(30)));
    revision.execution_eligible = true;
    revision.rule_result["diagnosis_mode"] = json!("model_assisted");
    revision.rule_result["execution_confirmation"] = json!({
        "schema_version": "rocketmq-sre.diagnosis-execution-confirmation.v1",
        "source_revision_id": source_id,
        "confirmed_revision_id": revision.id,
        "confirmed_by": "fixture-operator",
        "reason": "Reviewed both lag samples",
        "confirmed_at": revision.created_at,
    });
    let diagnosis = ActionReadinessDiagnosis {
        is_current: true,
        is_confirmed: true,
        is_complete: true,
        primary_model_lineage_valid: true,
        reason_codes: vec![],
    };
    json!({
        "revision": revision,
        "readiness": {
            "binding": {"incident_id": revision.incident_id, "diagnosis_revision_id": revision.id},
            "diagnosis": diagnosis
        }
    })
}

#[tokio::test]
async fn diagnosis_receipts_match_shared_http_fixtures() {
    let synchronous = response_json(Json(receipt(DiagnosticStatus::Healthy, false)), StatusCode::OK).await;
    let inconclusive = response_json(Json(receipt(DiagnosticStatus::Inconclusive, false)), StatusCode::OK).await;
    let partial = response_json(Json(receipt(DiagnosticStatus::Inconclusive, true)), StatusCode::OK).await;
    let mut forbidden = response_json(
        ControlPlaneRequestFailure::forbidden("forbidden", "private-cluster/private-topic"),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert!(!forbidden.to_string().contains("private-"));
    Uuid::parse_str(forbidden["correlation_id"].as_str().unwrap()).unwrap();
    forbidden["correlation_id"] = json!(Uuid::from_u128(41));
    let mut unknown = synchronous.clone();
    unknown["schema_version"] = json!("rocketmq-sre.diagnosis.v99");
    let actual = json!({
        "synchronous": synchronous,
        "queued": {
            "schema_version": "rocketmq-sre.diagnosis-dispatch.v1",
            "incident_id": synchronous["incident_id"],
            "status": "queued",
            "execution_eligible": false,
            "correlation_id": Uuid::from_u128(40),
        },
        "inconclusive": inconclusive,
        "partial": partial,
        "confirmed": confirmed_projection(),
        "forbidden": forbidden,
        "unknownVersion": unknown,
    });
    let expected = fixtures();
    for (case, response) in actual.as_object().unwrap() {
        assert_eq!(response, &expected[case], "wire sample changed: {case}");
    }
    assert_eq!(expected.as_object().unwrap().len(), 7);
}

fn fixtures() -> Value {
    serde_json::from_str(include_str!("../../../../../tests/fixtures/diagnosis/receipts.v1.json")).unwrap()
}

#[test]
fn synchronous_contract_names_missing_required_fields() {
    let fixtures = fixtures();
    let synchronous = &fixtures["synchronous"];
    assert_eq!(synchronous["schema_version"], "rocketmq-sre.diagnosis.v1");
    assert!(synchronous.get("status").is_none());
    let required = [
        "schema_version",
        "incident_id",
        "revision",
        "pack_id",
        "mode",
        "reason",
        "budget",
        "execution_eligible",
    ];
    let missing = |value: &Value| {
        required
            .iter()
            .copied()
            .find(|field| value.get(field).is_none_or(Value::is_null))
    };
    assert_eq!(missing(synchronous), None);
    for field in required {
        let mut broken = synchronous.clone();
        broken.as_object_mut().unwrap().remove(field);
        assert_eq!(missing(&broken), Some(field));
    }
}
