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
use crate::diagnostics::{DiagnosticEngine, DiagnosticReport, full_registry};
use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{
    ClusterId, CorrelationId, EvidenceQuery, QueryId, TenantId, TimeRange, current_evidence_schema,
};
use serde_json::json;

const END: i64 = 1794657600000;
const GENERATION: &str = "4c457f1d-8195-44cd-a8c5-dfd627975e01";

fn point(at: i64, written: u64, completed: u64) -> Value {
    json!({"source_generation":GENERATION,"observed_at_millis":at,"monotonic_millis":at-END+40_000,
        "written_bytes":written,"flushed_bytes":completed,"dispatch_eligible_bytes":written,"dispatched_bytes":completed})
}
fn observation() -> Value {
    let mut obs: Value = serde_json::from_str(include_str!(
        "../../../../../../tests/fixtures/diagnostics/store-pressure-observation.v1.json"
    ))
    .unwrap();
    obs["progress"] =
        json!({"source_generation":GENERATION,"previous":point(END-30_000,100,80),"current":point(END,200,80)});
    obs
}
fn snapshot(obs: Value, unavailable: u64) -> EvidenceSnapshot {
    let end = DateTime::<Utc>::from_timestamp_millis(END).unwrap();
    let query = EvidenceQuery {
        query_id: QueryId::new(),
        tenant_id: TenantId::new(),
        cluster_id: ClusterId::new(),
        source: "admin-query".into(),
        resource: "store-pressure/broker-a".into(),
        time_range: TimeRange::new(end - Duration::minutes(2), end).unwrap(),
        correlation_id: CorrelationId::new(),
    };
    let content = json!({"schema_version":"rocketmq.sre-diagnostic-source.v1","profile":"store_pressure","observed_brokers":1,
        "unavailable_brokers":unavailable,"brokers":[{"broker_id":0,"broker_name":"broker-a","store_pressure":obs}]});
    let mut snapshot =
        EvidenceSnapshot::capture(query, current_evidence_schema(), end, EvidenceContent::Inline(content)).unwrap();
    snapshot.exposure = EvidenceExposure::AdminRpc;
    snapshot.content_hash = snapshot.compute_content_hash().unwrap();
    snapshot
}
fn run(e: EvidenceSnapshot) -> DiagnosticReport {
    DiagnosticEngine::new(full_registry().unwrap())
        .evaluate("store-pressure.v3", &[e])
        .unwrap()
}
fn contains(report: &DiagnosticReport, code: &str) -> bool {
    report.findings.iter().any(|f| f.reason_code == code)
}
fn gap(report: &DiagnosticReport, field: &str) -> bool {
    report
        .missing_required_evidence
        .iter()
        .chain(report.findings.iter().flat_map(|f| f.missing_evidence.iter()))
        .any(|s| s == field)
}

#[test]
fn sustained_writes_with_existing_backlog_cite_only_the_observed_replica() {
    let evidence = snapshot(observation(), 1);
    let v2 = DiagnosticEngine::new(full_registry().unwrap())
        .evaluate("store-pressure.v2", std::slice::from_ref(&evidence))
        .unwrap();
    assert!(!contains(&v2, FLUSH));
    let report = run(evidence);
    for code in [FLUSH, DISPATCH] {
        let finding = report.findings.iter().find(|f| f.reason_code == code).unwrap();
        assert_eq!(finding.outcome, FindingVerdict::Fault);
        assert!(!finding.supporting_evidence.is_empty());
        assert!(finding.root_cause.contains(GENERATION));
        assert!(finding.root_cause.contains("replica 0"));
    }
    assert!(gap(&report, "store-pressure.replica_coverage"));
    assert!(!gap(&report, "store-pressure.flush_dispatch_progress"));
}

#[test]
fn high_disk_usage_idle_and_completed_work_do_not_imply_a_stall() {
    for (begin, end, flush, dispatch) in [
        (
            point(END - 30_000, 100, 100),
            point(END, 100, 100),
            FLUSH_IDLE,
            DISPATCH_IDLE,
        ),
        (
            point(END - 30_000, 100, 80),
            point(END, 200, 180),
            FLUSH_ADVANCING,
            DISPATCH_ADVANCING,
        ),
    ] {
        let mut obs = observation();
        obs["progress"]["previous"] = begin;
        obs["progress"]["current"] = end;
        let report = run(snapshot(obs, 0));
        assert!(contains(&report, flush) && contains(&report, dispatch));
        assert!(contains(&report, "STORE_DISK_WARNING_RATIO_EXCEEDED"));
        assert!(!contains(&report, FLUSH) && !contains(&report, DISPATCH));
    }
    let mut old = observation();
    old.as_object_mut().unwrap().remove("progress");
    let report = run(snapshot(old, 0));
    assert!(gap(&report, "store-pressure.source_generation"));
    assert!(!contains(&report, FLUSH));
}

#[test]
fn restart_regression_and_cross_window_points_never_share_an_interval() {
    for (field, value) in [
        ("source_generation", json!("803c03da-8634-4b4c-8f77-b6ff2e614bc5")),
        ("observed_at_millis", json!(END - 12_000)),
        ("monotonic_millis", json!(39_999)),
        ("written_bytes", json!(201)),
    ] {
        let mut obs = observation();
        obs["progress"]["previous"][field] = value;
        let report = run(snapshot(obs, 0));
        assert!(gap(&report, "store-pressure.same_generation_progress_window"));
        assert!(!contains(&report, FLUSH) && !contains(&report, DISPATCH));
    }
    let mut e = snapshot(observation(), 0);
    e.time_range.start = e.observed_at - Duration::seconds(30) + Duration::microseconds(1);
    e.content_hash = e.compute_content_hash().unwrap();
    assert!(!contains(&run(e), FLUSH));
    let mut e = snapshot(observation(), 0);
    e.exposure = EvidenceExposure::Unknown;
    e.content_hash = e.compute_content_hash().unwrap();
    assert!(!contains(&run(e), FLUSH));
}

#[test]
fn retry_limits_and_epoch_scoped_cursor_have_independent_missing_dimensions() {
    let mut obs = observation();
    obs["tiered_configured"] = json!(true);
    let t = json!({"retry_records":1,"retry_source_bytes":400,"retry_max_bytes":400,"retry_max_age_millis":900,
        "oldest_retry_age_millis":901,"cursor_source_epoch":7,"cursor_next_offset":150});
    obs["progress"]["previous"]["tiered"] = t.clone();
    obs["progress"]["current"]["tiered"] = t;
    obs["progress"]["current"]["tiered"]["cursor_next_offset"] = json!(155);
    let result = run(snapshot(obs.clone(), 0));
    for code in [WAL_BYTES, WAL_AGE, TIERED_ADVANCING] {
        assert!(contains(&result, code));
    }
    assert!(gap(&result, "store-pressure.protected_wal_span_bytes"));
    obs["progress"]["current"]["tiered"]["cursor_source_epoch"] = json!(8);
    obs["progress"]["current"]["tiered"]["oldest_retry_age_millis"] = Value::Null;
    let result = run(snapshot(obs, 0));
    assert!(contains(&result, WAL_BYTES));
    assert!(!contains(&result, WAL_AGE) && !contains(&result, TIERED_ADVANCING));
    assert!(gap(&result, "store-pressure.tiered_cursor_progress"));
    assert!(gap(&result, "store-pressure.tiered_retry_age_policy"));
}
