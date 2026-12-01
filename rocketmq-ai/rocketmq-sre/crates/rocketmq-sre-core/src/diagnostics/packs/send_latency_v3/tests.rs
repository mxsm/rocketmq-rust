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
use crate::diagnostics::{DiagnosticEngine, DiagnosticStatus, full_registry};
use chrono::{Duration, Utc};
use rocketmq_sre_contracts::*;
use serde_json::json;

fn sample() -> EvidenceSnapshot {
    let now = Utc::now();
    let start = now - Duration::seconds(5);
    let t = start.timestamp_nanos_opt().unwrap();
    let q = EvidenceQuery {
        query_id: QueryId::new(),
        correlation_id: CorrelationId::new(),
        tenant_id: TenantId::new(),
        cluster_id: ClusterId::new(),
        source: "tempo".into(),
        resource: "send-stages/orders".into(),
        time_range: TimeRange::new(start, now).unwrap(),
    };
    let content = json!({"observation_schema":"rocketmq.send-stage-samples.v1","tenant_id":q.tenant_id,"cluster_id":q.cluster_id,
        "unit":"ns","coverage":"sampled","topic":"orders","window_start":start,"window_end":now,"search_clipped":false,
        "samples":[{"trace":1,"span":1,"parent":null,"stage":"producer_sync","outcome":"timeout","root_sampling_ppm":250000,"start_ns":t.to_string(),"end_ns":(t+1_400_000_000).to_string()},
                   {"trace":1,"span":2,"parent":1,"stage":"proxy_forward","outcome":"completed","root_sampling_ppm":1000000,"start_ns":(t+100_000_000).to_string(),"end_ns":(t+103_000_000).to_string()}]});
    let mut s = EvidenceSnapshot::capture(q, current_evidence_schema(), now, EvidenceContent::Inline(content)).unwrap();
    s.partial = true;
    s.coverage = CoverageStatus::Partial;
    s.exposure = EvidenceExposure::TempoApi;
    s
}
fn change(s: &mut EvidenceSnapshot, f: impl FnOnce(&mut Value)) {
    let EvidenceContent::Inline(c) = &mut s.content else {
        unreachable!()
    };
    f(c);
    s.content_hash = s.compute_content_hash().unwrap();
}
fn codes(s: &EvidenceSnapshot) -> Vec<String> {
    let report = DiagnosticEngine::new(full_registry().unwrap())
        .evaluate("send-latency.v3", std::slice::from_ref(s))
        .unwrap();
    assert_eq!(report.status, DiagnosticStatus::Inconclusive);
    report.findings.into_iter().map(|f| f.reason_code).collect()
}
#[test]
fn send_stage_sparse_client_timeout_and_independent_proxy_do_not_infer_network() {
    let mut s = sample();
    assert!(codes(&s).contains(&CODES[6].to_owned()));
    change(&mut s, |c| {
        c["samples"][1]["trace"] = json!(2);
        c["samples"][1]["parent"] = Value::Null;
    });
    let independent = codes(&s);
    for code in [CODES[3], CODES[4], CODES[5]] {
        assert!(independent.iter().any(|s| s == code));
    }
    assert!(!independent.iter().any(|s| s == CODES[6] || s.contains("NETWORK")));
    change(&mut s, |c| {
        c["samples"].as_array_mut().unwrap().truncate(1);
    });
    let early = codes(&s);
    assert!(early.iter().any(|s| s == CODES[4]));
    assert!(!early.iter().any(|s| s == CODES[5] || s == CODES[6]));
    assert!(
        SendLatencyV3
            .missing_evidence_facts(STAGES, &s)
            .iter()
            .any(|s| s == "send-stages.proxy_forward")
    );
}
#[test]
fn send_stage_temporal_nesting_scope_coverage_and_sanitized_parent_are_revalidated() {
    let mut s = sample();
    change(&mut s, |c| {
        let end = c["samples"][0]["end_ns"].as_str().unwrap().parse::<i64>().unwrap();
        c["samples"][1]["end_ns"] = json!((end + 1).to_string());
    });
    assert!(!codes(&s).iter().any(|s| s == CODES[6]));
    change(&mut s, |c| c["samples"][1]["span"] = json!(1));
    assert!(!SendLatencyV3.accepts_partial_context(STAGES, &s, s.observed_at.timestamp_millis()));
    for field in ["topic", "cluster_id", "tenant_id", "window_start", "unit", "coverage"] {
        let mut s = sample();
        change(&mut s, |c| c[field] = json!("wrong"));
        assert!(
            !SendLatencyV3.accepts_partial_context(STAGES, &s, s.observed_at.timestamp_millis()),
            "{field}"
        );
    }
    let mut s = sample();
    assert!(!SendLatencyV3.accepts_partial_context(STAGES, &s, s.observed_at.timestamp_millis() + 305000));
    s.exposure = EvidenceExposure::Synthetic;
    assert!(!SendLatencyV3.accepts_partial_context(STAGES, &s, s.observed_at.timestamp_millis()));
}
#[test]
fn send_stage_empty_search_cannot_claim_a_healthy_or_slow_population() {
    let mut s = sample();
    change(&mut s, |c| c["samples"] = json!([]));
    let retained = codes(&s);
    assert_eq!(retained, vec![CODES[2]]);
    let missing = SendLatencyV3.missing_evidence_facts(STAGES, &s);
    assert!(missing.iter().any(|v| v == "send-stages.producer_sync"));
    assert!(missing.iter().any(|v| v == "send-stages.proxy_forward"));
}
