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

use chrono::Duration;
use rocketmq_sre_contracts::{
    CorrelationId, EvidenceQuery, EvidenceReference, QueryId, SreTimestamp, current_evidence_schema,
};
use serde_json::{Value, json};

use super::*;
use crate::diagnostics::packs::{BrokerHealthV1, ConsumerLagV2, DeploymentDriftV1, NamesrvRouteV2, SendLatencyV2};

fn reference(pack: &dyn DiagnosticPack) -> InvestigationPackRef {
    InvestigationPackRef {
        pack_id: pack.qualified_id(),
        pack_version: pack.version().to_string(),
    }
}

fn target<'a>(pack: &'a InvestigationPackRef, id: &'a str, sample: &'a EvidenceSnapshot) -> EvidenceTarget<'a> {
    EvidenceTarget {
        pack,
        requirement_id: id,
        tenant_id: sample.tenant_id,
        cluster_id: sample.cluster_id,
        source: &sample.source,
        resource: &sample.resource,
        generation: SourceGeneration::NotApplicable,
        time_range: &sample.time_range,
        as_of_unix_ms: sample.observed_at.timestamp_millis(),
    }
}

fn sample(source: &str, resource: &str, content: Value) -> EvidenceSnapshot {
    let at: SreTimestamp = "2026-12-27T12:00:00Z".parse().unwrap();
    let query = EvidenceQuery {
        query_id: QueryId::new(),
        correlation_id: CorrelationId::new(),
        tenant_id: TenantId::new(),
        cluster_id: ClusterId::new(),
        source: source.into(),
        resource: resource.into(),
        time_range: TimeRange::new(at - Duration::minutes(10), at).unwrap(),
    };
    EvidenceSnapshot::capture(query, current_evidence_schema(), at, EvidenceContent::Inline(content)).unwrap()
}

fn lag() -> EvidenceSnapshot {
    sample(
        "rocketmq-mcp",
        "consumer-lag/billing/orders",
        json!({
            "total_lag": 0, "lag_slope_per_min": 0, "queue_skew_ratio": 1,
            "consume_rate_per_sec": 2, "produce_rate_per_sec": 2
        }),
    )
}

fn reseal(snapshot: &mut EvidenceSnapshot) {
    snapshot.content_hash = snapshot.compute_content_hash().unwrap();
}

#[test]
fn latest_exact_target_wins_before_quality_even_across_permutations_and_equal_times() {
    let pack = reference(&ConsumerLagV2);
    let mut billing = lag();
    billing.evidence_id = "00000000-0000-4000-8000-000000000002".parse().unwrap();
    let mut older = billing.clone();
    older.evidence_id = "00000000-0000-4000-8000-000000000001".parse().unwrap();
    let mut search = lag();
    search.tenant_id = billing.tenant_id;
    search.cluster_id = billing.cluster_id;
    search.resource = "consumer-lag/search/orders".into();
    reseal(&mut search);
    billing.observed_at -= Duration::seconds(1);
    billing.content = EvidenceContent::Inline(json!({"total_lag": "zero"}));
    reseal(&mut billing);
    let mut request = target(&pack, "consumer-lag", &billing);
    request.as_of_unix_ms += 1000;
    for seconds in [1, 0] {
        older.observed_at = billing.observed_at - Duration::seconds(seconds);
        let inputs = [&older, &billing, &search];
        let decide =
            |rows: [&EvidenceSnapshot; 3]| decide_evidence(&ConsumerLagV2, request, rows.map(EvidenceCandidate::from));
        let decision = decide(inputs);
        assert_eq!(decision, decide([&billing, &search, &older]));
        assert_eq!(decision, decide([&search, &older, &billing]));
        assert_eq!(decision.quality.evidence_ids, [billing.evidence_id]);
        assert_eq!(decision.quality.quality, Quality::Partial);
        assert_eq!(decision.quality.reason_code, "required_fields_missing");
        assert_eq!(decision.quality.missing_fields.len(), 5);
        assert!(decision.required_gap() && decision.may_collect);
        assert_eq!(decision.rule_input, None);
    }
}

#[test]
fn no_cross_scope_binding_or_pack_version_fallback() {
    let pack = reference(&ConsumerLagV2);
    let billing = lag();
    let request = target(&pack, "consumer-lag", &billing);
    for (id, version) in [("consumer-lag.v1", "2.0.0"), ("consumer-lag.v2", "2.0.1")] {
        let wrong = InvestigationPackRef {
            pack_id: id.into(),
            pack_version: version.into(),
        };
        let result = decide_evidence(
            &ConsumerLagV2,
            EvidenceTarget {
                pack: &wrong,
                ..request
            },
            [(&billing).into()],
        );
        assert_eq!(result.quality.reason_code, "pack_version_mismatch");
        assert!(result.quality.evidence_ids.is_empty() && !result.may_collect);
    }
    for resource in [
        "consumer-lag/orders",
        "consumer-lag/billing/orders/extra",
        "other/billing/orders",
    ] {
        let result = decide_evidence(
            &ConsumerLagV2,
            EvidenceTarget { resource, ..request },
            [(&billing).into()],
        );
        assert_eq!(result.quality.reason_code, "canonical_binding_unavailable");
        assert!(result.required_gap() && !result.may_collect);
    }
    let mut other = billing.clone();
    other.resource = "consumer-lag/search/orders".into();
    let mut source = billing.clone();
    source.source = "admin-query".into();
    let mut tenant = billing.clone();
    tenant.tenant_id = TenantId::new();
    let mut cluster = billing.clone();
    cluster.cluster_id = ClusterId::new();
    for (row, reason) in [
        (&other, "evidence_resource_mismatch"),
        (&source, "evidence_source_mismatch"),
        (&tenant, "evidence_scope_mismatch"),
        (&cluster, "evidence_scope_mismatch"),
    ] {
        let result = decide_evidence(&ConsumerLagV2, request, [row.into()]);
        assert_eq!(result.quality.reason_code, reason);
        assert!(result.quality.evidence_ids.is_empty() && result.required_gap() && result.may_collect);
    }
}

#[test]
fn source_restart_and_unproven_generations_do_not_reuse_old_success() {
    let pack = reference(&ConsumerLagV2);
    let billing = lag();
    let mut request = target(&pack, "consumer-lag", &billing);
    request.generation = SourceGeneration::Known("mcp-v2/boot-b");
    let mut row = EvidenceCandidate::from(&billing);
    for (generation, reason) in [
        (SourceGeneration::Known("mcp-v2/boot-a"), "source_generation_mismatch"),
        (SourceGeneration::Unknown, "source_generation_unknown"),
        (SourceGeneration::Known(""), "source_generation_unknown"),
    ] {
        row.generation = generation;
        let result = decide_evidence(&ConsumerLagV2, request, [row]);
        assert_eq!(result.quality.reason_code, reason);
        assert!(result.required_gap() && result.quality.evidence_ids.is_empty());
    }
    row.generation = request.generation;
    let result = decide_evidence(&ConsumerLagV2, request, [row]);
    assert_eq!(result.rule_input, Some(billing.evidence_id));
    request.generation = SourceGeneration::Unknown;
    let result = decide_evidence(&ConsumerLagV2, request, [row]);
    assert_eq!(result.quality.reason_code, "source_generation_unknown");
    assert!(!result.may_collect);
}

#[test]
fn future_and_invalid_latest_rows_are_never_replaced_by_an_older_success() {
    let pack = reference(&ConsumerLagV2);
    let now = lag();
    let request = target(&pack, "consumer-lag", &now);
    let mut older = now.clone();
    older.evidence_id = EvidenceId::new();
    older.observed_at -= Duration::seconds(4);
    let mut latest = now.clone();
    let decide = |row: &EvidenceSnapshot| decide_evidence(&ConsumerLagV2, request, [(&older).into(), row.into()]);
    let future = decide_evidence(
        &ConsumerLagV2,
        EvidenceTarget {
            as_of_unix_ms: request.as_of_unix_ms - 1,
            ..request
        },
        [(&older).into(), (&latest).into()],
    );
    assert_eq!(future.quality.reason_code, "future_evidence_observation");
    assert_eq!(future.rule_input, None);
    for (coverage, expected) in [
        (CoverageStatus::Missing, Quality::Missing),
        (CoverageStatus::NotProductionVerified, Quality::Unsupported),
        (CoverageStatus::Partial, Quality::Partial),
    ] {
        latest.coverage = coverage;
        let result = decide(&latest);
        assert_eq!(result.quality.quality, expected);
        assert_eq!(result.quality.evidence_ids, [latest.evidence_id]);
        assert!(result.required_gap() && result.rule_input.is_none());
    }
    latest.coverage = CoverageStatus::Available;
    latest.content = EvidenceContent::Reference(EvidenceReference {
        uri: "local/fixture".into(),
        digest: "fixture".into(),
        media_type: "application/json".into(),
        size_bytes: 12,
    });
    reseal(&mut latest);
    let unmaterialized = decide(&latest);
    assert_eq!(
        unmaterialized.quality.reason_code,
        "referenced_content_not_materialized"
    );
    assert!(!unmaterialized.may_collect && unmaterialized.rule_input.is_none());
    latest.content_hash.clear();
    let corrupt = decide(&latest);
    assert_eq!(corrupt.quality.reason_code, "invalid_evidence_content_hash");
    assert!(corrupt.quality.evidence_ids.is_empty() && corrupt.rule_input.is_none());
    assert_eq!(decide(&older).quality.reason_code, "duplicate_evidence_id");
}

#[test]
fn versioned_source_age_is_counted_once_and_expires_only_after_the_inclusive_boundary() {
    let pack = reference(&ConsumerLagV2);
    let mut billing = lag();
    billing.freshness_seconds = 30;
    for (exposure, age, boundary) in [
        (EvidenceExposure::McpTool, EvidenceAge::ObservedAt, 300),
        (EvidenceExposure::Unknown, EvidenceAge::AtCapture, 270),
    ] {
        billing.exposure = exposure;
        let row = EvidenceCandidate::from(&billing);
        assert_eq!(row.age, age);
        let mut request = target(&pack, "consumer-lag", &billing);
        request.generation = SourceGeneration::Known("lag-v2/boot-a");
        let candidate = EvidenceCandidate {
            generation: request.generation,
            ..row
        };
        for extra_ms in [0, 1, 1000] {
            request.as_of_unix_ms = billing.observed_at.timestamp_millis() + boundary * 1000 + extra_ms;
            let result = decide_evidence(&ConsumerLagV2, request, [candidate]);
            if extra_ms == 0 {
                assert_eq!(result.rule_input, Some(billing.evidence_id));
                assert!(!result.required_gap() && !result.may_collect);
            } else {
                assert_eq!(result.quality.quality, Quality::Stale);
                assert_eq!(result.quality.reason_code, "evidence_max_age_exceeded");
                assert!(result.required_gap() && result.may_collect);
            }
        }
        assert_eq!(billing.freshness_seconds, 30);
    }
    billing.freshness_seconds = u64::MAX;
    let result = decide_evidence(
        &ConsumerLagV2,
        target(&pack, "consumer-lag", &billing),
        [(&billing).into()],
    );
    assert_eq!(result.quality.quality, Quality::Stale);
}

#[test]
fn point_reads_cannot_establish_health_after_the_cutoff_even_if_the_query_echoes_the_window() {
    let pack = reference(&ConsumerLagV2);
    let runtime = sample(
        "admin-query",
        "consumer-runtime/billing",
        json!({"paused": false,"connected_clients": 1}),
    );
    for (id, at_end) in [("consumer-lag", lag()), ("consumer-runtime", runtime)] {
        let mut request = target(&pack, id, &at_end);
        request.as_of_unix_ms += 1000;
        let mut late = at_end.clone();
        late.evidence_id = EvidenceId::new();
        late.observed_at += Duration::seconds(1);
        let result = decide_evidence(&ConsumerLagV2, request, [(&late).into()]);
        assert_eq!(result.quality.quality, Quality::Unknown);
        assert_eq!(
            result.quality.reason_code,
            "instant_observation_outside_requested_window"
        );
        assert_eq!(result.quality.evidence_ids, [late.evidence_id]);
        assert_eq!(result.rule_input, None);
        let in_window = decide_evidence(&ConsumerLagV2, request, [(&late).into(), (&at_end).into()]);
        assert_eq!(in_window.rule_input, Some(at_end.evidence_id));
        assert_eq!(in_window.quality.reason_code, "instant_point_in_requested_window");
    }
}

#[test]
fn late_range_requires_actual_coverage_and_unknown_temporal_contracts_stay_unknown() {
    let pack = reference(&BrokerHealthV1);
    let mut metrics = sample(
        "prometheus",
        "broker-health/b",
        json!({
            "ready": true, "request_error_rate_percent": 0, "active_connections": 1, "cpu_percent": 1,
            "rss_bytes": 10, "disk_used_percent": 1, "flush_latency_ms": 1, "dispatch_backlog": 0, "ha_lag_bytes": 0
        }),
    );
    metrics.observed_at += Duration::seconds(1);
    let request = target(&pack, "broker-metrics", &metrics);
    let range = &metrics.time_range;
    let short = TimeRange::new(range.start + Duration::microseconds(1), range.end).unwrap();
    let early = TimeRange::new(range.start, range.end - Duration::microseconds(1)).unwrap();
    let wider = TimeRange::new(range.start - Duration::seconds(1), range.end).unwrap();
    for requested_range in [Some(range), Some(&wider), Some(&short), Some(&early), None] {
        let row = EvidenceCandidate {
            requested_range,
            ..(&metrics).into()
        };
        let result = decide_evidence(&BrokerHealthV1, request, [row]);
        if requested_range == Some(range) || requested_range == Some(&wider) {
            assert_eq!(result.rule_input, Some(metrics.evidence_id));
            assert_eq!(result.quality.reason_code, "compiled_fields_qualified");
        } else {
            assert_eq!(result.rule_input, None);
            assert_eq!(result.quality.reason_code, "historical_window_not_covered");
        }
    }
    // No trusted adapter is known for this legacy envelope. Its requested
    // window alone must not upgrade the candidate to historical evidence.
    assert_eq!(
        decide_evidence(&BrokerHealthV1, request, [(&metrics).into()])
            .quality
            .reason_code,
        "historical_window_not_covered"
    );
    let mut fixed = metrics.clone();
    fixed.exposure = EvidenceExposure::PrometheusApi;
    assert_eq!(
        decide_evidence(&BrokerHealthV1, request, [(&fixed).into()]).rule_input,
        Some(fixed.evidence_id)
    );
    fixed.time_range.end += Duration::microseconds(1);
    reseal(&mut fixed);
    let later = target(&pack, "broker-metrics", &fixed);
    let truncated = decide_evidence(&BrokerHealthV1, later, [(&fixed).into()]);
    assert_eq!(truncated.quality.reason_code, "historical_window_not_covered");
    assert!(truncated.required_gap() && truncated.rule_input.is_none());
    // The same query did reach the previous whole-second boundary.
    let subset = EvidenceCandidate::for_window(&fixed, &metrics.time_range);
    assert_eq!(
        decide_evidence(&BrokerHealthV1, request, [subset]).rule_input,
        Some(fixed.evidence_id)
    );
    let unknown = EvidenceCandidate {
        age: EvidenceAge::Unknown,
        ..(&metrics).into()
    };
    assert_eq!(
        decide_evidence(&BrokerHealthV1, request, [unknown]).quality.quality,
        Quality::Unknown
    );
    let unsupported = sample("kubernetes", "deployment-drift/sre", json!({}));
    let pack = reference(&DeploymentDriftV1);
    let result = decide_evidence(
        &DeploymentDriftV1,
        target(&pack, "deployment-diff", &unsupported),
        [(&unsupported).into()],
    );
    assert_eq!(result.quality.reason_code, "source_temporal_contract_unknown");
    assert!(result.required_gap() && !result.may_collect);
}

#[test]
fn optional_gap_does_not_pollute_required_coverage() {
    let pack = reference(&ConsumerLagV2);
    let billing = lag();
    let required = decide_evidence(
        &ConsumerLagV2,
        target(&pack, "consumer-lag", &billing),
        [(&billing).into()],
    );
    let runtime = sample("admin-query", "consumer-runtime/billing", json!({}));
    let optional = decide_evidence(&ConsumerLagV2, target(&pack, "consumer-runtime", &runtime), []);
    assert_eq!(optional.quality.quality, Quality::Missing);
    assert_eq!(optional.quality.reason_code, "evidence_not_observed");
    assert_eq!(required.quality.quality, Quality::Available);
    assert!(![required, optional].iter().any(EvidenceDecision::required_gap));
}

#[test]
fn only_compiled_context_can_reach_rules_without_certifying_a_whole_pack() {
    let namesrv: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/diagnostics/namesrv-route-observation.v1.json"
    ))
    .unwrap();
    let latency: Value = serde_json::from_str(include_str!(
        "../../../../../tests/fixtures/diagnostics/send-latency-window.v1.json"
    ))
    .unwrap();
    for (pack, id, source, exposure, content) in [
        (
            &NamesrvRouteV2 as &dyn DiagnosticPack,
            "namesrv-route",
            "admin-query",
            EvidenceExposure::AdminRpc,
            namesrv,
        ),
        (
            &SendLatencyV2,
            "send-latency",
            "prometheus",
            EvidenceExposure::Synthetic,
            latency.clone(),
        ),
        (
            &SendLatencyV2,
            "send-latency",
            "prometheus",
            EvidenceExposure::Unknown,
            latency,
        ),
    ] {
        let scope = content.get("scope").unwrap_or(&content);
        let window = content.get("requested_window").unwrap_or(&content["window"]);
        let parse = |value: &Value| value.as_str().unwrap().parse::<SreTimestamp>().unwrap();
        let query = EvidenceQuery {
            query_id: QueryId::new(),
            correlation_id: CorrelationId::new(),
            tenant_id: scope["tenant_id"].as_str().unwrap().parse().unwrap(),
            cluster_id: scope["cluster_id"].as_str().unwrap().parse().unwrap(),
            source: source.into(),
            resource: format!("{id}/orders"),
            time_range: TimeRange::new(
                parse(window.get("start").unwrap_or(&window["requested_start"])),
                parse(window.get("end").unwrap_or(&window["requested_end"])),
            )
            .unwrap(),
        };
        let observed_at = parse(&content["collected_at"]);
        let mut row = EvidenceSnapshot::capture(
            query,
            current_evidence_schema(),
            observed_at,
            EvidenceContent::Inline(content),
        )
        .unwrap();
        row.exposure = exposure;
        row.freshness_seconds = 1;
        let version = reference(pack);
        let request = target(&version, id, &row);
        assert!(row.observed_at > row.time_range.end);
        let result = decide_evidence(pack, request, [(&row).into()]);
        assert_eq!(result.quality.quality, Quality::Partial);
        assert_eq!(result.quality.reason_code, "compiled_evidence_facts_incomplete");
        assert!(result.required_gap() && !result.may_collect && !result.quality.missing_fields.is_empty());
        assert_eq!(result.rule_input, Some(row.evidence_id));

        if exposure == EvidenceExposure::Unknown {
            let mut invalid = row.clone();
            let EvidenceContent::Inline(body) = &mut invalid.content else {
                unreachable!()
            };
            body["window"]["query_end"] = body["window"]["query_start"].clone();
            reseal(&mut invalid);
            let result = decide_evidence(pack, request, [(&invalid).into()]);
            assert_eq!(result.quality.reason_code, "historical_window_not_covered");
            assert!(result.rule_input.is_none());
        }

        let mut invalid = row.clone();
        invalid.content = EvidenceContent::Inline(json!({"partial": true}));
        reseal(&mut invalid);
        let result = decide_evidence(pack, request, [(&invalid).into()]);
        assert!(result.required_gap() && result.rule_input.is_none());
    }
}

#[test]
fn adapter_range_respects_fixed_trend_limits_and_unknown_or_instant_profiles() {
    let mut row = sample("prometheus", "capacity-runway/cluster", json!({}));
    row.exposure = EvidenceExposure::PrometheusApi;
    row.time_range.start = row.time_range.end - Duration::days(30);
    assert_eq!(EvidenceCandidate::from(&row).requested_range, Some(&row.time_range));
    row.time_range.start -= Duration::seconds(1);
    assert!(EvidenceCandidate::from(&row).requested_range.is_none());
    for resource in ["instant/rocketmq_broker_up", "unknown/metric", "store-trend/broker"] {
        row.resource = resource.into();
        assert!(EvidenceCandidate::from(&row).requested_range.is_none());
    }
}

#[test]
fn selected_rules_and_selector_share_the_observation_instant_without_mutating_legacy_age() {
    use crate::diagnostics::{DiagnosticEngine, full_registry};
    let mut sample = lag();
    sample.exposure = EvidenceExposure::McpTool;
    sample.freshness_seconds = 301;
    reseal(&mut sample);
    let pack = reference(&ConsumerLagV2);
    let mut request = target(&pack, "consumer-lag", &sample);
    let engine = DiagnosticEngine::new(full_registry().unwrap());
    let inputs = std::slice::from_ref(&sample);
    let raw = engine
        .evaluate_version(ConsumerLagV2.id(), ConsumerLagV2.version(), inputs)
        .unwrap();
    assert!(!raw.missing_required_evidence.is_empty());
    for (seconds, available) in [(-1, false), (0, true), (300, true), (301, false)] {
        request.as_of_unix_ms = sample.observed_at.timestamp_millis() + seconds * 1000;
        let decision = decide_evidence(&ConsumerLagV2, request, [(&sample).into()]);
        let report = engine
            .evaluate_selected_version(
                ConsumerLagV2.id(),
                ConsumerLagV2.version(),
                inputs,
                request.as_of_unix_ms,
            )
            .unwrap();
        assert_eq!(decision.rule_input.is_some(), available);
        assert_eq!(report.missing_required_evidence.is_empty(), available);
    }
    assert_eq!(sample.freshness_seconds, 301);
}

#[test]
fn service_query_windows_require_the_known_adapter_path_and_its_actual_precision() {
    for (source, resource, exposure, fractional) in [
        ("loki", "logs/broker-a", EvidenceExposure::LokiApi, true),
        ("tempo", "traces/service/broker-a", EvidenceExposure::TempoApi, false),
        (
            "prometheus",
            "broker-health/broker-a",
            EvidenceExposure::PrometheusApi,
            false,
        ),
    ] {
        let mut row = sample(source, resource, json!({"requested_range": "full"}));
        for unverified in [EvidenceExposure::Unknown, EvidenceExposure::Synthetic] {
            row.exposure = unverified;
            assert!(EvidenceCandidate::from(&row).requested_range.is_none());
        }
        row.exposure = exposure;
        assert_eq!(EvidenceCandidate::from(&row).requested_range, Some(&row.time_range));
        row.time_range.end += Duration::microseconds(1);
        assert_eq!(EvidenceCandidate::from(&row).requested_range.is_some(), fractional);
        row.time_range.end -= Duration::microseconds(1);
        row.resource = "broker-runtime/broker-a".into();
        assert!(EvidenceCandidate::from(&row).requested_range.is_none());
    }
}
