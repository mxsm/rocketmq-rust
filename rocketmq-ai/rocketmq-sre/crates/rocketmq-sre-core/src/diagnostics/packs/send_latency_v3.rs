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

use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

use super::SendLatencyV2;
use crate::diagnostics::{
    DiagnosticContext, DiagnosticPack, EvidenceRequirement, FindingVerdict, FollowUpQuery, PackVersion, RuleMatch,
    Severity,
};
use rocketmq_sre_contracts::{
    ContractJsonValue as Value, EvidenceContent, EvidenceExposure, EvidenceFieldContract, EvidenceFieldKind,
    EvidenceSnapshot, SreContractError,
};

const STAGES: &str = "send-stages";
const BROKER: &str = "send-latency";
const REQUIRED: &[EvidenceRequirement] = &[
    EvidenceRequirement {
        key: BROKER,
        source: "prometheus",
        resource_prefix: "send-latency/",
        purpose: "Exact-topic Broker histogram window",
    },
    EvidenceRequirement {
        key: STAGES,
        source: "tempo",
        resource_prefix: "send-stages/",
        purpose: "Tenant- and topic-scoped sampled Producer calls and authorized Proxy forwards",
    },
];
const CODES: &[&str] = &[
    "BROKER_SEND_LATENCY_ESTIMATE_EXCEEDS_POLICY",
    "BROKER_SEND_LATENCY_WINDOW_OBSERVED",
    "SEND_LATENCY_PATH_INCOMPLETE",
    "PRODUCER_SEND_SAMPLES_OBSERVED",
    "PRODUCER_SEND_TIMEOUT_OBSERVED",
    "PROXY_FORWARD_SAMPLES_OBSERVED",
    "SEND_STAGE_DIRECT_PARENT_OBSERVED",
];

/// Retains scoped Producer and Proxy spans alongside the independent Broker histogram.
#[derive(Debug)]
pub struct SendLatencyV3;
impl DiagnosticPack for SendLatencyV3 {
    fn id(&self) -> &'static str {
        "send-latency"
    }
    fn version(&self) -> PackVersion {
        PackVersion::new(3, 0, 0)
    }
    fn applicable_components(&self) -> &'static [&'static str] {
        SendLatencyV2.applicable_components()
    }
    fn required_evidence(&self) -> &'static [EvidenceRequirement] {
        REQUIRED
    }
    fn optional_evidence(&self) -> &'static [EvidenceRequirement] {
        &[]
    }
    fn rule_codes(&self) -> &'static [&'static str] {
        CODES
    }
    fn follow_up_queries(&self) -> &'static [FollowUpQuery] {
        &[]
    }
    fn max_evidence_freshness_seconds(&self) -> u64 {
        300
    }
    fn evidence_fields(&self, key: &str) -> Vec<EvidenceFieldContract> {
        if key != STAGES {
            return SendLatencyV2.evidence_fields(key);
        }
        ["observation_schema", "topic", "coverage", "unit"]
            .into_iter()
            .map(|s| EvidenceFieldContract {
                path: s.to_owned(),
                kind: EvidenceFieldKind::Text,
            })
            .collect()
    }
    fn accepts_partial_context(&self, key: &str, s: &EvidenceSnapshot, at: i64) -> bool {
        if key == STAGES {
            samples(s, at).is_some()
        } else {
            SendLatencyV2.accepts_partial_context(key, s, at)
        }
    }
    fn missing_evidence_facts(&self, key: &str, s: &EvidenceSnapshot) -> Vec<String> {
        if key != STAGES {
            return SendLatencyV2
                .missing_evidence_facts(key, s)
                .into_iter()
                .filter(|fact| {
                    !matches!(
                        fact.as_str(),
                        "send-latency.client_exact_topic_latency"
                            | "send-latency.proxy_exact_topic_latency"
                            | "send-latency.correlated_segment_population"
                    )
                })
                .collect();
        }
        match samples(s, s.observed_at.timestamp_millis()) {
            Some(rows) => gaps(&rows),
            None => vec!["send-stages.scoped_fresh_samples".to_owned()],
        }
    }
    fn semantic_evidence_fingerprint(&self, s: &EvidenceSnapshot) -> Result<Option<String>, SreContractError> {
        if s.source == "tempo" && s.resource.starts_with("send-stages/") {
            return rocketmq_sre_contracts::canonical_sha256(&(
                &s.source,
                &s.resource,
                &s.content,
                s.coverage,
                s.partial,
            ))
            .map(Some);
        }
        SendLatencyV2.semantic_evidence_fingerprint(s)
    }
    fn evaluate(&self, ctx: &DiagnosticContext<'_>) -> Result<Vec<RuleMatch>, SreContractError> {
        let mut findings = SendLatencyV2.evaluate(ctx)?;
        findings.retain(|f| f.reason_code != CODES[2]);
        let Some(s) = ctx.evidence(STAGES) else {
            return Ok(findings);
        };
        let Some(rows) = samples(s, s.observed_at.timestamp_millis()) else {
            return Ok(findings);
        };
        let mut finding = |code: &'static str, text: String, outcome| {
            if let Some(citation) = ctx.cite(STAGES, text.clone()) {
                findings.push(
                    RuleMatch::new(
                        code,
                        text,
                        if outcome == FindingVerdict::Fault {
                            Severity::Warning
                        } else {
                            Severity::Info
                        },
                        outcome,
                    )
                    .with_support(citation),
                );
            }
        };
        let topic = s.resource.strip_prefix("send-stages/").unwrap_or_default();
        for (stage, code) in [("producer_sync", CODES[3]), ("proxy_forward", CODES[5])] {
            let population: Vec<_> = rows.values().filter(|r| r.stage == stage).collect();
            if let (Some(min), Some(max)) = (
                population.iter().map(|r| r.end - r.start).min(),
                population.iter().map(|r| r.end - r.start).max(),
            ) {
                let rates = population
                    .iter()
                    .map(|r| r.ppm)
                    .collect::<std::collections::BTreeSet<_>>();
                finding(
                    code,
                    format!(
                        "Topic {topic}: {} retained {stage} spans, {} to {} ms, configured sampling {:?} per million. Window {} to {} UTC.",
                        population.len(),
                        min as f64 / 1e6,
                        max as f64 / 1e6,
                        rates,
                        s.time_range.start,
                        s.time_range.end
                    ),
                    FindingVerdict::Inconclusive,
                );
            }
        }
        let timeouts = rows
            .values()
            .filter(|r| r.stage == "producer_sync" && r.outcome == "timeout")
            .count();
        if timeouts > 0 {
            finding(
                CODES[4],
                format!("Topic {topic}: {timeouts} sampled Producer calls ended in timeout."),
                FindingVerdict::Fault,
            );
        }
        let pairs = direct_pairs(&rows);
        if pairs > 0 {
            finding(
                CODES[6],
                format!(
                    "Topic {topic}: {pairs} Proxy forwards have a directly observed Producer parent in the same trace and time interval."
                ),
                FindingVerdict::Inconclusive,
            );
        }
        let mut incomplete = RuleMatch::new(
            CODES[2],
            "Sampled calls and Broker histograms measure separate populations",
            Severity::Info,
            FindingVerdict::Inconclusive,
        );
        for gap in gaps(&rows) {
            incomplete = incomplete.with_missing(gap);
        }
        if let Some(citation) = ctx.cite(
            STAGES,
            "Retained trace samples cover only instrumented calls within the selected window",
        ) {
            findings.push(incomplete.with_support(citation));
        }
        Ok(findings)
    }
}

struct Sample<'a> {
    stage: &'a str,
    outcome: &'a str,
    ppm: u64,
    start: i64,
    end: i64,
    parent: Option<u64>,
}
type Rows<'a> = BTreeMap<(u64, u64), Sample<'a>>;

fn samples(snapshot: &EvidenceSnapshot, at: i64) -> Option<Rows<'_>> {
    let EvidenceContent::Inline(c) = &snapshot.content else {
        return None;
    };
    let topic = snapshot.resource.strip_prefix("send-stages/")?;
    if snapshot.source != "tempo"
        || snapshot.exposure != EvidenceExposure::TempoApi
        || topic.is_empty()
        || topic == "other"
        || topic.len() > 255
        || !topic
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'%' | b':'))
        || c["observation_schema"] != "rocketmq.send-stage-samples.v1"
        || c["coverage"] != "sampled"
        || c["unit"] != "ns"
        || c["topic"] != topic
        || c["tenant_id"] != snapshot.tenant_id.to_string()
        || c["cluster_id"] != snapshot.cluster_id.to_string()
        || c["search_clipped"].as_bool().is_none()
        || !snapshot.partial
        || snapshot.coverage != rocketmq_sre_contracts::CoverageStatus::Partial
    {
        return None;
    }
    let from = c["window_start"]
        .as_str()?
        .parse::<rocketmq_sre_contracts::SreTimestamp>()
        .ok()?;
    let to = c["window_end"]
        .as_str()?
        .parse::<rocketmq_sre_contracts::SreTimestamp>()
        .ok()?;
    if from.timestamp_micros() != snapshot.time_range.start.timestamp_micros()
        || to.timestamp_micros() != snapshot.time_range.end.timestamp_micros()
        || from >= to
        || to > snapshot.observed_at
        || snapshot.observed_at.timestamp_millis() > at
        || at.checked_sub(snapshot.observed_at.timestamp_millis())? > 300_000
    {
        return None;
    }
    let raw = c["samples"].as_array()?;
    if raw.len() > 32 {
        return None;
    }
    let mut output = Rows::new();
    for row in raw {
        let ordinal = |v: &Value, max| v.as_u64().filter(|n| *n > 0 && *n <= max);
        let trace = ordinal(&row["trace"], 8)?;
        let span = ordinal(&row["span"], 32)?;
        let parent = if row.get("parent")?.is_null() {
            None
        } else {
            Some(ordinal(&row["parent"], 32)?)
        };
        let stage = row["stage"]
            .as_str()
            .filter(|v| matches!(*v, "producer_sync" | "proxy_forward"))?;
        let outcome = row["outcome"]
            .as_str()
            .filter(|v| matches!(*v, "completed" | "timeout" | "error"))?;
        let ppm = row["root_sampling_ppm"].as_u64().filter(|n| *n <= 1_000_000)?;
        let start = row["start_ns"].as_str()?.parse().ok()?;
        let end = row["end_ns"].as_str()?.parse().ok()?;
        if parent == Some(span)
            || start < from.timestamp_nanos_opt()?
            || end > to.timestamp_nanos_opt()?
            || end < start
            || at.checked_sub(end / 1_000_000)? > 300_000
        {
            return None;
        }
        if output
            .insert(
                (trace, span),
                Sample {
                    stage,
                    outcome,
                    ppm,
                    start,
                    end,
                    parent,
                },
            )
            .is_some()
        {
            return None;
        }
    }
    for (&(trace, span), row) in &output {
        let mut visited = std::collections::BTreeSet::from([span]);
        let mut parent = row.parent;
        while let Some(id) = parent {
            if !visited.insert(id) {
                return None;
            }
            parent = output.get(&(trace, id))?.parent;
        }
    }
    Some(output)
}

fn direct_pairs(rows: &Rows<'_>) -> usize {
    rows.iter()
        .filter(|((trace, _), child)| {
            child.stage == "proxy_forward"
                && child
                    .parent
                    .and_then(|id| rows.get(&(*trace, id)))
                    .is_some_and(|p| p.stage == "producer_sync" && p.start <= child.start && child.end <= p.end)
        })
        .count()
}
fn gaps(rows: &Rows<'_>) -> Vec<String> {
    let mut gaps = vec![
        "send-stages.full_population_coverage".to_owned(),
        "send-stages.network_measurement".to_owned(),
    ];
    for stage in ["producer_sync", "proxy_forward"] {
        if !rows.values().any(|r| r.stage == stage) {
            gaps.push(format!("send-stages.{stage}"));
        }
    }
    if direct_pairs(rows) == 0 {
        gaps.push("send-stages.direct_parent_correlation".to_owned());
    }
    gaps
}
