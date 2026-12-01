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

use std::collections::BTreeSet;
use std::sync::LazyLock;

use rocketmq_sre_contracts::{
    ContractJsonValue as Value, EvidenceContent, EvidenceExposure, EvidenceFieldContract, EvidenceSnapshot,
    SreContractError,
};

use super::StorePressureV2;
use crate::diagnostics::{
    DiagnosticContext, DiagnosticPack, EvidenceRequirement, FindingVerdict, FollowUpQuery, PackVersion, RuleMatch,
    Severity,
};

const REQUIREMENT: &str = "store-pressure";
const FLUSH: &str = "STORE_FLUSH_FRONTIER_STALLED";
const DISPATCH: &str = "STORE_DISPATCH_FRONTIER_STALLED";
const WAL_BYTES: &str = "TIERED_RETRY_BYTES_AT_POLICY";
const WAL_AGE: &str = "TIERED_RETRY_AGE_EXCEEDS_POLICY";
const PROGRESS: &str = "STORE_PROGRESS_WINDOW_ASSESSED";
const FLUSH_ADVANCING: &str = "STORE_FLUSH_FRONTIER_ADVANCING";
const DISPATCH_ADVANCING: &str = "STORE_DISPATCH_FRONTIER_ADVANCING";
const FLUSH_IDLE: &str = "STORE_FLUSH_NO_PENDING_WORK";
const DISPATCH_IDLE: &str = "STORE_DISPATCH_NO_PENDING_WORK";
const TIERED_ADVANCING: &str = "TIERED_CURSOR_ADVANCING";

/// Same-incarnation source progress under the versioned 30-second SRE observation policy.
#[derive(Debug)]
pub struct StorePressureV3;

impl DiagnosticPack for StorePressureV3 {
    fn id(&self) -> &'static str {
        StorePressureV2.id()
    }
    fn version(&self) -> PackVersion {
        PackVersion::new(3, 0, 0)
    }
    fn applicable_components(&self) -> &'static [&'static str] {
        StorePressureV2.applicable_components()
    }
    fn required_evidence(&self) -> &'static [EvidenceRequirement] {
        StorePressureV2.required_evidence()
    }
    fn optional_evidence(&self) -> &'static [EvidenceRequirement] {
        &[]
    }
    fn evidence_fields(&self, key: &str) -> Vec<EvidenceFieldContract> {
        StorePressureV2.evidence_fields(key)
    }
    fn rule_codes(&self) -> &'static [&'static str] {
        static CODES: LazyLock<Vec<&'static str>> = LazyLock::new(|| {
            StorePressureV2
                .rule_codes()
                .iter()
                .copied()
                .chain([
                    FLUSH,
                    DISPATCH,
                    WAL_BYTES,
                    WAL_AGE,
                    PROGRESS,
                    FLUSH_ADVANCING,
                    DISPATCH_ADVANCING,
                    FLUSH_IDLE,
                    DISPATCH_IDLE,
                    TIERED_ADVANCING,
                ])
                .collect()
        });
        &CODES
    }
    fn follow_up_queries(&self) -> &'static [FollowUpQuery] {
        &[]
    }
    fn accepts_partial_context(&self, key: &str, s: &EvidenceSnapshot, at: i64) -> bool {
        StorePressureV2.accepts_partial_context(key, s, at)
    }
    fn semantic_evidence_fingerprint(&self, s: &EvidenceSnapshot) -> Result<Option<String>, SreContractError> {
        let fields = assessment(s).missing;
        super::store_pressure_v2::context::store_fingerprint(s, true)?
            .map(|digest| rocketmq_sre_contracts::canonical_sha256(&(digest, fields)))
            .transpose()
    }
    fn missing_evidence_facts(&self, key: &str, s: &EvidenceSnapshot) -> Vec<String> {
        if key == REQUIREMENT {
            assessment(s).missing.into_iter().collect()
        } else {
            Vec::new()
        }
    }
    fn evaluate(&self, context: &DiagnosticContext<'_>) -> Result<Vec<RuleMatch>, SreContractError> {
        let Some(snapshot) = context.evidence(REQUIREMENT) else {
            return Ok(vec![]);
        };
        let mut findings = StorePressureV2.evaluate(context)?;
        let mut a = assessment(snapshot);
        findings.retain(|f| {
            if f.reason_code != "STORE_PRESSURE_OBSERVATION_INCOMPLETE" {
                return true;
            }
            a.missing.extend(
                f.missing_evidence
                    .iter()
                    .filter(|s| {
                        s.as_str() != "store-pressure.flush_dispatch_progress"
                            && !s.starts_with("store-pressure.flush_dispatch_progress:")
                            && !s.starts_with("store-pressure.tiered_wal_pressure:")
                    })
                    .cloned(),
            );
            false
        });
        for (code, summary, verdict) in a.findings {
            if let Some(citation) = context.cite(REQUIREMENT, summary.clone()) {
                let severity = if verdict == FindingVerdict::Fault {
                    Severity::Warning
                } else {
                    Severity::Info
                };
                findings.push(RuleMatch::new(code, summary, severity, verdict).with_support(citation));
            }
        }
        let mut summary = RuleMatch::new(
            PROGRESS,
            if a.assessed == 0 {
                "No qualified same-generation Store window"
            } else {
                "Saved Store progress assessed per physical replica"
            },
            Severity::Info,
            FindingVerdict::Inconclusive,
        );
        summary.missing_evidence = a.missing.into_iter().collect();
        if let Some(citation) = context.cite(REQUIREMENT, "Same-replica samples; unknown dimensions remain open") {
            summary = summary.with_support(citation);
        }
        findings.push(summary);
        Ok(findings)
    }
}

#[derive(Default)]
struct Assessment {
    missing: BTreeSet<String>,
    findings: Vec<(&'static str, String, FindingVerdict)>,
    assessed: usize,
}
impl Assessment {
    fn gap(&mut self, key: &str) {
        self.missing.insert(format!("store-pressure.{key}"));
    }
}

fn assessment(snapshot: &EvidenceSnapshot) -> Assessment {
    let mut result = Assessment::default();
    let EvidenceContent::Inline(content) = &snapshot.content else {
        result.gap("source_progress_window");
        return result;
    };
    if snapshot.source != "admin-query"
        || snapshot.exposure != EvidenceExposure::AdminRpc
        || !StorePressureV2.accepts_partial_context(REQUIREMENT, snapshot, snapshot.observed_at.timestamp_millis())
    {
        result.gap("scoped_admin_observation");
        return result;
    }
    if content["unavailable_brokers"].as_u64() != Some(0) {
        result.gap("replica_coverage");
    }
    for row in content["brokers"].as_array().into_iter().flatten() {
        let observation = &row["store_pressure"];
        let progress = &observation["progress"];
        let Some(generation) = progress["source_generation"].as_str().filter(|g| valid_generation(g)) else {
            result.gap("source_generation");
            continue;
        };
        let current = &progress["current"];
        let previous = &progress["previous"];
        if previous["source_generation"] != generation
            || current["source_generation"] != generation
            || !qualified_window(snapshot, observation, previous, current)
        {
            result.gap("same_generation_progress_window");
            continue;
        }
        let broker = row["broker_id"].as_u64().unwrap_or_default();
        let scope = format!(
            "replica {broker}, generation {generation}, {} to {} ms UTC",
            previous["observed_at_millis"], current["observed_at_millis"]
        );
        result.assessed += 1;
        assess_frontier(&mut result, previous, current, Stage::Flush, &scope);
        assess_frontier(&mut result, previous, current, Stage::Dispatch, &scope);
        if observation["tiered_configured"] == true {
            let t = &current["tiered"];
            assess_retry_policy(&mut result, t, &scope);
            let old = &previous["tiered"];
            if t["protected_wal_span_bytes"].as_u64().is_none() {
                result.gap("protected_wal_span_bytes");
            }
            if old["cursor_source_epoch"].as_u64().is_none()
                || old["cursor_source_epoch"] != t["cursor_source_epoch"]
                || !old["cursor_next_offset"]
                    .as_u64()
                    .zip(t["cursor_next_offset"].as_u64())
                    .is_some_and(|(a, b)| a <= b)
            {
                result.gap("tiered_cursor_progress");
            } else if old["cursor_next_offset"] != t["cursor_next_offset"] {
                result.findings.push((
                    TIERED_ADVANCING,
                    format!(
                        "{scope}: durable Tiered cursor advanced from {} to {}",
                        old["cursor_next_offset"], t["cursor_next_offset"]
                    ),
                    FindingVerdict::Inconclusive,
                ));
            }
        } else if observation["tiered_configured"] != false {
            result.gap("tiered_configuration");
        }
    }
    result
}

fn valid_generation(value: &str) -> bool {
    value.len() == 36
        && value.bytes().enumerate().all(|(i, ch)| {
            if [8, 13, 18, 23].contains(&i) {
                ch == b'-'
            } else {
                ch.is_ascii_hexdigit()
            }
        })
        && value != "00000000-0000-0000-0000-000000000000"
}

fn assess_retry_policy(result: &mut Assessment, tiered: &Value, scope: &str) {
    let Some(records) = tiered["retry_records"].as_u64() else {
        result.gap("tiered_retry_policy");
        return;
    };
    if records == 0 {
        return;
    }
    match (
        tiered["retry_source_bytes"].as_u64(),
        tiered["retry_max_bytes"].as_u64(),
    ) {
        (Some(bytes), Some(limit)) if limit > 0 && bytes >= limit => result.findings.push((
            WAL_BYTES,
            format!("{scope}: {bytes} Tiered retry source bytes at limit {limit}"),
            FindingVerdict::Fault,
        )),
        (Some(_), Some(_)) => {}
        _ => result.gap("tiered_retry_byte_policy"),
    }
    match (
        tiered["oldest_retry_age_millis"].as_u64(),
        tiered["retry_max_age_millis"].as_u64(),
    ) {
        (Some(age), Some(limit)) if age > limit => result.findings.push((
            WAL_AGE,
            format!("{scope}: oldest Tiered retry age {age} ms exceeds {limit} ms"),
            FindingVerdict::Fault,
        )),
        (Some(_), Some(_)) => {}
        _ => result.gap("tiered_retry_age_policy"),
    }
}

fn qualified_window(snapshot: &EvidenceSnapshot, observation: &Value, a: &Value, b: &Value) -> bool {
    let bounds = || -> Option<bool> {
        let first = i64::try_from(a["observed_at_millis"].as_u64()?).ok()?;
        let last = i64::try_from(b["observed_at_millis"].as_u64()?).ok()?;
        let outer = i64::try_from(observation["observed_at_millis"].as_u64()?).ok()?;
        let elapsed = b["monotonic_millis"]
            .as_u64()?
            .checked_sub(a["monotonic_millis"].as_u64()?)?;
        let written = a["written_bytes"].as_u64()? <= b["written_bytes"].as_u64()?;
        let nanos = |s: i64, subsec: u32| i128::from(s) * 1_000_000_000 + i128::from(subsec);
        let range = &snapshot.time_range;
        let start_ns = nanos(range.start.timestamp(), range.start.timestamp_subsec_nanos());
        let end_ns = nanos(range.end.timestamp(), range.end.timestamp_subsec_nanos());
        let age = nanos(
            snapshot.observed_at.timestamp(),
            snapshot.observed_at.timestamp_subsec_nanos(),
        ) - i128::from(outer) * 1_000_000;
        Some(
            written
                && (30_000..=300_000).contains(&elapsed)
                && last >= first
                && last.abs_diff(first).abs_diff(elapsed) <= 1000
                && i128::from(first) * 1_000_000 >= start_ns
                && i128::from(last) * 1_000_000 <= end_ns
                && last <= outer
                && outer - last <= 5_000
                && (0..=300_000_000_000).contains(&age),
        )
    };
    bounds() == Some(true)
}

enum Stage {
    Flush,
    Dispatch,
}

fn assess_frontier(result: &mut Assessment, a: &Value, b: &Value, stage: Stage, scope: &str) {
    let (input, completed, stalled, advancing, idle) = match stage {
        Stage::Flush => ("written_bytes", "flushed_bytes", FLUSH, FLUSH_ADVANCING, FLUSH_IDLE),
        Stage::Dispatch => (
            "dispatch_eligible_bytes",
            "dispatched_bytes",
            DISPATCH,
            DISPATCH_ADVANCING,
            DISPATCH_IDLE,
        ),
    };
    let values = a[input]
        .as_u64()
        .zip(b[input].as_u64())
        .zip(a[completed].as_u64().zip(b[completed].as_u64()));
    let Some(((start, end), (before, after))) = values.filter(|((start, end), (before, after))| {
        start <= end
            && before <= after
            && before <= start
            && after <= end
            && Some(*end) <= b["written_bytes"].as_u64()
            && Some(*start) <= a["written_bytes"].as_u64()
    }) else {
        result.gap(completed);
        return;
    };
    if start > before && end > start && after == before {
        result.findings.push((
            stalled,
            format!("{scope}: {completed} stayed at {before} bytes while {input} advanced from {start} to {end} bytes"),
            FindingVerdict::Fault,
        ));
    } else if after > before {
        result.findings.push((
            advancing,
            format!("{scope}: {completed} advanced from {before} to {after} bytes"),
            FindingVerdict::Inconclusive,
        ));
    } else if start == end && before == end {
        result.findings.push((
            idle,
            format!("{scope}: {completed} and {input} remained at {end} bytes with no pending work"),
            FindingVerdict::Inconclusive,
        ));
    } else {
        result.gap(&format!("{completed}_progress_under_load"));
    }
}

#[cfg(test)]
mod tests;
