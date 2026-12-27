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

//! One deterministic decision per authorized diagnostic requirement.
//! Callers own binding resolution, membership checks, read budgets and retries.

use std::collections::BTreeSet;

use rocketmq_sre_contracts::{
    ClusterId, ConsumerLagTarget, CoverageStatus, DiagnosticEvidenceQuality as Quality, DiagnosticRequirementQuality,
    EvidenceContent, EvidenceExposure, EvidenceFieldKind, EvidenceId, EvidenceSnapshot, InvestigationPackRef, TenantId,
    TimeRange,
};

use super::{DiagnosticPack, EvidenceRequirement, EvidenceTemporalPolicy};

#[cfg(test)]
mod tests;

/// Generations are opaque adapter identities, never sortable counters.
/// An adapter that requires a generation but lacks one must use `Unknown`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SourceGeneration<'a> {
    NotApplicable,
    Known(&'a str),
    Unknown,
}

impl SourceGeneration<'_> {
    fn unknown(self) -> bool {
        match self {
            Self::Known(id) => id.trim().is_empty(),
            Self::Unknown => true,
            Self::NotApplicable => false,
        }
    }
}

/// Exactly one age calculation applies to a snapshot.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EvidenceAge {
    /// The source supplied the observation instant. Its age is already implicit.
    ObservedAt,
    /// The envelope timestamp is the capture instant and freshness is the age then.
    AtCapture,
    Unknown,
}

/// The service binds an exact authorized resource to a compiled requirement.
/// The pack itself supplies field contracts and mandatory/optional status.
#[derive(Clone, Copy, Debug)]
pub struct EvidenceTarget<'a> {
    pub pack: &'a InvestigationPackRef,
    pub requirement_id: &'a str,
    pub tenant_id: TenantId,
    pub cluster_id: ClusterId,
    pub source: &'a str,
    pub resource: &'a str,
    pub generation: SourceGeneration<'a>,
    pub time_range: &'a TimeRange,
    pub as_of_unix_ms: i64,
}

/// Adapter facts supplied by the trusted caller, never by the evidence payload.
/// For a range adapter, `requested_range` is a proven subset of the actual upstream request.
/// Set it to `None` when coverage cannot be established.
#[derive(Clone, Copy, Debug)]
pub struct EvidenceCandidate<'a> {
    pub snapshot: &'a EvidenceSnapshot,
    pub generation: SourceGeneration<'a>,
    pub age: EvidenceAge,
    pub requested_range: Option<&'a TimeRange>,
}

// The envelope records what the caller wanted. Only infer coverage when
// the fixed upstream request is known to contain that entire envelope.
// A caller with a narrower authenticated request can set requested_range
// explicitly. In particular, no payload flag or echoed window is a proof.
fn adapter_range<'a>(snapshot: &EvidenceSnapshot, range: &'a TimeRange) -> Option<&'a TimeRange> {
    let query = &snapshot.time_range;
    let (profile, key) = snapshot.resource.split_once('/')?;
    let whole_seconds_cover = (range.end.timestamp() < query.end.timestamp()
        || (range.end.timestamp() == query.end.timestamp() && range.end.timestamp_subsec_nanos() == 0))
        && range.start.timestamp() >= query.start.timestamp();
    match (snapshot.source.as_str(), snapshot.exposure, profile) {
        // These two projections have separate versioned grid validators.
        // A send-latency window is interpreted on the pack's millisecond
        // grid, not the generic Prometheus adapter's whole-second grid.
        ("prometheus", EvidenceExposure::PrometheusApi | EvidenceExposure::Synthetic, "send-latency")
        | ("tempo", EvidenceExposure::TempoApi, "send-stages") => Some(range),
        // LokiSource::query sends nanoseconds. Do not infer coverage
        // outside that representable interval from its saturated fallback.
        ("loki", EvidenceExposure::LokiApi, "logs" | "loki")
            if service_name(key)
                && query.start.timestamp_nanos_opt().is_some()
                && query.end.timestamp_nanos_opt().is_some() =>
        {
            Some(range)
        }
        // The service-search form of TempoSource::query and generic
        // PrometheusSource::query_with_matchers both send integer seconds.
        // Flooring the start widens coverage, flooring the end shortens it.
        ("tempo", EvidenceExposure::TempoApi, "traces" | "tempo")
            if whole_seconds_cover && key.strip_prefix("service/").is_some_and(service_name) =>
        {
            Some(range)
        }
        ("prometheus", EvidenceExposure::PrometheusApi, profile) if whole_seconds_cover => {
            match profile {
                "broker-health"
                | "consumer-runtime"
                | "telemetry-pipeline"
                | "controller-ha"
                | "proxy-connectivity"
                | "retry-dlq"
                | "transaction-message"
                | "pop-revive"
                | "timer-backlog"
                | "queue-hotspot" => Some(range),
                // The capacity adapter replaces start with end minus 30 days.
                "capacity-runway"
                    if query.end.timestamp().saturating_sub(range.start.timestamp()) <= 30 * 24 * 60 * 60 =>
                {
                    Some(range)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

// Matches the connector's bounded service identifier, excluding paths.
fn service_name(key: &str) -> bool {
    (1..=255).contains(&key.len())
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'%' | b':'))
}

impl<'a> EvidenceCandidate<'a> {
    /// Also accepts a narrower target wholly inside the verified request.
    /// For example, a wider stored query can still cover this target even if
    /// the adapter truncated the final fraction of its own end timestamp.
    #[must_use]
    pub fn for_window(snapshot: &'a EvidenceSnapshot, window: &'a TimeRange) -> Self {
        let mut candidate = Self::from(snapshot);
        if candidate.requested_range.is_none()
            && snapshot.time_range.start <= window.start
            && snapshot.time_range.end >= window.end
        {
            candidate.requested_range = adapter_range(snapshot, window);
        }
        candidate
    }

    /// Signed age permits callers to reject future observations separately.
    pub(super) fn age_ms(&self, as_of_unix_ms: i64) -> Option<i128> {
        let elapsed = i128::from(as_of_unix_ms) - i128::from(self.snapshot.observed_at.timestamp_millis());
        if elapsed < 0 {
            return Some(elapsed);
        }
        match self.age {
            EvidenceAge::ObservedAt => Some(elapsed),
            EvidenceAge::AtCapture => Some(elapsed + i128::from(self.snapshot.freshness_seconds) * 1000),
            EvidenceAge::Unknown => None,
        }
    }
}

impl<'a> From<&'a EvidenceSnapshot> for EvidenceCandidate<'a> {
    fn from(snapshot: &'a EvidenceSnapshot) -> Self {
        let profile = snapshot.resource.split('/').next();
        let age = if matches!(
            snapshot.exposure,
            EvidenceExposure::Unknown | EvidenceExposure::Synthetic
        ) || matches!(
            profile,
            Some("namesrv-route" | "store-pressure" | "send-latency" | "send-stages")
        ) {
            // Legacy envelopes and composed projections carry age at capture.
            EvidenceAge::AtCapture
        } else {
            EvidenceAge::ObservedAt
        };
        Self {
            snapshot,
            generation: SourceGeneration::NotApplicable,
            age,
            requested_range: adapter_range(snapshot, &snapshot.time_range),
        }
    }
}

/// `quality.evidence_ids` identifies the citable observation, even for a gap.
/// `rule_input` can additionally admit version-validated partial context. Such
/// context never satisfies a required gap or permits a conclusive diagnosis.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EvidenceDecision {
    pub quality: DiagnosticRequirementQuality,
    pub rule_input: Option<EvidenceId>,
    /// A fresh read could help. This grants no authority, budget or retry.
    pub may_collect: bool,
}

impl EvidenceDecision {
    #[must_use]
    pub fn required_gap(&self) -> bool {
        self.quality.required && self.quality.quality != Quality::Available
    }

    fn outcome(mut self, quality: Quality, reason: &'static str) -> Self {
        self.quality.quality = quality;
        self.quality.reason_code = reason.to_owned();
        self
    }
}

/// Decides one requirement from already authorized, bounded candidates. A
/// matching point inside the target window outranks an out-of-window point.
/// Only after choosing the latest matching observation do we inspect its facts,
/// so even a corrupt new observation cannot uncover an older green result.
#[must_use]
pub fn decide_evidence<'a>(
    pack: &dyn DiagnosticPack,
    target: EvidenceTarget<'_>,
    candidates: impl IntoIterator<Item = EvidenceCandidate<'a>>,
) -> EvidenceDecision {
    let requirement = pack
        .required_evidence()
        .iter()
        .map(|item| (item, true))
        .chain(pack.optional_evidence().iter().map(|item| (item, false)))
        .find(|(item, _)| item.key == target.requirement_id);
    let mut decision = EvidenceDecision {
        quality: DiagnosticRequirementQuality {
            id: target.requirement_id.to_owned(),
            source: requirement.map_or(target.source, |(item, _)| item.source).to_owned(),
            resource_prefix: requirement.map_or("", |(item, _)| item.resource_prefix).to_owned(),
            required: requirement.is_none_or(|(_, required)| required),
            max_age_seconds: pack.max_evidence_freshness_seconds(),
            fields: pack.evidence_fields(target.requirement_id),
            quality: Quality::Missing,
            reason_code: String::new(),
            observed_at: None,
            evidence_ids: vec![],
            missing_fields: vec![],
        },
        rule_input: None,
        may_collect: false,
    };
    if target.pack.pack_id != pack.qualified_id() || target.pack.pack_version != pack.version().to_string() {
        return decision.outcome(Quality::Unknown, "pack_version_mismatch");
    }
    let Some((item, _)) = requirement else {
        return decision.outcome(Quality::Unknown, "compiled_requirement_unknown");
    };
    if !bound(&target, item) {
        return decision.outcome(Quality::Missing, "canonical_binding_unavailable");
    }
    if target.generation.unknown() {
        return decision.outcome(Quality::Unknown, "source_generation_unknown");
    }

    let policy = pack.temporal_evidence_policy();
    let selected = select(&target, policy, candidates);
    decision.may_collect = matches!(
        target.source,
        "admin-query" | "rocketmq-mcp" | "prometheus" | "loki" | "tempo"
    );
    let (candidate, window_gap) = match selected {
        Ok(selected) => selected,
        Err((quality, reason)) => return decision.outcome(quality, reason),
    };
    let snapshot = candidate.snapshot;
    if snapshot.verify_content_hash().is_err() {
        return decision.outcome(Quality::Unknown, "invalid_evidence_content_hash");
    }
    decision.quality.observed_at = Some(snapshot.observed_at);
    decision.quality.evidence_ids.push(snapshot.evidence_id);
    let age_ms = candidate.age_ms(target.as_of_unix_ms);
    if age_ms.is_some_and(|age| age < 0) {
        return decision.outcome(Quality::Unknown, "future_evidence_observation");
    }
    if let Some(reason) = window_gap {
        return decision.outcome(Quality::Unknown, reason);
    }
    let Some(age_ms) = age_ms else {
        return decision.outcome(Quality::Unknown, "source_temporal_contract_unknown");
    };
    if age_ms > i128::from(decision.quality.max_age_seconds) * 1000 {
        return decision.outcome(Quality::Stale, "evidence_max_age_exceeded");
    }
    assess(pack, decision, snapshot, target.as_of_unix_ms)
}

fn bound(target: &EvidenceTarget<'_>, item: &EvidenceRequirement) -> bool {
    target.source == item.source
        && target.time_range.start <= target.time_range.end
        && target
            .resource
            .strip_prefix(item.resource_prefix)
            .is_some_and(|suffix| {
                if item.resource_prefix == "consumer-lag/" {
                    ConsumerLagTarget::parse(suffix).is_some()
                } else {
                    !suffix.chars().any(char::is_control) && suffix.split('/').all(|segment| !segment.trim().is_empty())
                }
            })
}

// The deepest matching scope supplies the reason when no observation qualifies.
// No identifier from a rejected scope or generation is returned.
#[derive(Clone, Copy, Eq, Ord, PartialEq, PartialOrd)]
enum Exclusion {
    Empty,
    Scope,
    Source,
    Resource,
    Generation,
    UnknownGeneration,
}

impl Exclusion {
    fn gap(self) -> (Quality, &'static str) {
        match self {
            Self::Empty => (Quality::Missing, "evidence_not_observed"),
            Self::Scope => (Quality::Missing, "evidence_scope_mismatch"),
            Self::Source => (Quality::Missing, "evidence_source_mismatch"),
            Self::Resource => (Quality::Missing, "evidence_resource_mismatch"),
            Self::Generation => (Quality::Unknown, "source_generation_mismatch"),
            Self::UnknownGeneration => (Quality::Unknown, "source_generation_unknown"),
        }
    }
}

fn select<'a>(
    target: &EvidenceTarget<'_>,
    policy: EvidenceTemporalPolicy,
    candidates: impl IntoIterator<Item = EvidenceCandidate<'a>>,
) -> Result<(EvidenceCandidate<'a>, Option<&'static str>), (Quality, &'static str)> {
    let mut excluded = Exclusion::Empty;
    let mut seen = BTreeSet::new();
    let mut duplicate = false;
    let selected = candidates
        .into_iter()
        .filter_map(|candidate| {
            let snapshot = candidate.snapshot;
            let reason = if snapshot.tenant_id != target.tenant_id || snapshot.cluster_id != target.cluster_id {
                Exclusion::Scope
            } else if snapshot.source != target.source {
                Exclusion::Source
            } else if snapshot.resource != target.resource {
                Exclusion::Resource
            } else if candidate.generation.unknown() {
                Exclusion::UnknownGeneration
            } else if candidate.generation != target.generation {
                Exclusion::Generation
            } else {
                duplicate |= !seen.insert(snapshot.evidence_id);
                return Some((candidate, window_gap(target, policy, candidate)));
            };
            excluded = excluded.max(reason);
            None
        })
        .max_by_key(|(candidate, gap)| {
            let snapshot = candidate.snapshot;
            (gap.is_none(), snapshot.observed_at, snapshot.evidence_id)
        });
    if duplicate {
        return Err((Quality::Unknown, "duplicate_evidence_id"));
    }
    selected.ok_or_else(|| excluded.gap())
}

fn window_gap(
    target: &EvidenceTarget<'_>,
    policy: EvidenceTemporalPolicy,
    candidate: EvidenceCandidate<'_>,
) -> Option<&'static str> {
    let snapshot = candidate.snapshot;
    let start = target.time_range.start.timestamp_micros();
    let end = target.time_range.end.timestamp_micros();
    let covers = |range: &TimeRange| range.start.timestamp_micros() <= start && range.end.timestamp_micros() >= end;
    match target.source {
        "rocketmq-mcp" | "admin-query" if policy == EvidenceTemporalPolicy::CurrentContextOnly => {
            (!covers(&snapshot.time_range)).then_some("evidence_window_mismatch")
        }
        "rocketmq-mcp" | "admin-query" => {
            let point = snapshot.observed_at.timestamp_micros();
            (!(start..=end).contains(&point)).then_some("instant_observation_outside_requested_window")
        }
        // Before exposure metadata was stored, v2 already carried a
        // verifiable millisecond grid, raw histograms and scope. A reference
        // stays a gap until the same checks run on its verified content.
        "prometheus"
            if target.pack.pack_id == "send-latency.v2"
                && target.requirement_id == "send-latency"
                && snapshot.exposure == EvidenceExposure::Unknown
                && candidate.requested_range.is_none() =>
        {
            let verified = matches!(snapshot.content, EvidenceContent::Reference(_))
                || super::packs::assess_send_latency_observation(snapshot, snapshot.observed_at.timestamp_millis())
                    .is_ok();
            (!covers(&snapshot.time_range) || !verified).then_some("historical_window_not_covered")
        }
        "prometheus" | "loki" | "tempo" => (!covers(&snapshot.time_range)
            || !candidate.requested_range.is_some_and(covers))
        .then_some("historical_window_not_covered"),
        _ => Some("source_temporal_contract_unknown"),
    }
}

fn assess(
    pack: &dyn DiagnosticPack,
    mut decision: EvidenceDecision,
    snapshot: &EvidenceSnapshot,
    as_of_unix_ms: i64,
) -> EvidenceDecision {
    match snapshot.coverage {
        CoverageStatus::Missing => return decision.outcome(Quality::Missing, "source_reported_missing"),
        CoverageStatus::NotProductionVerified => {
            decision.may_collect = false;
            return decision.outcome(Quality::Unsupported, "source_reported_unsupported");
        }
        CoverageStatus::Available | CoverageStatus::Partial => {}
    }
    let EvidenceContent::Inline(content) = &snapshot.content else {
        decision.may_collect = false;
        return decision.outcome(Quality::Unknown, "referenced_content_not_materialized");
    };
    let quality = &mut decision.quality;
    if quality.fields.is_empty() {
        return decision.outcome(Quality::Unknown, "compiled_field_contract_unknown");
    }
    quality.missing_fields = quality
        .fields
        .iter()
        .filter(|field| {
            let value = field
                .path
                .split('.')
                .try_fold(content, |value, segment| value.get(segment));
            !value.is_some_and(|value| match field.kind {
                EvidenceFieldKind::Boolean => value.is_boolean(),
                EvidenceFieldKind::Number => value.as_f64().is_some_and(f64::is_finite),
                EvidenceFieldKind::Text => value.is_string(),
            })
        })
        .map(|field| field.path.clone())
        .collect();

    let context_only = pack.temporal_evidence_policy() == EvidenceTemporalPolicy::CurrentContextOnly;
    let missing = pack.missing_evidence_facts(&quality.id, snapshot);
    let accepts_context =
        (context_only || !missing.is_empty()) && pack.accepts_partial_context(&quality.id, snapshot, as_of_unix_ms);
    if context_only && !accepts_context {
        return decision.outcome(Quality::Unknown, "invalid_current_context_observation");
    }
    if !missing.is_empty() {
        quality.missing_fields.extend(missing);
        if accepts_context {
            decision.rule_input = Some(snapshot.evidence_id);
            decision.may_collect = false;
        }
        return decision.outcome(Quality::Partial, "compiled_evidence_facts_incomplete");
    }
    if context_only {
        return decision.outcome(Quality::Partial, "current_context_only");
    }
    if !quality.missing_fields.is_empty() {
        return decision.outcome(Quality::Partial, "required_fields_missing");
    }
    if snapshot.partial || snapshot.coverage == CoverageStatus::Partial {
        return decision.outcome(Quality::Partial, "evidence_partial");
    }
    decision.rule_input = Some(snapshot.evidence_id);
    decision.may_collect = false;
    let reason = if matches!(snapshot.source.as_str(), "rocketmq-mcp" | "admin-query") {
        "instant_point_in_requested_window"
    } else {
        "compiled_fields_qualified"
    };
    decision.outcome(Quality::Available, reason)
}
