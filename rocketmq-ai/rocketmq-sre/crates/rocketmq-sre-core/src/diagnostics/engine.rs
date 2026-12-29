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
use std::collections::BTreeSet;

use rocketmq_sre_contracts::CoverageStatus;
use rocketmq_sre_contracts::EvidenceContent;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::EvidenceRelation;
use rocketmq_sre_contracts::EvidenceSnapshot;

use super::ConfidenceInputs;
use super::DiagnosticFinding;
use super::DiagnosticPack;
use super::DiagnosticPackRegistry;
use super::DiagnosticReport;
use super::DiagnosticStatus;
use super::EvidenceRequirement;
use super::FindingVerdict;
use super::PackVersion;
use super::RuleEvidence;
use super::calculate_confidence;
use super::types::seal_evidence;
use rocketmq_sre_contracts::SreContractError;

#[derive(Debug, Default)]
struct RequirementMatch<'a> {
    usable: Vec<&'a EvidenceSnapshot>,
    unsupported: bool,
}

/// Read-only view over evidence matched to one pack's declared requirements.
#[derive(Debug)]
pub struct DiagnosticContext<'a> {
    required: &'static [EvidenceRequirement],
    optional: &'static [EvidenceRequirement],
    matches: BTreeMap<&'static str, RequirementMatch<'a>>,
}

impl<'a> DiagnosticContext<'a> {
    fn new(pack: &dyn DiagnosticPack, evidence: &'a [EvidenceSnapshot], as_of_unix_ms: Option<i64>) -> Self {
        let required = pack.required_evidence();
        let optional = pack.optional_evidence();
        let max_freshness_seconds = pack.max_evidence_freshness_seconds();
        let mut matches = BTreeMap::new();

        for requirement in required.iter().chain(optional) {
            let mut matched = RequirementMatch::default();
            for snapshot in evidence.iter().filter(|snapshot| {
                snapshot.source == requirement.source && snapshot.resource.starts_with(requirement.resource_prefix)
            }) {
                // Live selection supplies its pinned assessment instant. Legacy
                // replay without that instant retains the recorded age gate.
                let fresh = match as_of_unix_ms {
                    None => snapshot.freshness_seconds <= max_freshness_seconds,
                    Some(at) => super::EvidenceCandidate::from(snapshot)
                        .age_ms(at)
                        .is_some_and(|age| (0..=i128::from(max_freshness_seconds) * 1000).contains(&age)),
                };
                if !fresh {
                    continue;
                }
                match snapshot.coverage {
                    CoverageStatus::Available | CoverageStatus::Partial
                        if matches!(snapshot.content, EvidenceContent::Inline(_)) =>
                    {
                        matched.usable.push(snapshot);
                    }
                    CoverageStatus::NotProductionVerified => matched.unsupported = true,
                    CoverageStatus::Available | CoverageStatus::Partial | CoverageStatus::Missing => {}
                }
            }
            sort_usable_evidence(&mut matched.usable);
            matches.insert(requirement.key, matched);
        }

        Self {
            required,
            optional,
            matches,
        }
    }

    /// Returns the preferred usable snapshot for a requirement.
    ///
    /// Complete evidence is preferred over partial evidence, then the newest
    /// observation wins with the evidence ID as a deterministic tie-breaker.
    #[must_use]
    pub fn evidence(&self, requirement_key: &str) -> Option<&'a EvidenceSnapshot> {
        self.matches.get(requirement_key)?.usable.first().copied()
    }

    /// Returns all usable snapshots in preferred-evidence order.
    #[must_use]
    pub fn all_evidence(&self, requirement_key: &str) -> &[&'a EvidenceSnapshot] {
        self.matches
            .get(requirement_key)
            .map_or(&[], |matched| matched.usable.as_slice())
    }

    /// Whether at least one queryable inline snapshot satisfies a requirement.
    #[must_use]
    pub fn is_available(&self, requirement_key: &str) -> bool {
        self.evidence(requirement_key).is_some()
    }

    /// Reads a boolean from an inline evidence object using a dotted path.
    #[must_use]
    pub fn bool(&self, requirement_key: &str, path: &str) -> Option<bool> {
        let snapshot = self.evidence(requirement_key)?;
        let EvidenceContent::Inline(content) = &snapshot.content else {
            return None;
        };
        let mut value = content;
        for segment in path.split('.') {
            value = value.get(segment)?;
        }
        value.as_bool()
    }

    /// Reads a number from an inline evidence object using a dotted path.
    #[must_use]
    pub fn number(&self, requirement_key: &str, path: &str) -> Option<f64> {
        let snapshot = self.evidence(requirement_key)?;
        let EvidenceContent::Inline(content) = &snapshot.content else {
            return None;
        };
        let mut value = content;
        for segment in path.split('.') {
            value = value.get(segment)?;
        }
        value.as_f64()
    }

    /// Reads a string from an inline evidence object using a dotted path.
    #[must_use]
    pub fn text(&self, requirement_key: &str, path: &str) -> Option<&str> {
        let snapshot = self.evidence(requirement_key)?;
        let EvidenceContent::Inline(content) = &snapshot.content else {
            return None;
        };
        let mut value = content;
        for segment in path.split('.') {
            value = value.get(segment)?;
        }
        value.as_str()
    }

    /// Creates a citation to the first usable snapshot for a requirement.
    #[must_use]
    pub fn cite(&self, requirement_key: &str, rationale: impl Into<String>) -> Option<RuleEvidence> {
        self.evidence(requirement_key)
            .map(|snapshot| RuleEvidence::new(snapshot.evidence_id, rationale))
    }

    fn missing_required(&self) -> Vec<String> {
        self.required
            .iter()
            .filter(|requirement| !self.is_available(requirement.key))
            .map(|requirement| requirement.key.to_owned())
            .collect()
    }

    fn missing_optional(&self) -> Vec<String> {
        self.optional
            .iter()
            .filter(|requirement| !self.is_available(requirement.key))
            .map(|requirement| requirement.key.to_owned())
            .collect()
    }

    fn unsupported_required(&self) -> Vec<String> {
        self.required
            .iter()
            .filter(|requirement| {
                self.matches
                    .get(requirement.key)
                    .is_some_and(|matched| matched.unsupported && matched.usable.is_empty())
            })
            .map(|requirement| requirement.key.to_owned())
            .collect()
    }

    fn coverage_inputs(&self) -> ConfidenceInputs {
        let required_available = self
            .required
            .iter()
            .filter(|requirement| self.is_available(requirement.key))
            .count();
        let optional_available = self
            .optional
            .iter()
            .filter(|requirement| self.is_available(requirement.key))
            .count();
        let partial_evidence = self
            .required
            .iter()
            .chain(self.optional)
            .filter_map(|requirement| self.evidence(requirement.key))
            .filter(|snapshot| snapshot.partial || snapshot.coverage == CoverageStatus::Partial)
            .count();
        let unsupported_required = self.unsupported_required().len();

        ConfidenceInputs {
            required_total: as_u16(self.required.len()),
            required_available: as_u16(required_available),
            optional_total: as_u16(self.optional.len()),
            optional_available: as_u16(optional_available),
            partial_evidence: as_u16(partial_evidence),
            missing_required: as_u16(self.missing_required().len()),
            unsupported_required: as_u16(unsupported_required),
            ..ConfidenceInputs::default()
        }
    }
}

fn evidence_priority(snapshot: &EvidenceSnapshot) -> u8 {
    u8::from(snapshot.partial || snapshot.coverage != CoverageStatus::Available)
}

fn sort_usable_evidence(evidence: &mut [&EvidenceSnapshot]) {
    evidence.sort_by(|left, right| {
        evidence_priority(left)
            .cmp(&evidence_priority(right))
            .then_with(|| right.observed_at.cmp(&left.observed_at))
            .then_with(|| left.evidence_id.cmp(&right.evidence_id))
    });
}

/// Offline-capable deterministic diagnostic engine.
#[derive(Debug)]
pub struct DiagnosticEngine {
    registry: DiagnosticPackRegistry,
}

impl DiagnosticEngine {
    /// Creates an engine from an explicit pack registry.
    #[must_use]
    pub const fn new(registry: DiagnosticPackRegistry) -> Self {
        Self { registry }
    }

    /// Returns the immutable versioned registry.
    #[must_use]
    pub const fn registry(&self) -> &DiagnosticPackRegistry {
        &self.registry
    }

    /// Evaluates a base or major-qualified pack reference.
    ///
    /// # Errors
    ///
    /// Fails closed on an unknown pack, invalid evidence hash, mixed scope,
    /// unsafe message content, or a pack conclusion with missing citations.
    pub fn evaluate(
        &self,
        pack_reference: &str,
        evidence: &[EvidenceSnapshot],
    ) -> Result<DiagnosticReport, SreContractError> {
        let pack = self.registry.resolve(pack_reference).ok_or_else(|| {
            rocketmq_sre_contracts::SreContractError::new(rocketmq_sre_contracts::PublicErrorCode::DescriptorNotFound)
        })?;
        self.evaluate_pack(pack, evidence, None)
    }

    /// Evaluates an exact semantic version.
    ///
    /// # Errors
    ///
    /// Returns [`rocketmq_sre_contracts::SreContractError`] when the version is not
    /// registered, otherwise the same fail-closed errors as [`Self::evaluate`].
    pub fn evaluate_version(
        &self,
        id: &str,
        version: PackVersion,
        evidence: &[EvidenceSnapshot],
    ) -> Result<DiagnosticReport, SreContractError> {
        let pack = self.registry.get(id, version).ok_or_else(|| {
            rocketmq_sre_contracts::SreContractError::new(rocketmq_sre_contracts::PublicErrorCode::DescriptorNotFound)
        })?;
        self.evaluate_pack(pack, evidence, None)
    }

    /// Evaluates rule inputs admitted by the shared evidence selector for
    /// this exact pack version and assessment instant. Pass only the selected
    /// inputs, excluding observations cited solely to explain gaps.
    ///
    /// # Errors
    /// Returns the same errors as [`Self::evaluate_version`].
    pub fn evaluate_selected_version(
        &self,
        id: &str,
        version: PackVersion,
        evidence: &[EvidenceSnapshot],
        as_of_unix_ms: i64,
    ) -> Result<DiagnosticReport, SreContractError> {
        let pack = self.registry.get(id, version).ok_or_else(|| {
            rocketmq_sre_contracts::SreContractError::new(rocketmq_sre_contracts::PublicErrorCode::DescriptorNotFound)
        })?;
        self.evaluate_pack(pack, evidence, Some(as_of_unix_ms))
    }

    fn evaluate_pack(
        &self,
        pack: &dyn DiagnosticPack,
        evidence: &[EvidenceSnapshot],
        as_of_unix_ms: Option<i64>,
    ) -> Result<DiagnosticReport, SreContractError> {
        validate_evidence_set(evidence)?;
        pack.validate_evidence(evidence)?;
        let context = DiagnosticContext::new(pack, evidence, as_of_unix_ms);
        let mut missing_required = context.missing_required();
        for requirement in pack.required_evidence() {
            if let Some(snapshot) = context.evidence(requirement.key) {
                missing_required.extend(pack.missing_evidence_facts(requirement.key, snapshot));
            }
        }
        let missing_optional = context.missing_optional();
        let unsupported_required = context.unsupported_required();

        if !unsupported_required.is_empty() {
            return Ok(DiagnosticReport {
                pack_id: pack.qualified_id(),
                pack_version: pack.version(),
                output_schema: pack.output_schema(),
                status: DiagnosticStatus::Unsupported,
                findings: Vec::new(),
                missing_required_evidence: missing_required,
                missing_optional_evidence: missing_optional,
                follow_up_queries: pack.follow_up_queries().to_vec(),
            });
        }

        let rule_matches = pack.evaluate(&context)?;
        if missing_required.is_empty() && rule_matches.is_empty() {
            return Err(rocketmq_sre_contracts::SreContractError::new(
                rocketmq_sre_contracts::PublicErrorCode::InvalidDescriptor,
            ));
        }

        let evidence_ids = evidence
            .iter()
            .map(|snapshot| snapshot.evidence_id)
            .collect::<BTreeSet<_>>();
        let mut findings = Vec::with_capacity(rule_matches.len());
        for rule_match in rule_matches {
            if !pack.rule_codes().contains(&rule_match.reason_code) {
                return Err(rocketmq_sre_contracts::SreContractError::new(
                    rocketmq_sre_contracts::PublicErrorCode::InvalidDescriptor,
                ));
            }
            findings.push(seal_finding(
                pack,
                rule_match,
                &context,
                &missing_required,
                &evidence_ids,
            )?);
        }
        findings.sort_by(|left, right| {
            right
                .severity
                .cmp(&left.severity)
                .then_with(|| left.reason_code.cmp(&right.reason_code))
        });

        let status = if !missing_required.is_empty() {
            DiagnosticStatus::Inconclusive
        } else if findings.iter().any(|finding| finding.outcome == FindingVerdict::Fault) {
            DiagnosticStatus::Fault
        } else if findings
            .iter()
            .any(|finding| finding.outcome == FindingVerdict::Inconclusive)
        {
            DiagnosticStatus::Inconclusive
        } else {
            DiagnosticStatus::Healthy
        };

        Ok(DiagnosticReport {
            pack_id: pack.qualified_id(),
            pack_version: pack.version(),
            output_schema: pack.output_schema(),
            status,
            findings,
            missing_required_evidence: missing_required,
            missing_optional_evidence: missing_optional,
            follow_up_queries: pack.follow_up_queries().to_vec(),
        })
    }
}

fn validate_evidence_set(evidence: &[EvidenceSnapshot]) -> Result<(), SreContractError> {
    let mut ids = BTreeSet::new();
    let mut tenant = None;
    let mut cluster = None;

    for snapshot in evidence {
        snapshot.verify_content_hash()?;
        if !ids.insert(snapshot.evidence_id) {
            return Err(rocketmq_sre_contracts::SreContractError::new(
                rocketmq_sre_contracts::PublicErrorCode::InvalidDescriptor,
            ));
        }
        if tenant.is_some_and(|expected| expected != snapshot.tenant_id) {
            return Err(rocketmq_sre_contracts::SreContractError::new(
                rocketmq_sre_contracts::PublicErrorCode::TenantMismatch,
            ));
        }
        if cluster.is_some_and(|expected| expected != snapshot.cluster_id) {
            return Err(rocketmq_sre_contracts::SreContractError::new(
                rocketmq_sre_contracts::PublicErrorCode::ClusterNotAllowed,
            ));
        }
        tenant.get_or_insert(snapshot.tenant_id);
        cluster.get_or_insert(snapshot.cluster_id);
    }
    Ok(())
}

fn seal_finding(
    _pack: &dyn DiagnosticPack,
    rule_match: super::RuleMatch,
    context: &DiagnosticContext<'_>,
    missing_required: &[String],
    evidence_ids: &BTreeSet<EvidenceId>,
) -> Result<DiagnosticFinding, SreContractError> {
    if rule_match.supporting_evidence.is_empty() {
        return Err(rocketmq_sre_contracts::SreContractError::new(
            rocketmq_sre_contracts::PublicErrorCode::InvalidDescriptor,
        ));
    }
    for citation in rule_match
        .supporting_evidence
        .iter()
        .chain(&rule_match.counter_evidence)
    {
        if !evidence_ids.contains(&citation.evidence_id) {
            return Err(rocketmq_sre_contracts::SreContractError::new(
                rocketmq_sre_contracts::PublicErrorCode::InvalidDescriptor,
            ));
        }
    }

    let mut confidence_inputs = context.coverage_inputs();
    confidence_inputs.supporting_signals =
        u16::from(rule_match.matched_signal_count).max(as_u16(rule_match.supporting_evidence.len()));
    confidence_inputs.counter_signals = as_u16(rule_match.counter_evidence.len());
    confidence_inputs.missing_required = confidence_inputs
        .missing_required
        .saturating_add(as_u16(rule_match.missing_evidence.len()));
    let confidence = calculate_confidence(confidence_inputs);
    let mut missing_evidence = rule_match.missing_evidence;
    missing_evidence.extend(missing_required.iter().cloned());
    missing_evidence.sort();
    missing_evidence.dedup();

    let supporting_evidence = rule_match
        .supporting_evidence
        .into_iter()
        .map(|evidence| seal_evidence(evidence, EvidenceRelation::Supports, confidence.percent))
        .collect();
    let counter_evidence = rule_match
        .counter_evidence
        .into_iter()
        .map(|evidence| seal_evidence(evidence, EvidenceRelation::Contradicts, confidence.percent))
        .collect();

    Ok(DiagnosticFinding {
        reason_code: rule_match.reason_code.to_owned(),
        root_cause: rule_match.root_cause,
        severity: rule_match.severity,
        outcome: rule_match.outcome,
        confidence,
        supporting_evidence,
        counter_evidence,
        missing_evidence,
    })
}

fn as_u16(value: usize) -> u16 {
    u16::try_from(value).unwrap_or(u16::MAX)
}

#[cfg(test)]
mod tests {
    use chrono::Duration;
    use chrono::Utc;
    use rocketmq_sre_contracts::ClusterId;
    use rocketmq_sre_contracts::CorrelationId;
    use rocketmq_sre_contracts::EvidenceQuery;
    use rocketmq_sre_contracts::QueryId;
    use rocketmq_sre_contracts::TenantId;
    use rocketmq_sre_contracts::TimeRange;
    use rocketmq_sre_contracts::current_evidence_schema;
    use serde_json::json;

    use super::*;

    fn snapshot(
        tenant_id: TenantId,
        cluster_id: ClusterId,
        observed_at: chrono::DateTime<Utc>,
        partial: bool,
    ) -> EvidenceSnapshot {
        let mut snapshot = EvidenceSnapshot::capture(
            EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id,
                cluster_id,
                source: "rocketmq-mcp".to_owned(),
                resource: "consumer-lag/group/topic".to_owned(),
                time_range: TimeRange::new(observed_at, observed_at).expect("time range"),
            },
            current_evidence_schema(),
            observed_at,
            EvidenceContent::Inline(json!({"total_lag": 10})),
        )
        .expect("evidence");
        snapshot.partial = partial;
        snapshot.coverage = if partial {
            CoverageStatus::Partial
        } else {
            CoverageStatus::Available
        };
        snapshot
    }

    #[test]
    fn complete_evidence_precedes_newer_partial_evidence() {
        let tenant_id = TenantId::new();
        let cluster_id = ClusterId::new();
        let now = Utc::now();
        let complete = snapshot(tenant_id, cluster_id, now - Duration::seconds(2), false);
        let partial = snapshot(tenant_id, cluster_id, now, true);
        let mut evidence = [&partial, &complete];

        sort_usable_evidence(&mut evidence);

        assert_eq!(evidence[0].evidence_id, complete.evidence_id);
        assert_eq!(evidence[1].evidence_id, partial.evidence_id);
    }

    #[test]
    fn newest_evidence_wins_within_the_same_completeness_class() {
        let tenant_id = TenantId::new();
        let cluster_id = ClusterId::new();
        let now = Utc::now();
        let older = snapshot(tenant_id, cluster_id, now - Duration::seconds(2), false);
        let newer = snapshot(tenant_id, cluster_id, now, false);
        let mut evidence = [&older, &newer];

        sort_usable_evidence(&mut evidence);

        assert_eq!(evidence[0].evidence_id, newer.evidence_id);
        assert_eq!(evidence[1].evidence_id, older.evidence_id);
    }
}
