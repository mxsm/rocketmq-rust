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

use rocketmq_sre_contracts::{
    DiagnosticRequirementQuality, EvidenceContent, InvestigationPackRef, InvestigationRequirementRef,
    InvestigationRunFailure,
};

use super::super::{
    DiagnosticPack, DiagnosticPackRegistry, EvidenceCandidate, EvidenceDecision, EvidenceTarget, PackVersion,
    SourceGeneration, decide_evidence,
};
use super::InvestigationPlanningInput;

pub(super) fn exact_pack<'a>(
    registry: &'a DiagnosticPackRegistry,
    reference: &InvestigationPackRef,
) -> Result<&'a dyn DiagnosticPack, InvestigationRunFailure> {
    let parts = reference
        .pack_version
        .split('.')
        .map(str::parse::<u16>)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| InvestigationRunFailure::PackNotAllowed)?;
    let [major, minor, patch] = parts.as_slice() else {
        return Err(InvestigationRunFailure::PackNotAllowed);
    };
    let version = PackVersion::new(*major, *minor, *patch);
    let (base, _) = reference
        .pack_id
        .rsplit_once(".v")
        .ok_or(InvestigationRunFailure::PackNotAllowed)?;
    let pack = registry
        .get(base, version)
        .ok_or(InvestigationRunFailure::PackNotAllowed)?;
    if pack.qualified_id() != reference.pack_id || pack.version().to_string() != reference.pack_version {
        return Err(InvestigationRunFailure::PackNotAllowed);
    }
    Ok(pack)
}

pub(super) fn requirements(
    pack: &dyn DiagnosticPack,
    reference: &InvestigationPackRef,
    input: &InvestigationPlanningInput<'_>,
) -> Vec<DiagnosticRequirementQuality> {
    decisions(pack, reference, input)
        .into_iter()
        .map(|decision| decision.quality)
        .collect()
}

pub(super) fn decisions(
    pack: &dyn DiagnosticPack,
    reference: &InvestigationPackRef,
    input: &InvestigationPlanningInput<'_>,
) -> Vec<EvidenceDecision> {
    let scope = &input.run.effective_scope;
    let window = &scope.time_range;
    pack.required_evidence()
        .iter()
        .chain(pack.optional_evidence())
        .map(|requirement| {
            let key = InvestigationRequirementRef {
                pack: reference.clone(),
                requirement_id: requirement.key.to_owned(),
            };
            let binding = input
                .bindings
                .iter()
                .find(|binding| binding.requirement == key && binding.scope == *scope);
            let target = EvidenceTarget {
                pack: reference,
                requirement_id: requirement.key,
                tenant_id: scope.tenant_id,
                cluster_id: scope.cluster_id,
                source: requirement.source,
                resource: binding.map_or("", |binding| binding.resource.as_str()),
                generation: SourceGeneration::NotApplicable,
                time_range: window,
                as_of_unix_ms: input.as_of_unix_ms,
            };
            // A Run pins its admitted read and exact saved query even if a
            // broader range would suffice in an unbound cluster inspection.
            let candidates = input
                .evidence
                .iter()
                .filter(|snapshot| {
                    input.run.evidence_ids.contains(&snapshot.evidence_id)
                        && snapshot.time_range.start.timestamp_micros() == window.start.timestamp_micros()
                        && snapshot.time_range.end.timestamp_micros() == window.end.timestamp_micros()
                })
                .map(|row| EvidenceCandidate::for_window(row, window));
            decide_evidence(pack, target, candidates)
        })
        .collect()
}

pub(super) fn input_fingerprint(
    registry: &DiagnosticPackRegistry,
    reference: &InvestigationPackRef,
    qualities: &[DiagnosticRequirementQuality],
    input: &InvestigationPlanningInput<'_>,
) -> Result<String, InvestigationRunFailure> {
    let pack = exact_pack(registry, reference)?;
    let mut facts = vec![];
    for quality in qualities {
        let mut contents = vec![];
        for id in &quality.evidence_ids {
            let snapshot = input
                .evidence
                .iter()
                .find(|snapshot| snapshot.evidence_id == *id)
                .ok_or(InvestigationRunFailure::ScopeMismatch)?;
            let semantic = pack
                .semantic_evidence_fingerprint(snapshot)
                .map_err(|_| InvestigationRunFailure::InvalidInput)?;
            let hash = if let Some(semantic) = semantic {
                semantic
            } else {
                match &snapshot.content {
                    EvidenceContent::Inline(content) => rocketmq_sre_contracts::canonical_sha256(&(
                        &snapshot.source,
                        &snapshot.resource,
                        content,
                        snapshot.coverage,
                        snapshot.partial,
                    )),
                    EvidenceContent::Reference(reference) => rocketmq_sre_contracts::canonical_sha256(&(
                        &snapshot.source,
                        &snapshot.resource,
                        &reference.digest,
                        snapshot.coverage,
                        snapshot.partial,
                    )),
                }
                .map_err(|_| InvestigationRunFailure::InvalidInput)?
            };
            contents.push(hash);
        }
        contents.sort();
        contents.dedup();
        facts.push((&quality.id, quality.required, contents));
    }
    rocketmq_sre_contracts::canonical_sha256(&(reference, &input.run.effective_scope, facts))
        .map_err(|_| InvestigationRunFailure::InvalidInput)
}
