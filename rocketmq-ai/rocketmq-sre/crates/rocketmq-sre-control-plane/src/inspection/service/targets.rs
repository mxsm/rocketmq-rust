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

use std::collections::BTreeMap;

use chrono::DateTime;
use rocketmq_sre_contracts::{ClusterId, ConsumerLagTarget, EvidenceSnapshot, TenantId, TimeRange};
use rocketmq_sre_core::diagnostics::DiagnosticPack;

use super::*;
use crate::evidence::diagnostic::{Binding, DiagnosticPage, Scope, bindings};

struct Object {
    inputs: Vec<EvidenceSnapshot>,
    references: Vec<EvidenceId>,
    metadata: Value,
    gap: bool,
}

fn legacy_replay(pack: &dyn DiagnosticPack) -> bool {
    matches!(
        pack.qualified_id().as_str(),
        "store-pressure.v1" | "send-latency.v1" | "namesrv-route.v1"
    )
}

/// Inspection templates have no declared list of objects. Discover bounded
/// targets only from a required source. Never join facts across their suffixes.
fn object_bindings<'a>(
    pack: &dyn DiagnosticPack,
    page: &'a DiagnosticPage,
    tenant: TenantId,
    cluster: ClusterId,
) -> Vec<(&'a EvidenceSnapshot, Vec<Binding>)> {
    let mut targets = BTreeMap::new();
    for item in pack.required_evidence() {
        for row in &page.items {
            if row.tenant_id != tenant || row.cluster_id != cluster || row.source != item.source {
                continue;
            }
            if let Some(key) = row
                .resource
                .strip_prefix(item.resource_prefix)
                .filter(|key| !key.is_empty())
            {
                targets.entry(key).or_insert(row);
            }
        }
    }
    targets
        .into_iter()
        .map(|(key, anchor)| {
            let targets = bindings(pack, |item| {
                if pack.id() == "consumer-lag" {
                    let lag = ConsumerLagTarget::parse(key)?;
                    return match item.resource_prefix {
                        "consumer-lag/" => Some(lag.resource()),
                        "consumer-runtime/" => Some(format!("consumer-runtime/{}", lag.group())),
                        _ => None,
                    };
                }
                Some(format!("{}{key}", item.resource_prefix))
            });
            (anchor, targets)
        })
        .collect()
}

/// The first pass chooses eligible identities only. Unrelated objects and
/// versions cannot consume another template's object-storage budget.
pub(super) fn pending_content(
    engine: &DiagnosticEngine,
    template: InspectionTemplate,
    page: &DiagnosticPage,
    tenant: TenantId,
    cluster: ClusterId,
    at: DateTime<Utc>,
) -> BTreeSet<EvidenceId> {
    let mut ids = BTreeSet::new();
    if !page
        .items
        .iter()
        .any(|row| matches!(row.content, rocketmq_sre_contracts::EvidenceContent::Reference(_)))
    {
        return ids;
    }
    for pack_id in template_packs(template) {
        let Some(pack) = engine.registry().resolve(pack_id) else {
            continue;
        };
        if legacy_replay(pack) {
            continue;
        }
        for (anchor, targets) in object_bindings(pack, page, tenant, cluster) {
            let scope = Scope {
                tenant,
                cluster,
                window: &anchor.time_range,
                at_ms: at.timestamp_millis(),
            };
            ids.extend(scope.select(pack, &targets, &page.items).pending_content());
        }
    }
    ids
}

fn objects(
    pack: &dyn DiagnosticPack,
    page: &DiagnosticPage,
    tenant: TenantId,
    cluster: ClusterId,
    at: DateTime<Utc>,
) -> Vec<Object> {
    let legacy = legacy_replay(pack);
    let mut results = Vec::new();
    for (anchor, targets) in object_bindings(pack, page, tenant, cluster) {
        if legacy {
            // These three explicitly pinned templates replay the saved source
            // contract, including its original age. Keep unrelated objects out.
            let inputs: Vec<_> = page
                .items
                .iter()
                .filter(|row| {
                    row.tenant_id == tenant
                        && row.cluster_id == cluster
                        && targets.iter().any(|bound| {
                            bound.requirement.source == row.source
                                && bound.resource.as_deref() == Some(row.resource.as_str())
                        })
                })
                .cloned()
                .collect();
            results.push(Object {
                gap: inputs.iter().any(|row| row.partial),
                references: inputs.iter().map(|row| row.evidence_id).collect(),
                inputs,
                metadata: json!({"resource": anchor.resource,"legacy_replay":true}),
            });
            continue;
        }
        let scope = Scope {
            tenant,
            cluster,
            window: &anchor.time_range,
            at_ms: at.timestamp_millis(),
        };
        let selected = scope.select(pack, &targets, &page.items);
        let mut metadata = scope.metadata(&selected, page.truncated);
        metadata["resource"] = json!(anchor.resource);
        results.push(Object {
            gap: selected.required_gap(),
            references: selected.references(),
            inputs: selected.inputs,
            metadata,
        });
    }
    if results.is_empty() {
        let window = TimeRange { start: at, end: at };
        let scope = Scope {
            tenant,
            cluster,
            window: &window,
            at_ms: at.timestamp_millis(),
        };
        let selected = scope.select(pack, &bindings(pack, |_| None), &[]);
        let mut metadata = scope.metadata(&selected, page.truncated);
        metadata["reason_code"] = json!(if page.truncated {
            "inspection_evidence_truncated"
        } else {
            "inspection_target_unobserved"
        });
        results.push(Object {
            inputs: vec![],
            references: vec![],
            metadata,
            gap: true,
        });
    }
    results
}

pub(super) fn inspect_pack(
    engine: &DiagnosticEngine,
    pack_id: &str,
    page: &DiagnosticPage,
    tenant: TenantId,
    cluster: ClusterId,
    at: DateTime<Utc>,
) -> Result<(InspectionPackRun, Vec<NewRecommendation>), ControlPlaneRequestFailure> {
    let pack = engine
        .registry()
        .resolve(pack_id)
        .ok_or_else(|| ControlPlaneError::configuration("inspection pack is not registered"))?;
    let mut summaries = Vec::new();
    let mut references = BTreeSet::new();
    let mut recommendations = Vec::new();
    let mut aggregate: Option<DiagnosticReport> = None;
    let mut partial = page.truncated;
    for object in objects(pack, page, tenant, cluster, at) {
        let report = if legacy_replay(pack) {
            engine.evaluate_version(pack.id(), pack.version(), &object.inputs)
        } else {
            engine.evaluate_selected_version(pack.id(), pack.version(), &object.inputs, at.timestamp_millis())
        }
        .map_err(|source| {
            ControlPlaneRequestFailure::contract(
                crate::ControlPlaneFailure::Validation,
                "diagnostic_evaluation_failed",
                source,
            )
        })?;
        let gap = diagnostic_pack_is_partial(object.gap, !report.missing_required_evidence.is_empty(), report.status);
        partial |= gap;
        references.extend(object.references);
        recommendations.extend(recommendations_from_report(&report));
        let mut metadata = object.metadata;
        metadata["partial"] = json!(gap);
        metadata["status"] = if gap {
            json!("inconclusive")
        } else {
            json!(format!("{:?}", report.status).to_ascii_lowercase())
        };
        summaries.push(metadata);
        if let Some(combined) = &mut aggregate {
            if report.status == DiagnosticStatus::Fault {
                combined.status = DiagnosticStatus::Fault;
            }
            combined.findings.extend(report.findings);
            combined
                .missing_required_evidence
                .extend(report.missing_required_evidence);
            combined
                .missing_optional_evidence
                .extend(report.missing_optional_evidence);
        } else {
            aggregate = Some(report);
        }
    }
    let mut report =
        aggregate.ok_or_else(|| ControlPlaneError::configuration("inspection has no target assessment"))?;
    if partial {
        report.status = DiagnosticStatus::Inconclusive;
    }
    for missing in [
        &mut report.missing_required_evidence,
        &mut report.missing_optional_evidence,
    ] {
        missing.sort();
        missing.dedup();
    }
    let mut output = report_json(&report);
    output["truncated"] = json!(page.truncated);
    output["objects"] = json!(summaries);
    Ok((
        InspectionPackRun {
            pack_id: report.pack_id,
            pack_version: report.pack_version.to_string(),
            input_evidence_ids: references.into_iter().collect(),
            output,
            partial,
            started_at: at,
            completed_at: Utc::now(),
        },
        recommendations,
    ))
}

#[cfg(test)]
pub(super) fn inspection_inputs(
    pack_id: &str,
    evidence: &[EvidenceSnapshot],
    as_of_unix_ms: i64,
) -> Vec<EvidenceSnapshot> {
    let registry = full_registry().unwrap();
    let pack = registry.resolve(pack_id).unwrap();
    let page = DiagnosticPage {
        items: evidence.to_vec(),
        truncated: false,
    };
    let anchor = &evidence[0];
    objects(
        pack,
        &page,
        anchor.tenant_id,
        anchor.cluster_id,
        DateTime::from_timestamp_millis(as_of_unix_ms).unwrap(),
    )
    .into_iter()
    .flat_map(|object| object.inputs)
    .collect()
}
