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

//! Bounded reads and exact per-requirement decisions for live diagnostics.
//! The public Evidence listing retains its existing cursor and ordering.

use std::collections::BTreeSet;
use std::time::Duration;

use tokio::time::{Instant, timeout_at};

use rocketmq_sre_contracts::{
    ClusterId, EvidenceContent, EvidenceId, EvidenceSnapshot, IncidentId, InvestigationPackRef, TenantId, TimeRange,
};
use rocketmq_sre_core::diagnostics::{
    DiagnosticPack, EvidenceCandidate, EvidenceDecision, EvidenceRequirement, EvidenceTarget, SourceGeneration,
    decide_evidence,
};
use serde_json::{Value, json};

use super::EvidenceService;
use super::repository::{evidence_from_row, evidence_query};
use crate::{ControlPlaneRequestFailure, auth::AuthContext};

pub(crate) const INSPECTION_LIMIT: u32 = 200;

pub(crate) struct DiagnosticPage {
    pub items: Vec<EvidenceSnapshot>,
    pub truncated: bool,
}

/// A resource is resolved before either the saved read or the connector read.
/// Absence is a gap. A prefix by itself is never an authorized binding.
pub(crate) struct Binding {
    pub requirement: EvidenceRequirement,
    pub resource: Option<String>,
}

pub(crate) fn bindings(
    pack: &dyn DiagnosticPack,
    resource: impl Fn(EvidenceRequirement) -> Option<String>,
) -> Vec<Binding> {
    pack.required_evidence()
        .iter()
        .chain(pack.optional_evidence())
        .map(|item| Binding {
            requirement: *item,
            resource: resource(*item),
        })
        .collect()
}

pub(crate) struct Scope<'a> {
    pub tenant: TenantId,
    pub cluster: ClusterId,
    pub window: &'a TimeRange,
    pub at_ms: i64,
}

pub(crate) struct Selection {
    pub decisions: Vec<EvidenceDecision>,
    pub inputs: Vec<EvidenceSnapshot>,
}

impl Scope<'_> {
    pub(crate) fn select(
        &self,
        pack: &dyn DiagnosticPack,
        bindings: &[Binding],
        rows: &[EvidenceSnapshot],
    ) -> Selection {
        let reference = InvestigationPackRef {
            pack_id: pack.qualified_id(),
            pack_version: pack.version().to_string(),
        };
        let decisions: Vec<_> = bindings
            .iter()
            .map(|bound| {
                let target = EvidenceTarget {
                    pack: &reference,
                    requirement_id: bound.requirement.key,
                    tenant_id: self.tenant,
                    cluster_id: self.cluster,
                    source: bound.requirement.source,
                    resource: bound.resource.as_deref().unwrap_or_default(),
                    generation: SourceGeneration::NotApplicable,
                    time_range: self.window,
                    as_of_unix_ms: self.at_ms,
                };
                decide_evidence(
                    pack,
                    target,
                    rows.iter().map(|row| EvidenceCandidate::for_window(row, self.window)),
                )
            })
            .collect();
        let inputs = rows
            .iter()
            .filter(|row| {
                decisions
                    .iter()
                    .any(|decision| decision.rule_input == Some(row.evidence_id))
            })
            .cloned()
            .collect();
        Selection { decisions, inputs }
    }

    pub(crate) fn metadata(&self, selection: &Selection, truncated: bool) -> Value {
        json!({
            "evaluated_at_unix_ms": self.at_ms,
            "window": self.window,
            "truncated": truncated,
            "requirements": selection.decisions.iter().map(|decision| json!({
                "id": decision.quality.id,
                "required": decision.quality.required,
                "quality": decision.quality.quality,
                "reason_code": decision.quality.reason_code,
                "observed_at": decision.quality.observed_at,
                "evidence_ids": decision.quality.evidence_ids,
                "missing_fields": decision.quality.missing_fields,
                "rule_input": decision.rule_input,
            })).collect::<Vec<_>>(),
        })
    }
}

impl Selection {
    pub(crate) fn pending_content(&self) -> impl Iterator<Item = EvidenceId> + '_ {
        self.decisions
            .iter()
            .filter(|decision| decision.quality.reason_code == "referenced_content_not_materialized")
            .flat_map(|decision| decision.quality.evidence_ids.iter().copied())
    }

    pub(crate) fn required_gap(&self) -> bool {
        self.decisions.iter().any(EvidenceDecision::required_gap)
    }

    pub(crate) fn references(&self) -> Vec<EvidenceId> {
        self.decisions
            .iter()
            .flat_map(|item| item.quality.evidence_ids.iter().copied())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }
}

/// Object reads are part of the bounded saved-evidence page, never new
/// connector queries. Reserve bytes even when a read fails or times out.
pub(crate) struct ContentBudget {
    deadline: Instant,
    remaining: usize,
}

impl ContentBudget {
    pub(crate) fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            remaining: super::service::MAX_CONTENT_DOWNLOAD_BYTES,
        }
    }
}

impl EvidenceService {
    /// Resolve only selected references. Keep an unreadable reference intact:
    /// the selector must explain its gap without falling back to older data.
    pub(crate) async fn materialize_selected(
        &self,
        auth: &AuthContext,
        budget: &mut ContentBudget,
        rows: &mut [EvidenceSnapshot],
        selected: &BTreeSet<EvidenceId>,
    ) -> Result<(), ControlPlaneRequestFailure> {
        for row in rows.iter_mut().filter(|row| selected.contains(&row.evidence_id)) {
            let EvidenceContent::Reference(reference) = &row.content else {
                continue;
            };
            let Ok(size) = usize::try_from(reference.size_bytes) else {
                continue;
            };
            if size == 0 || size > budget.remaining || size > crate::connector_channel::MAX_RESPONSE_BYTES {
                continue;
            }
            let now = Instant::now();
            if now >= budget.deadline {
                break;
            }
            budget.remaining -= size;
            let deadline = budget.deadline.min(now + Duration::from_secs(10));
            if let Ok(Err(error)) = timeout_at(deadline, self.materialize_reference(auth, row, size)).await
                && matches!(
                    error.failure(),
                    crate::ControlPlaneFailure::Unauthorized | crate::ControlPlaneFailure::Forbidden
                )
            {
                return Err(error);
            }
        }
        Ok(())
    }

    pub(crate) async fn materialize_reference(
        &self,
        auth: &AuthContext,
        row: &mut EvidenceSnapshot,
        max_bytes: usize,
    ) -> Result<(), ControlPlaneRequestFailure> {
        authorize(auth, row.cluster_id)?;
        if row.tenant_id != auth.tenant_id {
            return Err(ControlPlaneRequestFailure::forbidden(
                "tenant_not_allowed",
                "evidence is outside the authenticated tenant",
            ));
        }
        row.verify_content_hash().map_err(|_| {
            ControlPlaneRequestFailure::state("invalid_content_hash", "stored evidence failed integrity validation")
        })?;
        let EvidenceContent::Reference(reference) = &row.content else {
            return Ok(());
        };
        let size = usize::try_from(reference.size_bytes)
            .ok()
            .filter(|&size| size > 0 && size <= max_bytes)
            .ok_or_else(|| {
                ControlPlaneRequestFailure::state("output_too_large", "stored evidence exceeds the bounded read size")
            })?;
        let bytes = self.verified_content(auth, row, size).await?;
        if bytes.len() != size {
            return Err(ControlPlaneRequestFailure::state(
                "invalid_evidence",
                "stored evidence size mismatch",
            ));
        }
        let mut resolved = row.clone();
        resolved.content = EvidenceContent::Inline(serde_json::from_slice(&bytes).map_err(|_| {
            ControlPlaneRequestFailure::state("invalid_evidence", "stored evidence is not bounded JSON")
        })?);
        resolved.content_hash = resolved.compute_content_hash().map_err(|_| {
            ControlPlaneRequestFailure::state("invalid_content_hash", "cannot materialize stored evidence")
        })?;
        *row = resolved;
        Ok(())
    }

    pub(crate) async fn incident_page(
        &self,
        auth: &AuthContext,
        cluster: ClusterId,
        incident: IncidentId,
        bindings: &[Binding],
        window: &TimeRange,
        limit: u32,
    ) -> Result<DiagnosticPage, ControlPlaneRequestFailure> {
        authorize(auth, cluster)?;
        let (sources, resources): (Vec<_>, Vec<_>) = bindings
            .iter()
            .filter_map(|bound| Some((bound.requirement.source, bound.resource.as_deref()?)))
            .unzip();
        // SQL prunes unrelated keys before the bound. Rank the in-window
        // candidate first per read, retaining one outside point for explanation
        // when the requested historical observation is unavailable.
        let rows = sqlx::query(evidence_query(
            " WHERE e.id IN (
                SELECT DISTINCT ON (s.source,s.resource) s.id
                FROM evidence_snapshots s
                JOIN unnest($4::text[], $5::text[]) b(source,resource)
                  ON s.source=b.source AND s.resource=b.resource
                WHERE s.tenant_id=$1 AND s.cluster_id=$2
                  AND (s.expires_at IS NULL OR s.expires_at>NOW())
                  AND EXISTS (SELECT 1 FROM evidence_links l WHERE l.evidence_id=s.id AND l.incident_id=$3)
                ORDER BY s.source,s.resource,
                  CASE WHEN s.source IN ('rocketmq-mcp','admin-query') AND s.resource NOT LIKE 'namesrv-route/%'
                       THEN s.observed_at BETWEEN $6 AND $7
                       ELSE s.time_range_start <= $6 AND s.time_range_end >= $7 END DESC,
                  s.observed_at DESC, s.id DESC
              ) ORDER BY e.observed_at DESC,e.id DESC LIMIT $8",
        ))
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(incident.as_uuid())
        .bind(sources)
        .bind(resources)
        .bind(window.start)
        .bind(window.end)
        .bind(i64::from(limit) + 1)
        .fetch_all(&self.repository.pool)
        .await?;
        page(&rows, limit)
    }

    pub(crate) async fn inspection_page(
        &self,
        auth: &AuthContext,
        cluster: ClusterId,
    ) -> Result<DiagnosticPage, ControlPlaneRequestFailure> {
        authorize(auth, cluster)?;
        // UUID cursor order can hide a newer partial behind an older complete
        // observation. Only the newest row for each exact target consumes space.
        let rows = sqlx::query(evidence_query(
            " WHERE e.id IN (
                SELECT DISTINCT ON (s.source,s.resource) s.id FROM evidence_snapshots s
                WHERE s.tenant_id=$1 AND s.cluster_id=$2 AND (s.expires_at IS NULL OR s.expires_at>NOW())
                ORDER BY s.source,s.resource,s.observed_at DESC,s.id DESC
              ) ORDER BY e.observed_at DESC,e.id DESC LIMIT $3",
        ))
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(i64::from(INSPECTION_LIMIT) + 1)
        .fetch_all(&self.repository.pool)
        .await?;
        page(&rows, INSPECTION_LIMIT)
    }
}

fn page(rows: &[sqlx::postgres::PgRow], limit: u32) -> Result<DiagnosticPage, ControlPlaneRequestFailure> {
    Ok(DiagnosticPage {
        items: rows
            .iter()
            .take(limit as usize)
            .map(evidence_from_row)
            .collect::<Result<_, _>>()?,
        truncated: rows.len() > limit as usize,
    })
}

fn authorize(auth: &AuthContext, cluster: ClusterId) -> Result<(), ControlPlaneRequestFailure> {
    if auth.clusters.contains(&cluster) {
        Ok(())
    } else {
        Err(ControlPlaneRequestFailure::forbidden(
            "cluster_not_allowed",
            "evidence cluster is outside the authenticated scope",
        ))
    }
}
