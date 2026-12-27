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

use std::collections::BTreeSet;

use chrono::{DateTime, Timelike, Utc};
use rocketmq_sre_contracts::EvidenceSnapshot;
use rocketmq_sre_core::diagnostics::DiagnosticPack;
use tokio::time::timeout_at;

use super::*;
use crate::evidence::diagnostic::{Binding, ContentBudget, DiagnosticPage, Scope, Selection, bindings};

pub(super) struct Collection {
    pub selection: Selection,
    pub as_of_unix_ms: i64,
    pub metadata: Value,
    pub calls: u8,
    pub incomplete: bool,
}

pub(super) fn incident_bindings(pack: &dyn DiagnosticPack, incident: &IncidentView) -> Vec<Binding> {
    let lag = (pack.id() == "consumer-lag")
        .then(|| {
            lag_target(
                incident.incident.resource.as_deref(),
                incident
                    .investigation
                    .as_ref()
                    .and_then(|item| item.resource.as_deref()),
            )
        })
        .flatten();
    bindings(pack, |item| {
        if pack.id() == "consumer-lag" && lag.is_none() {
            return None;
        }
        requirement_resource(item, incident, lag)
    })
}

/// The generic Prometheus adapter sends whole seconds. Choose a reachable
/// cutoff before issuing any reads; never round a user-pinned Run, replay
/// window, or an instantaneous source. A just-created incident with no such
/// interval keeps its real cutoff and cannot be certified by a shorter read.
fn incident_cutoff(pack: &dyn DiagnosticPack, created_at: DateTime<Utc>, now: DateTime<Utc>) -> DateTime<Utc> {
    if pack
        .required_evidence()
        .iter()
        .any(|item| item.source == "prometheus" && item.resource_prefix != "send-latency/")
    {
        return now
            .with_nanosecond(0)
            .filter(|cutoff| *cutoff >= created_at)
            .unwrap_or(now);
    }
    now
}

impl OrchestratorService {
    pub(super) async fn collect_evidence(
        &self,
        auth: &AuthContext,
        incident: &IncidentView,
        pack: &dyn DiagnosticPack,
        correlation_id: CorrelationId,
    ) -> Result<Collection, ControlPlaneRequestFailure> {
        let cluster = incident.incident.cluster_id;
        let at = Utc::now();
        let cutoff = incident_cutoff(pack, incident.incident.created_at, at);
        let window = TimeRange::new(
            incident.incident.created_at.max(at - chrono::Duration::hours(1)),
            cutoff,
        )
        .map_err(|_| {
            ControlPlaneRequestFailure::validation("invalid_request", "incident evidence time range is invalid")
        })?;
        let scope = Scope {
            tenant: auth.tenant_id,
            cluster,
            window: &window,
            at_ms: at.timestamp_millis(),
        };
        let targets = incident_bindings(pack, incident);
        let deadline = tokio::time::Instant::now() + self.limits.evidence_timeout;
        let started = Instant::now();
        let read = self.evidence.incident_page(
            auth,
            cluster,
            incident.incident.id,
            &targets,
            &window,
            self.limits.max_evidence_items,
        );
        let result = timeout_at(deadline, read)
            .instrument(
                self.observability
                    .evidence_collect_span(CorrelationContext::from_id(correlation_id), EvidenceSourceLabel::Other),
            )
            .await
            .map_err(ControlPlaneRequestFailure::unavailable_source)
            .and_then(|result| result);
        self.observability
            .record_evidence_query(EvidenceSourceLabel::Other, result_class(&result), started.elapsed());
        let mut failures = Vec::new();
        let mut page = match result {
            Ok(page) => page,
            Err(error)
                if matches!(
                    error.failure(),
                    crate::ControlPlaneFailure::Unauthorized | crate::ControlPlaneFailure::Forbidden
                ) =>
            {
                return Err(error);
            }
            Err(_) => {
                // An unreadable page cannot be treated as an empty cache and
                // trigger another collection of unknown prior work.
                failures.push("evidence_read_unavailable");
                DiagnosticPage {
                    items: Vec::new(),
                    truncated: true,
                }
            }
        };
        let mut budget = ContentBudget::new(deadline);
        let mut before = scope.select(pack, &targets, &page.items);
        let pending: BTreeSet<_> = before.pending_content().collect();
        if !pending.is_empty() {
            self.evidence
                .materialize_selected(auth, &mut budget, &mut page.items, &pending)
                .await?;
            before = scope.select(pack, &targets, &page.items);
        }
        let saved = page.items.len();
        let mut calls = 1;
        let mut attempted = BTreeSet::new();
        if !page.truncated
            && let Some(channel) = &self.connector_channel
        {
            for (target, decision) in targets.iter().zip(&before.decisions) {
                let Some(resource) = &target.resource else { continue };
                if !decision.may_collect || !attempted.insert((target.requirement.source, resource)) {
                    continue;
                }
                if calls >= self.limits.max_tool_calls || tokio::time::Instant::now() >= deadline {
                    failures.push("evidence_budget_exhausted");
                    break;
                }
                let query = EvidenceQuery {
                    query_id: QueryId::new(),
                    correlation_id,
                    tenant_id: auth.tenant_id,
                    cluster_id: cluster,
                    source: target.requirement.source.to_owned(),
                    resource: resource.clone(),
                    time_range: window.clone(),
                };
                calls += 1;
                let end = Utc::now()
                    + chrono::Duration::from_std(per_query_timeout(
                        self.limits.evidence_timeout,
                        self.limits.max_tool_calls,
                    ))
                    .unwrap_or_else(|_| chrono::Duration::seconds(1));
                // An interrupted enqueue or wait has an unknown outcome. Never
                // enqueue the same read again within this attempt.
                let response = timeout_at(
                    deadline,
                    channel.query_and_wait(auth.tenant_id, cluster, query.clone(), end),
                )
                .await;
                let Ok(Ok(response)) = response else {
                    failures.push("evidence_query_unavailable");
                    continue;
                };
                let Some(snapshot) = response.evidence.filter(|item| matches_query(item, &query)) else {
                    failures.push("evidence_response_unavailable");
                    continue;
                };
                let request = PersistEvidenceRequest {
                    investigation_id: incident.investigation.as_ref().map(|value| value.id),
                    incident_id: Some(incident.incident.id),
                    evidence: snapshot,
                };
                match timeout_at(deadline, self.evidence.persist(auth, request)).await {
                    Ok(Ok(stored)) => {
                        if !page.items.iter().any(|item| item.evidence_id == stored.evidence_id) {
                            page.items.push(stored);
                        }
                    }
                    _ => failures.push("evidence_persistence_unavailable"),
                }
            }
        }
        if page.items.len() > saved {
            // Persistence may externalize a fresh result. Never read a saved
            // reference twice, including after an earlier timeout.
            let current = Scope {
                at_ms: Utc::now().timestamp_millis(),
                ..scope
            };
            let pending = current.select(pack, &targets, &page.items).pending_content().collect();
            self.evidence
                .materialize_selected(auth, &mut budget, &mut page.items[saved..], &pending)
                .await?;
        }
        // The evaluation instant advances independently of the pinned window.
        // A later connector point may be cited, but cannot certify its past.
        let scope = Scope {
            at_ms: Utc::now().timestamp_millis(),
            ..scope
        };
        let selection = scope.select(pack, &targets, &page.items);
        let incomplete = selection.required_gap() || page.truncated;
        let mut metadata = scope.metadata(&selection, page.truncated);
        metadata["collection_gaps"] = json!(failures);
        Ok(Collection {
            selection,
            as_of_unix_ms: scope.at_ms,
            metadata,
            calls,
            incomplete,
        })
    }
}

fn matches_query(snapshot: &EvidenceSnapshot, query: &EvidenceQuery) -> bool {
    snapshot.query_id == query.query_id
        && snapshot.correlation_id == query.correlation_id
        && snapshot.tenant_id == query.tenant_id
        && snapshot.cluster_id == query.cluster_id
        && snapshot.source == query.source
        && snapshot.resource == query.resource
        && snapshot.time_range == query.time_range
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scoped_evidence_incident_pins_a_reachable_prometheus_cutoff_before_collection() {
        let registry = full_registry().unwrap();
        let metrics = registry.resolve("broker-health.v1").unwrap();
        let points = registry.resolve("consumer-lag.v2").unwrap();
        let end: DateTime<Utc> = "2026-12-27T10:00:02.816Z".parse().unwrap();
        let created = end - chrono::Duration::seconds(1);
        assert_eq!(incident_cutoff(metrics, created, end), end.with_nanosecond(0).unwrap());
        assert_eq!(incident_cutoff(metrics, end, end), end);
        assert_eq!(incident_cutoff(points, created, end), end);
    }
}
