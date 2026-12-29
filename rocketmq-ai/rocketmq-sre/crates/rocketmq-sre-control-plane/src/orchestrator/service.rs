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

use std::sync::Arc;
use std::time::Instant;

use rocketmq_sre_contracts::ConsumerLagTarget;
use rocketmq_sre_contracts::CorrelationId;
use rocketmq_sre_contracts::DiagnosisRevision;
use rocketmq_sre_contracts::EvidenceQuery;
use rocketmq_sre_contracts::EvidenceRelation;
use rocketmq_sre_contracts::HypothesisStatus;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::IncidentStatus;
use rocketmq_sre_contracts::QueryId;
use rocketmq_sre_contracts::TimeRange;
use rocketmq_sre_core::diagnostics::ConfidenceBand;
use rocketmq_sre_core::diagnostics::DiagnosticEngine;
use rocketmq_sre_core::diagnostics::DiagnosticReport;
use rocketmq_sre_core::diagnostics::DiagnosticStatus;
use rocketmq_sre_core::diagnostics::EvidenceRequirement;
use rocketmq_sre_core::diagnostics::FindingVerdict;
use rocketmq_sre_core::diagnostics::Severity;
use rocketmq_sre_core::diagnostics::full_registry;
use serde::Serialize;
use serde_json::Value;
use serde_json::json;
use tracing::Instrument;

use super::citation::validate_report_citations;
use super::limits::BudgetUsage;
use super::limits::OrchestratorLimits;
use crate::ControlPlaneError;
use crate::ControlPlaneRequestFailure;
use crate::auth::AuthContext;
use crate::connector_channel::PostgresConnectorChannelService;
use crate::evidence::EvidenceService;
use crate::evidence::PersistEvidenceRequest;
use crate::models::ModelDiagnosisDecision;
use crate::models::ModelGatewayService;
use crate::observability::CorrelationContext;
use crate::observability::DiagnosticPackLabel;
use crate::observability::EvidenceSourceLabel;
use crate::observability::IncidentMetricEvent;
use crate::observability::ResultClass;
use crate::observability::SreObservability;
use crate::workflow::IncidentView;
use crate::workflow::WorkflowService;

mod collection;
mod selection;
#[cfg(test)]
mod selection_tests;

use selection::select_pack;

const DIAGNOSIS_SCHEMA: &str = "rocketmq-sre.diagnosis.v1";
const RULES_ONLY_REASON: &str = "RulesOnlyDiagnosisNotExecutable";

/// Stable response for a completed, bounded read-only diagnosis.
#[derive(Clone, Debug, Serialize)]
pub(crate) struct DiagnosisResponse {
    pub(crate) schema_version: &'static str,
    pub(crate) incident_id: IncidentId,
    pub(crate) revision: DiagnosisRevision,
    pub(crate) pack_id: String,
    pub(crate) mode: &'static str,
    pub(crate) reason: &'static str,
    pub(crate) budget: BudgetUsage,
    pub(crate) execution_eligible: bool,
}

/// Deterministic Phase 1 orchestrator.
///
/// The service owns no RocketMQ credentials and cannot call mutation tools.
/// Evidence is read through the scoped Evidence Service. A model provider can
/// be added behind the Model Gateway in later phases; the default is an
/// explicit, persisted rules-only revision.
#[derive(Clone)]
pub(crate) struct OrchestratorService {
    workflow: WorkflowService,
    evidence: EvidenceService,
    diagnostics: Arc<DiagnosticEngine>,
    limits: OrchestratorLimits,
    observability: SreObservability,
    connector_channel: Option<PostgresConnectorChannelService>,
    model_gateway: Option<ModelGatewayService>,
}

impl OrchestratorService {
    pub(crate) fn new(
        workflow: WorkflowService,
        evidence: EvidenceService,
        observability: SreObservability,
    ) -> Result<Self, ControlPlaneRequestFailure> {
        let registry = full_registry().map_err(|_| ControlPlaneError::configuration("diagnostic registry rejected"))?;
        Ok(Self {
            workflow,
            evidence,
            diagnostics: Arc::new(DiagnosticEngine::new(registry)),
            limits: OrchestratorLimits::default(),
            observability,
            connector_channel: None,
            model_gateway: None,
        })
    }

    #[must_use]
    pub(crate) fn with_connector_channel(mut self, connector_channel: PostgresConnectorChannelService) -> Self {
        self.connector_channel = Some(connector_channel);
        self
    }

    #[must_use]
    pub(crate) fn with_model_gateway(mut self, model_gateway: ModelGatewayService) -> Self {
        self.model_gateway = Some(model_gateway);
        self
    }

    pub(crate) async fn diagnose(
        &self,
        auth: &AuthContext,
        incident_id: IncidentId,
        correlation_id: CorrelationId,
    ) -> Result<DiagnosisResponse, ControlPlaneRequestFailure> {
        let correlation = CorrelationContext::from_id(correlation_id);
        self.observability.record_incident(IncidentMetricEvent::Started);
        let result = self
            .diagnose_inner(auth, incident_id, correlation_id)
            .instrument(self.observability.incident_run_span(correlation))
            .await;
        self.observability.record_incident(match &result {
            Ok(response) => successful_incident_outcome(response.mode),
            Err(_) => IncidentMetricEvent::Failed,
        });
        result
    }

    async fn diagnose_inner(
        &self,
        auth: &AuthContext,
        incident_id: IncidentId,
        correlation_id: CorrelationId,
    ) -> Result<DiagnosisResponse, ControlPlaneRequestFailure> {
        self.workflow.ensure_operator(auth)?;
        let mut incident = self.workflow.incident(auth, incident_id).await?;
        if incident.incident.status.is_terminal() {
            return Err(ControlPlaneRequestFailure::conflict_code(
                "conflict",
                "terminal incidents cannot be diagnosed again",
            ));
        }

        // A rejected or ambiguous request must not open a collection run.
        let pack_id = match select_pack(&incident) {
            Ok(pack) => pack,
            Err(error) => {
                // A previous version could start collecting before discovering
                // invalid input. Leave an explicit, readable recovery state.
                if matches!(
                    incident.incident.status,
                    IncidentStatus::Collecting | IncidentStatus::Diagnosing
                ) {
                    self.workflow
                        .transition_incident(
                            auth,
                            &incident.incident,
                            IncidentStatus::NeedsEvidence,
                            "diagnostic_pack_selection_required",
                            correlation_id,
                        )
                        .await?;
                }
                return Err(error);
            }
        };
        if matches!(
            incident.incident.status,
            IncidentStatus::Collecting | IncidentStatus::Diagnosing
        ) {
            incident = self
                .workflow
                .transition_incident(
                    auth,
                    &incident.incident,
                    IncidentStatus::NeedsEvidence,
                    "interrupted_diagnosis_recovered",
                    correlation_id,
                )
                .await?;
        }
        let pack = self
            .diagnostics
            .registry()
            .resolve(pack_id)
            .ok_or_else(|| ControlPlaneError::configuration("diagnostic pack is not registered"))?;
        let token = self.workflow.reserve_diagnosis(auth, &incident.incident).await?;
        let correlation = CorrelationContext::from_id(correlation_id);
        let collection = self.collect_evidence(auth, &incident, pack, correlation_id).await?;
        let inputs = &collection.selection.inputs;
        let mut report = self.evaluate(pack, inputs, collection.as_of_unix_ms, correlation)?;
        validate_report_citations(&report, inputs)?;
        let evidence_ids = collection.selection.references();
        if collection.incomplete {
            report.status = DiagnosticStatus::Inconclusive;
        }
        let next_status = terminal_status(&report);
        let partial = collection.incomplete || next_status == IncidentStatus::NeedsEvidence;
        let mut rule_result = report_json(&report);
        rule_result["evidence_selection"] = collection.metadata;
        let hypotheses = hypotheses_json(&report);
        let model_decision = match &self.model_gateway {
            Some(model_gateway) => match model_gateway
                .diagnose(
                    auth,
                    incident_id,
                    incident.incident.cluster_id,
                    &incident.incident.title,
                    &report.pack_id,
                    &rule_result,
                    inputs,
                    correlation_id,
                )
                .await
            {
                Ok(decision) => decision,
                Err(error) => {
                    tracing::warn!(
                        code = error.code(),
                        "model-assisted diagnosis was unavailable; retaining deterministic result"
                    );
                    ModelDiagnosisDecision::rules_only()
                }
            },
            None => ModelDiagnosisDecision::rules_only(),
        };
        if let Some(conclusion) = &model_decision.conclusion
            && let Some(object) = rule_result.as_object_mut()
        {
            object.insert("model_assessment".to_owned(), conclusion.clone());
            object.insert(
                "diagnosis_mode".to_owned(),
                Value::String(model_decision.mode.to_owned()),
            );
        }
        let revision = self
            .workflow
            .persist_diagnosis_revision(
                auth,
                incident_id,
                token,
                next_status,
                rule_result,
                hypotheses,
                evidence_ids,
                partial,
                model_decision.invocation_id,
                model_decision.mode,
                correlation_id,
            )
            .await?;

        Ok(DiagnosisResponse {
            schema_version: DIAGNOSIS_SCHEMA,
            incident_id,
            revision,
            pack_id: report.pack_id,
            mode: model_decision.mode,
            reason: model_decision.reason,
            budget: BudgetUsage::with_model_usage(
                self.limits,
                collection.calls,
                0,
                model_decision.input_tokens,
                model_decision.output_tokens,
                model_decision.schema_repairs_used,
            ),
            execution_eligible: false,
        })
    }

    fn evaluate(
        &self,
        pack: &dyn rocketmq_sre_core::diagnostics::DiagnosticPack,
        evidence: &[rocketmq_sre_contracts::EvidenceSnapshot],
        as_of_unix_ms: i64,
        correlation: CorrelationContext,
    ) -> Result<DiagnosticReport, ControlPlaneRequestFailure> {
        let label = DiagnosticPackLabel::from_pack_id(&pack.qualified_id());
        let span = self.observability.diagnostic_evaluate_span(correlation, label);
        let _guard = span.enter();
        let started = Instant::now();
        let result = self
            .diagnostics
            .evaluate_selected_version(pack.id(), pack.version(), evidence, as_of_unix_ms)
            .map_err(|source| {
                ControlPlaneRequestFailure::contract(
                    crate::ControlPlaneFailure::Validation,
                    "diagnostic_evaluation_failed",
                    source,
                )
            });
        self.observability
            .record_diagnostic(label, result_class(&result), started.elapsed());
        result
    }
}

fn result_class<T>(result: &Result<T, ControlPlaneRequestFailure>) -> ResultClass {
    match result {
        Ok(_) => ResultClass::Success,
        Err(error)
            if matches!(
                error.failure(),
                crate::ControlPlaneFailure::Unauthorized | crate::ControlPlaneFailure::Forbidden
            ) =>
        {
            ResultClass::Unauthorized
        }
        Err(error)
            if matches!(
                error.failure(),
                crate::ControlPlaneFailure::Database
                    | crate::ControlPlaneFailure::IdentityProvider
                    | crate::ControlPlaneFailure::ObjectStore
                    | crate::ControlPlaneFailure::Io
            ) =>
        {
            ResultClass::Unavailable
        }
        Err(_) => ResultClass::OtherError,
    }
}

fn lag_target<'a>(incident: Option<&'a str>, investigation: Option<&'a str>) -> Option<ConsumerLagTarget<'a>> {
    let target = ConsumerLagTarget::from_resource(incident.or(investigation)?)?;
    if let Some(related) = investigation
        && ConsumerLagTarget::from_resource(related)? != target
    {
        return None;
    }
    Some(target)
}

fn requirement_resource(
    requirement: EvidenceRequirement,
    incident: &IncidentView,
    lag: Option<ConsumerLagTarget<'_>>,
) -> Option<String> {
    if let Some(target) = lag {
        return match (requirement.source, requirement.resource_prefix) {
            ("rocketmq-mcp", "consumer-lag/") => Some(target.resource()),
            ("admin-query", "consumer-runtime/") => Some(format!("consumer-runtime/{}", target.group())),
            // A group/topic pair does not identify a broker.
            _ => None,
        };
    }
    let context = incident
        .investigation
        .as_ref()
        .and_then(|value| value.resource.as_deref())
        .or(incident.incident.resource.as_deref())
        .or_else(|| {
            matches!(
                requirement.resource_prefix,
                "cluster-topology/" | "telemetry-pipeline/" | "asset-graph/"
            )
            .then_some("cluster")
        })?;
    if context.starts_with(requirement.resource_prefix) {
        Some(context.to_owned())
    } else {
        let context = context.split_once([':', '/']).map_or(context, |(_, value)| value);
        Some(format!("{}{}", requirement.resource_prefix, context.trim_matches('/')))
    }
}

fn per_query_timeout(total: std::time::Duration, max_tool_calls: u8) -> std::time::Duration {
    let query_slots = u32::from(max_tool_calls.saturating_sub(1).max(1));
    (total / query_slots).max(std::time::Duration::from_secs(1))
}

fn terminal_status(report: &DiagnosticReport) -> IncidentStatus {
    if !report.missing_required_evidence.is_empty()
        || matches!(
            report.status,
            DiagnosticStatus::Inconclusive | DiagnosticStatus::Unsupported
        )
    {
        IncidentStatus::NeedsEvidence
    } else {
        IncidentStatus::Monitoring
    }
}

fn report_json(report: &DiagnosticReport) -> Value {
    json!({
        "schema": {
            "family": report.output_schema.family,
            "major": report.output_schema.major,
            "minor": report.output_schema.minor,
            "required_features": report.output_schema.required_features,
        },
        "pack_id": report.pack_id,
        "pack_version": report.pack_version.to_string(),
        "status": diagnostic_status_name(report.status),
        "findings": report.findings.iter().map(finding_json).collect::<Vec<_>>(),
        "missing_required_evidence": report.missing_required_evidence,
        "missing_optional_evidence": report.missing_optional_evidence,
        "follow_up_queries": report.follow_up_queries.iter().map(|query| json!({
            "source": query.source,
            "resource_template": query.resource_template,
            "reason": query.reason,
        })).collect::<Vec<_>>(),
        "mode": "rules_only",
        "reason": RULES_ONLY_REASON,
        "execution_eligible": false,
    })
}

fn hypotheses_json(report: &DiagnosticReport) -> Value {
    Value::Array(
        report
            .findings
            .iter()
            .enumerate()
            .map(|(index, finding)| {
                let mut evidence = finding.supporting_evidence.clone();
                evidence.extend(finding.counter_evidence.clone());
                json!({
                    "id": format!("{}-{}", finding.reason_code, index + 1),
                    "statement": finding.root_cause,
                    "status": match finding.outcome {
                        FindingVerdict::Fault => HypothesisStatus::Supported,
                        FindingVerdict::Healthy => HypothesisStatus::Rejected,
                        FindingVerdict::Inconclusive => HypothesisStatus::Inconclusive,
                    },
                    "evidence": evidence,
                    "missing_evidence": finding.missing_evidence,
                    "confidence": {
                        "percent": finding.confidence.percent,
                        "band": confidence_band_name(finding.confidence.band),
                        "explanation": finding.confidence.explanation,
                    },
                    "read_only_recommendation": "Review the cited evidence and follow the validated runbook; no cluster change was generated.",
                    "execution_eligible": false,
                })
            })
            .collect(),
    )
}

fn finding_json(finding: &rocketmq_sre_core::diagnostics::DiagnosticFinding) -> Value {
    json!({
        "reason_code": finding.reason_code,
        "root_cause": finding.root_cause,
        "severity": severity_name(finding.severity),
        "outcome": finding_outcome_name(finding.outcome),
        "confidence": {
            "percent": finding.confidence.percent,
            "band": confidence_band_name(finding.confidence.band),
            "explanation": finding.confidence.explanation,
        },
        "supporting_evidence": finding.supporting_evidence.iter().map(|citation| json!({
            "evidence_id": citation.evidence_id,
            "relation": evidence_relation_name(citation.relation),
            "rationale": citation.rationale,
            "confidence_percent": citation.confidence_percent,
        })).collect::<Vec<_>>(),
        "counter_evidence": finding.counter_evidence.iter().map(|citation| json!({
            "evidence_id": citation.evidence_id,
            "relation": evidence_relation_name(citation.relation),
            "rationale": citation.rationale,
            "confidence_percent": citation.confidence_percent,
        })).collect::<Vec<_>>(),
        "missing_evidence": finding.missing_evidence,
    })
}

const fn diagnostic_status_name(status: DiagnosticStatus) -> &'static str {
    match status {
        DiagnosticStatus::Healthy => "healthy",
        DiagnosticStatus::Fault => "fault",
        DiagnosticStatus::Inconclusive => "inconclusive",
        DiagnosticStatus::Unsupported => "unsupported",
    }
}

fn successful_incident_outcome(mode: &str) -> IncidentMetricEvent {
    if mode == "rules_only" {
        IncidentMetricEvent::RulesOnly
    } else {
        IncidentMetricEvent::Completed
    }
}

const fn finding_outcome_name(outcome: FindingVerdict) -> &'static str {
    match outcome {
        FindingVerdict::Healthy => "healthy",
        FindingVerdict::Fault => "fault",
        FindingVerdict::Inconclusive => "inconclusive",
    }
}

const fn severity_name(severity: Severity) -> &'static str {
    match severity {
        Severity::Info => "info",
        Severity::Warning => "warning",
        Severity::Critical => "critical",
    }
}

const fn confidence_band_name(band: ConfidenceBand) -> &'static str {
    match band {
        ConfidenceBand::Low => "low",
        ConfidenceBand::Medium => "medium",
        ConfidenceBand::High => "high",
    }
}

const fn evidence_relation_name(relation: EvidenceRelation) -> &'static str {
    match relation {
        EvidenceRelation::Supports => "supports",
        EvidenceRelation::Contradicts => "contradicts",
    }
}

#[cfg(test)]
mod receipts;

#[cfg(test)]
mod tests {
    use crate::evidence::diagnostic::{Scope, Selection};
    use rocketmq_sre_contracts::ClusterId;
    use rocketmq_sre_contracts::EvidenceSnapshot;
    use rocketmq_sre_contracts::TenantId;
    use rocketmq_sre_contracts::current_evidence_schema;
    use rocketmq_sre_contracts::{CoverageStatus, EvidenceContent};
    use serde_json::json;

    use super::*;

    fn evidence_for_requirement(
        requirement: EvidenceRequirement,
        freshness_seconds: u64,
        partial: bool,
    ) -> EvidenceSnapshot {
        let at = chrono::Utc::now();
        let mut snapshot = EvidenceSnapshot::capture(
            EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id: TenantId::new(),
                cluster_id: ClusterId::new(),
                source: requirement.source.to_owned(),
                resource: format!("{}billing/orders", requirement.resource_prefix),
                time_range: TimeRange::new(at, at).expect("time range"),
            },
            current_evidence_schema(),
            at,
            EvidenceContent::Inline(json!({"total_lag": 10,"lag_slope_per_min": 0,
                "queue_skew_ratio":1,"consume_rate_per_sec":2,"produce_rate_per_sec":2})),
        )
        .expect("evidence");
        snapshot.freshness_seconds = freshness_seconds;
        snapshot.partial = partial;
        snapshot.coverage = if partial {
            CoverageStatus::Partial
        } else {
            CoverageStatus::Available
        };
        snapshot
    }

    #[test]
    fn pack_selection_is_deterministic_and_read_only() {
        for (symptom, expected) in [
            ("consumer lag is rising", "consumer-lag.v2"),
            ("store pressure", "store-pressure.v3"),
            ("disk pressure", "store-pressure.v3"),
            ("rocksdb read amplification", "rocksdb-health.v1"),
            ("controller quorum lost", "controller-ha.v1"),
            ("POP revive delay", "pop-revive.v1"),
            ("static topic mapping epoch", "static-topic-route.v1"),
            ("capacity runway", "capacity-runway.v1"),
            ("change regression", "change-regression.v1"),
        ] {
            let mut incident = rocketmq_sre_contracts::Incident::new(
                rocketmq_sre_contracts::TenantId::new(),
                rocketmq_sre_contracts::ClusterId::new(),
                symptom,
                chrono::Utc::now(),
            );
            if expected == "consumer-lag.v2" {
                incident.resource = Some("consumer_group:billing/orders".to_owned());
            }
            let pack = select_pack(&IncidentView {
                incident,
                investigation: None,
                timeline: Vec::new(),
                diagnosis_revisions: Vec::new(),
            })
            .unwrap();
            assert_eq!(pack, expected, "{symptom}");
        }
    }

    #[test]
    fn alert_resource_is_normalized_for_evidence_queries() {
        let mut incident = rocketmq_sre_contracts::Incident::new(
            rocketmq_sre_contracts::TenantId::new(),
            rocketmq_sre_contracts::ClusterId::new(),
            "consumer lag is rising",
            chrono::Utc::now(),
        );
        incident.resource = Some("consumer_group:group-a/topic-a".to_owned());
        let requirement = full_registry()
            .expect("built-in registry")
            .resolve("consumer-lag.v2")
            .expect("consumer lag pack")
            .required_evidence()[0];
        incident.title = "retry group warning".to_owned();
        incident.symptom_family = Some("consumer_lag".to_owned());
        let view = IncidentView {
            incident,
            investigation: None,
            timeline: Vec::new(),
            diagnosis_revisions: Vec::new(),
        };

        assert_eq!(select_pack(&view).unwrap(), "consumer-lag.v2");
        let target = lag_target(view.incident.resource.as_deref(), None).unwrap();
        assert_eq!(
            requirement_resource(requirement, &view, Some(target)).as_deref(),
            Some("consumer-lag/group-a/topic-a")
        );
        let registry = full_registry().unwrap();
        let pack = registry.resolve("consumer-lag.v2").unwrap();
        let optional: Vec<_> = pack
            .optional_evidence()
            .iter()
            .filter_map(|item| requirement_resource(*item, &view, Some(target)))
            .collect();
        assert_eq!(optional, ["consumer-runtime/group-a"]);
    }

    #[test]
    fn lag_requires_consistent_explicit_targets_and_never_reuses_another_groups_sample() {
        let billing = Some("consumer_group:billing/orders");
        assert!(lag_target(billing, Some("consumer-lag/billing/orders")).is_some());
        assert!(lag_target(billing, Some("consumer-lag/search/orders")).is_none());
        assert!(lag_target(Some("topic:orders"), None).is_none());
        assert!(lag_target(None, None).is_none());
        assert!(lag_target(None, Some("consumer-lag/billing/orders/extra")).is_none());
        let registry = full_registry().unwrap();
        let pack = registry.resolve("consumer-lag.v2").unwrap();
        let mut snapshot = evidence_for_requirement(pack.required_evidence()[0], 0, false);
        snapshot.resource = "consumer-lag/search/orders".to_owned();
        assert!(lag_selection(&snapshot, &[]).required_gap());
        snapshot.resource = "consumer-lag/billing/orders-extra".to_owned();
        assert!(lag_selection(&snapshot, &[]).required_gap());
        snapshot.resource = "consumer-lag/billing/orders".to_owned();
        snapshot.content_hash = snapshot.compute_content_hash().unwrap();
        assert!(!lag_selection(&snapshot, &[]).required_gap());
    }

    fn lag_selection(row: &EvidenceSnapshot, additional: &[EvidenceSnapshot]) -> Selection {
        let mut incident =
            rocketmq_sre_contracts::Incident::new(row.tenant_id, row.cluster_id, "consumer lag", row.time_range.start);
        incident.resource = Some("consumer_group:billing/orders".into());
        let view = IncidentView {
            incident,
            investigation: None,
            timeline: vec![],
            diagnosis_revisions: vec![],
        };
        let registry = full_registry().unwrap();
        let pack = registry.resolve("consumer-lag.v2").unwrap();
        let targets = collection::incident_bindings(pack, &view);
        let scope = Scope {
            tenant: row.tenant_id,
            cluster: row.cluster_id,
            window: &row.time_range,
            at_ms: row.observed_at.timestamp_millis(),
        };
        let mut rows = vec![row.clone()];
        rows.extend_from_slice(additional);
        scope.select(pack, &targets, &rows)
    }

    #[test]
    fn partial_or_stale_evidence_is_refreshed_before_rediagnosis() {
        let requirement = full_registry()
            .expect("built-in registry")
            .resolve("consumer-lag.v2")
            .expect("consumer lag pack")
            .required_evidence()[0];
        let partial = evidence_for_requirement(requirement, 0, true);
        let stale = evidence_for_requirement(requirement, 301, false);
        let complete = evidence_for_requirement(requirement, 0, false);

        for row in [&partial, &stale] {
            let result = lag_selection(row, &[]);
            assert!(result.required_gap() && result.decisions[0].may_collect);
        }
        let result = lag_selection(&complete, &[]);
        assert!(!result.required_gap() && !result.decisions[0].may_collect);
    }

    #[test]
    fn optional_unavailable_evidence_does_not_mark_complete_required_evidence_partial() {
        let registry = full_registry().expect("built-in registry");
        let pack = registry.resolve("consumer-lag.v2").expect("consumer lag pack");
        let required = pack.required_evidence()[0];
        let optional = pack.optional_evidence()[0];
        let complete = evidence_for_requirement(required, 0, false);
        let mut unavailable_optional = evidence_for_requirement(optional, 0, true);
        unavailable_optional.resource = "consumer-runtime/billing".into();
        unavailable_optional.tenant_id = complete.tenant_id;
        unavailable_optional.cluster_id = complete.cluster_id;
        unavailable_optional.observed_at = complete.observed_at;
        unavailable_optional.content_hash = unavailable_optional.compute_content_hash().unwrap();
        let result = lag_selection(&complete, &[unavailable_optional]);
        assert!(!result.required_gap());
        assert_eq!(result.inputs, [complete]);
        assert_eq!(
            result.decisions[1].quality.quality,
            rocketmq_sre_contracts::DiagnosticEvidenceQuality::Partial
        );
    }

    #[test]
    fn rules_only_budget_never_allocates_model_tokens() {
        let usage = BudgetUsage::rules_only(OrchestratorLimits::default(), 1, 0);
        assert_eq!(usage.tool_calls_used, 1);
        assert_eq!(usage.model_input_tokens, 0);
        assert_eq!(usage.model_output_tokens, 0);
    }

    #[test]
    fn model_budget_reports_the_single_schema_repair() {
        let usage = BudgetUsage::with_model_usage(OrchestratorLimits::default(), 1, 0, 14, 5, 1);

        assert_eq!(usage.schema_repairs_used, 1);
        assert_eq!(usage.model_input_tokens, 14);
        assert_eq!(usage.model_output_tokens, 5);
    }

    #[test]
    fn snake_case_rules_only_mode_is_recorded_as_rules_only() {
        assert_eq!(
            successful_incident_outcome("rules_only"),
            IncidentMetricEvent::RulesOnly
        );
        assert_eq!(
            successful_incident_outcome("model_assisted"),
            IncidentMetricEvent::Completed
        );
    }
}
