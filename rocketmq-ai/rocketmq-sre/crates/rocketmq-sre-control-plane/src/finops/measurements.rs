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

use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{ClusterId, EvidenceId, InvestigationId, TenantId};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::ControlPlaneRequestFailure;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RecordMeasurement {
    pub cluster_id: ClusterId,
    pub investigation_id: InvestigationId,
    pub source_ref: String,
    pub fact: MeasurementFact,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExecutionWorkloadBinding {
    pub execution_id: rocketmq_sre_contracts::ExecutionId,
    pub plan_step_id: rocketmq_sre_contracts::PlanStepId,
    pub population_ref: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WorkloadWindowPhase {
    Baseline,
    Outcome,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ExecutionMeasuredWindow {
    pub binding: ExecutionWorkloadBinding,
    pub phase: WorkloadWindowPhase,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WorkloadExemption {
    IsolatedDiagnosticTarget,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum MeasurementFact {
    UsefulEvidence {
        evidence_id: EvidenceId,
    },
    WorkloadInapplicable {
        binding: ExecutionWorkloadBinding,
        objective_ref: String,
        reason: WorkloadExemption,
    },
    WorkloadSli {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        execution: Option<ExecutionMeasuredWindow>,
        objective_ref: String,
        window_start: DateTime<Utc>,
        window_end: DateTime<Utc>,
        good: u32,
        total: u32,
        target_basis_points: u16,
    },
    OperatorTime {
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    },
    // A reconciled total for this case, across its providers, as of the statement date.
    ProviderInvoice {
        as_of: DateTime<Utc>,
        usd_micros: i64,
    },
    Actionability {
        actionable: bool,
    },
}

impl MeasurementFact {
    pub(super) fn execution_binding(&self) -> Option<&ExecutionWorkloadBinding> {
        match self {
            Self::WorkloadSli { execution, .. } => execution.as_ref().map(|window| &window.binding),
            Self::WorkloadInapplicable { binding, .. } => Some(binding),
            _ => None,
        }
    }

    pub(super) fn kind(&self) -> &'static str {
        match self {
            Self::UsefulEvidence { .. } => "useful_evidence",
            Self::WorkloadSli { .. } => "workload_sli",
            Self::WorkloadInapplicable { .. } => "workload_inapplicable",
            Self::OperatorTime { .. } => "operator_time",
            Self::ProviderInvoice { .. } => "provider_invoice",
            Self::Actionability { .. } => "actionability",
        }
    }

    pub(super) fn needs_independent_reviewer(&self) -> bool {
        matches!(
            self,
            Self::UsefulEvidence { .. }
                | Self::WorkloadSli { .. }
                | Self::WorkloadInapplicable { .. }
                | Self::Actionability { .. }
        )
    }
}

pub(crate) fn valid_reference(value: &str) -> bool {
    (1..=160).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':' | b'/'))
        && !value.contains("://")
}

pub(super) fn invalid_measurement() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation(
        "invalid_measurement",
        "measurement reference, value or time window is invalid",
    )
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct MeasurementReceipt {
    pub id: Uuid,
    pub investigation_id: InvestigationId,
    pub source_ref: String,
    pub fact: MeasurementFact,
    pub recorded_by: String,
    pub effective_at: DateTime<Utc>,
    pub recorded_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MeasurementWindow {
    pub cluster_id: ClusterId,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct CaseMeasures {
    pub investigation_id: InvestigationId,
    pub opened_at: DateTime<Utc>,
    pub useful_after_seconds: Option<i64>,
    pub recovered_after_seconds: Option<i64>,
    pub operator_seconds: Option<i64>,
    pub billed_usd_micros: Option<i64>,
    pub actionable: Option<bool>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct MeasurementSummary {
    pub investigations: i64,
    pub useful_evidence_cases: i64,
    pub useful_p50_seconds: Option<i64>,
    pub useful_p90_seconds: Option<i64>,
    pub recovered_cases: i64,
    pub recovery_p50_seconds: Option<i64>,
    pub measured_effort_cases: i64,
    pub measured_operator_seconds: Option<i64>,
    pub adjudicated_cases: i64,
    pub actionable_cases: i64,
    pub actionable_cases_with_invoice: i64,
    pub billed_cases: i64,
    pub observed_billed_usd_micros: Option<String>,
    pub usd_micros_per_actionable_case: Option<String>,
}

#[derive(Debug, Serialize)]
pub(crate) struct MeasurementReport {
    pub observed_at: DateTime<Utc>,
    pub tenant_id: TenantId,
    pub cluster_id: ClusterId,
    pub from: DateTime<Utc>,
    pub to: DateTime<Utc>,
    pub summary: MeasurementSummary,
    pub cases: Vec<CaseMeasures>,
    pub cases_truncated: bool,
}

#[derive(Debug, Serialize)]
pub(crate) struct MeasurementHistory {
    pub tenant_id: TenantId,
    pub cluster_id: ClusterId,
    pub investigation_id: InvestigationId,
    pub items: Vec<MeasurementReceipt>,
    pub truncated: bool,
}
