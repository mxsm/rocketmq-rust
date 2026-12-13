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

//! The wire model admits only reviewed, owned results. Neither configuration
//! input, command-line strings nor error objects are part of the envelope.
use std::collections::BTreeMap;

use rocketmq_admin_core::core::query::MAX_ADMIN_SOURCE_FAILURES;
use rocketmq_admin_core::read_client_adapter::DoctorStatus;
use rocketmq_error::{CliExitCode, Error};
use serde::Serialize;

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Operation {
    Find,
    Explain,
    #[serde(rename = "context.show")]
    ContextShow,
    Doctor,
    #[serde(rename = "plan.offset")]
    PlanOffset,
    #[serde(rename = "inspect.message")]
    InspectMessage,
    #[serde(rename = "diagnose.lag")]
    DiagnoseLag,
    #[serde(rename = "snapshot.diff")]
    SnapshotDiff,
    #[serde(rename = "snapshot.replay")]
    SnapshotReplay,
    #[serde(rename = "watch.lag")]
    WatchLag,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Status {
    Local,
    Complete,
    SnapshotOnly,
    Planned,
    Blocked,
    Partial,
    Invalid,
    NotFound,
    Failed,
    Timeout,
    Denied,
    Cancelled,
}

impl Status {
    pub(crate) fn exit(self) -> i32 {
        match self {
            Self::Local | Self::Complete | Self::SnapshotOnly | Self::Planned => 0,
            Self::Invalid => CliExitCode::USAGE.as_i32(),
            Self::NotFound => CliExitCode::NOT_FOUND.as_i32(),
            Self::Partial | Self::Blocked | Self::Failed => CliExitCode::SOFTWARE.as_i32(),
            Self::Timeout => CliExitCode::TEMPORARY_FAILURE.as_i32(),
            Self::Denied => CliExitCode::PERMISSION.as_i32(),
            Self::Cancelled => 130,
        }
    }

    // The legacy CommandExecute trait still returns Result<()>. Only task
    // entry points project cancellation to the shell's interrupt code.
    pub(crate) fn error(self) -> Option<Error> {
        Some(Error::new(match self {
            Self::Local | Self::Complete | Self::SnapshotOnly | Self::Planned => return None,
            Self::Invalid => &rocketmq_error::CORE_ARGUMENT_INVALID,
            Self::NotFound => &rocketmq_error::ROUTE_TOPIC_NOT_FOUND,
            Self::Partial | Self::Blocked | Self::Failed | Self::Cancelled => &rocketmq_error::CORE_SERVICE_FAILED,
            Self::Timeout => &rocketmq_error::CORE_OPERATION_TIMED_OUT,
            Self::Denied => &rocketmq_error::AUTH_PERMISSION_DENIED,
        }))
    }
}

#[derive(Serialize, Default)]
pub(crate) struct Scope {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
}

#[derive(Serialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Coverage {
    pub expected_sources: Option<usize>,
    pub observed_sources: Option<usize>,
    pub truncated: bool,
}

#[derive(Serialize, Clone)]
pub(crate) struct Failure {
    pub target: String,
    pub stage: &'static str,
    pub retryable: bool,
    // Warnings summarize both rounds and are not indexed by failure.
    #[serde(skip)]
    pub display_reason: Option<&'static str>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Report {
    schema: &'static str,
    pub(super) operation: Operation,
    pub status: Status,
    pub scope: Scope,
    pub coverage: Coverage,
    pub data: Data,
    pub warnings: Vec<&'static str>,
    pub failures: Vec<Failure>,
    #[serde(skip)]
    pub output_closed: bool,
    #[serde(skip)]
    pub hint: Option<&'static str>,
}

impl Report {
    pub fn new(operation: Operation, status: Status, data: Data) -> Self {
        Self {
            schema: "rocketmq.admin/v1",
            operation,
            status,
            scope: Scope::default(),
            coverage: Coverage::default(),
            data,
            warnings: Vec::new(),
            failures: Vec::new(),
            hint: None,
            output_closed: false,
        }
    }

    pub fn failure(operation: Operation, status: Status, stage: &'static str) -> Self {
        let mut report = Self::new(operation, status, Data::Empty);
        report.record("task", stage, false);
        report
    }

    pub fn record(&mut self, target: &str, stage: &'static str, retryable: bool) {
        self.failures.push(Failure {
            target: target.into(),
            stage,
            retryable,
            display_reason: None,
        });
    }

    pub(crate) fn record_lag_error(&mut self, target: &str, stage: &'static str) {
        if matches!(
            self.operation,
            Operation::DiagnoseLag | Operation::WatchLag | Operation::InspectMessage | Operation::PlanOffset
        ) && self.failures.len() >= MAX_ADMIN_SOURCE_FAILURES
        {
            self.failures.truncate(MAX_ADMIN_SOURCE_FAILURES - 1);
            if !self.warnings.contains(&"failure_details_truncated") {
                self.warnings.push("failure_details_truncated");
            }
        }
        self.record(target, stage, false);
    }

    pub fn shutdown_failed(&mut self) {
        self.record_lag_error("runtime", "shutdown");
        self.warnings.push("shutdown_failed");
        if matches!(self.status, Status::Complete | Status::SnapshotOnly | Status::Planned) {
            self.status = Status::Failed;
        }
    }

    pub(super) fn json(&self) -> rocketmq_error::Result<Vec<u8>> {
        self.serialize_document(None)
    }

    pub(super) fn summary_json(&self) -> rocketmq_error::Result<Vec<u8>> {
        let round = match &self.data {
            Data::Watch(output) => output.recorded_rounds,
            _ => 0,
        };
        self.serialize_document(Some(round))
    }

    fn serialize_document(&self, round: Option<usize>) -> rocketmq_error::Result<Vec<u8>> {
        #[derive(Serialize)]
        #[serde(rename_all = "camelCase")]
        struct Document<'a> {
            #[serde(flatten)]
            report: &'a Report,
            exit_code: i32,
            #[serde(skip_serializing_if = "Option::is_none")]
            event: Option<&'static str>,
            #[serde(skip_serializing_if = "Option::is_none")]
            seq: Option<usize>,
            #[serde(skip_serializing_if = "Option::is_none")]
            round: Option<usize>,
        }
        let mut bytes = serde_json::to_vec(&Document {
            report: self,
            exit_code: self.status.exit(),
            event: round.map(|_| "summary"),
            seq: round.map(|n| n + 1),
            round,
        })
        .map_err(|error| crate::errors::serialization_failed_by("json", error))?;
        bytes.push(b'\n');
        Ok(bytes)
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum Data {
    Find(Search),
    Explain(Inspection),
    Context(ContextReport),
    Doctor(Box<DoctorOutput>),
    Lag(Box<crate::commands::diagnose::LagOutput>),
    Message(Box<crate::commands::inspect::MessageOutput>),
    Plan(Box<crate::commands::plan::PlanOutput>),
    Watch(Box<crate::commands::watch::WatchOutput>),
    Empty,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Search {
    pub catalog_size: usize,
    pub match_count: usize,
    pub matches: Vec<Suggestion>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Suggestion {
    pub command: String,
    pub purpose: String,
    pub risk: &'static str,
    pub scope: String,
    pub matched_by: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Inspection {
    pub selected_flags: Vec<String>,
    pub effects: Vec<Effect>,
    pub notes: Vec<&'static str>,
    pub rules: Vec<String>,
}

#[derive(Serialize)]
pub(crate) struct Effect {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub options: Option<&'static str>,
    pub selected: bool,
    pub risk: &'static str,
    pub behavior: &'static str,
}

impl Effect {
    pub fn new(risk: &'static str, behavior: &'static str) -> Self {
        Self {
            options: None,
            selected: true,
            risk,
            behavior,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ContextReport {
    pub source: &'static str,
    pub expected_cluster: String,
    pub route_topic: String,
    pub expected_masters: Vec<String>,
    pub tls: &'static str,
    pub environment_references_configured: bool,
    pub request_limit: usize,
    #[serde(skip)]
    pub display_source: &'static str,
    #[serde(skip)]
    pub nameserver: String,
}

#[derive(Serialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Setup {
    Anonymous,
    ReferencesResolved,
    MissingCredential,
    TlsUnavailable,
    SessionFailed,
    RuntimeFailed,
    Cancelled,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct DoctorOutput {
    #[serde(flatten)]
    pub context: ContextReport,
    pub setup: Setup,
    pub identity: DoctorStatus,
    pub route: DoctorStatus,
    pub masters: BTreeMap<String, DoctorStatus>,
    pub attempted: Option<usize>,
    pub succeeded: Option<usize>,
    pub deadline_ms: Option<u64>,
    pub probe_messages_sent: DecimalCount,
    pub write_access: &'static str,
}

/// Cumulative values must survive JavaScript's 53-bit integer precision.
pub(crate) struct DecimalCount(pub u64);

impl Serialize for DecimalCount {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    #[test]
    fn cumulative_counts_preserve_zero_large_values_and_unknown() {
        let counts = [Some(DecimalCount(0)), Some(DecimalCount(u64::MAX)), None];
        let value = serde_json::to_value(counts).unwrap();
        assert_eq!(value, serde_json::json!(["0", "18446744073709551615", null]));
    }

    #[test]
    fn shutdown_marks_only_displaced_lag_failure_details() {
        for (count, already_truncated, expected) in [(15, false, 0), (16, false, 1), (16, true, 1)] {
            let mut report = Report::new(Operation::DiagnoseLag, Status::Partial, Data::Empty);
            for _ in 0..count {
                report.record("broker-a", "sample", true);
            }
            if already_truncated {
                report.warnings.push("failure_details_truncated");
            }
            report.shutdown_failed();
            assert_eq!(report.failures.len(), 16);
            assert_eq!(report.failures.last().unwrap().stage, "shutdown");
            assert_eq!(
                report
                    .warnings
                    .iter()
                    .filter(|&&w| w == "failure_details_truncated")
                    .count(),
                expected
            );
            assert!(!report.coverage.truncated);
        }
    }

    #[test]
    fn failed_shutdown_retains_evidence_and_cannot_report_success() {
        let mut report = Report::new(Operation::Doctor, Status::Complete, Data::Empty);
        report.coverage.expected_sources = Some(2);
        report.coverage.observed_sources = Some(2);
        report.shutdown_failed();
        let value: Value = serde_json::from_slice(&report.json().unwrap()).unwrap();
        assert_eq!(value["status"], "failed");
        assert_eq!(value["exitCode"], 70);
        assert_eq!(value["failures"][0]["stage"], "shutdown");
        assert_eq!(value["coverage"]["observedSources"], 2);
    }
}
