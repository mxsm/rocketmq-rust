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

use rocketmq_admin_core::core::query::MAX_ADMIN_SOURCE_FAILURES;
use rocketmq_admin_core::diagnostics;
pub(crate) use rocketmq_admin_core::diagnostics::{
    ContextReport, Coverage, DoctorOutput, Failure, Scope, Setup, Status,
};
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

pub(crate) trait StatusExt {
    fn exit(self) -> i32;
    fn error(self) -> Option<Error>;
}

impl StatusExt for Status {
    fn exit(self) -> i32 {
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
    fn error(self) -> Option<Error> {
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
    pub(crate) fn diagnostic(operation: Operation, result: diagnostics::Report) -> Self {
        let data = match result.data {
            diagnostics::Data::Doctor(output) => Data::Doctor(output),
            diagnostics::Data::Lag(output) => Data::Lag(output),
            diagnostics::Data::Watch(output) => Data::Watch(output),
            diagnostics::Data::Plan(output) => Data::Plan(output),
            diagnostics::Data::Message(output) => Data::Message(output),
            diagnostics::Data::Empty => Data::Empty,
        };
        Self {
            scope: result.scope,
            coverage: result.coverage,
            warnings: result.warnings,
            failures: result.failures,
            output_closed: result.output_closed,
            ..Self::new(operation, result.status, data)
        }
    }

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

#[cfg(test)]
#[path = "../../../../tests/diagnostic_evidence.rs"]
mod diagnostic_evidence;

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_admin_core::diagnostics::DecimalCount;
    use serde_json::Value;

    #[test]
    fn the_shared_dataset_reports_the_same_status_values_and_gaps_as_the_tui() {
        use super::diagnostic_evidence::Shown;

        for case in super::diagnostic_evidence::cases() {
            let operation = match case.operation {
                "diagnose.lag" => Operation::DiagnoseLag,
                "watch.lag" => Operation::WatchLag,
                "inspect.message" => Operation::InspectMessage,
                other => panic!("no CLI operation for {other}"),
            };
            let report = Report::diagnostic(operation, case.report);
            let wire: Value = serde_json::from_slice(&report.summary_json().unwrap()).unwrap();
            for fact in &case.facts {
                // Outer None: the field is left out. Inner None: it is null.
                let shown = wire.pointer(fact.cli).map(|field| match field {
                    Value::Null => None,
                    Value::String(text) => Some(text.clone()),
                    Value::Number(_) | Value::Bool(_) => Some(field.to_string()),
                    other => panic!("{}: {} is not a scalar: {other}", case.operation, fact.cli),
                });
                let expected = match fact.shown {
                    Shown::Value(value) => Some(Some(value.to_owned())),
                    Shown::Null => Some(None),
                    Shown::Omitted => None,
                };
                assert_eq!(shown, expected, "{}: {}", case.operation, fact.cli);
            }
        }
    }

    #[test]
    fn watch_summary_preserves_shared_evidence_and_does_not_fill_gaps() {
        let evidence = diagnostics::Report {
            status: Status::Partial,
            scope: Scope {
                context: Some("staging".into()),
                group: Some("billing".into()),
                topic: Some("Orders".into()),
                ..Default::default()
            },
            coverage: Coverage::default(),
            data: diagnostics::Data::Watch(Box::new(diagnostics::WatchOutput {
                rounds: 2,
                interval_seconds: 1,
                recorded_rounds: 2,
                missing_rounds: 1,
                samples: vec![
                    diagnostics::Sample {
                        round: 1,
                        status: diagnostics::SampleStatus::Observed(Status::Partial),
                        coverage: Coverage {
                            expected_sources: Some(2),
                            observed_sources: Some(1),
                            truncated: false,
                        },
                        data: diagnostics::Point {
                            observed_lag: Some(u128::from(u64::MAX)),
                            failure_count: 1,
                            gap: Some("incomplete"),
                            ..Default::default()
                        },
                    },
                    diagnostics::Sample {
                        round: 2,
                        status: diagnostics::SampleStatus::Missing,
                        coverage: Coverage::default(),
                        data: diagnostics::Point {
                            scheduled_ms: 1000,
                            gap: Some("missed_slot"),
                            ..Default::default()
                        },
                    },
                ],
                ..Default::default()
            })),
            warnings: vec!["source_timeout", "missed_slot"],
            failures: vec![Failure {
                target: "broker-a".into(),
                stage: "sample",
                retryable: true,
                display_reason: Some("local detail"),
            }],
            output_closed: false,
        };
        let expected = serde_json::to_value(&evidence).unwrap();
        let report = Report::diagnostic(Operation::WatchLag, evidence);
        let wire: Value = serde_json::from_slice(&report.summary_json().unwrap()).unwrap();
        assert_eq!(wire["schema"], "rocketmq.admin/v1");
        assert_eq!(wire["operation"], "watch.lag");
        assert_eq!(wire["exitCode"], 70);
        assert_eq!(wire["seq"], 3);
        for field in ["status", "scope", "coverage", "data", "warnings", "failures"] {
            assert_eq!(wire[field], expected[field]);
        }
        assert_eq!(
            wire["data"]["samples"][0]["data"]["observedLag"],
            "18446744073709551615"
        );
        assert_eq!(wire["data"]["samples"][1]["status"], "missing");
        assert!(wire["data"]["samples"][1]["data"]["totalLag"].is_null());
        assert!(wire["data"]["lagDelta"].is_null());
        assert!(!wire.to_string().contains("local detail"));
    }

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
