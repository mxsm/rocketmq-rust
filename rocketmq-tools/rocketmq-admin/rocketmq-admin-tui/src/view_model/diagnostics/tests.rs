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

use super::*;
use rocketmq_admin_core::diagnostics::{Point, Sample, Scope, Status};
#[cfg(feature = "agent-control")]
use rocketmq_tui_protocol::{DiagnosticStatus, QuerySummary};

fn partial(data: Data) -> Report {
    Report {
        status: Status::Partial,
        scope: Scope {
            context: Some("private-environment".into()),
            group: Some("private-group".into()),
            topic: Some("private-topic".into()),
            ..Scope::default()
        },
        coverage: Coverage {
            expected_sources: Some(2),
            observed_sources: Some(1),
            truncated: false,
        },
        data,
        warnings: vec!["incomplete"],
        failures: Vec::new(),
        output_closed: false,
    }
}

fn row(report: &Report, name: &str) -> Vec<String> {
    let CommandResultViewModel::Table(table) = CommandResultViewModel::diagnostic("Diagnostics", report) else {
        panic!("a diagnostic must have an evidence table");
    };
    assert!(table.metrics.is_none());
    table.rows.into_iter().find(|row| row[0] == name).unwrap()
}

#[test]
fn inspection_distinguishes_a_zero_gap_from_missing_progress_and_keeps_rows_local() {
    use rocketmq_admin_core::diagnostics::{CandidateOutput, Progress};
    let mut report = partial(Data::Message(Box::new(MessageOutput {
        since_seconds: 1800,
        candidates: vec![CandidateOutput {
            number: 1,
            label: "msg-01".into(),
            broker: "private-master".into(),
            queue: 3,
            offset: "9007199254740993".into(),
            stored_at: "2026-01-01T00:00:00Z".into(),
        }],
        selected: Some(1),
        lookup_truncated: false,
        progress: Some(Progress {
            committed_offset: Some(9007199254740993),
            commit: "recorded",
            gap: Some(0),
            passed: Some(false),
            subscription: "offline",
        }),
        trace: None,
        trace_records: 0,
        trace_truncated: false,
        business_result: "unknown",
        prompted: false,
    })));
    assert_eq!(row(&report, "msg-01")[1], "Q3 @ 9007199254740993");
    assert_eq!(row(&report, "Passed"), ["Passed", "false", "gap 0"]);
    assert_eq!(row(&report, "Business result")[1], "unknown");
    #[cfg(feature = "agent-control")]
    {
        let summary = crate::agent::projection::diagnostic("inspect.message", &report).unwrap();
        let wire = serde_json::to_value(summary).unwrap();
        assert_eq!(wire["passed"], false);
        assert_eq!(wire["gap"], "0");
        assert_eq!(wire["selected"], 1);
        for private in ["private-", "9007199254740993", "msg-01", "2026-01-01"] {
            assert!(!wire.to_string().contains(private));
        }
    }
    let Data::Message(data) = &mut report.data else {
        unreachable!()
    };
    data.progress = None;
    assert_eq!(row(&report, "Progress")[1], "unknown");
    #[cfg(feature = "agent-control")]
    {
        let summary = crate::agent::projection::diagnostic("inspect.message", &report).unwrap();
        let wire = serde_json::to_value(summary).unwrap();
        assert!(wire["passed"].is_null() && wire["gap"].is_null());
    }
}

#[test]
fn a_single_measurement_is_not_a_comparison() {
    let report = partial(Data::Lag(Box::new(LagOutput {
        first_observed_lag: Some(7),
        observed_lag: Some(7),
        samples: vec![sample()],
        ..LagOutput::default()
    })));
    assert_eq!(row(&report, "Observed lag")[1], "7");
    assert_eq!(row(&report, "Total lag")[1], "unknown");
}

fn sample() -> rocketmq_admin_core::diagnostics::Round {
    rocketmq_admin_core::diagnostics::Round {
        expected_sources: Some(2),
        observed_sources: 1,
        expected_queues: Some(2),
        observed_queues: 1,
        attempted: 5,
        succeeded: 4,
        sample_attempts: 2,
        sample_successes: 1,
        elapsed_ms: 8,
        source_skew_ms: None,
        failure_count: 1,
        truncated: false,
    }
}

#[test]
fn partial_lag_keeps_a_measured_zero_but_does_not_imply_total_or_delta() {
    let report = partial(Data::Lag(Box::new(LagOutput {
        samples: vec![sample(), sample()],
        first_observed_lag: Some(300),
        observed_lag: Some(0),
        ..LagOutput::default()
    })));
    assert_eq!(row(&report, "Status")[1], "partial");
    assert_eq!(row(&report, "Sources")[1], "1/2");
    assert_eq!(row(&report, "Observed lag")[1], "300 → 0");
    assert_eq!(
        row(&report, "Total lag"),
        ["Total lag", "unknown → unknown", "delta unknown"]
    );
    #[cfg(feature = "agent-control")]
    {
        let summary = crate::agent::projection::diagnostic("diagnose.lag", &report).unwrap();
        let wire = serde_json::to_value(&summary).unwrap();
        assert_eq!(wire["observed_lag"], "0");
        assert!(wire["total_lag"].is_null());
        assert!(wire["lag_delta"].is_null());
        assert!(!wire.to_string().contains("private-"));
        assert!(crate::agent::projection::diagnostic("watch.lag", &report).is_err());
    }
}

#[test]
fn watch_preserves_missing_slots_and_does_not_reuse_the_last_adjacent_delta() {
    let report = partial(Data::Watch(Box::new(WatchOutput {
        rounds: 3,
        recorded_rounds: 3,
        complete_rounds: 2,
        missing_rounds: 1,
        first_total_lag: Some(0),
        samples: vec![
            Sample {
                round: 1,
                status: SampleStatus::Observed(Status::Complete),
                coverage: Coverage::default(),
                data: Point {
                    total_lag: Some(0),
                    ..Point::default()
                },
            },
            Sample {
                round: 2,
                status: SampleStatus::Observed(Status::Complete),
                coverage: Coverage::default(),
                data: Point {
                    total_lag: Some(20),
                    lag_delta: Some(20),
                    ..Point::default()
                },
            },
            Sample {
                round: 3,
                status: SampleStatus::Missing,
                coverage: Coverage::default(),
                data: Point {
                    gap: Some("missed_slot"),
                    ..Point::default()
                },
            },
        ],
        ..WatchOutput::default()
    })));
    assert_eq!(row(&report, "Round 3"), ["Round 3", "missing", "missed_slot"]);
    assert_eq!(row(&report, "Trend")[1], "unknown");
    assert_eq!(row(&report, "Total lag")[1], "0 → unknown");
    #[cfg(feature = "agent-control")]
    {
        let QuerySummary::WatchLag(summary) = crate::agent::projection::diagnostic("watch.lag", &report).unwrap()
        else {
            panic!("wrong summary")
        };
        assert_eq!(summary.status, DiagnosticStatus::Partial);
        assert_eq!(
            (summary.recorded_rounds, summary.complete_rounds, summary.missing_rounds),
            (3, 2, 1)
        );
        assert_eq!(summary.first_total_lag, Some(0));
        assert_eq!(
            (summary.lag_delta, summary.total_lag, summary.trend),
            (None, None, None)
        );
    }
}

#[test]
fn doctor_reports_failed_checks_without_sharing_targets_or_implying_write_access() {
    use rocketmq_admin_core::diagnostics::{Setup, Target};
    use rocketmq_admin_core::read_client_adapter::{DoctorRequest, DoctorStatus};

    let request = DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "East".into(),
        "Orders".into(),
        [("private-master".into(), "broker.example.test:10911".into())].into(),
    )
    .unwrap();
    let target = Target::verified("local", &request, false, None);
    let mut report = target.preflight(Setup::Anonymous, Status::Partial, "identity");
    let Data::Doctor(data) = &mut report.data else {
        panic!("expected a doctor report")
    };
    data.identity = DoctorStatus::ClusterMismatch;
    assert_eq!(row(&report, "Identity")[1], "cluster_mismatch");
    assert_eq!(row(&report, "Master")[1], "not_checked");
    assert_eq!(row(&report, "Write access")[1], "not_tested");
    #[cfg(feature = "agent-control")]
    {
        let summary = crate::agent::projection::diagnostic("doctor", &report).unwrap();
        assert_eq!(
            serde_json::to_value(summary).unwrap(),
            serde_json::json!({
                "status":"partial", "identity":"cluster_mismatch","route":"not_checked",
                "expected_masters":1,"passed_masters":0
            })
        );
    }
}

#[path = "../../../../tests/diagnostic_evidence.rs"]
mod diagnostic_evidence;

#[test]
fn the_shared_dataset_shows_the_same_status_values_and_gaps_as_the_cli() {
    for case in diagnostic_evidence::cases() {
        let CommandResultViewModel::Table(table) = CommandResultViewModel::diagnostic(case.operation, &case.report)
        else {
            panic!("{}: a diagnostic must have an evidence table", case.operation);
        };
        for fact in &case.facts {
            let (label, nth) = fact.tui;
            let row = table
                .rows
                .iter()
                .filter(|row| row[0] == label)
                .nth(nth)
                .unwrap_or_else(|| panic!("{}: no row {label} #{nth}", case.operation));
            assert_eq!(row[1], fact.shown.cell(), "{}: {label} #{nth}", case.operation);
        }
    }
}
