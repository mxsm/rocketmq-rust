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

//! One diagnostic dataset read through both Admin surfaces. The CLI test
//! checks its JSON report and the TUI test checks its evidence table. Both
//! must show the same status and values, and mark the same values missing.

use self::Shown::{Null, Omitted, Value};
use rocketmq_admin_core::diagnostics::{
    Coverage, Data, Failure, LagOutput, MessageOutput, Point, Report, Round, Sample, SampleStatus, Scope, Status,
    WatchOutput,
};

/// How both surfaces show one value.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Shown {
    Value(&'static str),
    /// Missing: the CLI writes null and the TUI writes "unknown".
    Null,
    /// Missing: the CLI leaves the field out and the TUI writes "unknown".
    Omitted,
}

impl Shown {
    /// The TUI evidence cell for this value.
    #[allow(dead_code)] // Only the TUI test reads evidence cells.
    pub fn cell(self) -> &'static str {
        match self {
            Self::Value(value) => value,
            Self::Null | Self::Omitted => "unknown",
        }
    }
}

/// One value both surfaces must show alike. Each surface reads its own locator.
#[allow(dead_code)]
pub struct Fact {
    /// JSON pointer into the CLI report.
    pub cli: &'static str,
    /// Label of the TUI evidence row and which of the rows with that label.
    pub tui: (&'static str, usize),
    pub shown: Shown,
}

pub struct Case {
    pub operation: &'static str,
    pub report: Report,
    pub facts: Vec<Fact>,
}

const fn fact(cli: &'static str, label: &'static str, nth: usize, shown: Shown) -> Fact {
    Fact {
        cli,
        tui: (label, nth),
        shown,
    }
}

fn report(status: Status, data: Data) -> Report {
    Report {
        status,
        scope: Scope {
            context: Some("staging".into()),
            group: Some("billing".into()),
            topic: Some("Orders".into()),
            ..Scope::default()
        },
        coverage: Coverage {
            expected_sources: Some(2),
            observed_sources: Some(1),
            truncated: false,
        },
        data,
        warnings: vec!["source_timeout"],
        failures: vec![Failure {
            target: "broker-a".into(),
            stage: "sample",
            retryable: true,
            display_reason: None,
        }],
        output_closed: false,
    }
}

/// Facts every case shares: status, the first warning and the first failure.
fn common(status: &'static str) -> Vec<Fact> {
    vec![
        fact("/status", "Status", 0, Value(status)),
        fact("/warnings/0", "Warning", 0, Value("source_timeout")),
        fact("/failures/0/target", "sample", 0, Value("broker-a")),
    ]
}

fn lag() -> Case {
    let round = Round {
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
    };
    let data = LagOutput {
        // A measured zero is a value. An unmeasured total is missing.
        first_observed_lag: Some(0),
        observed_lag: Some(0),
        samples: vec![round],
        ..LagOutput::default()
    };
    let mut facts = common("partial");
    facts.extend([
        fact("/data/observedLag", "Observed lag", 0, Value("0")),
        fact("/data/totalLag", "Total lag", 0, Null),
        fact("/data/ratePerSecond", "Rate / s", 0, Null),
    ]);
    Case {
        operation: "diagnose.lag",
        report: report(Status::Partial, Data::Lag(Box::new(data))),
        facts,
    }
}

fn watch() -> Case {
    let observed = Sample {
        round: 1,
        status: SampleStatus::Observed(Status::Partial),
        coverage: Coverage {
            expected_sources: Some(2),
            observed_sources: Some(1),
            truncated: false,
        },
        data: Point {
            total_lag: Some(0),
            observed_lag: Some(u128::from(u64::MAX)),
            failure_count: 1,
            gap: Some("incomplete"),
            ..Point::default()
        },
    };
    let missing = Sample {
        round: 2,
        status: SampleStatus::Missing,
        coverage: Coverage::default(),
        data: Point {
            scheduled_ms: 1000,
            gap: Some("missed_slot"),
            ..Point::default()
        },
    };
    let data = WatchOutput {
        rounds: 2,
        interval_seconds: 1,
        recorded_rounds: 2,
        complete_rounds: 0,
        missing_rounds: 1,
        samples: vec![observed, missing],
        ..WatchOutput::default()
    };
    let mut facts = common("timeout");
    facts.extend([
        fact("/data/trend", "Trend", 0, Null),
        fact("/data/samples/0/status", "Round 1", 0, Value("partial")),
        fact("/data/samples/1/status", "Round 2", 0, Value("missing")),
        // The first "Total lag" row is the window; then one per round.
        fact("/data/samples/0/data/totalLag", "Total lag", 1, Value("0")),
        fact("/data/samples/1/data/totalLag", "Total lag", 2, Null),
        fact("/data/samples/1/data/lagDelta", "Lag delta", 1, Null),
    ]);
    Case {
        operation: "watch.lag",
        report: report(Status::Timeout, Data::Watch(Box::new(data))),
        facts,
    }
}

fn message() -> Case {
    let data = MessageOutput {
        since_seconds: 1800,
        candidates: Vec::new(),
        selected: Some(1),
        lookup_truncated: false,
        progress: None,
        trace: None,
        trace_records: 0,
        trace_truncated: false,
        business_result: "unknown",
        prompted: false,
    };
    let mut facts = common("partial");
    facts.extend([
        fact("/data/selected", "Selected", 0, Value("1")),
        fact("/data/progress", "Progress", 0, Omitted),
        fact("/data/trace", "Trace", 0, Null),
        // A reported "unknown" business result is a value, not a gap.
        fact("/data/businessResult", "Business result", 0, Value("unknown")),
    ]);
    Case {
        operation: "inspect.message",
        report: report(Status::Partial, Data::Message(Box::new(data))),
        facts,
    }
}

pub fn cases() -> Vec<Case> {
    vec![lag(), watch(), message()]
}
