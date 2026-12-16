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

//! Bounded, address-free watch projections shared by tables, JSON and NDJSON.
use rocketmq_admin_core::core::consumer_observation::{LagWatch, QueueSample, SampleState, WatchGap, WatchTrend};
use rocketmq_admin_core::core::query::MAX_ADMIN_SOURCE_FAILURES;
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use serde::ser::SerializeSeq;
use serde::{Serialize, Serializer};
use std::time::Duration;
use tokio::time::Instant;

use super::{Stop, WatchTask, terminal_status};
use crate::commands::diagnose::{decimal, record_round};
use crate::commands::task::{Coverage, Data, Failure, Operation, Report, Scope, Status};

#[derive(Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub(crate) struct WatchOutput {
    pub rounds: usize,
    pub interval_seconds: u64,
    pub recorded_rounds: usize,
    pub complete_rounds: usize,
    pub missing_rounds: usize,
    pub window_ms: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub first_total_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub total_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub lag_delta: Option<i128>,
    pub trend: Option<&'static str>,
    pub rows: Vec<Row>,
    pub samples: Vec<Sample>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Row {
    pub broker: String,
    pub queue_id: i32,
    #[serde(serialize_with = "decimal")]
    pub first_lag: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub lag: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub lag_delta: Option<i128>,
    pub trend: Option<&'static str>,
    pub grew_every_interval: bool,
    #[serde(serialize_with = "values")]
    pub values: Vec<Option<u64>>,
}

fn values<S: Serializer>(series: &[Option<u64>], serializer: S) -> Result<S::Ok, S::Error> {
    let mut output = serializer.serialize_seq(Some(series.len()))?;
    for value in series {
        output.serialize_element(&value.map(|n| n.to_string()))?;
    }
    output.end()
}

#[derive(Serialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SampleStatus {
    Missing,
    #[serde(untagged)]
    Observed(Status),
}

#[derive(Serialize)]
pub(crate) struct Sample {
    pub round: usize,
    pub status: SampleStatus,
    pub coverage: Coverage,
    pub data: Point,
}

#[derive(Serialize, Default)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Point {
    pub scheduled_ms: u64,
    pub started_ms: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub observed_at_ms: Option<u64>,
    pub elapsed_ms: Option<u64>,
    pub source_skew_ms: Option<u64>,
    pub attempted: usize,
    pub succeeded: usize,
    #[serde(serialize_with = "decimal")]
    pub expected_queues: Option<u64>,
    pub observed_queues: Option<usize>,
    pub failure_count: usize,
    #[serde(serialize_with = "decimal")]
    pub observed_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub total_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub lag_delta: Option<i128>,
    pub gap: Option<&'static str>,
}

pub(super) struct Window {
    report: Report,
    data: WatchOutput,
    history: LagWatch,
}

impl Window {
    pub(super) fn new(task: &WatchTask) -> Self {
        let mut report = Report::new(Operation::WatchLag, Status::Partial, Data::Empty);
        report.scope.context = Some(task.selected.target.name().to_owned());
        report.scope.group = Some(task.request.consumer_group().into());
        report.scope.topic = Some(task.request.topic().into());
        Self {
            report,
            history: LagWatch::new(task.plan, task.request.clone()),
            data: WatchOutput {
                rounds: task.plan.rounds(),
                interval_seconds: task.plan.interval().as_secs(),
                ..Default::default()
            },
        }
    }

    pub(super) fn push(
        &mut self,
        index: usize,
        due: Duration,
        baseline: Instant,
        sample: Option<QueueSample>,
    ) -> Option<Report> {
        let mut event = Report::new(Operation::WatchLag, Status::Partial, Data::Empty);
        let mut data = Point {
            scheduled_ms: millis(due),
            ..Default::default()
        };
        let mut status = if let Some(sample) = &sample {
            event.status = terminal_status(sample).unwrap_or(if sample.state == SampleState::Complete {
                Status::Complete
            } else {
                Status::Partial
            });
            record_round(&mut event, sample);
            event.coverage.expected_sources = sample.expected_sources();
            event.coverage.observed_sources = sample.expected_sources().map(|_| sample.observed_sources());
            data.started_ms = Some(millis(
                Instant::from_std(sample.started_at).saturating_duration_since(baseline),
            ));
            data.observed_at_ms = Some(sample.observed_at_millis);
            data.elapsed_ms = Some(millis(sample.elapsed));
            data.source_skew_ms = sample.source_skew.map(millis);
            data.expected_queues = sample.expected_queues();
            data.observed_queues = data.expected_queues.map(|_| sample.observed_queues());
            let reads = sample.total_reads();
            data.attempted = reads.attempted;
            data.succeeded = reads.succeeded;
            data.failure_count = sample.failure_count;
            SampleStatus::Observed(event.status)
        } else {
            SampleStatus::Missing
        };
        let point = self.history.push(sample).ok()?;
        if point.total_lag.is_none() && status == SampleStatus::Observed(Status::Complete) {
            status = SampleStatus::Observed(Status::Partial);
        }
        data.total_lag = point.total_lag;
        data.observed_lag = point.observed_lag;
        data.lag_delta = point.lag_delta;
        data.gap = point.gap.map(gap);
        if let Some(reason) = data.gap
            && reason != "incomplete"
        {
            event.warnings.push(reason);
        }
        self.data.complete_rounds += usize::from(status == SampleStatus::Observed(Status::Complete));
        self.data.missing_rounds += usize::from(status == SampleStatus::Missing);
        self.data.recorded_rounds += 1;
        self.data.samples.push(Sample {
            round: index + 1,
            status,
            coverage: event.coverage.clone(),
            data,
        });
        // Top-level source counts describe the last slot. Truncation applies
        // to the whole observation, including rounds outside the display.
        self.report.coverage.expected_sources = event.coverage.expected_sources;
        self.report.coverage.observed_sources = event.coverage.observed_sources;
        self.report.coverage.truncated |= event.coverage.truncated;
        let left = MAX_ADMIN_SOURCE_FAILURES - self.report.failures.len();
        if event.failures.len() > left && !self.report.warnings.contains(&"failure_details_truncated") {
            self.report.warnings.push("failure_details_truncated");
        }
        for &warning in &event.warnings {
            if !self.report.warnings.contains(&warning) {
                self.report.warnings.push(warning);
            }
        }
        self.report.failures.extend(event.failures.iter().take(left).cloned());
        Some(event)
    }

    pub(super) async fn emit(&self, runtime: &ClientRuntime, event: Report) -> rocketmq_error::Result<()> {
        #[derive(Serialize)]
        struct Record<'a> {
            schema: &'static str,
            operation: Operation,
            scope: &'a Scope,
            seq: usize,
            event: &'static str,
            #[serde(flatten)]
            sample: &'a Sample,
            warnings: &'a [&'static str],
            failures: &'a [Failure],
        }
        let sample = self
            .data
            .samples
            .last()
            .ok_or_else(|| crate::errors::configuration_missing("watch sample"))?;
        let mut bytes = serde_json::to_vec(&Record {
            schema: "rocketmq.admin/v1",
            operation: Operation::WatchLag,
            scope: &self.report.scope,
            seq: sample.round,
            event: "round",
            sample,
            warnings: &event.warnings,
            failures: &event.failures,
        })
        .map_err(|e| crate::errors::serialization_failed_by("ndjson", e))?;
        bytes.push(b'\n');
        // Never queue the next sample behind an unacknowledged stdout write.
        runtime
            .service_context()
            .storage_io()
            .spawn_io("admin-watch-output", move || {
                crate::rocketmq_cli::write_local_output(&bytes)
            })
            .await
            .map_err(crate::runtime_error)?
    }

    pub(super) fn output_failed(&mut self) {
        self.report.output_closed = true;
    }

    fn status(&self) -> Status {
        if self.data.complete_rounds == self.data.rounds {
            if self.data.trend.is_some() {
                Status::Complete
            } else {
                Status::SnapshotOnly
            }
        } else if !self.data.samples.is_empty()
            && self.data.samples.iter().all(|point| {
                matches!(
                    point.status,
                    SampleStatus::Observed(Status::Timeout) | SampleStatus::Missing
                )
            })
        {
            Status::Timeout
        } else if self.data.samples.iter().all(|point| {
            matches!(
                point.status,
                SampleStatus::Observed(Status::Failed | Status::Timeout) | SampleStatus::Missing
            )
        }) {
            Status::Failed
        } else {
            Status::Partial
        }
    }

    pub(super) fn finish(mut self, stop: Option<Stop>, terminal: Option<Status>) -> Report {
        let summary = self.history.summary();
        self.data.trend = summary.trend.map(trend);
        self.data.lag_delta = summary.lag_delta;
        self.data.first_total_lag = self.data.samples.first().and_then(|s| s.data.total_lag);
        self.data.total_lag = self.data.samples.last().and_then(|s| s.data.total_lag);
        self.data.window_ms = if self.data.samples.len() >= 2 {
            self.data.samples.last().and_then(|s| s.data.started_ms)
        } else {
            None
        };
        self.data.rows = summary
            .rows
            .into_iter()
            .map(|row| Row {
                broker: row.key.broker_name,
                queue_id: row.key.queue_id,
                first_lag: row.values.first().copied().flatten(),
                lag: row.values.last().copied().flatten(),
                lag_delta: row.lag_delta,
                trend: row.trend.map(trend),
                grew_every_interval: row.grew_every_interval,
                values: row.values,
            })
            .collect();
        self.report.output_closed |= matches!(stop, Some(Stop::Closed));
        self.report.status = stop.map(Stop::status).or(terminal).unwrap_or_else(|| self.status());
        self.report.data = Data::Watch(Box::new(self.data));
        self.report
    }
}

fn millis(value: Duration) -> u64 {
    value.as_millis() as u64
}

fn gap(reason: WatchGap) -> &'static str {
    match reason {
        WatchGap::MissedSlot => "missed_slot",
        WatchGap::MissingBaseline => "missing_baseline",
        WatchGap::Incomplete => "incomplete",
        WatchGap::RouteChanged => "route_changed",
        WatchGap::OffsetRewind => "offset_rewind",
        WatchGap::InvalidTiming => "invalid_timing",
    }
}

fn trend(value: WatchTrend) -> &'static str {
    match value {
        WatchTrend::Rising => "rising",
        WatchTrend::Recovering => "recovering",
        WatchTrend::Steady => "steady",
        WatchTrend::Mixed => "mixed",
    }
}
