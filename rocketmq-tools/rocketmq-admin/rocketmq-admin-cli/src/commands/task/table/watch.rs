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

//! The terminal view summarizes a finite window. Each sparkline has its own scale.
use super::{Report, Status, Table};
use crate::commands::watch::{SampleStatus, WatchOutput};

fn value(n: Option<impl std::fmt::Display>) -> String {
    n.map_or_else(|| "unknown".into(), |n| n.to_string())
}

fn sparkline(values: impl Iterator<Item = Option<u128>>, data: &WatchOutput) -> String {
    const BARS: [char; 8] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇', '█'];
    let values: Vec<_> = values.collect();
    let min = values.iter().flatten().min().copied().unwrap_or_default();
    let max = values.iter().flatten().max().copied().unwrap_or_default();
    let mut bars = String::new();
    for (value, sample) in values.into_iter().zip(&data.samples) {
        if !bars.is_empty() && sample.data.gap.is_some() && value.is_some() {
            bars.push('|');
        }
        bars.push(value.map_or('?', |n| BARS[((n - min) * 7 / (max - min).max(1)) as usize]));
    }
    bars
}

fn line(
    start: Option<impl std::fmt::Display>,
    end: Option<impl std::fmt::Display>,
    delta: Option<i128>,
    trend: Option<&str>,
    bars: String,
) -> String {
    let net = delta.map_or_else(|| "unknown".into(), |n| format!("{n:+}"));
    format!(
        "{} -> {}  {net}  {bars}  {}",
        value(start),
        value(end),
        trend.unwrap_or("unknown")
    )
}

impl Table {
    pub(super) fn watch(&mut self, report: &Report, data: &WatchOutput) {
        let outcome = match report.status {
            Status::Complete => "Sampling finished",
            Status::SnapshotOnly => "Snapshots only",
            Status::Cancelled => "Cancelled",
            Status::Partial => "Incomplete evidence",
            Status::Timeout => "Timed out",
            Status::Denied => "Read denied",
            Status::NotFound => "Topic not found",
            Status::Failed | Status::Invalid | Status::Local | Status::Planned | Status::Blocked => "Sampling failed",
        };
        self.line(format!(
            "Read-only monitor | {}/{} rounds | {} s interval | {outcome}",
            data.recorded_rounds, data.rounds, data.interval_seconds
        ));
        self.line(format!(
            "{} | {} / {}",
            report.scope.context.as_deref().unwrap_or_default(),
            report.scope.group.as_deref().unwrap_or_default(),
            report.scope.topic.as_deref().unwrap_or_default()
        ));
        if report.status == Status::Complete
            && let Some(row) = data.rows.iter().find(|row| row.grew_every_interval)
        {
            self.line(format!(
                "[Watch] {} / Q{:02} grew in every interval.",
                row.broker, row.queue_id
            ));
        }
        self.line("Start -> end, net change and trend. Each row uses its own scale.");
        if data.samples.iter().any(|s| s.data.gap.is_some()) {
            self.line("? is missing. | breaks the comparison.");
        }
        for row in &data.rows {
            let name = format!("{} / Q{:02}", row.broker, row.queue_id);
            let bars = sparkline(row.values.iter().map(|v| v.map(u128::from)), data);
            self.row(&name, line(row.first_lag, row.lag, row.lag_delta, row.trend, bars));
        }
        let bars = sparkline(data.samples.iter().map(|s| s.data.total_lag), data);
        self.row(
            "Group total",
            line(data.first_total_lag, data.total_lag, data.lag_delta, data.trend, bars),
        );
        if let Some(ms) = data.window_ms {
            self.row(
                "Window",
                format!("{:.2} seconds between the first and last starts.", ms as f64 / 1000.0),
            );
        }
        self.row(
            "Coverage",
            format!(
                "{}/{} complete rounds, {} missed slots.",
                data.complete_rounds, data.rounds, data.missing_rounds
            ),
        );
        if let Some(expected) = report.coverage.expected_sources
            && data.samples.iter().all(|sample| {
                sample.coverage.expected_sources == Some(expected) && sample.coverage.observed_sources == Some(expected)
            })
        {
            self.row("Sources", format!("{expected}/{expected} in every recorded round."));
        }
        for sample in &data.samples {
            if sample.status == SampleStatus::Missing {
                self.row(
                    &format!("Round {}", sample.round),
                    format!("missing at {}s (slot missed)", sample.data.scheduled_ms / 1000),
                );
            } else if self.why || sample.data.gap.is_some() || sample.status != SampleStatus::Observed(Status::Complete)
            {
                let reason = sample.data.gap.unwrap_or("measured").replace('_', " ");
                self.row(
                    &format!("Round {}", sample.round),
                    format!(
                        "{} ms  {}/{} sources  lag {}  {reason}",
                        value(sample.data.started_ms),
                        value(sample.coverage.observed_sources),
                        value(sample.coverage.expected_sources),
                        value(sample.data.total_lag)
                    ),
                );
            }
        }
        if let Some(failure) = report.failures.first() {
            self.row("Check", format!("{} / {}", failure.target, failure.stage));
        }
        if report.coverage.truncated {
            self.line("Sample truncated. Observed lag includes only retained rows.");
        }
        if self.why {
            self.line("Only adjacent, complete readings support a window trend. A gap breaks the comparison.");
        }
        if report.status == Status::Complete {
            self.row("Next", "Check the affected queue and consumer health.");
        }
    }
}
