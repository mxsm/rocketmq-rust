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

//! A compact conclusion at 80 columns, with stacked fields on narrow terminals.
use std::fmt::Display;

use super::{Report, Status, Table};
use crate::commands::diagnose::LagOutput;

fn number<T: Display>(n: Option<T>) -> String {
    n.map_or_else(|| "unknown".into(), |v| v.to_string())
}

fn change(delta: Option<i128>, rate: Option<f64>) -> String {
    match (delta, rate) {
        (Some(delta), Some(rate)) => format!("  {delta:+}  {rate:+.1}/s"),
        _ => String::new(),
    }
}

fn headline(report: &Report, output: &LagOutput) -> String {
    match report.status {
        Status::Complete => {
            if let Some(row) = output.rows.first().filter(|row| row.rank == Some(1)) {
                let total = match output.change_ratio {
                    Some(ratio) if ratio < 0.0 => format!("Total lag fell {:.1}%, but ", -100.0 * ratio),
                    _ => String::new(),
                };
                return format!(
                    "[Watch] {total}{} / Q{:02} grew by {} offsets.",
                    row.broker,
                    row.queue_id,
                    number(row.lag_delta)
                );
            }
            "[Complete] No queue gained lag."
        }
        Status::SnapshotOnly if report.warnings.contains(&"commit_rewind") => {
            "[Check] The committed offset moved backward. Rates are unavailable."
        }
        Status::SnapshotOnly if report.warnings.contains(&"broker_rewind") => {
            "[Check] The broker offset moved backward. Rates are unavailable."
        }
        Status::SnapshotOnly => "[Check] Snapshots only. The samples are not comparable.",
        Status::Partial => "[Partial] Incomplete coverage. The group trend is unknown.",
        Status::Cancelled => "[Cancelled] Sampling stopped.",
        Status::NotFound => "[Not found] The business topic has no route.",
        Status::Denied => "[Denied] Read permission was denied.",
        Status::Timeout => "[Timeout] The read deadline expired.",
        Status::Failed | Status::Local | Status::Invalid | Status::Planned | Status::Blocked => {
            "[Failed] Could not establish a reliable sample."
        }
    }
    .into()
}

fn partial_next(report: &Report) -> &'static str {
    let warnings = &report.warnings;
    if report.coverage.truncated {
        "Review the topic queue count and the sampling limits."
    } else if warnings.contains(&"uncommitted") {
        "Check consumer activity and the group's commit history."
    } else if warnings.contains(&"missing_queues") {
        "Compare the topic route with the reported queue counts."
    } else if warnings.contains(&"source_timeout") || warnings.contains(&"source_unavailable") {
        "Check broker connectivity and repeat the query."
    } else if warnings.contains(&"invalid_offset") || warnings.contains(&"offset_changed") {
        "Check broker and consumer offsets for inconsistencies."
    } else {
        "Review the sample evidence with --why."
    }
}

impl Table {
    pub(super) fn lag(&mut self, report: &Report, data: &LagOutput) {
        self.line(headline(report, data));
        let scope = &report.scope;
        self.line(format!(
            "{} | {} / {} | {}/{} sources",
            scope.context.as_deref().unwrap_or_default(),
            scope.group.as_deref().unwrap_or_default(),
            scope.topic.as_deref().unwrap_or_default(),
            number(report.coverage.observed_sources),
            number(report.coverage.expected_sources)
        ));
        if let Some(failure) = report.failures.first() {
            let mut check = format!("{} / {}", failure.target, failure.stage);
            if let Some(reason) = failure.display_reason {
                check.push_str(&format!(" ({})", reason.replace('_', " ")));
            }
            self.row("Check", check);
        }
        if report.coverage.truncated {
            self.line("Sample truncated. Observed lag includes only retained queue rows.");
        }
        if report.warnings.contains(&"uncommitted") {
            self.line("At least one observed queue has no committed offset.");
        }
        if report.warnings.contains(&"missing_queues") {
            self.line("A broker returned fewer queues than expected.");
        }
        if data.samples.len() == 2 {
            self.row(
                "Group total",
                format!(
                    "{} -> {}{}",
                    number(data.first_total_lag),
                    number(data.total_lag),
                    change(data.lag_delta, data.rate_per_second)
                ),
            );
            if data.total_lag.is_none() {
                self.row(
                    "Observed",
                    format!("{} offsets in the latest sample", number(data.observed_lag)),
                );
            }
        }
        if data.samples.len() == 1 && data.observed_lag.is_some() {
            self.row(
                "Observed",
                format!("{} offsets in the first sample", number(data.observed_lag)),
            );
        }
        if report.warnings.contains(&"failure_details_truncated") {
            self.line("Some failure details were omitted.");
        }
        for row in &data.rows {
            let queue = format!("{} / Q{:02}", row.broker, row.queue_id);
            let label = if row.rank.is_some() { "Hot queue" } else { "Queue" };
            let latest = if row.reason == Some("missing") && row.lag.is_none() {
                "missing".into()
            } else {
                number(row.lag)
            };
            self.row(
                label,
                format!(
                    "{queue}  {} -> {latest}{}",
                    number(row.first_lag),
                    change(row.lag_delta, row.rate_per_second)
                ),
            );
            match row.reason {
                Some("commit_rewind") => self.row(
                    "Observed",
                    format!(
                        "Consumer {} -> {}  Broker {}",
                        number(row.first_commit),
                        number(row.commit),
                        number(row.broker_offset)
                    ),
                ),
                Some("broker_rewind") => self.row(
                    "Observed",
                    format!(
                        "Broker {} -> {}",
                        number(row.first_broker_offset),
                        number(row.broker_offset)
                    ),
                ),
                Some(reason) if reason != "missing" => self.row("Evidence", reason.replace('_', " ")),
                _ => {}
            }
            if let (Some(broker), Some(commit), Some(share)) = (row.broker_delta, row.commit_delta, row.share)
                && (row.rank.is_some() || self.why)
            {
                self.row(
                    "Evidence",
                    format!("Broker {broker:+}  Consumer {commit:+}  Share {:.1}%", 100.0 * share),
                );
            }
        }
        if self.why {
            if let Some(seconds) = data.interval_seconds {
                self.row("Interval", format!("{seconds:.3}s measured between sample starts"));
            }
            for (i, sample) in data.samples.iter().enumerate() {
                self.row(
                    &format!("Sample {}", i + 1),
                    format!(
                        "{}/{} sources  {}/{} queues  {}/{} RPCs succeeded",
                        sample.observed_sources,
                        number(sample.expected_sources),
                        sample.observed_queues,
                        number(sample.expected_queues),
                        sample.succeeded,
                        sample.attempted
                    ),
                );
                self.row(
                    "Timing",
                    format!(
                        "{} ms elapsed  {} ms source skew",
                        sample.elapsed_ms,
                        number(sample.source_skew_ms)
                    ),
                );
            }
            self.row("In flight", number(data.total_inflight));
            if data.omitted_rows > 0 {
                self.row(
                    "Display",
                    format!("{} more queues omitted from this view", data.omitted_rows),
                );
            }
            self.line("Lag = broker offset minus committed offset. The cause is unknown.");
        }
        match report.status {
            Status::Complete => self.row("Next", "Check queue ownership and consumer health. Sample again."),
            Status::Partial => {
                self.row("Coverage", "No group ranking or overall rate.");
                self.row("Next", partial_next(report));
            }
            Status::SnapshotOnly => self.row("Next", "Check for offset resets or route changes. Take a new baseline."),
            _ => {}
        }
    }
}
