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

use super::{Operation, Report, Table};
use crate::commands::diagnose::LagOutput;

fn value(n: Option<impl std::fmt::Display>) -> String {
    n.map_or_else(|| "unknown".into(), |n| n.to_string())
}

fn summary(
    first: Option<impl std::fmt::Display>,
    latest: Option<impl std::fmt::Display>,
    change: Option<i128>,
) -> String {
    let net = change.map_or_else(|| "unknown".into(), |n| format!("{n:+}"));
    format!("{} -> {}  {net}", value(first), value(latest))
}

impl Table {
    pub(super) fn snapshot_problem(&mut self, report: &Report) {
        for item in &report.failures {
            let text = match item.stage {
                "snapshot_key" => "Set ROCKETMQ_ADMIN_SNAPSHOT_KEY to a dedicated random 32-byte key (64 hex digits).",
                "snapshot_save" => "Snapshot not saved. Use a new local file in an existing writable directory.",
                "snapshot_read" => "Cannot open the local snapshot. Check the file and permissions.",
                "snapshot_format" => "Invalid or unsupported snapshot. Check its type, version, size and evidence.",
                "snapshot_mapping" => "Different redaction mappings. Supply two files made with the same mapping key.",
                "snapshot_scope" => "Different clusters, groups or topics. Choose the same scope.",
                "snapshot_route" => "Missing or different target identities. Replay the windows separately.",
                "snapshot_order" => "Use distinct windows in increasing UTC order.",
                _ => continue,
            };
            self.line(text);
        }
    }

    pub(super) fn snapshot(&mut self, report: &Report, data: &LagOutput) {
        let diff = matches!(report.operation, Operation::SnapshotDiff);
        self.line(if diff {
            "Offline comparison | Same scope and redaction map | No cluster access"
        } else {
            "Offline replay | Two recorded observations | No cluster access"
        });
        if data.rows.iter().any(|r| r.lag_delta.is_some_and(|d| d < 0))
            && data.rows.iter().any(|r| r.lag_delta.is_some_and(|d| d > 0))
        {
            self.line("[Compared] One queue recovered while another fell behind.");
        }
        self.line("Queue             Before -> After  Change  Assessment");
        for row in &data.rows {
            // Tags are verified ASCII. Extend the six displayed hex
            // digits only as far as needed to distinguish visible brokers.
            let length = data
                .rows
                .iter()
                .filter(|other| other.broker != row.broker)
                .map(|other| {
                    row.broker
                        .bytes()
                        .zip(other.broker.bytes())
                        .take_while(|(a, b)| a == b)
                        .count()
                        + 1
                })
                .max()
                .unwrap_or(0)
                .max(10);
            let name = row.broker.get(..length).unwrap_or(&row.broker);
            let assessment = match row.lag_delta {
                Some(n) if n > 0 => "Growing",
                Some(n) if n < 0 => "Recovering",
                Some(_) => "Steady",
                None => row.reason.unwrap_or("not_comparable"),
            }
            .replace('_', " ");
            let label = format!("{name} / Q{:02}", row.queue_id);
            let line = format!("{}  {assessment}", summary(row.first_lag, row.lag, row.lag_delta));
            if label.len() >= 18 {
                self.line(label);
                self.line(format!("  {line}"));
            } else {
                self.row(&label, line);
            }
            if self.why {
                self.row("Broker tag", &row.broker);
            }
        }
        let percent = data
            .change_ratio
            .map(|n| format!("  {:+.1}%", n * 100.))
            .unwrap_or_default();
        self.row(
            "Group total",
            format!(
                "{}{percent}",
                summary(data.first_total_lag, data.total_lag, data.lag_delta)
            ),
        );
        if data.total_lag.is_none() {
            self.row("Observed", value(data.observed_lag));
        }
        if let Some(ids) = &data.window_ids {
            self.row("Snapshot IDs", ids.join(" -> "));
        }
        if diff {
            let elapsed = data
                .utc_delta_ms
                .as_deref()
                .and_then(|v| v.parse::<u64>().ok())
                .map_or_else(
                    || "unknown".to_owned(),
                    |ms| {
                        if ms % 1000 == 0 {
                            format!("{} s", ms / 1000)
                        } else {
                            format!("{ms} ms")
                        }
                    },
                );
            self.row("UTC difference", format!("{elapsed} (no cross-file rate)"));
        } else {
            self.row("Window", format!("{} s between starts", value(data.interval_seconds)));
            self.row(
                "Group rate",
                data.rate_per_second
                    .map_or_else(|| "unknown".into(), |n| format!("{n:+.2}/s")),
            );
        }
        for (index, round) in data.samples.iter().enumerate() {
            self.row(
                &format!("Round {}", index + 1),
                format!(
                    "{}/{} sources, {}/{} queues, {}/{} successful reads",
                    round.observed_sources,
                    value(round.expected_sources),
                    round.observed_queues,
                    value(round.expected_queues),
                    round.succeeded,
                    round.attempted
                ),
            );
        }
        for warning in &report.warnings {
            self.row("Evidence", warning.replace('_', " "));
        }
        if data.omitted_rows > 0 {
            self.row("Other queues", format!("{} checked", data.omitted_rows));
        }
        if self.why {
            self.row("Matched by", "Cluster, group, topic, broker and queue ID.");
            self.row("In flight", "Unknown. The source cannot verify the pull position.");
            self.row("Privacy", "No message bodies, client addresses or credentials.");
        }
    }
}
