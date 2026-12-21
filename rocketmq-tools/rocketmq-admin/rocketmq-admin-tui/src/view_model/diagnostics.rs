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

//! Render the local evidence directly from the same report as the CLI.
//! An absent value is never a measurement of zero.
use std::fmt::Display;

use rocketmq_admin_core::diagnostics::{
    Coverage, Data, DoctorOutput, LagOutput, MessageOutput, PlanOutput, Report, SampleStatus, Status, WatchOutput,
};

use super::{CommandResultViewModel, RewindDraft, TableMetrics, TableViewModel};

#[cfg(test)]
mod tests;

const UNKNOWN: &str = "unknown";

fn value<T: Display>(v: Option<T>) -> String {
    v.map_or_else(|| UNKNOWN.to_owned(), |n| n.to_string())
}

fn pair<T: Display>(first: Option<T>, last: Option<T>) -> String {
    format!("{} → {}", value(first), value(last))
}

// The wire format repeats the first measurement as the latest when
// sampling ends early. Only show a comparison when a second slot exists.
fn window<T: Display>(slots: usize, first: Option<T>, last: Option<T>) -> String {
    match slots {
        0 => UNKNOWN.to_owned(),
        1 => value(first),
        _ => pair(first, last),
    }
}

fn sources(c: &Coverage) -> String {
    format!("{}/{}", value(c.observed_sources), value(c.expected_sources))
}

#[derive(Default)]
struct Evidence(Vec<Vec<String>>);

impl Evidence {
    fn row(&mut self, field: impl ToString, value: impl ToString, detail: impl ToString) {
        self.0
            .push(vec![field.to_string(), value.to_string(), detail.to_string()]);
    }

    fn plan(&mut self, data: &PlanOutput) {
        self.row("Rewind to", &data.rewind_to, &data.expected_cluster);
        self.row("UTC", &data.utc, format!("{} ms", data.timestamp_millis));
        self.row(
            "Eligible",
            data.eligible,
            format!("remote writes {}", data.remote_writes),
        );
        self.row(
            "Queues",
            data.rewind_queues,
            format!(
                "rewind / skipped {} / blocked {}",
                data.skipped_queues, data.blocked_queues
            ),
        );
        self.row("Impact", value(data.impact_offsets.as_deref()), "offsets");
        for q in &data.queues {
            self.row(
                format!("{} Q{}", q.broker, q.queue_id),
                q.action,
                q.blocker.map_or("", |b| b.as_str()),
            );
            self.row("Observed", value(q.observed), q.source);
            self.row(
                "Proof",
                value(q.conditional),
                format!("pending reset {}", value(q.pending_reset)),
            );
            self.row("Min / Max", value(q.minimum), value(q.maximum));
            if let Some(timestamp) = q.minimum_timestamp_millis {
                self.row("Minimum time", timestamp, "ms");
            }
            self.row(
                "Candidate",
                q.raw_candidate,
                format!("forward blocked {}", q.forward_blocked),
            );
            self.row(
                "Current → effective",
                pair(q.current, q.effective),
                format!("delta {}", value(q.delta)),
            );
        }
    }

    fn message(&mut self, data: &MessageOutput) {
        self.row(
            "Candidates",
            data.candidates.len(),
            format!("last {}s", data.since_seconds),
        );
        self.row(
            "Selected",
            value(data.selected),
            if data.lookup_truncated { "lookup truncated" } else { "" },
        );
        for row in &data.candidates {
            self.row(
                &row.label,
                format!("Q{} @ {}", row.queue, row.offset),
                format!("{}  {}", row.stored_at, row.broker),
            );
        }
        if let Some(progress) = &data.progress {
            self.row("Committed", value(progress.committed_offset), progress.commit);
            self.row("Passed", value(progress.passed), format!("gap {}", value(progress.gap)));
            self.row("Subscription", progress.subscription, "");
        } else {
            self.row("Progress", UNKNOWN, "no group evidence");
        }
        self.row(
            "Trace",
            value(data.trace),
            format!("{} records, truncated {}", data.trace_records, data.trace_truncated),
        );
        self.row(
            "Business result",
            data.business_result,
            "commit does not prove processing",
        );
    }

    fn doctor(&mut self, data: &DoctorOutput) {
        self.row("Identity", data.identity.as_str(), &data.context.expected_cluster);
        self.row("Route", data.route.as_str(), &data.context.route_topic);
        self.row("Setup", data.setup.as_str(), format!("TLS {}", data.context.tls));
        self.row(
            "Reads",
            format!("{}/{}", value(data.succeeded), value(data.attempted)),
            "succeeded / attempted",
        );
        self.row(
            "Write access",
            data.write_access,
            format!("{} probe messages sent", data.probe_messages_sent.0),
        );
        for (master, status) in &data.masters {
            self.row("Master", status.as_str(), master);
        }
    }

    fn lag(&mut self, data: &LagOutput) {
        self.row(
            "Total lag",
            window(data.samples.len(), data.first_total_lag, data.total_lag),
            format!("delta {}", value(data.lag_delta)),
        );
        self.row(
            "Observed lag",
            window(data.samples.len(), data.first_observed_lag, data.observed_lag),
            format!("inflight {}", value(data.total_inflight)),
        );
        self.row(
            "Samples",
            data.samples.len(),
            format!("interval {} s", value(data.interval_seconds)),
        );
        self.row(
            "Rate / s",
            value(data.rate_per_second),
            format!("change ratio {}", value(data.change_ratio)),
        );
        for (i, sample) in data.samples.iter().enumerate() {
            self.row(
                format!("Sample {}", i + 1),
                format!("{}/{} queues", sample.observed_queues, value(sample.expected_queues)),
                format!(
                    "{}/{} sources{}",
                    sample.observed_sources,
                    value(sample.expected_sources),
                    if sample.truncated { " (truncated)" } else { "" }
                ),
            );
            self.row(
                "Reads",
                format!("{}/{}", sample.succeeded, sample.attempted),
                format!("{} failures · {} ms", sample.failure_count, sample.elapsed_ms),
            );
            self.row(
                "Stats reads",
                format!("{}/{}", sample.sample_successes, sample.sample_attempts),
                format!("skew {} ms", value(sample.source_skew_ms)),
            );
        }
        for queue in &data.rows {
            self.row(
                format!("Q{} lag", queue.queue_id),
                pair(queue.first_lag, queue.lag),
                &queue.broker,
            );
            self.row(
                "Broker offset",
                pair(queue.first_broker_offset, queue.broker_offset),
                format!("delta {}", value(queue.broker_delta)),
            );
            self.row(
                "Commit",
                pair(queue.first_commit, queue.commit),
                format!("delta {}", value(queue.commit_delta)),
            );
            self.row("Lag delta", value(queue.lag_delta), queue.reason.unwrap_or(""));
            if queue.rank.is_some() || queue.share.is_some() {
                let share = queue.share.map(|fraction| format!("{:.1}%", 100.0 * fraction));
                self.row("Hot rank", value(queue.rank), format!("share {}", value(share)));
            }
            self.row(
                "Inflight",
                value(queue.inflight),
                format!("rate {} / s", value(queue.rate_per_second)),
            );
        }
        if data.omitted_rows != 0 {
            self.row("Omitted rows", data.omitted_rows, "bounded queue list");
        }
    }

    fn watch(&mut self, data: &WatchOutput) {
        self.row(
            "Total lag",
            window(data.recorded_rounds, data.first_total_lag, data.total_lag),
            format!("delta {}", value(data.lag_delta)),
        );
        self.row(
            "Trend",
            value(data.trend),
            format!("window {} ms", value(data.window_ms)),
        );
        self.row(
            "Rounds",
            format!("{}/{}", data.recorded_rounds, data.rounds),
            format!("{} complete · {} missing", data.complete_rounds, data.missing_rounds),
        );
        for sample in &data.samples {
            let status = match sample.status {
                SampleStatus::Missing => "missing",
                SampleStatus::Observed(status) => status.as_str(),
            };
            let point = &sample.data;
            self.row(format!("Round {}", sample.round), status, point.gap.unwrap_or(""));
            self.row(
                "Schedule (ms)",
                point.scheduled_ms,
                format!("started {}", value(point.started_ms)),
            );
            self.row(
                "Total lag",
                value(point.total_lag),
                format!("observed {}", value(point.observed_lag)),
            );
            self.row(
                "Lag delta",
                value(point.lag_delta),
                format!("{} failures", point.failure_count),
            );
            self.row(
                "Coverage",
                format!(
                    "{}/{} queues",
                    value(point.observed_queues),
                    value(point.expected_queues)
                ),
                format!("{} sources", sources(&sample.coverage)),
            );
            self.row(
                "Reads",
                format!("{}/{}", point.succeeded, point.attempted),
                format!("skew {} ms", value(point.source_skew_ms)),
            );
        }
        for queue in &data.rows {
            self.row(
                format!("Q{} lag", queue.queue_id),
                window(queue.values.len(), queue.first_lag, queue.lag),
                &queue.broker,
            );
            self.row("Lag delta", value(queue.lag_delta), value(queue.trend));
            let series = queue.values.iter().copied().map(value).collect::<Vec<_>>().join(" → ");
            self.row(
                "Series",
                series,
                if queue.grew_every_interval {
                    "grew every interval"
                } else {
                    ""
                },
            );
        }
    }
}

fn rewind_draft(report: &Report, data: &PlanOutput) -> Option<RewindDraft> {
    if report.status != Status::Planned
        || !data.eligible
        || data.remote_writes != 0
        || report.coverage.expected_sources.is_none()
        || report.coverage.expected_sources != report.coverage.observed_sources
        || data.queues.iter().any(|q| q.blocker.is_some())
        || data.blocked_queues != 0
        || data.queues.is_empty()
        || report.coverage.truncated
        || !report.failures.is_empty()
        || data.saved_review.is_some()
    {
        return None;
    }
    Some(RewindDraft {
        context: report.scope.context.clone()?,
        group: report.scope.group.clone()?,
        topic: report.scope.topic.clone()?,
        timestamp: data.timestamp_millis.parse().ok()?,
    })
}

impl CommandResultViewModel {
    pub(crate) fn diagnostic(title: &str, report: &Report) -> Self {
        let mut table = Evidence::default();
        table.row(
            "Status",
            report.status.as_str(),
            report.scope.context.as_deref().unwrap_or(""),
        );
        if let (Some(group), Some(topic)) = (&report.scope.group, &report.scope.topic) {
            table.row("Group / Topic", group, topic);
        } else if let Some(topic) = &report.scope.topic {
            table.row("Topic", topic, "");
        }
        table.row(
            "Sources",
            sources(&report.coverage),
            if report.coverage.truncated {
                "truncated"
            } else {
                "observed / expected"
            },
        );
        let mut metrics = None;
        match &report.data {
            Data::Plan(data) => {
                if let Some(draft) = rewind_draft(report, data) {
                    table.row(
                        "Result key",
                        "Shift+P",
                        "Fill reset form only. Review and confirm separately.",
                    );
                    metrics = Some(TableMetrics::Rewind(Box::new(draft)));
                }
                table.plan(data);
            }
            Data::Message(data) => table.message(data),
            Data::Doctor(data) => table.doctor(data),
            Data::Lag(data) => table.lag(data),
            Data::Watch(data) => table.watch(data),
            Data::Empty => table.row("Evidence", UNKNOWN, "no observations"),
        }
        for warning in &report.warnings {
            table.row("Warning", warning, "");
        }
        for failure in &report.failures {
            table.row(
                failure.stage,
                &failure.target,
                failure.display_reason.unwrap_or("failed"),
            );
        }
        Self::Table(TableViewModel {
            title: title.to_owned(),
            headers: vec!["Evidence".into(), "Value".into(), "Details".into()],
            rows: table.0,
            metrics,
        })
    }
}
