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

//! Project the complete comparison into bounded, address-free evidence.
use std::fmt::Display;

use rocketmq_admin_core::core::consumer_observation::{
    CommitEvidence, LagBlocker, QueueKey, QueueLagComparison, QueueLagRow, QueuePoint, QueueSample, SampleFailureKind,
    SampleStage, SampleState, StatsSource, compare_queue_samples,
};
use rocketmq_admin_core::core::query::MAX_ADMIN_SOURCE_FAILURES;
use serde::{Serialize, Serializer};

use super::LagTask;
use crate::commands::task::{Data, Failure, Operation, Report, Status};

const MAX_ROWS: usize = 3;

pub(in crate::commands) fn decimal<T: Display, S: Serializer>(
    value: &Option<T>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match value {
        Some(n) => serializer.collect_str(n),
        None => serializer.serialize_none(),
    }
}

#[derive(Default, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct LagOutput {
    #[serde(serialize_with = "decimal")]
    pub first_total_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub first_observed_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub observed_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub total_lag: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub total_inflight: Option<u128>,
    #[serde(serialize_with = "decimal")]
    pub lag_delta: Option<i128>,
    pub rate_per_second: Option<f64>,
    pub change_ratio: Option<f64>,
    pub interval_seconds: Option<f64>,
    pub samples: Vec<Round>,
    pub rows: Vec<Row>,
    pub omitted_rows: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub saved_window_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window_ids: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_basis: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub utc_delta_ms: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Round {
    pub expected_sources: Option<usize>,
    pub observed_sources: usize,
    #[serde(serialize_with = "decimal")]
    pub expected_queues: Option<u64>,
    pub observed_queues: usize,
    pub attempted: usize,
    pub succeeded: usize,
    pub sample_attempts: usize,
    pub sample_successes: usize,
    pub elapsed_ms: u128,
    pub source_skew_ms: Option<u128>,
    pub failure_count: usize,
    pub truncated: bool,
}

impl From<&QueueSample> for Round {
    fn from(sample: &QueueSample) -> Self {
        let reads = sample.total_reads();
        let stats = sample.reads_at(SampleStage::Statistics);
        Self {
            expected_sources: sample.expected_sources(),
            observed_sources: sample.observed_sources(),
            expected_queues: sample.expected_queues(),
            observed_queues: sample.observed_queues(),
            attempted: reads.attempted,
            succeeded: reads.succeeded,
            sample_attempts: stats.attempted,
            sample_successes: stats.succeeded,
            elapsed_ms: sample.elapsed.as_millis(),
            source_skew_ms: sample.source_skew.map(|d| d.as_millis()),
            failure_count: sample.failure_count,
            truncated: sample.truncated,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Row {
    pub broker: String,
    pub queue_id: i32,
    pub rank: Option<usize>,
    pub share: Option<f64>,
    #[serde(serialize_with = "decimal")]
    pub first_lag: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub lag: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub first_broker_offset: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub broker_offset: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub first_commit: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub commit: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub inflight: Option<u64>,
    #[serde(serialize_with = "decimal")]
    pub broker_delta: Option<i128>,
    #[serde(serialize_with = "decimal")]
    pub commit_delta: Option<i128>,
    #[serde(serialize_with = "decimal")]
    pub lag_delta: Option<i128>,
    pub rate_per_second: Option<f64>,
    pub reason: Option<&'static str>,
}

fn commit(point: QueuePoint) -> Option<u64> {
    match point.commit {
        CommitEvidence::Recorded(n) => Some(n),
        CommitEvidence::Unknown | CommitEvidence::Uncommitted => None,
    }
}

impl Row {
    pub(in crate::commands) fn new(key: &QueueKey, row: &QueueLagRow, rank: Option<usize>) -> Self {
        Self {
            broker: key.broker_name.clone(),
            queue_id: key.queue_id,
            rank,
            share: row.share,
            first_lag: row.first.and_then(|p| p.lag),
            lag: row.latest.and_then(|p| p.lag),
            first_broker_offset: row.first.and_then(|p| p.broker_offset),
            broker_offset: row.latest.and_then(|p| p.broker_offset),
            first_commit: row.first.and_then(commit),
            commit: row.latest.and_then(commit),
            inflight: row.latest.and_then(|p| p.inflight),
            broker_delta: row.trend.map(|t| t.broker_delta),
            commit_delta: row.trend.map(|t| t.commit_delta),
            lag_delta: row.trend.map(|t| t.lag_delta),
            rate_per_second: row.trend.map(|t| t.lag_per_second),
            reason: row.reasons.iter().find_map(|r| match r {
                LagBlocker::MissingQueue => Some("missing"),
                LagBlocker::CommitRewind => Some("commit_rewind"),
                LagBlocker::BrokerRewind => Some("broker_rewind"),
                LagBlocker::Uncommitted => Some("uncommitted"),
                LagBlocker::InvalidOffset => Some("invalid_offset"),
                LagBlocker::UnknownOffset => Some("unknown_offset"),
                _ => None,
            }),
        }
    }
}

fn evidence_priority(row: &QueueLagRow) -> (bool, u64, bool) {
    let rewind = row.reasons.contains(&LagBlocker::BrokerRewind) || row.reasons.contains(&LagBlocker::CommitRewind);
    let lag = row
        .first
        .and_then(|p| p.lag)
        .max(row.latest.and_then(|p| p.lag))
        .unwrap_or(0);
    (rewind, lag, row.reasons.iter().any(|r| *r != LagBlocker::MissingQueue))
}

impl LagOutput {
    fn single(sample: &QueueSample) -> Self {
        // An interrupted pair still has one real source of bounded evidence.
        // A valid first round must not imply a second snapshot or any trend.
        let observed_lag = sample
            .queues
            .iter()
            .filter_map(|q| q.lag())
            .map(u128::from)
            .reduce(|a, b| a + b);
        let total_lag = if sample.state == SampleState::Complete {
            observed_lag
        } else {
            None
        };
        Self {
            first_observed_lag: observed_lag,
            first_total_lag: total_lag,
            observed_lag,
            total_lag,
            omitted_rows: sample.queues.len(),
            ..Self::default()
        }
    }

    pub(in crate::commands) fn compare(comparison: &QueueLagComparison) -> Self {
        // Only strictly positive growth in the complete ranking is a hot queue.
        // The remaining slots give context, including a reset or a missing peer.
        let mut rows = Vec::new();
        for key in comparison.ranking.iter().flatten().take(MAX_ROWS) {
            let Some(row) = comparison.rows.get(key) else { continue };
            if row.trend.is_none_or(|t| t.lag_delta <= 0) {
                break;
            }
            rows.push(Row::new(key, row, Some(rows.len() + 1)));
        }
        // One bounded scan per remaining slot. max_by_key prefers the last
        // tie, so reverse logical-key order gives a deterministic first match.
        while rows.len() < MAX_ROWS {
            let next = comparison
                .rows
                .iter()
                .rev()
                .filter(|(key, _)| {
                    !rows
                        .iter()
                        .any(|r| r.broker == key.broker_name && r.queue_id == key.queue_id)
                })
                .max_by_key(|(_, row)| evidence_priority(row));
            let Some((key, row)) = next else { break };
            if !rows.is_empty() && evidence_priority(row) == (false, 0, false) {
                break;
            }
            rows.push(Row::new(key, row, None));
        }
        Self {
            first_total_lag: comparison.first.total_lag,
            first_observed_lag: comparison.first.observed_lag,
            observed_lag: comparison.latest.observed_lag,
            total_lag: comparison.latest.total_lag,
            total_inflight: comparison.latest.total_inflight,
            lag_delta: comparison.trend.map(|t| t.lag_delta),
            rate_per_second: comparison.trend.map(|t| t.lag_per_second),
            change_ratio: comparison.trend.and_then(|t| t.change_ratio),
            interval_seconds: comparison.interval.map(|d| d.as_secs_f64()),
            omitted_rows: comparison.rows.len() - rows.len(),
            rows,
            samples: Vec::new(),
            ..Self::default()
        }
    }
}

impl LagTask {
    pub(super) fn report(&self, first: Option<&QueueSample>, latest: &QueueSample, terminal: Option<Status>) -> Report {
        let comparison = first.map(|sample| compare_queue_samples(sample, latest));
        let data = comparison
            .as_ref()
            .map_or_else(|| LagOutput::single(latest), LagOutput::compare);
        let status = terminal.unwrap_or_else(|| {
            if data.rate_per_second.is_some() {
                Status::Complete
            } else if data.first_total_lag.is_some() && data.total_lag.is_some() {
                Status::SnapshotOnly
            } else {
                Status::Partial
            }
        });
        let mut report = lag_report(Operation::DiagnoseLag, status, data, first, latest, comparison.as_ref());
        report.scope.context = Some(self.selected.target.name().to_owned());
        report
    }
}

pub(in crate::commands) fn lag_report(
    operation: Operation,
    status: Status,
    mut data: LagOutput,
    first: Option<&QueueSample>,
    latest: &QueueSample,
    comparison: Option<&QueueLagComparison>,
) -> Report {
    let samples = first.into_iter().chain(std::iter::once(latest));
    data.samples = samples.clone().map(Round::from).collect();
    let mut report = Report::new(operation, status, Data::Lag(Box::new(data)));
    report.scope.group = Some(latest.selection.consumer_group().into());
    report.scope.topic = Some(latest.selection.topic().into());
    report.coverage.expected_sources = latest.expected_sources();
    report.coverage.observed_sources = latest.expected_sources().map(|_| latest.observed_sources());
    for sample in samples {
        record_round(&mut report, sample);
    }
    if let Some(comparison) = comparison {
        for (reason, warning) in [
            (LagBlocker::BrokerRewind, "broker_rewind"),
            (LagBlocker::CommitRewind, "commit_rewind"),
            (LagBlocker::RouteChanged, "route_changed"),
            (LagBlocker::QueueLayoutChanged, "queue_layout_changed"),
            (LagBlocker::InvalidInterval, "invalid_interval"),
            (LagBlocker::OverlappingSamples, "overlapping_samples"),
        ] {
            if comparison.reasons.contains(&reason) {
                report.warnings.push(warning);
            }
        }
    }
    report
}

pub(in crate::commands) fn record_round(report: &mut Report, sample: &QueueSample) {
    use SampleFailureKind as Kind;
    report.coverage.truncated |= sample.truncated;
    let mut warn = |code| {
        if !report.warnings.contains(&code) {
            report.warnings.push(code);
        }
    };
    if sample.truncated {
        warn("truncated");
    }
    if sample.state == SampleState::Empty {
        warn("empty_sample");
    } else if sample.missing_queues().is_some_and(|missing| missing > 0)
        && sample.brokers.values().any(|broker| {
            matches!(broker.source, StatsSource::Observed { .. }) && broker.observed < broker.expected as usize
        })
    {
        // Count sparse replies before retention. A failed RPC alone cannot
        // establish that any queue was absent from a broker's response.
        warn("missing_queues");
    }
    if sample
        .queues
        .iter()
        .any(|row| row.commit == CommitEvidence::Uncommitted)
    {
        warn("uncommitted");
    }
    let remaining = MAX_ADMIN_SOURCE_FAILURES - report.failures.len();
    for error in &sample.failures {
        let reason = match error.kind {
            Kind::Timeout => "source_timeout",
            Kind::Unavailable => "source_unavailable",
            Kind::Denied => "permission_denied",
            Kind::Mismatch => "identity_mismatch",
            Kind::MissingRoute if error.stage == SampleStage::TopicRoute => "topic_not_found",
            Kind::MissingRoute => "missing_retry_route",
            Kind::OutsideRetryRoute => "outside_retry_route",
            Kind::StaticTopic => "static_topic",
            Kind::Malformed => "invalid_response",
            Kind::GroupMissing => "group_missing",
            Kind::Uncommitted => "uncommitted",
            Kind::Unsupported => "unsupported",
            Kind::InvalidOffset => "invalid_offset",
            Kind::OffsetChanged => "offset_changed",
            Kind::RowLimit => "row_limit",
            Kind::VerificationLimit => "verification_limit",
            Kind::Cancelled if report.status == Status::Timeout => "deadline",
            Kind::Cancelled => "cancelled",
        };
        warn(reason);
        if report.failures.len() == MAX_ADMIN_SOURCE_FAILURES {
            continue;
        }
        let stage = match error.stage {
            SampleStage::Identity => "identity",
            SampleStage::RetryRoute => "retry_route",
            SampleStage::TopicRoute => "topic_route",
            SampleStage::Statistics => "sample",
            SampleStage::Commit => "commit",
            SampleStage::Maximum => "maximum",
        };
        let target = error
            .broker_name
            .as_deref()
            .unwrap_or(if stage == "sample" { "task" } else { "nameserver" });
        report.failures.push(Failure {
            target: target.into(),
            stage,
            retryable: matches!(error.kind, Kind::Timeout | Kind::Unavailable),
            display_reason: Some(reason),
        });
    }
    if sample.failure_count > remaining {
        warn("failure_details_truncated");
    }
}
