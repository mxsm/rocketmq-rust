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

//! Deterministic, process-local comparison of two single-topic samples.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use super::{
    CommitEvidence, QueueEvidence, QueueSample, SampleFailureKind, SampleStage, SampleState, StatsSource,
    MAX_CONSUMER_OBSERVATION_TARGETS, MAX_CONSUMER_PROGRESS_ROWS, MAX_QUEUE_VERIFICATIONS,
};
use crate::core::query::MAX_ADMIN_SOURCE_FAILURES;

/// A logical queue. The retention limit is deliberately outside the identity.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct QueueKey {
    pub cluster: String,
    pub consumer_group: String,
    pub topic: String,
    pub broker_name: String,
    pub queue_id: i32,
}

/// Reasons that a snapshot, a queue, or a comparison cannot support a conclusion.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LagBlocker {
    SelectionChanged,
    MissingRoute,
    RouteChanged,
    QueueLayoutChanged,
    InvalidInterval,
    OverlappingSamples,
    Partial,
    Empty,
    Failed,
    Cancelled,
    Truncated,
    LimitExceeded,
    ReadFailure,
    InvalidCoverage,
    MissingSource,
    MissingQueue,
    DuplicateQueue,
    InvalidQueue,
    Uncommitted,
    UnknownOffset,
    InvalidOffset,
    BrokerRewind,
    CommitRewind,
}

/// Independent snapshot totals. Observed values include only usable unique
/// retained queues. An absent measurement is distinct from a measured zero.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LagSummary {
    /// Original collection state. A complete label alone does not establish a total.
    pub state: SampleState,
    pub expected_sources: Option<usize>,
    pub observed_sources: usize,
    pub expected_queues: Option<u64>,
    /// Source-reported row count before retention, unknown if inconsistent.
    pub observed_queues: Option<u64>,
    pub measured_queues: usize,
    pub observed_lag: Option<u128>,
    pub total_lag: Option<u128>,
    pub observed_inflight: Option<u128>,
    pub total_inflight: Option<u128>,
    pub reasons: BTreeSet<LagBlocker>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QueuePoint {
    pub broker_offset: Option<u64>,
    pub commit: CommitEvidence,
    pub lag: Option<u64>,
    pub inflight: Option<u64>,
}

/// Signed offset changes over the measured start-to-start interval.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct LagTrend {
    pub broker_delta: i128,
    pub commit_delta: i128,
    pub lag_delta: i128,
    pub lag_per_second: f64,
    /// Fraction of the first lag, absent for a zero baseline.
    pub change_ratio: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct QueueLagRow {
    pub first: Option<QueuePoint>,
    pub latest: Option<QueuePoint>,
    pub trend: Option<LagTrend>,
    /// Fraction of current total lag, absent for a zero or unranked total.
    pub share: Option<f64>,
    pub reasons: BTreeSet<LagBlocker>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QueueLagComparison {
    pub first: LagSummary,
    pub latest: LagSummary,
    pub interval: Option<Duration>,
    pub trend: Option<LagTrend>,
    /// Union of actual retained keys. No expansion of expected queue ranges.
    pub rows: BTreeMap<QueueKey, QueueLagRow>,
    /// All queues ordered by descending lag growth, then ascending logical key.
    pub ranking: Option<Vec<QueueKey>>,
    /// Includes both snapshot reasons and any cross-sample discontinuities.
    pub reasons: BTreeSet<LagBlocker>,
}

/// Compare two non-overlapping samples from the same process. No clock or
/// service is consulted here. Local trends may survive missing data, but
/// identity changes and rewinds invalidate every change in the window.
pub fn compare_queue_samples(first: &QueueSample, latest: &QueueSample) -> QueueLagComparison {
    align(first, latest, true)
}

/// Aligns two independently collected snapshots. All scope, coverage and
/// rewind checks apply, but no shared clock, interval or rate is assumed.
/// Inspect [QueueLagComparison::allows_deltas] before subtracting positions.
pub fn align_queue_snapshots(first: &QueueSample, latest: &QueueSample) -> QueueLagComparison {
    align(first, latest, false)
}

fn align(first: &QueueSample, latest: &QueueSample, shared_clock: bool) -> QueueLagComparison {
    let mut rows = BTreeMap::new();
    let baseline = summarize(first, &mut rows, |row| &mut row.first);
    let current = summarize(latest, &mut rows, |row| &mut row.latest);
    let mut reasons: BTreeSet<_> = baseline.reasons.union(&current.reasons).copied().collect();
    let interval = shared_clock
        .then(|| comparison_interval(first, latest, &mut reasons))
        .flatten();
    let a = &first.selection;
    let b = &latest.selection;
    if (a.cluster(), a.consumer_group(), a.topic()) != (b.cluster(), b.consumer_group(), b.topic()) {
        reasons.insert(LagBlocker::SelectionChanged);
    }
    if matches!((first.route, latest.route), (Some(a), Some(b)) if a != b) {
        reasons.insert(LagBlocker::RouteChanged);
    }
    if !first.brokers.is_empty()
        && !latest.brokers.is_empty()
        && !first
            .brokers
            .iter()
            .map(|(name, data)| (name, data.expected))
            .eq(latest.brokers.iter().map(|(name, data)| (name, data.expected)))
    {
        reasons.insert(LagBlocker::QueueLayoutChanged);
    }

    // Examine every row before computing even the first rate. The final
    // queue may be the only one that reveals a reset.
    let comparable = reasons.iter().all(LagBlocker::allows_local_trend);
    for row in rows.values_mut() {
        match (row.first, row.latest) {
            (Some(a), Some(b)) if comparable => {
                if matches!((a.broker_offset, b.broker_offset), (Some(x), Some(y)) if y < x) {
                    row.reasons.insert(LagBlocker::BrokerRewind);
                }
                if matches!((a.commit, b.commit), (CommitEvidence::Recorded(x), CommitEvidence::Recorded(y)) if y < x) {
                    row.reasons.insert(LagBlocker::CommitRewind);
                }
            }
            (None, _) | (_, None) => {
                row.reasons.insert(LagBlocker::MissingQueue);
            }
            _ => {}
        }
        reasons.extend(&row.reasons);
    }
    let mut result = QueueLagComparison {
        first: baseline,
        latest: current,
        interval,
        trend: None,
        rows,
        ranking: None,
        reasons,
    };
    if let Some(interval) = interval.filter(|_| result.reasons.iter().all(LagBlocker::allows_local_trend)) {
        result.calculate_trends(interval);
    }
    result
}

impl LagBlocker {
    /// Missing evidence elsewhere need not hide a measured pair.
    fn allows_local_trend(&self) -> bool {
        matches!(
            self,
            Self::Partial
                | Self::Truncated
                | Self::ReadFailure
                | Self::MissingSource
                | Self::MissingQueue
                | Self::Uncommitted
                | Self::UnknownOffset
                | Self::InvalidOffset
        )
    }
}

fn comparison_interval(
    first: &QueueSample,
    latest: &QueueSample,
    reasons: &mut BTreeSet<LagBlocker>,
) -> Option<Duration> {
    match latest.started_at.checked_duration_since(first.started_at) {
        Some(d) if !d.is_zero() && latest.started_at.checked_add(latest.elapsed).is_some() => {
            if d >= first.elapsed {
                return Some(d);
            }
            reasons.insert(LagBlocker::OverlappingSamples);
        }
        _ => {
            reasons.insert(LagBlocker::InvalidInterval);
        }
    }
    None
}

impl LagTrend {
    fn new(broker_delta: i128, commit_delta: i128, baseline: u128, interval: Duration) -> Self {
        // At most 10,000 pairs of u64 positions fit well inside i128. Even
        // at the shortest positive interval (1 ns) the rates fit in f64.
        let lag_delta = broker_delta - commit_delta;
        Self {
            broker_delta,
            commit_delta,
            lag_delta,
            lag_per_second: lag_delta as f64 / interval.as_secs_f64(),
            change_ratio: (baseline != 0).then(|| lag_delta as f64 / baseline as f64),
        }
    }
}

impl QueueLagComparison {
    /// True when individual fully measured pairs support signed changes.
    /// Group changes additionally require two independently verified totals.
    pub fn allows_deltas(&self) -> bool {
        self.reasons.iter().all(LagBlocker::allows_local_trend)
    }

    fn calculate_trends(&mut self, interval: Duration) {
        let mut broker_delta = 0;
        let mut commit_delta = 0;
        for row in self.rows.values_mut() {
            let (Some(a), Some(b)) = (row.first, row.latest) else {
                continue;
            };
            let (Some(start), Some(end), Some(lag), Some(_)) = (a.broker_offset, b.broker_offset, a.lag, b.lag) else {
                continue;
            };
            let (CommitEvidence::Recorded(from), CommitEvidence::Recorded(to)) = (a.commit, b.commit) else {
                continue;
            };
            let trend = LagTrend::new(
                i128::from(end) - i128::from(start),
                i128::from(to) - i128::from(from),
                u128::from(lag),
                interval,
            );
            broker_delta += trend.broker_delta;
            commit_delta += trend.commit_delta;
            row.trend = Some(trend);
        }
        let (Some(first), Some(latest)) = (self.first.total_lag, self.latest.total_lag) else {
            return;
        };
        if !self.reasons.is_empty() {
            return;
        }
        let mut ranked = Vec::with_capacity(self.rows.len());
        for (key, row) in &self.rows {
            let Some(trend) = row.trend else { return };
            ranked.push((std::cmp::Reverse(trend.lag_delta), key.clone()));
        }
        ranked.sort_unstable();
        if latest > 0 {
            for row in self.rows.values_mut() {
                row.share = row.latest.and_then(|p| p.lag).map(|lag| lag as f64 / latest as f64);
            }
        }
        self.ranking = Some(ranked.into_iter().map(|(_, key)| key).collect());
        self.trend = Some(LagTrend::new(broker_delta, commit_delta, first, interval));
    }
}

pub(super) fn summarize(
    sample: &QueueSample,
    rows: &mut BTreeMap<QueueKey, QueueLagRow>,
    side: fn(&mut QueueLagRow) -> &mut Option<QueuePoint>,
) -> LagSummary {
    let mut summary = LagSummary {
        state: sample.state,
        expected_sources: sample.expected_sources(),
        observed_sources: sample.observed_sources(),
        expected_queues: None,
        observed_queues: None,
        measured_queues: 0,
        observed_lag: None,
        total_lag: None,
        observed_inflight: None,
        total_inflight: None,
        reasons: BTreeSet::new(),
    };
    let reasons = &mut summary.reasons;
    match sample.state {
        SampleState::Complete => {}
        SampleState::Partial => {
            reasons.insert(LagBlocker::Partial);
        }
        SampleState::Empty => {
            reasons.insert(LagBlocker::Empty);
        }
        SampleState::Failed => {
            reasons.insert(LagBlocker::Failed);
        }
        SampleState::Cancelled => {
            reasons.insert(LagBlocker::Cancelled);
        }
    }
    if sample.truncated {
        reasons.insert(LagBlocker::Truncated);
    }
    if sample.route.is_none() {
        reasons.insert(LagBlocker::MissingRoute);
    }
    if sample.failure_count > 0 || !sample.failures.is_empty() {
        reasons.insert(LagBlocker::ReadFailure);
    }
    if sample.brokers.len() > MAX_CONSUMER_OBSERVATION_TARGETS || sample.queues.len() > MAX_CONSUMER_PROGRESS_ROWS {
        reasons.insert(LagBlocker::LimitExceeded);
        return summary;
    }

    // Index the retained rows first, so neither copy of a duplicate contributes.
    let mut unique = BTreeMap::new();
    let mut retained: BTreeMap<&str, usize> = BTreeMap::new();
    for row in &sample.queues {
        if row.broker_name.is_empty()
            || row.broker_name.len() > 127
            || !row
                .broker_name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._-%".contains(&byte))
        {
            reasons.insert(LagBlocker::InvalidQueue);
            continue;
        }
        unique
            .entry((row.broker_name.as_str(), row.queue_id))
            .and_modify(|value| *value = None)
            .or_insert(Some(row));
        *retained.entry(row.broker_name.as_str()).or_default() += 1;
    }
    check_coverage(sample, &retained, &mut summary);
    let mut inflight_count = 0;
    for ((name, id), evidence) in unique {
        let key = QueueKey {
            cluster: sample.selection.cluster().into(),
            consumer_group: sample.selection.consumer_group().into(),
            topic: sample.selection.topic().into(),
            broker_name: name.into(),
            queue_id: id,
        };
        let row = rows.entry(key).or_default();
        let mut record = |reason| {
            row.reasons.insert(reason);
            summary.reasons.insert(reason);
        };
        let Some(evidence) = evidence else {
            record(LagBlocker::DuplicateQueue);
            continue;
        };
        if !sample.brokers.get(name).is_some_and(|coverage| {
            matches!(coverage.source, StatsSource::Observed { .. }) && id >= 0 && (id as u32) < coverage.expected
        }) {
            record(LagBlocker::InvalidQueue);
            continue;
        }
        let lag = evidence.lag();
        if let Some(value) = lag {
            *summary.observed_lag.get_or_insert(0) += u128::from(value);
            summary.measured_queues += 1;
        } else {
            if evidence.commit == CommitEvidence::Uncommitted {
                record(LagBlocker::Uncommitted);
            }
            if invalid_offset(sample, evidence) {
                record(LagBlocker::InvalidOffset);
            } else if evidence.broker_offset.is_none() || evidence.commit == CommitEvidence::Unknown {
                record(LagBlocker::UnknownOffset);
            }
        }
        if let Some(inflight) = evidence.inflight {
            *summary.observed_inflight.get_or_insert(0) += u128::from(inflight);
            inflight_count += 1;
        }
        *side(row) = Some(QueuePoint {
            broker_offset: evidence.broker_offset,
            commit: evidence.commit,
            lag,
            inflight: evidence.inflight,
        });
    }
    if summary.reasons.is_empty() {
        summary.total_lag = summary.observed_lag;
        if inflight_count == sample.queues.len() {
            summary.total_inflight = summary.observed_inflight;
        }
    }
    summary
}

fn invalid_offset(sample: &QueueSample, row: &QueueEvidence) -> bool {
    if let (Some(maximum), CommitEvidence::Recorded(commit)) = (row.broker_offset, row.commit) {
        return commit > maximum;
    }
    // The sampler clears negative values. Only a retained, queue-specific
    // diagnostic can distinguish those values from a missing observation.
    sample.failures.iter().take(MAX_ADMIN_SOURCE_FAILURES).any(|failure| {
        failure.kind == SampleFailureKind::InvalidOffset
            && failure.broker_name.as_deref() == Some(row.broker_name.as_str())
            && failure.queue_id == Some(row.queue_id)
            && match failure.stage {
                SampleStage::Statistics => row.broker_offset.is_none() || row.commit == CommitEvidence::Unknown,
                SampleStage::Commit => row.commit == CommitEvidence::Unknown,
                SampleStage::Maximum => row.broker_offset.is_none(),
                SampleStage::Identity | SampleStage::RetryRoute | SampleStage::TopicRoute => false,
            }
    })
}

fn check_coverage(sample: &QueueSample, retained: &BTreeMap<&str, usize>, summary: &mut LagSummary) {
    let reasons = &mut summary.reasons;
    if sample.brokers.is_empty() {
        reasons.insert(LagBlocker::MissingSource);
        return;
    }
    if sample.queues.is_empty() {
        reasons.insert(LagBlocker::Empty);
    }
    if sample.queues.len() > sample.selection.max_rows() {
        reasons.insert(LagBlocker::LimitExceeded);
    }
    // Counts and failure details are independent. Neither an empty detail
    // list nor a successful-but-empty RPC establishes queue coverage.
    let stats = sample.reads_at(SampleStage::Statistics);
    let verification_attempts = sample
        .reads_at(SampleStage::Commit)
        .attempted
        .checked_add(sample.reads_at(SampleStage::Maximum).attempted);
    let discovery = [SampleStage::Identity, SampleStage::RetryRoute, SampleStage::TopicRoute];
    if discovery.into_iter().any(|stage| {
        let reads = sample.reads_at(stage);
        reads.attempted != 1 || reads.succeeded != 1
    }) || stats.attempted > sample.brokers.len()
        || stats.succeeded < summary.observed_sources
        || verification_attempts.is_none_or(|checks| checks > MAX_QUEUE_VERIFICATIONS)
        || sample.reads.values().any(|read| read.succeeded > read.attempted)
        || sample.source_skew.is_some_and(|skew| skew > sample.elapsed)
    {
        reasons.insert(LagBlocker::InvalidCoverage);
    }
    if sample.reads.values().any(|read| read.succeeded < read.attempted) {
        reasons.insert(LagBlocker::ReadFailure);
    }
    let mut expected = 0;
    let mut observed = Some(0_u64);
    for (name, broker) in &sample.brokers {
        if broker.expected == 0 || broker.expected > i32::MAX as u32 {
            reasons.insert(LagBlocker::InvalidCoverage);
        }
        expected += u64::from(broker.expected);
        let actual = retained.get(name.as_str()).copied().unwrap_or_default();
        if !matches!(broker.source, StatsSource::Observed { .. }) {
            reasons.insert(LagBlocker::MissingSource);
        }
        if broker.observed > broker.expected as usize
            || actual > broker.observed
            || (!sample.truncated && actual != broker.observed)
            || matches!(broker.source, StatsSource::Observed { elapsed } if elapsed > sample.elapsed)
            || (!matches!(broker.source, StatsSource::Observed { .. }) && broker.observed != 0)
        {
            reasons.insert(LagBlocker::InvalidCoverage);
            observed = None;
        }
        if actual < broker.expected as usize {
            reasons.insert(LagBlocker::MissingQueue);
        }
        observed = observed.and_then(|n| n.checked_add(broker.observed as u64));
    }
    summary.expected_queues = Some(expected);
    summary.observed_queues = observed;
}
