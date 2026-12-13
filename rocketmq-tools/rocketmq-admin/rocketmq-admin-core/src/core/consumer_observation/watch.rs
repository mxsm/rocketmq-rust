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

//! A finite monotonic schedule and a bounded projection of adjacent comparisons.
use std::collections::BTreeMap;
use std::time::Duration;

use super::{
    compare_queue_samples, queue_lag, LagBlocker, QueueKey, QueueSample, QueueSampleRequest,
    MAX_CONSUMER_OBSERVATION_TARGETS, MAX_CONSUMER_PROGRESS_ROWS,
};
use crate::core::{AdminError, AdminResult};

/// The last slot includes one full queue sampling budget.
pub const QUEUE_SAMPLE_BUDGET: Duration = Duration::from_secs(8);

/// A two-to-sixty round plan with whole-second spacing and a ten minute ceiling.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LagWatchPlan {
    rounds: usize,
    interval: Duration,
}

impl LagWatchPlan {
    /// # Errors
    /// Rejects plans outside 2..=60 rounds, 1s..=60s spacing, or 600s total.
    pub fn try_new(rounds: usize, interval: Duration) -> AdminResult<Self> {
        let plan = Self { rounds, interval };
        if !(2..=60).contains(&rounds)
            || !(1..=60).contains(&interval.as_secs())
            || interval.subsec_nanos() != 0
            || plan.budget() > Duration::from_secs(600)
        {
            return Err(AdminError::invalid_argument("watch", "invalid observation window"));
        }
        Ok(plan)
    }

    pub fn rounds(self) -> usize {
        self.rounds
    }

    pub fn interval(self) -> Duration {
        self.interval
    }

    pub fn budget(self) -> Duration {
        self.interval * (self.rounds - 1) as u32 + QUEUE_SAMPLE_BUDGET
    }

    /// Absolute start offset of a zero-based slot. A completed plan has no next slot.
    pub fn scheduled(self, index: usize) -> Option<Duration> {
        (index < self.rounds).then(|| self.interval * index as u32)
    }

    /// Called when the previous read and its output have both finished. A slot
    /// already occupied by that work must be recorded as missing, never caught up.
    pub fn missed(self, index: usize, elapsed: Duration) -> bool {
        index > 0 && self.scheduled(index).is_some_and(|due| elapsed > due)
    }
}

/// A reason to suppress a comparison. No later reading bridges a gap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchGap {
    MissedSlot,
    MissingBaseline,
    Incomplete,
    RouteChanged,
    OffsetRewind,
    InvalidTiming,
}

/// One scalar snapshot. The delta, if present, refers only to the previous slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WatchPoint {
    pub observed_lag: Option<u128>,
    pub total_lag: Option<u128>,
    pub lag_delta: Option<i128>,
    pub gap: Option<WatchGap>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WatchTrend {
    Rising,
    Recovering,
    Steady,
    Mixed,
}

/// At most sixty scalar readings for one logical queue.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchQueue {
    pub key: QueueKey,
    pub values: Vec<Option<u64>>,
    pub lag_delta: Option<i128>,
    pub trend: Option<WatchTrend>,
    pub grew_every_interval: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatchSummary {
    pub trend: Option<WatchTrend>,
    pub lag_delta: Option<i128>,
    /// Up to three rows chosen by whole-window change after checking all queues.
    pub rows: Vec<WatchQueue>,
}

/// Retains only the previous raw sample and at most 10,000 queue histories.
/// Each slot is checked in full, even if the route changes across the window.
pub struct LagWatch {
    plan: LagWatchPlan,
    request: QueueSampleRequest,
    previous: Option<QueueSample>,
    points: Vec<WatchPoint>,
    series: BTreeMap<QueueKey, Vec<Option<u64>>>,
}

impl LagWatch {
    pub fn new(plan: LagWatchPlan, request: QueueSampleRequest) -> Self {
        Self {
            plan,
            request,
            previous: None,
            points: Vec::with_capacity(plan.rounds),
            series: BTreeMap::new(),
        }
    }

    /// Appends the next slot. Supply `None` for missed work. Unknown values are
    /// kept separate from measured zeroes, including in the first snapshot.
    ///
    /// # Errors
    /// Rejects excess slots, a changed logical selection or an oversized sample.
    pub fn push(&mut self, sample: Option<QueueSample>) -> AdminResult<WatchPoint> {
        if self.points.len() >= self.plan.rounds {
            return Err(AdminError::invalid_argument("rounds", "observation window is full"));
        }
        let point = if let Some(sample) = &sample {
            self.observe(sample)?
        } else {
            for values in self.series.values_mut() {
                values.push(None);
            }
            WatchPoint {
                observed_lag: None,
                total_lag: None,
                lag_delta: None,
                gap: Some(WatchGap::MissedSlot),
            }
        };
        self.points.push(point);
        self.previous = sample;
        Ok(point)
    }

    fn observe(&mut self, sample: &QueueSample) -> AdminResult<WatchPoint> {
        if sample.selection != self.request
            || sample.queues.len() > MAX_CONSUMER_PROGRESS_ROWS
            || sample.brokers.len() > MAX_CONSUMER_OBSERVATION_TARGETS
        {
            return Err(AdminError::invalid_argument("sample", "sample exceeds the watch scope"));
        }
        let (mut rows, latest, lag_delta, gap) = if let Some(previous) = &self.previous {
            let pair = compare_queue_samples(previous, sample);
            let gap = if pair.trend.is_some() {
                None
            } else if pair.reasons.contains(&LagBlocker::CommitRewind)
                || pair.reasons.contains(&LagBlocker::BrokerRewind)
            {
                Some(WatchGap::OffsetRewind)
            } else if pair.reasons.contains(&LagBlocker::RouteChanged)
                || pair.reasons.contains(&LagBlocker::QueueLayoutChanged)
            {
                Some(WatchGap::RouteChanged)
            } else if pair.interval.is_none() {
                Some(WatchGap::InvalidTiming)
            } else {
                Some(WatchGap::Incomplete)
            };
            (pair.rows, pair.latest, pair.trend.map(|t| t.lag_delta), gap)
        } else {
            let mut rows = BTreeMap::new();
            let latest = queue_lag::summarize(sample, &mut rows, |row| &mut row.latest);
            let gap = if latest.total_lag.is_none() {
                Some(WatchGap::Incomplete)
            } else {
                (!self.points.is_empty()).then_some(WatchGap::MissingBaseline)
            };
            (rows, latest, None, gap)
        };
        for (key, values) in &mut self.series {
            values.push(rows.remove(key).and_then(|row| row.latest).and_then(|q| q.lag));
        }
        // A later response may fill a hole in the initial route. Keep the
        // earlier slots unknown and cap retained keys across route changes.
        for (key, row) in rows {
            if self.series.len() == MAX_CONSUMER_PROGRESS_ROWS {
                break;
            }
            if let Some(point) = row.latest {
                let mut values = vec![None; self.points.len()];
                values.push(point.lag);
                self.series.insert(key, values);
            }
        }
        Ok(WatchPoint {
            observed_lag: latest.observed_lag,
            total_lag: latest.total_lag,
            lag_delta,
            gap,
        })
    }

    /// Only a complete comparable window can establish a trend or a sustained rise.
    pub fn summary(&self) -> WatchSummary {
        let comparable = self.points.len() == self.plan.rounds && self.points.iter().all(|point| point.gap.is_none());
        let totals: Vec<_> = self.points.iter().map(|point| point.total_lag).collect();
        let (trend, lag_delta, _) = describe(&totals, comparable);
        let mut rows: Vec<_> = self
            .series
            .iter()
            .map(|(key, values)| {
                let (trend, delta, grew) = describe(values, comparable);
                (key, values, trend, delta, grew)
            })
            .collect();
        // Stable order by logical key on ties. A large intermediate change
        // can be important even when the first and last values are equal.
        rows.sort_by_key(|(_, values, _, delta, _)| {
            std::cmp::Reverse((delta.map(i128::unsigned_abs), values.iter().flatten().max().copied()))
        });
        let rows = rows
            .into_iter()
            .take(3)
            .filter(|(_, values, _, _, _)| values.iter().flatten().any(|n| *n > 0))
            .map(|(key, values, trend, lag_delta, grew_every_interval)| WatchQueue {
                key: key.clone(),
                values: values.clone(),
                lag_delta,
                trend,
                grew_every_interval,
            })
            .collect();
        WatchSummary { trend, lag_delta, rows }
    }
}

fn describe<N: Copy + Into<u128>>(values: &[Option<N>], comparable: bool) -> (Option<WatchTrend>, Option<i128>, bool) {
    if !comparable || values.len() < 2 || values.iter().any(Option::is_none) {
        return (None, None, false);
    }
    let mut up = 0;
    let mut down = 0;
    for pair in values.windows(2) {
        match pair[0].map(Into::into).cmp(&pair[1].map(Into::into)) {
            std::cmp::Ordering::Less => up += 1,
            std::cmp::Ordering::Greater => down += 1,
            std::cmp::Ordering::Equal => {}
        }
    }
    let trend = match (up > 0, down > 0) {
        (false, false) => WatchTrend::Steady,
        (true, false) => WatchTrend::Rising,
        (false, true) => WatchTrend::Recovering,
        (true, true) => WatchTrend::Mixed,
    };
    // The sampler's 10,000 u64 positions fit in i128 even at their maximum.
    let position = |value: Option<N>| value.map(|n| n.into() as i128);
    let delta = position(values[0])
        .zip(position(values[values.len() - 1]))
        .map(|(a, b)| b - a);
    (Some(trend), delta, up == values.len() - 1)
}
