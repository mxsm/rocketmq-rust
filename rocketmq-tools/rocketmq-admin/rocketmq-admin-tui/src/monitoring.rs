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

//! The command worker owns the mutable window. Published snapshots share completed
//! rounds, so a slow terminal can skip updates without losing samples.

use std::collections::VecDeque;
use std::sync::Arc;

use rocketmq_admin_core::client_adapter::services::consumer::MonitoringResult;

use crate::progress::MonitoringProgress;

mod live;
mod trend;

pub(crate) use live::Publisher;
pub(crate) use live::Reader;
pub(crate) use live::Update;
pub(crate) use trend::Samples;
pub(crate) use trend::TrendCursor;

pub(crate) const COMMAND: &str = "consumer.start_monitoring";
const SERIES_LIMIT: usize = 64;
const WINDOW: u32 = 60;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct MonitorOptions {
    pub(crate) rounds: u32,
    pub(crate) interval_millis: u64,
    pub(crate) max_events: usize,
    pub(crate) lag: bool,
    pub(crate) running_info: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    Collecting,
    AtLimit,
    Completed { rounds: u32, truncated: bool },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Reading<T> {
    Value(T),
    Disabled,
    Missing,
    Failed,
    Truncated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Lag {
    pub(crate) total: i64,
    pub(crate) single: i64,
    pub(crate) delay_millis: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Clients {
    pub(crate) count: usize,
    pub(crate) consistent: Option<bool>,
}

/// Indices are permanent for this execution, even after a series goes quiet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Series {
    pub(crate) group: Arc<str>,
    pub(crate) topic: Arc<str>,
    pub(crate) lag: Reading<Lag>,
    pub(crate) clients: Reading<Clients>,
    pub(crate) peak: Option<i64>,
    pub(crate) delta: Option<i128>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Group {
    name: String,
    clients: Option<Clients>,
    running_failed: bool,
    lag_failed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct Round {
    number: u32,
    samples: Vec<Option<Lag>>,
    groups: Vec<Group>,
    cluster_failed: bool,
}

impl Round {
    fn sample(&self, index: usize) -> Option<Lag> {
        self.samples.get(index).copied().flatten()
    }

    // A group may report client information before any of its topics. Bound
    // that staging area too, giving the retained series priority over others.
    fn group(&mut self, name: &str, series: &[Series], limited: &mut bool) -> Option<&mut Group> {
        if let Some(index) = self.groups.iter().position(|g| g.name == name) {
            return self.groups.get_mut(index);
        }
        if self.groups.len() == SERIES_LIMIT {
            *limited = true;
            let tracked = |group: &str| series.iter().any(|s| s.group.as_ref() == group);
            if !tracked(name) {
                return None;
            }
            let unused = self.groups.iter().position(|g| !tracked(&g.name))?;
            self.groups.swap_remove(unused);
        }
        self.groups.push(Group {
            name: name.to_owned(),
            ..Group::default()
        });
        self.groups.last_mut()
    }

    fn retained_bytes(&self) -> usize {
        let bytes = size_of::<Self>()
            .saturating_add(self.samples.capacity().saturating_mul(size_of::<Option<Lag>>()))
            .saturating_add(self.groups.capacity().saturating_mul(size_of::<Group>()));
        self.groups
            .iter()
            .fold(bytes, |total, g| total.saturating_add(g.name.capacity()))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct History {
    options: MonitorOptions,
    phase: Phase,
    confirmed: u32,
    limited: bool,
    group_limit: bool,
    series: Vec<Series>,
    // Sparse and ordered by round number. A large jump never allocates the gap.
    rounds: VecDeque<Arc<Round>>,
}

impl History {
    pub(crate) fn new(options: MonitorOptions) -> Self {
        Self {
            options,
            phase: Phase::Collecting,
            confirmed: 0,
            limited: false,
            group_limit: false,
            series: Vec::new(),
            rounds: VecDeque::new(),
        }
    }

    /// Replay only Core's retained events. Core can finish additional rounds
    /// after its event cap has stopped callbacks, including EndRound.
    pub(crate) fn from_result(options: MonitorOptions, result: &MonitoringResult) -> Self {
        let mut history = Self::new(options);
        for event in &result.events {
            history.record(MonitoringProgress::from(event));
        }
        history.phase = Phase::Completed {
            rounds: result.rounds_completed,
            truncated: result.truncated,
        };
        history.round_slot(result.rounds_completed);
        history.summarize();
        history
    }

    pub(crate) fn status(&self) -> String {
        let total = self.options.rounds;
        let mut text = match self.phase {
            Phase::Collecting | Phase::AtLimit => format!("{}/{total} rounds confirmed", self.confirmed),
            Phase::Completed { rounds, .. } => format!("{rounds}/{total} rounds completed"),
        };
        match self.phase {
            Phase::AtLimit => text.push_str(" · event limit reached"),
            Phase::Completed { truncated: true, .. } => text.push_str(" · truncated"),
            _ => {}
        }
        if self.limited {
            text.push_str(" · 64-series limit");
        } else if self.group_limit {
            text.push_str(" · 64-group limit");
        }
        text
    }

    pub(crate) fn compact_status(&self) -> String {
        let (rounds, notice) = match self.phase {
            Phase::AtLimit => (self.confirmed, " full"),
            Phase::Collecting => (self.confirmed, ""),
            Phase::Completed { rounds, truncated } => (rounds, if truncated { " truncated" } else { "" }),
        };
        let limit = if self.limited || self.group_limit {
            " 64 max"
        } else {
            ""
        };
        format!("{rounds}/{}{notice}{limit}", self.options.rounds)
    }

    fn round_slot(&mut self, number: u32) -> Option<usize> {
        let newest = self.rounds.back().map_or(number, |r| r.number.max(number));
        let oldest = newest.saturating_sub(WINDOW - 1).max(1);
        if number < oldest {
            return None;
        }
        while self.rounds.front().is_some_and(|r| r.number < oldest) {
            self.rounds.pop_front();
        }
        match self.rounds.binary_search_by_key(&number, |r| r.number) {
            Ok(index) => Some(index),
            Err(index) => {
                self.rounds.insert(
                    index,
                    Arc::new(Round {
                        number,
                        ..Round::default()
                    }),
                );
                Some(index)
            }
        }
    }

    fn record(&mut self, event: MonitoringProgress<'_>) {
        use MonitoringProgress::*;
        let number = match event {
            BeginRound { round, .. }
            | UndoneMsgs { round, .. }
            | ConsumerRunningInfo { round, .. }
            | Error { round, .. }
            | EndRound { round, .. } => round,
        };
        if matches!(event, EndRound { .. }) {
            self.confirmed = self.confirmed.max(number);
        }
        let Some(index) = self.round_slot(number) else { return };
        let round = Arc::make_mut(&mut self.rounds[index]);
        match event {
            BeginRound { .. } | EndRound { .. } => {}
            UndoneMsgs {
                consumer_group,
                topic,
                undone_msgs_total,
                undone_msgs_single_mq,
                undone_msgs_delay_time_millis,
                ..
            } => {
                let slot = self
                    .series
                    .iter()
                    .position(|s| s.group.as_ref() == consumer_group && s.topic.as_ref() == topic)
                    .unwrap_or(self.series.len());
                if slot >= SERIES_LIMIT {
                    self.limited = true;
                    return;
                }
                if slot == self.series.len() {
                    self.series.push(Series {
                        group: consumer_group.into(),
                        topic: topic.into(),
                        lag: Reading::Missing,
                        clients: Reading::Missing,
                        peak: None,
                        delta: None,
                    });
                }
                if round.samples.len() <= slot {
                    round.samples.resize(slot + 1, None);
                }
                round.samples[slot] = Some(Lag {
                    total: undone_msgs_total,
                    single: undone_msgs_single_mq,
                    delay_millis: undone_msgs_delay_time_millis,
                });
            }
            ConsumerRunningInfo {
                consumer_group,
                client_count,
                subscription_consistent,
                ..
            } => {
                if let Some(group) = round.group(consumer_group, &self.series, &mut self.group_limit) {
                    group.clients = Some(Clients {
                        count: client_count,
                        consistent: subscription_consistent,
                    });
                }
            }
            Error {
                consumer_group: Some(name),
                operation,
                ..
            } => {
                if let Some(group) = round.group(name, &self.series, &mut self.group_limit) {
                    match operation {
                        "consumerRunningInfo" => group.running_failed = true,
                        "examineConsumeStats" => group.lag_failed = true,
                        _ => {
                            group.running_failed = true;
                            group.lag_failed = true;
                        }
                    }
                }
            }
            Error {
                consumer_group: None, ..
            } => round.cluster_failed = true,
        }
    }

    fn snapshot(&self) -> Self {
        let mut snapshot = self.clone();
        snapshot.summarize();
        snapshot
    }

    /// Compute once per publication, never on a draw or on individual updates.
    fn summarize(&mut self) {
        let Some(latest) = self.rounds.back() else { return };
        let previous = self
            .rounds
            .iter()
            .rev()
            .nth(1)
            .filter(|r| latest.number - r.number == 1);
        let truncated =
            matches!(self.phase, Phase::Completed { truncated: true, .. }) && latest.number > self.confirmed;
        for (index, series) in self.series.iter_mut().enumerate() {
            let group = latest.groups.iter().find(|g| g.name == series.group.as_ref());
            let lag = latest.sample(index);
            series.lag = reading(
                self.options.lag,
                lag,
                latest.cluster_failed || group.is_some_and(|g| g.lag_failed),
                truncated,
            );
            series.clients = reading(
                self.options.running_info,
                group.and_then(|g| g.clients),
                latest.cluster_failed || group.is_some_and(|g| g.running_failed),
                truncated,
            );
            series.peak = self
                .rounds
                .iter()
                .filter_map(|r| r.sample(index).map(|lag| lag.total))
                .max();
            series.delta = lag
                .zip(previous.and_then(|r| r.sample(index)))
                .map(|(now, before)| i128::from(now.total) - i128::from(before.total));
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        let mut bytes = size_of::<Self>()
            .saturating_add(self.series.capacity().saturating_mul(size_of::<Series>()))
            .saturating_add(self.rounds.capacity().saturating_mul(size_of::<Arc<Round>>()));
        for series in &self.series {
            bytes = bytes
                .saturating_add(series.group.len())
                .saturating_add(series.topic.len());
        }
        self.rounds
            .iter()
            .fold(bytes, |total, round| total.saturating_add(round.retained_bytes()))
    }
}

fn reading<T>(enabled: bool, value: Option<T>, failed: bool, truncated: bool) -> Reading<T> {
    if !enabled {
        Reading::Disabled
    } else if let Some(value) = value {
        Reading::Value(value)
    } else if failed {
        Reading::Failed
    } else if truncated {
        Reading::Truncated
    } else {
        Reading::Missing
    }
}

#[cfg(test)]
mod tests;
