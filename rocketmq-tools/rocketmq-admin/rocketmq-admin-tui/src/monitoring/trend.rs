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

//! Read-only projections of the bounded per-command window.

use super::History;
use super::Phase;
use super::Reading;
use super::Series;
use super::WINDOW;
use crate::text::escape_line;

/// Summary rows are independent of the raw event table, including scroll position.
#[derive(Default, Debug)]
pub(crate) struct TrendCursor {
    pub(crate) selected: usize,
    pub(crate) top: usize,
    pub(crate) table_only: bool,
}

impl TrendCursor {
    /// Indexes never move within a live run. On terminal replay match the raw
    /// identity, even if the final snapshot omits or reorders a series.
    pub(crate) fn reconcile(&mut self, live: &History, finished: &History) {
        self.selected = live
            .series
            .get(self.selected)
            .and_then(|selected| {
                finished
                    .series
                    .iter()
                    .position(|s| s.group == selected.group && s.topic == selected.topic)
            })
            .unwrap_or_default();
    }
}

pub(crate) struct Samples {
    pub(crate) first: u32,
    values: [Option<i64>; WINDOW as usize],
    len: usize,
}

impl Samples {
    pub(crate) fn values(&self) -> &[Option<i64>] {
        &self.values[..self.len]
    }
}

impl History {
    pub(crate) fn series(&self) -> &[Series] {
        if self.options.lag {
            &self.series
        } else {
            &[]
        }
    }

    pub(crate) fn progress(&self) -> (u32, u32) {
        let completed = match self.phase {
            Phase::Completed { rounds, .. } => rounds,
            Phase::Collecting | Phase::AtLimit => self.confirmed,
        };
        (completed, self.options.rounds)
    }

    pub(crate) fn interval_millis(&self) -> u64 {
        self.options.interval_millis
    }

    /// Keep elapsed rounds as holes. An event cap may leave a very large gap
    /// between the last sample and the final completed round.
    pub(crate) fn samples(&self, index: usize) -> Samples {
        let last = self.rounds.back().map_or(0, |r| r.number);
        let first = last.saturating_sub(WINDOW - 1).max(1);
        let mut values = [None; WINDOW as usize];
        for round in &self.rounds {
            values[(round.number - first) as usize] = round.sample(index).map(|l| l.total);
        }
        Samples {
            first,
            values,
            len: last.min(WINDOW) as usize,
        }
    }

    pub(crate) fn fields(&self, index: usize) -> Option<Vec<(String, String)>> {
        let s = self.series().get(index)?;
        Some(vec![
            ("Group".into(), escape_line(&s.group).into_owned()),
            ("Topic".into(), escape_line(&s.topic).into_owned()),
            ("Round".into(), self.rounds.back()?.number.to_string()),
            ("Progress".into(), self.status()),
            ("Pending".into(), s.lag.text(|l| l.total.to_string())),
            ("Change".into(), s.change()),
            ("Peak".into(), s.peak.map_or_else(|| "—".into(), |p| p.to_string())),
            ("Max / queue".into(), s.lag.text(|l| l.single.to_string())),
            ("Clients".into(), s.clients.text(|c| c.count.to_string())),
            ("Subscription".into(), s.subscription()),
            (
                "Delay (ms)".into(),
                s.lag
                    .text(|l| l.delay_millis.map_or_else(|| "not sampled".into(), |n| n.to_string())),
            ),
        ])
    }
}

impl<T> Reading<T> {
    pub(crate) fn text(self, show: impl FnOnce(T) -> String) -> String {
        match self {
            Self::Value(value) => show(value),
            Self::Disabled => "off".into(),
            Self::Missing => "—".into(),
            Self::Failed => "error".into(),
            Self::Truncated => "truncated".into(),
        }
    }
}

impl Series {
    pub(crate) fn subscription(&self) -> String {
        self.clients.text(|c| match c.consistent {
            Some(true) => "✓ OK".into(),
            Some(false) => "mismatch".into(),
            None => "unknown".into(),
        })
    }

    pub(crate) fn change(&self) -> String {
        match self.delta {
            Some(delta) if delta < 0 => format!("−{}", delta.unsigned_abs()),
            Some(delta) if delta > 0 => format!("+{delta}"),
            Some(_) => "0".into(),
            None => "—".into(),
        }
    }
}
