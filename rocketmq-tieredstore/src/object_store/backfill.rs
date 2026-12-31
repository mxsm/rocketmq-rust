// Copyright 2023 The RocketMQ Rust Authors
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

//! A queue owns its history and live suffix. Both are published through one
//! fenced CURRENT. A backfill never writes above the confirmed lower bound.

#[cfg(test)]
mod tests;

use std::collections::BTreeMap;
use std::ops::Range;

use super::mirror::{MirrorError, RemoteProgress, COPY_WINDOW};
use super::DataScope;
use crate::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueRange, LocalQueueSource};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub enum Backfill {
    None,
    JavaRecent,
    #[default]
    LocalRetained,
    FromTimestamp {
        timestamp_ms: i64,
    },
    FromOffset {
        #[serde(deserialize_with = "deserialize_offsets")]
        offsets: BTreeMap<String, BTreeMap<i32, u64>>,
    },
}

// The internally tagged enum buffers the map before decoding its variant.
// JSON and TOML queue keys reach this point as strings, even for numeric IDs.
fn deserialize_offsets<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<String, BTreeMap<i32, u64>>, D::Error> {
    let input = BTreeMap::<String, BTreeMap<String, u64>>::deserialize(deserializer)?;
    let mut offsets = BTreeMap::new();
    for (topic, entries) in input {
        let mut queues = BTreeMap::new();
        for (key, offset) in entries {
            // Reject aliases such as "01" and "+1" instead of silently merging queues.
            let id = key
                .parse::<i32>()
                .ok()
                .filter(|id| *id >= 0 && id.to_string() == key)
                .ok_or_else(|| serde::de::Error::custom("expected a nonnegative decimal queue ID"))?;
            queues.insert(id, offset);
        }
        offsets.insert(topic, queues);
    }
    Ok(offsets)
}

/// Frozen at activation. A moving minimum must never turn loss into coverage.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CoverageTarget {
    /// Intentionally expired prefix. The original request remains frozen.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retention_floor: Option<u64>,
    pub requested: u64,
    pub barrier: u64,
    pub can_complete: bool,
}

impl Backfill {
    /// # Errors
    /// Rejects an ambiguous request, an invalid local range or a future offset.
    pub fn plan(
        &self,
        source: &dyn LocalQueueSource,
        topic: &str,
        id: i32,
        range: LocalQueueRange,
        now: u64,
    ) -> Result<CoverageTarget, MirrorError> {
        let bad = MirrorError::InvalidConfiguration;
        if range.min_offset < 0 || range.max_offset < range.min_offset {
            return Err(MirrorError::Gap);
        }
        let low = range.min_offset as u64;
        let barrier = stable_end(source, topic, id, range)?;
        let time = |ms| {
            source
                .offset_by_time(topic, id, ms)
                .clamp(range.min_offset, barrier as i64) as u64
        };
        let (requested, can_complete) = match self {
            Self::None => (barrier, false),
            Self::JavaRecent => (
                time(i64::try_from(now.saturating_sub(120_000)).map_err(|_| bad)?),
                false,
            ),
            Self::LocalRetained => (low, true),
            Self::FromTimestamp { timestamp_ms } => {
                if *timestamp_ms < 0 {
                    return Err(bad);
                }
                let offset = time(*timestamp_ms);
                // At the retention boundary the earlier timestamp range is unknown.
                (offset, offset > low || low == 0)
            }
            Self::FromOffset { offsets } => (*offsets.get(topic).and_then(|t| t.get(&id)).ok_or(bad)?, true),
        };
        if requested > range.max_offset as u64 {
            return Err(bad);
        }
        if requested > barrier {
            return Err(MirrorError::Unavailable);
        }
        Ok(CoverageTarget {
            retention_floor: None,
            requested,
            barrier,
            can_complete,
        })
    }
}

fn unit_at(source: &dyn LocalQueueSource, topic: &str, id: i32, offset: i64) -> Result<LocalCqUnit, MirrorError> {
    let units = source
        .read_units(topic, id, offset, 1)
        .map_err(|_| MirrorError::InvalidSource)?;
    match units.as_slice() {
        [u] if u.queue_offset == offset && u.size > 0 && u.commit_log_offset >= 0 => Ok(*u),
        _ => Err(MirrorError::Gap),
    }
}

fn end_of(unit: LocalCqUnit) -> Result<i64, MirrorError> {
    unit.commit_log_offset
        .checked_add(i64::from(unit.size))
        .ok_or(MirrorError::InvalidSource)
}

/// Freeze one durable WAL boundary. CQ offsets follow ascending physical order.
/// Probe the last unit first so the common fully durable case needs one lookup.
fn stable_end(source: &dyn LocalQueueSource, topic: &str, id: i32, range: LocalQueueRange) -> Result<u64, MirrorError> {
    let limit = source.upload_limit();
    let mut low = range.min_offset;
    let mut high = range.max_offset;
    if low == high || limit == i64::MAX || end_of(unit_at(source, topic, id, high - 1)?)? <= limit {
        return Ok(high as u64);
    }
    high -= 1;
    while low < high {
        let mid = low + (high - low) / 2;
        if end_of(unit_at(source, topic, id, mid)?)? <= limit {
            low = mid + 1;
        } else {
            high = mid;
        }
    }
    Ok(low as u64)
}

/// Anchor a new empty CL at the last stable physical end. This leaves enough
/// space below it for packed historical records from an interleaved local log.
pub(crate) fn anchor(
    source: &dyn LocalQueueSource,
    topic: &str,
    id: i32,
    range: LocalQueueRange,
    barrier: u64,
) -> Result<u64, MirrorError> {
    if barrier > range.min_offset as u64 {
        let end = end_of(unit_at(source, topic, id, barrier as i64 - 1)?)?;
        if end > source.upload_limit() {
            return Err(MirrorError::Unavailable);
        }
        Ok(end as u64)
    } else if range.max_offset > range.min_offset {
        Ok(unit_at(source, topic, id, range.min_offset)?.commit_log_offset as u64)
    } else {
        Ok(0)
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct QueueCoverage {
    pub topic: String,
    pub queue_id: i32,
    pub class: &'static str,
    pub published: Range<u64>,
    pub local_end: u64,
    pub target: CoverageTarget,
    pub gap: Option<Range<u64>>,
    pub caught_up: bool,
}

impl QueueCoverage {
    pub(crate) fn from_source(
        topic: &str,
        id: i32,
        class: &'static str,
        p: RemoteProgress,
        range: LocalQueueRange,
    ) -> Option<Self> {
        let target = p.target?;
        let min = u64::try_from(range.min_offset).ok()?;
        let local_end = u64::try_from(range.max_offset).ok()?;
        let missing = min.min(p.first);
        let gap = if missing > target.requested {
            Some(target.requested..missing)
        } else if p.next < min {
            Some(p.next..min)
        } else {
            None
        };
        Some(Self {
            topic: topic.to_owned(),
            queue_id: id,
            class,
            published: p.first..p.next,
            local_end,
            target,
            gap,
            caught_up: p.error.is_none()
                && p.first <= target.requested
                && p.next >= target.barrier
                && p.next == local_end
                && min <= local_end,
        })
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct CoverageReport {
    pub queues: Vec<QueueCoverage>,
    pub missing: usize,
    pub scope: DataScope,
}

impl CoverageReport {
    pub fn status(&self) -> &'static str {
        if self.scope != DataScope::AllMessages {
            return "SELECTED_MESSAGES";
        }
        if self.missing == 0
            && !self.queues.is_empty()
            && self
                .queues
                .iter()
                .all(|q| q.caught_up && q.gap.is_none() && q.target.can_complete)
        {
            "ALL_MESSAGES_COMPLETE"
        } else {
            "ALL_MESSAGES_PARTIAL"
        }
    }
}

/// Count encoded record bytes independently in the two traffic classes.
/// Idle credit is bounded. A larger waiting record raises its own class's cap.
#[derive(Default)]
struct Credit {
    available: usize,
    waiting: usize,
    cap: usize,
}

impl Credit {
    fn add(&mut self, bytes: usize, cap: usize) {
        self.cap = cap;
        self.available = self.available.saturating_add(bytes).min(cap.max(self.waiting));
    }

    fn take(&mut self, bytes: usize) -> bool {
        if bytes > self.available {
            if bytes > self.cap {
                self.waiting = self.waiting.max(bytes);
            }
            return false;
        }
        // Keep accruing credit while a record larger than the burst limit waits.
        if self.waiting > self.available {
            return false;
        }
        self.waiting = 0;
        self.available -= bytes;
        true
    }
}

#[derive(Default)]
pub(crate) struct ByteBudget {
    live: Credit,
    history: Credit,
    first: Option<usize>,
    /// Live credit left for the current lane, and whether it copied anything.
    turn: usize,
    started: bool,
}

impl ByteBudget {
    /// A sweep visits every queue exactly once. Rotate the first slot so a
    /// perpetually busy lane cannot take every round's credits ahead of others.
    pub(crate) fn lane(&mut self, slot: usize, count: usize, bytes: usize) -> Result<usize, MirrorError> {
        if slot >= count {
            return Err(MirrorError::InvalidConfiguration);
        }
        if slot == 0 || self.first.is_none() {
            self.replenish(bytes);
            self.first = Some(self.first.map_or(0, |n| (n + 1) % count));
        }
        // One lane with a long backlog must not use up the credit of the lanes
        // behind it. What it leaves adds up to the full rate over the rounds.
        self.turn = if count == 1 {
            usize::MAX
        } else {
            self.live.available / 2
        };
        self.started = false;
        Ok((self.first.unwrap_or_default() + slot) % count)
    }

    pub(crate) fn replenish(&mut self, bytes: usize) {
        let history = bytes / 10 * 3;
        self.live.add(bytes - history, bytes.saturating_mul(2));
        self.history.add(history, bytes);
    }
    pub(crate) fn live(&mut self, bytes: usize) -> bool {
        // A single record can be larger than the share of its lane.
        if (self.started && bytes > self.turn) || !self.live.take(bytes) {
            return false;
        }
        self.turn = self.turn.saturating_sub(bytes);
        self.started = true;
        true
    }
    pub(crate) fn history(&mut self, bytes: usize) -> bool {
        self.history.take(bytes)
    }
}

/// Select a physically ordered suffix immediately below the published minimum.
pub(crate) fn previous_batch(
    source: &dyn LocalQueueSource,
    topic: &str,
    id: i32,
    range: Range<u64>,
    budget: &mut ByteBudget,
) -> Result<Vec<LocalMessage>, MirrorError> {
    let from = range.end.saturating_sub(COPY_WINDOW as u64).max(range.start);
    let mut cursor = from;
    let mut units = Vec::new();
    while cursor < range.end {
        let part = source
            .read_units(topic, id, cursor as i64, (range.end - cursor) as usize)
            .map_err(|_| MirrorError::InvalidSource)?;
        if part.is_empty() {
            return Err(MirrorError::Gap);
        }
        for u in part {
            if u.queue_offset != cursor as i64 || u.commit_log_offset < 0 || u.size <= 0 || cursor >= range.end {
                return Err(MirrorError::Gap);
            }
            units.push(u);
            cursor += 1;
        }
    }
    let mut messages = Vec::new();
    for u in units.iter().rev() {
        let end = u
            .commit_log_offset
            .checked_add(i64::from(u.size))
            .ok_or(MirrorError::InvalidSource)?;
        if end > source.upload_limit() || !budget.history(u.size as usize) {
            break;
        }
        let m = source
            .read_message(u)
            .map_err(|_| MirrorError::InvalidSource)?
            .ok_or(MirrorError::Gap)?;
        if m.unit != *u || m.bytes.len() != u.size as usize {
            return Err(MirrorError::InvalidSource);
        }
        messages.push(m);
    }
    messages.reverse();
    Ok(messages)
}
