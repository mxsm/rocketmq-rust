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

use std::collections::VecDeque;
use std::time::Instant;

use parking_lot::Mutex;
use rocketmq_protocol::protocol::body::store_progress::{StoreProgressPoint, StoreProgressWindow};
use uuid::Uuid;

use super::LocalFileMessageStore;

const SAMPLE_SPACING: u64 = 5_000;
const MIN_WINDOW: u64 = 30_000;
const MAX_WINDOW: u64 = 300_000;

struct History {
    generation: Uuid,
    birth: Instant,
    resets: usize,
    points: VecDeque<StoreProgressPoint>,
    last_read: Option<StoreProgressPoint>,
}

pub(super) struct StoreProgress(Mutex<History>);

impl Default for StoreProgress {
    fn default() -> Self {
        Self(Mutex::new(History {
            generation: Uuid::new_v4(),
            birth: Instant::now(),
            resets: 0,
            points: VecDeque::new(),
            last_read: None,
        }))
    }
}

pub(super) struct Reset<'a>(&'a StoreProgress);

impl Drop for Reset<'_> {
    fn drop(&mut self) {
        let mut history = self.0 .0.lock();
        history.resets -= 1;
    }
}

impl StoreProgress {
    /// The fence spans HA cutback, truncation and explicit offset reset. It
    /// holds no mutex across I/O and concurrent resets cannot enable sampling.
    pub(super) fn reset(&self) -> Reset<'_> {
        let mut state = self.0.lock();
        state.resets += 1;
        state.generation = Uuid::new_v4();
        state.points.clear();
        state.last_read = None;
        state.birth = Instant::now();
        Reset(self)
    }

    pub(super) fn sample(&self, store: &LocalFileMessageStore) -> Option<StoreProgressWindow> {
        let mut history = self.0.lock();
        if history.resets != 0 {
            return None;
        }
        let monotonic_millis = u64::try_from(history.birth.elapsed().as_millis()).ok()?;
        // Read completed work first and the write frontier last to avoid
        // negative backlog due to concurrently advancing the pipeline.
        let dispatched_bytes = u64::try_from(store.dispatcher.published_dispatch_offset()).ok();
        let dispatch_eligible_bytes = u64::try_from(store.commit_log.get_confirm_offset()).ok();
        let flushed_bytes = u64::try_from(store.commit_log.get_flushed_where()).ok();
        let written_bytes = u64::try_from(store.commit_log.get_max_offset()).ok()?;
        #[cfg(feature = "tieredstore")]
        let tiered = store
            .tiered_store
            .as_ref()
            .map(|tiered| tiered.wal_point(store.commit_log.get_min_offset(), written_bytes));
        #[cfg(not(feature = "tieredstore"))]
        let tiered = None;
        let point = StoreProgressPoint {
            source_generation: String::new(),
            observed_at_millis: rocketmq_runtime::common::time_utils::current_millis(),
            monotonic_millis,
            written_bytes,
            flushed_bytes,
            dispatched_bytes,
            dispatch_eligible_bytes,
            tiered,
        };
        Some(history.record(point))
    }
}

impl History {
    fn record(&mut self, mut point: StoreProgressPoint) -> StoreProgressWindow {
        // Retain at most 61 reads per incarnation without allocating per append.
        self.points
            .retain(|p| point.monotonic_millis.saturating_sub(p.monotonic_millis) <= MAX_WINDOW);
        if self.last_read.as_ref().is_some_and(|p| {
            point.written_bytes < p.written_bytes
                || point.flushed_bytes.zip(p.flushed_bytes).is_some_and(|(a, b)| a < b)
                || point
                    .dispatched_bytes
                    .zip(p.dispatched_bytes)
                    .is_some_and(|(a, b)| a < b)
                || point
                    .dispatch_eligible_bytes
                    .zip(p.dispatch_eligible_bytes)
                    .is_some_and(|(a, b)| a < b)
                || point.observed_at_millis < p.observed_at_millis
        }) {
            self.generation = Uuid::new_v4();
            self.points.clear();
        }
        point.source_generation = self.generation.to_string();
        self.last_read = Some(point.clone());
        let previous = self
            .points
            .iter()
            .rev()
            .find(|p| point.monotonic_millis - p.monotonic_millis >= MIN_WINDOW)
            .cloned();
        if self
            .points
            .back()
            .is_none_or(|p| point.monotonic_millis - p.monotonic_millis >= SAMPLE_SPACING)
        {
            self.points.push_back(point.clone());
        }
        StoreProgressWindow {
            source_generation: self.generation.to_string(),
            previous,
            current: point,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample(at: u64, write: u64, flush: u64) -> StoreProgressPoint {
        StoreProgressPoint {
            source_generation: String::new(),
            observed_at_millis: 1_800_000_000_000 + at,
            monotonic_millis: at,
            written_bytes: write,
            flushed_bytes: Some(flush),
            dispatch_eligible_bytes: Some(write),
            dispatched_bytes: Some(flush),
            tiered: None,
        }
    }

    #[test]
    fn progress_history_separates_resets_warmup_and_expiry() {
        let recorder = StoreProgress::default();
        let mut history = recorder.0.lock();
        let first = history.record(sample(0, 100, 80));
        assert!(first.previous.is_none());
        for at in 1..30_000 {
            let _ = history.record(sample(at, 110, 80));
        }
        let pair = history.record(sample(30_000, 120, 80));
        assert_eq!(pair.previous.unwrap().written_bytes, 100);
        assert_eq!(history.points.len(), 7);
        let burst = history.record(sample(30_001, 200, 100));
        let regression = history.record(sample(30_002, 180, 99));
        assert_ne!(burst.source_generation, regression.source_generation);
        assert!(regression.previous.is_none());
        let rewind = history.record(sample(31_000, 50, 40));
        assert_ne!(rewind.source_generation, first.source_generation);
        assert!(rewind.previous.is_none());
        assert!(history.record(sample(400_000, 52, 45)).previous.is_none());
        drop(history);
        let a = recorder.reset();
        let b = recorder.reset();
        drop(a);
        assert_eq!(recorder.0.lock().resets, 1);
        drop(b);
        assert!(recorder.0.lock().points.is_empty());
    }
}
