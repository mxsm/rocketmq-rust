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

//! The queues that appends resolved, kept per topic so that the next append to one of them takes a
//! single lookup.
//!
//! An entry is usable while its offset slot is live. Removing a queue retires its slot before the
//! removal returns, so a lookup that starts afterwards never returns the removed queue's entry.

use std::sync::Arc;
use std::sync::OnceLock;

use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_store_local::stats::StoreStatsState;
use rocketmq_store_local::stats::TopicPutCounters;

use super::queue_offset_operator::QueueOffsetSlot;
use super::queue_offset_operator::QueueOffsetTable;

/// Queue IDs at and above this are resolved for every append. The bound keeps a stray ID from
/// allocating a large table; topics with this many queues do not occur in practice.
const MAX_CACHED_QUEUES: usize = 4096;

/// What an append needs of its queue, resolved once and shared by all appends to it.
pub(super) struct ResolvedQueue {
    pub(super) table: QueueOffsetTable,
    pub(super) topic: CheetahString,
    pub(super) queue_id: i32,
    pub(super) slot: Arc<QueueOffsetSlot>,
    put_counters: OnceLock<Arc<TopicPutCounters>>,
}

impl ResolvedQueue {
    pub(super) fn new(
        table: QueueOffsetTable,
        topic: CheetahString,
        queue_id: i32,
        slot: Arc<QueueOffsetSlot>,
    ) -> Self {
        Self {
            table,
            topic,
            queue_id,
            slot,
            put_counters: OnceLock::new(),
        }
    }

    /// Returns the topic's put counters, which `stats` registers on the queue's first append.
    #[inline]
    pub(super) fn put_counters(&self, stats: &StoreStatsState) -> &TopicPutCounters {
        self.put_counters
            .get_or_init(|| stats.topic_put_counters(self.topic.as_str()))
    }
}

/// Resolved queues by topic and queue ID.
#[derive(Default)]
pub(super) struct AppendHandleCache {
    topics: DashMap<CheetahString, Vec<Option<Arc<ResolvedQueue>>>>,
}

impl AppendHandleCache {
    /// Returns the entry of `topic`'s queue `queue_id` unless the queue was removed since.
    #[inline]
    pub(super) fn get(&self, topic: &CheetahString, queue_id: i32) -> Option<Arc<ResolvedQueue>> {
        let index = usize::try_from(queue_id).ok()?;
        let queues = self.topics.get(topic)?;
        let queue = queues.get(index)?.as_ref()?;
        (!queue.slot.is_retired()).then(|| Arc::clone(queue))
    }

    /// Keeps `queue` for later appends.
    pub(super) fn insert(&self, queue: Arc<ResolvedQueue>) {
        let Some(index) = usize::try_from(queue.queue_id)
            .ok()
            .filter(|index| *index < MAX_CACHED_QUEUES)
        else {
            return;
        };
        let mut queues = self.topics.entry(queue.topic.clone()).or_default();
        if queues.len() <= index {
            queues.resize(index + 1, None);
        }
        queues[index] = Some(queue);
    }

    /// Drops the entry of a removed queue, and the topic's table with its last entry.
    pub(super) fn remove(&self, topic: &CheetahString, queue_id: i32) {
        let Ok(index) = usize::try_from(queue_id) else {
            return;
        };
        if let Some(mut queues) = self.topics.get_mut(topic) {
            if let Some(queue) = queues.get_mut(index) {
                *queue = None;
            }
        }
        self.topics
            .remove_if(topic, |_, queues| queues.iter().all(Option::is_none));
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.topics.is_empty()
    }
}
