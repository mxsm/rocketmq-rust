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

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use tokio::sync::Notify;

use super::{QueueState, QueueSummary};
use crate::dispatcher::TieredTopicFilter;

pub(super) struct Watermark {
    pub topic: String,
    pub queue_id: i32,
    shard: usize,
    pub high: AtomicI64,
    // Only a history change or the queue worker holds this, never across I/O.
    pub review: Mutex<i64>,
    pub dirty: AtomicBool,
    pub state: RwLock<QueueState>,
}

#[derive(Default)]
pub(super) struct Shard {
    pub incoming: Mutex<Vec<Arc<Watermark>>>,
    pub wake: Notify,
}

/// The registry only shares signals with workers. A worker owns all mutable
/// group commit state for its shard and never performs I/O under a map guard.
pub struct QueueWatermarks {
    topics: DashMap<String, DashMap<i32, Arc<Watermark>>>,
    filter: TieredTopicFilter,
    metrics: Arc<TieredStoreMetrics>,
    // A saturated worker may never dequeue a new signal before shutdown.
    // The checkpoint owner consumes this list independently of the shards.
    pub(super) new_queues: Mutex<Vec<Arc<Watermark>>>,
    pub(super) shards: Vec<Shard>,
}

impl QueueWatermarks {
    pub(super) fn new(filter: TieredTopicFilter, workers: usize, metrics: Arc<TieredStoreMetrics>) -> Self {
        Self {
            topics: DashMap::new(),
            new_queues: Mutex::default(),
            filter,
            metrics,
            shards: (0..workers).map(|_| Shard::default()).collect(),
        }
    }

    pub(super) fn shard(&self, topic: &str, queue_id: i32) -> usize {
        let mut hash = DefaultHasher::new();
        (topic, queue_id).hash(&mut hash);
        hash.finish() as usize % self.shards.len()
    }

    pub(super) fn known(&self, topic: &str, queue_id: i32) -> Option<Arc<Watermark>> {
        self.topics
            .get(topic)?
            .get(&queue_id)
            .map(|entry| Arc::clone(entry.value()))
    }

    /// The hot path borrows the topic and only updates atomics and a Notify permit.
    pub fn notify(&self, topic: &str, queue_id: i32, max_offset_exclusive: i64) {
        if queue_id < 0 || max_offset_exclusive < 0 {
            return;
        }
        let signal = match self.known(topic, queue_id) {
            Some(existing) => existing,
            None => {
                if self.filter.should_skip(topic) {
                    return;
                }
                let queues = self.topics.entry(topic.to_owned()).or_default();
                let entry = queues.entry(queue_id).or_insert_with(|| {
                    let shard = self.shard(topic, queue_id);
                    let signal = Arc::new(Watermark {
                        shard,
                        topic: topic.to_owned(),
                        queue_id,
                        high: AtomicI64::new(0),
                        review: Mutex::new(super::lineage::IDLE),
                        dirty: AtomicBool::new(false),
                        state: RwLock::default(),
                    });
                    self.new_queues.lock().push(signal.clone());
                    self.shards[shard].incoming.lock().push(signal.clone());
                    signal
                });
                entry.value().clone()
            }
        };
        self.metrics.record_dispatch_request();
        signal.high.fetch_max(max_offset_exclusive, Ordering::Release);
        self.wake(&signal);
    }

    pub(super) fn wake(&self, signal: &Watermark) {
        if !signal.dirty.swap(true, Ordering::AcqRel) {
            self.shards[signal.shard].wake.notify_one();
        }
    }

    pub(crate) fn queues(&self) -> Vec<(String, i32)> {
        self.topics
            .iter()
            .flat_map(|topic| {
                topic
                    .value()
                    .iter()
                    .map(|q| (q.topic.clone(), q.queue_id))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub(crate) fn pending(&self, topic: &str, id: i32, end: i64) -> bool {
        self.known(topic, id).is_some_and(|signal| {
            *signal.review.lock() != super::lineage::IDLE
                || signal.high.load(Ordering::Acquire) > end
                || matches!(
                    *signal.state.read(),
                    QueueState::Backoff { .. } | QueueState::Blocked { .. }
                )
        })
    }

    pub fn state(&self, topic: &str, queue_id: i32) -> Option<QueueState> {
        self.known(topic, queue_id).map(|q| *q.state.read())
    }

    pub fn summary(&self) -> QueueSummary {
        let mut result = QueueSummary::default();
        for queues in &self.topics {
            for entry in queues.value() {
                result.observe(*entry.state.read());
            }
        }
        result
    }
}
