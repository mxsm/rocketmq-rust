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
use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::{Mutex, RwLock};
use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use tokio::sync::Notify;

use super::{QueueState, QueueSummary};
use crate::dispatcher::TieredTopicFilter;

pub(super) struct Watermark {
    pub topic: String,
    pub queue_id: i32,
    shard: usize,
    /// Position in the shard. Registrations are never removed.
    slot: usize,
    pub high: AtomicI64,
    // Only a history change or the queue worker holds this, never across I/O.
    pub review: Mutex<i64>,
    // Negative while disabled. Re-enabling snapshots the highest local
    // offset under the same topic lock that admits new queues.
    pub resume: AtomicI64,
    pub physical_start: AtomicI64,
    pub changed: AtomicBool,
    pub dirty: AtomicBool,
    pub state: RwLock<QueueState>,
}

#[derive(Default)]
pub(super) struct Shard {
    pub registered: Mutex<Vec<Arc<Watermark>>>,
    // Slots that turned dirty since the worker last took this list. The dirty
    // bit admits each queue once.
    ready: Mutex<Vec<usize>>,
    pub wake: Notify,
}

impl Shard {
    pub fn take_ready(&self) -> Vec<usize> {
        std::mem::take(&mut *self.ready.lock())
    }
}

const RECENT_QUEUES: usize = 64;

/// Spreads queues and topics cheaply. A collision only costs the map lookup.
fn recent_slot(topic: &str, queue_id: i32) -> usize {
    let tail = topic.as_bytes().last().copied().unwrap_or_default();
    (queue_id as usize)
        .wrapping_add(topic.len() * 7)
        .wrapping_add(usize::from(tail) * 13)
        % RECENT_QUEUES
}

#[derive(Default)]
struct Topic {
    policy: TieredTopicPolicy,
    physical_start: i64,
    queues: HashMap<i32, Arc<Watermark>>,
}

/// The registry only shares signals with workers. A worker owns all mutable
/// group commit state for its shard and never performs I/O under a map guard.
pub struct QueueWatermarks {
    pub(crate) master: AtomicBool,
    pub(crate) promoted: Notify,
    topics: DashMap<String, Topic>,
    // The queues notified last, so that a busy queue costs no map lookup per
    // message. Registrations are permanent and an entry never goes stale.
    recent: Mutex<[Option<Arc<Watermark>>; RECENT_QUEUES]>,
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
            master: AtomicBool::new(true),
            promoted: Notify::new(),
            topics: DashMap::new(),
            recent: Mutex::new([const { None }; RECENT_QUEUES]),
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
        self.topics.get(topic)?.queues.get(&queue_id).cloned()
    }

    pub(crate) fn disabled(&self, topic: &str) -> bool {
        self.topics
            .get(topic)
            .is_some_and(|t| t.policy != TieredTopicPolicy::Enabled)
    }

    fn set_policy(&self, topic: &str, policy: TieredTopicPolicy, physical_start: i64) -> bool {
        let mut entry = self.topics.entry(topic.to_owned()).or_default();
        if entry.policy == policy {
            return false;
        }
        entry.policy = policy;
        entry.physical_start = physical_start;
        for signal in entry.queues.values() {
            let resume = if policy == TieredTopicPolicy::Enabled {
                signal.high.load(Ordering::Acquire)
            } else {
                -1
            };
            signal.physical_start.store(physical_start, Ordering::Release);
            signal.resume.store(resume, Ordering::Release);
            signal.changed.store(true, Ordering::Release);
            self.wake(signal);
        }
        true
    }

    /// The hot path borrows the topic, finds the queue among the recent ones and only updates
    /// atomics and a Notify permit.
    pub fn notify(&self, topic: &str, queue_id: i32, max_offset_exclusive: i64) {
        if queue_id < 0 || max_offset_exclusive < 0 {
            return;
        }
        let mut recent = self.recent.lock();
        let recent = &mut recent[recent_slot(topic, queue_id)];
        if let Some(signal) = recent {
            if signal.queue_id == queue_id && signal.topic == topic {
                self.raise(signal, max_offset_exclusive);
                return;
            }
        }
        let signal = match self.known(topic, queue_id) {
            Some(existing) => existing,
            None => {
                if self.filter.should_skip(topic) {
                    return;
                }
                let mut state = self.topics.entry(topic.to_owned()).or_default();
                let enabled = state.policy == TieredTopicPolicy::Enabled;
                let physical_start = state.physical_start;
                let entry = state.queues.entry(queue_id).or_insert_with(|| {
                    let shard = self.shard(topic, queue_id);
                    let mut registered = self.shards[shard].registered.lock();
                    let signal = Arc::new(Watermark {
                        shard,
                        slot: registered.len(),
                        topic: topic.to_owned(),
                        queue_id,
                        high: AtomicI64::new(0),
                        review: Mutex::new(super::lineage::IDLE),
                        resume: AtomicI64::new(if enabled { 0 } else { -1 }),
                        physical_start: AtomicI64::new(physical_start),
                        changed: AtomicBool::new(false),
                        dirty: AtomicBool::new(false),
                        state: RwLock::default(),
                    });
                    self.new_queues.lock().push(signal.clone());
                    registered.push(signal.clone());
                    signal
                });
                entry.clone()
            }
        };
        self.raise(&signal, max_offset_exclusive);
        *recent = Some(signal);
    }

    fn raise(&self, signal: &Watermark, max_offset_exclusive: i64) {
        signal.high.fetch_max(max_offset_exclusive, Ordering::Release);
        if signal.resume.load(Ordering::Acquire) < 0 {
            return;
        }
        self.metrics.record_dispatch_request();
        self.wake(signal);
    }

    pub(crate) fn forget_policy(&self, topic: &str) {
        let Some(mut state) = self.topics.get_mut(topic) else {
            return;
        };
        state.policy = TieredTopicPolicy::Enabled;
        state.physical_start = 0;
        for signal in state.queues.values() {
            signal.high.store(0, Ordering::Release);
            signal.resume.store(0, Ordering::Release);
            signal.physical_start.store(0, Ordering::Release);
            signal.changed.store(true, Ordering::Release);
            self.wake(signal);
        }
    }

    pub(super) fn wake(&self, signal: &Watermark) {
        if !signal.dirty.swap(true, Ordering::AcqRel) {
            let shard = &self.shards[signal.shard];
            shard.ready.lock().push(signal.slot);
            shard.wake.notify_one();
        }
    }

    pub(crate) fn queues(&self) -> Vec<(String, i32)> {
        self.topics
            .iter()
            .flat_map(|topic| {
                topic
                    .value()
                    .queues
                    .values()
                    .map(|q| (q.topic.clone(), q.queue_id))
                    .collect::<Vec<_>>()
            })
            .collect()
    }

    pub(crate) fn pending(&self, topic: &str, id: i32, end: i64) -> bool {
        self.known(topic, id).is_some_and(|signal| {
            if signal.resume.load(Ordering::Acquire) < 0 {
                return false;
            }
            *signal.review.lock() != super::lineage::IDLE
                || signal.high.load(Ordering::Acquire) > end
                || matches!(
                    *signal.state.read(),
                    QueueState::Backoff { .. } | QueueState::Blocked { .. }
                )
        })
    }

    pub fn state(&self, topic: &str, queue_id: i32) -> Option<QueueState> {
        self.known(topic, queue_id)
            .filter(|q| q.resume.load(Ordering::Acquire) >= 0)
            .map(|q| *q.state.read())
    }

    pub fn summary(&self) -> QueueSummary {
        let mut result = QueueSummary::default();
        for queues in &self.topics {
            if queues.policy != TieredTopicPolicy::Enabled {
                continue;
            }
            for entry in queues.queues.values() {
                result.observe(*entry.state.read());
            }
        }
        result
    }
}

impl<P: crate::provider::TieredStoreProvider> super::PullDispatcher<P> {
    /// Configuration changes only publish signals. Workers own buffered
    /// messages and the deletion service owns the actual purge.
    pub fn set_topic_policy(&self, topic: &str, policy: TieredTopicPolicy) {
        let ctx = &self.context;
        if policy == TieredTopicPolicy::Enabled {
            if !ctx.signals.disabled(topic) {
                return;
            }
            // Include local-only queues and writes recovered during downtime.
            for id in ctx.source.queue_ids(topic) {
                if let Some(range) = ctx.source.queue_range(topic, id) {
                    ctx.signals.notify(topic, id, range.max_offset);
                }
            }
        }
        let physical_start = if policy == TieredTopicPolicy::Enabled {
            ctx.files.deletions.local_end()
        } else {
            0
        };
        if ctx.signals.set_policy(topic, policy, physical_start) && policy == TieredTopicPolicy::Delete {
            ctx.files.deletions.request(topic);
        }
    }
}
