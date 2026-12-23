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

use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;

use super::prefetch::RemoteReads;
use super::tiered_message_fetcher::TieredMessage;
use crate::file::{FileSegment, FileSegmentType, TieredFileSegment};
use crate::provider::TieredStoreProvider;
use crate::TieredStoreConfig;

pub(crate) const CONSUME_QUEUE_BLOCK_SIZE: usize = 64 * 1024;
pub(crate) const COMMIT_LOG_BLOCK_SIZE: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct ReadAheadCacheKey {
    path: String,
    generation: i64,
    segment_type: FileSegmentType,
    block_offset: u64,
}

#[derive(Clone, PartialEq, Eq, Hash)]
enum Key {
    Message(Arc<str>, i32, i64),
    // Direct flat-file callers also read individual units and timestamps.
    Range(ReadAheadCacheKey),
}

#[derive(Clone)]
enum Value {
    // The exclusive batch end is a hint for speculative reads only.
    Message(TieredMessage, i64),
    Range(Bytes),
}

impl Value {
    fn len(&self) -> usize {
        match self {
            Self::Message(m, _) => m.bytes.len(),
            Self::Range(bytes) => bytes.len(),
        }
    }
}

struct Node {
    key: Key,
    value: Value,
    previous: Option<usize>,
    next: Option<usize>,
    created: Instant,
    first_read: Option<Instant>,
}

#[derive(Default)]
struct State {
    indices: HashMap<Key, usize>,
    nodes: Vec<Node>,
    oldest: Option<usize>,
    newest: Option<usize>,
    bytes: usize,
    epoch: u64,
}

impl State {
    fn unlink(&mut self, id: usize) {
        let (prev, next) = (self.nodes[id].previous, self.nodes[id].next);
        if let Some(p) = prev {
            self.nodes[p].next = next;
        } else {
            self.oldest = next;
        }
        if let Some(n) = next {
            self.nodes[n].previous = prev;
        } else {
            self.newest = prev;
        }
    }

    fn promote(&mut self, id: usize) {
        self.nodes[id].previous = self.newest;
        self.nodes[id].next = None;
        if let Some(newest) = self.newest {
            self.nodes[newest].next = Some(id);
        } else {
            self.oldest = Some(id);
        }
        self.newest = Some(id);
    }

    fn remove(&mut self, id: usize) {
        self.unlink(id);
        let removed = self.nodes.swap_remove(id);
        self.indices.remove(&removed.key);
        self.bytes -= removed.value.len();
        // The last node moved into the vacant slot. Repair only its two links.
        if let Some(moved) = self.nodes.get(id) {
            let (prev, next) = (moved.previous, moved.next);
            self.indices.insert(moved.key.clone(), id);
            if let Some(p) = prev {
                self.nodes[p].next = Some(id);
            } else {
                self.oldest = Some(id);
            }
            if let Some(n) = next {
                self.nodes[n].previous = Some(id);
            } else {
                self.newest = Some(id);
            }
        }
    }

    fn insert(&mut self, key: Key, value: Value, max: usize, now: Instant, read: bool) {
        let size = value.len();
        if size == 0 || size > max {
            return;
        }
        // Message publication already checked for a live entry.
        if matches!(key, Key::Range(_)) {
            if let Some(&id) = self.indices.get(&key) {
                self.remove(id);
            }
        }
        while self.bytes > max - size {
            let Some(id) = self.oldest else {
                return;
            };
            self.remove(id);
        }
        let id = self.nodes.len();
        self.indices.insert(key.clone(), id);
        self.nodes.push(Node {
            key,
            value,
            previous: None,
            next: None,
            created: now,
            first_read: read.then_some(now),
        });
        self.bytes += size;
        self.promote(id);
    }

    fn live(&mut self, key: &Key, cache: &ReadAheadCache, now: Instant) -> Option<usize> {
        let id = *self.indices.get(key)?;
        let node = &mut self.nodes[id];
        let (since, ttl) = match node.first_read {
            Some(first) => (first, cache.after_read),
            None => (node.created, cache.after_create),
        };
        if now.duration_since(since) >= ttl {
            self.remove(id);
            return None;
        }
        Some(id)
    }

    fn touch(&mut self, id: usize, now: Instant) {
        self.nodes[id].first_read.get_or_insert(now);
        self.unlink(id);
        self.promote(id);
    }
}

pub(crate) struct ReadAheadCache {
    max_bytes: usize,
    after_create: Duration,
    after_read: Duration,
    metrics: Arc<TieredStoreMetrics>,
    state: Mutex<State>,
    pub(crate) remote: RemoteReads,
}

impl ReadAheadCache {
    pub(crate) fn new(enabled: bool, max_bytes: usize, expire: Duration) -> Self {
        Self::configured(
            &TieredStoreConfig {
                read_ahead_cache_enable: enabled,
                read_ahead_cache_max_bytes: max_bytes,
                read_ahead_cache_create_expire: expire,
                read_ahead_cache_after_read_expire: expire,
                ..Default::default()
            },
            Arc::default(),
        )
    }

    pub(crate) fn configured(config: &TieredStoreConfig, metrics: Arc<TieredStoreMetrics>) -> Self {
        let enabled = config.read_ahead_cache_enable
            && !config.read_ahead_cache_create_expire.is_zero()
            && !config.read_ahead_cache_after_read_expire.is_zero();
        Self {
            max_bytes: if enabled { config.read_ahead_cache_max_bytes } else { 0 },
            after_create: config.read_ahead_cache_create_expire,
            after_read: config.read_ahead_cache_after_read_expire,
            metrics,
            state: Mutex::default(),
            remote: RemoteReads::new(config),
        }
    }

    pub(super) fn enabled(&self) -> bool {
        self.max_bytes != 0
    }
    pub(super) fn epoch(&self) -> u64 {
        self.state.lock().epoch
    }
    fn update(&self, state: &State) {
        self.metrics
            .set_read_ahead_cache_gauges(state.nodes.len() as u64, state.bytes as u64);
    }

    /// Only the first delivery changes an entry's deadline. Looking for a
    /// prefetch boundary must neither promote nor shorten an unread entry.
    pub(super) fn lookup(
        &self,
        topic: &Arc<str>,
        id: i32,
        start: i64,
        count: usize,
        budget: usize,
    ) -> Option<Vec<TieredMessage>> {
        let mut state = self.state.lock();
        let mut slots = Vec::with_capacity(count.min(32));
        let mut result = Vec::with_capacity(count.min(32));
        let mut remaining = budget;
        let now = Instant::now();
        for index in 0..count {
            let key = Key::Message(topic.clone(), id, start + index as i64);
            let Some(slot) = state.live(&key, self, now) else {
                self.update(&state);
                return None;
            };
            let Value::Message(message, _) = &state.nodes[slot].value else {
                self.update(&state);
                return None;
            };
            if !result.is_empty() && message.bytes.len() > remaining {
                break;
            }
            remaining = remaining.saturating_sub(message.bytes.len());
            result.push(message.clone());
            slots.push(slot);
        }
        // No removal occurred on a complete hit. Use the stable slot indices
        // under this guard rather than hashing and cloning every payload again.
        for slot in slots {
            state.touch(slot, now);
        }
        Some(result)
    }

    /// Skip over completed batches when choosing where to start read-ahead.
    /// An evicted middle entry can make this prediction optimistic. Demand
    /// reads always check every requested offset and never skip a message.
    pub(super) fn prefetch_start(&self, topic: &Arc<str>, id: i32, range: Range<i64>) -> Option<i64> {
        let mut state = self.state.lock();
        let now = Instant::now();
        let mut cursor = range.start;
        while cursor < range.end {
            let Some(slot) = state.live(&Key::Message(topic.clone(), id, cursor), self, now) else {
                self.update(&state);
                return Some(cursor);
            };
            let Value::Message(_, end) = &state.nodes[slot].value else {
                return None;
            };
            cursor = (*end).max(cursor.saturating_add(1));
        }
        None
    }

    pub(super) fn publish(&self, epoch: u64, topic: &Arc<str>, id: i32, messages: &[TieredMessage], delivered: usize) {
        let Some(last) = messages.last() else {
            return;
        };
        if !self.enabled() {
            return;
        }
        let end = last.queue_offset.saturating_add(1);
        // Give foreground readers a chance to consume earlier records while
        // publishing a large speculative window.
        for (group, chunk) in messages.chunks(32).enumerate() {
            let mut state = self.state.lock();
            if epoch != state.epoch {
                return;
            }
            let now = Instant::now();
            for (i, message) in chunk.iter().enumerate() {
                if message.bytes.len() > self.max_bytes {
                    continue;
                }
                let read = group * 32 + i < delivered;
                let key = Key::Message(topic.clone(), id, message.queue_offset);
                if let Some(slot) = state.live(&key, self, now) {
                    if read {
                        state.touch(slot, now);
                    }
                    continue;
                }
                // Avoid pinning the entire provider allocation after eviction.
                let value = Value::Message(
                    TieredMessage {
                        bytes: Bytes::copy_from_slice(&message.bytes),
                        ..message.clone()
                    },
                    end,
                );
                state.insert(key, value, self.max_bytes, now, read);
            }
            self.update(&state);
        }
    }

    // Non-message reads share the byte limit, generation fence and indexed
    // LRU. Exact ranges avoid reading past the end of a TS-13 batch.
    pub(crate) async fn read<P: TieredStoreProvider>(
        &self,
        operation: StoreOperation,
        segment: &TieredFileSegment<P>,
        range: Range<u64>,
        width: usize,
    ) -> Result<Bytes, StoreError> {
        let len = range.end.saturating_sub(range.start);
        if !self.enabled() || width == 0 || len == 0 || len > self.max_bytes as u64 {
            return segment.read_with_operation(operation, range).await;
        }
        let metadata = segment.metadata();
        let key = ReadAheadCacheKey {
            path: metadata.path,
            generation: metadata.create_timestamp,
            segment_type: metadata.segment_type,
            block_offset: range.start,
        };
        let epoch = self.epoch();
        if let Some(bytes) = self.get(&key, len as usize) {
            return Ok(bytes.slice(..len as usize));
        }
        let bytes = segment.read_with_operation(operation, range).await?;
        self.store_range(epoch, key, bytes.clone());
        Ok(bytes)
    }

    fn get(&self, key: &ReadAheadCacheKey, required: usize) -> Option<Bytes> {
        let mut state = self.state.lock();
        let now = Instant::now();
        let slot = state.live(&Key::Range(key.clone()), self, now);
        self.update(&state);
        let slot = slot?;
        state.touch(slot, now);
        match &state.nodes[slot].value {
            Value::Range(bytes) if bytes.len() >= required => Some(bytes.clone()),
            _ => None,
        }
    }
    fn store_range(&self, epoch: u64, key: ReadAheadCacheKey, bytes: Bytes) {
        let mut state = self.state.lock();
        if state.epoch == epoch {
            state.insert(
                Key::Range(key),
                Value::Range(bytes),
                self.max_bytes,
                Instant::now(),
                true,
            );
            self.update(&state);
        }
    }
    #[cfg(test)]
    fn insert(&self, key: ReadAheadCacheKey, bytes: Bytes) {
        self.store_range(self.epoch(), key, bytes);
    }

    pub(crate) fn invalidate_path(&self, path: &str) {
        let mut parts = path.rsplitn(4, '/');
        let queue = parts.nth(2).and_then(|s| s.parse::<i32>().ok()).zip(parts.next());
        let mut state = self.state.lock();
        state.epoch = state.epoch.wrapping_add(1);
        for i in (0..state.nodes.len()).rev() {
            let stale = match &state.nodes[i].key {
                Key::Range(key) => key.path == path,
                Key::Message(topic, id, _) => queue == Some((*id, topic.as_ref())),
            };
            if stale {
                state.remove(i);
            }
        }
        self.update(&state);
        if let Some((id, topic)) = queue {
            self.remote.forget(topic, id);
        }
    }
    pub(crate) fn clear(&self) {
        let mut state = self.state.lock();
        *state = State {
            epoch: state.epoch.wrapping_add(1),
            ..Default::default()
        };
        self.update(&state);
        self.remote.clear();
    }
    #[cfg(test)]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.state.lock().bytes
    }
}

pub(crate) const fn block_size(segment_type: FileSegmentType) -> usize {
    match segment_type {
        FileSegmentType::CommitLog => COMMIT_LOG_BLOCK_SIZE,
        FileSegmentType::ConsumeQueue => CONSUME_QUEUE_BLOCK_SIZE,
        FileSegmentType::Index => CONSUME_QUEUE_BLOCK_SIZE,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_evicts_by_total_bytes() {
        let cache = ReadAheadCache::new(true, 6, Duration::from_secs(10));
        let first = ReadAheadCacheKey {
            path: "topic/0/commitlog/0".to_owned(),
            generation: 1,
            segment_type: FileSegmentType::CommitLog,
            block_offset: 0,
        };
        let second = ReadAheadCacheKey {
            path: "topic/0/commitlog/4".to_owned(),
            generation: 2,
            segment_type: FileSegmentType::CommitLog,
            block_offset: 0,
        };

        cache.insert(first.clone(), Bytes::from_static(b"abcd"));
        cache.insert(second.clone(), Bytes::from_static(b"efgh"));

        assert!(cache.get(&first, 4).is_none());
        assert_eq!(cache.get(&second, 4), Some(Bytes::from_static(b"efgh")));
        assert_eq!(cache.retained_bytes(), 4);
    }

    #[test]
    fn cache_isolates_generations_and_invalidates_the_whole_segment_path() {
        let cache = ReadAheadCache::new(true, 8, Duration::from_secs(10));
        let first = ReadAheadCacheKey {
            path: "topic/0/commitlog/0".to_owned(),
            generation: 1,
            segment_type: FileSegmentType::CommitLog,
            block_offset: 0,
        };
        let second = ReadAheadCacheKey {
            generation: 2,
            ..first.clone()
        };

        cache.insert(first.clone(), Bytes::from_static(b"old!"));
        cache.insert(second.clone(), Bytes::from_static(b"new!"));

        assert_eq!(cache.get(&first, 4), Some(Bytes::from_static(b"old!")));
        assert_eq!(cache.get(&second, 4), Some(Bytes::from_static(b"new!")));
        assert_eq!(cache.retained_bytes(), 8);
        cache.invalidate_path(&first.path);
        assert_eq!(cache.retained_bytes(), 0);
    }

    fn record(offset: i64, size: usize) -> TieredMessage {
        TieredMessage {
            queue_offset: offset,
            tags_code: offset + 111,
            bytes: Bytes::from(vec![offset as u8; size]),
        }
    }

    #[test]
    fn lookup_promotes_only_the_accessed_offset_and_eviction_repairs_links() {
        let cache = ReadAheadCache::new(true, 12, Duration::from_secs(30));
        let topic = Arc::<str>::from("Orders");
        cache.publish(0, &topic, 1, &[record(0, 4), record(1, 4), record(2, 4)], 0);
        assert_eq!(cache.lookup(&topic, 1, 0, 1, 16), Some(vec![record(0, 4)]));
        cache.publish(0, &topic, 1, &[record(3, 4)], 0);
        assert!(cache.lookup(&topic, 1, 1, 1, 16).is_none());
        assert_eq!(
            cache.lookup(&topic, 1, 2, 2, 16).unwrap(),
            vec![record(2, 4), record(3, 4)]
        );
        assert_eq!(cache.retained_bytes(), 12);
        cache.publish(0, &topic, 1, &[record(4, 13)], 0);
        assert_eq!(cache.lookup(&topic, 1, 0, 1, 16), Some(vec![record(0, 4)]));
        cache.publish(0, &topic, 1, &[record(5, 7)], 0);
        assert_eq!(cache.retained_bytes(), 11);
        assert!(cache.lookup(&topic, 1, 3, 1, 16).is_none());
        assert_eq!(cache.lookup(&topic, 1, 5, 1, 1), Some(vec![record(5, 7)]));
        assert!(cache.lookup(&topic, 0, 5, 1, 16).is_none());
        let other = Arc::from("OrdersB");
        assert!(cache.lookup(&other, 1, 5, 1, 16).is_none());
        for offset in 6..2000 {
            cache.publish(0, &topic, 1, &[record(offset, offset as usize % 12 + 1)], 0);
            assert!(cache.retained_bytes() <= 12);
            let state = cache.state.lock();
            let mut cursor = state.oldest;
            let mut prev = None;
            let mut count = 0;
            while let Some(id) = cursor {
                assert!(count < state.nodes.len());
                let node = &state.nodes[id];
                assert_eq!(node.previous, prev);
                assert_eq!(state.indices.get(&node.key), Some(&id));
                count += 1;
                prev = cursor;
                cursor = node.next;
            }
            assert_eq!(prev, state.newest);
            assert_eq!(count, state.indices.len());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_switches_from_creation_to_first_read_and_never_slides() {
        let cache = ReadAheadCache::configured(&TieredStoreConfig::default(), Arc::default());
        let topic = Arc::<str>::from("Orders");
        cache.publish(0, &topic, 0, &[record(0, 4), record(1, 4)], 0);
        tokio::time::advance(Duration::from_secs(179)).await;
        assert_eq!(cache.prefetch_start(&topic, 0, 0..2), None);
        assert_eq!(cache.lookup(&topic, 0, 1, 1, 4), Some(vec![record(1, 4)]));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(cache.lookup(&topic, 0, 0, 1, 4), None);
        tokio::time::advance(Duration::from_secs(8)).await;
        assert_eq!(cache.lookup(&topic, 0, 1, 1, 4), Some(vec![record(1, 4)]));
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(cache.lookup(&topic, 0, 1, 1, 4), None);
        assert_eq!(cache.retained_bytes(), 0);
    }

    #[test]
    fn an_evicted_record_inside_a_prefetch_window_is_a_real_miss() {
        let cache = ReadAheadCache::new(true, 12, Duration::from_secs(30));
        let topic = Arc::from("Orders");
        cache.publish(0, &topic, 0, &[record(0, 4), record(1, 4), record(2, 4)], 0);
        assert_eq!(cache.prefetch_start(&topic, 0, 0..5), Some(3));
        assert_eq!(cache.lookup(&topic, 0, 0, 1, 4), Some(vec![record(0, 4)]));
        cache.publish(0, &topic, 0, &[record(3, 4)], 0);
        assert!(cache.lookup(&topic, 0, 0, 3, 12).is_none());
        assert_eq!(cache.prefetch_start(&topic, 0, 1..4), Some(1));
        assert_eq!(cache.lookup(&topic, 0, 2, 2, 8), Some(vec![record(2, 4), record(3, 4)]));
    }

    #[test]
    fn invalidation_prevents_a_late_prefetch_repopulating_a_deleted_queue() {
        let cache = ReadAheadCache::new(true, 12, Duration::from_secs(30));
        let topic = Arc::from("Orders");
        let epoch = cache.epoch();
        cache.publish(epoch, &topic, 7, &[record(1, 4)], 0);
        cache.publish(epoch, &topic, 8, &[record(1, 4)], 0);
        cache.invalidate_path("Orders/7/consumequeue/0");
        cache.publish(epoch, &topic, 7, &[record(2, 4)], 0);
        assert!(cache.lookup(&topic, 7, 1, 1, 4).is_none());
        assert!(cache.lookup(&topic, 7, 2, 1, 4).is_none());
        assert_eq!(cache.lookup(&topic, 8, 1, 1, 4), Some(vec![record(1, 4)]));
        assert_eq!(cache.retained_bytes(), 4);
    }
}
