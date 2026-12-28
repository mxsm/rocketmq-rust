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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use cheetah_string::CheetahString;
use dashmap::mapref::entry::Entry;
use dashmap::DashMap;
use rocketmq_model::common::attribute::cq_type::CQType;
use rocketmq_model::common::mix_all::is_lmq;
use rocketmq_model::common::mix_all::LMQ_QUEUE_ID;
use rocketmq_store_local::stats::StoreStatsState;
use tracing::info;

use super::append_handle_cache::AppendHandleCache;
use super::append_handle_cache::ResolvedQueue;

/// The next logical offset of one queue.
///
/// An offset table hands out the same slot for a key until the queue is removed from it, and
/// recovery or truncation updates the slot in place. An append that resolved the slot before the
/// CommitLog writer lock can therefore assign and advance the live offset with one atomic
/// operation each. Removing the queue retires its slot, and a holder must then resolve it again.
#[derive(Debug)]
pub(crate) struct QueueOffsetSlot {
    next: AtomicI64,
    retired: AtomicBool,
}

impl QueueOffsetSlot {
    fn new(next: i64) -> Self {
        Self {
            next: AtomicI64::new(next),
            retired: AtomicBool::new(false),
        }
    }

    /// Returns the offset the next message of this queue receives.
    #[inline]
    pub(crate) fn next_offset(&self) -> i64 {
        self.next.load(Ordering::Acquire)
    }

    /// Moves the next offset past `count` appended messages.
    #[inline]
    pub(crate) fn advance(&self, count: i64) {
        self.next.fetch_add(count, Ordering::AcqRel);
    }

    #[inline]
    fn set(&self, next: i64) {
        self.next.store(next, Ordering::Release);
    }

    #[inline]
    fn advance_to(&self, next: i64) {
        self.next.fetch_max(next, Ordering::AcqRel);
    }

    #[inline]
    pub(super) fn is_retired(&self) -> bool {
        self.retired.load(Ordering::Acquire)
    }

    #[inline]
    fn retire(&self) {
        self.retired.store(true, Ordering::Release);
    }
}

/// The offset table a consume queue draws its logical offsets from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum QueueOffsetTable {
    /// The table of simple consume queues.
    Simple,
    /// The table of batch consume queues.
    Batch,
}

impl QueueOffsetTable {
    /// Returns the table a consume queue of `cq_type` assigns offsets from, as its
    /// `assign_queue_offset` does.
    #[inline]
    pub(crate) fn of(cq_type: CQType) -> Self {
        match cq_type {
            CQType::SimpleCQ | CQType::RocksDBCQ => Self::Simple,
            CQType::BatchCQ => Self::Batch,
        }
    }
}

/// A queue's offset slot and put counters, resolved before an append takes the CommitLog writer
/// lock.
pub(crate) struct QueueOffsetHandle {
    queue: Arc<ResolvedQueue>,
}

impl QueueOffsetHandle {
    /// Returns the queue's live slot, resolving it again when the queue was removed since.
    #[inline]
    pub(crate) fn live_slot(&mut self, operator: &QueueOffsetOperator) -> &QueueOffsetSlot {
        if self.queue.slot.is_retired() {
            // Only this append uses the new slot's handle. The next append finds no live cache
            // entry and creates the consume queue again, as the first append to it would.
            self.queue = operator.resolve_queue(self.queue.table, &self.queue.topic, self.queue.queue_id);
        }
        &self.queue.slot
    }

    /// Counts `messages` stored in `bytes` bytes for the queue's topic.
    #[inline]
    pub(crate) fn record_put(&self, stats: &StoreStatsState, messages: u64, bytes: u64) {
        self.queue.put_counters(stats).record(messages, bytes);
    }
}

/// Returns the Java-compatible offset-table key for a topic and signed queue ID.
#[inline]
pub(crate) fn topic_queue_key(topic: &str, queue_id: i32) -> CheetahString {
    CheetahString::concat(&[topic, "-", itoa::Buffer::new().format(queue_id)])
}

/// Room for the `topic-queueId` key of every topic that fits RocketMQ's topic length limit.
const STACK_QUEUE_KEY_BYTES: usize = 192;

/// Calls `f` with the `topic-queueId` offset table key of `topic`'s queue `queue_id`.
///
/// Formats the full key in a 192-byte stack buffer when it fits. Longer keys
/// use a temporary owned string before the lookup.
fn with_queue_key<R>(topic: &str, queue_id: i32, f: impl FnOnce(&str) -> R) -> R {
    use std::io::Write as _;

    let mut buffer = [0_u8; STACK_QUEUE_KEY_BYTES];
    let mut cursor = std::io::Cursor::new(&mut buffer[..]);
    let written = cursor.write_all(topic.as_bytes()).is_ok()
        && cursor.write_all(b"-").is_ok()
        && cursor
            .write_all(itoa::Buffer::new().format(queue_id).as_bytes())
            .is_ok();
    let len = usize::try_from(cursor.position()).ok();
    if let (true, Some(len)) = (written, len) {
        if let Ok(key) = std::str::from_utf8(&buffer[..len]) {
            return f(key);
        }
    }
    f(&topic_queue_key(topic, queue_id))
}

type QueueOffsetSlots = DashMap<CheetahString, Arc<QueueOffsetSlot>>;

pub struct QueueOffsetOperator {
    topic_queue_table: Arc<QueueOffsetSlots>,
    batch_topic_queue_table: Arc<QueueOffsetSlots>,
    lmq_topic_queue_table: Arc<DashMap<CheetahString, i64>>,
    /// Live queues that appends resolved from the first two tables.
    append_handles: AppendHandleCache,
}

impl Default for QueueOffsetOperator {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl QueueOffsetOperator {
    #[inline]
    pub fn new() -> Self {
        QueueOffsetOperator {
            topic_queue_table: Arc::new(DashMap::new()),
            batch_topic_queue_table: Arc::new(DashMap::new()),
            lmq_topic_queue_table: Arc::new(DashMap::new()),
            append_handles: AppendHandleCache::default(),
        }
    }

    #[inline]
    fn slots(&self, table: QueueOffsetTable) -> &QueueOffsetSlots {
        match table {
            QueueOffsetTable::Simple => &self.topic_queue_table,
            QueueOffsetTable::Batch => &self.batch_topic_queue_table,
        }
    }

    /// Returns the slot for `key`, creating it at offset 0 like the first message of a queue.
    pub(crate) fn queue_offset_slot(&self, table: QueueOffsetTable, key: &CheetahString) -> Arc<QueueOffsetSlot> {
        let slots = self.slots(table);
        if let Some(slot) = slots.get(key) {
            return Arc::clone(slot.value());
        }
        Arc::clone(
            slots
                .entry(key.clone())
                .or_insert_with(|| Arc::new(QueueOffsetSlot::new(0)))
                .value(),
        )
    }

    /// Returns the slot of `topic`'s queue `queue_id`, as [`Self::queue_offset_slot`] does for its
    /// `topic-queueId` key.
    ///
    /// A hit avoids allocating the lookup key when it fits in the stack buffer.
    /// A miss constructs an owned key for the table entry.
    fn queue_offset_slot_for_queue(&self, table: QueueOffsetTable, topic: &str, queue_id: i32) -> Arc<QueueOffsetSlot> {
        with_queue_key(topic, queue_id, |key| {
            let slots = self.slots(table);
            if let Some(slot) = slots.get(key) {
                return Arc::clone(slot.value());
            }
            Arc::clone(
                slots
                    .entry(CheetahString::from_slice(key))
                    .or_insert_with(|| Arc::new(QueueOffsetSlot::new(0)))
                    .value(),
            )
        })
    }

    /// Returns the handle of `topic`'s queue `queue_id` when an earlier append resolved it and the
    /// queue was not removed since.
    #[inline]
    pub(crate) fn cached_queue_offset_handle(&self, topic: &CheetahString, queue_id: i32) -> Option<QueueOffsetHandle> {
        let queue = self.append_handles.get(topic, queue_id)?;
        Some(QueueOffsetHandle { queue })
    }

    /// Resolves the slot of `topic`'s queue `queue_id` in `table` for an append that will run under
    /// the writer lock, and keeps it for [`Self::cached_queue_offset_handle`].
    ///
    /// The caller must keep the topic from being closed until this returns. Otherwise the queue
    /// could be removed first, and the cache would hold a live slot without a consume queue.
    pub(crate) fn queue_offset_handle_for_queue(
        &self,
        table: QueueOffsetTable,
        topic: &CheetahString,
        queue_id: i32,
    ) -> QueueOffsetHandle {
        let queue = self.resolve_queue(table, topic, queue_id);
        self.append_handles.insert(Arc::clone(&queue));
        QueueOffsetHandle { queue }
    }

    fn resolve_queue(&self, table: QueueOffsetTable, topic: &CheetahString, queue_id: i32) -> Arc<ResolvedQueue> {
        let slot = self.queue_offset_slot_for_queue(table, topic, queue_id);
        Arc::new(ResolvedQueue::new(table, topic.clone(), queue_id, slot))
    }

    fn set_slot(slots: &QueueOffsetSlots, key: CheetahString, next: i64) {
        match slots.entry(key) {
            Entry::Occupied(entry) => entry.get().set(next),
            Entry::Vacant(entry) => {
                entry.insert(Arc::new(QueueOffsetSlot::new(next)));
            }
        }
    }

    /// Replaces a table's contents while keeping the slots of queues that stay in it.
    fn replace_slots(slots: &QueueOffsetSlots, offsets: HashMap<CheetahString, i64>) {
        slots.retain(|key, slot| {
            let keep = offsets.contains_key(key);
            if !keep {
                slot.retire();
            }
            keep
        });
        for (key, next) in offsets {
            Self::set_slot(slots, key, next);
        }
    }

    fn remove_slot(slots: &QueueOffsetSlots, key: &CheetahString) {
        if let Some((_, slot)) = slots.remove(key) {
            slot.retire();
        }
    }

    #[inline]
    pub fn get_queue_offset(&self, topic_queue_key: CheetahString) -> i64 {
        self.queue_offset_slot(QueueOffsetTable::Simple, &topic_queue_key)
            .next_offset()
    }

    #[inline]
    pub fn get_topic_queue_next_offset(&self, topic_queue_key: &CheetahString) -> Option<i64> {
        self.topic_queue_table
            .get(topic_queue_key)
            .map(|slot| slot.next_offset())
    }

    #[inline]
    pub fn increase_queue_offset(&self, topic_queue_key: CheetahString, message_num: i16) {
        self.queue_offset_slot(QueueOffsetTable::Simple, &topic_queue_key)
            .advance(i64::from(message_num));
    }

    #[inline]
    pub fn update_queue_offset(&self, topic_queue_key: &CheetahString, offset: i64) {
        Self::set_slot(&self.topic_queue_table, topic_queue_key.clone(), offset);
    }

    #[inline]
    pub fn advance_queue_offset(&self, topic_queue_key: CheetahString, offset: i64) {
        match self.topic_queue_table.entry(topic_queue_key) {
            Entry::Occupied(entry) => entry.get().advance_to(offset),
            Entry::Vacant(entry) => {
                entry.insert(Arc::new(QueueOffsetSlot::new(offset)));
            }
        }
    }

    #[inline]
    pub fn get_batch_queue_offset(&self, topic_queue_key: &CheetahString) -> i64 {
        self.queue_offset_slot(QueueOffsetTable::Batch, topic_queue_key)
            .next_offset()
    }

    #[inline]
    pub fn increase_batch_queue_offset(&self, topic_queue_key: &CheetahString, message_num: i16) {
        self.queue_offset_slot(QueueOffsetTable::Batch, topic_queue_key)
            .advance(i64::from(message_num));
    }

    #[inline]
    pub fn get_lmq_offset(&self, topic_queue_key: &CheetahString) -> i64 {
        self.lmq_topic_queue_table
            .get(topic_queue_key)
            .map_or(0, |offset| *offset)
    }

    #[inline]
    pub fn get_lmq_topic_queue_next_offset(&self, topic_queue_key: &CheetahString) -> Option<i64> {
        self.lmq_topic_queue_table.get(topic_queue_key).map(|offset| *offset)
    }

    #[inline]
    pub fn increase_lmq_offset(&self, queue_key: &CheetahString, message_num: i16) {
        self.lmq_topic_queue_table
            .entry(queue_key.clone())
            .and_modify(|offset| *offset += message_num as i64)
            .or_insert(message_num as i64);
    }

    #[inline]
    pub fn current_queue_offset(&self, topic_queue_key: &CheetahString) -> i64 {
        self.topic_queue_table
            .get(topic_queue_key)
            .map_or(0, |slot| slot.next_offset())
    }

    #[inline]
    pub fn remove(&self, topic: &CheetahString, queue_id: i32) {
        let topic_queue_key = topic_queue_key(topic, queue_id);
        Self::remove_slot(&self.topic_queue_table, &topic_queue_key);
        Self::remove_slot(&self.batch_topic_queue_table, &topic_queue_key);
        self.lmq_topic_queue_table.remove(&topic_queue_key);
        // The retired slot already invalidates the entry; this only frees it.
        self.append_handles.remove(topic, queue_id);

        info!(
            "removeQueueFromTopicQueueTable OK Topic: {} QueueId: {}",
            topic, queue_id
        );
    }

    #[inline]
    pub fn set_topic_queue_table(&self, topic_queue_table: HashMap<CheetahString, i64>) {
        Self::replace_slots(&self.topic_queue_table, topic_queue_table);
    }

    #[inline]
    pub fn set_lmq_topic_queue_table(&self, lmq_topic_queue_table: HashMap<CheetahString, i64>) {
        self.lmq_topic_queue_table.clear();
        for (key, value) in lmq_topic_queue_table {
            if is_lmq(Some(key.as_str())) {
                self.lmq_topic_queue_table.insert(key, value);
            }
        }
    }

    #[inline]
    pub fn get_lmq_num(&self) -> i32 {
        self.lmq_topic_queue_table.len() as i32
    }

    #[inline]
    pub fn get_lmq_topic_names(&self) -> Vec<CheetahString> {
        self.lmq_topic_queue_table
            .iter()
            .filter_map(|entry| entry.key().strip_suffix("-0").map(CheetahString::from))
            .collect()
    }

    #[inline]
    pub fn is_lmq_exist(&self, lmq_topic: &str) -> bool {
        with_queue_key(lmq_topic, LMQ_QUEUE_ID as i32, |key| {
            self.lmq_topic_queue_table.contains_key(key)
        })
    }

    #[inline]
    pub fn set_batch_topic_queue_table(&self, batch_topic_queue_table: HashMap<CheetahString, i64>) {
        Self::replace_slots(&self.batch_topic_queue_table, batch_topic_queue_table);
    }

    #[inline]
    pub fn get_topic_queue_table(&self) -> HashMap<CheetahString, i64> {
        self.topic_queue_table
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().next_offset()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;

    #[test]
    fn owned_and_borrowed_queue_keys_match_java_decimal_text() {
        let long_topic = "队列-".repeat(STACK_QUEUE_KEY_BYTES);
        for topic in ["", "orders", "mixed-主题", &long_topic] {
            for id in [i32::MIN, -1, 0, 42, i32::MAX] {
                let expected = format!("{topic}-{id}");
                assert_eq!(topic_queue_key(topic, id).as_str(), expected);
                with_queue_key(topic, id, |key| assert_eq!(key, expected));
            }
        }
    }

    #[test]
    fn queue_offset_operator_initializes_empty_tables() {
        let operator = QueueOffsetOperator::new();

        assert!(operator.topic_queue_table.is_empty());
        assert!(operator.batch_topic_queue_table.is_empty());
        assert!(operator.lmq_topic_queue_table.is_empty());
    }

    #[test]
    fn get_queue_offset_returns_zero_for_new_key() {
        let operator = QueueOffsetOperator::new();
        assert_eq!(operator.get_queue_offset("new_key".into()), 0);
    }

    #[test]
    fn get_queue_offset_returns_existing_value() {
        let operator = QueueOffsetOperator::new();
        operator.increase_queue_offset("existing_key".into(), 5);
        assert_eq!(operator.get_queue_offset("existing_key".into()), 5);
    }

    #[test]
    fn increase_queue_offset_increases_existing_value() {
        let operator = QueueOffsetOperator::new();
        operator.increase_queue_offset("key".into(), 5);
        operator.increase_queue_offset("key".into(), 3);
        assert_eq!(operator.get_queue_offset("key".into()), 8);
    }

    #[test]
    fn update_queue_offset_updates_existing_value() {
        let operator = QueueOffsetOperator::new();
        operator.increase_queue_offset("key".into(), 5);
        operator.update_queue_offset(&CheetahString::from_static_str("key"), 10);
        assert_eq!(operator.get_queue_offset("key".into()), 10);
    }

    #[test]
    fn remove_clears_key_from_all_tables() {
        let operator = QueueOffsetOperator::new();
        operator.increase_queue_offset("topic-1".into(), 5);
        operator.increase_batch_queue_offset(&CheetahString::from_static_str("topic-1"), 5);
        operator.increase_lmq_offset(&CheetahString::from_static_str("topic-1"), 5);

        operator.remove(&CheetahString::from_static_str("topic"), 1);

        assert_eq!(operator.get_queue_offset("topic-1".into()), 0);
        assert_eq!(
            operator.get_batch_queue_offset(&CheetahString::from_static_str("topic-1")),
            0
        );
        assert_eq!(operator.get_lmq_offset(&CheetahString::from_static_str("topic-1")), 0);
    }

    #[test]
    fn set_topic_queue_table_replaces_existing_table() {
        let operator = QueueOffsetOperator::new();
        operator.increase_queue_offset("old_key".into(), 5);

        let mut new_table = HashMap::new();
        new_table.insert("new_key".into(), 10);
        operator.set_topic_queue_table(new_table);

        let old_key = CheetahString::from_static_str("old_key");
        assert_eq!(operator.get_topic_queue_next_offset(&old_key), None);
        assert_eq!(operator.get_queue_offset("new_key".into()), 10);
    }

    #[test]
    fn set_lmq_topic_queue_table_keeps_prefixed_lmq_entries() {
        let operator = QueueOffsetOperator::new();
        let mut table = HashMap::new();
        table.insert(CheetahString::from_static_str("%LMQ%group-0"), 7);
        table.insert(CheetahString::from_static_str("normal-topic-0"), 3);

        operator.set_lmq_topic_queue_table(table);

        assert_eq!(operator.lmq_topic_queue_table.len(), 1);
        assert_eq!(
            operator
                .lmq_topic_queue_table
                .get(&CheetahString::from_static_str("%LMQ%group-0"))
                .map(|offset| *offset),
            Some(7)
        );
        assert_eq!(operator.get_lmq_num(), 1);
        assert!(operator.is_lmq_exist("%LMQ%group"));
        assert!(!operator.is_lmq_exist("normal-topic"));
    }

    #[test]
    fn concurrent_increase_queue_offset_keeps_offsets_consistent() {
        let operator = Arc::new(QueueOffsetOperator::new());
        let mut handles = Vec::new();

        for thread_id in 0..8 {
            let operator = operator.clone();
            handles.push(std::thread::spawn(move || {
                for iteration in 0..1_000 {
                    let key = CheetahString::from_string(format!("topic-{}", thread_id % 4));
                    let batch_key = CheetahString::from_string(format!("batch-topic-{}", iteration % 4));
                    operator.increase_queue_offset(key, 1);
                    operator.increase_batch_queue_offset(&batch_key, 1);
                }
            }));
        }

        for handle in handles {
            handle.join().expect("offset worker should finish");
        }

        let total_normal: i64 = operator.get_topic_queue_table().values().sum();
        assert_eq!(total_normal, 8_000);

        let total_batch: i64 = operator
            .batch_topic_queue_table
            .iter()
            .map(|entry| entry.value().next_offset())
            .sum();
        assert_eq!(total_batch, 8_000);
    }

    #[test]
    fn resolved_slot_follows_recovery_and_truncation_updates_in_place() {
        let operator = QueueOffsetOperator::new();
        let key = CheetahString::from_static_str("topic-0");
        let mut handle =
            operator.queue_offset_handle_for_queue(QueueOffsetTable::Simple, &CheetahString::from("topic"), 0);
        handle.live_slot(&operator).advance(2);

        operator.set_topic_queue_table(HashMap::from([(key.clone(), 7)]));
        assert_eq!(handle.live_slot(&operator).next_offset(), 7);
        operator.update_queue_offset(&key, 4);
        assert_eq!(handle.live_slot(&operator).next_offset(), 4);
        operator.advance_queue_offset(key.clone(), 9);
        handle.live_slot(&operator).advance(1);

        assert_eq!(operator.current_queue_offset(&key), 10);
        assert!(Arc::ptr_eq(
            &handle.queue.slot,
            &operator.queue_offset_slot(QueueOffsetTable::Simple, &key)
        ));
    }

    #[test]
    fn removed_queue_retires_its_slot_and_a_holder_resolves_a_fresh_one() {
        let operator = QueueOffsetOperator::new();
        let key = CheetahString::from_static_str("topic-1");
        let mut handle =
            operator.queue_offset_handle_for_queue(QueueOffsetTable::Simple, &CheetahString::from("topic"), 1);
        handle.live_slot(&operator).advance(5);

        operator.remove(&CheetahString::from_static_str("topic"), 1);
        assert_eq!(handle.live_slot(&operator).next_offset(), 0);
        handle.live_slot(&operator).advance(1);
        assert_eq!(operator.current_queue_offset(&key), 1);

        operator.set_topic_queue_table(HashMap::new());
        assert_eq!(handle.live_slot(&operator).next_offset(), 0);
        assert_eq!(operator.get_topic_queue_next_offset(&key), Some(0));
    }

    #[test]
    fn queue_handles_share_the_slot_of_their_topic_queue_key() {
        let operator = QueueOffsetOperator::new();
        let topic = CheetahString::from_static_str("topic");
        let key = CheetahString::from_static_str("topic-1");
        operator.set_topic_queue_table(HashMap::from([(key.clone(), 7)]));

        let mut handle = operator.queue_offset_handle_for_queue(QueueOffsetTable::Simple, &topic, 1);
        assert_eq!(handle.live_slot(&operator).next_offset(), 7);
        handle.live_slot(&operator).advance(2);
        assert_eq!(operator.current_queue_offset(&key), 9);

        operator.remove(&topic, 1);
        assert_eq!(handle.live_slot(&operator).next_offset(), 0);
        handle.live_slot(&operator).advance(1);
        assert_eq!(operator.current_queue_offset(&key), 1);
    }

    #[test]
    fn queue_handles_of_topics_longer_than_the_stack_key_use_the_same_key() {
        let operator = QueueOffsetOperator::new();
        let topic = CheetahString::from_string("t".repeat(STACK_QUEUE_KEY_BYTES));
        let key = CheetahString::from_string(format!("{topic}-{}", i32::MIN));

        let mut handle = operator.queue_offset_handle_for_queue(QueueOffsetTable::Simple, &topic, i32::MIN);
        handle.live_slot(&operator).advance(3);

        assert_eq!(operator.current_queue_offset(&key), 3);
    }

    #[test]
    fn cached_handles_share_the_live_slot_and_end_with_the_queue() {
        let operator = QueueOffsetOperator::new();
        let topic = CheetahString::from_static_str("topic");
        assert!(operator.cached_queue_offset_handle(&topic, 2).is_none());
        operator
            .queue_offset_handle_for_queue(QueueOffsetTable::Simple, &topic, 2)
            .live_slot(&operator)
            .advance(4);
        let _ = operator.queue_offset_handle_for_queue(QueueOffsetTable::Simple, &topic, 0);

        let mut cached = operator
            .cached_queue_offset_handle(&topic, 2)
            .expect("a resolved queue");
        assert_eq!(cached.live_slot(&operator).next_offset(), 4);
        assert!(operator.cached_queue_offset_handle(&topic, 1).is_none());
        // Recovery keeps the slot of a queue that stays and retires the others.
        operator.set_topic_queue_table(HashMap::from([(CheetahString::from("topic-2"), 9)]));
        let mut recovered = operator.cached_queue_offset_handle(&topic, 2).expect("the queue stays");
        assert_eq!(recovered.live_slot(&operator).next_offset(), 9);
        assert!(operator.cached_queue_offset_handle(&topic, 0).is_none());

        operator.remove(&topic, 2);
        assert!(operator.cached_queue_offset_handle(&topic, 2).is_none());
        operator.remove(&topic, 0);
        assert!(operator.append_handles.is_empty(), "removed queues leave no entries");
    }

    #[test]
    fn a_handle_resolved_again_after_removal_is_not_cached() {
        let operator = QueueOffsetOperator::new();
        let topic = CheetahString::from_static_str("topic");
        let mut handle = operator.queue_offset_handle_for_queue(QueueOffsetTable::Simple, &topic, 0);
        operator.remove(&topic, 0);

        assert_eq!(handle.live_slot(&operator).next_offset(), 0);
        assert!(
            operator.cached_queue_offset_handle(&topic, 0).is_none(),
            "the next append creates the consume queue again"
        );
    }

    #[test]
    fn queue_ids_outside_the_cache_bound_still_resolve() {
        let operator = QueueOffsetOperator::new();
        let topic = CheetahString::from_static_str("topic");
        for queue_id in [-1, 4096, i32::MAX] {
            operator
                .queue_offset_handle_for_queue(QueueOffsetTable::Simple, &topic, queue_id)
                .live_slot(&operator)
                .advance(1);
            assert!(operator.cached_queue_offset_handle(&topic, queue_id).is_none());
            assert_eq!(operator.current_queue_offset(&topic_queue_key(&topic, queue_id)), 1);
        }
        assert!(operator.append_handles.is_empty());
    }

    #[test]
    fn batch_handles_draw_from_the_batch_table() {
        let operator = QueueOffsetOperator::new();
        let key = CheetahString::from_static_str("batch-topic-0");
        operator.set_batch_topic_queue_table(HashMap::from([(key.clone(), 32)]));

        let mut handle = operator.queue_offset_handle_for_queue(
            QueueOffsetTable::of(CQType::BatchCQ),
            &CheetahString::from("batch-topic"),
            0,
        );
        assert_eq!(handle.live_slot(&operator).next_offset(), 32);
        handle.live_slot(&operator).advance(8);

        assert_eq!(operator.get_batch_queue_offset(&key), 40);
        assert_eq!(operator.get_topic_queue_next_offset(&key), None);
        assert_eq!(QueueOffsetTable::of(CQType::RocksDBCQ), QueueOffsetTable::Simple);
    }
}
