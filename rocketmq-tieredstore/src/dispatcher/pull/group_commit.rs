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

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;

use crate::config::TieredStoreConfig;
use crate::dispatcher::local_source::{LocalCqUnit, LocalIndexMessage, LocalKeyText, LocalRecordReader};
use crate::file::{TieredFlatFile, TieredFlatFileStore, CONSUME_QUEUE_UNIT_SIZE};
use crate::provider::TieredStoreProvider;

use super::watermark::Watermark;

/// As in FlatMessageFile, time rolls apply only to the commit log. A busy
/// queue below the minimum size keeps its tail open even after the interval.
pub(crate) fn time_roll_due(config: &TieredStoreConfig, now: i64, earliest: i64, size: u64) -> bool {
    size >= config.commit_log_rolling_min_size
        && earliest != i64::MAX
        && now >= earliest
        && Duration::from_millis(now.abs_diff(earliest)) >= config.commit_log_rolling_interval
}

/// Owns the byte reservation even while the provider is backing off.
pub(super) struct GroupCommit {
    used: Arc<AtomicUsize>,
    bytes: usize,
    oldest: Option<Instant>,
    // Index fields only. The records follow each other in `log`, whose length
    // equals `bytes` until the group is sealed. The key values of every record
    // live in one shared text.
    messages: Vec<LocalIndexMessage>,
    keys: LocalKeyText,
    key_mark: usize,
    log: BytesMut,
    pending: Option<BatchWrite>,
    indexed: usize,
}

pub(crate) struct BatchWrite {
    pub log_start: u64,
    pub queue_start: i64,
    pub log: Bytes,
    pub queue: Bytes,
    pub earliest: i64,
    pub latest: i64,
    pub phase: WritePhase,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum WritePhase {
    New,
    Log,
    Queue,
    Committed,
}

impl GroupCommit {
    pub fn new(used: Arc<AtomicUsize>) -> Self {
        Self {
            used,
            bytes: 0,
            oldest: None,
            messages: Vec::new(),
            keys: LocalKeyText::new(),
            key_mark: 0,
            log: BytesMut::new(),
            pending: None,
            indexed: 0,
        }
    }

    pub fn deadline(&self, timeout: Duration) -> Option<Instant> {
        self.oldest.and_then(|t| t.checked_add(timeout))
    }

    pub fn len(&self) -> usize {
        self.messages.len()
    }
    pub fn size(&self) -> usize {
        self.bytes
    }
    pub fn can_coalesce(&self, high: i64, limit: usize) -> bool {
        self.pending.is_none()
            && self.messages.first().is_some_and(|first| {
                usize::try_from(high.saturating_sub(first.unit.queue_offset)).is_ok_and(|count| count < limit)
            })
    }

    pub fn sealed(&self) -> bool {
        self.pending.is_some()
    }

    /// A single message above the limit is admitted while nothing else is
    /// buffered. Otherwise its queue could never continue.
    pub fn reserve(&mut self, size: usize, limit: usize) -> bool {
        if self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(size).filter(|n| *n <= limit || used == 0)
            })
            .is_err()
        {
            return false;
        }
        self.bytes += size;
        true
    }

    /// Undoes `reserve`, together with anything read into that space.
    pub fn release(&mut self, size: usize) {
        self.bytes -= size;
        self.used.fetch_sub(size, Ordering::AcqRel);
        self.keys.truncate(self.key_mark);
        if self.bytes == 0 {
            // An idle or waiting queue keeps no buffer or key storage.
            self.log = BytesMut::new();
            self.keys.reset();
        } else {
            self.log.truncate(self.bytes);
        }
    }

    /// Allocates once for the records about to be read instead of growing per record.
    pub fn make_room(&mut self, size: usize) {
        self.log.reserve(size);
    }

    /// Reads a record into the space that `reserve` admitted last.
    pub fn read(
        &mut self,
        reader: &mut dyn LocalRecordReader,
        unit: &LocalCqUnit,
    ) -> Result<Option<LocalIndexMessage>, StoreError> {
        self.key_mark = self.keys.len();
        reader.append_index(unit, &mut self.log, &mut self.keys)
    }

    /// The bytes read since the last `push`.
    pub fn unpushed(&self, size: usize) -> &[u8] {
        let start = self.bytes.saturating_sub(size);
        self.log.get(start..).unwrap_or_default()
    }

    pub fn push(&mut self, message: LocalIndexMessage) {
        self.oldest.get_or_insert_with(Instant::now);
        self.messages.push(message);
    }

    fn seal(&mut self, log_start: u64) -> Result<(), StoreError> {
        let invalid = || crate::error::state_corrupted(StoreOperation::AppendDerived);
        let queue_start = self.messages.first().ok_or_else(invalid)?.unit.queue_offset;
        if log_start.saturating_add(self.bytes as u64) > i64::MAX as u64 {
            return Err(invalid());
        }
        if self.log.len() != self.bytes {
            return Err(invalid());
        }
        let mut queue = BytesMut::with_capacity(self.len() * CONSUME_QUEUE_UNIT_SIZE);
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;
        let mut position = log_start;
        for message in &self.messages {
            let mut unit = [0; CONSUME_QUEUE_UNIT_SIZE];
            unit[..8].copy_from_slice(&(position as i64).to_be_bytes());
            unit[8..12].copy_from_slice(&message.unit.size.to_be_bytes());
            unit[12..].copy_from_slice(&message.unit.tags_code.to_be_bytes());
            queue.extend_from_slice(&unit);
            position += message.unit.size as u64;
            earliest = earliest.min(message.store_timestamp);
            latest = latest.max(message.store_timestamp);
        }
        self.pending = Some(BatchWrite {
            log_start,
            queue_start,
            log: std::mem::take(&mut self.log).freeze(),
            queue: queue.freeze(),
            earliest,
            latest,
            phase: WritePhase::New,
        });
        Ok(())
    }

    pub async fn commit<P: TieredStoreProvider>(
        &mut self,
        signal: &Watermark,
        file: &TieredFlatFile<P>,
        files: &TieredFlatFileStore<P>,
        config: &TieredStoreConfig,
    ) -> Result<(), StoreError> {
        if self.pending.is_none() {
            self.seal(file.commit_log_append_offset())?;
        }
        let write = self
            .pending
            .as_mut()
            .ok_or_else(|| crate::error::state_corrupted(StoreOperation::AppendDerived))?;
        file.append_group(write).await?;
        if config.message_index_enable {
            files
                .append_index_group(
                    &signal.topic,
                    signal.queue_id,
                    write.log_start,
                    &self.messages,
                    &self.keys,
                    &mut self.indexed,
                )
                .await?;
        }
        if let Some(first) = self.messages.first() {
            files.record_group_latency(&signal.topic, signal.queue_id, first.store_timestamp);
        }
        self.indexed = 0;
        self.messages.clear();
        self.pending = None;
        self.oldest = None;
        self.release(self.bytes);
        Ok(())
    }
}

impl Drop for GroupCommit {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_batch_releases_the_shared_key_storage() {
        let used = Arc::new(AtomicUsize::new(0));
        let mut batch = GroupCommit::new(used.clone());
        assert!(batch.reserve(16_384, usize::MAX));
        batch.key_mark = batch.keys.len();
        let span = batch.keys.push(&"k".repeat(16_000));
        assert_eq!(batch.keys.get(span).unwrap().len(), 16_000);
        batch.release(16_384);
        assert_eq!((batch.size(), used.load(Ordering::Acquire)), (0, 0));
        assert_eq!((batch.keys.len(), batch.keys.capacity()), (0, 0));
    }

    #[test]
    fn rejected_first_record_releases_the_shared_key_storage() {
        let used = Arc::new(AtomicUsize::new(0));
        let mut batch = GroupCommit::new(used.clone());
        assert!(batch.reserve(8, usize::MAX));
        batch.key_mark = batch.keys.len();
        let _ = batch.keys.push(&"k".repeat(100));
        // A rejected read discards the whole first record, like `lost` in the scheduler.
        batch.release(8);
        assert_eq!((batch.size(), batch.len()), (0, 0));
        assert_eq!(batch.keys.capacity(), 0);
    }
}
