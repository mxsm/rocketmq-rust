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

use bytes::{BufMut, Bytes, BytesMut};
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;

use crate::config::TieredStoreConfig;
use crate::dispatcher::local_source::LocalMessage;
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
    messages: Vec<LocalMessage>,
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

    pub fn release(&mut self, size: usize) {
        self.bytes -= size;
        self.used.fetch_sub(size, Ordering::AcqRel);
    }

    pub fn push(&mut self, message: LocalMessage) {
        self.oldest.get_or_insert_with(Instant::now);
        self.messages.push(message);
    }

    fn seal(&mut self, log_start: u64) -> Result<(), StoreError> {
        let invalid = || crate::error::state_corrupted(StoreOperation::AppendDerived);
        let queue_start = self.messages.first().ok_or_else(invalid)?.unit.queue_offset;
        if log_start.saturating_add(self.bytes as u64) > i64::MAX as u64 {
            return Err(invalid());
        }
        let mut log = BytesMut::with_capacity(self.bytes);
        let mut queue = BytesMut::with_capacity(self.len() * CONSUME_QUEUE_UNIT_SIZE);
        let mut earliest = i64::MAX;
        let mut latest = i64::MIN;
        for message in &mut self.messages {
            queue.put_i64((log_start + log.len() as u64) as i64);
            queue.put_i32(message.unit.size);
            queue.put_i64(message.unit.tags_code);
            log.extend_from_slice(&message.bytes);
            // Release local mapped-file leases before provider I/O or retries.
            message.bytes = Bytes::new();
            earliest = earliest.min(message.store_timestamp);
            latest = latest.max(message.store_timestamp);
        }
        self.pending = Some(BatchWrite {
            log_start,
            queue_start,
            log: log.freeze(),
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
