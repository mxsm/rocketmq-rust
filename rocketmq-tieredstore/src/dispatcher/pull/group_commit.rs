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
use crate::dispatcher::TieredDispatchRequest;
use crate::file::{TieredFlatFile, TieredFlatFileStore, CONSUME_QUEUE_UNIT_SIZE};
use crate::provider::TieredStoreProvider;

use super::watermark::Watermark;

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
    pub fn sealed(&self) -> bool {
        self.pending.is_some()
    }

    pub fn reserve(&mut self, size: usize, limit: usize) -> bool {
        if self
            .used
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |used| {
                used.checked_add(size).filter(|n| *n <= limit)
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
            let mut offset = write.log_start;
            let mut request = TieredDispatchRequest {
                topic: signal.topic.clone(),
                queue_id: signal.queue_id,
                queue_offset: 0,
                commit_log_offset: 0,
                message_size: 0,
                tags_code: 0,
                store_timestamp: 0,
                keys: None,
                uniq_key: None,
                offset_id: None,
                sys_flag: 0,
                body: None,
            };
            for (index, msg) in self.messages.iter_mut().enumerate() {
                if index >= self.indexed {
                    request.queue_offset = msg.unit.queue_offset;
                    request.commit_log_offset = msg.unit.commit_log_offset;
                    request.message_size = msg.unit.size;
                    request.tags_code = msg.unit.tags_code;
                    request.store_timestamp = msg.store_timestamp;
                    request.keys = msg.keys.take();
                    request.uniq_key = msg.uniq_key.take();
                    if let Err(err) = files.append_index(&request, offset).await {
                        msg.keys = request.keys.take();
                        msg.uniq_key = request.uniq_key.take();
                        return Err(err);
                    }
                    self.indexed += 1;
                }
                offset += msg.unit.size as u64;
            }
        }
        self.messages.clear();
        self.pending = None;
        self.indexed = 0;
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
