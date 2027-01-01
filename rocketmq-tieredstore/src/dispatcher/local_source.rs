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

//! Local data needed by a queue-based dispatcher. No read falls back to tiered storage.

use bytes::{Bytes, BytesMut};
use rocketmq_store_api::StoreError;

/// A snapshot of the local queue's half-open logical offset range.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalQueueRange {
    pub min_offset: i64,
    pub max_offset: i64,
}

/// Physical location and tag of one local consume queue entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalCqUnit {
    pub queue_offset: i64,
    pub commit_log_offset: i64,
    pub size: i32,
    pub tags_code: i64,
}

/// An encoded CommitLog record and its index fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalMessage {
    pub unit: LocalCqUnit,
    pub store_timestamp: i64,
    pub keys: Option<String>,
    pub uniq_key: Option<String>,
    pub bytes: Bytes,
}

/// Byte range of one property value in a shared key text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LocalKeySpan {
    start: usize,
    end: usize,
}

/// Shared text holding the key values of one upload group.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LocalKeyText {
    text: String,
}

impl LocalKeyText {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push(&mut self, value: &str) -> LocalKeySpan {
        let start = self.text.len();
        self.text.push_str(value);
        LocalKeySpan {
            start,
            end: self.text.len(),
        }
    }

    pub fn get(&self, span: LocalKeySpan) -> Option<&str> {
        self.text.get(span.start..span.end)
    }

    pub fn len(&self) -> usize {
        self.text.len()
    }

    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }

    #[cfg(test)]
    pub(crate) fn capacity(&self) -> usize {
        self.text.capacity()
    }

    /// Releases the text and its allocation.
    pub(crate) fn reset(&mut self) {
        *self = Self::new();
    }

    /// Rolls back to a previously saved length of this same buffer.
    ///
    /// `len` must come from an earlier [`Self::len`] of this buffer, so it is
    /// always a valid UTF-8 boundary. Other values may panic or do nothing.
    pub(crate) fn truncate(&mut self, len: usize) {
        if len <= self.text.len() {
            self.text.truncate(len);
        }
    }
}

/// Index fields of a record read into an upload group. The key values are
/// ranges in the group's [`LocalKeyText`], not copies.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalIndexMessage {
    pub unit: LocalCqUnit,
    pub store_timestamp: i64,
    pub keys: Option<LocalKeySpan>,
    pub uniq_key: Option<LocalKeySpan>,
}

impl LocalIndexMessage {
    pub fn keys<'a>(&self, text: &'a LocalKeyText) -> Option<&'a str> {
        self.keys.and_then(|span| text.get(span))
    }

    pub fn uniq_key<'a>(&self, text: &'a LocalKeyText) -> Option<&'a str> {
        self.uniq_key.and_then(|span| text.get(span))
    }
}

/// Copies records of one queue into an upload buffer.
pub trait LocalRecordReader {
    /// Appends the record to `log` and returns its index fields with empty `bytes`. Returns None
    /// if local retention removed the record.
    ///
    /// The caller discards whatever a missing or rejected record left in `log`.
    fn append(&mut self, unit: &LocalCqUnit, log: &mut BytesMut) -> Result<Option<LocalMessage>, StoreError>;

    /// Appends the record to `log` and returns its index fields with key ranges in `keys`.
    /// Returns None if local retention removed the record.
    ///
    /// Both buffers are append-only: the caller discards whatever a missing or
    /// rejected record left in `log` and rolls `keys` back to the length it
    /// returned before the read.
    fn append_index(
        &mut self,
        unit: &LocalCqUnit,
        log: &mut BytesMut,
        keys: &mut LocalKeyText,
    ) -> Result<Option<LocalIndexMessage>, StoreError> {
        let Some(message) = self.append(unit, log)? else {
            return Ok(None);
        };
        let keys_span = message.keys.as_deref().map(|value| keys.push(value));
        let uniq_key = message.uniq_key.as_deref().map(|value| keys.push(value));
        Ok(Some(LocalIndexMessage {
            unit: message.unit,
            store_timestamp: message.store_timestamp,
            keys: keys_span,
            uniq_key,
        }))
    }
}

struct SingleReads<'a, S: ?Sized>(&'a S);

impl<S: LocalQueueSource + ?Sized> LocalRecordReader for SingleReads<'_, S> {
    fn append(&mut self, unit: &LocalCqUnit, log: &mut BytesMut) -> Result<Option<LocalMessage>, StoreError> {
        let Some(mut message) = self.0.read_message(unit)? else {
            return Ok(None);
        };
        log.extend_from_slice(&std::mem::take(&mut message.bytes));
        Ok(Some(message))
    }
}

/// Synchronous reads of the broker's local consume queues and CommitLog.
pub trait LocalQueueSource: Send + Sync {
    /// Existing local queues, including those without a notification since startup.
    fn queue_ids(&self, _topic: &str) -> Vec<i32> {
        Vec::new()
    }

    /// Returns None if the queue is absent, without creating it.
    fn queue_range(&self, topic: &str, queue_id: i32) -> Option<LocalQueueRange>;

    /// Reads at most `max_count` units from the first available offset at or after `from`.
    /// A batch may end early at a file boundary.
    fn read_units(
        &self,
        topic: &str,
        queue_id: i32,
        from: i64,
        max_count: usize,
    ) -> Result<Vec<LocalCqUnit>, StoreError>;

    /// Retention can remove the physical record after its unit was read.
    /// Return None in that case so the dispatcher can handle the gap.
    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError>;

    /// Opens a reader for records in ascending physical order that all end at or before `end`.
    ///
    /// The dispatcher reads an upload group this way. A source can keep local data open between
    /// two records. It releases that data after the last record before `end`, so a caller that
    /// passes zero never leaves any open. The caller drops the reader before it waits or calls
    /// the source again.
    fn open_reader(&self, _end: i64) -> Box<dyn LocalRecordReader + '_> {
        Box::new(SingleReads(self))
    }

    /// Exclusive physical bound for uploads. Sources without a volatile
    /// tail expose only durable, confirmed entries.
    fn upload_limit(&self) -> i64 {
        i64::MAX
    }

    /// Reuse the broker's CommitLog parser on a retained tiered frame.
    /// The unit's physical position is now relative to the tiered queue.
    /// Synthetic sources without a CommitLog codec can omit the decoder.
    fn decode_index_message(&self, _unit: &LocalCqUnit, _bytes: Bytes) -> Result<Option<LocalMessage>, StoreError> {
        Ok(None)
    }

    /// Returns the lower time boundary within the local range, or zero for an absent queue.
    fn offset_by_time(&self, topic: &str, queue_id: i32, timestamp_millis: i64) -> i64;
}
