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

use bytes::Bytes;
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

/// A complete encoded CommitLog record and its index fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LocalMessage {
    pub unit: LocalCqUnit,
    pub store_timestamp: i64,
    pub keys: Option<String>,
    pub uniq_key: Option<String>,
    pub bytes: Bytes,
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
