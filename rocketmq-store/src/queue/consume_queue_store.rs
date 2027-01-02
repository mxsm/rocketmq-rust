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

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

use crate::append::AppendMessage;
use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::boundary_type::BoundaryType;

use crate::base::dispatch_request::DispatchRequest;
use crate::queue::consume_queue::ConsumeQueueTrait;
use crate::queue::ArcConsumeQueue;
use crate::queue::ConsumeQueueTable;
use crate::queue::CqUnit;

#[trait_variant::make(Send)]
pub trait ConsumeQueueStoreTrait: Sync + Any {
    /// Start the consume queue store
    fn start(&self);

    /// Load from file
    ///
    /// # Returns
    /// `true` if loaded successfully
    fn load(&mut self) -> bool;

    /// Runs the post-destroy hook.
    ///
    /// # Returns
    ///
    /// The local file store always returns `true` without reading or validating
    /// queue files. Use [`Self::load`] to load the queue directories.
    fn load_after_destroy(&self) -> bool;

    /// Recover from file
    async fn recover(&self);

    /// Recovers all queues and reports whether destructive repair completed for every identity.
    ///
    /// The compatibility default invokes the legacy recovery hook but fails closed because an
    /// implementation without an explicit outcome cannot prove that every repair completed.
    async fn recover_with_outcome(&self) -> bool {
        async {
            self.recover().await;
            false
        }
    }

    /// Recover concurrently from file
    ///
    /// # Returns
    /// `true` if recovered successfully
    async fn recover_concurrently(&self) -> bool;

    /// Recover from file with an explicit parallelism bound.
    ///
    /// # Returns
    /// `true` if recovered successfully
    async fn recover_concurrently_with_parallelism(&self, parallelism: usize) -> bool;

    /// Shutdown the consume queue store
    ///
    /// # Returns
    /// `true` if shutdown successfully
    fn shutdown(&self) -> bool;

    /// Destroy all consume queues
    fn destroy(&self);

    /// Attempt to destroy every consume queue without forgetting failed identities.
    ///
    /// # Returns
    /// `true` only when every tracked queue completed namespace removal. The compatibility
    /// default invokes the legacy void method and returns `false` because it cannot prove that
    /// outcome.
    #[must_use]
    fn destroy_with_outcome(&self) -> bool {
        self.destroy();
        false
    }

    /// Attempts to destroy the specified consume queue without reporting completion.
    /// Use [`Self::destroy_queue_with_outcome`] when the caller needs to check
    /// whether queue removal completed.
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue to destroy
    fn destroy_queue(&self, consume_queue: &dyn ConsumeQueueTrait);

    /// Attempt to destroy one consume queue while preserving its retry identity on failure.
    ///
    /// # Returns
    /// `true` only when the queue completed namespace removal. The compatibility default invokes
    /// the legacy void method and returns `false` because it cannot prove that outcome.
    #[must_use]
    fn destroy_queue_with_outcome(&self, consume_queue: &dyn ConsumeQueueTrait) -> bool {
        self.destroy_queue(consume_queue);
        false
    }

    /// Flush cache to file
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue to flush
    /// * `flush_least_pages` - The minimum number of pages to flush
    ///
    /// # Returns
    /// The local store forwards the queue's flush result. For mapped file queues,
    /// `false` means at least one participating queue reported a change to its
    /// durable offset. `true` means none reported a change and can also follow
    /// a logged flush error.
    fn flush(&self, consume_queue: &dyn ConsumeQueueTrait, flush_least_pages: i32) -> bool;

    /// Clean expired data from min physical offset
    ///
    /// # Parameters
    /// * `min_phy_offset` - The minimum physical offset
    async fn clean_expired(&self, min_phy_offset: i64);

    /// Check file integrity
    fn check_self(&self);

    /// Delete expired files ending at min commit log position
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue to clean
    /// * `min_commit_log_pos` - The minimum commit log position
    ///
    /// # Returns
    /// Number of deleted files
    fn delete_expired_file(&self, consume_queue: &dyn ConsumeQueueTrait, min_commit_log_pos: i64) -> i32;

    /// Check if the first file is available
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue to check
    ///
    /// # Returns
    /// `true` if the first file is available
    fn is_first_file_available(&self, consume_queue: &dyn ConsumeQueueTrait) -> bool;

    /// Check if the first file exists
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue to check
    ///
    /// # Returns
    /// `true` if the first file exists
    fn is_first_file_exist(&self, consume_queue: &dyn ConsumeQueueTrait) -> bool;

    /// Roll to next file
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue to roll
    /// * `offset` - The next beginning offset
    ///
    /// # Returns
    /// The beginning offset of the next file
    fn roll_next_file(&self, consume_queue: &dyn ConsumeQueueTrait, offset: i64) -> i64;

    /// Requests truncation of dirty data at `offset_to_truncate`.
    ///
    /// This method returns `()` and provides no completion status. Use
    /// [`Self::truncate_dirty_with_outcome`] when the caller needs a status.
    ///
    /// # Parameters
    /// * `offset_to_truncate` - The offset to truncate
    fn truncate_dirty(&self, offset_to_truncate: i64);

    /// Truncates dirty data and reports whether every queue retained a retryable, contiguous
    /// generation.
    fn truncate_dirty_with_outcome(&self, offset_to_truncate: i64) -> bool {
        self.truncate_dirty(offset_to_truncate);
        false
    }

    /// Apply the dispatched request and build the consume queue
    ///
    /// This function should be idempotent.
    ///
    /// # Parameters
    /// * `consume_queue` - The consume queue
    /// * `request` - The dispatch request
    fn put_message_position_info_wrapper_with_cq(
        &self,
        consume_queue: &mut dyn ConsumeQueueTrait,
        request: &DispatchRequest,
    );

    /// Applies the dispatch request to the consume queue for its topic and queue ID.
    ///
    /// This method returns no completion status. It should be idempotent.
    ///
    /// # Parameters
    /// * `request` - The dispatch request
    fn put_message_position_info_wrapper(&self, request: &DispatchRequest);

    /// Reads encoded consume queue units starting at `start_index`.
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    /// * `start_index` - The start index
    /// * `num` - Number of items to retrieve
    ///
    /// # Returns
    /// The local file store returns up to `num` encoded units. It returns an empty vector if the queue or iterator is
    /// unavailable or if `num` is nonpositive.
    async fn range_query(&self, topic: &CheetahString, queue_id: i32, start_index: i64, num: i32) -> Vec<Bytes>;

    /// Reads the encoded consume queue unit at `start_index`.
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    /// * `start_index` - The index to retrieve
    ///
    /// # Returns
    /// The local file store returns the encoded unit or empty `Bytes` if the queue or unit is missing.
    async fn get(&self, topic: &CheetahString, queue_id: i32, start_index: i64) -> Bytes;

    /// Get the consume queue table
    ///
    /// The table is for reading and iteration. Queues are added and removed only through the
    /// store, which keeps its lookup index in step with the table; a queue inserted directly into
    /// the returned table is not found by the store's lookups.
    ///
    /// # Returns
    /// The consume queue table mapping topics to queues
    fn get_consume_queue_table(&self) -> Arc<ConsumeQueueTable>;

    /// Writes the current offset for the message's topic and queue ID into `msg`.
    /// A separate call to `increase_queue_offset` advances the offset.
    ///
    /// # Parameters
    /// * `msg` - The message
    fn assign_queue_offset(&self, msg: &mut AppendMessage);

    /// Increase queue offset
    ///
    /// # Parameters
    /// * `msg` - The message
    /// * `message_num` - Number of messages
    fn increase_queue_offset(&self, msg: &AppendMessage, message_num: i16);

    /// Increase light message queue offset
    ///
    /// # Parameters
    /// * `queue_key` - The queue key
    /// * `message_num` - Number of messages
    fn increase_lmq_offset(&self, queue_key: &str, message_num: i16);

    /// Get light message queue offset
    ///
    /// # Parameters
    /// * `queue_key` - The queue key
    ///
    /// # Returns
    /// The queue offset
    fn get_lmq_queue_offset(&self, queue_key: &str) -> i64;

    /// Get the number of tracked LMQ topics.
    fn get_lmq_num(&self) -> i32;

    /// Return a point-in-time snapshot of the tracked LMQ topic names.
    fn get_lmq_topic_names(&self) -> Vec<CheetahString>;

    /// Check whether the specified LMQ topic exists.
    fn is_lmq_exist(&self, lmq_topic: &str) -> bool;

    /// Recover offset table by min physical offset
    ///
    /// # Parameters
    /// * `min_phy_offset` - The minimum physical offset
    fn recover_offset_table(&mut self, min_phy_offset: i64);

    /// Replaces the topic queue offset table with the supplied mapping.
    ///
    /// Each key combines the topic name, a hyphen, and the decimal queue ID.
    /// The value is the logical offset for that queue. For example, `orders-0`
    /// and `orders-1` hold offsets for two queues of `orders`.
    fn set_topic_queue_table(&mut self, topic_queue_table: HashMap<CheetahString, i64>);

    /// Clears offset tracking for the specified topic and queue ID.
    ///
    /// The local store removes the simple, batch and LMQ offset entries
    /// and evicts the cached append handle. This method does not destroy
    /// the consume queue or remove it from the consume queue table.
    ///
    /// # Arguments
    /// * `topic` - Topic name.
    /// * `queue_id` - Queue ID whose offsets should be cleared.
    fn remove_topic_queue_table(&mut self, topic: &CheetahString, queue_id: i32);

    /// Get topic queue table
    ///
    /// # Returns
    /// The topic queue table
    fn get_topic_queue_table(&self) -> HashMap<CheetahString, i64>;

    /// Returns a physical offset. The local file store currently ignores
    /// `topic` and `queue_id` and scans all tracked consume queues.
    /// It returns `Some` with the largest physical offset found, or
    /// `Some(-1)` if no queue reports an offset above `-1`.
    fn get_max_phy_offset_in_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<i64>;

    /// Get max offset of specific topic-queueId in topic queue table
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    ///
    /// # Returns
    /// The local file store returns the next logical offset for this topic and queue ID
    /// wrapped in `Some`. A missing entry yields `Some(0)`, the same result as an entry
    /// whose next offset is zero.
    fn get_max_offset(&self, topic: &CheetahString, queue_id: i32) -> Option<i64>;

    /// Get max physical offset across all consume queues
    ///
    /// # Returns
    /// The max physical offset
    fn get_max_phy_offset_in_consume_queue_global(&self) -> i64;

    /// Get min logical offset for a specific topic-queue
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    ///
    /// # Returns
    /// The min logical offset
    fn get_min_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64;

    /// Get max logical offset for a specific topic-queue
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    ///
    /// # Returns
    /// The max logical offset
    fn get_max_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64;

    /// Looks up a logical queue offset using the requested time boundary.
    ///
    /// For a time between records in a single-message queue, `Lower` selects the
    /// next offset and `Upper` selects the preceding offset. The local file store
    /// clamps the result to the current minimum and maximum queue offsets.
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    /// * `timestamp` - The timestamp
    /// * `boundary_type` - Lower or Upper boundary type
    ///
    /// # Returns
    /// The offset (index)
    fn get_offset_in_queue_by_time(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> i64;

    /// Find or create a consume queue
    ///
    /// # Parameters
    /// * `topic` - The topic
    /// * `queue_id` - The queue ID
    ///
    /// # Returns
    /// The consume queue
    fn find_or_create_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> ArcConsumeQueue;

    /// Find the consume queue map for a topic
    ///
    /// # Parameters
    /// * `topic` - The topic
    ///
    /// # Returns
    /// The consume queue map for the topic, or None if not found
    fn find_consume_queue_map(&self, topic: &CheetahString) -> Option<HashMap<i32, ArcConsumeQueue>>;

    /// Get the total size of all consume queues
    ///
    /// # Returns
    /// The total size
    fn get_total_size(&self) -> i64;

    /// Get store time from commit log by consume queue unit
    ///
    /// # Parameters
    /// * `cq_unit` - The consume queue unit
    ///
    /// # Returns
    /// The store time
    fn get_store_time(&self, cq_unit: &CqUnit) -> i64;

    fn as_any(&self) -> &dyn Any;
    fn as_any_mut(&mut self) -> &mut dyn Any;
}
