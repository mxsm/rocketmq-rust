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

//! Logical reads and queue metadata projections. Backend objects stay inside Store.

use super::*;
use crate::base::message_store_reader::MessageStoreReader;

/// Backend queue inventory used by Broker administration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConsumeQueueStatistics {
    pub lite_queues: i32,
    pub consume_queues: i32,
}

/// Broker message-read and logical-offset capability set.
#[trait_variant::make(Send)]
pub trait BrokerReadStore: MessageStoreAccess {
    fn is_message_in_cold_area(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        queue_offset: i64,
    ) -> bool {
        MessageStoreReader::is_message_in_cold_area(self.message_store(), group, topic, queue_id, queue_offset)
    }

    fn pickup_store_timestamp(&self, offset: i64, size: i32) -> i64 {
        MessageStoreReader::pickup_store_timestamp(self.message_store(), offset, size)
    }

    fn get_lmq_max_offset(&self, topic: &CheetahString) -> i64 {
        let offset = MessageStoreReader::lmq_queue_offset(self.message_store(), topic);
        if offset > 0 {
            offset
        } else {
            self.get_max_offset_in_queue(topic, 0)
        }
    }

    fn is_lmq_exist(&self, topic: &CheetahString) -> bool {
        MessageStoreReader::contains_lmq(self.message_store(), topic) || self.get_max_offset_in_queue(topic, 0) > 0
    }

    fn get_lmq_topic_names(&self) -> Vec<CheetahString> {
        MessageStoreReader::get_lmq_topic_names(self.message_store())
    }

    async fn get_message(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
        message_filter: Option<ArcMessageFilter>,
    ) -> Option<GetMessageResult> {
        MessageStoreReader::get_message(
            self.message_store(),
            group,
            topic,
            queue_id,
            offset,
            max_msg_nums,
            message_filter,
        )
    }

    #[allow(clippy::too_many_arguments, reason = "preserves the Store read contract")]
    async fn get_message_with_size_limit(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
        max_total_msg_size: i32,
        message_filter: Option<ArcMessageFilter>,
    ) -> Option<GetMessageResult> {
        MessageStoreReader::get_message_with_size_limit(
            self.message_store(),
            group,
            topic,
            queue_id,
            offset,
            max_msg_nums,
            max_total_msg_size,
            message_filter,
        )
    }

    async fn query_message(
        &self,
        topic: &CheetahString,
        key: &CheetahString,
        max_num: i32,
        begin: i64,
        end: i64,
    ) -> Option<QueryMessageResult> {
        MessageStoreReader::query_message(self.message_store(), topic, key, max_num, begin, end)
    }

    async fn query_message_with_options(&self, request: &QueryMessageRequest) -> Option<QueryMessageResult> {
        MessageStoreReader::query_message_with_options(self.message_store(), request)
    }

    fn get_max_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        MessageStoreReader::get_max_offset_in_queue(self.message_store(), topic, queue_id)
    }

    fn get_max_offset_in_queue_committed(&self, topic: &CheetahString, queue_id: i32, committed: bool) -> i64 {
        MessageStoreReader::get_max_offset_in_queue_committed(self.message_store(), topic, queue_id, committed)
    }

    fn get_min_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        MessageStoreReader::get_min_offset_in_queue(self.message_store(), topic, queue_id)
    }

    fn get_commit_log_offset_in_queue(&self, topic: &CheetahString, queue_id: i32, consume_queue_offset: i64) -> i64 {
        MessageStoreReader::get_commit_log_offset_in_queue(self.message_store(), topic, queue_id, consume_queue_offset)
    }

    async fn get_offset_in_queue_by_time_async(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
    ) -> Result<i64, crate::store_error::StoreError> {
        MessageStoreReader::get_offset_in_queue_by_time_async(self.message_store(), topic, queue_id, timestamp)
    }

    fn get_offset_in_queue_by_time(&self, topic: &CheetahString, queue_id: i32, timestamp: i64) -> i64 {
        MessageStoreReader::get_offset_in_queue_by_time(self.message_store(), topic, queue_id, timestamp)
    }

    fn get_offset_in_queue_by_time_with_boundary(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> i64 {
        MessageStoreReader::get_offset_in_queue_by_time_with_boundary(
            self.message_store(),
            topic,
            queue_id,
            timestamp,
            boundary_type,
        )
    }

    async fn get_offset_in_queue_by_time_with_boundary_async(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> Result<i64, crate::store_error::StoreError> {
        MessageStoreReader::get_offset_in_queue_by_time_with_boundary_async(
            self.message_store(),
            topic,
            queue_id,
            timestamp,
            boundary_type,
        )
    }

    fn look_message_by_offset(&self, commit_log_offset: i64) -> Option<MessageExt> {
        MessageStoreReader::look_message_by_offset(self.message_store(), commit_log_offset)
    }

    fn look_message_by_offset_with_size(&self, commit_log_offset: i64, size: i32) -> Option<MessageExt> {
        MessageStoreReader::look_message_by_offset_with_size(self.message_store(), commit_log_offset, size)
    }

    fn look_stored_message_by_offset(&self, commit_log_offset: i64) -> Option<rocketmq_model::message::StoredMessage> {
        MessageStoreReader::look_stored_message_by_offset(self.message_store(), commit_log_offset)
    }

    fn look_stored_message_by_offset_with_size(
        &self,
        commit_log_offset: i64,
        size: i32,
    ) -> Option<rocketmq_model::message::StoredMessage> {
        MessageStoreReader::look_stored_message_by_offset_with_size(self.message_store(), commit_log_offset, size)
    }

    fn select_one_message_by_offset(&self, commit_log_offset: i64) -> Option<SelectMappedBufferResult> {
        MessageStoreReader::select_one_message_by_offset(self.message_store(), commit_log_offset)
    }

    fn select_one_message_by_offset_with_size(
        &self,
        commit_log_offset: i64,
        msg_size: i32,
    ) -> Option<SelectMappedBufferResult> {
        MessageStoreReader::select_one_message_by_offset_with_size(self.message_store(), commit_log_offset, msg_size)
    }

    fn get_timing_message_count(&self, topic: &CheetahString) -> i64 {
        MessageStoreReader::get_timing_message_count(self.message_store(), topic)
    }

    fn get_max_phy_offset(&self) -> i64 {
        MessageStoreEngine::get_max_phy_offset(self.message_store())
    }

    fn get_min_phy_offset(&self) -> i64 {
        MessageStoreEngine::get_min_phy_offset(self.message_store())
    }

    fn get_earliest_message_time(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        MessageStoreReader::get_earliest_message_time(self.message_store(), topic, queue_id)
    }

    fn get_earliest_message_time_store(&self) -> i64 {
        MessageStoreReader::get_earliest_message_time_store(self.message_store())
    }

    fn get_message_store_timestamp(&self, topic: &CheetahString, queue_id: i32, consume_queue_offset: i64) -> i64 {
        MessageStoreReader::get_message_store_timestamp(self.message_store(), topic, queue_id, consume_queue_offset)
    }

    async fn get_message_store_timestamp_async(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        consume_queue_offset: i64,
    ) -> Result<i64, crate::store_error::StoreError> {
        MessageStoreReader::get_message_store_timestamp_async(
            self.message_store(),
            topic,
            queue_id,
            consume_queue_offset,
        )
    }

    fn get_message_total_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        MessageStoreReader::get_message_total_in_queue(self.message_store(), topic, queue_id)
    }

    fn now(&self) -> u64 {
        MessageStoreEngine::now(self.message_store())
    }

    fn check_in_mem_by_consume_offset(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        consume_offset: i64,
        batch_size: i32,
    ) -> bool {
        MessageStoreReader::check_in_mem_by_consume_offset(
            self.message_store(),
            topic,
            queue_id,
            consume_offset,
            batch_size,
        )
    }

    fn check_in_store_by_consume_offset(&self, topic: &CheetahString, queue_id: i32, consume_offset: i64) -> bool {
        MessageStoreReader::check_in_store_by_consume_offset(self.message_store(), topic, queue_id, consume_offset)
    }

    fn dispatch_behind_bytes(&self) -> i64 {
        MessageStoreEngine::dispatch_behind_bytes(self.message_store())
    }

    fn get_flushed_where(&self) -> i64 {
        MessageStoreEngine::get_flushed_where(self.message_store())
    }

    fn get_confirm_offset(&self) -> i64 {
        MessageStoreEngine::get_confirm_offset(self.message_store())
    }

    fn is_os_page_cache_busy(&self) -> bool {
        MessageStoreEngine::is_os_page_cache_busy(self.message_store())
    }

    fn put_message_preflight(&self) -> PutMessagePreflight {
        MessageStoreEngine::put_message_preflight(self.message_store())
    }

    fn health_snapshot(&self) -> StoreHealthSnapshot {
        MessageStoreEngine::health_snapshot(self.message_store())
    }

    /// Health snapshot with only the parts in `scope`, for per-request callers.
    fn scoped_health_snapshot(&self, scope: rocketmq_store_api::StoreHealthScope) -> StoreHealthSnapshot {
        MessageStoreEngine::scoped_health_snapshot(self.message_store(), scope)
    }

    fn lock_time_millis(&self) -> i64 {
        MessageStoreEngine::lock_time_millis(self.message_store())
    }

    fn is_transient_store_pool_deficient(&self) -> bool {
        MessageStoreEngine::is_transient_store_pool_deficient(self.message_store())
    }

    fn get_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        MessageStoreEngine::get_consume_queue(self.message_store(), topic, queue_id)
    }

    fn find_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        MessageStoreEngine::find_consume_queue(self.message_store(), topic, queue_id)
    }

    fn get_broker_stats_manager(&self) -> Option<&Arc<BrokerStatsManager>> {
        MessageStoreEngine::get_broker_stats_manager(self.message_store())
    }

    fn current_broker_role(&self) -> BrokerRole {
        MessageStoreEngine::current_broker_role(self.message_store())
    }

    fn data_read_ahead_enabled(&self) -> bool {
        MessageStoreEngine::data_read_ahead_enabled(self.message_store())
    }

    fn get_store_checkpoint(&self) -> &StoreCheckpoint {
        MessageStoreEngine::get_store_checkpoint(self.message_store())
    }

    fn get_running_flags(&self) -> &RunningFlags {
        MessageStoreEngine::get_running_flags(self.message_store())
    }

    fn is_sync_disk_flush(&self) -> bool {
        MessageStoreEngine::is_sync_disk_flush(self.message_store())
    }

    fn is_sync_master(&self) -> bool {
        MessageStoreEngine::is_sync_master(self.message_store())
    }

    fn get_data(&self, offset: i64, size: i32, byte_buffer: &mut BytesMut) -> bool {
        MessageStoreEngine::get_data(self.message_store(), offset, size, byte_buffer)
    }

    fn get_master_flushed_offset(&self) -> i64 {
        MessageStoreEngine::get_master_flushed_offset(self.message_store())
    }

    fn get_broker_init_max_offset(&self) -> i64 {
        MessageStoreEngine::get_broker_init_max_offset(self.message_store())
    }

    fn get_state_machine_version(&self) -> i64 {
        MessageStoreEngine::get_state_machine_version(self.message_store())
    }

    fn state_machine_version_view(&self) -> StateMachineVersionView {
        MessageStoreEngine::state_machine_version_view(self.message_store())
    }

    fn remain_transient_store_buffer_numbs(&self) -> i32 {
        MessageStoreEngine::remain_transient_store_buffer_numbs(self.message_store())
    }

    fn remain_how_many_data_to_commit(&self) -> i64 {
        MessageStoreEngine::remain_how_many_data_to_commit(self.message_store())
    }

    fn remain_how_many_data_to_flush(&self) -> i64 {
        MessageStoreEngine::remain_how_many_data_to_flush(self.message_store())
    }

    fn is_shutdown(&self) -> bool {
        MessageStoreEngine::is_shutdown(self.message_store())
    }

    fn get_timer_message_store(&self) -> Option<&Arc<TimerMessageStore>> {
        MessageStoreEngine::get_timer_message_store(self.message_store())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::store_runtime_config::StoreRuntimeConfig;
    use crate::message_store::local_file_message_store::LocalFileMessageStore;
    use crate::queue::consume_queue_store::ConsumeQueueStoreTrait;
    use rocketmq_model::common::config::TopicConfig;

    fn read_lmq(store: &impl BrokerReadStore, topic: &CheetahString) -> (i64, bool, Vec<CheetahString>) {
        (
            store.get_lmq_max_offset(topic),
            store.is_lmq_exist(topic),
            store.get_lmq_topic_names(),
        )
    }

    #[test]
    fn logical_read_capability_observes_lmq_updates_without_exposing_backend_objects() {
        let directory = tempfile::tempdir().unwrap();
        let config = MessageStoreConfig {
            store_path_root_dir: directory.path().to_string_lossy().as_ref().into(),
            enable_lmq: true,
            timer_wheel_enable: false,
            ..Default::default()
        };
        let mut store = LocalFileMessageStore::new(
            Arc::new(config),
            rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1).unwrap(),
            Arc::new(StoreRuntimeConfig::default()),
            Arc::new(dashmap::DashMap::<CheetahString, Arc<TopicConfig>>::new()),
            None,
            false,
            crate::runtime::test_service_context("read-capability-lmq"),
        )
        .unwrap()
        .unwrap();
        store.wire_owned_root_dependencies().unwrap();
        let topic = CheetahString::from_static_str("%LMQ%parent%child");
        assert_eq!(read_lmq(&store, &topic), (0, false, Vec::new()));
        let queue_store = MessageStoreEngine::get_queue_store(&store)
            .downcast_ref::<crate::queue::local_file_consume_queue_store::ConsumeQueueStore>()
            .unwrap();
        queue_store.increase_lmq_offset(&format!("{topic}-0"), 7);
        assert_eq!(read_lmq(&store, &topic), (7, true, vec![topic.clone()]));
        let counts = MessageStoreReader::consume_queue_statistics(&store);
        assert_eq!(counts.lite_queues, 1);
        assert_eq!(counts.consume_queues, 1);
        let queue = BrokerReadStore::find_consume_queue(&store, &CheetahString::from("ordinary"), 2).unwrap();
        assert_eq!(queue.read().get_queue_id(), 2);
        assert_eq!(MessageStoreReader::consume_queue_statistics(&store).consume_queues, 2);
        assert_eq!(BrokerReadStore::pickup_store_timestamp(&store, 0, 0), -1);
    }
}
