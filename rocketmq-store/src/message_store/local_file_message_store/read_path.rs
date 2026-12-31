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

use super::*;
use rocketmq_store_local::mapped_file::ResidencyCheck;

/// Returns how many bytes a reader may be behind the CommitLog end while its messages still count as in memory:
/// `accessMessageInMemoryMaxRatio` percent of the physical memory, as in RocketMQ Java.
pub(super) fn in_memory_read_distance(message_store_config: &MessageStoreConfig) -> i64 {
    ((*TOTAL_PHYSICAL_MEMORY_SIZE as f64) * (message_store_config.access_message_in_memory_max_ratio as f64 / 100.0))
        as i64
}

pub(super) fn estimate_in_mem_by_commit_offset(
    offset_py: i64,
    max_offset_py: i64,
    message_store_config: &Arc<MessageStoreConfig>,
) -> bool {
    (max_offset_py - offset_py) <= in_memory_read_distance(message_store_config)
}

pub(super) fn is_the_batch_full(
    size_py: i32,
    unit_batch_num: i32,
    max_msg_nums: i32,
    max_msg_size: i64,
    buffer_total: i32,
    message_total: i32,
    is_in_mem: bool,
    message_store_config: &Arc<MessageStoreConfig>,
) -> bool {
    if buffer_total == 0 || message_total == 0 {
        return false;
    }

    if message_total + unit_batch_num > max_msg_nums {
        return true;
    }

    if buffer_total as i64 + size_py as i64 > max_msg_size {
        return true;
    }

    if is_in_mem {
        if (buffer_total + size_py) as u64 > message_store_config.max_transfer_bytes_on_message_in_memory {
            return true;
        }

        message_total as u64 > message_store_config.max_transfer_count_on_message_in_memory - 1
    } else {
        if (buffer_total + size_py) as u64 > message_store_config.max_transfer_bytes_on_message_in_disk {
            return true;
        }

        message_total as u64 > message_store_config.max_transfer_count_on_message_in_disk - 1
    }
}

impl LocalFileMessageStore {
    /// Page-cache residency is consumed only by cold-data flow control and by a tiered store that
    /// reads remotely when local data is not in memory. Without either, a read does not ask the
    /// kernel, matching RocketMQ Java's `ColdDataCheckService::isDataInPageCache`.
    pub(super) fn read_path_residency_check(&self) -> ResidencyCheck {
        #[cfg(feature = "tieredstore")]
        let tiered_needs_residency = self
            .tiered_store
            .as_ref()
            .is_some_and(|tiered_store| tiered_store.reads_by_local_page_cache_residency());
        #[cfg(not(feature = "tieredstore"))]
        let tiered_needs_residency = false;
        if self.message_store_config.cold_data_flow_control_enable || tiered_needs_residency {
            ResidencyCheck::Probe
        } else {
            ResidencyCheck::AssumeResident
        }
    }

    pub(crate) fn apply_runtime_index_safety(&self, result: &mut QueryMessageResult) {
        self.apply_runtime_index_safety_at(result, self.current_index_safe_offset());
    }

    pub(crate) fn apply_runtime_index_safety_at(&self, result: &mut QueryMessageResult, index_safe_offset: i64) {
        let index_runtime = self.message_index_runtime.snapshot();
        let safety = self.composition.query().index_safety_with_runtime(
            index_runtime.enabled,
            index_runtime.incomplete,
            index_safe_offset,
            self.get_confirm_offset(),
        );
        result.set_index_query_safety(safety.safe, safety.safe_offset, safety.confirm_offset);
    }

    pub(super) async fn read_messages(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
        message_filter: Option<ArcMessageFilter>,
    ) -> Option<GetMessageResult> {
        self.read_messages_with_size_limit(
            group,
            topic,
            queue_id,
            offset,
            max_msg_nums,
            MAX_PULL_MSG_SIZE,
            message_filter,
        )
        .await
    }

    #[allow(
        unused_assignments,
        reason = "preserve the legacy status transition matrix while moving the read path"
    )]
    pub(super) async fn read_messages_with_size_limit(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
        max_total_msg_size: i32,
        message_filter: Option<ArcMessageFilter>,
    ) -> Option<GetMessageResult> {
        let lifecycle_state = self.lifecycle_state();
        if lifecycle_state == LocalStoreState::Shutdown || lifecycle_state.is_recovering() {
            warn!("message store is not available, so getMessage is forbidden");
            return None;
        }

        if self.shutdown.load(Ordering::Relaxed) {
            warn!("message store has shutdown, so getMessage is forbidden");
            return None;
        }

        if !self.running_flags.is_readable() {
            warn!(
                "message store is not readable, so getMessage is forbidden {}",
                self.running_flags.get_flag_bits()
            );
            return None;
        }
        let topic_config = self.get_topic_config(topic);
        let policy = get_delete_policy_arc_mut(topic_config.as_ref());
        if policy == CleanupPolicy::COMPACTION && self.message_store_config.enable_compaction {
            if let Some(result) = self
                .compaction_store
                .get_message(group, topic, queue_id, offset, max_msg_nums, max_total_msg_size)
                .await
            {
                return Some(result);
            }
        }
        let begin_time = Instant::now();
        let residency = self.read_path_residency_check();
        let cold_data_flow_control = self.message_store_config.cold_data_flow_control_enable;

        let mut status = GetMessageStatus::NoMessageInQueue;

        #[cfg(feature = "tieredstore")]
        let mut local_residency = TieredLocalResidency::Missing;

        let mut next_begin_offset = offset;
        let mut min_offset = 0;
        let mut max_offset = 0;
        let result_capacity = (max_msg_nums.max(0) as usize).min(self.message_store_config.max_msgs_num_batch.max(1));
        let mut get_result = GetMessageResult::new_result_size(result_capacity);
        let max_offset_py = self.commit_log.get_max_offset();
        let consume_queue = self.find_consume_queue(topic, queue_id);
        if let Some(consume_queue) = consume_queue {
            let consume_queue = consume_queue.read();
            min_offset = consume_queue.get_min_offset_in_queue();
            max_offset = consume_queue.get_max_offset_in_queue();
            if max_offset == 0 {
                status = GetMessageStatus::NoMessageInQueue;
                next_begin_offset = self.next_offset_correction(offset, 0);
            } else if offset < min_offset {
                status = GetMessageStatus::OffsetTooSmall;
                next_begin_offset = self.next_offset_correction(offset, min_offset);
            } else if offset == max_offset {
                status = GetMessageStatus::OffsetOverflowOne;
                next_begin_offset = self.next_offset_correction(offset, offset);
            } else if offset > max_offset {
                status = GetMessageStatus::OffsetOverflowBadly;
                next_begin_offset = self.next_offset_correction(offset, max_offset);
            } else {
                let max_filter_message_size = self
                    .message_store_config
                    .max_filter_message_size
                    .max(max_msg_nums * consume_queue.get_unit_size());
                let disk_fall_recorded = self.message_store_config.disk_fall_recorded;
                let mut max_pull_size = max_total_msg_size.max(100);
                if max_pull_size > MAX_PULL_MSG_SIZE {
                    warn!(
                        "The max pull size is too large maxPullSize={} topic={} queueId={}",
                        max_pull_size, topic, queue_id
                    );
                    max_pull_size = MAX_PULL_MSG_SIZE;
                }
                status = GetMessageStatus::NoMatchedMessage;
                let mut max_phy_offset_pulling = 0;
                let mut cq_file_num = 0;
                // The first queue offset past the filter window, as in Java: a pull reads the units
                // whose distance from `offset` stays below `max_filter_message_size` bytes.
                let filter_window_end = offset.saturating_add(
                    i64::from(max_filter_message_size) / i64::from(consume_queue.get_unit_size().max(1)),
                );
                let mut select_count = max_msg_nums;
                let mut read_rest_of_window = false;
                let mut message_reader = self.commit_log.message_reader(residency);
                while (read_rest_of_window || get_result.buffer_total_size() <= 0)
                    && next_begin_offset < max_offset
                    && cq_file_num < self.message_store_config.travel_cq_file_num_when_get_message
                {
                    read_rest_of_window = false;
                    cq_file_num += 1;
                    let buffer_consume_queue = consume_queue.iterate_from_with_count(next_begin_offset, select_count);
                    if buffer_consume_queue.is_none() {
                        status = GetMessageStatus::OffsetFoundNull;
                        next_begin_offset = self.next_offset_correction(
                            next_begin_offset,
                            self.consume_queue_store
                                .roll_next_file(consume_queue.as_ref(), next_begin_offset),
                        );
                        warn!(
                            "consumer request topic: {}, offset: {}, minOffset: {}, maxOffset: {}, but access logic \
                             queue failed. Correct nextBeginOffset to {}",
                            topic, offset, min_offset, max_offset, next_begin_offset
                        );
                        break;
                    }
                    let mut next_phy_file_start_offset = i64::MIN;
                    let Some(mut buffer_consume_queue) = buffer_consume_queue else {
                        break;
                    };
                    let mut selection_exhausted = false;
                    let mut units_read = 0;
                    loop {
                        if next_begin_offset >= max_offset {
                            break;
                        }
                        if let Some(cq_unit) = buffer_consume_queue.next() {
                            units_read += 1;
                            let offset_py = cq_unit.pos;
                            let size_py = cq_unit.size;
                            let is_in_mem =
                                estimate_in_mem_by_commit_offset(offset_py, max_offset_py, &self.message_store_config);
                            if (cq_unit.queue_offset - offset) * consume_queue.get_unit_size() as i64
                                >= max_filter_message_size as i64
                            {
                                break;
                            }
                            let get_result_ref = &mut get_result;
                            if is_the_batch_full(
                                size_py,
                                cq_unit.batch_num as i32,
                                max_msg_nums,
                                max_pull_size as i64,
                                get_result_ref.buffer_total_size(),
                                get_result_ref.message_count(),
                                is_in_mem,
                                &self.message_store_config,
                            ) {
                                break;
                            }
                            if get_result_ref.buffer_total_size() >= max_pull_size {
                                break;
                            }
                            max_phy_offset_pulling = offset_py;
                            next_begin_offset = cq_unit.queue_offset + cq_unit.batch_num as i64;
                            if next_phy_file_start_offset != i64::MIN && offset_py < next_phy_file_start_offset {
                                continue;
                            }

                            if let Some(filter) = message_filter.as_ref() {
                                if !filter.is_matched_by_consume_queue(
                                    cq_unit.get_valid_tags_code_as_long(),
                                    cq_unit.cq_ext_unit.as_ref(),
                                ) {
                                    if get_result_ref.buffer_total_size() == 0 {
                                        status = GetMessageStatus::NoMatchedMessage;
                                    }
                                    continue;
                                }
                            }

                            let requires_payload = message_filter
                                .as_ref()
                                .is_some_and(|filter| filter.requires_commit_log_payload());
                            // Both transfer modes select from the mapping: a read-only mapping yields
                            // an owner-backed range and a writable one a copy of the message. Either
                            // avoids the per-message positional read of a file-range selection.
                            let selected = message_reader.get_message(offset_py, size_py);
                            let Some(select_result) = selected else {
                                if get_result_ref.buffer_total_size() == 0 {
                                    status = GetMessageStatus::MessageWasRemoving;
                                }
                                next_phy_file_start_offset = self.commit_log.roll_next_file(offset_py);
                                continue;
                            };
                            let in_cache = select_result.is_in_cache();
                            #[cfg(feature = "tieredstore")]
                            {
                                local_residency = match (local_residency, in_cache) {
                                    (TieredLocalResidency::Missing, true) => TieredLocalResidency::Memory,
                                    (TieredLocalResidency::Memory, true) => TieredLocalResidency::Memory,
                                    _ => TieredLocalResidency::Disk,
                                };
                            }
                            if cold_data_flow_control {
                                self.commit_log.get_cold_data_check_service().observe_message_residency(
                                    group,
                                    topic,
                                    queue_id,
                                    cq_unit.queue_offset,
                                    in_cache,
                                );
                            }
                            if cold_data_flow_control
                                && !is_sys_consumer_group_for_no_cold_read_limit(group)
                                && !in_cache
                            {
                                get_result_ref.set_cold_data_sum(get_result_ref.cold_data_sum() + size_py as i64);
                            }

                            if let Some(filter) = message_filter.as_ref() {
                                let message = requires_payload.then(|| select_result.get_buffer());
                                if !filter.is_matched_by_commit_log(message, None) {
                                    if get_result_ref.buffer_total_size() == 0 {
                                        status = GetMessageStatus::NoMatchedMessage;
                                    }
                                    continue;
                                }
                            }
                            self.store_stats_service
                                .get_message_transferred_msg_count()
                                .fetch_add(cq_unit.batch_num as usize, Ordering::Relaxed);
                            get_result.add_message(
                                select_result,
                                cq_unit.queue_offset as u64,
                                cq_unit.batch_num as i32,
                            );
                            status = GetMessageStatus::Found;
                            next_phy_file_start_offset = i64::MIN;
                        } else {
                            selection_exhausted = true;
                            break;
                        }
                    }
                    // The first selection holds `max_msg_nums` units, while Java iterates the rest of
                    // the consume queue file up to the end of the filter window. When that selection
                    // ran out before the batch filled, for example because the filter skipped units,
                    // read the rest of the window without counting it as a traveled file, whether or
                    // not some units matched. Otherwise a filtered consumer gets only the matches
                    // among `max_msg_nums` units per pull. A selection with fewer units reached the
                    // end of its file, where Java's iteration stops too.
                    if selection_exhausted
                        && select_count == max_msg_nums
                        && units_read == select_count
                        && get_result.message_count() < max_msg_nums
                        && next_begin_offset < filter_window_end
                        && next_begin_offset < max_offset
                    {
                        select_count = i32::try_from(filter_window_end - next_begin_offset).unwrap_or(i32::MAX);
                        cq_file_num -= 1;
                        read_rest_of_window = true;
                    }
                }
                if disk_fall_recorded {
                    let fall_behind = max_offset_py - max_phy_offset_pulling;
                    if let Some(broker_stats_manager) = self.broker_stats_manager.as_ref() {
                        broker_stats_manager.record_disk_fall_behind_size(group, topic, queue_id, fall_behind);
                    } else {
                        warn!("disk fall behind recording is enabled but BrokerStatsManager is not initialized");
                    }
                }
                let diff = max_offset_py - max_phy_offset_pulling;
                get_result.set_suggest_pulling_from_slave(diff > in_memory_read_distance(&self.message_store_config));
            }
        } else {
            status = GetMessageStatus::NoMatchedLogicQueue;
            next_begin_offset = self.next_offset_correction(offset, 0);
        }

        let mut result = get_result;
        result.set_status(Some(status));
        result.set_next_begin_offset(next_begin_offset);
        result.set_max_offset(max_offset);
        result.set_min_offset(min_offset);

        #[cfg(feature = "tieredstore")]
        if let Some(tiered_store) = self.tiered_store.as_ref().filter(|store| {
            let probe = if matches!(
                status,
                GetMessageStatus::OffsetOverflowOne | GetMessageStatus::OffsetOverflowBadly
            ) && store.may_have_object_suffix(topic, queue_id, max_offset)
            {
                GetMessageStatus::OffsetFoundNull
            } else {
                status
            };
            store.should_try_get_message(probe, local_residency)
        }) {
            let tiered = match tiered_store
                .get_message(
                    group,
                    topic,
                    queue_id,
                    offset,
                    max_msg_nums,
                    max_total_msg_size,
                    message_filter,
                    local_residency != TieredLocalResidency::Missing,
                )
                .await
            {
                Ok(result) => result,
                Err(error) => {
                    warn!(topic = %topic, queue_id, offset, error = %error, "fatal tiered read failure");
                    return None;
                }
            };
            let routed = crate::tieredstore::route_tiered_read(offset, result, tiered);
            if routed.skipped_gap {
                tiered_store.metrics().record_event(TieredStoreEvent::ReadGapSkip);
            }
            result = routed.result;
            status = result.status().unwrap_or(status);
        }

        if GetMessageStatus::Found == status {
            self.store_stats_service
                .get_message_times_total_found()
                .fetch_add(1, Ordering::Relaxed);
        } else {
            self.store_stats_service
                .get_message_times_total_miss()
                .fetch_add(1, Ordering::Relaxed);
        }
        let elapsed_time = begin_time.elapsed().as_millis() as u64;
        self.store_stats_service.set_get_message_entire_time_max(elapsed_time);

        Some(result)
    }

    /*    async fn get_message_with_size_limit_async(
        &self,
        group: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
        max_total_msg_size: i32,
        message_filter: &dyn MessageFilter,
    ) -> Result<GetMessageResult, StoreError> {

    }*/

    pub(super) async fn query_messages(
        &self,
        topic: &CheetahString,
        key: &CheetahString,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
    ) -> Option<QueryMessageResult> {
        let mut query_message_result = QueryMessageResult::default();
        self.apply_runtime_index_safety(&mut query_message_result);
        let index_safety = rocketmq_store_local::message_store::query::IndexQuerySafety {
            safe: query_message_result.index_query_safe,
            safe_offset: query_message_result.index_safe_phyoffset,
            confirm_offset: query_message_result.index_confirm_phyoffset,
        };
        let mut last_query_msg_time = end_timestamp;
        for i in 1..3 {
            let mut query_offset_result =
                self.index_service
                    .query_offset(topic, key, max_num, begin_timestamp, end_timestamp);
            if query_offset_result.get_phy_offsets().is_empty() {
                break;
            }

            query_offset_result.get_phy_offsets_mut().sort();
            // Repeated Keys can index the same record more than once.
            query_offset_result.get_phy_offsets_mut().dedup();

            query_message_result.index_last_update_timestamp = query_offset_result.get_index_last_update_timestamp();
            query_message_result.index_last_update_phyoffset = query_offset_result.get_index_last_update_phyoffset();
            let phy_offsets = query_offset_result.get_phy_offsets();
            for (m, offset) in phy_offsets.iter().copied().enumerate() {
                // An index offset identifies one message, not the remaining
                // CommitLog segment. Returning the tail leaks adjacent Topics
                // and duplicates records when multiple offsets share a segment.
                let result = self.select_one_message_by_offset(offset);
                if m == 0 {
                    let timestamp = result
                        .as_ref()
                        .and_then(|record| record.try_get_buffer().ok())
                        .and_then(|frame| rocketmq_protocol::message::frame::frame_store_timestamp(frame).ok());
                    if let Some(timestamp) = timestamp {
                        last_query_msg_time = timestamp;
                    } else {
                        warn!("index query returned unreadable message offset {offset}");
                    }
                }
                if let Some(sbr) = result {
                    query_message_result.add_message(sbr);
                }
            }
            if query_message_result.buffer_total_size > 0 {
                break;
            }
            if last_query_msg_time < begin_timestamp {
                break;
            }
        }

        #[cfg(feature = "tieredstore")]
        if let Some(tiered) = self.tiered_store.as_ref().filter(|tiered| {
            query_message_result.message_maped_list.len() < max_num.max(0) as usize && tiered.should_try_query(true)
        }) {
            let local = !query_message_result.message_maped_list.is_empty();
            // Ask for the full limit. Up to every local hit can also be present in the tiered index.
            let fetched = tiered
                .query_message(topic, key, max_num, begin_timestamp, end_timestamp, local)
                .await;
            let object_topic = tiered
                .inner()
                .config()
                .object_storage
                .as_ref()
                .is_some_and(|config| config.topics.contains_key(topic.as_str()));
            if let Err(error) = crate::tieredstore::merge_tiered_query(
                &mut query_message_result,
                fetched,
                max_num as usize,
                object_topic,
            ) {
                warn!(topic = %topic, error = %error, "fatal tiered query failure");
                return None;
            }
            if !local && !query_message_result.message_maped_list.is_empty() {
                self.apply_runtime_index_safety(&mut query_message_result);
                return Some(query_message_result);
            }
        }

        if self
            .composition
            .query()
            .should_record_degradation(query_message_result.buffer_total_size == 0, index_safety)
        {
            self.background_index_query_degradation_total
                .fetch_add(1, Ordering::Relaxed);
        }

        Some(query_message_result)
    }

    /*async fn query_message_async(
        &self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin: i64,
        end: i64,
    ) -> Result<QueryMessageResult, StoreError> {

    }*/
}

impl MessageStoreReader for LocalFileMessageStore {
    fn is_message_in_cold_area(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        queue_offset: i64,
    ) -> bool {
        self.commit_log
            .get_cold_data_check_service()
            .is_msg_in_cold_area(group, topic, queue_id, queue_offset)
    }

    fn pickup_store_timestamp(&self, offset: i64, size: i32) -> i64 {
        self.commit_log.pickup_store_timestamp(offset, size)
    }

    fn lmq_queue_offset(&self, topic: &CheetahString) -> i64 {
        self.consume_queue_store.get_lmq_queue_offset(&format!("{topic}-0"))
    }

    fn contains_lmq(&self, topic: &CheetahString) -> bool {
        self.consume_queue_store.is_lmq_exist(topic.as_str())
    }

    fn get_lmq_topic_names(&self) -> Vec<CheetahString> {
        self.consume_queue_store.get_lmq_topic_names()
    }

    fn consume_queue_statistics(&self) -> ConsumeQueueStatistics {
        let table = self.consume_queue_store.get_consume_queue_table();
        let consume_queues = table.lock().values().map(|queues| queues.len() as i32).sum();
        ConsumeQueueStatistics {
            lite_queues: self.consume_queue_store.get_lmq_num(),
            consume_queues,
        }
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
        self.read_messages(group, topic, queue_id, offset, max_msg_nums, message_filter)
            .await
    }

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
        self.read_messages_with_size_limit(
            group,
            topic,
            queue_id,
            offset,
            max_msg_nums,
            max_total_msg_size,
            message_filter,
        )
        .await
    }

    fn get_max_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        self.get_max_offset_in_queue_committed(topic, queue_id, true)
    }

    fn get_max_offset_in_queue_committed(&self, topic: &CheetahString, queue_id: i32, committed: bool) -> i64 {
        if committed {
            let queue = self.consume_queue_store.find_or_create_consume_queue(topic, queue_id);
            let queue = queue.read();
            queue.get_max_offset_in_queue()
        } else {
            self.consume_queue_store
                .get_max_offset(topic, queue_id)
                .unwrap_or_default()
        }
    }

    #[inline]
    fn get_min_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        #[cfg(feature = "tieredstore")]
        if let Some(tiered_min) = self
            .tiered_store
            .as_ref()
            .and_then(|tiered| tiered.consume_queue_min_offset(topic.as_str(), queue_id))
        {
            let Some(queue) = self.get_consume_queue(topic, queue_id) else {
                return tiered_min;
            };
            let queue = queue.read();
            let local = queue.get_min_offset_in_queue()..queue.get_max_offset_in_queue();
            return crate::tieredstore::merged_queue_min(local, tiered_min);
        }
        self.consume_queue_store.get_min_offset_in_queue(topic, queue_id)
    }

    fn get_commit_log_offset_in_queue(&self, topic: &CheetahString, queue_id: i32, consume_queue_offset: i64) -> i64 {
        self.get_consume_queue(topic, queue_id)
            .and_then(|consume_queue| {
                consume_queue
                    .read()
                    .get(consume_queue_offset)
                    .map(|cq_unit| cq_unit.pos)
            })
            .unwrap_or_default()
    }

    fn get_offset_in_queue_by_time(&self, topic: &CheetahString, queue_id: i32, timestamp: i64) -> i64 {
        self.get_offset_in_queue_by_time_with_boundary(topic, queue_id, timestamp, BoundaryType::Lower)
    }

    fn get_offset_in_queue_by_time_with_boundary(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> i64 {
        self.consume_queue_store
            .get_offset_in_queue_by_time(topic, queue_id, timestamp, boundary_type)
    }

    async fn get_offset_in_queue_by_time_async(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
    ) -> Result<i64, StoreError> {
        self.get_offset_in_queue_by_time_with_boundary_async(topic, queue_id, timestamp, BoundaryType::Lower)
            .await
    }

    async fn get_offset_in_queue_by_time_with_boundary_async(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> Result<i64, StoreError> {
        #[cfg(feature = "tieredstore")]
        if let Some(tiered_store) = self.tiered_store.as_ref() {
            // The tiered copy trails the local queue and answers with its own end for later times.
            // Only times before the local range need it, whatever the storage level.
            if self.should_try_tiered_offset_by_time(topic, queue_id, timestamp)
                && tiered_store.should_try_offset_by_time(true)
            {
                if let Some(offset) = tiered_store
                    .offset_by_time(topic, queue_id, timestamp, boundary_type)
                    .await?
                {
                    return Ok(offset);
                }
            }
        }

        Ok(self.get_offset_in_queue_by_time_with_boundary(topic, queue_id, timestamp, boundary_type))
    }

    fn select_one_message_by_offset(&self, commit_log_offset: i64) -> Option<SelectMappedBufferResult> {
        if commit_log_offset < 0 {
            return None;
        }
        let prefix = self.commit_log.get_message(commit_log_offset, 4)?;
        let size = i32::from_be_bytes(prefix.try_get_buffer().ok()?.try_into().ok()?);
        if size <= 0 {
            return None;
        }
        commit_log_offset.checked_add(i64::from(size))?;
        self.commit_log.get_message(commit_log_offset, size)
    }

    fn select_one_message_by_offset_with_size(
        &self,
        commit_log_offset: i64,
        msg_size: i32,
    ) -> Option<SelectMappedBufferResult> {
        self.commit_log.get_message(commit_log_offset, msg_size)
    }

    fn get_timing_message_count(&self, topic: &CheetahString) -> i64 {
        if let Some(timer_message_store) = self.timer_message_store.as_ref() {
            timer_message_store.timer_metrics.get_timing_count(topic)
        } else {
            0
        }
    }

    fn get_earliest_message_time(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        let local = self
            .get_consume_queue(topic, queue_id)
            .and_then(|queue| queue.read().get_earliest_unit_and_store_time())
            .map_or(-1, |(_, timestamp)| timestamp);
        #[cfg(feature = "tieredstore")]
        if let Some(timestamp) = self
            .tiered_store
            .as_ref()
            .and_then(|tiered| tiered.earliest_message_timestamp(topic.as_str(), queue_id))
        {
            return if local < 0 { timestamp } else { local.min(timestamp) };
        }
        local
    }

    fn get_earliest_message_time_store(&self) -> i64 {
        let min_phy_offset = self.get_min_phy_offset();

        //Rust not support DLedgerCommitLog
        /*if (this.getCommitLog() instanceof DLedgerCommitLog) {
            minPhyOffset += DLedgerEntry.BODY_OFFSET;
        }*/

        let mut size = MessageDecoder::MESSAGE_STORE_TIMESTAMP_POSITION + 8;
        match self.broker_config.broker_ip1.to_string().parse::<IpAddr>() {
            Ok(result) if result.is_ipv6() => {
                size = MessageDecoder::MESSAGE_STORE_TIMESTAMP_POSITION + 20;
            }
            Ok(_) => {}
            Err(error) => {
                warn!("failed to parse broker_ip1 when computing earliest message time: {error}");
            }
        }
        self.commit_log.pickup_store_timestamp(min_phy_offset, size as i32)
    }

    fn get_message_store_timestamp(&self, topic: &CheetahString, queue_id: i32, consume_queue_offset: i64) -> i64 {
        if let Some(logic_queue) = self.get_consume_queue(topic, queue_id) {
            if let Some(cq) = logic_queue.read().get_cq_unit_and_store_time(consume_queue_offset) {
                return cq.1;
            }
        }
        -1
    }

    async fn get_message_store_timestamp_async(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        consume_queue_offset: i64,
    ) -> Result<i64, StoreError> {
        if let Some(logic_queue) = self.get_consume_queue(topic, queue_id) {
            if let Some(cq) = logic_queue.read().get_cq_unit_and_store_time(consume_queue_offset) {
                return Ok(cq.1);
            }
        }
        #[cfg(feature = "tieredstore")]
        if let Some(tiered_store) = self.tiered_store.as_ref() {
            return tiered_store
                .message_timestamp(topic, queue_id, consume_queue_offset)
                .await;
        }
        Ok(-1)
    }

    fn get_message_total_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        if let Some(logic_queue) = self.get_consume_queue(topic, queue_id) {
            return logic_queue.read().get_message_total_in_queue();
        }
        0
    }

    async fn query_message(
        &self,
        topic: &CheetahString,
        key: &CheetahString,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
    ) -> Option<QueryMessageResult> {
        self.query_messages(topic, key, max_num, begin_timestamp, end_timestamp)
            .await
    }

    async fn query_message_with_options(&self, request: &QueryMessageRequest) -> Option<QueryMessageResult> {
        let key = request.legacy_backend_key();
        self.query_messages(&request.topic, &key, request.max_num, request.begin, request.end)
            .await
    }

    fn check_in_mem_by_consume_offset(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        consume_offset: i64,
        batch_size: i32,
    ) -> bool {
        let consume_queue = self.consume_queue_store.find_or_create_consume_queue(topic, queue_id);
        let consume_queue = consume_queue.read();
        let first_cqitem = consume_queue.get(consume_offset);
        let Some(cq) = first_cqitem.as_ref() else {
            return false;
        };
        let start_offset_py = cq.pos;
        if batch_size <= 1 {
            let size = cq.size;
            return self.check_in_mem_by_commit_offset(start_offset_py, size);
        }
        let Some(last_cqitem) = consume_queue.get(consume_offset + batch_size as i64) else {
            let size = cq.size;
            return self.check_in_mem_by_commit_offset(start_offset_py, size);
        };
        let end_offset_py = last_cqitem.pos;
        let size = (end_offset_py - start_offset_py) + last_cqitem.size as i64;
        self.check_in_mem_by_commit_offset(start_offset_py, size as i32)
    }

    fn check_in_store_by_consume_offset(&self, topic: &CheetahString, queue_id: i32, consume_offset: i64) -> bool {
        let commit_log_offset = self.get_commit_log_offset_in_queue(topic, queue_id, consume_offset);
        commit_log_offset >= self.commit_log.get_min_offset()
    }
}

#[cfg(all(test, feature = "tieredstore"))]
mod tiered_routing_tests {
    use rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy;
    use rocketmq_tieredstore::TieredStorageLevel;
    use rocketmq_tieredstore::TieredStoreConfig;
    use tempfile::TempDir;

    use super::*;

    const TOPIC: &str = "ranges";

    async fn store_with_ranges(root: &TempDir, level: TieredStorageLevel, local_min: usize) -> LocalFileMessageStore {
        let config = MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            ha_listen_port: 0,
            flush_disk_type: FlushDiskType::AsyncFlush,
            timer_wheel_enable: false,
            tiered_store_config: Some(TieredStoreConfig {
                storage_level: level,
                store_path_root_dir: root.path().join("tiered"),
                delete_file_enable: false,
                read_ahead_cache_enable: false,
                ..TieredStoreConfig::default()
            }),
            ..MessageStoreConfig::default()
        };
        if level.enabled() {
            let seed = crate::tieredstore::History::new(config.tiered_store_config.clone().unwrap());
            for offset in 0..21 {
                seed.append(TOPIC, offset, Bytes::from(vec![offset as u8; 128]), 0, 1, None)
                    .await;
            }
            seed.persist().await;
        }
        let mut store = LocalFileMessageStore::try_new(
            Arc::new(config),
            MicroBatchPolicy::disabled(1).unwrap(),
            Arc::new(StoreRuntimeConfig::default()),
            Arc::new(DashMap::new()),
            None,
            false,
            crate::runtime::test_service_context("tiered-routing"),
        )
        .unwrap()
        .unwrap();
        store.wire_owned_root_dependencies().unwrap();
        store.init().await.unwrap();
        assert!(store.load().await);
        store.start().await.unwrap();
        if let Some(tiered) = store.tiered_store.as_ref() {
            tiered.shutdown().await.unwrap();
        }
        write_local_range(&mut store, TOPIC, local_min).await;
        store
    }

    async fn write_local_range(store: &mut LocalFileMessageStore, name: &'static str, local_min: usize) {
        let end = 60.max(local_min + 1);
        let topic = CheetahString::from_static_str(name);
        let mut positions = Vec::new();
        for offset in 0..end {
            let mut msg = crate::append::test_message();
            msg.message_mut().set_topic(topic.clone());
            msg.metadata_mut().queue_id = 0;
            msg.message_mut().set_body(Some(Bytes::from(vec![offset as u8; 64])));
            let result = store.put_message(msg).await;
            assert_eq!(result.put_message_status(), PutMessageStatus::PutOk);
            positions.push(result.append_message_result().unwrap().wrote_offset);
        }
        store.try_flush().unwrap();
        assert!(
            store
                .reput_message_service
                .notify_handle()
                .wait_until_dispatched(Duration::from_secs(10))
                .await
        );
        let queue = store.find_consume_queue(&topic, 0).unwrap();
        queue.read().correct_min_offset(positions[local_min]);
        assert_eq!(queue.read().get_min_offset_in_queue(), local_min as i64);
        assert_eq!(queue.read().get_max_offset_in_queue(), end as i64);
    }

    #[tokio::test]
    async fn times_that_are_not_tiered_yet_come_from_the_local_queue() {
        // The tier ends at offset 21, the local queue at 60.
        for level in [
            TieredStorageLevel::NotInDisk,
            TieredStorageLevel::NotInMem,
            TieredStorageLevel::Force,
        ] {
            let root = tempfile::tempdir().unwrap();
            let mut store = store_with_ranges(&root, level, 0).await;
            let topic = CheetahString::from_static_str(TOPIC);
            let last = store.get_message_store_timestamp(&topic, 0, 59);
            let upper = store
                .get_offset_in_queue_by_time_with_boundary_async(&topic, 0, last, BoundaryType::Upper)
                .await;
            let lower = store.get_offset_in_queue_by_time_async(&topic, 0, last + 1).await;
            assert_eq!((upper.unwrap(), lower.unwrap()), (59, 60), "{level:?}");
            store.shutdown().await;
        }
    }

    #[tokio::test]
    async fn tiered_minimum_preserves_the_local_cleanup_boundary() {
        let root = tempfile::tempdir().unwrap();
        let mut store = store_with_ranges(&root, TieredStorageLevel::NotInDisk, 100).await;
        let topic = CheetahString::from_static_str(TOPIC);
        assert_eq!(store.get_min_offset_in_queue(&topic, 0), 0);
        assert_eq!(store.consume_queue_store.get_min_offset_in_queue(&topic, 0), 100);
        assert_eq!(pull(&store, 21).await.next_begin_offset(), 100);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_minimum_includes_the_earliest_committed_timestamp() {
        let root = tempfile::tempdir().unwrap();
        let mut store = store_with_ranges(&root, TieredStorageLevel::Force, 100).await;
        let topic = CheetahString::from_static_str(TOPIC);
        assert!(store.get_message_store_timestamp(&topic, 0, 100) > 1);
        assert_eq!(store.get_earliest_message_time(&topic, 0), 1);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_minimum_without_a_tiered_queue_keeps_local_values() {
        let root = tempfile::tempdir().unwrap();
        let mut store = store_with_ranges(&root, TieredStorageLevel::NotInMem, 0).await;
        write_local_range(&mut store, "local-only", 7).await;
        let topic = CheetahString::from_static_str("local-only");
        let first = store.get_message_store_timestamp(&topic, 0, 7);
        assert!(first > 0);
        assert_eq!(store.get_min_offset_in_queue(&topic, 0), 7);
        assert_eq!(store.get_earliest_message_time(&topic, 0), first);
        assert_eq!(store.get_earliest_message_time(&topic, 1), -1);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_minimum_with_tiering_disabled_keeps_local_values() {
        let root = tempfile::tempdir().unwrap();
        let mut store = store_with_ranges(&root, TieredStorageLevel::Disable, 5).await;
        assert!(store.tiered_store.is_none());
        let topic = CheetahString::from_static_str(TOPIC);
        assert_eq!(store.get_min_offset_in_queue(&topic, 0), 5);
        assert_eq!(
            store.get_earliest_message_time(&topic, 0),
            store.get_message_store_timestamp(&topic, 0, 5)
        );
        store.shutdown().await;
    }

    async fn pull(store: &LocalFileMessageStore, offset: i64) -> GetMessageResult {
        store
            .get_message(&"group".into(), &TOPIC.into(), 0, offset, 1, None)
            .await
            .unwrap()
    }

    async fn cross_gap(level: TieredStorageLevel) {
        let root = tempfile::tempdir().unwrap();
        let mut store = store_with_ranges(&root, level, 42).await;
        let mut samples = Vec::new();
        for offset in [20, 21, 30, 59] {
            let result = pull(&store, offset).await;
            samples.push((offset, result.status().unwrap(), result.next_begin_offset()));
        }
        assert_eq!(
            samples,
            [
                (20, GetMessageStatus::Found, 21),
                (21, GetMessageStatus::OffsetTooSmall, 42),
                (30, GetMessageStatus::OffsetTooSmall, 42),
                (59, GetMessageStatus::Found, 60),
            ]
        );
        let mut delivered = Vec::new();
        let mut next = 0;
        while next < 60 {
            let result = pull(&store, next).await;
            assert!(result.next_begin_offset() > next, "no progress at {next}");
            if next == 21 {
                assert_eq!(result.status(), Some(GetMessageStatus::OffsetTooSmall));
                assert_eq!(result.next_begin_offset(), 42);
            } else {
                assert_eq!(result.status(), Some(GetMessageStatus::Found));
                assert_eq!(result.message_queue_offset(), &[next as u64]);
                assert!(result.message_mapped_list()[0]
                    .get_buffer()
                    .windows(64)
                    .any(|bytes| bytes == [next as u8; 64]));
                delivered.push(next);
            }
            next = result.next_begin_offset();
        }
        assert_eq!(delivered, (0..21).chain(42..60).collect::<Vec<_>>());
        assert_eq!(pull(&store, 60).await.next_begin_offset(), 60);
        assert_eq!(pull(&store, 61).await.next_begin_offset(), 60);
        assert_eq!(
            store
                .tiered_store
                .as_ref()
                .unwrap()
                .metrics()
                .event_total(TieredStoreEvent::ReadGapSkip),
            3
        );
        store.shutdown().await;
    }

    #[tokio::test]
    async fn not_in_disk_crosses_the_gap() {
        cross_gap(TieredStorageLevel::NotInDisk).await;
    }

    #[tokio::test]
    async fn not_in_mem_crosses_the_gap() {
        cross_gap(TieredStorageLevel::NotInMem).await;
    }

    #[tokio::test]
    async fn force_does_not_hide_the_local_suffix() {
        cross_gap(TieredStorageLevel::Force).await;
    }

    #[tokio::test]
    async fn recoverable_tiered_read_failure_keeps_a_valid_local_result() {
        let root = tempfile::tempdir().unwrap();
        let mut store = store_with_ranges(&root, TieredStorageLevel::Force, 0).await;
        let tiered = pull(&store, 10).await;
        assert_eq!(tiered.message_mapped_list()[0].get_buffer(), &[10; 128]);
        std::fs::remove_file(
            store
                .tiered_store
                .as_ref()
                .unwrap()
                .inner()
                .tiered_data_root()
                .unwrap()
                .join("ranges/0/COMMIT_LOG/cfcd208400000000000000000000"),
        )
        .unwrap();
        let local = pull(&store, 10).await;
        assert_eq!(local.status(), Some(GetMessageStatus::Found));
        assert_eq!(local.message_queue_offset(), &[10]);
        assert_eq!(local.next_begin_offset(), 11);
        assert!(local.message_mapped_list()[0]
            .get_buffer()
            .windows(64)
            .any(|bytes| bytes == [10; 64]));
        store.shutdown().await;
    }
}
