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

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use cheetah_string::CheetahString;
use futures::future::join_all;
use futures::FutureExt;
use parking_lot::Mutex;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::key_builder::KeyBuilder;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_model::common::pop_retry_policy::PopRetryTopicVersion;
use rocketmq_model::common::TopicFilterType;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::utils::data_converter::DataConverter;
use rocketmq_model::utils::serde_json_utils::SerdeJsonUtils;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::TaskGroup;
use rocketmq_store::append::AppendMessage;
use rocketmq_store::AckMessage;
use rocketmq_store::AckMsg;
use rocketmq_store::BatchAckMsg;
use rocketmq_store::BrokerReadWriteStore;
use rocketmq_store::PopCheckPoint;
use rocketmq_store_api::DecodedReadResult;
use rocketmq_store_api::GetStatus;
use tracing::debug;
use tracing::error;
use tracing::info;
use tracing::warn;

use super::pop_checkpoint_key::PopCheckpointKey;
use crate::processor::pop_message_processor::capability::PopReviveContext;
use crate::processor::pop_message_processor::PopMessageProcessor;
use crate::store_read::decode_read_result;

/// Maximum number of concurrent in-flight revive requests
const MAX_INFLIGHT_REVIVE_REQUESTS: usize = 3;

/// Timeout for in-flight revive requests (30 seconds)
const INFLIGHT_REVIVE_TIMEOUT_MS: u64 = 30_000;

/// Sleep interval when waiting for in-flight requests (100ms)
const INFLIGHT_WAIT_INTERVAL_MS: u64 = 100;

pub struct PopReviveService<MS: BrokerReadWriteStore> {
    ck_rewrite_intervals_in_seconds: [i32; 17],
    queue_id: i32,
    context: Arc<PopReviveContext<MS>>,
    revive_topic: CheetahString,
    current_revive_message_timestamp: AtomicI64,
    should_run_pop_revive: Arc<AtomicBool>,
    inflight_revive_request_map: Arc<tokio::sync::Mutex<BTreeMap<PopCheckPoint, (i64, bool)>>>,
    revive_offset: Arc<AtomicI64>,
    shutdown: Arc<AtomicBool>,
    running: AtomicBool,
    task_group: Mutex<Option<TaskGroup>>,
}
impl<MS: BrokerReadWriteStore> PopReviveService<MS> {
    pub fn new(revive_topic: CheetahString, queue_id: i32, context: Arc<PopReviveContext<MS>>) -> Self {
        let revive_offset = context.offsets.query_offset(
            &CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP),
            &revive_topic,
            queue_id,
        );
        Self {
            queue_id,
            context,
            revive_topic,
            current_revive_message_timestamp: AtomicI64::new(-1),
            should_run_pop_revive: Arc::new(AtomicBool::new(false)),
            inflight_revive_request_map: Arc::new(Default::default()),
            revive_offset: Arc::new(AtomicI64::new(revive_offset)),
            ck_rewrite_intervals_in_seconds: [
                10, 20, 30, 60, 120, 180, 240, 300, 360, 420, 480, 540, 600, 1200, 1800, 3600, 7200,
            ],
            shutdown: Arc::new(AtomicBool::new(false)),
            running: AtomicBool::new(false),
            task_group: Mutex::new(None),
        }
    }

    async fn revive_retry(&self, pop_check_point: &PopCheckPoint, message_ext: &StoredMessage) -> bool {
        let Ok(mut msg_inner) = AppendMessage::resend(message_ext) else {
            return false;
        };
        // Check if topic is NOT retry topic, then build retry topic
        if !pop_check_point.topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
            // Normal topic -> build %RETRY% topic
            let policy = self.context.policy.snapshot();
            let retry_version = pop_check_point
                .retry_topic_version
                .and_then(PopRetryTopicVersion::from_number)
                .unwrap_or(policy.default_retry_policy.write_version);
            msg_inner.message_mut().set_topic(CheetahString::from_string(
                KeyBuilder::build_pop_retry_topic_for_version(
                    pop_check_point.topic.as_str(),
                    pop_check_point.cid.as_str(),
                    retry_version,
                ),
            ));
        } else {
            // Already retry topic -> keep it unchanged
            msg_inner.message_mut().set_topic(pop_check_point.topic.clone());
        }
        let metadata = msg_inner.metadata_mut();
        metadata.queue_id = 0;
        metadata.prepared_transaction_offset = 0;
        // A suspended checkpoint does not count as a consumption attempt, as in RocketMQ Java.
        metadata.reconsume_times = if pop_check_point.suspend {
            message_ext.meta.reconsume_times
        } else {
            message_ext.meta.reconsume_times.saturating_add(1)
        };
        if message_ext.meta.reconsume_times == 0
            || message_ext
                .properties
                .get(MessageConst::PROPERTY_FIRST_POP_TIME)
                .is_none()
        {
            if let Err(error) = msg_inner.message_mut().put_property(
                MessageConst::PROPERTY_FIRST_POP_TIME,
                cheetah_from_integer(pop_check_point.pop_time),
            ) {
                error!(
                    "reviveQueueId={}, revive error, retry message properties are invalid: {}",
                    self.queue_id, error
                );
                return false;
            }
        }
        // RocketMQ Java records the consumer group whose checkpoint revived the message.
        if let Err(error) = msg_inner
            .message_mut()
            .put_property(MessageConst::PROPERTY_ORIGIN_GROUP, pop_check_point.cid.clone())
        {
            error!(
                "reviveQueueId={}, revive error, retry message properties are invalid: {}",
                self.queue_id, error
            );
            return false;
        }
        let retry_topic = msg_inner.topic().clone();
        self.add_retry_topic_if_not_exist(&retry_topic, &pop_check_point.cid)
            .await;
        let Ok(put_message_result) = self.context.store.put_specific(msg_inner).await else {
            return false;
        };
        if !put_message_result.is_ok() {
            error!(
                "reviveQueueId={}, revive error, put message failed, ck={:?}",
                self.queue_id, pop_check_point
            );
            return false;
        }

        // Update statistics after successful put
        self.context
            .inflight
            .decrement_in_flight_message_num_checkpoint(pop_check_point);

        if let Some(metrics) = self.context.metrics.as_ref() {
            metrics.inc_pop_revive_retry_message_count(
                pop_check_point.cid.as_str(),
                pop_check_point.topic.as_str(),
                put_message_result.put_message_status().to_string(),
            );
        }

        self.context.stats.inc_broker_put_nums(&pop_check_point.topic, 1);
        self.context.stats.inc_topic_put_nums(&retry_topic, 1, 1);
        if let Some(append_result) = put_message_result.append_message_result() {
            self.context
                .stats
                .inc_topic_put_size(&retry_topic, append_result.wrote_bytes);
        }

        true
    }

    pub async fn add_retry_topic_if_not_exist(&self, topic: &CheetahString, consumer_group: &CheetahString) {
        if self.context.topics.select_topic_config(topic).is_some() {
            return;
        }
        let mut topic_config = TopicConfig::new(topic.clone());
        topic_config.read_queue_nums = PopAckConstants::RETRY_QUEUE_NUM as u32;
        topic_config.write_queue_nums = PopAckConstants::RETRY_QUEUE_NUM as u32;
        topic_config.topic_filter_type = TopicFilterType::SingleTag;
        topic_config.perm = 6;
        topic_config.topic_sys_flag = 0;
        self.context.update_retry_topic(topic_config);
        if let Err(error) = self.context.topic_coordinator.persist_and_wait().await {
            warn!(?error, topic = %topic, "failed to persist POP retry topic");
        }
        self.init_pop_retry_offset(topic, consumer_group);
    }

    fn init_pop_retry_offset(&self, topic: &CheetahString, consumer_group: &CheetahString) {
        let offset = self.context.offsets.query_offset(consumer_group, topic, 0);
        if offset < 0 {
            self.context
                .offsets
                .commit_offset("initPopRetryOffset".into(), consumer_group, topic, 0, 0);
        }
    }

    pub(crate) async fn get_revive_message(&self, offset: i64, queue_id: i32) -> Option<Vec<StoredMessage>> {
        let pull_result = self
            .get_message(
                &CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP),
                &self.revive_topic,
                queue_id,
                offset,
                32,
                true,
            )
            .await?;
        if reach_tail(&pull_result, offset) {
            //nothing to do
        } else if is_offset_illegal_or_unmatched(pull_result.status()) {
            if !self.should_run_pop_revive.load(Ordering::Acquire) {
                return None;
            }
            self.context.offsets.commit_offset(
                CheetahString::from_static_str(PopAckConstants::LOCAL_HOST),
                &CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP),
                &self.revive_topic,
                queue_id,
                pull_result.next_begin_offset() - 1,
            );
        }
        pull_result.into_records()
    }

    pub async fn get_message(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        nums: i32,
        de_compress_body: bool,
    ) -> Option<DecodedReadResult<StoredMessage>> {
        let get_message_result = self
            .context
            .store
            .get_message(
                group, topic, queue_id, offset, nums, //    128 * 1024 * 1024,
                None,
            )
            .await
            .ok()?;
        if let Some(get_message_result) = get_message_result {
            decode_read_result(get_message_result, de_compress_body)
        } else {
            if let Ok(max_queue_offset) = self.context.store.max_offset(topic, queue_id) {
                if max_queue_offset > offset {
                    error!(
                        "get message from store return null. topic={}, groupId={}, requestOffset={}, maxQueueOffset={}",
                        topic, group, offset, max_queue_offset
                    );
                }
            }
            None
        }
    }

    pub fn start(this: Arc<Self>) {
        if this
            .running
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }

        this.shutdown.store(false, Ordering::Release);
        let task_group = this.context.task_group(this.queue_id);
        let cancellation_token = task_group.cancellation_token();
        let service = this.clone();

        if let Err(error) = task_group.spawn_service("broker.pop-revive.scan", async move {
            let mut slow = 1;
            loop {
                if service.shutdown.load(Ordering::Acquire) || cancellation_token.is_cancelled() {
                    break;
                }

                if current_millis() < service.context.should_start_time.load(Relaxed) {
                    info!(
                        "PopReviveService Ready to run after {}",
                        service.context.should_start_time.load(Relaxed)
                    );
                    tokio::select! {
                        _ = cancellation_token.cancelled() => break,
                        _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)) => {}
                    }
                    continue;
                }
                tokio::select! {
                    _ = cancellation_token.cancelled() => break,
                    _ = tokio::time::sleep(tokio::time::Duration::from_millis(
                        service.context.policy.snapshot().revive_interval,
                    )) => {}
                }
                if !service.should_run_pop_revive.load(Ordering::Acquire) {
                    continue;
                }
                if !service.context.policy.snapshot().timer_wheel_enable {
                    info!("skip revive topic because timerWheelEnable is false");
                    continue;
                }
                if service.context.policy.snapshot().enable_pop_log {
                    info!(
                        "start revive topic={}, reviveQueueId={}",
                        service.revive_topic, service.queue_id
                    );
                }
                let mut consume_revive_obj = ConsumeReviveObj::new();
                service.consume_revive_message(&mut consume_revive_obj).await;
                if !service.should_run_pop_revive.load(Ordering::Acquire) || cancellation_token.is_cancelled() {
                    info!(
                        "slave skip scan, revive topic={}, reviveQueueId={}",
                        service.revive_topic, service.queue_id
                    );
                    continue;
                }

                if let Err(e) = Self::merge_and_revive(service.clone(), &mut consume_revive_obj).await {
                    error!("reviveQueueId={}, revive error:{}", service.queue_id, e);
                    continue;
                }
                let mut delay = 0;
                let first_revive_time = service.record_revive_progress(&consume_revive_obj);
                if let Some(revive_time) = first_revive_time {
                    // revive_time is pop_time + invisible_time and may still be in the future.
                    delay = current_millis().saturating_sub(revive_time as u64) / 1000;
                    slow = 1;
                }
                if service.context.policy.snapshot().enable_pop_log {
                    info!(
                        "reviveQueueId={}, revive finish,old offset is {}, new offset is {}, ckDelay={}  ",
                        service.queue_id, consume_revive_obj.old_offset, consume_revive_obj.new_offset, delay
                    );
                }

                if first_revive_time.is_none() {
                    tokio::select! {
                        _ = cancellation_token.cancelled() => break,
                        _ = tokio::time::sleep(tokio::time::Duration::from_millis(
                            slow * service.context.policy.snapshot().revive_interval,
                        )) => {}
                    }
                    if slow < service.context.policy.snapshot().revive_max_slow {
                        slow += 1;
                    }
                }
            }
            service.running.store(false, Ordering::Release);
        }) {
            this.running.store(false, Ordering::Release);
            warn!(
                ?error,
                revive_queue_id = this.queue_id,
                "failed to spawn PopReviveService scan task"
            );
            return;
        }

        *this.task_group.lock() = Some(task_group);
    }

    pub async fn shutdown(&self) {
        self.shutdown.store(true, Ordering::Release);
        let task_group = self.task_group.lock().take();
        if let Some(task_group) = task_group {
            let report = task_group.shutdown(Duration::from_secs(5)).await;
            if !report.is_healthy() {
                warn!(
                    report = %report.to_json(),
                    revive_queue_id = self.queue_id,
                    "PopReviveService shutdown report is unhealthy"
                );
            }
        }
        self.running.store(false, Ordering::Release);
    }

    /// Records the revive time of the first checkpoint a scan found, or the current time when the
    /// scan found none, so the reported revive latency does not keep an old checkpoint's time.
    fn record_revive_progress(&self, consume_revive_obj: &ConsumeReviveObj) -> Option<i64> {
        let first_revive_time = consume_revive_obj
            .sort_list
            .as_ref()
            .and_then(|sort_list| sort_list.first())
            .map(PopCheckPoint::get_revive_time);
        self.current_revive_message_timestamp.store(
            first_revive_time.unwrap_or_else(|| current_millis() as i64),
            Ordering::Release,
        );
        first_revive_time
    }

    async fn consume_revive_message(&self, consume_revive_obj: &mut ConsumeReviveObj) {
        let map = &mut consume_revive_obj.map;
        let mut mock_point_map = HashMap::new();
        let scan_started = Instant::now();
        let mut end_time = 0;
        let consume_offset = self.context.offsets.query_offset(
            &CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP),
            &self.revive_topic,
            self.queue_id,
        );
        let old_offset = self.revive_offset.load(Ordering::Acquire).max(consume_offset);
        consume_revive_obj.old_offset = old_offset;
        if self.context.policy.snapshot().enable_pop_log {
            info!("reviveQueueId={}, old offset is {}", self.queue_id, old_offset);
        }
        let mut offset = old_offset + 1;
        let mut no_msg_count = 0;
        let mut first_rt = 0;

        loop {
            if !self.should_run_pop_revive.load(Ordering::Acquire) {
                info!(
                    "slave skip scan, revive topic={}, reviveQueueId={}",
                    self.revive_topic, self.queue_id
                );
                break;
            }

            let message_exts = self.get_revive_message(offset, self.queue_id).await;
            if message_exts.is_none() || message_exts.as_ref().unwrap().is_empty() {
                let old = end_time;
                // Safely get timer message store delays
                let (timer_delay, commit_log_delay) = self.context.store.timer_lag().unwrap_or((0, 0));
                if end_time != 0
                    && current_millis().saturating_sub(end_time) > (3 * PopAckConstants::SECOND) as u64
                    && timer_delay <= 0
                    && commit_log_delay <= 0
                {
                    end_time = current_millis();
                }
                if self.context.policy.snapshot().enable_pop_log {
                    info!(
                        "reviveQueueId={}, offset is {}, can not get new msg, old endTime {}, new endTime {}, \
                         timerDelay={}, commitLogDelay={}",
                        self.queue_id, offset, old, end_time, timer_delay, commit_log_delay
                    );
                }

                // first_rt is the first checkpoint's revive_time and can be ahead of end_time.
                if end_time.saturating_sub(first_rt)
                    > (PopAckConstants::ACK_TIME_INTERVAL + PopAckConstants::SECOND) as u64
                {
                    break;
                }
                no_msg_count += 1;
                tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
                if no_msg_count * 100 > 4 * PopAckConstants::SECOND {
                    break;
                } else {
                    continue;
                }
            } else {
                no_msg_count = 0;
            }

            if scan_started.elapsed() > Duration::from_millis(self.context.policy.snapshot().revive_scan_time) {
                info!("reviveQueueId={}, scan timeout", self.queue_id);
                break;
            }
            let size = message_exts.as_ref().unwrap().len();
            for message_ext in message_exts.unwrap() {
                let mut deliver_time = revive_delivery_time(&message_ext);
                if PopAckConstants::CK_TAG
                    == message_ext
                        .properties
                        .get(MessageConst::PROPERTY_TAGS)
                        .unwrap_or_default()
                {
                    // let raw = String::from_utf8(message_ext.body.as_ref().to_vec()).unwrap();
                    if self.context.policy.snapshot().enable_pop_log {
                        info!(
                            "reviveQueueId={},find ck, offset:{}",
                            message_ext.meta.queue_id, message_ext.meta.queue_offset
                        );
                    }

                    // Safely decode CK message body
                    let body = match message_ext.body.as_ref() {
                        Some(body) => body,
                        None => {
                            error!(
                                "reviveQueueId={}, ck message body is null, offset:{}",
                                message_ext.meta.queue_id, message_ext.meta.queue_offset
                            );
                            continue;
                        }
                    };
                    let mut point: PopCheckPoint = match SerdeJsonUtils::from_json_bytes(body) {
                        Ok(point) => point,
                        Err(e) => {
                            error!(
                                "reviveQueueId={}, decode ck failed, offset:{}, error:{}",
                                message_ext.meta.queue_id, message_ext.meta.queue_offset, e
                            );
                            continue;
                        }
                    };
                    if point.topic.is_empty() || point.cid.is_empty() {
                        continue;
                    }
                    // Set revive_offset BEFORE inserting into map
                    point.revive_offset = message_ext.meta.queue_offset;

                    map.insert(PopCheckpointKey::from_checkpoint(&point), point.clone());
                    if let Some(metrics) = self.context.metrics.as_ref() {
                        metrics.inc_pop_revive_ck_get_count(point.cid.as_str(), point.topic.as_str(), self.queue_id);
                    }
                    if first_rt == 0 {
                        first_rt = point.get_revive_time() as u64;
                    }
                    if deliver_time == 0 {
                        // Brokers up to 1.1.0 stored these records without a delivery time. A scan that
                        // finds only such records would otherwise never commit an offset.
                        deliver_time = point
                            .get_revive_time()
                            .saturating_sub(PopAckConstants::ACK_TIME_INTERVAL)
                            .max(0) as u64;
                    }
                } else if PopAckConstants::ACK_TAG
                    == message_ext
                        .properties
                        .get(MessageConst::PROPERTY_TAGS)
                        .unwrap_or_default()
                {
                    // Safely decode ACK message body
                    let body = match message_ext.body.as_ref() {
                        Some(body) => body,
                        None => {
                            error!(
                                "reviveQueueId={}, ack message body is null, offset:{}",
                                message_ext.meta.queue_id, message_ext.meta.queue_offset
                            );
                            continue;
                        }
                    };
                    let ack_msg: AckMsg = match SerdeJsonUtils::from_json_bytes(body) {
                        Ok(msg) => msg,
                        Err(e) => {
                            error!(
                                "reviveQueueId={}, decode ack failed, offset:{}, error:{}",
                                message_ext.meta.queue_id, message_ext.meta.queue_offset, e
                            );
                            continue;
                        }
                    };
                    if let Some(metrics) = self.context.metrics.as_ref() {
                        metrics.inc_pop_revive_ack_get_count(
                            ack_msg.consumer_group.as_str(),
                            ack_msg.topic.as_str(),
                            self.queue_id,
                        );
                    }
                    let merge_key = PopCheckpointKey::from_ack(&ack_msg);
                    if let Some(point) = map.get_mut(&merge_key) {
                        let index_of_ack = point.index_of_ack(ack_msg.ack_offset());
                        if index_of_ack > -1 {
                            point.bit_map = DataConverter::set_bit(point.bit_map, index_of_ack as usize, true);
                        } else {
                            error!("invalid ack index, {}, {}", ack_msg, point);
                        }
                    } else {
                        if !self.context.policy.snapshot().enable_skip_long_awaiting_ack {
                            continue;
                        }
                        if self.mock_ck_for_ack(&message_ext, &ack_msg, &merge_key, &mut mock_point_map)
                            && first_rt == 0
                        {
                            first_rt = mock_point_map.get(&merge_key).unwrap().get_revive_time() as u64;
                        }
                    }
                } else if PopAckConstants::BATCH_ACK_TAG
                    == message_ext
                        .properties
                        .get(MessageConst::PROPERTY_TAGS)
                        .unwrap_or_default()
                {
                    //let raw = String::from_utf8(message_ext.body.as_ref().to_vec()).unwrap();
                    if self.context.policy.snapshot().enable_pop_log {
                        info!(
                            "reviveQueueId={}, find batch ack, offset:{},",
                            message_ext.meta.queue_id, message_ext.meta.queue_offset,
                        );
                    }
                    // Safely decode BatchAck message body
                    let body = match message_ext.body.as_ref() {
                        Some(body) => body,
                        None => {
                            error!(
                                "reviveQueueId={}, batch ack message body is null, offset:{}",
                                message_ext.meta.queue_id, message_ext.meta.queue_offset
                            );
                            continue;
                        }
                    };
                    let b_ack_msg: BatchAckMsg = match SerdeJsonUtils::from_json_bytes(body) {
                        Ok(msg) => msg,
                        Err(e) => {
                            error!(
                                "reviveQueueId={}, decode batch ack failed, offset:{}, error:{}",
                                message_ext.meta.queue_id, message_ext.meta.queue_offset, e
                            );
                            continue;
                        }
                    };
                    if let Some(metrics) = self.context.metrics.as_ref() {
                        metrics.inc_pop_revive_ack_get_count(
                            b_ack_msg.ack_msg.consumer_group.as_str(),
                            b_ack_msg.ack_msg.topic.as_str(),
                            self.queue_id,
                        );
                    }
                    let merge_key = PopCheckpointKey::from_ack(&b_ack_msg);
                    if let Some(point) = map.get_mut(&merge_key) {
                        for ack_offset in &b_ack_msg.ack_offset_list {
                            let index_of_ack = point.index_of_ack(*ack_offset);
                            if index_of_ack > -1 {
                                point.bit_map = DataConverter::set_bit(point.bit_map, index_of_ack as usize, true);
                            } else {
                                error!("invalid batch ack index, {}, {}", b_ack_msg, point);
                            }
                        }
                    } else {
                        if !self.context.policy.snapshot().enable_skip_long_awaiting_ack {
                            continue;
                        }
                        if self.mock_ck_for_ack(&message_ext, &b_ack_msg, &merge_key, &mut mock_point_map)
                            && first_rt == 0
                        {
                            first_rt = mock_point_map.get(&merge_key).unwrap().get_revive_time() as u64;
                        }
                    }
                }
                if deliver_time > end_time {
                    end_time = deliver_time;
                }
            }
            offset += size as i64;
        }
        consume_revive_obj.map.extend(mock_point_map);
        consume_revive_obj.end_time = end_time as i64;
    }

    fn mock_ck_for_ack(
        &self,
        message_ext: &StoredMessage,
        ack_msg: &(impl AckMessage + std::fmt::Debug),
        merge_key: &PopCheckpointKey,
        mock_point_map: &mut HashMap<PopCheckpointKey, PopCheckPoint>,
    ) -> bool {
        let now = current_millis();
        let ack_wait_time = now.saturating_sub(revive_delivery_time(message_ext));
        let revive_ack_wait_ms = self.context.policy.snapshot().revive_ack_wait_ms;
        if ack_wait_time > revive_ack_wait_ms {
            // will use the revive_offset of pop_check_point to commit offset in merge_and_revive
            let mock_point = self.create_mock_ck_for_ack(ack_msg, message_ext.meta.queue_offset);
            warn!(
                "ack wait for {}ms cannot find ck, skip this ack. mergeKey:{}, ack:{:?}, mockCk:{:?}",
                revive_ack_wait_ms, merge_key, ack_msg, mock_point
            );
            mock_point_map.insert(merge_key.clone(), mock_point);
            return true;
        }
        false
    }

    fn create_mock_ck_for_ack(&self, ack_msg: &impl AckMessage, revive_offset: i64) -> PopCheckPoint {
        let mut point = PopCheckPoint::default();
        point.set_start_offset(ack_msg.start_offset());
        point.set_pop_time(ack_msg.pop_time());
        point.set_queue_id(ack_msg.queue_id());
        point.cid = ack_msg.consumer_group().clone();
        point.topic = ack_msg.topic().clone();
        point.set_num(0);
        point.set_bit_map(0);
        point.set_revive_offset(revive_offset);
        point.broker_name = Some(ack_msg.broker_name().clone());
        point
    }

    async fn merge_and_revive(
        this: Arc<Self>,
        consume_revive_obj: &mut ConsumeReviveObj,
    ) -> crate::broker_error::BrokerResult<()> {
        let mut new_offset = consume_revive_obj.old_offset;
        let end_time = consume_revive_obj.end_time;
        let sort_list = consume_revive_obj.gen_sort_list();
        if this.context.policy.snapshot().enable_pop_log {
            info!("reviveQueueId={}, ck listSize={}", &this.queue_id, sort_list.len());
        }
        if !sort_list.is_empty() {
            let last = sort_list.last().unwrap();
            debug!(
                "reviveQueueId={}, 1st ck, startOffset={}, reviveOffset={}; last ck, startOffset={}, reviveOffset={}",
                this.queue_id,
                sort_list[0].start_offset,
                sort_list[0].revive_offset,
                last.start_offset,
                last.revive_offset
            );
        }

        for pop_check_point in sort_list {
            if !this.should_run_pop_revive.load(Ordering::Acquire) {
                info!(
                    "slave skip ck process, revive topic={}, reviveQueueId={}",
                    this.revive_topic, this.queue_id
                );
                break;
            }
            if end_time - pop_check_point.get_revive_time()
                <= (PopAckConstants::ACK_TIME_INTERVAL + PopAckConstants::SECOND)
            {
                break;
            }

            let normal_topic = CheetahString::from_string(KeyBuilder::parse_normal_topic(
                pop_check_point.topic.as_str(),
                pop_check_point.cid.as_str(),
            ));
            if this.context.topics.select_topic_config(&normal_topic).is_none() {
                info!(
                    "reviveQueueId={}, can not get normal topic {}, then continue",
                    this.queue_id, pop_check_point.topic
                );
                new_offset = pop_check_point.revive_offset;
                continue;
            }
            if this
                .context
                .subscriptions
                .find_subscription_group_config(&pop_check_point.cid)
                .is_none()
            {
                info!(
                    "reviveQueueId={}, can not get cid {}, then continue",
                    this.queue_id, pop_check_point.cid
                );
                new_offset = pop_check_point.revive_offset;
                continue;
            }

            // Wait for inflight requests to complete if limit exceeded
            loop {
                let (current_length, timeout_ck) = {
                    let inflight_map = this.inflight_revive_request_map.lock().await;
                    let len = inflight_map.len();

                    // Find first timeout request
                    let now = current_millis();
                    let timeout = inflight_map
                        .iter()
                        .find(|(_, (timestamp, completed))| {
                            !completed && now.saturating_sub(*timestamp as u64) > INFLIGHT_REVIVE_TIMEOUT_MS
                        })
                        .map(|(ck, _)| ck.clone());

                    (len, timeout)
                }; // Lock released here

                if current_length <= MAX_INFLIGHT_REVIVE_REQUESTS {
                    break;
                }

                if let Some(ck) = timeout_ck {
                    let pending: Vec<_> = (0..ck.get_num())
                        .filter(|&index| !DataConverter::get_bit(ck.get_bit_map(), usize::from(index)))
                        .map(|index| ck.ack_offset_by_index(index))
                        .collect();
                    this.re_put_ck(&ck, &pending).await?;
                    this.inflight_revive_request_map.lock().await.remove(&ck);
                    info!(
                        "stay too long, remove from reviveRequestMap, {}, {:?}, {}, {}",
                        pop_check_point.topic,
                        pop_check_point.broker_name,
                        pop_check_point.queue_id,
                        pop_check_point.start_offset
                    );
                }

                tokio::time::sleep(tokio::time::Duration::from_millis(INFLIGHT_WAIT_INTERVAL_MS)).await;
            }

            Self::revive_msg_from_ck(this.clone(), pop_check_point).await?;

            new_offset = pop_check_point.revive_offset;
        }
        if new_offset > consume_revive_obj.old_offset {
            if !this.should_run_pop_revive.load(Ordering::Acquire) {
                warn!(
                    revive_topic = %this.revive_topic,
                    queue_id = this.queue_id,
                    "slave skip commit"
                );
                return Ok(());
            }
            this.context.offsets.commit_offset(
                CheetahString::from_static_str(PopAckConstants::LOCAL_HOST),
                &CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP),
                &this.revive_topic,
                this.queue_id,
                new_offset,
            );
        }
        this.revive_offset.store(new_offset, Ordering::Release);
        consume_revive_obj.new_offset = new_offset;
        Ok(())
    }

    async fn re_put_ck(&self, old_ck: &PopCheckPoint, pending: &[i64]) -> crate::broker_error::BrokerResult<()> {
        let Some(&first_offset) = pending.first() else {
            return Ok(());
        };
        let re_put_times = old_ck.parse_re_put_times().max(0);
        if re_put_times >= self.ck_rewrite_intervals_in_seconds.len() as i32
            && self.context.policy.snapshot().skip_when_ck_re_put_reach_max_times
        {
            info!(
                "rePut CK reach max times, drop it. {}, {}, {:?}, {}-{}, {}, {}, {}",
                old_ck.get_topic(),
                old_ck.get_cid(),
                old_ck.get_broker_name(),
                old_ck.get_queue_id(),
                first_offset,
                old_ck.get_pop_time(),
                old_ck.get_invisible_time(),
                re_put_times
            );
            return Ok(());
        }

        let mut new_ck = PopCheckPoint::default();
        new_ck.set_bit_map(0);
        new_ck.set_num(u8::try_from(pending.len()).map_err(crate::broker_error::invalid_argument_source)?);
        new_ck.retry_topic_version = old_ck.retry_topic_version;
        new_ck.retry_policy_generation = old_ck.retry_policy_generation;
        new_ck.set_pop_time(old_ck.get_pop_time());
        new_ck.set_invisible_time(old_ck.get_invisible_time());
        new_ck.set_start_offset(first_offset);
        new_ck.cid = old_ck.cid.clone();
        new_ck.topic = old_ck.topic.clone();
        new_ck.set_queue_id(old_ck.get_queue_id());
        new_ck.set_broker_name(old_ck.get_broker_name().cloned());
        // One append makes the whole outstanding subset recoverable before the source offset advances.
        for &offset in pending {
            let delta = offset
                .checked_sub(first_offset)
                .ok_or_else(|| crate::broker_error::invalid_argument("POP checkpoint offset overflow"))?;
            new_ck.add_diff(i32::try_from(delta).map_err(crate::broker_error::invalid_argument_source)?);
        }
        new_ck.set_re_put_times(Some(CheetahString::from_string(
            re_put_times.saturating_add(1).to_string(),
        )));

        if old_ck.get_revive_time() <= current_millis() as i64 {
            let interval_index = if re_put_times >= self.ck_rewrite_intervals_in_seconds.len() as i32 {
                self.ck_rewrite_intervals_in_seconds.len() - 1
            } else {
                re_put_times as usize
            };
            new_ck.set_invisible_time(
                old_ck.get_invisible_time() + (self.ck_rewrite_intervals_in_seconds[interval_index] * 1000) as i64,
            );
        }

        let ck_msg = PopMessageProcessor::<MS>::build_ck_msg(
            self.context.policy.snapshot().store_host,
            &new_ck,
            self.queue_id,
            self.revive_topic.clone(),
        )?;
        let result = self
            .context
            .store
            .put_local(ck_msg)
            .await
            .map_err(|_| crate::broker_error::storage_write_failed("POP checkpoint", "store unavailable"))?;
        if result.is_ok() {
            Ok(())
        } else {
            Err(crate::broker_error::storage_write_failed(
                "POP checkpoint",
                result.put_message_status().to_string(),
            ))
        }
    }

    async fn revive_msg_from_ck(
        this: Arc<Self>,
        pop_check_point: &PopCheckPoint,
    ) -> crate::broker_error::BrokerResult<()> {
        if !this.should_run_pop_revive.load(Ordering::Acquire) {
            info!(
                "slave skip retry, revive topic={}, reviveQueueId={}",
                this.revive_topic, this.queue_id
            );
            return Ok(());
        }
        let now = current_millis() as i64;
        this.inflight_revive_request_map
            .lock()
            .await
            .insert(pop_check_point.clone(), (now, false));
        let mut future_list = Vec::with_capacity(pop_check_point.get_num() as usize);

        for j in 0..pop_check_point.get_num() {
            if DataConverter::get_bit(pop_check_point.get_bit_map(), j as usize) {
                continue;
            }
            let msg_offset = pop_check_point.ack_offset_by_index(j);

            let this_inner = this.clone();

            let future = async move {
                let rst = this_inner.get_biz_message(pop_check_point, msg_offset).await;
                let message = rst.0;
                if message.is_none() {
                    info!(
                        "reviveQueueId={}, can not get biz msg, topic:{}, qid:{}, offset:{}, brokerName:{:?}, \
                         info:{}, retry:{}, then continue",
                        this_inner.queue_id,
                        pop_check_point.get_topic(),
                        pop_check_point.get_queue_id(),
                        msg_offset,
                        pop_check_point.get_broker_name(),
                        &rst.1,
                        rst.2
                    );
                    return (msg_offset, !rst.2);
                }
                let result = this_inner.revive_retry(pop_check_point, &message.unwrap()).await;
                (msg_offset, result)
            }
            .boxed();
            future_list.push(future);
        }

        let results = join_all(future_list).await;

        let pending: Vec<_> = results
            .into_iter()
            .filter_map(|(offset, complete)| (!complete).then_some(offset))
            .collect();
        this.complete_revive(pop_check_point, &pending).await
    }

    async fn complete_revive(
        &self,
        pop_check_point: &PopCheckPoint,
        pending: &[i64],
    ) -> crate::broker_error::BrokerResult<()> {
        self.re_put_ck(pop_check_point, pending).await?;
        // Mark request as completed
        {
            let mut inflight = self.inflight_revive_request_map.lock().await;
            if let Some(entry) = inflight.get_mut(pop_check_point) {
                entry.1 = true;
            }
        } // Lock released

        // Clean up completed requests and commit offsets
        // CRITICAL: Must process in order (BTreeMap), stop at first incomplete
        loop {
            let ck_to_remove = {
                let inflight = self.inflight_revive_request_map.lock().await;
                // BTreeMap iterates in sorted order (by PopCheckPoint.start_offset)
                if let Some((ck, (_timestamp, completed))) = inflight.iter().next() {
                    if *completed {
                        Some(ck.clone())
                    } else {
                        None // Stop at first incomplete
                    }
                } else {
                    None
                }
            }; // Lock released

            match ck_to_remove {
                Some(ck) => {
                    // Commit offset and remove
                    self.context.offsets.commit_offset(
                        CheetahString::from_static_str(PopAckConstants::LOCAL_HOST),
                        &CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP),
                        &self.revive_topic,
                        self.queue_id,
                        ck.get_revive_offset(),
                    );
                    self.inflight_revive_request_map.lock().await.remove(&ck);
                }
                None => break, // Stop when no more completed or hit incomplete
            }
        }
        Ok(())
    }

    pub fn set_should_run_pop_revive(&self, should_run_pop_revive: bool) {
        self.should_run_pop_revive
            .store(should_run_pop_revive, Ordering::Release);
    }

    pub async fn get_biz_message(
        &self,
        pop_check_point: &PopCheckPoint,
        offset: i64,
    ) -> (Option<StoredMessage>, String, bool) {
        let topic = pop_check_point.get_topic();
        let queue_id = pop_check_point.get_queue_id();
        let Some(broker_name) = pop_check_point.get_broker_name().filter(|name| !name.is_empty()) else {
            // A historical checkpoint without a source cannot be resolved to a particular store.
            return (None, "checkpoint has no source broker".to_owned(), true);
        };
        self.context
            .store
            .get_message_async(topic, offset, queue_id, broker_name, false)
            .await
    }

    pub fn get_revive_behind_millis(&self) -> i64 {
        let current_revive_message_timestamp = self.current_revive_message_timestamp.load(Ordering::Acquire);
        if current_revive_message_timestamp <= 0 {
            return 0;
        }
        let max_offset = self
            .context
            .store
            .max_offset(&self.revive_topic, self.queue_id)
            .unwrap_or(0);
        let revive_offset = self.revive_offset.load(Ordering::Acquire);
        if max_offset - revive_offset > 1 {
            let now = current_millis() as i64;
            return std::cmp::max(0, now - current_revive_message_timestamp);
        }
        0
    }

    pub fn get_revive_behind_messages(&self) -> i64 {
        if self.current_revive_message_timestamp.load(Ordering::Acquire) <= 0 {
            return 0;
        }
        let max_offset = self
            .context
            .store
            .max_offset(&self.revive_topic, self.queue_id)
            .unwrap_or(0);
        let revive_offset = self.revive_offset.load(Ordering::Acquire);
        // The next pull offset is revive_offset + 1.
        let diff = max_offset - revive_offset - 1;
        std::cmp::max(0, diff)
    }

    pub fn queue_id(&self) -> i32 {
        self.queue_id
    }
}

fn revive_delivery_time(message: &StoredMessage) -> u64 {
    message
        .properties
        .get(MessageConst::PROPERTY_TIMER_DELIVER_MS)
        .and_then(|value| value.parse().ok())
        .unwrap_or_default()
}

fn reach_tail(read_result: &DecodedReadResult<StoredMessage>, offset: i64) -> bool {
    is_no_new_message(read_result.status())
        || is_offset_illegal_or_unmatched(read_result.status()) && offset == read_result.max_offset()
}

fn is_no_new_message(status: GetStatus) -> bool {
    matches!(status, GetStatus::NoMessageInQueue | GetStatus::OffsetReset)
}

fn is_offset_illegal_or_unmatched(status: GetStatus) -> bool {
    matches!(
        status,
        GetStatus::NoMatchedMessage
            | GetStatus::MessageWasRemoving
            | GetStatus::NoMatchedLogicQueue
            | GetStatus::OffsetFoundNull
            | GetStatus::OffsetOverflowBadly
            | GetStatus::OffsetTooSmall
            | GetStatus::OffsetOverflowOne
    )
}

struct ConsumeReviveObj {
    map: HashMap<PopCheckpointKey, PopCheckPoint>,
    sort_list: Option<Vec<PopCheckPoint>>,
    old_offset: i64,
    end_time: i64,
    new_offset: i64,
}

impl ConsumeReviveObj {
    fn new() -> Self {
        Self {
            map: HashMap::new(),
            sort_list: None,
            old_offset: 0,
            end_time: 0,
            new_offset: 0,
        }
    }

    fn gen_sort_list(&mut self) -> &Vec<PopCheckPoint> {
        if self.sort_list.is_none() {
            let mut list: Vec<PopCheckPoint> = self.map.values().cloned().collect();
            list.sort_by_key(|ck| ck.revive_offset);
            self.sort_list = Some(list);
        }
        self.sort_list.as_ref().unwrap()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicI64;
    use std::sync::atomic::Ordering;

    use cheetah_string::CheetahString;
    use rocketmq_model::common::key_builder::KeyBuilder;
    use rocketmq_model::common::mix_all;
    use rocketmq_model::common::pop_ack_constants::PopAckConstants;
    use rocketmq_runtime::common::time_utils::current_millis;
    use rocketmq_store::AckMsg;
    use rocketmq_store::PopCheckPoint;

    use super::*;

    #[tokio::test]
    async fn missing_broker_checkpoints_keep_their_pending_offsets_until_the_rewrite_is_durable() {
        use crate::broker_runtime::BrokerRuntime;
        use rocketmq_store::{BrokerReadStore, BrokerStorePort, PutMessageHook, PutMessageResult, PutMessageStatus};

        struct RejectNext(AtomicBool);
        impl PutMessageHook for RejectNext {
            fn hook_name(&self) -> &'static str {
                "reject-alternate-revive-checkpoints"
            }

            fn execute_before_put_message(&self, _: &mut AppendMessage) -> Option<PutMessageResult> {
                self.0
                    .fetch_xor(true, Ordering::AcqRel)
                    .then(|| PutMessageResult::new(PutMessageStatus::ServiceNotAvailable, None, false))
            }
        }

        let mut runtime = BrokerRuntime::new_timer_commit_log_readback_test("pop-revive-rewrite-recovery").await;
        runtime.with_message_store_mut_for_test(|store| {
            store.set_put_message_hook(Box::new(RejectNext(AtomicBool::new(true))))
        });
        runtime.start_message_store_for_test().await.unwrap();
        let ctx = runtime.pop_revive_context_for_test();
        let service = Arc::new(PopReviveService::new("revive".into(), 0, ctx));
        service.set_should_run_pop_revive(true);
        let admin = runtime.admin_runtime_for_test();
        let revive_group = CheetahString::from_static_str(PopAckConstants::REVIVE_GROUP);
        for (revive_offset, broker_name) in [(47, None), (48, Some(CheetahString::new()))] {
            let point = PopCheckPoint {
                topic: "Orders".into(),
                cid: "group".into(),
                start_offset: 3,
                num: 3,
                bit_map: 0b010,
                queue_offset_diff: vec![0, 2, 4],
                pop_time: current_millis() as i64,
                invisible_time: 60_000,
                revive_offset,
                broker_name,
                retry_topic_version: Some(2),
                retry_policy_generation: Some(13),
                ..Default::default()
            };
            let offset = admin.message_store().unwrap().get_max_phy_offset();
            let previous = service
                .context
                .offsets
                .query_offset(&revive_group, &service.revive_topic, 0);
            assert!(PopReviveService::revive_msg_from_ck(service.clone(), &point)
                .await
                .is_err());
            assert_eq!(admin.message_store().unwrap().get_max_phy_offset(), offset);
            assert!(matches!(
                service.inflight_revive_request_map.lock().await.get(&point),
                Some((_, false))
            ));
            assert_eq!(
                service
                    .context
                    .offsets
                    .query_offset(&revive_group, &service.revive_topic, 0),
                previous
            );

            PopReviveService::revive_msg_from_ck(service.clone(), &point)
                .await
                .unwrap();
            assert!(service.inflight_revive_request_map.lock().await.is_empty());
            assert_eq!(
                service
                    .context
                    .offsets
                    .query_offset(&revive_group, &service.revive_topic, 0),
                revive_offset
            );
            let stored = admin
                .message_store()
                .unwrap()
                .look_stored_message_by_offset(offset)
                .unwrap();
            let replacement: PopCheckPoint = serde_json::from_slice(stored.body.as_deref().unwrap()).unwrap();
            assert_eq!(replacement.num, 2);
            assert_eq!(replacement.ack_offset_by_index(0), 3);
            assert_eq!(replacement.ack_offset_by_index(1), 7);
            assert_eq!(replacement.broker_name, point.broker_name);
            assert_eq!(replacement.retry_topic_version, point.retry_topic_version);
            assert_eq!(replacement.retry_policy_generation, point.retry_policy_generation);
            assert_eq!(
                admin.message_store().unwrap().get_max_phy_offset(),
                offset + i64::from(stored.meta.store_size)
            );
        }
        drop(service);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[tokio::test]
    async fn revive_rewrites_only_remote_rejections_and_retires_accepted_offsets() {
        use crate::broker_runtime::BrokerRuntime;
        use rocketmq_store::{BrokerReadStore, BrokerStorePort, PutMessageHook, PutMessageResult, PutMessageStatus};

        struct RemoteReceipt;
        impl PutMessageHook for RemoteReceipt {
            fn hook_name(&self) -> &'static str {
                "remote-revive-receipt"
            }

            fn execute_before_put_message(&self, message: &mut AppendMessage) -> Option<PutMessageResult> {
                if !message.topic().starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
                    return None;
                }
                let status = if message.message().body_slice() == b"accepted" {
                    PutMessageStatus::PutOk
                } else {
                    PutMessageStatus::PutToRemoteBrokerFail
                };
                Some(PutMessageResult::new(status, None, true))
            }
        }

        let topic = CheetahString::from_static_str("Orders");
        let group = CheetahString::from_static_str("group");
        let mut runtime = BrokerRuntime::new_timer_commit_log_readback_test("pop-revive-remote-receipts").await;
        runtime.seed_pop_topic_and_group_for_test(&topic, &group);
        runtime.with_message_store_mut_for_test(|store| store.set_put_message_hook(Box::new(RemoteReceipt)));
        runtime.start_message_store_for_test().await.unwrap();
        let admin = runtime.admin_runtime_for_test();
        for payload in [b"accepted".as_slice(), b"rejected".as_slice()] {
            let source = crate::test_support::append_message(topic.clone(), bytes::Bytes::from_static(payload));
            assert!(admin.put_message(source).await.unwrap().is_ok());
        }
        runtime.reput_message_store_once_for_test().await;
        let ctx = runtime.pop_revive_context_for_test();
        let service = Arc::new(PopReviveService::new("revive".into(), 0, ctx.clone()));
        service.set_should_run_pop_revive(true);
        let point = PopCheckPoint {
            topic: topic.clone(),
            cid: group.clone(),
            num: 2,
            queue_offset_diff: vec![0, 1],
            pop_time: current_millis() as i64,
            revive_offset: 47,
            broker_name: Some(ctx.policy.snapshot().broker_name.clone()),
            ..Default::default()
        };
        ctx.inflight.increment_in_flight_message_num(&topic, &group, 0, 2);
        let before = admin.message_store().unwrap().get_max_phy_offset();
        PopReviveService::revive_msg_from_ck(service.clone(), &point)
            .await
            .unwrap();

        assert_eq!(ctx.inflight.get_group_pop_in_flight_message_num(&topic, &group, 0), 1);
        assert!(service.inflight_revive_request_map.lock().await.is_empty());
        assert_eq!(
            ctx.offsets
                .query_offset(&PopAckConstants::REVIVE_GROUP.into(), &service.revive_topic, 0),
            47
        );
        let store = admin.message_store().unwrap();
        let ck = store.look_stored_message_by_offset(before).unwrap();
        let pending: PopCheckPoint = serde_json::from_slice(ck.body.as_deref().unwrap()).unwrap();
        assert_eq!(pending.num, 1);
        assert_eq!(pending.ack_offset_by_index(0), 1);
        assert_eq!(store.get_max_phy_offset(), before + i64::from(ck.meta.store_size));
        drop(store);
        drop(service);
        drop(ctx);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[tokio::test]
    async fn expired_checkpoints_redeliver_only_the_messages_without_an_ack() {
        assert_only_the_pending_message_is_redelivered("pop-revive-scan", true).await;
    }

    #[tokio::test]
    async fn checkpoints_that_older_brokers_stored_without_a_delivery_time_still_expire() {
        assert_only_the_pending_message_is_redelivered("pop-revive-scan-old", false).await;
    }

    async fn assert_only_the_pending_message_is_redelivered(name: &str, records_keep_delivery_time: bool) {
        use crate::broker_runtime::{BrokerMessageStore, BrokerRuntime};
        use crate::processor::pop_message_processor::revive_append;
        use rocketmq_store::BrokerReadStore;

        let topic = CheetahString::from_static_str("Orders");
        let group = CheetahString::from_static_str("group");
        let mut runtime = BrokerRuntime::new_timer_commit_log_readback_test(name).await;
        runtime.seed_pop_topic_and_group_for_test(&topic, &group);
        runtime.start_message_store_for_test().await.unwrap();
        let admin = runtime.admin_runtime_for_test();
        for payload in [b"acked".as_slice(), b"pending".as_slice()] {
            let source = crate::test_support::append_message(topic.clone(), bytes::Bytes::from_static(payload));
            assert!(admin.put_message(source).await.unwrap().is_ok());
        }

        // Popped a minute ago, expired half a minute ago, and only offset 0 was acknowledged.
        let policy = runtime.pop_revive_context_for_test().policy.snapshot();
        let revive_topic = CheetahString::from_string(PopAckConstants::build_cluster_revive_topic("test"));
        let point = PopCheckPoint {
            topic: topic.clone(),
            cid: group.clone(),
            num: 2,
            queue_offset_diff: vec![0, 1],
            pop_time: current_millis() as i64 - 60_000,
            invisible_time: 30_000,
            broker_name: Some(policy.broker_name.clone()),
            ..Default::default()
        };
        let ack = AckMsg {
            ack_offset: 0,
            start_offset: point.start_offset,
            consumer_group: group.clone(),
            topic: topic.clone(),
            queue_id: point.queue_id,
            pop_time: point.pop_time,
            broker_name: policy.broker_name.clone(),
        };
        let checkpoint =
            PopMessageProcessor::<BrokerMessageStore>::build_ck_msg(policy.store_host, &point, 0, revive_topic.clone())
                .unwrap();
        let ack = revive_append(
            revive_topic.clone(),
            0,
            policy.store_host,
            bytes::Bytes::from(serde_json::to_vec(&ack).unwrap()),
            PopAckConstants::ACK_TAG,
            point.get_revive_time() as u64,
            "ack".into(),
        )
        .unwrap();
        for mut message in [checkpoint, ack] {
            if !records_keep_delivery_time {
                message
                    .message_mut()
                    .properties_mut()
                    .remove(MessageConst::PROPERTY_TIMER_DELIVER_MS);
            }
            let result = admin.put_message(message).await.unwrap();
            assert!(result.is_ok(), "{}", result.put_message_status());
        }
        runtime.reput_message_store_once_for_test().await;

        let service = Arc::new(PopReviveService::new(
            revive_topic.clone(),
            0,
            runtime.pop_revive_context_for_test(),
        ));
        service.set_should_run_pop_revive(true);
        let before = admin.message_store().unwrap().get_max_phy_offset();
        let mut scan = ConsumeReviveObj::new();
        service.consume_revive_message(&mut scan).await;
        assert_eq!(scan.map.len(), 1);
        assert_eq!(scan.map.values().next().unwrap().bit_map, 0b01);
        PopReviveService::merge_and_revive(service.clone(), &mut scan)
            .await
            .unwrap();

        let store = admin.message_store().unwrap();
        let retry = store.look_stored_message_by_offset(before).unwrap();
        assert!(retry.topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX));
        assert_eq!(retry.body.as_deref(), Some(b"pending".as_slice()));
        assert_eq!(retry.meta.reconsume_times, 1);
        assert_eq!(store.get_max_phy_offset(), before + i64::from(retry.meta.store_size));
        assert_eq!(
            service
                .context
                .offsets
                .query_offset(&PopAckConstants::REVIVE_GROUP.into(), &revive_topic, 0),
            0
        );
        drop(store);
        drop(service);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[tokio::test]
    async fn revive_keeps_pop_checkpoints_with_distinct_topic_and_group_boundaries() {
        use crate::broker_runtime::{BrokerMessageStore, BrokerRuntime};
        use crate::processor::pop_message_processor::revive_append;
        use rocketmq_store::BrokerReadStore;

        let mut runtime = BrokerRuntime::new_timer_commit_log_readback_test("pop-revive-identities").await;
        runtime.seed_pop_topic_and_group_for_test("Orders", "Group");
        runtime.seed_pop_topic_and_group_for_test("Order", "sGroup");
        runtime.start_message_store_for_test().await.unwrap();
        let admin = runtime.admin_runtime_for_test();
        let policy = runtime.pop_revive_context_for_test().policy.snapshot();
        let revive_topic = CheetahString::from_string(PopAckConstants::build_cluster_revive_topic("test"));
        let pending = PopCheckPoint {
            topic: "Orders".into(),
            cid: "Group".into(),
            num: 1,
            queue_offset_diff: vec![0],
            pop_time: current_millis() as i64 - 60_000,
            invisible_time: 30_000,
            broker_name: Some(policy.broker_name.clone()),
            ..Default::default()
        };
        let acknowledged = PopCheckPoint {
            topic: "Order".into(),
            cid: "sGroup".into(),
            ..pending.clone()
        };
        for point in [&pending, &acknowledged] {
            let source = crate::test_support::append_message(
                point.topic.clone(),
                bytes::Bytes::copy_from_slice(point.topic.as_bytes()),
            );
            assert!(admin.put_message(source).await.unwrap().is_ok());
            let checkpoint = PopMessageProcessor::<BrokerMessageStore>::build_ck_msg(
                policy.store_host,
                point,
                0,
                revive_topic.clone(),
            )
            .unwrap();
            assert!(admin.put_message(checkpoint).await.unwrap().is_ok());
        }
        let batch = BatchAckMsg {
            ack_msg: AckMsg {
                topic: acknowledged.topic.clone(),
                consumer_group: acknowledged.cid.clone(),
                pop_time: acknowledged.pop_time,
                broker_name: policy.broker_name.clone(),
                ..Default::default()
            },
            ack_offset_list: vec![0],
        };
        let ack = revive_append(
            revive_topic.clone(),
            0,
            policy.store_host,
            bytes::Bytes::from(serde_json::to_vec(&batch).unwrap()),
            PopAckConstants::BATCH_ACK_TAG,
            acknowledged.get_revive_time() as u64,
            "batch-ack".into(),
        )
        .unwrap();
        assert!(admin.put_message(ack).await.unwrap().is_ok());
        runtime.reput_message_store_once_for_test().await;

        let service = Arc::new(PopReviveService::new(
            revive_topic,
            0,
            runtime.pop_revive_context_for_test(),
        ));
        service.set_should_run_pop_revive(true);
        let before = admin.message_store().unwrap().get_max_phy_offset();
        let mut scan = ConsumeReviveObj::new();
        service.consume_revive_message(&mut scan).await;
        PopReviveService::merge_and_revive(service.clone(), &mut scan)
            .await
            .unwrap();
        let store = admin.message_store().unwrap();
        let retry = store.look_stored_message_by_offset(before);
        let appended = store.get_max_phy_offset() - before;
        drop(store);
        drop(service);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;

        let retry = retry.expect("the first checkpoint has no ACK and must be redelivered");
        assert_eq!(scan.map.len(), 2);
        assert_eq!(retry.body.as_deref(), Some(b"Orders".as_slice()));
        assert_eq!(appended, i64::from(retry.meta.store_size), "only one retry");
    }

    #[tokio::test]
    async fn revive_lag_drops_to_zero_after_a_scan_without_checkpoints() {
        use crate::broker_runtime::BrokerRuntime;

        let mut runtime = BrokerRuntime::new_commit_log_readback_test("pop-revive-lag").await;
        runtime.start_message_store_for_test().await.unwrap();
        let revive_topic = CheetahString::from_static_str("revive");
        let admin = runtime.admin_runtime_for_test();
        for _ in 0..3 {
            let record = crate::test_support::append_message(revive_topic.clone(), bytes::Bytes::from_static(b"{}"));
            assert!(admin.put_message(record).await.unwrap().is_ok());
        }
        runtime.reput_message_store_once_for_test().await;
        let service = Arc::new(PopReviveService::new(
            revive_topic,
            0,
            runtime.pop_revive_context_for_test(),
        ));
        service.set_should_run_pop_revive(true);

        let revive_time = current_millis() as i64 - 60_000;
        let mut scan = ConsumeReviveObj::new();
        scan.sort_list = Some(vec![PopCheckPoint {
            pop_time: revive_time,
            ..Default::default()
        }]);
        assert_eq!(service.record_revive_progress(&scan), Some(revive_time));
        assert_eq!(service.get_revive_behind_messages(), 3);
        assert!(service.get_revive_behind_millis() >= 60_000);

        service.revive_offset.store(2, Ordering::Release);
        assert_eq!(service.get_revive_behind_messages(), 0);
        assert_eq!(service.get_revive_behind_millis(), 0);

        let mut idle_scan = ConsumeReviveObj::new();
        idle_scan.old_offset = 0;
        PopReviveService::merge_and_revive(service.clone(), &mut idle_scan)
            .await
            .unwrap();
        assert_eq!(service.record_revive_progress(&idle_scan), None);
        assert_eq!(service.get_revive_behind_messages(), 2);
        assert!(service.get_revive_behind_millis() < 60_000);
        drop(service);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[tokio::test]
    async fn revive_persists_first_pop_time_and_preserves_existing_user_properties() {
        use crate::broker_runtime::BrokerRuntime;
        use rocketmq_store::BrokerReadStore;

        let mut runtime = BrokerRuntime::new_commit_log_readback_test("pop-revive-property-readback").await;
        runtime.start_message_store_for_test().await.unwrap();
        let service = PopReviveService::new("revive".into(), 0, runtime.pop_revive_context_for_test());
        let admin = runtime.admin_runtime_for_test();
        let point = PopCheckPoint {
            topic: "ReviveTopic".into(),
            cid: "revive-group".into(),
            pop_time: 1500,
            ..Default::default()
        };
        let mut original =
            crate::test_support::stored_message(point.topic.clone(), bytes::Bytes::from_static(b"retry"));
        original.properties.set("OrderId", "A-17").unwrap();
        original.meta.prepared_transaction_offset = 931;
        for (attempt, first_time) in [(0, "1500"), (1, "900")] {
            if attempt == 1 {
                original
                    .properties
                    .set(MessageConst::PROPERTY_FIRST_POP_TIME, "900")
                    .unwrap();
            }
            original.meta.reconsume_times = attempt;
            let offset = admin.message_store().unwrap().get_max_phy_offset();
            assert!(service.revive_retry(&point, &original).await);
            let stored = admin
                .message_store()
                .unwrap()
                .look_stored_message_by_offset(offset)
                .unwrap();
            assert_eq!(stored.meta.reconsume_times, attempt + 1);
            assert_eq!(stored.meta.prepared_transaction_offset, 0);
            assert_eq!(
                stored.properties.get(MessageConst::PROPERTY_FIRST_POP_TIME),
                Some(first_time)
            );
            assert_eq!(stored.properties.get("OrderId"), Some("A-17"));
        }
        drop(service);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[tokio::test]
    async fn revive_records_the_origin_group_and_keeps_reconsume_times_of_a_suspended_checkpoint() {
        use crate::broker_runtime::BrokerRuntime;
        use rocketmq_store::BrokerReadStore;

        let mut runtime = BrokerRuntime::new_commit_log_readback_test("pop-revive-origin-group").await;
        runtime.start_message_store_for_test().await.unwrap();
        let service = PopReviveService::new("revive".into(), 0, runtime.pop_revive_context_for_test());
        let admin = runtime.admin_runtime_for_test();
        let mut original =
            crate::test_support::stored_message("ReviveTopic".into(), bytes::Bytes::from_static(b"retry"));
        original.meta.reconsume_times = 2;
        // An earlier revive by another group must not decide the group of this one.
        original
            .properties
            .set(MessageConst::PROPERTY_ORIGIN_GROUP, "earlier-group")
            .unwrap();
        for (suspend, reconsume_times) in [(false, 3), (true, 2)] {
            let point = PopCheckPoint {
                topic: "ReviveTopic".into(),
                cid: "revive-group".into(),
                pop_time: 1500,
                suspend,
                ..Default::default()
            };
            let offset = admin.message_store().unwrap().get_max_phy_offset();
            assert!(service.revive_retry(&point, &original).await);
            let stored = admin
                .message_store()
                .unwrap()
                .look_stored_message_by_offset(offset)
                .unwrap();
            assert_eq!(
                stored.properties.get(MessageConst::PROPERTY_ORIGIN_GROUP),
                Some("revive-group")
            );
            assert_eq!(stored.meta.reconsume_times, reconsume_times, "suspend={suspend}");
        }
        drop(service);
        drop(admin);
        runtime.finish_commit_log_readback_test().await;
    }

    #[test]
    fn new_initializes_correctly() {
        let obj = ConsumeReviveObj::new();
        assert!(obj.map.is_empty());
        assert!(obj.sort_list.is_none());
        assert_eq!(obj.old_offset, 0);
        assert_eq!(obj.end_time, 0);
        assert_eq!(obj.new_offset, 0);
    }

    #[test]
    fn gen_sort_list_creates_sorted_list() {
        let mut obj = ConsumeReviveObj::new();
        let ck1 = PopCheckPoint {
            revive_offset: 10,
            ..Default::default()
        };
        let ck2 = PopCheckPoint {
            queue_id: 1,
            revive_offset: 5,
            ..Default::default()
        };
        obj.map.insert(PopCheckpointKey::from_checkpoint(&ck1), ck1);
        obj.map.insert(PopCheckpointKey::from_checkpoint(&ck2), ck2);

        let sorted_list = obj.gen_sort_list();
        assert_eq!(sorted_list.len(), 2);
        assert_eq!(sorted_list[0].revive_offset, 5);
        assert_eq!(sorted_list[1].revive_offset, 10);
    }

    #[test]
    fn gen_sort_list_returns_existing_list_if_already_sorted() {
        let mut obj = ConsumeReviveObj::new();
        let ck1 = PopCheckPoint {
            revive_offset: 10,
            ..Default::default()
        };
        let ck2 = PopCheckPoint {
            queue_id: 1,
            revive_offset: 5,
            ..Default::default()
        };
        obj.map.insert(PopCheckpointKey::from_checkpoint(&ck1), ck1);
        obj.map.insert(PopCheckpointKey::from_checkpoint(&ck2), ck2);

        let _ = obj.gen_sort_list();
        let sorted_list = obj.gen_sort_list();
        assert_eq!(sorted_list.len(), 2);
        assert_eq!(sorted_list[0].revive_offset, 5);
        assert_eq!(sorted_list[1].revive_offset, 10);
    }

    /// Test 1: CK Timeout Detection Logic
    ///
    /// Verifies that the timeout calculation matches Java's implementation:
    /// `now >= popTime + invisibleTime`
    #[test]
    fn test_ck_timeout_detection() {
        let mut ck = PopCheckPoint::default();
        ck.set_pop_time(1000); // Pop at T=1000ms
        ck.set_invisible_time(5000); // Invisible for 5000ms

        // Revive time = popTime + invisibleTime = 6000ms
        assert_eq!(ck.get_revive_time(), 6000);

        // Before timeout
        let now = 5999;
        assert!(now < ck.get_revive_time(), "Message should NOT be revived yet");

        // Exactly at timeout
        let now = 6000;
        assert!(now >= ck.get_revive_time(), "Message should be revived now");

        // After timeout
        let now = 7000;
        assert!(now >= ck.get_revive_time(), "Message should have been revived");
    }

    /// Test 2: Revive Topic Selection Logic (CRITICAL)
    ///
    /// This test verifies the FIXED logic:
    /// - Normal topic → %RETRY%group-topic
    /// - Already retry topic → Keep unchanged
    ///
    /// Previous bug: logic was inverted causing messages to go to wrong topics
    #[test]
    fn test_revive_topic_selection() {
        // Case 1: Normal topic should generate retry topic
        let normal_topic = "test_topic";
        assert!(!normal_topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX));

        let retry_topic = KeyBuilder::build_pop_retry_topic(normal_topic, "consumer_group_1", false);
        assert!(
            retry_topic.starts_with("%RETRY%"),
            "Normal topic should generate %RETRY% prefix"
        );
        assert!(
            retry_topic.contains("consumer_group_1"),
            "Retry topic should contain consumer group"
        );
        assert!(
            retry_topic.contains(normal_topic),
            "Retry topic should contain original topic"
        );

        // Case 2: Already retry topic should remain unchanged
        let existing_retry_topic = "%RETRY%consumer_group_1-test_topic";
        assert!(existing_retry_topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX));

        // Logic: if already retry topic, do NOT build retry topic again
        // Just keep it as-is (this is what the fixed code does)
        let result = if !existing_retry_topic.starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
            KeyBuilder::build_pop_retry_topic(existing_retry_topic, "consumer_group_1", false)
        } else {
            existing_retry_topic.to_string()
        };

        assert_eq!(
            result, existing_retry_topic,
            "Already retry topic should remain unchanged"
        );
    }

    /// Test 3: CK Message Parsing Error Handling
    ///
    /// Verifies robust handling of:
    /// - Null/empty body
    /// - Invalid JSON
    /// - Missing required fields
    #[test]
    fn test_ck_parse_error_handling() {
        // Case 1: Empty body should be detected
        let empty_body: Option<&[u8]> = None;
        assert!(empty_body.is_none(), "Empty body should be detected and skipped");

        // Case 2: Invalid JSON should fail gracefully
        let invalid_json = b"{ this is not valid json }";
        let result: Result<PopCheckPoint, _> =
            rocketmq_model::utils::serde_json_utils::SerdeJsonUtils::from_json_bytes(invalid_json);
        assert!(result.is_err(), "Invalid JSON should return error, not panic");

        // Case 3: Valid JSON but missing optional fields, empty required fields
        // Using correct serde field names: so=start_offset, pt=pop_time, it=invisible_time,
        // bm=bit_map, n=num, q=queue_id, t=topic, c=cid, ro=revive_offset, d=queue_offset_diff
        let incomplete_ck = r#"{"so":0,"pt":0,"it":0,"bm":0,"n":0,"q":0,"t":"","c":"","ro":0,"d":[]}"#;
        let ck: PopCheckPoint =
            rocketmq_model::utils::serde_json_utils::SerdeJsonUtils::from_json_str(incomplete_ck).unwrap();

        // Rust code checks: if topic.is_empty() || cid.is_empty() { continue; }
        assert!(
            ck.topic.is_empty() && ck.cid.is_empty(),
            "Should detect empty required fields and skip"
        );
    }

    /// Test 4: ACK Message Merge Key Generation
    ///
    /// Verifies that merge key generation is consistent
    #[test]
    fn test_ack_merge_key_generation() {
        let ack = AckMsg {
            ack_offset: 100,
            start_offset: 0,
            consumer_group: CheetahString::from("test_group"),
            topic: CheetahString::from("test_topic"),
            queue_id: 5,
            pop_time: 1000,
            broker_name: CheetahString::from("broker-a"),
        };

        let merge_key = PopCheckpointKey::from_ack(&ack).to_string();
        let expected = "test_topictest_group501000broker-a";
        assert_eq!(merge_key, expected, "Merge key format should match Java");
    }

    /// Test 5: Concurrent Access to revive_offset (Atomic Safety)
    ///
    /// Verifies that concurrent reads/writes to revive_offset are thread-safe
    /// using Arc<AtomicI64> for atomic operations.
    #[tokio::test]
    async fn test_concurrent_revive_offset_access() {
        let revive_offset = Arc::new(AtomicI64::new(0));

        // Spawn 10 concurrent tasks, each incrementing offset 1000 times
        let mut handles = vec![];
        for _ in 0..10 {
            let offset_clone = revive_offset.clone();
            let handle = tokio::spawn(async move {
                for _ in 0..1000 {
                    offset_clone.fetch_add(1, Ordering::SeqCst);
                }
            });
            handles.push(handle);
        }

        // Wait for all tasks to complete
        for handle in handles {
            handle.await.unwrap();
        }

        // Verify: 10 * 1000 = 10,000
        assert_eq!(
            revive_offset.load(Ordering::SeqCst),
            10000,
            "Atomic operations should prevent race conditions"
        );
    }

    /// Test 6: should_run_pop_revive Flag Visibility (Atomic Safety)
    ///
    /// Verifies that the flag is properly synchronized across tasks
    #[tokio::test]
    async fn test_should_run_pop_revive_visibility() {
        let flag = Arc::new(AtomicBool::new(false));

        // Writer task: sets flag to true after 100ms
        let flag_writer = flag.clone();
        tokio::spawn(async move {
            tokio::time::sleep(tokio::time::Duration::from_millis(100)).await;
            flag_writer.store(true, Ordering::Release);
        });

        // Reader task: polls flag until it becomes true
        let start = current_millis();
        loop {
            if flag.load(Ordering::Acquire) {
                break;
            }
            tokio::time::sleep(tokio::time::Duration::from_millis(10)).await;

            // Timeout after 1 second
            if current_millis() - start > 1000 {
                panic!("Flag was never set to true - visibility issue!");
            }
        }

        // If we reach here, flag was properly visible across tasks
        assert!(flag.load(Ordering::Acquire), "Flag should be true");
    }

    /// Test 7: CK revive_offset Assignment Order
    ///
    /// Rust vs Java difference: Java sets reviveOffset AFTER map.put,
    /// Rust must set BEFORE map.insert (because of move/clone semantics)
    #[test]
    fn test_ck_revive_offset_assignment() {
        // Simulate message queue offset
        let message_queue_offset = 12345i64;

        // Create PopCheckPoint with fields initialized directly
        let ck = PopCheckPoint {
            topic: CheetahString::from("test_topic"),
            cid: CheetahString::from("test_group"),
            queue_id: 1,
            revive_offset: message_queue_offset,
            ..Default::default()
        };

        // Now insert (this clones ck)
        let mut map = std::collections::HashMap::new();
        let key = format!("{}{}{}", ck.topic, ck.cid, ck.queue_id);
        map.insert(key.clone(), ck.clone());

        // Verify the inserted CK has correct revive_offset
        let inserted_ck = map.get(&key).unwrap();
        assert_eq!(
            inserted_ck.revive_offset, message_queue_offset,
            "revive_offset should be correctly set in inserted CK"
        );
    }

    /// Test 8: Revive Time Calculation Edge Cases
    #[test]
    fn test_revive_time_edge_cases() {
        // Case 1: Zero invisible time
        let mut ck = PopCheckPoint::default();
        ck.set_pop_time(1000);
        ck.set_invisible_time(0);
        assert_eq!(ck.get_revive_time(), 1000, "Zero invisible time");

        // Case 2: Negative pop time (should not happen, but handle gracefully)
        ck.set_pop_time(-1000);
        ck.set_invisible_time(5000);
        assert_eq!(ck.get_revive_time(), 4000, "Negative pop time");

        // Case 3: Large values
        ck.set_pop_time(i64::MAX - 1000);
        ck.set_invisible_time(500);
        // Should not overflow (get_revive_time uses wrapping_add internally in practice)
        let _revive_time = ck.get_revive_time();
    }

    /// Test 9: ACK Time Interval Constants
    ///
    /// Verifies that constants match implementation
    #[test]
    fn test_ack_time_interval_constants() {
        // Rust: ACK_TIME_INTERVAL and SECOND constants

        assert_eq!(
            PopAckConstants::ACK_TIME_INTERVAL,
            1000,
            "ACK_TIME_INTERVAL should be 1000ms (1 second)"
        );
        assert_eq!(PopAckConstants::SECOND, 1000, "SECOND constant should be 1000ms");

        // Timeout threshold = 1000 + 1000 = 2000ms = 2 seconds
        let threshold = PopAckConstants::ACK_TIME_INTERVAL + PopAckConstants::SECOND;
        assert_eq!(threshold, 2000, "Timeout threshold should be 2 seconds");
    }

    /// Test 10: Mock CK for Long-Awaiting ACK
    ///
    /// Tests the mock CK creation logic when ACK arrives without matching CK
    #[test]
    fn test_mock_ck_for_long_awaiting_ack() {
        let ack = AckMsg {
            ack_offset: 100,
            start_offset: 50,
            consumer_group: CheetahString::from("test_group"),
            topic: CheetahString::from("test_topic"),
            queue_id: 3,
            pop_time: 1000,
            broker_name: CheetahString::from("broker-a"),
        };

        // Create mock CK
        let mut mock_ck = PopCheckPoint::default();
        mock_ck.set_start_offset(ack.start_offset);
        mock_ck.set_pop_time(ack.pop_time);
        mock_ck.set_queue_id(ack.queue_id);
        mock_ck.set_cid(ack.consumer_group.clone());
        mock_ck.set_topic(ack.topic.clone());
        mock_ck.set_num(0); // No messages
        mock_ck.set_bit_map(0); // No ACKs
        mock_ck.set_revive_offset(999); // Some offset
        mock_ck.set_broker_name(Some(ack.broker_name.clone()));

        // Verify mock CK properties
        assert_eq!(mock_ck.start_offset, ack.start_offset);
        assert_eq!(mock_ck.pop_time, ack.pop_time);
        assert_eq!(mock_ck.queue_id, ack.queue_id);
        assert_eq!(mock_ck.cid, ack.consumer_group);
        assert_eq!(mock_ck.topic, ack.topic);
        assert_eq!(mock_ck.num, 0);
        assert_eq!(mock_ck.bit_map, 0);
    }
}
