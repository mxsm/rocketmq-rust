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
use crate::log_file::commit_log::reput_record_is_complete;

pub(super) type MessageArrivingListenerHandle = Arc<Box<dyn MessageArrivingListener + Sync + Send + 'static>>;

#[derive(Clone, Default)]
pub(super) struct MessageArrivalCapability {
    listener: Arc<parking_lot::RwLock<Option<MessageArrivingListenerHandle>>>,
}

impl MessageArrivalCapability {
    pub(super) fn replace(&self, listener: Option<MessageArrivingListenerHandle>) {
        *self.listener.write() = listener;
    }

    pub(super) fn snapshot(&self) -> Option<MessageArrivingListenerHandle> {
        self.listener.read().clone()
    }
}

#[derive(Clone)]
pub(super) struct ReputRuntimeContext {
    message_store_config: Arc<MessageStoreConfig>,
    store_runtime_state: Arc<StoreRuntimeState>,
    max_delay_level: i32,
    delay_level_table: Arc<BTreeMap<i32, i64>>,
    store_stats_service: Arc<StoreStatsService>,
    message_arrival: MessageArrivalCapability,
    long_polling_enable: bool,
    timer_source_wake: Arc<TimerSourceWake>,
}

impl ReputRuntimeContext {
    /// Wakes the timer source stages when the batch held a Timer topic record. Reput calls this
    /// after every dispatcher has finished the batch, so the records are already in the Timer
    /// consume queue.
    fn wake_timer_sources(&self, dispatch_batch: &[DispatchRequest]) {
        if dispatch_batch
            .iter()
            .any(|request| request.success && request.topic.as_str() == TIMER_TOPIC)
        {
            self.timer_source_wake.wake();
        }
    }

    pub(super) fn notify_message_arrive_for_multi_queue(&self, dispatch_request: &mut DispatchRequest) {
        let Some(message_arriving_listener) = self.message_arrival.snapshot() else {
            return;
        };
        notify_message_arrive_for_multi_dispatch(
            self.message_store_config.as_ref(),
            message_arriving_listener.as_ref().as_ref(),
            dispatch_request,
        );
    }

    fn notify_message_arrive_if_necessary(&self, dispatch_request: &mut DispatchRequest) {
        if !self.long_polling_enable {
            return;
        }
        let Some(message_arriving_listener) = self.message_arrival.snapshot() else {
            return;
        };
        message_arriving_listener.arriving(
            dispatch_request.topic.as_ref(),
            dispatch_request.queue_id,
            dispatch_request.consume_queue_offset + 1,
            Some(dispatch_request.tags_code),
            dispatch_request.store_timestamp,
            dispatch_request.bit_map.clone(),
            dispatch_request.properties_map.as_ref(),
        );
        notify_message_arrive_for_multi_dispatch(
            self.message_store_config.as_ref(),
            message_arriving_listener.as_ref().as_ref(),
            dispatch_request,
        );
    }
}

impl LocalFileMessageStore {
    #[inline]
    pub fn get_topic_config(&self, topic: &CheetahString) -> Option<Arc<TopicConfig>> {
        if self.topic_config_table.is_empty() {
            return None;
        }
        self.topic_config_table.get(topic).as_deref().cloned()
    }

    pub(super) fn delete_topics_inner(&self, delete_topics: &[CheetahString], _unused: bool) -> i32 {
        if delete_topics.is_empty() {
            return 0;
        }

        let mut consume_queue_store = self.consume_queue_store.clone();
        let mut delete_count = 0;
        for topic in delete_topics {
            let removed = consume_queue_store.with_topic_closing(topic, |consume_queue_store| {
                let Some(queue_table) = consume_queue_store.find_consume_queue_map(topic) else {
                    #[cfg(feature = "tieredstore")]
                    if let Some(tiered) = &self.tiered_store {
                        tiered.request_topic_deletion(topic.as_str(), _unused);
                    }
                    return false;
                };
                let failures = consume_queue_store.retire_topic_queue_snapshot(topic, &queue_table);
                for queue_id in &failures {
                    warn!(
                        topic = %topic,
                        queue_id,
                        "DeleteTopic cleanup deferred or queue generation changed; retaining identity for retry"
                    );
                }
                if !failures.is_empty() {
                    return false;
                }
                if !consume_queue_store.remove_topic_if_empty(topic) {
                    warn!(
                        topic = %topic,
                        "DeleteTopic observed additional consume queues; retaining topic for retry"
                    );
                    return false;
                }

                if self.broker_config.auto_delete_unused_stats {
                    if let Some(broker_stats_manager) = self.broker_stats_manager.as_ref() {
                        broker_stats_manager.on_topic_deleted(topic);
                    }
                }

                let root_dir = self.message_store_config.store_path_root_dir.as_str();
                let consume_queue_dir = PathBuf::from(get_store_path_consume_queue(root_dir)).join(topic.as_str());
                let consume_queue_ext_dir =
                    PathBuf::from(get_store_path_consume_queue_ext(root_dir)).join(topic.as_str());
                let batch_consume_queue_dir =
                    PathBuf::from(get_store_path_batch_consume_queue(root_dir)).join(topic.as_str());

                store_util::delete_empty_directory(consume_queue_dir);
                store_util::delete_empty_directory(consume_queue_ext_dir);
                store_util::delete_empty_directory(batch_consume_queue_dir);
                // Publish the fence before a recreated topic can acquire admission.
                #[cfg(feature = "tieredstore")]
                if let Some(tiered) = &self.tiered_store {
                    tiered.request_topic_deletion(topic.as_str(), _unused);
                }
                true
            });
            if !removed {
                continue;
            }
            self.compaction_store.deactivate_topics(std::slice::from_ref(topic));
            info!("DeleteTopic: Topic has been destroyed, topic={}", topic);
            delete_count += 1;
        }

        delete_count
    }

    /// Collects the LMQ queues of a multi-dispatch message and records their next offsets.
    ///
    /// # Errors
    ///
    /// Returns the property error when the message cannot take the offsets property.
    pub(super) fn prepare_lmq_dispatch(&self, msg: &mut AppendMessage) -> Result<Vec<String>, PropertyError> {
        if !self.message_store_config.enable_multi_dispatch {
            return Ok(Vec::new());
        }
        let Some(multi_dispatch_queue) = msg
            .message()
            .properties()
            .get(MessageConst::PROPERTY_INNER_MULTI_DISPATCH)
        else {
            return Ok(Vec::new());
        };
        if multi_dispatch_queue.is_empty() {
            return Ok(Vec::new());
        }
        let (queue_keys, is_all_lmq_dispatch) = self.collect_lmq_dispatch_queue_keys_from_value(multi_dispatch_queue);
        if msg
            .message()
            .properties()
            .get(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET)
            .is_some_and(|queue_offset| !queue_offset.is_empty())
        {
            return Ok(queue_keys);
        }
        if !is_all_lmq_dispatch {
            return Ok(Vec::new());
        }

        let mut queue_offsets = String::new();
        for (index, queue_key) in queue_keys.iter().enumerate() {
            if index > 0 {
                queue_offsets.push_str(MULTI_DISPATCH_QUEUE_SPLITTER);
            }
            let _ = write!(
                &mut queue_offsets,
                "{}",
                self.consume_queue_store.get_lmq_queue_offset(queue_key.as_str())
            );
        }
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET, queue_offsets)?;
        Ok(queue_keys)
    }

    pub(super) fn collect_lmq_dispatch_queue_keys_from_value(&self, multi_dispatch_queue: &str) -> (Vec<String>, bool) {
        if !self.message_store_config.enable_lmq {
            return (Vec::new(), false);
        }

        let mut queue_keys = Vec::new();
        let mut unique_queue_keys = HashSet::new();
        let mut saw_queue = false;
        let mut is_all_lmq_dispatch = true;
        for queue_name in multi_dispatch_queue.split(MULTI_DISPATCH_QUEUE_SPLITTER) {
            if queue_name.is_empty() {
                is_all_lmq_dispatch = false;
                continue;
            }
            saw_queue = true;
            if is_lmq(Some(queue_name)) {
                let queue_key = format!("{queue_name}-{LMQ_QUEUE_ID}");
                if unique_queue_keys.insert(queue_key.clone()) {
                    queue_keys.push(queue_key);
                }
            } else {
                is_all_lmq_dispatch = false;
            }
        }
        (queue_keys, saw_queue && is_all_lmq_dispatch)
    }

    pub(super) fn update_lmq_offsets(&self, queue_keys: &[String], message_num: i16) {
        for queue_key in queue_keys {
            self.consume_queue_store
                .increase_lmq_offset(queue_key.as_str(), message_num);
        }
    }

    pub(super) fn reserve_lmq_quota(&self, queue_keys: &[String]) -> Option<Option<LmqQuotaReservation>> {
        if !self.message_store_config.enable_lmq_quota
            || !self.message_store_config.enable_lmq
            || !self.message_store_config.enable_multi_dispatch
            || queue_keys.is_empty()
        {
            return Some(None);
        }
        let existing_queue_keys = self
            .consume_queue_store
            .get_lmq_topic_names()
            .into_iter()
            .map(|topic| format!("{topic}-{LMQ_QUEUE_ID}"));
        self.lmq_quota_controller
            .reserve(
                queue_keys,
                existing_queue_keys,
                self.message_store_config.max_lmq_consume_queue_num,
            )
            .map(Some)
    }

    pub(super) fn get_lmq_dispatch_message_num(&self, msg: &AppendMessage) -> i16 {
        msg.message()
            .properties()
            .get(MessageConst::PROPERTY_INNER_NUM)
            .and_then(|message_num| message_num.parse::<i16>().ok())
            .unwrap_or(1)
    }

    pub fn on_commit_log_dispatch(
        &mut self,
        dispatch_request: &mut DispatchRequest,
        do_dispatch: bool,
        is_recover: bool,
        _is_file_end: bool,
    ) {
        if do_dispatch && !is_recover {
            self.do_dispatch(dispatch_request);
        }
    }

    pub fn do_dispatch(&mut self, dispatch_request: &mut DispatchRequest) {
        self.dispatcher.dispatch(dispatch_request)
    }

    /*    pub fn truncate_dirty_logic_files(&mut self, phy_offset: i64) {
        self.consume_queue_store.truncate_dirty(phy_offset);
    }*/

    pub fn consume_queue_store_mut(&mut self) -> &mut ConsumeQueueStore {
        &mut self.consume_queue_store
    }

    pub(crate) fn replace_topic_queue_table(&self, topic_queue_table: HashMap<CheetahString, i64>) {
        self.consume_queue_store.replace_topic_queue_table(topic_queue_table);
    }

    pub fn set_message_arriving_listener(
        &mut self,
        message_arriving_listener: Option<Arc<Box<dyn MessageArrivingListener + Sync + Send + 'static>>>,
    ) {
        self.message_arrival.replace(message_arriving_listener);
    }

    pub(super) fn reput_runtime_context(&self) -> ReputRuntimeContext {
        ReputRuntimeContext {
            message_store_config: self.message_store_config.clone(),
            store_runtime_state: Arc::clone(&self.store_runtime_state),
            max_delay_level: self.max_delay_level,
            delay_level_table: Arc::new(self.delay_level_table_ref().clone()),
            store_stats_service: self.store_stats_service.clone(),
            message_arrival: self.message_arrival.clone(),
            long_polling_enable: self.broker_config.long_polling_enable,
            timer_source_wake: Arc::clone(&self.timer_source_wake),
        }
    }

    /// Reads the native timer's deliveries back from the CommitLog, from `start` to the confirm
    /// offset, into `feed`, which lost them with the last run. A slave then follows the timers
    /// they name, a master does not write those messages again, and a shadow still matches the
    /// active engine's deliveries.
    pub(super) fn replay_native_deliveries(&self, feed: &NativeDeliveryFeed, start: i64) {
        let commit_log = self.commit_log.read_handle();
        let end = commit_log.get_confirm_offset();
        let mut offset = start.max(commit_log.get_min_offset());
        if end.saturating_sub(offset) > NATIVE_REPLAY_MAX_BYTES {
            offset = commit_log.roll_next_file(end - NATIVE_REPLAY_MAX_BYTES);
            warn!(
                start,
                offset, "the native timer deliveries start too far back; reading only the latest ones"
            );
        }
        let read_bytes = reput_read_max_bytes(self.message_store_config.as_ref());
        let mut replayed = 0usize;
        let stopped = commit_log.walk_records(offset, end, read_bytes, |request| {
            feed.replay(request);
            replayed += 1;
        });
        info!(
            start,
            stopped, end, replayed, "read the native timer deliveries back from the CommitLog"
        );
    }

    pub(super) fn do_recheck_reput_offset_from_dispatchers(&self) {
        let Some(reput_from_offset) = self.reput_message_service.reput_from_offset.as_ref() else {
            return;
        };

        let commit_log_confirm_offset = self.commit_log.get_confirm_offset();
        let dispatch_recovery_offset = self.get_dispatch_recovery_offset();
        let target_reput_from_offset = dispatch_recovery_offset
            .min(commit_log_confirm_offset)
            .max(self.get_controller_epoch_start_offset().max(0));
        let previous_reput_from_offset = reput_from_offset.swap(target_reput_from_offset, Ordering::SeqCst);

        if previous_reput_from_offset != target_reput_from_offset {
            info!(
                "rechecked reputFromOffset from {} to {} using dispatch recovery offset {}",
                previous_reput_from_offset, target_reput_from_offset, dispatch_recovery_offset
            );
            // The reader may already have spent its start-up wake-up at the old offset.
            self.reput_message_service.notify_handle().notify_dispatchable();
        }
    }

    pub async fn reput_once(&mut self) {
        if self.reput_message_service.reput_from_offset.is_none() {
            let start_offset = self.get_dispatch_recovery_offset().max(0);
            self.reput_message_service.set_reput_from_offset(start_offset);
        }
        if !self.root_dependencies_wired {
            return;
        }
        let runtime_context = self.reput_runtime_context();
        self.reput_message_service
            .run_once(
                &self.runtime_scope,
                self.commit_log.read_handle(),
                self.composition.reput(),
                self.dispatcher.handle(),
                self.notify_message_arrive_in_batch,
                runtime_context,
            )
            .await;
    }
}

pub struct CommitLogDispatcherDefault {
    pub(super) dispatcher_vec: Vec<Arc<dyn CommitLogDispatcher>>,
    published: Arc<ArcSwap<Vec<Arc<dyn CommitLogDispatcher>>>>,
    published_frontier: Arc<AtomicI64>,
}

impl Default for CommitLogDispatcherDefault {
    fn default() -> Self {
        Self::with_dispatchers(Vec::new())
    }
}

#[derive(Clone)]
pub(crate) struct CommitLogDispatchHandle {
    published: Arc<ArcSwap<Vec<Arc<dyn CommitLogDispatcher>>>>,
    published_frontier: Arc<AtomicI64>,
}

impl CommitLogDispatcherDefault {
    pub fn new() -> Self {
        Self::default()
    }

    pub(super) fn with_dispatchers(dispatcher_vec: Vec<Arc<dyn CommitLogDispatcher>>) -> Self {
        let published = Arc::new(ArcSwap::from_pointee(dispatcher_vec.clone()));
        Self {
            dispatcher_vec,
            published,
            published_frontier: Arc::new(AtomicI64::new(-1)),
        }
    }

    /// The end of what every dispatcher has seen, -1 before the first dispatch.
    #[inline]
    pub(crate) fn published_frontier_handle(&self) -> Arc<AtomicI64> {
        Arc::clone(&self.published_frontier)
    }

    #[inline]
    pub(crate) fn handle(&self) -> CommitLogDispatchHandle {
        CommitLogDispatchHandle {
            published: Arc::clone(&self.published),
            published_frontier: Arc::clone(&self.published_frontier),
        }
    }

    #[inline]
    pub(super) fn publish(&self) {
        self.published.store(Arc::new(self.dispatcher_vec.clone()));
    }

    #[inline]
    pub fn add_dispatcher(&mut self, dispatcher: Arc<dyn CommitLogDispatcher>) {
        self.dispatcher_vec.push(dispatcher);
        self.publish();
    }

    #[inline]
    pub fn add_first_dispatcher(&mut self, dispatcher: Arc<dyn CommitLogDispatcher>) {
        self.dispatcher_vec.insert(0, dispatcher);
        self.publish();
    }

    #[inline]
    pub fn min_dispatch_progress_offset(&self, commit_log_min_offset: i64) -> Option<i64> {
        self.dispatcher_vec
            .iter()
            .filter_map(|dispatcher| dispatcher.dispatch_progress_offset(commit_log_min_offset))
            .min()
    }

    #[inline]
    pub fn published_dispatch_offset(&self) -> i64 {
        self.published_frontier.load(Ordering::Acquire)
    }
}

impl CommitLogDispatchHandle {
    #[inline]
    pub(super) fn snapshot(&self) -> Arc<Vec<Arc<dyn CommitLogDispatcher>>> {
        self.published.load_full()
    }

    #[inline]
    pub(super) fn publish_frontier(&self, offset: i64) {
        self.published_frontier.fetch_max(offset, Ordering::Release);
    }

    #[inline]
    pub(super) fn published_frontier(&self) -> i64 {
        self.published_frontier.load(Ordering::Acquire)
    }
}

impl CommitLogDispatcher for CommitLogDispatchHandle {
    fn dispatch(&self, dispatch_request: &mut DispatchRequest) {
        let dispatchers = self.published.load();
        for dispatcher in dispatchers.iter() {
            dispatcher.dispatch(dispatch_request);
        }
    }

    fn dispatch_batch(&self, dispatch_requests: &mut [DispatchRequest]) {
        let dispatchers = self.published.load();
        for dispatcher in dispatchers.iter() {
            dispatcher.dispatch_batch(dispatch_requests);
        }
    }

    fn dispatch_commit_log_blank(&self, blank_start_offset: i64, next_file_offset: i64) {
        let dispatchers = self.published.load();
        for dispatcher in dispatchers.iter() {
            dispatcher.dispatch_commit_log_blank(blank_start_offset, next_file_offset);
        }
    }

    fn dispatch_async<'a>(
        &'a self,
        dispatch_request: &'a mut DispatchRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        let dispatchers = self.published.load_full();
        Box::pin(async move {
            for dispatcher in dispatchers.iter() {
                dispatcher.dispatch_async(dispatch_request).await;
            }
        })
    }

    fn dispatch_batch_async<'a>(
        &'a self,
        dispatch_requests: &'a mut [DispatchRequest],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        let dispatchers = self.published.load_full();
        Box::pin(async move {
            for dispatcher in dispatchers.iter() {
                dispatcher.dispatch_batch_async(dispatch_requests).await;
            }
        })
    }

    fn dispatch_commit_log_blank_async<'a>(
        &'a self,
        blank_start_offset: i64,
        next_file_offset: i64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        let dispatchers = self.published.load_full();
        Box::pin(async move {
            for dispatcher in dispatchers.iter() {
                dispatcher
                    .dispatch_commit_log_blank_async(blank_start_offset, next_file_offset)
                    .await;
            }
        })
    }
}

impl CommitLogDispatcher for CommitLogDispatcherDefault {
    fn dispatch(&self, dispatch_request: &mut DispatchRequest) {
        for dispatcher in self.dispatcher_vec.iter() {
            dispatcher.dispatch(dispatch_request);
        }
    }

    fn dispatch_batch(&self, dispatch_requests: &mut [DispatchRequest]) {
        for dispatcher in self.dispatcher_vec.iter() {
            dispatcher.dispatch_batch(dispatch_requests);
        }
    }

    fn dispatch_commit_log_blank(&self, blank_start_offset: i64, next_file_offset: i64) {
        for dispatcher in &self.dispatcher_vec {
            dispatcher.dispatch_commit_log_blank(blank_start_offset, next_file_offset);
        }
    }

    fn dispatch_async<'a>(
        &'a self,
        dispatch_request: &'a mut DispatchRequest,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            for dispatcher in &self.dispatcher_vec {
                dispatcher.dispatch_async(dispatch_request).await;
            }
        })
    }

    fn dispatch_batch_async<'a>(
        &'a self,
        dispatch_requests: &'a mut [DispatchRequest],
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            for dispatcher in &self.dispatcher_vec {
                dispatcher.dispatch_batch_async(dispatch_requests).await;
            }
        })
    }

    fn dispatch_commit_log_blank_async<'a>(
        &'a self,
        blank_start_offset: i64,
        next_file_offset: i64,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            for dispatcher in &self.dispatcher_vec {
                dispatcher
                    .dispatch_commit_log_blank_async(blank_start_offset, next_file_offset)
                    .await;
            }
        })
    }
}

/// How often the reader rechecks CommitLog data it has but may not dispatch yet.
///
/// The reader also wakes as soon as a put returns, a replica append lands or a confirm offset is
/// published, since each of those notifies it. A SYNC_FLUSH put returns only after its flush, so
/// concurrently flushed messages are dispatched without waiting for this timer, whose effective
/// resolution is about 15.6 ms on Windows. The timer remains for confirm-offset changes that send
/// no notification, such as a shrinking sync-state set.
const UNCONFIRMED_RECHECK_INTERVAL: Duration = Duration::from_millis(1);

#[derive(Clone)]
pub(super) struct ReputNotifyHandle {
    new_message_notify: Arc<Notify>,
    pending_messages: Arc<AtomicI64>,
    dispatch_progress_notify: Arc<Notify>,
    inflight_dispatch_batches: Arc<AtomicU64>,
    started: Arc<parking_lot::Mutex<Option<ReputMessageServiceInner>>>,
    position: Arc<parking_lot::Mutex<Option<Arc<AtomicI64>>>>,
}

fn notify_new_message(pending_messages: &AtomicI64, new_message_notify: &Notify) {
    pending_messages.fetch_add(1, Ordering::Relaxed);
    new_message_notify.notify_one();
}

impl ReputNotifyHandle {
    pub(super) fn notify_new_message(&self) {
        notify_new_message(&self.pending_messages, &self.new_message_notify);
    }

    /// Wakes the reader without counting a local message: replication or a confirm offset made
    /// more CommitLog data dispatchable. The reader otherwise sleeps until the next local put,
    /// whereas Java's reput service polls every millisecond.
    pub(super) fn notify_dispatchable(&self) {
        self.new_message_notify.notify_one();
    }

    /// Sends the reader back to `offset`, for a CommitLog that is losing what follows it. The
    /// reader must be at rest and the confirm offset no higher than `offset`, so that it stays
    /// there until new data comes.
    pub(super) fn rewind_to(&self, offset: i64) {
        if let Some(position) = self.position.lock().as_ref() {
            position.fetch_min(offset, Ordering::AcqRel);
        }
    }

    /// Waits until every dispatcher saw all that is dispatchable, or `timeout` passes, and says
    /// which came first. A service that is not running has nothing to wait for.
    pub(super) async fn wait_until_dispatched(&self, timeout: Duration) -> bool {
        let Some(inner) = self.started.lock().clone() else {
            return true;
        };
        wait_until_drained(
            &inner,
            &self.inflight_dispatch_batches,
            &self.dispatch_progress_notify,
            tokio::time::Instant::now() + timeout,
        )
        .await
    }
}

/// Waits until the reader has nothing left to read and no batch is on its way to the dispatchers,
/// or `deadline` passes, and says whether that happened.
async fn wait_until_drained(
    inner: &ReputMessageServiceInner,
    inflight_batches: &AtomicU64,
    progress: &Notify,
    deadline: tokio::time::Instant,
) -> bool {
    let drained = || !inner.is_commit_log_available() && inflight_batches.load(Ordering::Acquire) == 0;
    loop {
        let notified = progress.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if drained() {
            return true;
        }
        if tokio::time::timeout_at(deadline, notified).await.is_err() {
            return drained();
        }
    }
}

pub(super) struct ReputMessageService {
    pub(super) shutdown_token: CancellationToken,
    pub(super) new_message_notify: Arc<Notify>,
    pub(super) dispatch_progress_notify: Arc<Notify>,
    pub(super) pending_messages: Arc<AtomicI64>,
    pub(super) inflight_dispatch_batches: Arc<AtomicU64>,
    pub(super) reput_from_offset: Option<Arc<AtomicI64>>,
    pub(super) dispatch_tx: Option<tokio::sync::mpsc::Sender<ReputDispatchEvent>>,
    pub(super) inner: Option<ReputMessageServiceInner>,
    /// `inner` while the service runs, for the handles given out before it started.
    pub(super) started: Arc<parking_lot::Mutex<Option<ReputMessageServiceInner>>>,
    /// `reput_from_offset`, for the handles given out before it was set.
    pub(super) position: Arc<parking_lot::Mutex<Option<Arc<AtomicI64>>>>,
    pub(super) task_group: Option<rocketmq_runtime::TaskGroup>,
}

pub(super) enum ReputDispatchEvent {
    Batch(Vec<DispatchRequest>),
    VerifiedBlank {
        blank_start_offset: i64,
        next_file_offset: i64,
    },
}

/// Largest batch the reader dispatches itself when the dispatcher has nothing queued or running.
/// Handing a small batch over costs a cross-task wake-up, which dominates put-to-consumable
/// latency on a lightly loaded Broker. Larger batches still go through the channel, so reading the
/// next chunk overlaps dispatching this one.
const INLINE_DISPATCH_MAX_MESSAGES: usize = 16;

impl ReputDispatchEvent {
    fn dispatches_inline(&self) -> bool {
        matches!(self, Self::Batch(batch) if batch.len() <= INLINE_DISPATCH_MAX_MESSAGES)
    }
}

impl ReputMessageService {
    pub(super) fn notify_handle(&self) -> ReputNotifyHandle {
        ReputNotifyHandle {
            new_message_notify: Arc::clone(&self.new_message_notify),
            pending_messages: Arc::clone(&self.pending_messages),
            dispatch_progress_notify: Arc::clone(&self.dispatch_progress_notify),
            inflight_dispatch_batches: Arc::clone(&self.inflight_dispatch_batches),
            started: Arc::clone(&self.started),
            position: Arc::clone(&self.position),
        }
    }

    pub(super) fn notify_message_arrive4multi_queue(&self, dispatch_request: &mut DispatchRequest) {
        if let Some(inner) = self.inner.as_ref() {
            inner
                .runtime_context
                .notify_message_arrive_for_multi_queue(dispatch_request);
        }
    }

    pub fn set_reput_from_offset(&mut self, reput_from_offset: i64) {
        self.reput_from_offset = Some(Arc::new(AtomicI64::new(reput_from_offset)));
        self.publish_position();
    }

    fn publish_position(&self) {
        self.position.lock().clone_from(&self.reput_from_offset);
    }

    /// Notify that new messages have arrived and need to be reput
    pub fn notify_new_message(&self) {
        notify_new_message(&self.pending_messages, &self.new_message_notify);
    }

    pub fn start(
        &mut self,
        runtime_scope: &StoreRuntimeScope,
        commit_log: CommitLogReadHandle,
        policy: ReputPolicy,
        dispatcher: CommitLogDispatchHandle,
        notify_message_arrive_in_batch: bool,
        runtime_context: ReputRuntimeContext,
    ) {
        if self.task_group.is_some() {
            return;
        }

        let task_group = crate::runtime::task_group(runtime_scope, "rocketmq-store.local-file.reput");

        // Create channel for decoupling read and dispatch
        let (dispatch_tx, mut dispatch_rx) = tokio::sync::mpsc::channel::<ReputDispatchEvent>(128);
        self.dispatch_tx = Some(dispatch_tx.clone());
        self.shutdown_token = CancellationToken::new();
        self.reput_from_offset
            .get_or_insert_with(|| Arc::new(AtomicI64::new(0)));
        self.publish_position();
        let reput_from_offset = self
            .reput_from_offset
            .get_or_insert_with(|| Arc::new(AtomicI64::new(0)))
            .clone();
        let dispatch_pipeline = super::reput_pipeline::ReputDispatchPipeline::new(
            dispatcher.clone(),
            runtime_scope,
            runtime_context.message_store_config.enable_async_reput,
            reput_read_max_bytes(runtime_context.message_store_config.as_ref()),
        );

        let mut inner = ReputMessageServiceInner {
            reput_from_offset,
            commit_log,
            policy,
            dispatch_pipeline: dispatch_pipeline.clone(),
            notify_message_arrive_in_batch,
            runtime_context: runtime_context.clone(),
        };
        self.inner = Some(inner.clone());
        *self.started.lock() = Some(inner.clone());

        let shutdown = self.shutdown_token.clone();
        let new_message_notify = self.new_message_notify.clone();
        let dispatch_progress_notify = self.dispatch_progress_notify.clone();
        let pending_messages = self.pending_messages.clone();
        let inflight_dispatch_batches = self.inflight_dispatch_batches.clone();

        // Task 1: Read messages from CommitLog and send to channel
        let shutdown_reader = shutdown.clone();
        if let Err(error) = task_group.spawn_service("reput-reader", async move {
            loop {
                tokio::select! {
                    _ = new_message_notify.notified() => {
                        // Process all available messages when notified
                        loop {
                            // Check if there are messages to process
                            if !inner.is_commit_log_available() {
                                if inner.has_unconfirmed_commit_log() {
                                    dispatch_progress_notify.notify_waiters();
                                    tokio::select! {
                                        _ = shutdown_reader.cancelled() => return,
                                        _ = new_message_notify.notified() => {}
                                        _ = tokio::time::sleep(UNCONFIRMED_RECHECK_INTERVAL) => {}
                                    }
                                    continue;
                                }
                                break;
                            }

                            // Read and parse messages, send to dispatch channel. Counted across
                            // the read: the offset moves before the batches exist.
                            inflight_dispatch_batches.fetch_add(1, Ordering::AcqRel);
                            let events = inner.read_and_parse_events().await;
                            if !events.is_empty() {
                                let mut channel_closed = false;
                                for event in events {
                                    // Only this reader adds work, and the dispatcher counts an event
                                    // until it is done. So when the read slot is all that was in
                                    // flight, nothing is queued or being dispatched, and dispatching
                                    // here keeps the order.
                                    let earlier_in_flight = inflight_dispatch_batches.fetch_add(1, Ordering::AcqRel);
                                    if earlier_in_flight == 1 && event.dispatches_inline() {
                                        dispatch_reput_event(
                                            &inner.dispatch_pipeline,
                                            &inner.runtime_context,
                                            inner.notify_message_arrive_in_batch,
                                            event,
                                        )
                                        .await;
                                        inflight_dispatch_batches.fetch_sub(1, Ordering::AcqRel);
                                        dispatch_progress_notify.notify_waiters();
                                        continue;
                                    }
                                    if dispatch_tx.send(event).await.is_err() {
                                        inflight_dispatch_batches.fetch_sub(1, Ordering::AcqRel);
                                        error!("Failed to send Reput dispatch event to channel, channel closed");
                                        channel_closed = true;
                                        break;
                                    }
                                }
                                inflight_dispatch_batches.fetch_sub(1, Ordering::AcqRel);
                                if channel_closed {
                                    break;
                                }

                                    // Decrement pending counter after successful send
                                    // Use saturating_sub to prevent underflow
                                    pending_messages
                                        .try_update(Ordering::Relaxed, Ordering::Relaxed, |x| {
                                            if x > 0 { Some(x - 1) } else { Some(0) }
                                        })
                                        .ok();
                                    dispatch_progress_notify.notify_waiters();
                            } else {
                                    inflight_dispatch_batches.fetch_sub(1, Ordering::AcqRel);
                                    // No more messages available at this offset
                                    dispatch_progress_notify.notify_waiters();
                                    if inner.has_unconfirmed_commit_log() {
                                        tokio::select! {
                                            _ = shutdown_reader.cancelled() => return,
                                            _ = new_message_notify.notified() => {}
                                            _ = tokio::time::sleep(UNCONFIRMED_RECHECK_INTERVAL) => {}
                                        }
                                        continue;
                                    }
                                    break;
                            }

                            // Check if there are still pending messages
                            // If no pending and no available, exit loop
                            if pending_messages.load(Ordering::Relaxed) == 0
                                && !inner.is_commit_log_available() {
                                break;
                            }
                        }
                    }
                    _ = shutdown_reader.cancelled() => {
                        break;
                    }
                }
            }
        }) {
            self.shutdown_token.cancel();
            self.dispatch_tx.take();
            self.inner.take();
            self.started.lock().take();
            error!("failed to spawn ReputMessageService reader: {error}");
            return;
        }

        // Task 2: Receive from channel and dispatch
        let shutdown_dispatcher = shutdown;
        let dispatcher_progress_notify = self.dispatch_progress_notify.clone();
        let dispatcher_inflight_batches = self.inflight_dispatch_batches.clone();
        if let Err(error) = task_group.spawn_service("reput-dispatcher", async move {
            loop {
                tokio::select! {
                    Some(event) = dispatch_rx.recv() => {
                        dispatch_reput_event(
                            &dispatch_pipeline,
                            &runtime_context,
                            notify_message_arrive_in_batch,
                            event,
                        ).await;
                        dispatcher_inflight_batches.fetch_sub(1, Ordering::AcqRel);
                        dispatcher_progress_notify.notify_waiters();
                    }
                    _ = shutdown_dispatcher.cancelled() => {
                        // Process remaining messages in channel before shutdown
                        while let Ok(event) = dispatch_rx.try_recv() {
                            dispatch_reput_event(
                                &dispatch_pipeline,
                                &runtime_context,
                                notify_message_arrive_in_batch,
                                event,
                            ).await;
                            dispatcher_inflight_batches.fetch_sub(1, Ordering::AcqRel);
                            dispatcher_progress_notify.notify_waiters();
                        }
                        break;
                    }
                }
            }
        }) {
            self.shutdown_token.cancel();
            self.dispatch_tx.take();
            task_group.cancel();
            error!("failed to spawn ReputMessageService dispatcher: {error}");
            self.task_group = Some(task_group);
            return;
        }

        self.task_group = Some(task_group);
        self.new_message_notify.notify_one();
    }

    pub(super) async fn wait_until_commit_log_dispatched(
        &self,
        inner: &ReputMessageServiceInner,
        timeout: Duration,
    ) -> bool {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let progress = self.dispatch_progress_notify.notified();
            if !inner.is_commit_log_available() {
                return true;
            }
            if tokio::time::timeout_at(deadline, progress).await.is_err() {
                return !inner.is_commit_log_available();
            }
        }
    }

    pub(super) async fn wait_until_release_checkpoint_drained(&self, deadline: ShutdownDeadline) -> bool {
        let Some(inner) = self.inner.as_ref() else {
            return self.inflight_dispatch_batches.load(Ordering::Acquire) == 0;
        };
        wait_until_drained(
            inner,
            &self.inflight_dispatch_batches,
            &self.dispatch_progress_notify,
            tokio::time::Instant::from_std(deadline.instant()),
        )
        .await
    }

    pub async fn run_once(
        &mut self,
        runtime_scope: &StoreRuntimeScope,
        commit_log: CommitLogReadHandle,
        policy: ReputPolicy,
        dispatcher: CommitLogDispatchHandle,
        notify_message_arrive_in_batch: bool,
        runtime_context: ReputRuntimeContext,
    ) {
        if self.task_group.is_some() {
            self.new_message_notify.notify_one();
            let deadline = ShutdownDeadline::after(Duration::from_secs(5));
            if !self.wait_until_release_checkpoint_drained(deadline).await {
                warn!("manual reput did not drain every background dispatch within five seconds");
            }
            return;
        }
        if self.reput_from_offset.is_none() {
            self.reput_from_offset = Some(Arc::new(AtomicI64::new(0)));
            self.publish_position();
        }
        if self.inner.is_none() {
            let reput_from_offset = self
                .reput_from_offset
                .get_or_insert_with(|| Arc::new(AtomicI64::new(0)))
                .clone();
            let dispatch_pipeline = super::reput_pipeline::ReputDispatchPipeline::new(
                dispatcher,
                runtime_scope,
                runtime_context.message_store_config.enable_async_reput,
                reput_read_max_bytes(runtime_context.message_store_config.as_ref()),
            );
            self.inner = Some(ReputMessageServiceInner {
                reput_from_offset,
                commit_log,
                policy,
                dispatch_pipeline,
                notify_message_arrive_in_batch,
                runtime_context,
            });
        }
        if let Some(inner) = self.inner.as_mut() {
            inner.do_reput().await;
        }
        // Without a background task group, do_reput awaits every derived-state
        // dispatch before returning. A trailing incomplete record cannot be
        // dispatched yet and must not keep a manual reput call waiting.
    }

    pub async fn shutdown(&mut self) {
        // Step 1: Wait for pending messages to be dispatched (max 5 seconds)
        if let Some(inner) = self.inner.as_ref() {
            self.wait_until_commit_log_dispatched(inner, Duration::from_secs(5))
                .await;

            // Warn if there are still undispatched messages
            if inner.is_commit_log_available() {
                warn!(
                    "shutdown ReputMessageService, but CommitLog have not finish to be dispatched, CommitLog max \
                     offset={}, reputFromOffset={}",
                    inner.commit_log.get_max_offset(),
                    inner.reput_from_offset.load(Ordering::Relaxed)
                );
            }
        }

        // Step 2: Notify tasks to shutdown
        self.shutdown_token.cancel();
        self.dispatch_tx.take();

        // Step 3: Wait for tasks to complete with timeout (3 seconds)
        if let Some(task_group) = self.task_group.take() {
            let report = task_group.shutdown(Duration::from_secs(3)).await;
            match crate::runtime::shutdown_report_result("ReputMessageService", report) {
                Ok(()) => info!("ReputMessageService tasks shut down successfully"),
                Err(error) => warn!("ReputMessageService task shutdown reported an error: {error}"),
            }
        }
        self.inner.take();
        self.started.lock().take();

        info!("ReputMessageService shutdown complete");
    }

    #[cfg(test)]
    pub(super) fn has_task_group(&self) -> bool {
        self.task_group.is_some()
    }

    #[inline]
    pub fn behind(&self) -> i64 {
        let Some(inner) = self.inner.as_ref() else {
            return 0;
        };
        inner.commit_log.get_confirm_offset() - inner.reput_from_offset.load(Ordering::Relaxed)
    }
}

//Construct a consumer queue and index file.
#[derive(Clone)]
pub(super) struct ReputMessageServiceInner {
    pub(super) reput_from_offset: Arc<AtomicI64>,
    pub(super) commit_log: CommitLogReadHandle,
    pub(super) policy: ReputPolicy,
    pub(super) dispatch_pipeline: super::reput_pipeline::ReputDispatchPipeline,
    pub(super) notify_message_arrive_in_batch: bool,
    pub(super) runtime_context: ReputRuntimeContext,
}

/// What a start reads back of the CommitLog at most for the native timer. A slave further behind
/// its master's deliveries than this writes the rest again if it is promoted.
const NATIVE_REPLAY_MAX_BYTES: i64 = 1 << 30;

const MIN_REPUT_READ_BYTES: usize = 1024 * 1024;
const COMMIT_LOG_RECORD_OVERHEAD_BUDGET: i32 = 64 * 1024;

pub(super) fn reput_read_max_bytes(config: &MessageStoreConfig) -> usize {
    let max_message_size = config.max_message_size.max(0);
    let max_record_size = if i32::MAX - max_message_size >= COMMIT_LOG_RECORD_OVERHEAD_BUDGET {
        max_message_size + COMMIT_LOG_RECORD_OVERHEAD_BUDGET
    } else {
        i32::MAX
    };
    usize::try_from(max_record_size)
        .unwrap_or(MIN_REPUT_READ_BYTES)
        .max(MIN_REPUT_READ_BYTES)
}

async fn dispatch_reput_batch(
    dispatch_pipeline: &super::reput_pipeline::ReputDispatchPipeline,
    runtime_context: &ReputRuntimeContext,
    notify_message_arrive_in_batch: bool,
    dispatch_batch: &mut [DispatchRequest],
) {
    let batch_size = dispatch_batch.len();
    let started = Instant::now();
    dispatch_pipeline.dispatch_batch(dispatch_batch).await;
    runtime_context
        .store_stats_service
        .record_reput_dispatch_batch(batch_size, started.elapsed());
    runtime_context.wake_timer_sources(dispatch_batch);

    if !notify_message_arrive_in_batch {
        for req in dispatch_batch.iter_mut() {
            runtime_context.notify_message_arrive_if_necessary(req);
        }
    }
}

async fn dispatch_reput_event(
    dispatch_pipeline: &super::reput_pipeline::ReputDispatchPipeline,
    runtime_context: &ReputRuntimeContext,
    notify_message_arrive_in_batch: bool,
    event: ReputDispatchEvent,
) {
    match event {
        ReputDispatchEvent::Batch(mut batch) => {
            dispatch_reput_batch(
                dispatch_pipeline,
                runtime_context,
                notify_message_arrive_in_batch,
                &mut batch,
            )
            .await;
        }
        ReputDispatchEvent::VerifiedBlank {
            blank_start_offset,
            next_file_offset,
        } => {
            dispatch_pipeline
                .dispatch_commit_log_blank(blank_start_offset, next_file_offset)
                .await;
        }
    }
}

impl ReputMessageServiceInner {
    pub async fn do_reput(&mut self) {
        let reput_from_offset = self.reput_from_offset.load(Ordering::Relaxed);
        if reput_from_offset < self.commit_log.get_min_offset() {
            warn!(
                "The reputFromOffset={} is smaller than minPyOffset={}, this usually indicate that the dispatch \
                 behind too much and the commitlog has expired.",
                reput_from_offset,
                self.commit_log.get_min_offset()
            );
            self.reput_from_offset
                .store(self.commit_log.get_min_offset(), Ordering::Release);
        }
        let mut do_next = true;
        let mut dispatch_batch: Vec<DispatchRequest> = Vec::with_capacity(64);

        while do_next && self.is_commit_log_available() {
            let Some(mut result) = self.commit_log.get_data_bounded(
                self.reput_from_offset.load(Ordering::Acquire),
                reput_read_max_bytes(self.runtime_context.message_store_config.as_ref()),
            ) else {
                break;
            };
            self.reput_from_offset
                .store(result.start_offset() as i64, Ordering::Release);
            let scan_start_offset = result.start_offset() as i64;
            let mut read_size = 0i32;
            while read_size < result.size()
                && self.reput_from_offset.load(Ordering::Acquire) < self.get_reput_end_offset()
                && do_next
            {
                let Some(bytes) = result.bytes_mut() else {
                    warn!("commitlog data is missing bytes during reput dispatch");
                    break;
                };
                if !reput_record_is_complete(bytes) {
                    break;
                }
                let offset = self.reput_from_offset.load(Ordering::Acquire);
                let segment_remaining =
                    usize::try_from(self.commit_log.roll_next_file(offset).saturating_sub(offset)).unwrap_or(0);
                let dispatch_request = commit_log::check_message_and_return_size_in_segment(
                    commit_log::CommitLogRecordWindow {
                        bytes,
                        segment_remaining,
                    },
                    false,
                    false,
                    false,
                    &self.runtime_context.message_store_config,
                    self.runtime_context.max_delay_level,
                    self.runtime_context.delay_level_table.as_ref(),
                );
                let size = if dispatch_request.buffer_size == -1 {
                    dispatch_request.msg_size
                } else {
                    dispatch_request.buffer_size
                };
                if self.reput_from_offset.load(Ordering::Acquire) + size as i64 > self.get_reput_end_offset() {
                    do_next = false;
                    break;
                }
                if dispatch_request.success {
                    match dispatch_request.msg_size.cmp(&0) {
                        std::cmp::Ordering::Greater => {
                            // Update stats before moving dispatch_request
                            if !self.runtime_context.message_store_config.duplication_enable
                                && self.runtime_context.store_runtime_state.broker_role() == BrokerRole::Slave
                            {
                                self.runtime_context
                                    .store_stats_service
                                    .add_single_put_message_topic_times_total(
                                        dispatch_request.topic.as_str(),
                                        dispatch_request.batch_size as usize,
                                    );
                                self.runtime_context
                                    .store_stats_service
                                    .add_single_put_message_topic_size_total(
                                        dispatch_request.topic.as_str(),
                                        dispatch_request.msg_size as usize,
                                    );
                            }

                            // Batch dispatch: accumulate requests (no clone needed)
                            dispatch_batch.push(dispatch_request);

                            // Dispatch batch when reaching threshold or at end
                            if dispatch_batch.len() >= 32 {
                                dispatch_reput_batch(
                                    &self.dispatch_pipeline,
                                    &self.runtime_context,
                                    self.notify_message_arrive_in_batch,
                                    &mut dispatch_batch,
                                )
                                .await;
                                dispatch_batch.clear();
                            }

                            self.reput_from_offset.fetch_add(size as i64, Ordering::AcqRel);
                            read_size += size;
                        }
                        std::cmp::Ordering::Equal => {
                            if !dispatch_batch.is_empty() {
                                dispatch_reput_batch(
                                    &self.dispatch_pipeline,
                                    &self.runtime_context,
                                    self.notify_message_arrive_in_batch,
                                    &mut dispatch_batch,
                                )
                                .await;
                                dispatch_batch.clear();
                            }
                            let blank_start_offset = self.reput_from_offset.load(Ordering::Relaxed);
                            let next_file_offset = self.commit_log.roll_next_file(blank_start_offset);
                            self.dispatch_pipeline
                                .dispatch_commit_log_blank(blank_start_offset, next_file_offset)
                                .await;
                            self.reput_from_offset.store(next_file_offset, Ordering::SeqCst);
                            read_size = result.size();
                        }
                        std::cmp::Ordering::Less => {}
                    }
                } else if size > 0 {
                    error!(
                        "[BUG]read total count not equals msg total size. reputFromOffset={}",
                        self.reput_from_offset.load(Ordering::Relaxed)
                    );
                    self.reput_from_offset.fetch_add(size as i64, Ordering::SeqCst);
                } else {
                    do_next = false;
                    if LocalFileMessageStore::is_dledger_commit_log_enabled_config(
                        self.runtime_context.message_store_config.as_ref(),
                    ) {
                        warn!("reput reached an unsupported DLedger branch; stopping batch dispatch for this tick");
                    }
                }
            }
            // An incomplete trailing record must wait for the next trigger rather than
            // repeatedly reading the same bytes in this invocation.
            if self.reput_from_offset.load(Ordering::Acquire) <= scan_start_offset {
                break;
            }
        }

        // Dispatch remaining messages in batch
        if !dispatch_batch.is_empty() {
            dispatch_reput_batch(
                &self.dispatch_pipeline,
                &self.runtime_context,
                self.notify_message_arrive_in_batch,
                &mut dispatch_batch,
            )
            .await;
        }
        self.record_dispatch_behind_bytes();
    }

    pub(super) fn is_commit_log_available(&self) -> bool {
        self.policy.is_available(
            self.reput_from_offset.load(Ordering::Relaxed),
            self.commit_log.get_confirm_offset(),
            self.commit_log.get_max_offset(),
        )
    }

    pub(super) fn has_unconfirmed_commit_log(&self) -> bool {
        self.policy.has_unconfirmed(
            self.reput_from_offset.load(Ordering::Relaxed),
            self.commit_log.get_confirm_offset(),
            self.commit_log.get_max_offset(),
        )
    }

    pub(super) fn get_reput_end_offset(&self) -> i64 {
        self.policy
            .end_offset(self.commit_log.get_confirm_offset(), self.commit_log.get_max_offset())
    }

    pub(super) fn record_dispatch_behind_bytes(&self) {
        let behind = self.policy.behind_bytes(
            self.reput_from_offset.load(Ordering::Relaxed),
            self.commit_log.get_confirm_offset(),
            self.commit_log.get_max_offset(),
        );
        self.runtime_context
            .store_stats_service
            .set_reput_dispatch_behind_bytes(behind);
    }

    pub fn reput_from_offset(&self) -> i64 {
        self.reput_from_offset.load(Ordering::Relaxed)
    }

    pub fn set_reput_from_offset(&mut self, reput_from_offset: i64) {
        self.reput_from_offset.store(reput_from_offset, Ordering::SeqCst);
    }

    /// Reads one ordered group of messages and verified CommitLog boundaries.
    async fn read_and_parse_events(&mut self) -> Vec<ReputDispatchEvent> {
        let reput_from_offset = self.reput_from_offset.load(Ordering::Relaxed);
        if reput_from_offset < self.commit_log.get_min_offset() {
            warn!(
                "The reputFromOffset={} is smaller than minPyOffset={}, this usually indicate that the dispatch \
                 behind too much and the commitlog has expired.",
                reput_from_offset,
                self.commit_log.get_min_offset()
            );
            self.reput_from_offset
                .store(self.commit_log.get_min_offset(), Ordering::Release);
        }

        if !self.is_commit_log_available() {
            self.record_dispatch_behind_bytes();
            return Vec::new();
        }

        let mut dispatch_batch: Vec<DispatchRequest> = Vec::with_capacity(64);
        let mut events = Vec::with_capacity(2);

        let Some(mut result) = self.commit_log.get_data_bounded(
            self.reput_from_offset.load(Ordering::Acquire),
            reput_read_max_bytes(self.runtime_context.message_store_config.as_ref()),
        ) else {
            return Vec::new();
        };
        self.reput_from_offset
            .store(result.start_offset() as i64, Ordering::Release);
        let mut read_size = 0i32;

        while read_size < result.size()
            && self.reput_from_offset.load(Ordering::Acquire) < self.get_reput_end_offset()
            && dispatch_batch.len() < 64
        {
            let Some(bytes) = result.bytes_mut() else {
                warn!("commitlog data is missing bytes during batch reput dispatch");
                break;
            };
            if !reput_record_is_complete(bytes) {
                break;
            }
            let offset = self.reput_from_offset.load(Ordering::Acquire);
            let segment_remaining =
                usize::try_from(self.commit_log.roll_next_file(offset).saturating_sub(offset)).unwrap_or(0);
            let dispatch_request = commit_log::check_message_and_return_size_in_segment(
                commit_log::CommitLogRecordWindow {
                    bytes,
                    segment_remaining,
                },
                false,
                false,
                false,
                &self.runtime_context.message_store_config,
                self.runtime_context.max_delay_level,
                self.runtime_context.delay_level_table.as_ref(),
            );
            let size = if dispatch_request.buffer_size == -1 {
                dispatch_request.msg_size
            } else {
                dispatch_request.buffer_size
            };

            if self.reput_from_offset.load(Ordering::Acquire) + size as i64 > self.get_reput_end_offset() {
                break;
            }

            if dispatch_request.success {
                match dispatch_request.msg_size.cmp(&0) {
                    std::cmp::Ordering::Greater => {
                        // Update stats before moving dispatch_request
                        if !self.runtime_context.message_store_config.duplication_enable
                            && self.runtime_context.store_runtime_state.broker_role() == BrokerRole::Slave
                        {
                            self.runtime_context
                                .store_stats_service
                                .add_single_put_message_topic_times_total(
                                    dispatch_request.topic.as_str(),
                                    dispatch_request.batch_size as usize,
                                );
                            self.runtime_context
                                .store_stats_service
                                .add_single_put_message_topic_size_total(
                                    dispatch_request.topic.as_str(),
                                    dispatch_request.msg_size as usize,
                                );
                        }

                        // Move dispatch_request into batch (no clone needed)
                        dispatch_batch.push(dispatch_request);
                        self.reput_from_offset.fetch_add(size as i64, Ordering::AcqRel);
                        read_size += size;
                    }
                    std::cmp::Ordering::Equal => {
                        if !dispatch_batch.is_empty() {
                            events.push(ReputDispatchEvent::Batch(std::mem::take(&mut dispatch_batch)));
                        }
                        let blank_start_offset = self.reput_from_offset.load(Ordering::Relaxed);
                        let next_file_offset = self.commit_log.roll_next_file(blank_start_offset);
                        events.push(ReputDispatchEvent::VerifiedBlank {
                            blank_start_offset,
                            next_file_offset,
                        });
                        self.reput_from_offset.store(next_file_offset, Ordering::SeqCst);
                        read_size = result.size();
                    }
                    std::cmp::Ordering::Less => {}
                }
            } else if size > 0 {
                error!(
                    "[BUG]read total count not equals msg total size. reputFromOffset={}",
                    self.reput_from_offset.load(Ordering::Relaxed)
                );
                self.reput_from_offset.fetch_add(size as i64, Ordering::SeqCst);
            } else {
                if LocalFileMessageStore::is_dledger_commit_log_enabled_config(
                    self.runtime_context.message_store_config.as_ref(),
                ) {
                    warn!(
                        "read_and_parse_batch reached an unsupported DLedger branch; stopping batch dispatch for this \
                         tick"
                    );
                }
                break;
            }
        }

        self.record_dispatch_behind_bytes();

        if !dispatch_batch.is_empty() {
            events.push(ReputDispatchEvent::Batch(dispatch_batch));
        }
        events
    }
}

#[cfg(test)]
mod bounded_reput_read_tests {
    use super::*;

    #[test]
    fn read_budget_covers_one_maximum_encoded_message() {
        let config = MessageStoreConfig {
            max_message_size: 4 * 1024 * 1024,
            ..MessageStoreConfig::default()
        };

        assert_eq!(
            reput_read_max_bytes(&config),
            config.max_message_size as usize + COMMIT_LOG_RECORD_OVERHEAD_BUDGET as usize
        );
    }

    #[test]
    fn partial_message_waits_for_the_next_bounded_read() {
        let mut frame = Vec::new();
        frame.extend_from_slice(&16i32.to_be_bytes());
        frame.extend_from_slice(&commit_log::MESSAGE_MAGIC_CODE.to_be_bytes());
        frame.extend_from_slice(&[0; 4]);

        assert!(!reput_record_is_complete(&Bytes::from(frame)));
    }

    #[test]
    fn blank_marker_only_requires_its_header() {
        let mut frame = Vec::new();
        frame.extend_from_slice(&(16 * 1024 * 1024i32).to_be_bytes());
        frame.extend_from_slice(&commit_log::BLANK_MAGIC_CODE.to_be_bytes());

        assert!(reput_record_is_complete(&Bytes::from(frame.clone())));

        for (segment_remaining, valid) in [(16 * 1024 * 1024, true), (8, false)] {
            let mut marker = Bytes::from(frame.clone());
            let request = commit_log::check_message_and_return_size_in_segment(
                commit_log::CommitLogRecordWindow {
                    bytes: &mut marker,
                    segment_remaining,
                },
                false,
                false,
                false,
                &Arc::new(MessageStoreConfig::default()),
                0,
                &BTreeMap::new(),
            );
            assert_eq!(request.success, valid);
            assert_eq!(request.msg_size, if valid { 0 } else { -1 });
            assert_eq!(marker.len(), if valid { 0 } else { 8 });
        }
    }
}

#[cfg(all(test, feature = "tieredstore"))]
mod tiered_topic_deletion {
    use rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy;
    use rocketmq_tieredstore::TieredDispatchRequest;
    use rocketmq_tieredstore::TieredDispatcher;
    use rocketmq_tieredstore::TieredMessageFetcher;
    use rocketmq_tieredstore::TieredStorageLevel;
    use rocketmq_tieredstore::TieredStoreConfig;

    use super::*;

    async fn open(root: &tempfile::TempDir) -> LocalFileMessageStore {
        let config = MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            ha_listen_port: 0,
            timer_wheel_enable: false,
            tiered_store_config: Some(TieredStoreConfig {
                storage_level: TieredStorageLevel::Force,
                store_path_root_dir: root.path().join("tiered"),
                delete_file_enable: false,
                ..TieredStoreConfig::default()
            }),
            ..MessageStoreConfig::default()
        };
        let mut store = LocalFileMessageStore::try_new(
            Arc::new(config),
            MicroBatchPolicy::disabled(1).unwrap(),
            Arc::new(StoreRuntimeConfig::default()),
            Arc::new(DashMap::new()),
            None,
            false,
            crate::runtime::test_service_context("tiered-delete"),
        )
        .unwrap()
        .unwrap();
        store.wire_owned_root_dependencies().unwrap();
        store.init().await.unwrap();
        assert!(store.load().await);
        store.start().await.unwrap();
        store
    }

    async fn until(check: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !check() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("tiered topic state failed to converge");
    }

    async fn append(store: &mut LocalFileMessageStore, name: &'static str, marker: u8) {
        let mut message = crate::append::test_message();
        message.message_mut().set_topic(CheetahString::from_static_str(name));
        message.metadata_mut().queue_id = 0;
        message.message_mut().set_body(Some(Bytes::from(vec![marker; 256])));
        assert_eq!(
            store.put_message(message).await.put_message_status(),
            PutMessageStatus::PutOk
        );
        let end = store.commit_log.get_max_offset();
        while store.try_flush().unwrap().durable < end {
            tokio::task::yield_now().await;
        }
        let dispatcher = store.tiered_store.as_ref().unwrap().inner().dispatcher();
        until(|| {
            dispatcher
                .health()
                .cursor()
                .is_some_and(|c| c.next_offset() == end as u64)
        })
        .await;
    }

    async fn assert_body(store: &LocalFileMessageStore, topic: &str, marker: u8) {
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        let fetched = tiered.fetcher().get_message(topic.into(), 0, 0, 2).await.unwrap();
        assert_eq!(fetched.messages.len(), 1);
        assert!(fetched.messages[0].bytes.windows(256).any(|b| b == [marker; 256]));
    }

    #[tokio::test]
    async fn delete_purges_only_the_requested_topic_and_permits_recreation() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        append(&mut store, "TopicA", 1).await;
        append(&mut store, "TopicAB", 2).await;
        assert_body(&store, "TopicA", 1).await;
        assert_eq!(store.delete_topics(vec![&"TopicA".into()]), 1);
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        until(|| {
            tiered.consume_queue_min_offset("TopicA", 0).is_none()
                && !root.path().join("tiered/TopicA").exists()
                && std::fs::read_to_string(root.path().join("tiered/config/tieredStoreMetadata.json"))
                    .is_ok_and(|s| !s.contains("TopicA/") && !s.contains("\"TopicA\""))
        })
        .await;
        assert_body(&store, "TopicAB", 2).await;
        append(&mut store, "TopicA", 3).await;
        assert_body(&store, "TopicA", 3).await;
        store.shutdown().await;
    }

    async fn historical(store: &LocalFileMessageStore, topic: &str) {
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        tiered
            .dispatcher()
            .dispatch(TieredDispatchRequest {
                topic: topic.into(),
                queue_id: 0,
                queue_offset: 0,
                commit_log_offset: 0,
                message_size: 4,
                tags_code: 0,
                store_timestamp: 10,
                keys: None,
                uniq_key: None,
                offset_id: None,
                sys_flag: 0,
                body: Some(Bytes::from_static(b"past")),
            })
            .await
            .unwrap();
        until(|| tiered.consume_queue_min_offset(topic, 0) == Some(0)).await;
    }

    #[tokio::test]
    async fn explicit_delete_also_reaches_topics_without_local_queues() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        historical(&store, "tiered-only").await;
        assert_eq!(store.delete_topics(vec![&"tiered-only".into()]), 0);
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        until(|| {
            tiered.consume_queue_min_offset("tiered-only", 0).is_none()
                && !root.path().join("tiered/tiered-only").exists()
        })
        .await;
        store.shutdown().await;
    }

    #[tokio::test]
    async fn clean_unused_keeps_retained_and_filtered_history() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        for topic in ["unused", "retain", "rmq_sys_legacy", "%LMQ%legacy"] {
            historical(&store, topic).await;
        }
        assert_eq!(store.clean_unused_topic(&HashSet::from(["retain".into()])), 0);
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        until(|| tiered.consume_queue_min_offset("unused", 0).is_none() && !root.path().join("tiered/unused").exists())
            .await;
        for topic in ["retain", "rmq_sys_legacy", "%LMQ%legacy"] {
            assert_eq!(tiered.consume_queue_min_offset(topic, 0), Some(0));
        }
        store.shutdown().await;
    }
}
