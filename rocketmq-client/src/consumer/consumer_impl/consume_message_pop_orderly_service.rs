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

use std::hash::Hash;
use std::hash::Hasher;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Duration;
use std::time::Instant;

use cheetah_string::CheetahString;
use dashmap::DashSet;
use parking_lot::Mutex;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::StoredMessage;

use rocketmq_observability::metrics::client::ClientMetrics;
use rocketmq_observability::TelemetryHandle;
use rocketmq_protocol::protocol::body::cm_result::CMResult;
use rocketmq_protocol::protocol::body::consume_message_directly_result::ConsumeMessageDirectlyResult;
use rocketmq_protocol::protocol::heartbeat::message_model::MessageModel;
use rocketmq_protocol::protocol::namespace_util::NamespaceUtil;
use rocketmq_runtime::ScheduledTaskControl;
use rocketmq_runtime::ScheduledTaskSnapshot;
use serde::Serialize;
use tokio::sync::Semaphore;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::base::client_config::ClientConfig;
use crate::consumer::ack_result::AckResult;
use crate::consumer::consumer_impl::bounded_consume_scheduler::BoundedConsumeScheduler;
use crate::consumer::consumer_impl::bounded_consume_scheduler::ConsumeDisposition;
use crate::consumer::consumer_impl::consume_message_service::ConsumeMessageServiceTrait;
use crate::consumer::consumer_impl::default_mq_push_consumer_impl::DefaultMQPushConsumerImpl;
use crate::consumer::consumer_impl::pop_process_queue::PopProcessQueue;
use crate::consumer::consumer_impl::process_queue::ProcessQueue;
use crate::consumer::default_mq_push_consumer::ConsumerConfig;
use crate::consumer::listener::consume_orderly_context::ConsumeOrderlyContext;
use crate::consumer::listener::consume_orderly_status::ConsumeOrderlyStatus;
use crate::consumer::listener::message_listener_orderly::ArcMessageListenerOrderly;
use crate::consumer::message_queue_lock::MessageQueueLock;
use crate::runtime::schedule_client_fixed_delay_controlled_task_with_context;
use crate::runtime::spawn_consume_listener_with_context;
use crate::runtime::ClientRuntime;
use crate::runtime::ClientScheduledTaskHandle;
use rocketmq_runtime::ChildServiceContext;

pub struct ConsumeMessagePopOrderlyService {
    service_context: ChildServiceContext,
    telemetry_handle: TelemetryHandle,
    client_metrics: ClientMetrics,
    pub(crate) default_mqpush_consumer_impl: Option<Weak<DefaultMQPushConsumerImpl>>,
    pub(crate) client_config: Arc<ClientConfig>,
    pub(crate) consumer_config: Arc<ConsumerConfig>,
    pub(crate) consumer_group: CheetahString,
    pub(crate) message_listener: ArcMessageListenerOrderly,
    pub(crate) concurrency_limiter: Arc<Semaphore>,
    pub(crate) max_concurrency: Arc<AtomicUsize>,
    pub(self) consume_request_set: Arc<DashSet<PopConsumeKey>>,
    pub(crate) message_queue_lock: MessageQueueLock,
    pub(crate) stopped: Arc<AtomicBool>,
    pub(crate) active_tasks: Arc<AtomicUsize>,
    pub(crate) lock_refresh_task: Arc<Mutex<Option<PopOrderlyTaskHandle>>>,
    consume_scheduler: BoundedConsumeScheduler<RegisteredRequest>,
}

const POP_ORDERLY_SCHEDULER_CAPACITY: usize = 4_096;

pub(crate) struct PopOrderlyTaskHandle(ClientScheduledTaskHandle);

impl PopOrderlyTaskHandle {
    async fn shutdown(self, timeout: Duration) -> bool {
        let report = self.0.shutdown(timeout).await;
        if !report.is_healthy() {
            warn!(
                report = %report.to_json(),
                "pop orderly lock refresh task shutdown report is unhealthy"
            );
        }
        report.is_healthy()
    }

    fn task_count(&self) -> usize {
        self.0.task_count()
    }

    fn schedule_snapshot(&self) -> Vec<ScheduledTaskSnapshot> {
        self.0.schedule_snapshot()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct PopOrderlyLockRefreshLifecycleProbe {
    pub task_count_before_self_stop: usize,
    pub task_count_after_self_stop: usize,
    pub task_count_after_shutdown: usize,
    pub scheduled_runs: u64,
    pub scheduled_skips: u64,
    pub scheduled_overlaps: u64,
    pub scheduled_failures: u64,
    pub shutdown_elapsed_us: u128,
    pub healthy: bool,
}

/// Default callback implementation for acknowledgment operations
struct DefaultAckCallback;

impl crate::consumer::ack_callback::AckCallback for DefaultAckCallback {
    fn on_success(&self, _ack_result: AckResult) {}

    fn on_exception(&self, e: crate::ClientError) {
        error!("change_invisible_time callback exception: {}", e);
    }
}

#[allow(deprecated)]
fn record_orderly_process_event<E>(
    span: &tracing::Span,
    status: &Result<ConsumeOrderlyStatus, E>,
    message_count: usize,
) {
    match status {
        Ok(ConsumeOrderlyStatus::Success | ConsumeOrderlyStatus::Commit) => {
            crate::consumer::consumer_impl::observability::record_process_event(
                span,
                "RocketMQ CONSUMER ACK",
                "success",
                message_count,
            );
        }
        Ok(ConsumeOrderlyStatus::Rollback | ConsumeOrderlyStatus::SuspendCurrentQueueAMoment) => {
            crate::consumer::consumer_impl::observability::record_process_event(
                span,
                "RocketMQ CONSUMER RETRY",
                "reconsume_later",
                message_count,
            );
        }
        Err(_) => {
            crate::consumer::consumer_impl::observability::record_process_event(
                span,
                "RocketMQ CONSUMER RETRY",
                "exception",
                message_count,
            );
        }
    }
}

impl ConsumeMessagePopOrderlyService {
    pub fn new(
        service_context: ChildServiceContext,
        telemetry_handle: TelemetryHandle,
        client_metrics: ClientMetrics,
        client_config: Arc<ClientConfig>,
        consumer_config: Arc<ConsumerConfig>,
        consumer_group: CheetahString,
        message_listener: ArcMessageListenerOrderly,
        default_mqpush_consumer_impl: Option<Weak<DefaultMQPushConsumerImpl>>,
    ) -> Self {
        let consume_thread = consumer_config.consume_thread_min;
        Self {
            service_context,
            telemetry_handle,
            client_metrics,
            default_mqpush_consumer_impl,
            client_config,
            consumer_config,
            consumer_group,
            message_listener,
            concurrency_limiter: Arc::new(Semaphore::new(consume_thread as usize)),
            max_concurrency: Arc::new(AtomicUsize::new(consume_thread as usize)),
            consume_request_set: Arc::new(DashSet::new()),
            message_queue_lock: Default::default(),
            stopped: Arc::new(AtomicBool::new(false)),
            active_tasks: Arc::new(AtomicUsize::new(0)),
            lock_refresh_task: Arc::new(Mutex::new(None)),
            consume_scheduler: BoundedConsumeScheduler::new(POP_ORDERLY_SCHEDULER_CAPACITY)
                .expect("the fixed POP orderly scheduler capacity must be non-zero"),
        }
    }

    fn consumer_impl(&self) -> Option<Arc<DefaultMQPushConsumerImpl>> {
        self.default_mqpush_consumer_impl.as_ref().and_then(Weak::upgrade)
    }

    pub async fn lock_mq_periodically(&self) {
        if self.stopped.load(Ordering::Acquire) {
            return;
        }

        let Some(default_mqpush_consumer_impl) = self.consumer_impl() else {
            warn!(
                "lockMQPeriodically skipped: DefaultMQPushConsumerImpl is not initialized, group={}",
                self.consumer_group
            );
            return;
        };

        use crate::consumer::consumer_impl::re_balance::Rebalance;
        default_mqpush_consumer_impl.rebalance_impl.lock_all().await;
    }

    fn start_lock_refresh_with_schedule(&self, initial_delay: Duration, period: Duration) {
        let stopped = self.stopped.clone();
        let default_mqpush_consumer_impl = match &self.default_mqpush_consumer_impl {
            Some(impl_) => impl_.clone(),
            None => return,
        };

        let handle = schedule_client_fixed_delay_controlled_task_with_context(
            &self.service_context,
            "rocketmq-client-pop-orderly-lock-refresh",
            initial_delay,
            period,
            move || {
                let stopped = stopped.clone();
                let default_mqpush_consumer_impl = default_mqpush_consumer_impl.clone();
                async move {
                    if stopped.load(Ordering::Acquire) {
                        return ScheduledTaskControl::Stop;
                    }

                    let Some(impl_) = default_mqpush_consumer_impl.upgrade() else {
                        return ScheduledTaskControl::Stop;
                    };

                    use crate::consumer::consumer_impl::re_balance::Rebalance;
                    impl_.rebalance_impl.lock_all().await;
                    ScheduledTaskControl::Continue
                }
            },
        )
        .map(PopOrderlyTaskHandle)
        .map_err(|error| {
            warn!("Failed to spawn rocketmq-client-pop-orderly-lock-refresh background task: {error}");
        })
        .ok();

        *self.lock_refresh_task.lock() = handle;
    }

    fn lock_refresh_task_count(&self) -> usize {
        self.lock_refresh_task
            .lock()
            .as_ref()
            .map(PopOrderlyTaskHandle::task_count)
            .unwrap_or_default()
    }

    fn lock_refresh_snapshot(&self) -> Vec<ScheduledTaskSnapshot> {
        self.lock_refresh_task
            .lock()
            .as_ref()
            .map(PopOrderlyTaskHandle::schedule_snapshot)
            .unwrap_or_default()
    }

    pub fn reset_namespace(&self, msgs: &mut [Arc<StoredMessage>]) {
        let namespace = self.client_config.resolved_namespace().unwrap_or_default();
        if namespace.is_empty() {
            return;
        }

        for msg in msgs {
            let topic = msg.topic().to_string();
            Arc::make_mut(msg).topic = CheetahString::from_string(NamespaceUtil::without_namespace_with_namespace(
                topic.as_str(),
                namespace.as_str(),
            ));
        }
    }

    fn resize_available_permits(semaphore: &Semaphore, old_total: usize, new_total: usize) {
        let available = semaphore.available_permits();
        let in_flight = old_total.saturating_sub(available);
        let target_available = new_total.saturating_sub(in_flight);

        match target_available.cmp(&available) {
            std::cmp::Ordering::Greater => semaphore.add_permits(target_available - available),
            std::cmp::Ordering::Less => {
                let _ = semaphore.forget_permits(available - target_available);
            }
            std::cmp::Ordering::Equal => {}
        }
    }

    async fn submit_consume_request(&self, _this: Arc<Self>, request: ConsumeRequest, _force: bool) {
        let key = request.key();
        if !self.consume_request_set.insert(key.clone()) {
            return;
        }
        request.process_queue.inc_found_msg(request.msgs.len());
        let registered = RegisteredRequest {
            pending_acks: request.msgs.len(),
            request,
            _registration: PopRegistration {
                key,
                registrations: Arc::clone(&self.consume_request_set),
            },
        };
        if let Err(error) = self.consume_scheduler.schedule(registered).await {
            let rejected = error.into_item();
            warn!(group = %self.consumer_group, mq = %rejected.request.message_queue,
                "POP orderly consume request rejected during shutdown");
        }
    }

    async fn unlock_all_message_queues(&self) {
        if let Some(impl_) = self.consumer_impl() {
            use crate::consumer::consumer_impl::re_balance::Rebalance;
            impl_.rebalance_impl.unlock_all(false).await;
        }
    }

    fn get_max_reconsume_times(&self) -> i32 {
        if self.consumer_config.max_reconsume_times == -1 {
            i32::MAX
        } else {
            self.consumer_config.max_reconsume_times
        }
    }

    async fn check_reconsume_times(&self, msgs: &mut Vec<Arc<StoredMessage>>) -> bool {
        let mut retry = Vec::with_capacity(msgs.len());
        let max_times = self.get_max_reconsume_times();
        for mut msg in std::mem::take(msgs) {
            let reconsume_times = msg.meta.reconsume_times;
            if reconsume_times >= max_times {
                if let Err(error) = Arc::make_mut(&mut msg)
                    .properties
                    .set(MessageConst::PROPERTY_RECONSUME_TIME, &reconsume_times.to_string())
                {
                    tracing::warn!(%error, "could not attach POP retry count");
                    retry.push(msg);
                    continue;
                }
                if self.send_message_back(msg.as_ref()).await {
                    self.ack_messages(std::slice::from_ref(&msg)).await;
                    continue;
                }
            }
            Arc::make_mut(&mut msg).meta.reconsume_times = reconsume_times.saturating_add(1);
            retry.push(msg);
        }
        *msgs = retry;
        !msgs.is_empty()
    }

    async fn send_message_back(&self, msg: &StoredMessage) -> bool {
        use rocketmq_model::common::message::message_single::Message;

        let retry_topic = format!("%RETRY%{}", self.consumer_group);

        let mut new_msg = match Message::builder()
            .topic(&retry_topic)
            .body(msg.body.clone().unwrap_or_default())
            .build()
        {
            Ok(message) => message,
            Err(error) => {
                error!(
                    "sendMessageBack skipped: failed to build retry message, group={} msg={:?}, error={}",
                    self.consumer_group, msg, error
                );
                return false;
            }
        };

        *new_msg.properties_mut() = msg.properties.clone();
        new_msg.set_flag(msg.meta.flag);
        let origin_msg_id = super::retry_origin_message_id(msg);
        let max_reconsume_times = self.get_max_reconsume_times();
        let retry_properties = (|| {
            new_msg.put_property(MessageConst::PROPERTY_ORIGIN_MESSAGE_ID, origin_msg_id)?;
            new_msg.put_property(MessageConst::PROPERTY_RETRY_TOPIC, msg.topic())?;
            new_msg.put_property(
                MessageConst::PROPERTY_RECONSUME_TIME,
                (msg.meta.reconsume_times).to_string(),
            )?;
            new_msg.put_property(
                MessageConst::PROPERTY_MAX_RECONSUME_TIMES,
                max_reconsume_times.to_string(),
            )?;
            new_msg.set_delay_time_level(3 + msg.meta.reconsume_times)
        })();
        if let Err(error) = retry_properties {
            error!(
                "sendMessageBack skipped: retry message properties are invalid, group={} error={}",
                self.consumer_group, error
            );
            return false;
        }

        if let Some(impl_) = self.consumer_impl() {
            if let Some(client_factory) = impl_.get_mq_client_factory() {
                match client_factory.send_with_default_producer_impl(new_msg).await {
                    Ok(_) => true,
                    Err(e) => {
                        error!("sendMessageBack failed: {:?}, msg: {:?}", e, msg);
                        false
                    }
                }
            } else {
                false
            }
        } else {
            false
        }
    }

    async fn change_invisible_time(&self, msg: &StoredMessage, invisible_time: u64) {
        if let Some(impl_) = self.consumer_impl() {
            if let Some(extra_info) = msg.property("POP_CK") {
                let result = impl_
                    .change_pop_invisible_time_async(
                        msg.topic(),
                        &self.consumer_group,
                        extra_info,
                        invisible_time,
                        DefaultAckCallback,
                    )
                    .await;

                if let Err(e) = result {
                    error!(
                        "change_invisible_time failed, msg: {:?}, time: {}, error: {}",
                        msg, invisible_time, e
                    );
                }
            } else {
                warn!("change_invisible_time: message missing POP_CK property");
            }
        }
    }

    async fn process_consume_result(
        &self,
        msgs: &[Arc<StoredMessage>],
        status: Result<ConsumeOrderlyStatus, crate::ClientError>,
        context: &ConsumeOrderlyContext,
    ) -> bool {
        let status = match status {
            Ok(s) => s,
            Err(e) => {
                error!("consume exception: {:?}", e);
                ConsumeOrderlyStatus::SuspendCurrentQueueAMoment
            }
        };

        match status {
            ConsumeOrderlyStatus::Success => {
                self.ack_messages(msgs).await;
                true
            }
            ConsumeOrderlyStatus::SuspendCurrentQueueAMoment => {
                let suspend_time = if context.get_suspend_current_queue_time_millis() > 0 {
                    context.get_suspend_current_queue_time_millis() as u64
                } else {
                    1000
                };
                for msg in msgs {
                    self.change_invisible_time(msg.as_ref(), suspend_time).await;
                }
                false
            }
            #[allow(deprecated)]
            ConsumeOrderlyStatus::Commit => {
                self.ack_messages(msgs).await;
                true
            }
            #[allow(deprecated)]
            ConsumeOrderlyStatus::Rollback => {
                warn!(
                    "Consumer group {} received deprecated Rollback status, reverting messages",
                    self.consumer_group
                );
                for msg in msgs {
                    self.change_invisible_time(msg.as_ref(), 1000).await;
                }
                false
            }
        }
    }

    async fn ack_messages(&self, messages: &[Arc<StoredMessage>]) {
        let Some(impl_) = self.consumer_impl() else {
            warn!(
                "pop orderly ACK skipped: consumer is not initialized, group={}",
                self.consumer_group
            );
            return;
        };
        for (entry_index, result) in impl_.ack_batch_async(messages, &self.consumer_group).await {
            if let Err(error) = result {
                warn!(
                    "pop orderly ACK failed and will rely on redelivery: group={}, msg_id={}, error={}",
                    self.consumer_group,
                    messages[entry_index].offset_msg_id(),
                    error
                );
            }
        }
    }
}

impl ConsumeMessageServiceTrait for ConsumeMessagePopOrderlyService {
    fn start(&self, this: Arc<Self>) {
        let worker_service = Arc::clone(&this);
        if let Err(error) = self.consume_scheduler.start(
            &self.service_context,
            self.consumer_config.consume_thread_max.max(1) as usize,
            move |mut request| {
                let service = Arc::clone(&worker_service);
                async move {
                    if service.stopped.load(Ordering::Acquire) {
                        return ConsumeDisposition::Complete;
                    }
                    let limiter = Arc::clone(&service.concurrency_limiter);
                    let permit = match limiter.acquire_owned().await {
                        Ok(permit) => permit,
                        Err(_) => return ConsumeDisposition::Complete,
                    };
                    service.active_tasks.fetch_add(1, Ordering::SeqCst);
                    struct ActiveTaskGuard(Arc<AtomicUsize>);
                    impl Drop for ActiveTaskGuard {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                    let _active = ActiveTaskGuard(Arc::clone(&service.active_tasks));
                    let retry = request.request.run(Arc::clone(&service)).await;
                    drop(permit);
                    match retry {
                        Some(after) => {
                            let remaining = request.request.msgs.len();
                            request
                                .request
                                .process_queue
                                .dec_found_msg(request.pending_acks - remaining);
                            request.pending_acks = remaining;
                            ConsumeDisposition::Retry { item: request, after }
                        }
                        None => ConsumeDisposition::Complete,
                    }
                }
            },
        ) {
            error!("Failed to start bounded POP orderly consume scheduler: {error}");
        }

        if self.consumer_config.message_model == MessageModel::Clustering {
            self.start_lock_refresh_with_schedule(Duration::from_secs(1), Duration::from_millis(20_000));
        }
    }

    async fn shutdown(&self, await_terminate_millis: u64) {
        info!(
            "{} ConsumeMessagePopOrderlyService shutdown started",
            self.consumer_group
        );

        self.stopped.store(true, Ordering::Release);

        self.concurrency_limiter.close();

        let lock_refresh_task = { self.lock_refresh_task.lock().take() };
        if let Some(task) = lock_refresh_task {
            let timeout = Duration::from_millis(await_terminate_millis);
            if !task.shutdown(timeout).await {
                warn!(
                    "{} pop orderly lock refresh task did not stop within {}ms; aborted",
                    self.consumer_group, await_terminate_millis
                );
            }
        }

        let timeout = Duration::from_millis(await_terminate_millis);
        let start_time = Instant::now();
        if !self.consume_scheduler.shutdown(timeout).await {
            warn!(
                "{} ConsumeMessagePopOrderlyService scheduler shutdown timed out, {} active tasks remain",
                self.consumer_group,
                self.active_tasks.load(Ordering::Acquire)
            );
        }

        while self.active_tasks.load(Ordering::Acquire) > 0 {
            if start_time.elapsed() >= timeout {
                warn!(
                    "{} shutdown timeout, {} tasks still active",
                    self.consumer_group,
                    self.active_tasks.load(Ordering::Acquire)
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        if self.consumer_config.message_model == MessageModel::Clustering {
            self.unlock_all_message_queues().await;
        }

        info!(
            "{} ConsumeMessagePopOrderlyService shutdown completed",
            self.consumer_group
        );
    }

    fn update_core_pool_size(&self, core_pool_size: usize) {
        if core_pool_size > 0
            && core_pool_size <= i16::MAX as usize
            && core_pool_size < self.consumer_config.consume_thread_max as usize
        {
            let old_size = self.max_concurrency.swap(core_pool_size, Ordering::AcqRel);
            Self::resize_available_permits(&self.concurrency_limiter, old_size, core_pool_size);
        }
    }

    fn get_core_pool_size(&self) -> usize {
        self.max_concurrency.load(Ordering::Acquire)
    }

    #[allow(deprecated)]
    async fn consume_message_directly(
        &self,
        msg: StoredMessage,
        broker_name: Option<CheetahString>,
    ) -> ConsumeMessageDirectlyResult {
        info!("consumeMessageDirectly receive new message: {:?}", msg);
        let mq = MessageQueue::from_parts(msg.topic().clone(), broker_name.unwrap_or_default(), msg.queue_id());
        let mut msgs = vec![Arc::new(msg)];
        if let Some(default_mqpush_consumer_impl) = self.consumer_impl() {
            default_mqpush_consumer_impl.reset_retry_and_namespace(msgs.as_mut_slice(), self.consumer_group.as_str());
        } else {
            warn!(
                "consumeMessageDirectly namespace reset skipped: DefaultMQPushConsumerImpl is not initialized, \
                 group={}",
                self.consumer_group
            );
        }

        let begin_timestamp = Instant::now();

        let listener = self.message_listener.clone();
        let msgs_cloned: Vec<StoredMessage> = msgs.iter().map(|m| m.as_ref().clone()).collect();
        let group_for_span = self.consumer_group.clone();
        let telemetry_handle = self.telemetry_handle.clone();
        let blocking_result = spawn_consume_listener_with_context(
            &self.service_context,
            "client.pop_orderly.consume_direct",
            move || {
                let msg_refs: Vec<&StoredMessage> = msgs_cloned.iter().collect();
                let mut ctx = ConsumeOrderlyContext::new(mq);
                let process_span = crate::consumer::consumer_impl::observability::consumer_process_span(
                    &telemetry_handle,
                    msg_refs.iter().copied(),
                    msg_refs.len(),
                    group_for_span.as_str(),
                    ctx.get_message_queue(),
                    "pop_orderly_direct",
                );
                let _entered = process_span.enter();
                let result = listener.consume_message(&msg_refs, &mut ctx);
                record_orderly_process_event(&process_span, &result, msg_refs.len());
                (result, ctx)
            },
        )
        .await;

        let consume_rt = begin_timestamp.elapsed().as_millis() as u64;
        self.client_metrics.record_consume(msgs.len(), consume_rt);

        let mut result = ConsumeMessageDirectlyResult::default();
        result.set_order(true);
        match blocking_result {
            Ok((status, context)) => {
                result.set_auto_commit(context.is_auto_commit());
                match status {
                    Ok(status) => match status {
                        ConsumeOrderlyStatus::Success => {
                            result.set_consume_result(CMResult::CRSuccess);
                        }
                        ConsumeOrderlyStatus::Rollback => {
                            result.set_consume_result(CMResult::CRRollback);
                        }
                        ConsumeOrderlyStatus::Commit => {
                            result.set_consume_result(CMResult::CRCommit);
                        }
                        ConsumeOrderlyStatus::SuspendCurrentQueueAMoment => {
                            result.set_consume_result(CMResult::CRLater);
                        }
                    },
                    Err(e) => {
                        result.set_consume_result(CMResult::CRThrowException);
                        result.set_remark(CheetahString::from_string(e.to_string()))
                    }
                }
            }
            Err(join_err) => {
                result.set_auto_commit(true);
                result.set_consume_result(CMResult::CRThrowException);
                result.set_remark(CheetahString::from_string(format!(
                    "consume_message panicked: {join_err}"
                )));
            }
        }
        result.set_spent_time_mills(consume_rt);
        info!("consumeMessageDirectly Result: {}", result);
        result
    }

    async fn submit_consume_request(
        &self,
        this: Arc<Self>,
        msgs: Vec<Arc<StoredMessage>>,
        process_queue: Arc<ProcessQueue>,
        message_queue: MessageQueue,
        dispatch_to_consume: bool,
    ) {
        let _ = (this, msgs, process_queue, message_queue, dispatch_to_consume);
    }

    async fn submit_pop_consume_request(
        &self,
        this: Arc<Self>,
        msgs: Vec<StoredMessage>,
        process_queue: &PopProcessQueue,
        message_queue: &MessageQueue,
    ) {
        let arc_msgs: Vec<Arc<StoredMessage>> = msgs.into_iter().map(Arc::new).collect();
        let request = ConsumeRequest::new(Arc::new(process_queue.clone()), message_queue.clone(), arc_msgs);
        this.submit_consume_request(this.clone(), request, false).await;
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct PopConsumeKey {
    process_queue: usize,
    message_queue: MessageQueue,
    sharding_key_index: i32,
}

struct PopRegistration {
    key: PopConsumeKey,
    registrations: Arc<DashSet<PopConsumeKey>>,
}

impl Drop for PopRegistration {
    fn drop(&mut self) {
        self.registrations.remove(&self.key);
    }
}

struct RegisteredRequest {
    // Retry processing temporarily takes the messages across awaits. Cancellation must still release them.
    pending_acks: usize,
    request: ConsumeRequest,
    _registration: PopRegistration,
}

impl Drop for RegisteredRequest {
    fn drop(&mut self) {
        // Completion, rejected admission, and cancellation release the same batch owner.
        self.request.process_queue.dec_found_msg(self.pending_acks);
    }
}

#[derive(Clone)]
struct ConsumeRequest {
    process_queue: Arc<PopProcessQueue>,
    message_queue: MessageQueue,
    sharding_key_index: i32,
    msgs: Vec<Arc<StoredMessage>>,
}

impl std::fmt::Debug for ConsumeRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumeRequest")
            .field("message_queue", &self.message_queue)
            .field("sharding_key_index", &self.sharding_key_index)
            .finish()
    }
}

impl ConsumeRequest {
    fn key(&self) -> PopConsumeKey {
        PopConsumeKey {
            process_queue: Arc::as_ptr(&self.process_queue) as usize,
            message_queue: self.message_queue.clone(),
            sharding_key_index: self.sharding_key_index,
        }
    }

    pub fn new(
        process_queue: Arc<PopProcessQueue>,
        message_queue: MessageQueue,
        msgs: Vec<Arc<StoredMessage>>,
    ) -> Self {
        Self {
            process_queue,
            message_queue,
            sharding_key_index: 0,
            msgs,
        }
    }

    pub async fn run(
        &mut self,
        consume_message_pop_orderly_service: Arc<ConsumeMessagePopOrderlyService>,
    ) -> Option<Duration> {
        if self.process_queue.is_dropped() {
            warn!(
                "run, message queue not be able to consume, because it's dropped. {}",
                self.message_queue
            );
            return None;
        }

        let lock = consume_message_pop_orderly_service
            .message_queue_lock
            .fetch_lock_object_with_sharding_key(&self.message_queue, self.sharding_key_index)
            .await;
        let _guard = lock.lock().await;
        // Rebalance can revoke the queue while this request waits for the lock.
        if self.process_queue.is_dropped() {
            return None;
        }

        let msgs = &mut self.msgs;

        if msgs.is_empty() {
            return None;
        }
        // A receipt may expire while queued or waiting for the queue lock.
        for msg in msgs.iter() {
            let extra = msg.property(MessageConst::PROPERTY_POP_CK)?;
            let (pop_time, invisible) = super::pop_receipt_times(extra);
            if pop_time <= 0
                || invisible <= 0
                || rocketmq_runtime::common::time_utils::current_millis().saturating_sub(pop_time as u64)
                    >= invisible as u64
            {
                return None;
            }
        }
        let begin_timestamp = Instant::now();
        let listener = consume_message_pop_orderly_service.message_listener.clone();
        let msgs_for_blocking = msgs.clone();
        let process_span = crate::consumer::consumer_impl::observability::consumer_process_span(
            &consume_message_pop_orderly_service.telemetry_handle,
            msgs.iter().map(|msg| msg.as_ref()),
            msgs.len(),
            consume_message_pop_orderly_service.consumer_group.as_str(),
            &self.message_queue,
            "pop_orderly",
        );
        let mq = self.message_queue.clone();
        let mq_for_fallback = self.message_queue.clone();
        let process_span_for_blocking = process_span.clone();
        let blocking_result = spawn_consume_listener_with_context(
            &consume_message_pop_orderly_service.service_context,
            "client.pop_orderly.consume",
            move || {
                let _entered = process_span_for_blocking.enter();
                let msg_refs: Vec<&StoredMessage> = msgs_for_blocking.iter().map(|message| message.as_ref()).collect();
                let mut ctx = ConsumeOrderlyContext::new(mq);
                let result = listener.consume_message(&msg_refs, &mut ctx);
                (result, ctx)
            },
        )
        .await;
        let (status, context) = match blocking_result {
            Ok(pair) => pair,
            Err(e) => {
                error!(
                    "consume_message task panicked: {:?}, Group: {}, MQ: {}",
                    e, consume_message_pop_orderly_service.consumer_group, self.message_queue
                );
                (
                    Ok(ConsumeOrderlyStatus::SuspendCurrentQueueAMoment),
                    ConsumeOrderlyContext::new(mq_for_fallback),
                )
            }
        };
        record_orderly_process_event(&process_span, &status, msgs.len());
        let consume_rt = begin_timestamp.elapsed().as_millis() as u64;
        consume_message_pop_orderly_service
            .client_metrics
            .record_consume(msgs.len(), consume_rt);

        let continue_consume = consume_message_pop_orderly_service
            .process_consume_result(msgs, status, &context)
            .await;

        if continue_consume {
            // Successfully acknowledged receipts must never re-enter the listener.
            None
        } else {
            let retry = consume_message_pop_orderly_service.check_reconsume_times(msgs).await;
            if !retry {
                return None;
            }
            let suspend_time = if context.get_suspend_current_queue_time_millis() > 0 {
                context.get_suspend_current_queue_time_millis() as u64
            } else {
                consume_message_pop_orderly_service
                    .consumer_config
                    .suspend_current_queue_time_millis
            };
            Some(Duration::from_millis(suspend_time.clamp(10, 30_000)))
        }
    }
}

impl PartialEq for ConsumeRequest {
    fn eq(&self, other: &Self) -> bool {
        if self.sharding_key_index != other.sharding_key_index {
            return false;
        }

        if !Arc::ptr_eq(&self.process_queue, &other.process_queue) {
            return false;
        }

        self.message_queue == other.message_queue
    }
}

impl Eq for ConsumeRequest {}

impl Hash for ConsumeRequest {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.sharding_key_index.hash(state);
        (Arc::as_ptr(&self.process_queue) as usize).hash(state);
        self.message_queue.hash(state);
    }
}

#[doc(hidden)]
pub async fn run_pop_orderly_lock_refresh_lifecycle_probe(
    client_runtime: Arc<ClientRuntime>,
) -> PopOrderlyLockRefreshLifecycleProbe {
    let default_impl = Arc::new(DefaultMQPushConsumerImpl::new(
        Arc::clone(&client_runtime),
        ClientConfig::default(),
        ConsumerConfig {
            message_model: MessageModel::Clustering,
            ..Default::default()
        },
        None,
    ));
    default_impl.initialize_self_reference();
    let listener: ArcMessageListenerOrderly =
        Arc::new(|_msgs: &[&StoredMessage], _context: &mut ConsumeOrderlyContext| Ok(ConsumeOrderlyStatus::Success));
    let service = Arc::new(ConsumeMessagePopOrderlyService::new(
        client_runtime.component("pop-orderly-probe"),
        client_runtime.telemetry_handle().clone(),
        client_runtime.client_metrics().clone(),
        Arc::new(ClientConfig::default()),
        Arc::new(ConsumerConfig {
            message_model: MessageModel::Clustering,
            ..Default::default()
        }),
        CheetahString::from_static_str("pop_orderly_lock_refresh_probe_group"),
        listener,
        Some(Arc::downgrade(&default_impl)),
    ));

    service.start_lock_refresh_with_schedule(Duration::ZERO, Duration::from_millis(1));

    let mut snapshots = service.lock_refresh_snapshot();
    for _ in 0..100 {
        if snapshots
            .iter()
            .any(|snapshot| snapshot.runs > 0 && snapshot.active_runs == 0)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
        snapshots = service.lock_refresh_snapshot();
    }

    let task_count_before_self_stop = service.lock_refresh_task_count();
    service.stopped.store(true, Ordering::Release);

    for _ in 0..100 {
        if service.lock_refresh_task_count() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }

    snapshots = service.lock_refresh_snapshot();
    let scheduled_runs = snapshots.iter().map(|snapshot| snapshot.runs).sum();
    let scheduled_skips = snapshots.iter().map(|snapshot| snapshot.skips).sum();
    let scheduled_overlaps = snapshots.iter().map(|snapshot| snapshot.overlaps).sum();
    let scheduled_failures = snapshots.iter().map(|snapshot| snapshot.failures).sum();
    let task_count_after_self_stop = service.lock_refresh_task_count();
    let shutdown_started_at = Instant::now();
    service.shutdown(1_000).await;
    let shutdown_elapsed_us = shutdown_started_at.elapsed().as_micros();
    let task_count_after_shutdown = service.lock_refresh_task_count();
    let healthy = scheduled_runs >= 2
        && scheduled_overlaps == 0
        && scheduled_failures == 0
        && task_count_before_self_stop > 0
        && task_count_after_self_stop == 0
        && task_count_after_shutdown == 0;

    PopOrderlyLockRefreshLifecycleProbe {
        task_count_before_self_stop,
        task_count_after_self_stop,
        task_count_after_shutdown,
        scheduled_runs,
        scheduled_skips,
        scheduled_overlaps,
        scheduled_failures,
        shutdown_elapsed_us,
        healthy,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn listener() -> ArcMessageListenerOrderly {
        Arc::new(|_msgs: &[&StoredMessage], _context: &mut ConsumeOrderlyContext| Ok(ConsumeOrderlyStatus::Success))
    }

    fn test_context() -> ChildServiceContext {
        crate::runtime::test_service_context("consume-message-pop-orderly-test")
    }

    fn new_service(default_impl: Option<Arc<DefaultMQPushConsumerImpl>>) -> ConsumeMessagePopOrderlyService {
        ConsumeMessagePopOrderlyService::new(
            test_context(),
            TelemetryHandle::noop(),
            ClientMetrics::noop(),
            Arc::new(ClientConfig::default()),
            Arc::new(ConsumerConfig::default()),
            CheetahString::from_static_str("group"),
            listener(),
            default_impl.as_ref().map(Arc::downgrade),
        )
    }

    fn new_service_with_config(consumer_config: ConsumerConfig) -> ConsumeMessagePopOrderlyService {
        ConsumeMessagePopOrderlyService::new(
            test_context(),
            TelemetryHandle::noop(),
            ClientMetrics::noop(),
            Arc::new(ClientConfig::default()),
            Arc::new(consumer_config),
            CheetahString::from_static_str("group"),
            listener(),
            None,
        )
    }

    fn new_service_with_client_config(client_config: ClientConfig) -> ConsumeMessagePopOrderlyService {
        ConsumeMessagePopOrderlyService::new(
            test_context(),
            TelemetryHandle::noop(),
            ClientMetrics::noop(),
            Arc::new(client_config),
            Arc::new(ConsumerConfig::default()),
            CheetahString::from_static_str("group"),
            listener(),
            None,
        )
    }

    fn new_default_impl() -> Arc<DefaultMQPushConsumerImpl> {
        let consumer_config = ConsumerConfig::default();
        let consumer = Arc::new(DefaultMQPushConsumerImpl::new(
            crate::runtime::test_client_runtime("pop-orderly-consumer-impl-test"),
            ClientConfig::default(),
            consumer_config,
            None,
        ));
        consumer.initialize_self_reference();
        consumer
    }

    fn message_queue() -> MessageQueue {
        MessageQueue::from_parts("topic", "broker-a", 0)
    }

    fn consume_request() -> ConsumeRequest {
        ConsumeRequest::new(Arc::new(PopProcessQueue::new()), message_queue(), vec![])
    }

    #[tokio::test]
    async fn consume_message_directly_without_default_impl_does_not_panic() {
        let service = new_service(None);

        let result = service
            .consume_message_directly(
                StoredMessage::default(),
                Some(CheetahString::from_static_str("broker-a")),
            )
            .await;

        assert!(matches!(result.consume_result(), Some(CMResult::CRSuccess)));
    }

    #[tokio::test]
    async fn lock_mq_periodically_without_default_impl_does_not_panic() {
        let service = new_service(None);

        service.lock_mq_periodically().await;
    }

    #[tokio::test]
    async fn shutdown_closes_concurrency_limiter_like_java_executor_shutdown() {
        let service = new_service(None);

        service.shutdown(100).await;

        assert!(service.concurrency_limiter.is_closed());
    }

    #[tokio::test]
    async fn pop_orderly_lock_refresh_lifecycle_probe_reports_self_stop() {
        let probe =
            run_pop_orderly_lock_refresh_lifecycle_probe(crate::runtime::test_client_runtime("pop-orderly-probe"))
                .await;

        assert!(probe.healthy, "{probe:?}");
        assert_eq!(probe.task_count_after_self_stop, 0, "{probe:?}");
        assert_eq!(probe.task_count_after_shutdown, 0, "{probe:?}");
        assert_eq!(probe.scheduled_overlaps, 0, "{probe:?}");
        assert_eq!(probe.scheduled_failures, 0, "{probe:?}");
    }

    #[test]
    fn reset_namespace_removes_configured_namespace_like_java() {
        let mut client_config = ClientConfig::default();
        client_config.set_namespace(CheetahString::from_static_str("ns"));
        let service = new_service_with_client_config(client_config);
        let msg = StoredMessage {
            topic: CheetahString::from_static_str("ns%topic-a"),
            ..Default::default()
        };
        let mut msgs = vec![Arc::new(msg)];

        service.reset_namespace(msgs.as_mut_slice());

        assert_eq!(msgs[0].topic(), "topic-a");
    }

    #[test]
    fn core_pool_size_starts_at_min_and_update_matches_java_bounds() {
        let config = ConsumerConfig {
            consume_thread_min: 2,
            consume_thread_max: 5,
            ..Default::default()
        };
        let service = new_service_with_config(config);

        assert_eq!(service.get_core_pool_size(), 2);

        service.update_core_pool_size(4);
        assert_eq!(service.get_core_pool_size(), 4);

        service.update_core_pool_size(5);
        assert_eq!(service.get_core_pool_size(), 4);

        service.update_core_pool_size(0);
        assert_eq!(service.get_core_pool_size(), 4);
    }

    #[test]
    fn test_consume_request_equality() {
        let pq1 = Arc::new(PopProcessQueue::new());
        let pq2 = Arc::new(PopProcessQueue::new());
        let mq1 = MessageQueue::from_parts(
            CheetahString::from_static_str("topic"),
            CheetahString::from_static_str("broker"),
            0,
        );
        let mq2 = MessageQueue::from_parts(
            CheetahString::from_static_str("topic"),
            CheetahString::from_static_str("broker"),
            1,
        );

        let r1 = ConsumeRequest::new(pq1.clone(), mq1.clone(), vec![]);
        let r2 = ConsumeRequest::new(pq1.clone(), mq1.clone(), vec![]);
        let r3 = ConsumeRequest::new(pq2.clone(), mq1.clone(), vec![]);
        let r4 = ConsumeRequest::new(pq1.clone(), mq2, vec![]);

        assert_eq!(r1, r2, "Same process_queue and message_queue should be equal");
        assert_ne!(r1, r3, "Different process_queue should not be equal");
        assert_ne!(r1, r4, "Different message_queue should not be equal");
    }

    #[test]
    fn test_suspend_time_clamping() {
        assert!(5u64.clamp(10, 30_000) == 10, "Value below min should clamp to min");
        assert!(
            50_000u64.clamp(10, 30_000) == 30_000,
            "Value above max should clamp to max"
        );
        assert!(
            1000u64.clamp(10, 30_000) == 1000,
            "Value in range should stay unchanged"
        );
    }

    #[test]
    #[allow(clippy::mutable_key_type)]
    fn test_consume_request_hash_consistency() {
        use std::collections::HashSet;

        let pq1 = Arc::new(PopProcessQueue::new());
        let mq = MessageQueue::from_parts(
            CheetahString::from_static_str("topic"),
            CheetahString::from_static_str("broker"),
            0,
        );

        let r1 = ConsumeRequest::new(pq1.clone(), mq.clone(), vec![]);
        let r2 = ConsumeRequest::new(pq1.clone(), mq.clone(), vec![]);

        let mut set = HashSet::new();
        assert!(set.insert(r1.clone()));
        assert!(!set.insert(r2), "Equal items should hash to same value");
        assert!(set.contains(&r1));
    }

    #[test]
    fn test_max_reconsume_times_default() {
        let consumer_config = ConsumerConfig::default();
        let max_times = if consumer_config.max_reconsume_times == -1 {
            i32::MAX
        } else {
            consumer_config.max_reconsume_times
        };
        assert!(max_times > 0, "Max reconsume times should be positive");
    }

    #[test]
    fn test_partial_eq_logic() {
        let pq1 = Arc::new(PopProcessQueue::new());
        let pq2 = Arc::new(PopProcessQueue::new());
        let mq = MessageQueue::from_parts(
            CheetahString::from_static_str("topic"),
            CheetahString::from_static_str("broker"),
            0,
        );

        let r1 = ConsumeRequest::new(pq1.clone(), mq.clone(), vec![]);
        let r2 = ConsumeRequest::new(pq2, mq, vec![]);

        assert_ne!(
            r1, r2,
            "Different process queues with same message queue should not be equal"
        );
    }
    #[tokio::test]
    async fn registration_deduplicates_without_retaining_payload_and_clears_on_shutdown() {
        let service = Arc::new(new_service(None));
        let pq = Arc::new(PopProcessQueue::new());
        let message = Arc::new(StoredMessage::default());
        let first = ConsumeRequest::new(pq.clone(), message_queue(), vec![message.clone()]);
        let key = first.key();
        service.submit_consume_request(service.clone(), first, false).await;
        assert_eq!(Arc::strong_count(&message), 2, "only scheduler owns the payload");
        pq.set_last_pop_timestamp(1);
        assert!(
            service.consume_request_set.contains(&key),
            "mutable queue state cannot change registration hash"
        );
        let duplicate_message = Arc::new(StoredMessage::default());
        let duplicate = ConsumeRequest::new(pq.clone(), message_queue(), vec![duplicate_message.clone()]);
        service.submit_consume_request(service.clone(), duplicate, false).await;
        assert_eq!(
            Arc::strong_count(&duplicate_message),
            1,
            "existing same-key admission behavior is preserved"
        );
        assert_eq!(service.consume_scheduler.queued(), 1);
        assert_eq!(pq.get_wai_ack_msg_count(), 1);
        service.start(service.clone());
        service.shutdown(100).await;
        assert!(service.consume_request_set.is_empty());
        assert_eq!(Arc::strong_count(&message), 1);
        assert_eq!(pq.get_wai_ack_msg_count(), 0);
    }

    #[tokio::test]
    async fn expired_pop_receipt_completes_without_retry() {
        use rocketmq_protocol::protocol::header::extra_info_util::ExtraInfoUtil;
        let service = Arc::new(new_service(None));
        let mut request = consume_request();
        let mut msg = StoredMessage::default();
        msg.properties
            .set(
                MessageConst::PROPERTY_POP_CK,
                &ExtraInfoUtil::build_extra_info(0, 1, 1, 0, "topic", "broker-a", 0),
            )
            .unwrap();
        request.msgs.push(Arc::new(msg));
        assert!(request.run(service).await.is_none());
        assert_eq!(request.msgs[0].reconsume_times(), 0);
    }

    fn request_with_live_receipt() -> ConsumeRequest {
        use rocketmq_protocol::protocol::header::extra_info_util::ExtraInfoUtil;
        let mut request = consume_request();
        let mut msg = StoredMessage::default();
        msg.properties
            .set(
                MessageConst::PROPERTY_POP_CK,
                &ExtraInfoUtil::build_extra_info(
                    0,
                    rocketmq_runtime::common::time_utils::current_millis() as i64,
                    60000,
                    0,
                    "topic",
                    "broker-a",
                    0,
                ),
            )
            .unwrap();
        request.msgs.push(Arc::new(msg));
        request
    }

    #[tokio::test]
    async fn dropped_queue_skips_listener_after_waiting_for_orderly_lock() {
        let calls = Arc::new(AtomicUsize::new(0));
        let listener_calls = calls.clone();
        let mut service = new_service(None);
        service.message_listener = Arc::new(move |_: &[&StoredMessage], _: &mut ConsumeOrderlyContext| {
            listener_calls.fetch_add(1, Ordering::Relaxed);
            Ok(ConsumeOrderlyStatus::Success)
        });
        let mut request = request_with_live_receipt();
        let queue = request.process_queue.clone();
        let lock = service
            .message_queue_lock
            .fetch_lock_object_with_sharding_key(&request.message_queue, request.sharding_key_index)
            .await;
        let guard = lock.lock().await;
        let mut run = std::pin::pin!(request.run(Arc::new(service)));
        assert!(futures::poll!(run.as_mut()).is_pending());
        queue.set_dropped(true);
        drop(guard);

        assert!(run.await.is_none());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn successful_pop_listener_completes_without_retrying_acknowledged_payload() {
        let service = Arc::new(new_service(None));
        let mut request = request_with_live_receipt();
        assert!(request.run(service).await.is_none());
        assert_eq!(request.msgs[0].reconsume_times(), 0);
    }
}
