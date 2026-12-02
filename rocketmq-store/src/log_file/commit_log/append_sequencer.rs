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

//! Store-owned CommitLog append worker and per-request result projection.

use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use crate::StoreResult;
use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_batch::MessageExtBatch;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_runtime::resource_budget::QueueSnapshot;
use rocketmq_runtime::RuntimeContractViolation;
use rocketmq_runtime::RuntimeError;
use rocketmq_runtime::TaskGroup;
use rocketmq_runtime::TaskKind;
use rocketmq_store_local::commit_log::append::prepared_payload::PreparedPayload;
use rocketmq_store_local::commit_log::append::sequencer::AppendAdmissionRejection;
use rocketmq_store_local::commit_log::append::sequencer::AppendAdmissionResult;
use rocketmq_store_local::commit_log::append::sequencer::AppendSequencer;
use rocketmq_store_local::commit_log::append::sequencer::AppendSequencerConfig;
use rocketmq_store_local::commit_log::append::sequencer::AppendSequencerReceiver;
use rocketmq_store_local::commit_log::append::sequencer::AppendSequencerSender;
use rocketmq_store_local::commit_log::append_attempt::CommitLogAppendAborted;
use rocketmq_store_local::commit_log::append_attempt::CommitLogAppendAttempt;
use rocketmq_store_local::commit_log::append_attempt::CommitLogAppendAttemptResult;
use rocketmq_store_local::commit_log::append_attempt::CommitLogAppendCompleted;
use rocketmq_store_local::commit_log::append_attempt::CommitLogAppendFailure;
use rocketmq_store_local::commit_log::append_attempt::CommitLogAppendResolution;
use tokio::sync::oneshot;
use tracing::error;
use tracing::warn;

use super::CommitLog;
use super::CommitLogFlushWakeup;
use super::CommitLogRuntimeState;
use super::CommitLogStoreContext;
use super::ConsumeQueueStore;
use super::ConsumeQueueStoreTrait;
use super::DefaultAppendMessageCallback;
use super::DefaultMappedFile;
use super::MappedFile;
use super::MappedFileQueueAppendHandle;
use super::MessageStoreConfig;
use super::PutMessageContext;
use super::PutMessageResult;
use super::PutMessageStatus;
use crate::base::message_result::AppendExecutionEvidence;
use crate::base::message_result::AppendMessageResult;
use crate::ha::ha_service::HAService;
use crate::queue::local_file_consume_queue_store::ConsumeQueueLookupHandle;
use crate::queue::QueueOffsetHandle;

const APPEND_WORKER_NAME: &str = "commitlog-append-sequencer";
const APPEND_WORKER_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Failure to construct the bounded queue or start its lifecycle-owned worker.
#[derive(Debug, thiserror::Error)]
pub(super) enum CommitLogAppendStartError {
    #[error("invalid append queue budget: {0}")]
    InvalidBudget(#[from] RuntimeContractViolation),
    #[error("failed to start append worker: {0}")]
    WorkerStart(#[from] RuntimeError),
}

/// Result returned to a single-message caller after the worker finishes durable-memory append.
pub(super) struct SequencedMessageAppend {
    pub(super) message: MessageExtBrokerInner,
    pub(super) result: PutMessageResult,
}

/// Result returned to an encoded-message-batch caller.
pub(super) struct SequencedBatchAppend {
    pub(super) batch: MessageExtBatch,
    pub(super) result: PutMessageResult,
}

/// Cloneable admission port shared by normal and internal CommitLog producers.
///
/// A single-message append runs in the caller when it can take the writer lock at once and no
/// queued request is waiting; otherwise it goes through the worker queue. Running in the caller
/// keeps the message on the core that encoded it and saves two task wake-ups per append.
#[derive(Clone)]
pub(super) struct CommitLogAppendPort {
    sender: AppendSequencerSender<QueuedAppend>,
    queue_offsets: ConsumeQueueLookupHandle,
    processor: Arc<CommitLogAppendProcessor>,
    /// Requests submitted to the worker queue and not yet appended. An append runs in the caller
    /// only while this is zero, so it never overtakes an earlier queued request.
    queued: Arc<AtomicUsize>,
    /// Set when admission closes; no append runs in the caller after that.
    closed: Arc<AtomicBool>,
}

/// Whether appending a message with `sys_flag` assigns and advances its queue offset. Prepared
/// and rolled-back transaction messages do neither.
#[inline]
fn takes_queue_offset(sys_flag: i32) -> bool {
    matches!(
        MessageSysFlag::get_transaction_value(sys_flag),
        MessageSysFlag::TRANSACTION_NOT_TYPE | MessageSysFlag::TRANSACTION_COMMIT_TYPE
    )
}

impl CommitLogAppendPort {
    pub(super) async fn append_message(
        &self,
        mut message: MessageExtBrokerInner,
        assign_queue_offset: bool,
    ) -> SequencedMessageAppend {
        let prepared = match MessagePreparation::prepare(&mut message, &self.processor.message_store_config) {
            Ok(prepared) => prepared,
            Err(status) => {
                return SequencedMessageAppend {
                    message,
                    result: PutMessageResult::rejected_before_append(status),
                }
            }
        };
        let queue_offset = self.resolve_queue_offset(&message);
        if let Some(guard) = self.inline_append_guard() {
            let request = AppendRequest::Message {
                message,
                prepared,
                assign_queue_offset,
                queue_offset,
                completion: MessageCompletion::Inline,
            };
            return self.processor.append_inline(request, guard);
        }
        let (completion, response) = oneshot::channel();
        let request = Box::new(AppendRequest::Message {
            message,
            prepared,
            assign_queue_offset,
            queue_offset,
            completion: MessageCompletion::Queued(completion),
        });
        let retained_bytes = request.retained_bytes();
        // Counted before submission and uncounted by the worker after the append, so an
        // inline append that sees zero under the writer lock has no earlier request waiting.
        self.queued.fetch_add(1, Ordering::AcqRel);
        if let AppendAdmissionResult::Rejected { request, reason } = self.sender.try_submit(request, retained_bytes) {
            self.queued.fetch_sub(1, Ordering::AcqRel);
            (*request).reject(PutMessageResult::rejected_before_append(Self::admission_status(reason)));
        }
        response.await.unwrap_or_else(|response_error| {
            error!(error = %response_error, "CommitLog append worker dropped a message response");
            SequencedMessageAppend {
                message: MessageExtBrokerInner::default(),
                result: PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable),
            }
        })
    }

    pub(super) async fn append_batch(
        &self,
        batch: MessageExtBatch,
        prepared: PreparedPayload,
        context: PutMessageContext,
    ) -> SequencedBatchAppend {
        let (completion, response) = oneshot::channel();
        let queue_offset = self.resolve_queue_offset(&batch.message_ext_broker_inner);
        let request = Box::new(AppendRequest::Batch {
            batch,
            prepared,
            context,
            queue_offset,
            completion,
        });
        let retained_bytes = request.retained_bytes();
        // Counted before submission and uncounted by the worker after the append, so an
        // inline append that sees zero under the writer lock has no earlier request waiting.
        self.queued.fetch_add(1, Ordering::AcqRel);
        if let AppendAdmissionResult::Rejected { request, reason } = self.sender.try_submit(request, retained_bytes) {
            self.queued.fetch_sub(1, Ordering::AcqRel);
            (*request).reject(PutMessageResult::rejected_before_append(Self::admission_status(reason)));
        }
        response.await.unwrap_or_else(|response_error| {
            error!(error = %response_error, "CommitLog append worker dropped a batch response");
            SequencedBatchAppend {
                batch: MessageExtBatch::default(),
                result: PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable),
            }
        })
    }

    /// Returns the writer lock when an append may run in the caller: admission is open, the lock
    /// is free and no queued request is waiting. Both checks of the queued count are needed: the
    /// first skips the lock while requests wait, and the second, under the lock, sees every
    /// request whose submission finished before the lock was taken.
    fn inline_append_guard(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        if self.closed.load(Ordering::Acquire) || self.queued.load(Ordering::Acquire) != 0 {
            return None;
        }
        let guard = self.processor.put_message_lock.try_lock().ok()?;
        (self.queued.load(Ordering::Acquire) == 0).then_some(guard)
    }

    /// Resolves the queue offset slot in the caller's task, so the writer lock only reads and
    /// advances it. The consume queue lookup and key formatting stay out of the critical section.
    fn resolve_queue_offset(&self, message: &MessageExtBrokerInner) -> Option<QueueOffsetHandle> {
        if !takes_queue_offset(message.sys_flag()) {
            return None;
        }
        self.queue_offsets
            .resolve_queue_offset(message.get_topic(), message.queue_id())
    }

    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.sender.close();
    }

    fn close_and_discard_pending(&self) -> usize {
        self.closed.store(true, Ordering::Release);
        self.sender.close_and_discard_pending()
    }

    pub(super) fn snapshot(&self) -> QueueSnapshot {
        self.sender.snapshot()
    }

    fn admission_status(kind: AppendAdmissionRejection) -> PutMessageStatus {
        match kind {
            AppendAdmissionRejection::Saturated => PutMessageStatus::OsPageCacheBusy,
            AppendAdmissionRejection::Closed => PutMessageStatus::ServiceNotAvailable,
        }
    }
}

/// Lifecycle owner for the append worker.
pub(super) struct CommitLogAppendRuntime {
    port: CommitLogAppendPort,
    task_group: TaskGroup,
}

impl CommitLogAppendRuntime {
    pub(super) fn start(
        runtime_scope: crate::runtime::StoreRuntimeScope,
        config: AppendSequencerConfig,
        processor: CommitLogAppendProcessor,
    ) -> Result<Self, CommitLogAppendStartError> {
        let (sender, receiver) = AppendSequencer::bounded(config)?;
        let queued = Arc::new(AtomicUsize::new(0));
        let processor = Arc::new(processor.with_queued_count(Arc::clone(&queued)));
        let port = CommitLogAppendPort {
            sender,
            queue_offsets: processor.consume_queue_store.lookup_handle(),
            processor: Arc::clone(&processor),
            queued,
            closed: Arc::new(AtomicBool::new(false)),
        };
        let task_group = runtime_scope.task_group(APPEND_WORKER_NAME);
        let cancellation = task_group.cancellation_token();
        let worker_port = port.clone();
        task_group.spawn(
            APPEND_WORKER_NAME,
            TaskKind::Worker,
            run_append_worker(receiver, processor, cancellation, worker_port),
        )?;
        Ok(Self { port, task_group })
    }

    pub(super) fn port(&self) -> CommitLogAppendPort {
        self.port.clone()
    }

    pub(super) fn close(&self) {
        self.port.close();
    }

    pub(super) async fn shutdown_gracefully(&self) {
        self.port.close();
        let report = self.task_group.shutdown(APPEND_WORKER_SHUTDOWN_TIMEOUT).await;
        if let Err(shutdown_error) = report.assert_no_task_leak() {
            error!(error = %shutdown_error, "CommitLog append sequencer did not stop cleanly");
        }
    }
}

/// An append request crosses the sequencer queue boxed. It carries the whole message, and the
/// queue moves an item several times on the way in and out, so the moves copy a pointer.
type QueuedAppend = Box<AppendRequest>;

/// Where the result of a single-message append goes.
enum MessageCompletion {
    /// A queued request: the worker sends the result to the waiting caller.
    Queued(oneshot::Sender<SequencedMessageAppend>),
    /// An append that runs in the caller, which takes the result directly.
    Inline,
}

impl MessageCompletion {
    fn send(self, append: SequencedMessageAppend) {
        if let Self::Queued(sender) = self {
            let _ = sender.send(append);
        }
    }
}

enum MessagePreparation {
    Encoded(PreparedPayload),
    InnerBatch { metadata_bytes: usize, count: i16 },
}

impl MessagePreparation {
    fn prepare(
        message: &mut MessageExtBrokerInner,
        config: &Arc<MessageStoreConfig>,
    ) -> Result<Self, PutMessageStatus> {
        if !MessageSysFlag::check(message.sys_flag(), MessageSysFlag::INNER_BATCH_FLAG) {
            return crate::base::message_encoder_pool::prepare_message_with_pool(message, config).map(Self::Encoded);
        }
        // Producer batches contain raw child frames. Compression is supported for ordinary
        // messages in a BatchCQ, but the Java producer never compresses the batch envelope.
        if message.body_len() > config.max_message_size as usize
            || MessageSysFlag::check(message.sys_flag(), MessageSysFlag::COMPRESSED_FLAG)
        {
            return Err(PutMessageStatus::MessageIllegal);
        }
        // A client-supplied value is discarded even if its length would make a prepared frame
        // oversized. Indexed properties may still retain the original source bytes after removal.
        message.delete_property(MessageConst::PROPERTY_INNER_BASE);
        let properties = message
            .message_properties()
            .as_wire()
            .map_err(|_| PutMessageStatus::MessageIllegal)?;
        let count = properties
            .get(MessageConst::PROPERTY_INNER_NUM)
            .and_then(|num| num.parse::<i16>().ok())
            .filter(|num| *num > 0)
            .ok_or(PutMessageStatus::MessageIllegal)?;
        let body = message
            .message_ext_inner
            .message
            .get_body()
            .ok_or(PutMessageStatus::MessageIllegal)?;
        if rocketmq_protocol::common::message::message_decoder::validated_inner_batch_count(body) != Some(count) {
            return Err(PutMessageStatus::MessageIllegal);
        }
        let metadata_bytes = properties
            .retained_storage_bytes()
            .saturating_add(message.topic().len())
            .saturating_add(std::mem::size_of::<MessageExtBrokerInner>());
        Ok(Self::InnerBatch { metadata_bytes, count })
    }

    fn retained_bytes(&self, body_len: usize) -> usize {
        let encoded_or_metadata = match self {
            Self::Encoded(prepared) => prepared.retained_bytes(),
            Self::InnerBatch { metadata_bytes, .. } => *metadata_bytes,
        };
        encoded_or_metadata.saturating_add(body_len)
    }
}

enum AppendRequest {
    Message {
        message: MessageExtBrokerInner,
        prepared: MessagePreparation,
        assign_queue_offset: bool,
        queue_offset: Option<QueueOffsetHandle>,
        completion: MessageCompletion,
    },
    Batch {
        batch: MessageExtBatch,
        prepared: PreparedPayload,
        context: PutMessageContext,
        queue_offset: Option<QueueOffsetHandle>,
        completion: oneshot::Sender<SequencedBatchAppend>,
    },
}

impl AppendRequest {
    fn retained_bytes(&self) -> usize {
        match self {
            Self::Message { message, prepared, .. } => prepared.retained_bytes(message.body_len()),
            Self::Batch { batch, prepared, .. } => prepared
                .retained_bytes()
                .saturating_add(batch.message_ext_broker_inner.body_len()),
        }
    }

    fn reject(self, result: PutMessageResult) {
        match self {
            Self::Message {
                message, completion, ..
            } => completion.send(SequencedMessageAppend { message, result }),
            Self::Batch { batch, completion, .. } => {
                let _ = completion.send(SequencedBatchAppend { batch, result });
            }
        }
    }

    fn bind_sequencer_fields(
        self,
        append_callback: &DefaultAppendMessageCallback,
        duplication_enable: bool,
    ) -> ReadyAppend {
        match self {
            Self::Message {
                mut message,
                prepared,
                assign_queue_offset,
                queue_offset,
                completion,
            } => {
                if !duplication_enable {
                    message.message_ext_inner.store_timestamp =
                        rocketmq_runtime::common::time_utils::current_millis() as i64;
                }
                let message_count = match &prepared {
                    MessagePreparation::Encoded(_) => append_callback.message_num(&message),
                    MessagePreparation::InnerBatch { count, .. } => *count,
                };
                ReadyAppend::Message {
                    message,
                    prepared,
                    assign_queue_offset,
                    queue_offset,
                    message_count,
                    completion,
                }
            }
            Self::Batch {
                mut batch,
                prepared,
                context,
                queue_offset,
                completion,
            } => {
                batch.message_ext_broker_inner.message_ext_inner.store_timestamp =
                    rocketmq_runtime::common::time_utils::current_millis() as i64;
                let message_count = prepared.message_count();
                ReadyAppend::Batch {
                    batch,
                    prepared,
                    context,
                    queue_offset,
                    message_count,
                    completion,
                }
            }
        }
    }
}

/// An admitted append whose stable encoding and sequencer-owned runtime fields are ready.
enum ReadyAppend {
    Message {
        message: MessageExtBrokerInner,
        prepared: MessagePreparation,
        assign_queue_offset: bool,
        queue_offset: Option<QueueOffsetHandle>,
        message_count: i16,
        completion: MessageCompletion,
    },
    Batch {
        batch: MessageExtBatch,
        prepared: PreparedPayload,
        context: PutMessageContext,
        queue_offset: Option<QueueOffsetHandle>,
        message_count: i16,
        completion: oneshot::Sender<SequencedBatchAppend>,
    },
}

enum CompletedAppend {
    Message {
        message: MessageExtBrokerInner,
        result: PutMessageResult,
        completion: MessageCompletion,
        unlock_segment: Option<Arc<DefaultMappedFile>>,
    },
    Batch {
        batch: MessageExtBatch,
        result: PutMessageResult,
        completion: oneshot::Sender<SequencedBatchAppend>,
        unlock_segment: Option<Arc<DefaultMappedFile>>,
    },
}

impl CompletedAppend {
    fn committed(&self) -> bool {
        match self {
            Self::Message { result, .. } | Self::Batch { result, .. } => {
                result.put_message_status() == PutMessageStatus::PutOk
            }
        }
    }

    fn finish_post_lock(&mut self, processor: &CommitLogAppendProcessor) {
        match self {
            Self::Message {
                message,
                result,
                unlock_segment,
                ..
            } => {
                if processor.message_store_config.warm_mapped_file_enable {
                    if let Some(mapped_file) = unlock_segment.take() {
                        mapped_file.munlock();
                    }
                }
                if result.put_message_status() == PutMessageStatus::PutOk {
                    if let Some(append_result) = result.append_message_result() {
                        processor.record_put_message_stats(message.topic(), append_result);
                    }
                }
            }
            Self::Batch {
                batch,
                result,
                unlock_segment,
                ..
            } => {
                if processor.message_store_config.warm_mapped_file_enable {
                    if let Some(mapped_file) = unlock_segment.take() {
                        mapped_file.munlock();
                    }
                }
                if result.put_message_status() == PutMessageStatus::PutOk {
                    if let Some(append_result) = result.append_message_result() {
                        processor.record_put_message_stats(batch.message_ext_broker_inner.topic(), append_result);
                    }
                }
            }
        }
    }

    fn complete(self) {
        match self {
            Self::Message {
                message,
                result,
                completion,
                ..
            } => completion.send(SequencedMessageAppend { message, result }),
            Self::Batch {
                batch,
                result,
                completion,
                ..
            } => {
                let _ = completion.send(SequencedBatchAppend { batch, result });
            }
        }
    }
}

/// Dependencies captured by the single CommitLog append worker.
pub(super) struct CommitLogAppendDependencies {
    pub(super) append: MappedFileQueueAppendHandle,
    pub(super) message_store_config: Arc<MessageStoreConfig>,
    pub(super) store_context: CommitLogStoreContext,
    pub(super) runtime_state: Arc<CommitLogRuntimeState>,
    pub(super) append_callback: Arc<DefaultAppendMessageCallback>,
    pub(super) put_message_lock: Arc<tokio::sync::Mutex<()>>,
    pub(super) consume_queue_store: ConsumeQueueStore,
    pub(super) flush: CommitLogFlushWakeup,
    pub(super) store_metrics: rocketmq_observability::metrics::store::StoreMetricsRecorder,
}

pub(super) struct CommitLogAppendProcessor {
    /// The port's count of queued, not yet appended requests; the worker uncounts each batch.
    queued: Arc<AtomicUsize>,
    append: MappedFileQueueAppendHandle,
    message_store_config: Arc<MessageStoreConfig>,
    store_context: CommitLogStoreContext,
    runtime_state: Arc<CommitLogRuntimeState>,
    append_callback: Arc<DefaultAppendMessageCallback>,
    put_message_lock: Arc<tokio::sync::Mutex<()>>,
    consume_queue_store: ConsumeQueueStore,
    flush: CommitLogFlushWakeup,
    store_metrics: rocketmq_observability::metrics::store::StoreMetricsRecorder,
}

impl CommitLogAppendProcessor {
    pub(super) fn new(dependencies: CommitLogAppendDependencies) -> Self {
        let CommitLogAppendDependencies {
            append,
            message_store_config,
            store_context,
            runtime_state,
            append_callback,
            put_message_lock,
            consume_queue_store,
            flush,
            store_metrics,
        } = dependencies;
        Self {
            queued: Arc::new(AtomicUsize::new(0)),
            append,
            message_store_config,
            store_context,
            runtime_state,
            append_callback,
            put_message_lock,
            consume_queue_store,
            flush,
            store_metrics,
        }
    }

    fn with_queued_count(mut self, queued: Arc<AtomicUsize>) -> Self {
        self.queued = queued;
        self
    }

    /// Appends one single-message request in the caller, which holds the writer lock with no
    /// queued request waiting, with the same steps as the worker's batches.
    fn append_inline(&self, request: AppendRequest, guard: tokio::sync::MutexGuard<'_, ()>) -> SequencedMessageAppend {
        let request = request.bind_sequencer_fields(
            self.append_callback.as_ref(),
            self.message_store_config.duplication_enable,
        );
        let lock_started = self.begin_lock_hold();
        let mut completions = [self.append_ready(request)];
        self.end_lock_hold(guard, 0, lock_started, 1, 0);
        self.publish_appends(&mut completions);
        let [completion] = completions;
        match completion {
            CompletedAppend::Message { message, result, .. } => SequencedMessageAppend { message, result },
            CompletedAppend::Batch { batch, .. } => {
                error!("CommitLog inline append received a batch request");
                SequencedMessageAppend {
                    message: batch.message_ext_broker_inner,
                    result: PutMessageResult::new_default(PutMessageStatus::UnknownError),
                }
            }
        }
    }

    fn begin_lock_hold(&self) -> std::time::Instant {
        self.runtime_state
            .set_begin_time_in_lock(rocketmq_runtime::common::time_utils::current_millis());
        std::time::Instant::now()
    }

    fn end_lock_hold(
        &self,
        guard: tokio::sync::MutexGuard<'_, ()>,
        lock_wait_millis: u64,
        lock_started: std::time::Instant,
        request_count: usize,
        retained_bytes: usize,
    ) {
        let lock_hold_millis = lock_started.elapsed().as_millis() as u64;
        self.runtime_state
            .record_put_message_lock(lock_wait_millis, lock_hold_millis);
        drop(guard);
        self.runtime_state.clear_begin_time_in_lock();
        self.store_metrics.record_append_latency(lock_hold_millis);
        if lock_hold_millis > 500 {
            warn!(
                lock_hold_millis,
                request_count, retained_bytes, "CommitLog append micro-batch held the writer lock for too long"
            );
        }
    }

    /// Post-lock work for appended requests: segment unlock, stats, flush and HA wake-ups.
    fn publish_appends(&self, completions: &mut [CompletedAppend]) {
        for completion in completions.iter_mut() {
            completion.finish_post_lock(self);
        }
        let committed_requests = completions.iter().filter(|completion| completion.committed()).count();
        self.flush.wakeup_after_append_batch(committed_requests);
        if committed_requests > 0 {
            if let Some(ha_service) = self.store_context.ha_service() {
                ha_service.get_wait_notify_object().notify_waiters();
            }
        }
    }

    async fn process_batch(
        &self,
        batch: rocketmq_store_local::commit_log::append::micro_batch::MicroBatch<QueuedAppend>,
    ) {
        let request_count = batch.len();
        let retained_bytes = batch.retained_bytes();
        let mut requests = Vec::with_capacity(request_count);
        let mut permits = Vec::with_capacity(request_count);
        for budgeted_request in batch.into_budgeted_items() {
            let (request, permit, _) = budgeted_request.into_parts();
            requests.push((*request).bind_sequencer_fields(
                self.append_callback.as_ref(),
                self.message_store_config.duplication_enable,
            ));
            permits.push(permit);
        }

        let wait_started = std::time::Instant::now();
        let guard = self.put_message_lock.lock().await;
        let lock_wait_millis = wait_started.elapsed().as_millis() as u64;
        let lock_started = self.begin_lock_hold();

        let mut completions = Vec::with_capacity(request_count);
        for request in requests {
            completions.push(self.append_ready(request));
        }
        // Uncounted under the lock: an inline append that takes the lock next must see these
        // requests as appended.
        self.queued.fetch_sub(request_count, Ordering::AcqRel);

        self.end_lock_hold(guard, lock_wait_millis, lock_started, request_count, retained_bytes);
        self.publish_appends(&mut completions);
        // Release each request's admission permit before its result wakes the
        // caller. A caller that submits its next append after receiving this
        // result must never find its own reservation still held, or a
        // closed-loop producer at queue capacity is rejected as saturated.
        for (completion, permit) in completions.into_iter().zip(permits) {
            drop(permit);
            completion.complete();
        }
    }

    /// Reserves logical offsets and writes mapped CommitLog records under the global
    /// writer lock. Inner batches must also encode their assigned logical base as a
    /// decimal property. All other messages retain the payload encoded before taking the lock.
    fn append_ready(&self, request: ReadyAppend) -> CompletedAppend {
        match request {
            ReadyAppend::Message {
                mut message,
                prepared,
                assign_queue_offset,
                queue_offset: mut offset_slot,
                message_count,
                completion,
            } => {
                if assign_queue_offset {
                    self.assign_offset(&mut message, &mut offset_slot);
                }
                let mut queue_offset = message.queue_offset();
                if matches!(
                    MessageSysFlag::get_transaction_value(message.sys_flag()),
                    MessageSysFlag::TRANSACTION_PREPARED_TYPE | MessageSysFlag::TRANSACTION_ROLLBACK_TYPE
                ) {
                    queue_offset = 0;
                }
                let (result, unlock_segment) =
                    self.append_message(&mut message, &prepared, queue_offset, message_count);
                if result.put_message_status() == PutMessageStatus::PutOk {
                    self.increase_offset(&message, &mut offset_slot, message_count);
                }
                CompletedAppend::Message {
                    message,
                    result,
                    completion,
                    unlock_segment,
                }
            }
            ReadyAppend::Batch {
                mut batch,
                prepared,
                mut context,
                queue_offset: mut offset_slot,
                message_count,
                completion,
            } => {
                self.assign_offset(&mut batch.message_ext_broker_inner, &mut offset_slot);
                let (result, unlock_segment) = self.append_batch(&mut batch, &prepared, &mut context);
                if result.put_message_status() == PutMessageStatus::PutOk {
                    self.increase_offset(&batch.message_ext_broker_inner, &mut offset_slot, message_count);
                }
                CompletedAppend::Batch {
                    batch,
                    result,
                    completion,
                    unlock_segment,
                }
            }
        }
    }

    fn prepare_inner_batch(
        &self,
        message: &mut MessageExtBrokerInner,
        queue_offset: i64,
        message_num: i16,
    ) -> Result<PreparedPayload, PutMessageStatus> {
        if queue_offset < 0 || queue_offset.checked_add(i64::from(message_num)).is_none() {
            return Err(PutMessageStatus::MessageIllegal);
        }
        // Java persists the assigned base as an unpadded decimal property. Its length becomes
        // known under the writer lock and contributes to the final frame size and checksum.
        message
            .try_put_property(
                CheetahString::from_static_str(MessageConst::PROPERTY_INNER_BASE),
                cheetah_from_integer(queue_offset),
            )
            .map_err(|error| match error {
                rocketmq_model::message::PropertyError::TooLong => PutMessageStatus::PropertiesSizeExceeded,
                rocketmq_model::message::PropertyError::InvalidName
                | rocketmq_model::message::PropertyError::InvalidValue => PutMessageStatus::MessageIllegal,
            })?;
        crate::base::message_encoder_pool::prepare_message_with_pool(message, &self.message_store_config)
    }

    fn append_message(
        &self,
        message: &mut MessageExtBrokerInner,
        prepared: &MessagePreparation,
        queue_offset: i64,
        message_num: i16,
    ) -> (PutMessageResult, Option<Arc<DefaultMappedFile>>) {
        let inner_prepared;
        let payload = match prepared {
            MessagePreparation::Encoded(payload) => payload,
            MessagePreparation::InnerBatch { .. } => {
                inner_prepared = match self.prepare_inner_batch(message, queue_offset, message_num) {
                    Ok(payload) => payload,
                    Err(status) => return (PutMessageResult::rejected_before_append(status), None),
                };
                &inner_prepared
            }
        };
        let initial = self.append.get_last_mapped_file(0, false);
        let outcome = CommitLogAppendAttempt::run(
            initial,
            |mapped_file| mapped_file.is_full(),
            || self.append.get_last_mapped_file(0, true),
            |mapped_file| self.prepare_active_segment(mapped_file),
            |mapped_file| {
                self.append_callback.append_prepared_message(
                    mapped_file.get_file_from_offset() as i64,
                    mapped_file.as_ref(),
                    message,
                    payload,
                    queue_offset,
                    i32::from(message_num),
                )
            },
        );
        self.resolve_append(outcome, message.topic(), message.born_host())
    }

    fn append_batch(
        &self,
        batch: &mut MessageExtBatch,
        prepared: &PreparedPayload,
        context: &mut PutMessageContext,
    ) -> (PutMessageResult, Option<Arc<DefaultMappedFile>>) {
        let initial = self.append.get_last_mapped_file(0, false);
        let outcome = CommitLogAppendAttempt::run(
            initial,
            |mapped_file| mapped_file.is_full(),
            || self.append.get_last_mapped_file(0, true),
            |mapped_file| self.prepare_active_segment(mapped_file),
            |mapped_file| {
                self.append_callback.append_prepared_batch(
                    mapped_file.get_file_from_offset() as i64,
                    mapped_file.as_ref(),
                    batch,
                    prepared,
                    context,
                )
            },
        );
        self.resolve_append(
            outcome,
            batch.message_ext_broker_inner.topic(),
            batch.message_ext_broker_inner.born_host(),
        )
    }

    fn resolve_append(
        &self,
        outcome: rocketmq_store_local::commit_log::append_attempt::CommitLogAppendAttemptResult<
            Arc<DefaultMappedFile>,
            rocketmq_store_api::StoreError,
        >,
        topic: &str,
        born_host: SocketAddr,
    ) -> (PutMessageResult, Option<Arc<DefaultMappedFile>>) {
        // Capture the worker's finalized outcome before legacy status projection.
        // A later lease fence or flush/replication timeout cannot erase these facts.
        let evidence = match &outcome {
            CommitLogAppendAttemptResult::Completed(CommitLogAppendCompleted::PutOk { result, .. }) => {
                match (
                    result.wrote_offset.checked_add(i64::from(result.wrote_bytes)),
                    i64::try_from(self.append.current_append_offset()),
                ) {
                    (Some(end), Ok(local_watermark))
                        if result.wrote_offset >= 0 && result.wrote_bytes > 0 && end <= local_watermark =>
                    {
                        AppendExecutionEvidence::Appended {
                            range: result.wrote_offset..end,
                            local_watermark,
                        }
                    }
                    _ => AppendExecutionEvidence::Unknown,
                }
            }
            CommitLogAppendAttemptResult::Completed(CommitLogAppendCompleted::RetryRejected { .. })
            | CommitLogAppendAttemptResult::Aborted(CommitLogAppendAborted::InitialUnknown { .. }) => {
                AppendExecutionEvidence::Unknown
            }
            CommitLogAppendAttemptResult::Aborted(
                CommitLogAppendAborted::InitialSegmentUnavailable
                | CommitLogAppendAborted::InitialActiveLockFailed { .. }
                | CommitLogAppendAborted::InitialMessageIllegal { .. }
                | CommitLogAppendAborted::RolledSegmentUnavailable { .. }
                | CommitLogAppendAborted::RolledActiveLockFailed { .. },
            ) => AppendExecutionEvidence::NotAppended,
        };
        match outcome.resolve() {
            CommitLogAppendResolution::Continue {
                status,
                result,
                unlock_segment,
            } => (
                PutMessageResult::new_append_result(CommitLog::put_message_status(status), Some(result))
                    .with_execution_evidence(evidence),
                unlock_segment,
            ),
            CommitLogAppendResolution::Return {
                status,
                append_result,
                abandoned_segment,
                failure,
            } => {
                match failure {
                    CommitLogAppendFailure::InitialSegmentUnavailable
                    | CommitLogAppendFailure::RolledSegmentUnavailable => {
                        error!(topic, %born_host, "Failed to create CommitLog mapped segment");
                    }
                    CommitLogAppendFailure::InitialActiveLockFailed { error }
                    | CommitLogAppendFailure::RolledActiveLockFailed { error } => {
                        error!(%error, topic, %born_host, "Failed to lock active CommitLog mapped segment");
                    }
                    CommitLogAppendFailure::InitialMessageIllegal => {}
                    CommitLogAppendFailure::InitialUnknown => {
                        self.append.fence_writes();
                        error!(topic, %born_host, "CommitLog append failed; Store writes fenced");
                    }
                }
                drop(abandoned_segment);
                (
                    PutMessageResult::new_append_result(CommitLog::put_message_status(status), append_result)
                        .with_execution_evidence(evidence),
                    None,
                )
            }
        }
    }

    fn prepare_active_segment(&self, mapped_file: &Arc<DefaultMappedFile>) -> StoreResult<()> {
        let target = CommitLog::active_memory_lock_target_for_config(
            self.message_store_config.as_ref(),
            mapped_file.get_wrote_position().max(0) as u64,
            mapped_file.get_file_size(),
        );
        let (active_memory_lock, active_memory_lock_present) = self.runtime_state.active_memory_lock_parts();
        CommitLog::ensure_active_mapped_file_locked_parts(
            active_memory_lock,
            active_memory_lock_present,
            target,
            mapped_file.get_file_from_offset(),
            |manager, target| mapped_file.lock_region(manager, target.category, target.offset, target.len),
            |manager, handle| manager.unlock_region(handle),
        )
    }

    /// Assigns the queue offset from the slot resolved at submission, falling back to a lookup
    /// under the lock only when the store was gone at submission.
    fn assign_offset(&self, message: &mut MessageExtBrokerInner, offset_slot: &mut Option<QueueOffsetHandle>) {
        if !takes_queue_offset(message.sys_flag()) {
            return;
        }
        match offset_slot {
            Some(handle) => self.consume_queue_store.assign_resolved_queue_offset(handle, message),
            None => self.consume_queue_store.assign_queue_offset(message),
        }
    }

    fn increase_offset(
        &self,
        message: &MessageExtBrokerInner,
        offset_slot: &mut Option<QueueOffsetHandle>,
        message_count: i16,
    ) {
        if !takes_queue_offset(message.sys_flag()) {
            return;
        }
        match offset_slot {
            Some(handle) => self
                .consume_queue_store
                .increase_resolved_queue_offset(handle, message_count),
            None => self.consume_queue_store.increase_queue_offset(message, message_count),
        }
    }

    fn record_put_message_stats(&self, topic: &str, append_result: &AppendMessageResult) {
        if append_result.msg_num > 0 {
            self.store_context
                .store_stats_service
                .add_single_put_message_topic_times_total(topic, append_result.msg_num as usize);
        }
        if append_result.wrote_bytes > 0 {
            self.store_context
                .store_stats_service
                .add_single_put_message_topic_size_total(topic, append_result.wrote_bytes as usize);
        }
    }
}

async fn run_append_worker(
    mut receiver: AppendSequencerReceiver<QueuedAppend>,
    processor: Arc<CommitLogAppendProcessor>,
    cancellation: tokio_util::sync::CancellationToken,
    port: CommitLogAppendPort,
) {
    struct WorkerExitGuard(CommitLogAppendPort);

    impl Drop for WorkerExitGuard {
        fn drop(&mut self) {
            let discarded_requests = self.0.close_and_discard_pending();
            if discarded_requests > 0 {
                warn!(
                    discarded_requests,
                    "CommitLog append worker exited before processing every admitted request"
                );
            }
        }
    }

    let _exit_guard = WorkerExitGuard(port);
    while let Some(batch) = receiver.next_batch(&cancellation).await {
        processor.process_batch(batch).await;
    }
}
