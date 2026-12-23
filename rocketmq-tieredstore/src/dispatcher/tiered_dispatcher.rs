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

use std::sync::Arc;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use bytes::Bytes;
use parking_lot::RwLock;
use rocketmq_store_api::DerivedRecordId;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio::sync::mpsc;
use tokio::sync::Notify;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;

use rocketmq_runtime::ScheduledExecutionPolicy;
use rocketmq_runtime::ScheduledTaskConfig;
use rocketmq_runtime::ScheduledTaskGroup;
use rocketmq_runtime::ShutdownReport;
use rocketmq_runtime::TaskGroup;
use rocketmq_runtime::TaskKind;

use crate::config::TieredStoreConfig;
use crate::dispatcher::progress::RecordDisposition;
use crate::dispatcher::progress::RetryLedgerRecordResult;
use crate::dispatcher::progress::TieredProgressTracker;
use crate::dispatcher::TieredDispatchRequest;
use crate::file::ConsumeQueueUnit;
use crate::file::TieredFlatFileStore;
use crate::provider::TieredStoreProvider;
use crate::runtime;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;

pub use crate::dispatcher::progress::TieredDispatchHealth;
pub use crate::dispatcher::progress::TieredDispatchReadiness;

type DispatcherTaskErrorSlot = Arc<tokio::sync::Mutex<Option<StoreError>>>;
type RetryPayloadResolver = dyn Fn(u64, u32) -> Option<Bytes> + Send + Sync;

// All cursor changes pass through the worker in CommitLog order, including
// records which have no tiered payload.
enum QueuedDispatch {
    Advance(DerivedRecordId),
    Gap(u64),
    Message {
        request: TieredDispatchRequest,
        record: Option<DerivedRecordId>,
        _byte_permit: OwnedSemaphorePermit,
    },
}

#[allow(async_fn_in_trait)]
pub trait TieredDispatcher: Send + Sync {
    /// Submits a request for tiered dispatch.
    ///
    /// With [`DefaultTieredDispatcher`], a valid request that fits the byte budget
    /// can wait for byte capacity and queue space. The default implementation
    /// returns `Ok(())` when it queues the request or skips it because tiered
    /// storage is disabled or the request is invalid. The background worker
    /// handles persistence separately.
    async fn dispatch(&self, request: TieredDispatchRequest) -> Result<(), StoreError>;

    /// Dispatches one record with its authoritative CommitLog idempotency key.
    async fn dispatch_derived(
        &self,
        record: DerivedRecordId,
        request: TieredDispatchRequest,
    ) -> Result<(), StoreError> {
        let _ = record;
        self.dispatch(request).await
    }

    async fn start(&self) -> Result<(), StoreError>;

    async fn shutdown(&self) -> Result<(), StoreError>;
}

pub struct DefaultTieredDispatcher<P>
where
    P: TieredStoreProvider,
{
    config: Arc<TieredStoreConfig>,
    flat_file_store: Arc<TieredFlatFileStore<P>>,
    sender: mpsc::Sender<QueuedDispatch>,
    receiver: tokio::sync::Mutex<Option<mpsc::Receiver<QueuedDispatch>>>,
    pending_bytes: Arc<Semaphore>,
    pending_byte_capacity: u32,
    permits: Arc<Semaphore>,
    shutdown: CancellationToken,
    task_owner: tokio::sync::Mutex<Option<runtime::TaskOperationOwner>>,
    parent_task_group: TaskGroup,
    task_error: DispatcherTaskErrorSlot,
    metrics: Arc<TieredStoreMetrics>,
    progress: Arc<TieredProgressTracker>,
    progress_health: Arc<RwLock<TieredDispatchHealth>>,
    retry_payload_resolver: Arc<RwLock<Option<Arc<RetryPayloadResolver>>>>,
}

impl<P> DefaultTieredDispatcher<P>
where
    P: TieredStoreProvider,
{
    pub fn new(
        config: Arc<TieredStoreConfig>,
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        shutdown: CancellationToken,
        parent_task_group: TaskGroup,
    ) -> Self {
        Self::new_with_metrics(
            config,
            flat_file_store,
            shutdown,
            Arc::new(TieredStoreMetrics::default()),
            parent_task_group,
        )
    }

    pub fn new_with_metrics(
        config: Arc<TieredStoreConfig>,
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        shutdown: CancellationToken,
        metrics: Arc<TieredStoreMetrics>,
        parent_task_group: TaskGroup,
    ) -> Self {
        let (sender, receiver) = mpsc::channel(config.max_pending_tasks.max(1));
        let permits = Arc::new(Semaphore::new((config.max_pending_tasks / 4).max(1)));
        let pending_byte_capacity = config
            .max_pending_bytes
            .clamp(1, Semaphore::MAX_PERMITS)
            .min(u32::MAX as usize) as u32;
        let pending_bytes = Arc::new(Semaphore::new(pending_byte_capacity as usize));
        let progress_health = Arc::new(RwLock::new(TieredDispatchHealth::initial()));
        let progress = Arc::new(TieredProgressTracker::new(
            &config,
            progress_health.clone(),
            parent_task_group.clone(),
            shutdown.clone(),
            flat_file_store.metadata_store.clone(),
        ));
        flat_file_store.metadata_store.bind_progress(&progress);
        Self {
            config,
            flat_file_store,
            sender,
            receiver: tokio::sync::Mutex::new(Some(receiver)),
            pending_bytes,
            pending_byte_capacity,
            permits,
            shutdown,
            task_owner: tokio::sync::Mutex::new(None),
            parent_task_group,
            task_error: Arc::new(tokio::sync::Mutex::new(None)),
            metrics,
            progress,
            progress_health,
            retry_payload_resolver: Arc::new(RwLock::new(None)),
        }
    }

    /// Starts the local source under the dispatcher's operation. Only this task
    /// waits for the initial durable checkpoint or for a full dispatch queue.
    pub async fn start_reader<F, Fut>(
        &self,
        start: u64,
        minimum: impl Fn() -> u64 + Send + Sync + 'static,
        read: F,
    ) -> Result<(), StoreError>
    where
        F: FnOnce(u64) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<(), StoreError>> + Send + 'static,
    {
        if self.health().readiness() == TieredDispatchReadiness::CursorInvariantViolated {
            return Ok(());
        }
        let guard = self.task_owner.lock().await;
        let owner = guard
            .as_ref()
            .ok_or_else(|| crate::error::unavailable(StoreOperation::Start))?;
        self.progress.register_source(minimum)?;
        let progress = self.progress.clone();
        let shutdown = self.shutdown.clone();
        let sender = self.sender.clone();
        owner
            .task_group()
            .spawn_operation(owner.operation(), "tiered-commit-log-reader", async move {
                let run = async {
                    let cursor = progress.initialize(start, current_time_millis()).await?;
                    read(cursor).await
                };
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {}
                    _ = sender.closed() => {}
                    result = run => {
                        if let Err(error) = result {
                            progress.mark_unready(TieredDispatchReadiness::CursorInvariantViolated);
                            tracing::error!(code = ?error.descriptor().code(), "tiered CommitLog reader stopped");
                        }
                    }
                }
            })
            .map_err(|error| dispatcher_startup_failed("spawn CommitLog reader", error))?;
        Ok(())
    }

    /// Enqueues a validated padding or skipped record without writing data.
    pub async fn advance_source(&self, record: DerivedRecordId) -> Result<(), StoreError> {
        self.enqueue(QueuedDispatch::Advance(record)).await
    }

    /// The local CommitLog no longer contains bytes before this position.
    pub async fn source_gap(&self, minimum: u64) -> Result<(), StoreError> {
        self.enqueue(QueuedDispatch::Gap(minimum)).await
    }

    /// Configures the CommitLog reader used to reconstruct payload for durable retry records.
    pub fn set_retry_payload_resolver(&self, resolver: Arc<RetryPayloadResolver>) {
        *self.retry_payload_resolver.write() = Some(resolver);
    }

    /// Loads and validates the durable Tiered cursor/retry snapshot.
    pub async fn load_progress(&self) -> Result<(), StoreError> {
        self.progress.load(current_time_millis()).await
    }

    /// Removes the independently versioned Tiered cursor/retry metadata.
    pub async fn destroy_progress(&self) -> Result<(), StoreError> {
        self.progress.destroy().await
    }

    /// Returns a bounded readiness, retry, and source-WAL pin snapshot.
    pub fn health(&self) -> TieredDispatchHealth {
        self.progress_health.read().clone()
    }

    /// Returns whether the lifecycle owner has cancelled this dispatcher.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown.is_cancelled()
    }

    pub fn metrics(&self) -> Arc<TieredStoreMetrics> {
        self.metrics.clone()
    }

    pub async fn task_count(&self) -> usize {
        self.task_owner
            .lock()
            .await
            .as_ref()
            .map(runtime::TaskOperationOwner::task_count)
            .unwrap_or(0)
    }

    pub async fn shutdown_with_report(&self) -> Result<ShutdownReport, StoreError> {
        let result = self.stop_tasks().await;
        let checkpoint = self.progress.flush().await;
        self.progress.drain_pending_writes().await?;
        checkpoint?;
        result
    }

    async fn stop_tasks(&self) -> Result<ShutdownReport, StoreError> {
        self.shutdown.cancel();
        let _drained_permits = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            self.pending_bytes
                .clone()
                .acquire_many_owned(self.pending_byte_capacity),
        )
        .await
        .map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_OPERATION_TIMED_OUT,
                StoreOperation::Shutdown,
                source,
            )
        })?
        .map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                StoreOperation::Shutdown,
                source,
            )
        })?;
        let report = if let Some(owner) = self.task_owner.lock().await.take() {
            let report = owner
                .shutdown_report("rocketmq-tieredstore.dispatcher", std::time::Duration::from_secs(5))
                .await?;
            runtime::shutdown_report_result("tieredstore dispatcher", report.clone())?;
            report
        } else {
            ShutdownReport::new("rocketmq-tieredstore.dispatcher", std::time::Duration::ZERO)
        };
        let task_error = self.task_error.lock().await.take();
        dispatcher_task_result(task_error)?;
        Ok(report)
    }

    /// Attempts to enqueue a request without waiting for capacity.
    ///
    /// Returns `Ok(())` when the request is queued or is skipped because tiered
    /// storage is disabled or the request is invalid. The background worker
    /// handles persistence separately.
    ///
    /// # Errors
    ///
    /// For eligible requests, returns `STORAGE_CAPACITY_EXHAUSTED` when the byte
    /// budget cannot admit the request or the queue is full. Returns
    /// `STORAGE_UNAVAILABLE` if the dispatcher has shut down or the queue is closed.
    pub fn try_dispatch(&self, request: TieredDispatchRequest) -> Result<(), StoreError> {
        if !self.config.storage_level.enabled() || !request.is_valid() {
            return Ok(());
        }
        if self.is_shutdown() {
            return Err(crate::error::unavailable(StoreOperation::AppendDerived));
        }
        let byte_permit = self.try_acquire_bytes(&request)?;
        self.sender
            .try_send(QueuedDispatch::Message {
                request,
                record: None,
                _byte_permit: byte_permit,
            })
            .map_err(try_dispatch_send_error)?;
        self.metrics.record_dispatch_queued();
        Ok(())
    }

    /// Attempts to enqueue one CommitLog-derived record without dropping its identity.
    pub fn try_dispatch_derived(
        &self,
        record: DerivedRecordId,
        request: TieredDispatchRequest,
    ) -> Result<(), StoreError> {
        if !self.config.storage_level.enabled() || !request.is_valid() {
            return Ok(());
        }
        if self.is_shutdown() {
            return Err(crate::error::unavailable(StoreOperation::AppendDerived));
        }
        self.validate_record(record, &request)?;
        let byte_permit = self.try_acquire_bytes(&request)?;
        self.sender
            .try_send(QueuedDispatch::Message {
                request,
                record: Some(record),
                _byte_permit: byte_permit,
            })
            .map_err(try_dispatch_send_error)?;
        self.metrics.record_dispatch_queued();
        Ok(())
    }

    fn validate_record(&self, record: DerivedRecordId, request: &TieredDispatchRequest) -> Result<(), StoreError> {
        let request_offset = u64::try_from(request.commit_log_offset)
            .map_err(|_| crate::error::request_invalid(StoreOperation::AppendDerived))?;
        let request_length = u32::try_from(request.message_size)
            .map_err(|_| crate::error::request_invalid(StoreOperation::AppendDerived))?;
        self.progress.validate_epoch(record)?;
        if record.physical_offset() != request_offset || record.length() != request_length {
            return Err(crate::error::request_invalid(StoreOperation::AppendDerived));
        }
        Ok(())
    }

    fn request_byte_count(request: &TieredDispatchRequest) -> Result<u32, StoreError> {
        let bytes = request.body.as_ref().map_or(0, Bytes::len);
        u32::try_from(bytes).map_err(|_| crate::error::capacity_exhausted(StoreOperation::AppendDerived))
    }

    fn try_acquire_bytes(&self, request: &TieredDispatchRequest) -> Result<OwnedSemaphorePermit, StoreError> {
        self.flat_file_store.deletions.observe(
            request
                .commit_log_offset
                .saturating_add(i64::from(request.message_size)),
        );
        let bytes = Self::request_byte_count(request)?;
        if bytes > self.pending_byte_capacity {
            return Err(crate::error::capacity_exhausted(StoreOperation::AppendDerived));
        }
        self.pending_bytes
            .clone()
            .try_acquire_many_owned(bytes)
            .map_err(|_| crate::error::capacity_exhausted(StoreOperation::AppendDerived))
    }

    async fn acquire_bytes(&self, request: &TieredDispatchRequest) -> Result<OwnedSemaphorePermit, StoreError> {
        // An oversized record occupies the whole budget by itself.
        self.flat_file_store.deletions.observe(
            request
                .commit_log_offset
                .saturating_add(i64::from(request.message_size)),
        );
        let bytes = Self::request_byte_count(request)?.min(self.pending_byte_capacity);
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => Err(crate::error::unavailable(StoreOperation::AppendDerived)),
            permit = self.pending_bytes.clone().acquire_many_owned(bytes) => {
                permit.map_err(|_| crate::error::unavailable(StoreOperation::AppendDerived))
            }
        }
    }

    async fn enqueue(&self, queued: QueuedDispatch) -> Result<(), StoreError> {
        tokio::select! {
            biased;
            _ = self.shutdown.cancelled() => Err(crate::error::unavailable(StoreOperation::AppendDerived)),
            result = self.sender.send(queued) => {
                result.map_err(|_| crate::error::unavailable(StoreOperation::AppendDerived))
            }
        }
    }

    async fn run(
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        mut receiver: mpsc::Receiver<QueuedDispatch>,
        permits: Arc<Semaphore>,
        shutdown: CancellationToken,
        metrics: Arc<TieredStoreMetrics>,
        progress: Arc<TieredProgressTracker>,
        retry_payload_resolver: Arc<RwLock<Option<Arc<RetryPayloadResolver>>>>,
        retry_tick: Arc<Notify>,
    ) -> Result<(), StoreError> {
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    while let Ok(queued) = receiver.try_recv() {
                        Self::process_queued(
                            flat_file_store.clone(),
                            permits.clone(),
                            metrics.clone(),
                            progress.clone(),
                            retry_payload_resolver.clone(),
                            retry_tick.clone(),
                            queued,
                            &shutdown,
                        )
                        .await?;
                    }
                    break;
                }
                maybe_queued = receiver.recv() => {
                    let Some(queued) = maybe_queued else {
                        break;
                    };
                    Self::process_queued(
                        flat_file_store.clone(),
                        permits.clone(),
                        metrics.clone(),
                        progress.clone(),
                        retry_payload_resolver.clone(),
                        retry_tick.clone(),
                        queued,
                        &shutdown,
                    )
                    .await?;
                }
                _ = retry_tick.notified() => {
                    Self::retry_due(
                        flat_file_store.clone(),
                        permits.clone(),
                        metrics.clone(),
                        progress.clone(),
                        retry_payload_resolver.clone(),
                    )
                    .await?;
                }
            }
        }
        Ok(())
    }

    async fn process_queued(
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        permits: Arc<Semaphore>,
        metrics: Arc<TieredStoreMetrics>,
        progress: Arc<TieredProgressTracker>,
        retry_payload_resolver: Arc<RwLock<Option<Arc<RetryPayloadResolver>>>>,
        retry_tick: Arc<Notify>,
        queued: QueuedDispatch,
        shutdown: &CancellationToken,
    ) -> Result<(), StoreError> {
        let (request, record, _byte_permit) = match queued {
            QueuedDispatch::Advance(record) => {
                return progress.record_success(record, current_time_millis()).await;
            }
            QueuedDispatch::Gap(minimum) => return progress.resume_at(minimum, current_time_millis()).await,
            QueuedDispatch::Message {
                request,
                record,
                _byte_permit,
            } => (request, record, _byte_permit),
        };
        let Some(record) = record else {
            return Self::dispatch_one(flat_file_store, permits, metrics, request, None).await;
        };
        let disposition = progress.classify(record).await?;
        match disposition {
            RecordDisposition::AlreadyCommitted => return Ok(()),
            RecordDisposition::Deliver | RecordDisposition::RetryPending => {}
        }

        while disposition == RecordDisposition::Deliver && progress.hard_backpressure() {
            Self::retry_due(
                flat_file_store.clone(),
                permits.clone(),
                metrics.clone(),
                progress.clone(),
                retry_payload_resolver.clone(),
            )
            .await?;
            if !progress.hard_backpressure() {
                break;
            }
            tokio::select! {
                _ = shutdown.cancelled() => {
                    return Ok(());
                }
                _ = retry_tick.notified() => {}
            }
        }

        loop {
            let result = Self::dispatch_one(
                flat_file_store.clone(),
                permits.clone(),
                metrics.clone(),
                request.clone(),
                Some(&progress),
            )
            .await;
            match result {
                Ok(()) => {
                    progress.record_success(record, current_time_millis()).await?;
                    return Ok(());
                }
                Err(error) => {
                    let now_millis = current_time_millis();
                    match progress.record_failure(record, &request, now_millis).await? {
                        Ok(RetryLedgerRecordResult::Recorded | RetryLedgerRecordResult::AlreadyCommitted) => {
                            tracing::warn!(
                                descriptor = ?error.descriptor().code(),
                                operation = ?error.operation(),
                                component = ?error.component(),
                                source_present = std::error::Error::source(&error).is_some(),
                                "tiered delivery failure recorded for bounded retry"
                            );
                            return Ok(());
                        }
                        Err(capacity) => {
                            tracing::warn!(
                                ?capacity,
                                physical_offset = record.physical_offset(),
                                "tiered retry ledger bound reached; pausing derived reader"
                            );
                            Self::retry_due(
                                flat_file_store.clone(),
                                permits.clone(),
                                metrics.clone(),
                                progress.clone(),
                                retry_payload_resolver.clone(),
                            )
                            .await?;
                            if !progress.hard_backpressure() {
                                continue;
                            }
                            tokio::select! {
                                _ = shutdown.cancelled() => {
                                    return Ok(());
                                }
                                _ = retry_tick.notified() => {}
                            }
                        }
                    }
                }
            }
        }
    }

    async fn retry_due(
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        permits: Arc<Semaphore>,
        metrics: Arc<TieredStoreMetrics>,
        progress: Arc<TieredProgressTracker>,
        retry_payload_resolver: Arc<RwLock<Option<Arc<RetryPayloadResolver>>>>,
    ) -> Result<(), StoreError> {
        let now_millis = current_time_millis();
        progress.retire_missing_retries(now_millis).await?;
        let retries = progress.due_retries(now_millis).await;
        if retries.is_empty() {
            return Ok(());
        }
        let resolver = retry_payload_resolver.read().clone();
        for retry in retries {
            let record = retry.record()?;
            let Some(body) = resolver
                .as_ref()
                .and_then(|resolver| resolver(record.physical_offset(), record.length()))
            else {
                progress.record_retry_failure(record, now_millis).await?;
                progress.mark_unready_if_healthy(TieredDispatchReadiness::RetryPayloadUnavailable);
                continue;
            };
            let request = retry.request_with_body(body);
            match Self::dispatch_one(
                flat_file_store.clone(),
                permits.clone(),
                metrics.clone(),
                request,
                Some(&progress),
            )
            .await
            {
                Ok(()) => progress.record_retry_success(record, current_time_millis()).await?,
                Err(error) => {
                    tracing::warn!(
                        descriptor = ?error.descriptor().code(),
                        operation = ?error.operation(),
                        component = ?error.component(),
                        source_present = std::error::Error::source(&error).is_some(),
                        "tiered retry remains pending"
                    );
                    progress.record_retry_failure(record, current_time_millis()).await?;
                }
            }
        }
        Ok(())
    }

    async fn dispatch_one(
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        permits: Arc<Semaphore>,
        metrics: Arc<TieredStoreMetrics>,
        request: TieredDispatchRequest,
        progress: Option<&TieredProgressTracker>,
    ) -> Result<(), StoreError> {
        let started = std::time::Instant::now();
        metrics.record_dispatch_dequeued();
        let _permit = permits
            .acquire_owned()
            .await
            .map_err(|_| crate::error::unavailable(StoreOperation::AppendDerived))?;
        let result = Self::dispatch_one_inner(flat_file_store, &request, progress).await;
        match &result {
            Ok(()) => {
                metrics.record_messages_dispatch(&request.topic, request.queue_id, "commitlog", 1);
                metrics.record_dispatch_latency(
                    &request.topic,
                    request.queue_id,
                    "commitlog",
                    started.elapsed().as_millis() as u64,
                );
            }
            Err(_) => metrics.record_commit_failure(),
        }
        result
    }

    async fn dispatch_one_inner(
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        request: &TieredDispatchRequest,
        progress: Option<&TieredProgressTracker>,
    ) -> Result<(), StoreError> {
        let Some(file) = flat_file_store.for_dispatch(request).await? else {
            return Ok(());
        };
        let Some(_active) = file.active() else {
            return Ok(());
        };
        // Complete any provider write that failed after staging bytes. This makes an in-process
        // partial write retry resume the same destination range instead of appending a duplicate.
        file.commit().await?;
        let consume_queue_min_offset = file.consume_queue_min_offset();
        let consume_queue_commit_offset = file.consume_queue_commit_offset();
        if consume_queue_commit_offset > consume_queue_min_offset && request.queue_offset < consume_queue_commit_offset
        {
            let unit = file
                .read_consume_queue_unit_with_operation(StoreOperation::AppendDerived, request.queue_offset)
                .await?
                .ok_or_else(|| crate::error::state_corrupted(StoreOperation::AppendDerived))?;
            let tiered_offset = u64::try_from(unit.commit_log_offset)
                .map_err(|_| crate::error::state_corrupted(StoreOperation::AppendDerived))?;
            return flat_file_store.append_index(request, tiered_offset).await;
        }
        if request.queue_offset > consume_queue_commit_offset {
            // An outstanding write to this queue is not a source gap. Keep
            // later entries retryable until their predecessor has committed.
            if let Some(progress) = progress {
                if progress.has_earlier_retry(request).await {
                    return Err(crate::error::unavailable(StoreOperation::AppendDerived));
                }
                if consume_queue_commit_offset > consume_queue_min_offset {
                    file.roll_after_gap(request.queue_offset).await?;
                }
            } else if consume_queue_commit_offset > consume_queue_min_offset {
                return Err(crate::error::request_invalid(StoreOperation::AppendDerived));
            }
        }

        let message = request.body.clone().unwrap_or_default();
        let tiered_offset = file.append_commit_log(message, request.store_timestamp).await?;
        file.append_consume_queue(
            request.queue_offset,
            ConsumeQueueUnit {
                commit_log_offset: tiered_offset as i64,
                size: request.message_size,
                tags_code: request.tags_code,
            },
            request.store_timestamp,
        )
        .await?;
        file.commit().await?;
        flat_file_store.append_index(request, tiered_offset).await
    }
}

fn try_dispatch_send_error(error: mpsc::error::TrySendError<QueuedDispatch>) -> StoreError {
    match error {
        mpsc::error::TrySendError::Full(_) => crate::error::capacity_exhausted(StoreOperation::AppendDerived),
        mpsc::error::TrySendError::Closed(_) => crate::error::unavailable(StoreOperation::AppendDerived),
    }
}

impl<P> TieredDispatcher for DefaultTieredDispatcher<P>
where
    P: TieredStoreProvider,
{
    async fn dispatch(&self, request: TieredDispatchRequest) -> Result<(), StoreError> {
        if !self.config.storage_level.enabled() || !request.is_valid() {
            return Ok(());
        }
        let byte_permit = self.acquire_bytes(&request).await?;
        self.enqueue(QueuedDispatch::Message {
            request,
            record: None,
            _byte_permit: byte_permit,
        })
        .await?;
        self.metrics.record_dispatch_queued();
        Ok(())
    }

    async fn dispatch_derived(
        &self,
        record: DerivedRecordId,
        request: TieredDispatchRequest,
    ) -> Result<(), StoreError> {
        if !self.config.storage_level.enabled() || !request.is_valid() {
            return Ok(());
        }
        self.validate_record(record, &request)?;
        let byte_permit = self.acquire_bytes(&request).await?;
        self.enqueue(QueuedDispatch::Message {
            request,
            record: Some(record),
            _byte_permit: byte_permit,
        })
        .await?;
        self.metrics.record_dispatch_queued();
        Ok(())
    }

    async fn start(&self) -> Result<(), StoreError> {
        self.load_progress().await?;
        if self.health().readiness() == TieredDispatchReadiness::CursorInvariantViolated {
            return Ok(());
        }
        let mut receiver_guard = self.receiver.lock().await;
        let Some(receiver) = receiver_guard.take() else {
            return Ok(());
        };
        let owner = runtime::TaskOperationOwner::new(self.parent_task_group.clone(), TaskKind::Service);
        let task_error = self.task_error.clone();
        let shutdown_for_error = self.shutdown.clone();
        let flat_file_store = self.flat_file_store.clone();
        let permits = self.permits.clone();
        let shutdown = self.shutdown.clone();
        let metrics = self.metrics.clone();
        let progress = self.progress.clone();
        let retry_payload_resolver = self.retry_payload_resolver.clone();
        let retry_tick = Arc::new(Notify::new());
        let retry_tick_scheduler = retry_tick.clone();
        ScheduledTaskGroup::new(owner.task_group().clone())
            .schedule_operation(
                owner.operation(),
                ScheduledTaskConfig::fixed_rate_no_overlap(
                    "tieredstore.dispatcher.retry-ledger",
                    self.progress.retry_poll_interval(),
                ),
                ScheduledExecutionPolicy::default(),
                move || {
                    retry_tick_scheduler.notify_one();
                    std::future::ready(())
                },
            )
            .map_err(|error| dispatcher_startup_failed("schedule retry ledger", error))?;
        owner
            .task_group()
            .spawn_operation(owner.operation(), "tiered-dispatcher", async move {
                if let Err(error) = Self::run(
                    flat_file_store,
                    receiver,
                    permits,
                    shutdown,
                    metrics,
                    progress.clone(),
                    retry_payload_resolver,
                    retry_tick,
                )
                .await
                {
                    if shutdown_for_error.is_cancelled() && progress.persistence_failed() {
                        return;
                    }
                    progress.mark_unready_if_healthy(TieredDispatchReadiness::DispatcherFailed);
                    tracing::error!(code = ?error.descriptor().code(), "tiered dispatch worker stopped");
                    *task_error.lock().await = Some(error);
                }
            })
            .map_err(|error| dispatcher_startup_failed("spawn dispatcher worker", error))?;
        *self.task_owner.lock().await = Some(owner);
        Ok(())
    }

    async fn shutdown(&self) -> Result<(), StoreError> {
        self.shutdown_with_report().await?;
        self.progress.mark_unready(TieredDispatchReadiness::Shutdown);
        Ok(())
    }
}

fn current_time_millis() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(duration) => u64::try_from(duration.as_millis()).unwrap_or(u64::MAX),
        Err(_) => 0,
    }
}

fn dispatcher_task_result(error: Option<StoreError>) -> Result<(), StoreError> {
    match error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn dispatcher_startup_failed(_operation: &'static str, source: rocketmq_runtime::RuntimeError) -> StoreError {
    crate::error::runtime_error(StoreOperation::Start, source)
}

#[cfg(test)]
#[path = "tiered_dispatcher_tests.rs"]
mod tests;
