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

//! Pull-based queue dispatch. Only local notifications run on the reput path.

pub(crate) mod group_commit;
mod lineage;
mod queue_state;
mod role;
mod scheduler;
#[cfg(test)]
mod tests;
mod watermark;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;

use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_runtime::{TaskGroup, TaskKind};
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio_util::sync::CancellationToken;

use crate::config::TieredStoreConfig;
use crate::dispatcher::local_source::{LocalQueueRange, LocalQueueSource};
use crate::dispatcher::TieredTopicFilter;
use crate::file::{TieredFlatFileStore, CONSUME_QUEUE_UNIT_SIZE};
use crate::provider::TieredStoreProvider;
use crate::runtime::TaskOperationOwner;
pub use queue_state::{QueueState, QueueSummary};
pub use watermark::QueueWatermarks;

struct Context<P: TieredStoreProvider> {
    source: Arc<dyn LocalQueueSource>,
    config: Arc<TieredStoreConfig>,
    files: Arc<TieredFlatFileStore<P>>,
    signals: Arc<QueueWatermarks>,
    used: Arc<AtomicUsize>,
    repairs: AtomicU64,
    metrics: Arc<TieredStoreMetrics>,
    stop: CancellationToken,
    role: role::Role,
}

impl<P: TieredStoreProvider> Context<P> {
    fn start_offset(&self, topic: &str, id: i32, range: LocalQueueRange) -> i64 {
        let timestamp = rocketmq_runtime::common::time_utils::current_millis().saturating_sub(120_000);
        let start = self
            .source
            .offset_by_time(topic, id, timestamp as i64)
            .clamp(range.min_offset, range.max_offset);
        self.files.metadata_store.register_pull_queue(topic, id, start)
    }

    fn register_pending(&self) {
        let pending = std::mem::take(&mut *self.signals.new_queues.lock());
        for signal in pending {
            let topic = signal.topic.as_str();
            let id = signal.queue_id;
            if signal.resume.load(Ordering::Acquire) < 0
                || self.files.deletions.pending(topic)
                || self.files.deletions.skips(topic, 0)
                || self
                    .files
                    .get(topic, id)
                    .is_some_and(|file| file.consume_queue_commit_offset() > 0)
            {
                continue;
            }
            if let Some(range) = self.source.queue_range(topic, id) {
                if range.min_offset >= 0 && range.min_offset <= range.max_offset {
                    self.start_offset(topic, id, range);
                }
            }
        }
    }
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct PullShutdownReport {
    /// A worker exceeded the drain deadline. The local source remains authoritative.
    pub deferred: bool,
}

pub struct PullDispatcher<P: TieredStoreProvider> {
    context: Arc<Context<P>>,
    owner: TaskOperationOwner,
    started: AtomicBool,
}

impl<P: TieredStoreProvider> PullDispatcher<P> {
    pub fn new(
        config: Arc<TieredStoreConfig>,
        files: Arc<TieredFlatFileStore<P>>,
        source: Arc<dyn LocalQueueSource>,
        filter: TieredTopicFilter,
        metrics: Arc<TieredStoreMetrics>,
        group: TaskGroup,
    ) -> Result<Self, StoreError> {
        if config.dispatch_worker_count == 0
            || config.max_buffered_bytes == 0
            || config.group_commit_count == 0
            || config.group_commit_size == 0
            || config.consume_queue_segment_size < CONSUME_QUEUE_UNIT_SIZE as u64
            || config.commit_log_segment_size == 0
            || config.retry_backoff_initial.is_zero()
            || config.retry_backoff_max < config.retry_backoff_initial
        {
            return Err(crate::error::request_invalid(StoreOperation::Start));
        }
        let signals = Arc::new(QueueWatermarks::new(
            filter,
            config.dispatch_worker_count,
            metrics.clone(),
        ));
        files.bind_dispatch(&source, &signals);
        let stop = group.cancellation_token().child_token();
        let context = Arc::new(Context {
            source,
            config,
            files,
            signals,
            used: Arc::default(),
            repairs: AtomicU64::default(),
            metrics,
            role: role::Role::new(&stop),
            stop,
        });
        Ok(Self {
            context,
            owner: TaskOperationOwner::new(group, TaskKind::Service),
            started: AtomicBool::new(false),
        })
    }

    pub fn watermarks(&self) -> &QueueWatermarks {
        &self.context.signals
    }

    /// Return the queue ends that are already on disk, including recorded gaps,
    /// without a checkpoint. New queues are registered for the next periodic
    /// checkpoint and stay absent until it completes.
    pub fn durable_queues(&self) -> Vec<crate::TopicQueueMetadata> {
        if self.is_master() {
            self.context.register_pending();
        }
        self.context.files.metadata_store.durable_queues()
    }

    /// Force a checkpoint and return a lower bound on its queue ends,
    /// including recorded gaps. Snapshot before flushing so concurrent
    /// appends cannot exceed the generation that reached storage.
    pub async fn checkpointed_queues(&self) -> Result<Vec<crate::TopicQueueMetadata>, StoreError> {
        use crate::TieredMetadataStore;

        if self.is_master() {
            self.context.register_pending();
        }
        let metadata = &self.context.files.metadata_store;
        let mut queues = metadata.list_queues().await?;
        for queue in &mut queues {
            let (_, gap_end) = metadata.queue_gap_summary(&queue.topic, queue.queue_id);
            queue.max_offset = queue.max_offset.max(gap_end);
        }
        if self.is_master() {
            metadata.flush().await?;
        }
        Ok(queues)
    }

    pub fn buffered_bytes(&self) -> usize {
        self.context.used.load(Ordering::Acquire)
    }

    pub fn shutdown_report(&self) -> PullShutdownReport {
        PullShutdownReport {
            deferred: self.context.role.deferred.load(Ordering::Acquire),
        }
    }

    pub fn start(&self) -> Result<(), StoreError> {
        if self.started.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let group = self.owner.task_group();
        if let Err(err) = group.spawn_draining_operation(
            self.owner.operation(),
            "tiered-role-supervisor",
            role::supervise(self.context.clone(), group.clone()),
        ) {
            self.context.stop.cancel();
            self.owner.cancel();
            return Err(crate::error::runtime_error(StoreOperation::Start, err));
        }
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<PullShutdownReport, StoreError> {
        if self.started.swap(false, Ordering::AcqRel) && self.is_master() {
            self.context.register_pending();
        }
        self.context.stop.cancel();
        let joined = self
            .owner
            .operation()
            // The inner deadline bounds data I/O. Allow the supervisor to
            // confirm aborted workers before returning to the parent.
            .wait(
                self.owner.task_group(),
                self.context.config.shutdown_drain_timeout + std::time::Duration::from_secs(1),
            )
            .await
            .map_err(|error| crate::error::runtime_error(StoreOperation::Shutdown, error))?;
        if !joined {
            self.context.role.deferred.store(true, Ordering::Release);
        }
        if self.is_master() {
            self.context.files.metadata_store.flush().await?;
        }
        Ok(self.shutdown_report())
    }
}
