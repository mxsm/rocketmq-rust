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

#![allow(unused_variables)]

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Weak;
use std::time::Instant;

use crate::append::AppendMessage;
use crate::config::store_runtime_config::StoreRuntimeConfig;
use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use cheetah_string::CheetahString;
use dashmap::DashMap;
use futures_util::future::join_all;
use parking_lot::Mutex;
use parking_lot::RwLock;
use rayon::prelude::*;
use rocketmq_model::common::attribute::cq_type::CQType;
use rocketmq_model::common::boundary_type::BoundaryType;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::utils::queue_type_utils::QueueTypeUtils;
use rocketmq_store_local::consume_queue::root::clamp_consume_queue_offset;
use rocketmq_store_local::consume_queue::root::find_or_create_consume_queue as drive_find_or_create_consume_queue;
use rocketmq_store_local::consume_queue::root::ConsumeQueueStoreRoot;
use rocketmq_store_local::mapped_file::ManagedLifecycleRuntime;
use rocketmq_store_local::mapped_file::ManagedMappedFileQueueGeneration;
use tokio::sync::Semaphore;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::base::allocate_mapped_file_service::AllocateMappedFileService;
use crate::base::dispatch_request::DispatchRequest;
use crate::base::store_checkpoint::StoreCheckpoint;
use crate::config::message_store_config::MessageStoreConfig;
use crate::log_file::commit_log::check_message_and_return_size;
use crate::log_file::commit_log::CommitLogReadHandle;
use crate::log_file::mapped_file::default_mapped_file_impl::DefaultMappedFile;
use crate::queue::batch_consume_queue::BatchConsumeQueue;
use crate::queue::consume_queue::ConsumeQueueTrait;
use crate::queue::consume_queue_store::ConsumeQueueStoreTrait;
use crate::queue::multi_dispatch_utils::check_multi_dispatch_queue;
use crate::queue::queue_offset_operator::topic_queue_key;
use crate::queue::queue_offset_operator::QueueOffsetHandle;
use crate::queue::queue_offset_operator::QueueOffsetOperator;
use crate::queue::queue_offset_operator::QueueOffsetTable;
use crate::queue::repeated_build_log::RepeatedBuildLog;
use crate::queue::single_consume_queue::ConsumeQueue;
use crate::queue::single_consume_queue::CQ_STORE_UNIT_SIZE;
use crate::queue::ArcConsumeQueue;
use crate::queue::ConsumeQueueTable;
use crate::queue::CqUnit;
use crate::store::running_flags::RunningFlags;
use crate::store_path_config_helper::get_store_path_batch_consume_queue;
use crate::store_path_config_helper::get_store_path_consume_queue;

#[derive(Clone)]
pub struct ConsumeQueueStore {
    inner: ConsumeQueueStoreRoot<Arc<Inner>>,
}

struct ConsumeQueueRecoveryResult {
    topic: CheetahString,
    queue_id: i32,
    cq_type: CQType,
    elapsed_ms: u128,
    mapped_file_count_before: usize,
    mapped_file_count_after: usize,
    min_logic_offset_before: i64,
    min_logic_offset_after: i64,
    max_logic_offset_before: i64,
    max_logic_offset_after: i64,
    max_physic_offset_before: i64,
    max_physic_offset_after: i64,
    success: bool,
    error: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConsumeQueueRecoveryFailure {
    pub topic: CheetahString,
    pub queue_id: i32,
    pub cq_type: CQType,
    pub error: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ConsumeQueueRecoverySummary {
    pub queue_count: usize,
    pub success_count: usize,
    pub failure_count: usize,
    pub total_elapsed_ms: u128,
    pub failures: Vec<ConsumeQueueRecoveryFailure>,
}

impl ConsumeQueueRecoverySummary {
    fn from_results(queue_count: usize, total_elapsed_ms: u128, results: &[ConsumeQueueRecoveryResult]) -> Self {
        let failures = results
            .iter()
            .filter(|result| !result.success)
            .map(|result| ConsumeQueueRecoveryFailure {
                topic: result.topic.clone(),
                queue_id: result.queue_id,
                cq_type: result.cq_type,
                error: result.error.clone().unwrap_or_else(|| "unknown".to_string()),
            })
            .collect::<Vec<_>>();
        Self {
            queue_count,
            success_count: results.len().saturating_sub(failures.len()),
            failure_count: failures.len(),
            total_elapsed_ms,
            failures,
        }
    }

    pub fn success(queue_count: usize, total_elapsed_ms: u128) -> Self {
        Self {
            queue_count,
            success_count: queue_count,
            failure_count: 0,
            total_elapsed_ms,
            failures: Vec::new(),
        }
    }

    pub fn is_success(&self) -> bool {
        self.failure_count == 0
    }

    pub fn failure_description(&self) -> String {
        if self.failures.is_empty() {
            return "none".to_string();
        }
        self.failures
            .iter()
            .map(|failure| {
                format!(
                    "{}:{}:{:?}:{}",
                    failure.topic, failure.queue_id, failure.cq_type, failure.error
                )
            })
            .collect::<Vec<_>>()
            .join("; ")
    }
}

struct Inner {
    pub(crate) runtime_scope: crate::runtime::StoreRuntimeScope,
    pub(crate) context: RwLock<Option<ConsumeQueueStoreContext>>,
    pub(crate) message_store_config: Arc<MessageStoreConfig>,
    pub(crate) broker_config: Arc<StoreRuntimeConfig>,
    pub(crate) queue_offset_operator: QueueOffsetOperator,
    pub(crate) consume_queue_table: Arc<ConsumeQueueTable>,
    /// Read view of `consume_queue_table` for lookups on the send, dispatch and pull paths.
    ///
    /// Every write to the table republishes the changed topic here while still holding the table
    /// lock, so after each write the index holds the same queues. Lookups then take one map shard
    /// lock instead of the table's global mutex, and topics on different shards do not contend.
    /// Each topic's queues are copied on write, which keeps an update proportional to that topic's
    /// queue count even with many LMQ topics.
    queue_index: DashMap<CheetahString, Arc<HashMap<i32, ArcConsumeQueue>>>,
    managed_lifecycle_runtime: RwLock<Option<ManagedLifecycleRuntime>>,
    /// Serializes queue admission with destructive work for the same topic. Entries are never
    /// removed, so a topic keeps one fence for the store's lifetime.
    topic_lifecycle_locks: DashMap<CheetahString, Arc<RwLock<()>>>,
    /// Held while a batch write has several queues locked. Two batches may name the same queues in
    /// different orders, which could otherwise leave each waiting for the other.
    batch_write: Mutex<()>,
}

impl Inner {
    /// Republishes `topic` in [`Self::queue_index`] from the locked table.
    ///
    /// Callers hold the `consume_queue_table` lock, which serializes publications.
    fn publish_topic_index(
        &self,
        table: &HashMap<CheetahString, HashMap<i32, ArcConsumeQueue>>,
        topic: &CheetahString,
    ) {
        match table.get(topic) {
            Some(queues) if !queues.is_empty() => {
                self.queue_index.insert(topic.clone(), Arc::new(queues.clone()));
            }
            _ => {
                self.queue_index.remove(topic);
            }
        }
    }

    #[inline]
    fn find_indexed_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        self.queue_index.get(topic)?.get(&queue_id).cloned()
    }
}

#[derive(Clone)]
pub(crate) struct ConsumeQueueStoreContext {
    message_store_config: Arc<MessageStoreConfig>,
    topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
    commit_log: CommitLogReadHandle,
    running_flags: Arc<RunningFlags>,
    store_checkpoint: Arc<StoreCheckpoint>,
    allocate_mapped_file_service: AllocateMappedFileService,
    repeated_builds: Arc<RepeatedBuildLog>,
}

impl ConsumeQueueStoreContext {
    pub(crate) fn new(
        message_store_config: Arc<MessageStoreConfig>,
        topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
        commit_log: CommitLogReadHandle,
        running_flags: Arc<RunningFlags>,
        store_checkpoint: Arc<StoreCheckpoint>,
        allocate_mapped_file_service: AllocateMappedFileService,
    ) -> Self {
        Self {
            message_store_config,
            topic_config_table,
            commit_log,
            running_flags,
            store_checkpoint,
            allocate_mapped_file_service,
            repeated_builds: Arc::default(),
        }
    }

    pub(crate) fn repeated_builds(&self) -> &RepeatedBuildLog {
        &self.repeated_builds
    }

    pub(crate) fn message_store_config(&self) -> &MessageStoreConfig {
        self.message_store_config.as_ref()
    }

    pub(crate) fn get_topic_config(&self, topic: &CheetahString) -> Option<Arc<TopicConfig>> {
        self.topic_config_table.get(topic).as_deref().cloned()
    }

    pub(crate) fn commit_log(&self) -> &CommitLogReadHandle {
        &self.commit_log
    }

    pub(crate) fn running_flags(&self) -> &RunningFlags {
        self.running_flags.as_ref()
    }

    pub(crate) fn store_checkpoint(&self) -> &StoreCheckpoint {
        self.store_checkpoint.as_ref()
    }

    pub(crate) fn allocate_mapped_file_service(&self) -> AllocateMappedFileService {
        self.allocate_mapped_file_service.clone()
    }
}

#[derive(Clone)]
pub(crate) struct ConsumeQueueLookupHandle {
    inner: Weak<Inner>,
}

impl ConsumeQueueLookupHandle {
    pub(crate) fn find_or_create_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        let inner = self.inner.upgrade()?;
        let store = ConsumeQueueStore {
            inner: ConsumeQueueStoreRoot::new(inner),
        };
        Some(ConsumeQueueStoreTrait::find_or_create_consume_queue(
            &store, topic, queue_id,
        ))
    }

    pub(crate) fn put_message_position_info_wrapper(&self, request: &DispatchRequest) -> bool {
        let Some(inner) = self.inner.upgrade() else {
            return false;
        };
        let store = ConsumeQueueStore {
            inner: ConsumeQueueStoreRoot::new(inner),
        };
        ConsumeQueueStoreTrait::put_message_position_info_wrapper(&store, request);
        true
    }
}

impl Inner {
    fn put_message_position_info_wrapper(&self, consume_queue: &mut dyn ConsumeQueueTrait, request: &DispatchRequest) {
        consume_queue.put_message_position_info_wrapper(request)
    }
}

impl ConsumeQueueStore {
    pub(crate) fn bind_managed_lifecycle_runtime(&self, runtime: ManagedLifecycleRuntime) -> bool {
        let mut installed = self.inner.managed_lifecycle_runtime.write();
        if installed.is_some() {
            return false;
        }
        *installed = Some(runtime);
        true
    }

    pub(crate) fn accepts_reconciled_queue_type(&self, topic: &str, cq_type: CQType) -> bool {
        self.queue_type_should_be(&CheetahString::from_string(topic.to_owned()), cq_type)
    }

    pub(crate) fn install_reconciled_simple_queue(
        &self,
        topic: &str,
        queue_id: i32,
        queue: ManagedMappedFileQueueGeneration<DefaultMappedFile>,
        extension: Option<ManagedMappedFileQueueGeneration<DefaultMappedFile>>,
        runtime: ManagedLifecycleRuntime,
    ) -> bool {
        let topic = CheetahString::from_string(topic.to_owned());
        if !self.queue_type_should_be(&topic, CQType::SimpleCQ)
            || self
                .inner
                .consume_queue_table
                .lock()
                .get(&topic)
                .is_some_and(|queues| queues.contains_key(&queue_id))
        {
            return false;
        }
        let Some(context) = self.inner.context.read().clone() else {
            return false;
        };
        let consume_queue = ConsumeQueue::new(
            topic.clone(),
            queue_id,
            get_store_path_consume_queue(self.inner.message_store_config.store_path_root_dir.as_str()).into(),
            self.inner.message_store_config.get_mapped_file_size_consume_queue(),
            context,
            self.lookup_handle(),
        );
        if !consume_queue.install_reconciled_generations(queue, extension, runtime) {
            return false;
        }
        self.put_consume_queue(topic, queue_id, ArcConsumeQueue::new(Box::new(consume_queue)));
        true
    }

    pub(crate) fn install_reconciled_batch_queue(
        &self,
        topic: &str,
        queue_id: i32,
        generation: ManagedMappedFileQueueGeneration<DefaultMappedFile>,
        runtime: ManagedLifecycleRuntime,
    ) -> bool {
        let topic = CheetahString::from_string(topic.to_owned());
        if !self.queue_type_should_be(&topic, CQType::BatchCQ)
            || self
                .inner
                .consume_queue_table
                .lock()
                .get(&topic)
                .is_some_and(|queues| queues.contains_key(&queue_id))
        {
            return false;
        }
        let consume_queue = BatchConsumeQueue::new(
            topic.clone(),
            queue_id,
            get_store_path_batch_consume_queue(self.inner.message_store_config.store_path_root_dir.as_str()).into(),
            self.inner.message_store_config.mapper_file_size_batch_consume_queue,
            None,
            Arc::clone(&self.inner.message_store_config),
        );
        if !consume_queue.install_reconciled_generation(generation, runtime) {
            return false;
        }
        self.put_consume_queue(topic, queue_id, ArcConsumeQueue::new(Box::new(consume_queue)));
        true
    }

    fn topic_lifecycle_lock(&self, topic: &CheetahString) -> Arc<RwLock<()>> {
        if let Some(lock) = self.inner.topic_lifecycle_locks.get(topic) {
            return Arc::clone(lock.value());
        }
        Arc::clone(
            self.inner
                .topic_lifecycle_locks
                .entry(topic.clone())
                .or_insert_with(|| Arc::new(RwLock::new(())))
                .value(),
        )
    }

    fn find_or_create_consume_queue_unfenced(&self, topic: &CheetahString, queue_id: i32) -> ArcConsumeQueue {
        drive_find_or_create_consume_queue(
            || self.inner.find_indexed_queue(topic, queue_id),
            || {
                let managed_runtime = self.inner.managed_lifecycle_runtime.read().clone();
                let context = self
                    .inner
                    .context
                    .read()
                    .clone()
                    .expect("consume queue context must be set before creating consume queues");
                let topic_config = context.get_topic_config(topic);
                let cq_type = QueueTypeUtils::get_cq_type_arc_mut(topic_config.as_ref());
                match cq_type {
                    CQType::SimpleCQ | CQType::RocksDBCQ => {
                        let store_path = CheetahString::from_string(get_store_path_consume_queue(
                            self.inner.message_store_config.store_path_root_dir.as_str(),
                        ));
                        let consume_queue = match managed_runtime.as_ref() {
                            Some(runtime) => ConsumeQueue::new_managed(
                                topic.clone(),
                                queue_id,
                                store_path,
                                self.inner.message_store_config.get_mapped_file_size_consume_queue(),
                                context,
                                self.lookup_handle(),
                                runtime.clone(),
                            ),
                            None => ConsumeQueue::new(
                                topic.clone(),
                                queue_id,
                                store_path,
                                self.inner.message_store_config.get_mapped_file_size_consume_queue(),
                                context,
                                self.lookup_handle(),
                            ),
                        };
                        ArcConsumeQueue::new(Box::new(consume_queue))
                    }
                    CQType::BatchCQ => {
                        let store_path = CheetahString::from_string(get_store_path_batch_consume_queue(
                            self.inner.message_store_config.store_path_root_dir.as_str(),
                        ));
                        let consume_queue = match managed_runtime.as_ref() {
                            Some(runtime) => BatchConsumeQueue::new_managed(
                                topic.clone(),
                                queue_id,
                                store_path,
                                self.inner.message_store_config.mapper_file_size_batch_consume_queue,
                                None,
                                self.inner.message_store_config.clone(),
                                context.allocate_mapped_file_service(),
                                runtime.clone(),
                            ),
                            None => BatchConsumeQueue::new(
                                topic.clone(),
                                queue_id,
                                store_path,
                                self.inner.message_store_config.mapper_file_size_batch_consume_queue,
                                None,
                                self.inner.message_store_config.clone(),
                            ),
                        };
                        ArcConsumeQueue::new(Box::new(consume_queue))
                    }
                }
            },
            |new_queue| {
                let mut table = self.inner.consume_queue_table.lock();
                let queue = table
                    .entry(topic.clone())
                    .or_default()
                    .entry(queue_id)
                    .or_insert(new_queue)
                    .clone();
                self.inner.publish_topic_index(&table, topic);
                queue
            },
        )
    }

    fn with_topic_queue_for_append<R>(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        operation: impl FnOnce(&mut dyn ConsumeQueueTrait) -> R,
    ) -> R {
        let lifecycle = self.topic_lifecycle_lock(topic);
        let _active = lifecycle.read();
        let consume_queue = self.find_or_create_consume_queue_unfenced(topic, queue_id);
        let mut consume_queue = consume_queue.write();
        operation(consume_queue.as_mut())
    }

    /// Writes the positions of a dispatch batch in order, and resolves and locks each of its queues
    /// only once.
    ///
    /// The order holds across queues as well. After a crash, Reput resumes at the highest CommitLog
    /// offset that any consume queue holds, so no position may be written before one with a lower
    /// offset. The write locks are therefore held together instead of writing queue by queue.
    pub(crate) fn put_message_positions(&self, requests: &[&DispatchRequest]) {
        // A multi-dispatch message also writes other queues, which this batch may hold locked.
        let config = self.inner.message_store_config.as_ref();
        if requests.len() < 2
            || requests
                .iter()
                .any(|request| check_multi_dispatch_queue(config, request))
        {
            for request in requests {
                ConsumeQueueStoreTrait::put_message_position_info_wrapper(self, request);
            }
            return;
        }

        let mut topics: Vec<&CheetahString> = Vec::new();
        let mut queues: Vec<(&CheetahString, i32)> = Vec::new();
        let queue_of_request: Vec<usize> = requests
            .iter()
            .map(|request| {
                let queue = (&request.topic, request.queue_id);
                queues
                    .iter()
                    .position(|(topic, queue_id)| *queue_id == queue.1 && *topic == queue.0)
                    .unwrap_or_else(|| {
                        if !topics.contains(&queue.0) {
                            topics.push(queue.0);
                        }
                        queues.push(queue);
                        queues.len() - 1
                    })
            })
            .collect();

        let _batch_write = self.inner.batch_write.lock();
        // Each fence and queue lock is taken once: a second read of the same fence would deadlock
        // behind a waiting topic deletion. A deletion holds one topic's fence at a time and never
        // waits for another topic, so holding several here cannot form a cycle.
        let fences: Vec<_> = topics.iter().map(|topic| self.topic_lifecycle_lock(topic)).collect();
        let _active: Vec<_> = fences.iter().map(|fence| fence.read()).collect();
        // Every queue is resolved before any is locked, because creating one locks the queue table.
        let queues: Vec<_> = queues
            .iter()
            .map(|(topic, queue_id)| self.find_or_create_consume_queue_unfenced(topic, *queue_id))
            .collect();
        let mut queues: Vec<_> = queues.iter().map(ArcConsumeQueue::write).collect();
        for (request, queue) in requests.iter().zip(queue_of_request) {
            queues[queue].put_message_position_info_wrapper(request);
        }
    }

    /// Runs topic retirement while excluding queue lookup-and-publication for that topic.
    pub(crate) fn with_topic_closing<R>(&mut self, topic: &CheetahString, operation: impl FnOnce(&mut Self) -> R) -> R {
        let lifecycle = self.topic_lifecycle_lock(topic);
        let _closing = lifecycle.write();
        operation(self)
    }

    /// Untracks one successfully destroyed queue without removing a replacement generation.
    pub(crate) fn remove_destroyed_topic_queue(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        expected: &ArcConsumeQueue,
    ) -> bool {
        let mut table = self.inner.consume_queue_table.lock();
        let Some(queues) = table.get_mut(topic) else {
            return true;
        };
        match queues.get(&queue_id) {
            Some(current) if current.ptr_eq(expected) => {
                queues.remove(&queue_id);
                self.inner.publish_topic_index(&table, topic);
                true
            }
            None => true,
            Some(_) => false,
        }
    }

    /// Removes the topic entry only after every queue identity has been retired.
    pub(crate) fn remove_topic_if_empty(&self, topic: &CheetahString) -> bool {
        let mut table = self.inner.consume_queue_table.lock();
        let empty = table.get(topic).is_none_or(HashMap::is_empty);
        if empty {
            table.remove(topic);
            self.inner.publish_topic_index(&table, topic);
        }
        empty
    }

    /// Retires one topic snapshot, immediately untracking each successful queue.
    ///
    /// The caller must hold this topic's closing fence for the complete operation.
    pub(crate) fn retire_topic_queue_snapshot(
        &mut self,
        topic: &CheetahString,
        queues: &HashMap<i32, ArcConsumeQueue>,
    ) -> Vec<i32> {
        let mut failures = Vec::new();
        for (queue_id, queue) in queues {
            if queue.write().destroy_with_outcome() && self.remove_destroyed_topic_queue(topic, *queue_id, queue) {
                self.remove_topic_queue_table(topic, *queue_id);
            } else {
                failures.push(*queue_id);
            }
        }
        failures
    }

    pub(crate) fn advance_topic_queue_offset(&self, topic: &str, queue_id: i32, next_offset: i64) {
        self.inner
            .queue_offset_operator
            .advance_queue_offset(topic_queue_key(topic, queue_id), next_offset);
    }

    pub(crate) fn replace_topic_queue_table(&self, topic_queue_table: HashMap<CheetahString, i64>) {
        self.inner
            .queue_offset_operator
            .set_topic_queue_table(topic_queue_table.clone());
        self.inner
            .queue_offset_operator
            .set_lmq_topic_queue_table(topic_queue_table);
    }

    fn snapshot_consume_queues(&self) -> Vec<ArcConsumeQueue> {
        self.inner
            .consume_queue_table
            .lock()
            .values()
            .flat_map(|queues| queues.values().cloned())
            .collect()
    }

    pub(crate) fn lookup_handle(&self) -> ConsumeQueueLookupHandle {
        ConsumeQueueLookupHandle {
            inner: Arc::downgrade(self.inner.adapter()),
        }
    }

    /// Resolves the offset slot that appends to `topic`/`queue_id` draw from, creating the consume
    /// queue as the first append to it would.
    ///
    /// Later appends take the queue from a cache, which costs one lookup by topic. The first one
    /// fills the cache under the topic's lifecycle fence, so an entry always has a consume queue,
    /// and removing that queue retires the entry's slot before the removal returns.
    pub(crate) fn resolve_queue_offset(&self, topic: &CheetahString, queue_id: i32) -> QueueOffsetHandle {
        let operator = &self.inner.queue_offset_operator;
        if let Some(handle) = operator.cached_queue_offset_handle(topic, queue_id) {
            return handle;
        }
        let lifecycle = self.topic_lifecycle_lock(topic);
        let _active = lifecycle.read();
        let consume_queue = self.find_or_create_consume_queue_unfenced(topic, queue_id);
        let table = QueueOffsetTable::of(consume_queue.read().get_cq_type());
        operator.queue_offset_handle_for_queue(table, topic, queue_id)
    }

    /// Assigns `msg` the next offset of the queue that `handle` was resolved for.
    #[inline]
    pub(crate) fn assign_resolved_queue_offset(&self, handle: &mut QueueOffsetHandle, msg: &mut AppendMessage) {
        msg.set_queue_offset(handle.live_slot(&self.inner.queue_offset_operator).next_offset());
    }

    /// Moves the queue that `handle` was resolved for past `message_num` appended messages.
    #[inline]
    pub(crate) fn increase_resolved_queue_offset(&self, handle: &mut QueueOffsetHandle, message_num: i16) {
        handle
            .live_slot(&self.inner.queue_offset_operator)
            .advance(i64::from(message_num));
    }

    async fn recover_one_consume_queue(
        runtime_scope: crate::runtime::StoreRuntimeScope,
        consume_queue: ArcConsumeQueue,
    ) -> ConsumeQueueRecoveryResult {
        let (topic, queue_id, cq_type) = {
            let consume_queue = consume_queue.read();
            (
                consume_queue.get_topic().clone(),
                consume_queue.get_queue_id(),
                consume_queue.get_cq_type(),
            )
        };
        match crate::runtime::spawn_io(&runtime_scope, "local-file-cq-recover", move || {
            Self::recover_one_consume_queue_blocking(consume_queue)
        })
        .await
        {
            Ok(result) => result,
            Err(error) => ConsumeQueueRecoveryResult {
                topic,
                queue_id,
                cq_type,
                elapsed_ms: 0,
                mapped_file_count_before: 0,
                mapped_file_count_after: 0,
                min_logic_offset_before: 0,
                min_logic_offset_after: 0,
                max_logic_offset_before: 0,
                max_logic_offset_after: 0,
                max_physic_offset_before: 0,
                max_physic_offset_after: 0,
                success: false,
                error: Some(error.to_string()),
            },
        }
    }

    fn recover_one_consume_queue_blocking(consume_queue: ArcConsumeQueue) -> ConsumeQueueRecoveryResult {
        let mut consume_queue = consume_queue.write();
        let topic = consume_queue.get_topic().clone();
        let queue_id = consume_queue.get_queue_id();
        let cq_type = consume_queue.get_cq_type();
        let mapped_file_count_before = consume_queue.get_mapped_file_count();
        let min_logic_offset_before = consume_queue.get_min_logic_offset();
        let max_logic_offset_before = consume_queue.get_max_offset_in_queue();
        let max_physic_offset_before = consume_queue.get_max_physic_offset();

        let started = Instant::now();
        let recover_result =
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| consume_queue.recover_with_outcome()));
        let elapsed_ms = started.elapsed().as_millis();

        let mapped_file_count_after = consume_queue.get_mapped_file_count();
        let min_logic_offset_after = consume_queue.get_min_logic_offset();
        let max_logic_offset_after = consume_queue.get_max_offset_in_queue();
        let max_physic_offset_after = consume_queue.get_max_physic_offset();
        let (success, error) = match recover_result {
            Ok(true) => (true, None),
            Ok(false) => (
                false,
                Some("consume-queue recovery retained a pending cleanup identity".to_string()),
            ),
            Err(payload) => (false, Some(Self::panic_payload_to_string(payload))),
        };

        ConsumeQueueRecoveryResult {
            topic,
            queue_id,
            cq_type,
            elapsed_ms,
            mapped_file_count_before,
            mapped_file_count_after,
            min_logic_offset_before,
            min_logic_offset_after,
            max_logic_offset_before,
            max_logic_offset_after,
            max_physic_offset_before,
            max_physic_offset_after,
            success,
            error,
        }
    }

    fn panic_payload_to_string(payload: Box<dyn Any + Send>) -> String {
        if let Some(message) = payload.downcast_ref::<&str>() {
            (*message).to_string()
        } else if let Some(message) = payload.downcast_ref::<String>() {
            message.clone()
        } else {
            "panic while recovering consume queue".to_string()
        }
    }

    pub(crate) async fn recover_result_with_parallelism(
        &self,
        parallelism: usize,
    ) -> Result<(), crate::store_error::StoreError> {
        use crate::store_error::{StoreComponent, StoreError, StoreOperation};
        use futures_util::StreamExt;
        let runtime = self.inner.runtime_scope.clone();
        let results = futures_util::stream::iter(self.snapshot_consume_queues())
            .map(|queue| {
                let runtime = runtime.clone();
                async move {
                    let complete = crate::runtime::spawn_io(&runtime, "local-file-cq-recover-result", move || {
                        queue.write().recover_with_outcome()
                    })
                    .await
                    .map_err(|source| {
                        StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, StoreOperation::Load)
                            .in_component(StoreComponent::Store)
                            .with_detail("consume queue recovery executor failed")
                            .with_source(source)
                    })?;
                    if complete {
                        Ok(())
                    } else {
                        Err(
                            StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, StoreOperation::Load)
                                .in_component(StoreComponent::Store)
                                .with_detail(
                                    "consume queue cleanup remains pending; legacy helper supplied no underlying cause",
                                ),
                        )
                    }
                }
            })
            .buffer_unordered(parallelism.max(1))
            .collect::<Vec<_>>()
            .await;
        // Await every owned worker before returning the first failure to the next phase.
        results.into_iter().collect()
    }

    pub async fn recover_concurrently_with_summary(&self, parallelism: usize) -> ConsumeQueueRecoverySummary {
        let total_started = Instant::now();
        let queues = self.snapshot_consume_queues();
        if queues.is_empty() {
            info!("recover local file consume queue concurrently skipped, no consume queues loaded");
            return ConsumeQueueRecoverySummary::success(0, total_started.elapsed().as_millis());
        }

        let queue_count = queues.len();
        let parallelism = parallelism.max(1).min(queue_count);
        info!(
            "recover local file consume queue concurrently start, queues={}, parallelism={}",
            queue_count, parallelism
        );
        let semaphore = Arc::new(Semaphore::new(parallelism));
        let futures = queues.into_iter().map(|consume_queue| {
            let semaphore = semaphore.clone();
            let runtime_scope = self.inner.runtime_scope.clone();
            async move {
                let (topic, queue_id, cq_type) = {
                    let consume_queue = consume_queue.read();
                    (
                        consume_queue.get_topic().clone(),
                        consume_queue.get_queue_id(),
                        consume_queue.get_cq_type(),
                    )
                };
                match semaphore.acquire_owned().await {
                    Ok(_permit) => Self::recover_one_consume_queue(runtime_scope, consume_queue).await,
                    Err(error) => ConsumeQueueRecoveryResult {
                        topic,
                        queue_id,
                        cq_type,
                        elapsed_ms: 0,
                        mapped_file_count_before: 0,
                        mapped_file_count_after: 0,
                        min_logic_offset_before: 0,
                        min_logic_offset_after: 0,
                        max_logic_offset_before: 0,
                        max_logic_offset_after: 0,
                        max_physic_offset_before: 0,
                        max_physic_offset_after: 0,
                        success: false,
                        error: Some(format!("failed to acquire recovery permit: {error}")),
                    },
                }
            }
        });

        let results = join_all(futures).await;
        Self::log_recovery_results(&results);
        let summary =
            ConsumeQueueRecoverySummary::from_results(queue_count, total_started.elapsed().as_millis(), &results);
        if summary.is_success() {
            info!(
                "recover local file consume queue concurrently summary OK, queues={}, success={}, cost={}ms",
                summary.queue_count, summary.success_count, summary.total_elapsed_ms
            );
        } else {
            error!(
                "recover local file consume queue concurrently summary failed, queues={}, success={}, failed={}, \
                 cost={}ms, failures={}",
                summary.queue_count,
                summary.success_count,
                summary.failure_count,
                summary.total_elapsed_ms,
                summary.failure_description()
            );
        }
        summary
    }

    fn log_recovery_results(results: &[ConsumeQueueRecoveryResult]) {
        for result in results {
            if result.success {
                info!(
                    "recover local file consume queue concurrently OK, topic={}, queueId={}, cqType={:?}, cost={}ms, \
                     mappedFiles={} -> {}, minLogicOffset={} -> {}, maxLogicOffset={} -> {}, maxPhysicOffset={} -> {}",
                    result.topic,
                    result.queue_id,
                    result.cq_type,
                    result.elapsed_ms,
                    result.mapped_file_count_before,
                    result.mapped_file_count_after,
                    result.min_logic_offset_before,
                    result.min_logic_offset_after,
                    result.max_logic_offset_before,
                    result.max_logic_offset_after,
                    result.max_physic_offset_before,
                    result.max_physic_offset_after
                );
            } else {
                error!(
                    "recover local file consume queue concurrently failed, topic={}, queueId={}, cqType={:?}, \
                     cost={}ms, mappedFiles={} -> {}, minLogicOffset={} -> {}, maxLogicOffset={} -> {}, \
                     maxPhysicOffset={} -> {}, error={}",
                    result.topic,
                    result.queue_id,
                    result.cq_type,
                    result.elapsed_ms,
                    result.mapped_file_count_before,
                    result.mapped_file_count_after,
                    result.min_logic_offset_before,
                    result.min_logic_offset_after,
                    result.max_logic_offset_before,
                    result.max_logic_offset_after,
                    result.max_physic_offset_before,
                    result.max_physic_offset_after,
                    result.error.as_deref().unwrap_or("unknown")
                );
            }
        }
    }

    pub fn clean_expired_sync(&self, min_commit_log_offset: i64) {
        self.clean_expired_sync_after_candidates(min_commit_log_offset, || {});
    }

    fn clean_expired_sync_after_candidates(&self, min_commit_log_offset: i64, after_candidates: impl FnOnce()) {
        // Collect candidates without dropping their active-table retry identity.
        let mut queues_to_destroy = Vec::new();

        {
            let consume_queue_table = self.inner.consume_queue_table.lock();
            let topics: Vec<CheetahString> = consume_queue_table.keys().cloned().collect();

            for topic in topics {
                // Skip system topics
                if TopicValidator::is_system_topic(&topic) {
                    continue;
                }

                if let Some(queue_table) = consume_queue_table.get(&topic) {
                    let queue_ids: Vec<i32> = queue_table.keys().cloned().collect();

                    for queue_id in queue_ids {
                        if let Some(consume_queue_handle) = queue_table.get(&queue_id) {
                            let consume_queue = consume_queue_handle.read();
                            let max_cl_offset_in_queue = consume_queue.get_max_physic_offset();
                            let message_total_in_queue = consume_queue.get_message_total_in_queue();
                            let queue_trimmed_to_empty =
                                message_total_in_queue <= 0 && consume_queue.get_min_offset_in_queue() > 0;

                            if max_cl_offset_in_queue == -1 {
                                tracing::warn!(
                                    "maybe ConsumeQueue was created just now. topic={} queueId={} maxPhysicOffset={} \
                                     minLogicOffset={}.",
                                    consume_queue.get_topic(),
                                    consume_queue.get_queue_id(),
                                    consume_queue.get_max_physic_offset(),
                                    consume_queue.get_min_logic_offset()
                                );
                            } else if max_cl_offset_in_queue < min_commit_log_offset || queue_trimmed_to_empty {
                                tracing::info!(
                                    "cleanExpiredConsumerQueue: {} {} consumer queue eligible for destruction, minCommitLogOffset: \
                                     {} maxCLOffsetInConsumeQueue: {} messageTotalInQueue: {} minOffsetInQueue: {}",
                                    topic,
                                    queue_id,
                                    min_commit_log_offset,
                                    max_cl_offset_in_queue,
                                    message_total_in_queue,
                                    consume_queue.get_min_offset_in_queue()
                                );

                                queues_to_destroy.push((topic.clone(), queue_id, consume_queue_handle.clone()));
                            }
                        }
                    }
                }
            }
        }

        after_candidates();

        // The topic closing fence waits for active appends before eligibility is rechecked.
        for (topic, queue_id, consume_queue) in queues_to_destroy {
            let lifecycle = self.topic_lifecycle_lock(&topic);
            let _closing = lifecycle.write();
            let still_tracked = self
                .inner
                .consume_queue_table
                .lock()
                .get(&topic)
                .and_then(|queues| queues.get(&queue_id))
                .is_some_and(|current| current.ptr_eq(&consume_queue));
            if !still_tracked {
                continue;
            }

            let mut consume_queue_guard = consume_queue.write();
            let max_cl_offset_in_queue = consume_queue_guard.get_max_physic_offset();
            let message_total_in_queue = consume_queue_guard.get_message_total_in_queue();
            let queue_trimmed_to_empty =
                message_total_in_queue <= 0 && consume_queue_guard.get_min_offset_in_queue() > 0;
            if max_cl_offset_in_queue == -1
                || (max_cl_offset_in_queue >= min_commit_log_offset && !queue_trimmed_to_empty)
            {
                tracing::info!(
                    "cleanExpiredConsumerQueue: {} {} eligibility changed before closing; skipping destruction",
                    topic,
                    queue_id
                );
                continue;
            }
            if !consume_queue_guard.destroy_with_outcome() {
                tracing::warn!(
                    "cleanExpiredConsumerQueue: {} {} cleanup deferred; retaining queue identity for retry",
                    topic,
                    queue_id
                );
                continue;
            }
            drop(consume_queue_guard);

            let removed = {
                let mut consume_queue_table = self.inner.consume_queue_table.lock();
                let mut removed = false;
                let mut remove_topic = false;
                if let Some(queue_table) = consume_queue_table.get_mut(&topic) {
                    if queue_table
                        .get(&queue_id)
                        .is_some_and(|current| current.ptr_eq(&consume_queue))
                    {
                        queue_table.remove(&queue_id);
                        removed = true;
                        remove_topic = queue_table.is_empty();
                    }
                }
                if remove_topic {
                    consume_queue_table.remove(&topic);
                }
                if removed {
                    self.inner.publish_topic_index(&consume_queue_table, &topic);
                }
                removed
            };

            if removed {
                self.inner.queue_offset_operator.remove(&topic, queue_id);
                tracing::info!(
                    "cleanExpiredConsumerQueue: {} {} consumer queue destroyed",
                    topic,
                    queue_id
                );
            }
        }
    }

    fn find_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        self.inner.find_indexed_queue(topic, queue_id)
    }

    fn encode_cq_unit(cq_unit: &CqUnit) -> Bytes {
        if !cq_unit.native_buffer.is_empty() {
            return Bytes::copy_from_slice(&cq_unit.native_buffer);
        }
        let mut bytes = BytesMut::with_capacity(CQ_STORE_UNIT_SIZE as usize);
        bytes.put_i64(cq_unit.pos);
        bytes.put_i32(cq_unit.size);
        bytes.put_i64(cq_unit.tags_code);
        bytes.freeze()
    }

    #[inline]
    pub(crate) fn new(
        runtime_scope: crate::runtime::StoreRuntimeScope,
        message_store_config: Arc<MessageStoreConfig>,
        broker_config: Arc<StoreRuntimeConfig>,
    ) -> Self {
        Self {
            inner: ConsumeQueueStoreRoot::new(Arc::new(Inner {
                runtime_scope,
                context: RwLock::new(None),
                message_store_config,
                broker_config,
                queue_offset_operator: Default::default(),
                consume_queue_table: Arc::new(Default::default()),
                queue_index: DashMap::new(),
                managed_lifecycle_runtime: RwLock::new(None),
                topic_lifecycle_locks: DashMap::new(),
                batch_write: Mutex::new(()),
            })),
        }
    }

    pub(crate) fn set_context(&self, context: ConsumeQueueStoreContext) {
        *self.inner.context.write() = Some(context);
    }

    pub fn check_self(&self, consume_queue: &dyn ConsumeQueueTrait) {
        consume_queue.check_self();
    }
}

#[allow(unused_variables)]
impl ConsumeQueueStoreTrait for ConsumeQueueStore {
    fn start(&self) {
        //nothing to do
        info!("consume queue store start");
    }

    fn load(&mut self) -> bool {
        self.load_consume_queues(
            get_store_path_consume_queue(self.inner.message_store_config.store_path_root_dir.as_str()).as_str(),
            CQType::SimpleCQ,
        ) & self.load_consume_queues(
            get_store_path_batch_consume_queue(self.inner.message_store_config.store_path_root_dir.as_str()).as_str(),
            CQType::BatchCQ,
        )
    }

    fn load_after_destroy(&self) -> bool {
        true
    }

    async fn recover(&self) {
        let _ = self.recover_with_outcome().await;
    }

    async fn recover_with_outcome(&self) -> bool {
        let mutex = self.inner.consume_queue_table.lock().clone();
        let mut complete = true;
        for consume_queue_table in mutex.values() {
            for consume_queue in consume_queue_table.values() {
                if !consume_queue.write().recover_with_outcome() {
                    complete = false;
                }
            }
        }
        complete
    }

    async fn recover_concurrently(&self) -> bool {
        self.recover_concurrently_with_parallelism(
            self.inner
                .message_store_config
                .effective_local_file_consume_queue_recovery_parallelism(),
        )
        .await
    }

    async fn recover_concurrently_with_parallelism(&self, parallelism: usize) -> bool {
        self.recover_concurrently_with_summary(parallelism).await.is_success()
    }

    fn shutdown(&self) -> bool {
        true
    }

    fn destroy(&self) {
        let _ = self.destroy_with_outcome();
    }

    fn destroy_with_outcome(&self) -> bool {
        let topics = self
            .inner
            .consume_queue_table
            .lock()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        let mut retiring_store = self.clone();
        for topic in topics {
            let failed_queue_ids = retiring_store.with_topic_closing(&topic, |store| {
                let Some(queues) = store.find_consume_queue_map(&topic) else {
                    return Vec::new();
                };
                let failures = store.retire_topic_queue_snapshot(&topic, &queues);
                if failures.is_empty() {
                    let _ = store.remove_topic_if_empty(&topic);
                }
                failures
            });
            for queue_id in failed_queue_ids {
                tracing::warn!(
                    topic = %topic,
                    queue_id,
                    "consume-queue cleanup remains pending; retaining active-table identity for retry"
                );
            }
        }
        self.inner.consume_queue_table.lock().is_empty()
    }

    fn destroy_queue(&self, consume_queue: &dyn ConsumeQueueTrait) {
        let _ = self.destroy_queue_with_outcome(consume_queue);
    }

    fn destroy_queue_with_outcome(&self, consume_queue: &dyn ConsumeQueueTrait) -> bool {
        let file_queue_life_cycle = self.get_life_cycle(consume_queue.get_topic(), consume_queue.get_queue_id());
        let destroyed = file_queue_life_cycle.write().destroy_with_outcome();
        if !destroyed {
            tracing::warn!(
                topic = %consume_queue.get_topic(),
                queue_id = consume_queue.get_queue_id(),
                "consume-queue cleanup remains pending; retaining active-table identity for retry"
            );
        }
        destroyed
    }

    fn flush(&self, consume_queue: &dyn ConsumeQueueTrait, flush_least_pages: i32) -> bool {
        consume_queue.flush(flush_least_pages)
    }

    async fn clean_expired(&self, min_commit_log_offset: i64) {
        self.clean_expired_sync(min_commit_log_offset);
    }

    fn check_self(&self) {
        let consume_queue_table = self.inner.consume_queue_table.lock().clone();
        for consume_queue_table in consume_queue_table.values() {
            for consume_queue in consume_queue_table.values() {
                let consume_queue = consume_queue.read();
                ConsumeQueueStore::check_self(self, consume_queue.as_ref());
            }
        }
    }

    fn delete_expired_file(&self, consume_queue: &dyn ConsumeQueueTrait, min_commit_log_pos: i64) -> i32 {
        consume_queue.delete_expired_file(min_commit_log_pos)
    }

    fn is_first_file_available(&self, consume_queue: &dyn ConsumeQueueTrait) -> bool {
        consume_queue.is_first_file_available()
    }

    fn is_first_file_exist(&self, consume_queue: &dyn ConsumeQueueTrait) -> bool {
        consume_queue.is_first_file_exist()
    }

    fn roll_next_file(&self, consume_queue: &dyn ConsumeQueueTrait, offset: i64) -> i64 {
        consume_queue.roll_next_file(offset)
    }

    fn truncate_dirty(&self, offset_to_truncate: i64) {
        let _ = self.truncate_dirty_with_outcome(offset_to_truncate);
    }

    fn truncate_dirty_with_outcome(&self, offset_to_truncate: i64) -> bool {
        let cloned = self.inner.consume_queue_table.lock().clone();
        let mut complete = true;
        for consume_queue_table in cloned.values() {
            for logic in consume_queue_table.values() {
                let (topic, queue_id) = {
                    let logic = logic.read();
                    (logic.get_topic().clone(), logic.get_queue_id())
                };
                if !self.truncate_dirty_logic_files_with_outcome(&topic, queue_id, offset_to_truncate) {
                    complete = false;
                }
            }
        }
        complete
    }

    fn put_message_position_info_wrapper_with_cq(
        &self,
        consume_queue: &mut dyn ConsumeQueueTrait,
        request: &DispatchRequest,
    ) {
        self.inner.put_message_position_info_wrapper(consume_queue, request);
    }

    fn put_message_position_info_wrapper(&self, request: &DispatchRequest) {
        self.with_topic_queue_for_append(request.topic.as_ref(), request.queue_id, |consume_queue| {
            self.put_message_position_info_wrapper_with_cq(consume_queue, request);
        });
    }

    async fn range_query(&self, topic: &CheetahString, queue_id: i32, start_index: i64, num: i32) -> Vec<Bytes> {
        let Some(consume_queue) = self.find_consume_queue(topic, queue_id) else {
            return Vec::new();
        };
        let consume_queue = consume_queue.read();
        let Some(iter) = consume_queue.iterate_from_with_count(start_index, num) else {
            return Vec::new();
        };

        iter.take(num.max(0) as usize)
            .map(|cq_unit| Self::encode_cq_unit(&cq_unit))
            .collect()
    }

    async fn get(&self, topic: &CheetahString, queue_id: i32, start_index: i64) -> Bytes {
        self.find_consume_queue(topic, queue_id)
            .and_then(|consume_queue| consume_queue.read().get(start_index))
            .map(|cq_unit| Self::encode_cq_unit(&cq_unit))
            .unwrap_or_default()
    }

    fn get_consume_queue_table(&self) -> Arc<ConsumeQueueTable> {
        self.inner.consume_queue_table.clone()
    }

    fn assign_queue_offset(&self, msg: &mut AppendMessage) {
        let consume_queue = self.find_or_create_consume_queue(msg.topic(), msg.queue_id());
        consume_queue
            .read()
            .assign_queue_offset(&self.inner.queue_offset_operator, msg);
    }

    fn increase_queue_offset(&self, msg: &AppendMessage, message_num: i16) {
        let consume_queue = self.find_or_create_consume_queue(msg.topic(), msg.queue_id());
        consume_queue
            .read()
            .increase_queue_offset(&self.inner.queue_offset_operator, msg, message_num);
    }

    fn increase_lmq_offset(&self, queue_key: &str, message_num: i16) {
        let queue_key = CheetahString::from(queue_key);
        self.inner
            .queue_offset_operator
            .increase_queue_offset(queue_key.clone(), message_num);
        self.inner
            .queue_offset_operator
            .increase_lmq_offset(&queue_key, message_num);
    }

    fn get_lmq_queue_offset(&self, queue_key: &str) -> i64 {
        let queue_key = CheetahString::from(queue_key);
        let lmq_offset = self.inner.queue_offset_operator.get_lmq_offset(&queue_key);
        if lmq_offset > 0 {
            lmq_offset
        } else {
            self.inner.queue_offset_operator.current_queue_offset(&queue_key)
        }
    }

    fn get_lmq_num(&self) -> i32 {
        self.inner.queue_offset_operator.get_lmq_num()
    }

    fn get_lmq_topic_names(&self) -> Vec<CheetahString> {
        self.inner.queue_offset_operator.get_lmq_topic_names()
    }

    fn is_lmq_exist(&self, lmq_topic: &str) -> bool {
        self.inner.queue_offset_operator.is_lmq_exist(lmq_topic)
    }

    fn recover_offset_table(&mut self, min_phy_offset: i64) {
        // Read the dispatch frontier before the queues, so that a message dispatched in between is
        // counted either by its queue or by the CommitLog scan.
        let dispatch_frontier = self.get_max_phy_offset_in_consume_queue_global();
        let mut cq_offset_table = HashMap::with_capacity(1024);
        let mut bcq_offset_table = HashMap::with_capacity(1024);
        for (topic, consume_queue_table) in self.inner.consume_queue_table.lock().iter_mut() {
            for (queue_id, consume_queue) in consume_queue_table.iter() {
                let consume_queue = consume_queue.read();
                let key = topic_queue_key(consume_queue.get_topic(), consume_queue.get_queue_id());
                let max_offset_in_queue = consume_queue.get_max_offset_in_queue();
                match QueueOffsetTable::of(consume_queue.get_cq_type()) {
                    QueueOffsetTable::Simple => &mut cq_offset_table,
                    QueueOffsetTable::Batch => &mut bcq_offset_table,
                }
                .insert(key, max_offset_in_queue);
                self.correct_min_offset(consume_queue.as_ref(), min_phy_offset)
            }
        }
        if self.inner.message_store_config.duplication_enable || self.inner.broker_config.enable_controller_mode {
            self.compensate_for_ha(
                &mut cq_offset_table,
                &mut bcq_offset_table,
                dispatch_frontier.max(min_phy_offset),
            );
        }
        self.set_topic_queue_table(cq_offset_table);
        self.set_batch_topic_queue_table(bcq_offset_table);
    }

    fn set_topic_queue_table(&mut self, topic_queue_table: HashMap<CheetahString, i64>) {
        self.inner
            .queue_offset_operator
            .set_topic_queue_table(topic_queue_table.clone());
        self.inner
            .queue_offset_operator
            .set_lmq_topic_queue_table(topic_queue_table);
    }

    fn remove_topic_queue_table(&mut self, topic: &CheetahString, queue_id: i32) {
        self.inner.queue_offset_operator.remove(topic, queue_id);
    }

    fn get_topic_queue_table(&self) -> HashMap<CheetahString, i64> {
        self.inner.queue_offset_operator.get_topic_queue_table()
    }

    fn get_max_phy_offset_in_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<i64> {
        let mut max_physic_offset = -1i64;
        for (topic, consume_queue_table) in self.inner.consume_queue_table.lock().iter() {
            for (queue_id, consume_queue) in consume_queue_table.iter() {
                let max_physic_offset_in_consume_queue = consume_queue.read().get_max_physic_offset();
                if max_physic_offset_in_consume_queue > max_physic_offset {
                    max_physic_offset = max_physic_offset_in_consume_queue;
                }
            }
        }
        Some(max_physic_offset)
    }

    fn get_max_offset(&self, topic: &CheetahString, queue_id: i32) -> Option<i64> {
        Some(
            self.inner
                .queue_offset_operator
                .current_queue_offset(&topic_queue_key(topic, queue_id)),
        )
    }

    fn get_max_phy_offset_in_consume_queue_global(&self) -> i64 {
        let mut max_physic_offset = -1i64;
        for (topic, consume_queue_table) in self.inner.consume_queue_table.lock().iter() {
            for (queue_id, consume_queue) in consume_queue_table.iter() {
                let max_physic_offset_in_consume_queue = consume_queue.read().get_max_physic_offset();
                if max_physic_offset_in_consume_queue > max_physic_offset {
                    max_physic_offset = max_physic_offset_in_consume_queue;
                }
            }
        }
        max_physic_offset
    }

    fn get_min_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        let queue = self.find_or_create_consume_queue(topic, queue_id);
        let queue = queue.read();
        queue.get_min_offset_in_queue()
    }

    fn get_max_offset_in_queue(&self, topic: &CheetahString, queue_id: i32) -> i64 {
        let queue = self.find_or_create_consume_queue(topic, queue_id);
        let queue = queue.read();
        queue.get_max_offset_in_queue()
    }

    fn get_offset_in_queue_by_time(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> i64 {
        let logic = self.find_or_create_consume_queue(topic, queue_id);
        let logic = logic.read();
        let result_offset = logic.get_offset_in_queue_by_time_with_boundary(timestamp, boundary_type);
        clamp_consume_queue_offset(
            result_offset,
            logic.get_min_offset_in_queue(),
            logic.get_max_offset_in_queue(),
        )
    }

    fn find_or_create_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> ArcConsumeQueue {
        let lifecycle = self.topic_lifecycle_lock(topic);
        let _admission = lifecycle.read();
        self.find_or_create_consume_queue_unfenced(topic, queue_id)
    }

    fn find_consume_queue_map(&self, topic: &CheetahString) -> Option<HashMap<i32, ArcConsumeQueue>> {
        self.inner.consume_queue_table.lock().get(topic).cloned()
    }

    fn get_total_size(&self) -> i64 {
        let mut total_size = 0;
        for consume_queue_table in self.inner.consume_queue_table.lock().values() {
            for consume_queue in consume_queue_table.values() {
                total_size += consume_queue.read().get_total_size();
            }
        }
        total_size
    }

    fn get_store_time(&self, cq_unit: &CqUnit) -> i64 {
        let context = self.inner.context.read().clone();
        match context.as_ref() {
            Some(context) => context.commit_log().pickup_store_timestamp(cq_unit.pos, cq_unit.size),
            None => {
                error!("Consume queue context is not set in ConsumeQueueStore");
                -1
            }
        }
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

impl ConsumeQueueStore {
    #[inline]
    pub fn correct_min_offset(&self, consume_queue: &dyn ConsumeQueueTrait, min_commit_log_offset: i64) {
        consume_queue.correct_min_offset(min_commit_log_offset)
    }

    #[inline]
    pub fn set_batch_topic_queue_table(&self, batch_topic_queue_table: HashMap<CheetahString, i64>) {
        self.inner
            .queue_offset_operator
            .set_batch_topic_queue_table(batch_topic_queue_table)
    }

    /// Continues each queue after the CommitLog messages that its consume queue does not hold yet.
    ///
    /// In controller and duplication modes the reput service dispatches only up to the confirm
    /// offset, so messages after the dispatch frontier already own queue offsets. This mirrors Java's
    /// `ConsumeQueueStore#compensateForHA`, except that an entry only moves forward: a stale queue
    /// offset left in the CommitLog cannot rewind a queue.
    fn compensate_for_ha(
        &self,
        cq_offset_table: &mut HashMap<CheetahString, i64>,
        bcq_offset_table: &mut HashMap<CheetahString, i64>,
        scan_from: i64,
    ) {
        let Some(context) = self.inner.context.read().clone() else {
            warn!("consume queue store context is not wired; queue offsets are not compensated");
            return;
        };
        let commit_log = context.commit_log();
        let message_store_config = Arc::clone(&self.inner.message_store_config);
        // Delay levels only shape the tags code of scheduled messages, which is not read here.
        let delay_level_table = BTreeMap::new();
        let max_offset = commit_log.get_max_offset();
        let mut offset = scan_from;
        let mut compensated_messages = 0u64;
        'segments: while offset < max_offset {
            let Some(mut result) = commit_log.get_data(offset) else {
                break;
            };
            let segment_start = offset;
            let mut read_size = 0i32;
            while read_size < result.size() {
                let Some(bytes) = result.bytes_mut() else {
                    break 'segments;
                };
                let request = check_message_and_return_size(
                    bytes,
                    false,
                    false,
                    false,
                    &message_store_config,
                    0,
                    &delay_level_table,
                );
                if !request.success {
                    break 'segments;
                }
                if request.msg_size == 0 {
                    offset = commit_log.roll_next_file(offset);
                    continue 'segments;
                }
                let size = if request.buffer_size == -1 {
                    request.msg_size
                } else {
                    request.buffer_size
                };
                if size <= 0 {
                    break 'segments;
                }
                offset += i64::from(size);
                read_size += size;
                if !matches!(
                    MessageSysFlag::get_transaction_value(request.sys_flag),
                    MessageSysFlag::TRANSACTION_NOT_TYPE | MessageSysFlag::TRANSACTION_COMMIT_TYPE
                ) {
                    continue;
                }
                // A replica may have received records for a queue that Reput has never created.
                // Use the same topic configuration the first append or dispatch will use.
                let queue_type = self
                    .inner
                    .find_indexed_queue(&request.topic, request.queue_id)
                    .map_or_else(
                        || QueueTypeUtils::get_cq_type(context.get_topic_config(&request.topic).as_deref()),
                        |queue| queue.read().get_cq_type(),
                    );
                let (table, base, span) = match QueueOffsetTable::of(queue_type) {
                    QueueOffsetTable::Simple => (&mut *cq_offset_table, request.consume_queue_offset, 1),
                    QueueOffsetTable::Batch => (
                        &mut *bcq_offset_table,
                        request.msg_base_offset,
                        i64::from(request.batch_size),
                    ),
                };
                let Some(next_queue_offset) = base.checked_add(span).filter(|_| base >= 0) else {
                    warn!(
                        physical_offset = request.commit_log_offset,
                        base, span, "skipping invalid logical offset range in HA recovery"
                    );
                    continue;
                };
                table
                    .entry(topic_queue_key(&request.topic, request.queue_id))
                    .and_modify(|queue_offset| *queue_offset = (*queue_offset).max(next_queue_offset))
                    .or_insert(next_queue_offset);
                compensated_messages += 1;
            }
            if offset == segment_start {
                break;
            }
        }
        if compensated_messages > 0 {
            info!(
                "compensated queue offsets from {} CommitLog messages in [{}, {})",
                compensated_messages, scan_from, offset
            );
        }
    }

    /// Load consume queues from the given directory path for a specific queue type
    ///
    /// # Arguments
    ///
    /// * `store_path` - Base path where queue directories are stored
    /// * `cq_type` - Type of consume queue to load (SimpleCQ or BatchCQ)
    ///
    /// # Returns
    ///
    /// Returns true if loading was successful, false otherwise
    fn load_consume_queues(&mut self, store_path: &str, cq_type: CQType) -> bool {
        let dir_logic = Path::new(store_path);

        let root_metadata = match fs::metadata(dir_logic) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                info!("Consume queue directory {store_path} does not exist");
                return true;
            }
            Err(error) => {
                error!("Failed to inspect consume queue directory {store_path}: {error}");
                return false;
            }
        };
        if !root_metadata.is_dir() {
            error!("Consume queue path {store_path} is not a directory");
            return false;
        }

        let topic_entries = match fs::read_dir(dir_logic) {
            Ok(entries) => entries,
            Err(error) => {
                error!("Failed to read topic directories: {error}");
                return false;
            }
        };
        let mut queue_identities = Vec::new();
        for topic_entry in topic_entries {
            let topic_dir = match topic_entry {
                Ok(entry) => entry,
                Err(error) => {
                    error!("Failed to enumerate a topic directory in {store_path}: {error}");
                    return false;
                }
            };
            let topic_path = topic_dir.path();
            let topic_metadata = match fs::symlink_metadata(&topic_path) {
                Ok(metadata) => metadata,
                Err(error) => {
                    error!("Failed to inspect topic path {}: {error}", topic_path.display());
                    return false;
                }
            };
            if !topic_metadata.file_type().is_dir() {
                error!(
                    "Unknown non-directory topic entry {} blocks consume queue loading and was retained",
                    topic_path.display()
                );
                return false;
            }

            let topic = match topic_dir.file_name().into_string() {
                Ok(name) => CheetahString::from_string(name),
                Err(name) => {
                    error!("Consume queue topic directory name is not valid UTF-8: {name:?}");
                    return false;
                }
            };
            let queue_id_entries = match fs::read_dir(&topic_path) {
                Ok(entries) => entries,
                Err(error) => {
                    error!("Failed to read queue ID directories for topic {topic}: {error}");
                    return false;
                }
            };
            for queue_id_entry in queue_id_entries {
                let queue_id_dir = match queue_id_entry {
                    Ok(entry) => entry,
                    Err(error) => {
                        error!("Failed to enumerate a queue ID directory for topic {topic}: {error}");
                        return false;
                    }
                };
                let queue_id_path = queue_id_dir.path();
                let queue_id_metadata = match fs::symlink_metadata(&queue_id_path) {
                    Ok(metadata) => metadata,
                    Err(error) => {
                        error!("Failed to inspect queue ID path {}: {error}", queue_id_path.display());
                        return false;
                    }
                };
                if !queue_id_metadata.file_type().is_dir() {
                    error!(
                        "Unknown non-directory queue ID entry {} blocks consume queue loading and was retained",
                        queue_id_path.display()
                    );
                    return false;
                }

                let queue_id_name = match queue_id_dir.file_name().into_string() {
                    Ok(name) => name,
                    Err(name) => {
                        error!("Queue ID directory name for topic {topic} is not valid UTF-8: {name:?}");
                        return false;
                    }
                };
                let queue_id = match i32::from_str(queue_id_name.as_str()) {
                    Ok(id) => id,
                    Err(error) => {
                        error!("Invalid queue ID directory {queue_id_name:?} for topic {topic}: {error}");
                        return false;
                    }
                };

                queue_identities.push((topic.clone(), queue_id));
            }
        }

        for (topic, _) in &queue_identities {
            if !self.queue_type_should_be(topic, cq_type) {
                return false;
            }
        }
        let store_path = CheetahString::from(store_path);
        let queues: Vec<_> = queue_identities
            .into_iter()
            .map(|(topic, queue_id)| {
                let queue = self.create_consume_queue_by_type(&topic, queue_id, cq_type, store_path.clone());
                self.put_consume_queue(topic, queue_id, queue.clone());
                queue
            })
            .collect();
        let parallelism = self
            .inner
            .message_store_config
            .effective_local_file_consume_queue_recovery_parallelism();
        if !Self::load_queue_files(&queues, parallelism) {
            return false;
        }

        info!("load {cq_type} all over, OK");
        true
    }

    /// Opens and maps the files of all `queues` on at most `parallelism` threads, and returns whether
    /// every queue loaded. Each queue that fails is logged.
    fn load_queue_files(queues: &[ArcConsumeQueue], parallelism: usize) -> bool {
        queues
            .par_chunks(queues.len().div_ceil(parallelism.max(1)).max(1))
            .map(|queues| queues.iter().fold(true, |loaded, queue| queue.write().load() & loaded))
            .reduce(|| true, |left, right| left & right)
    }

    #[inline]
    fn put_consume_queue(&self, topic: CheetahString, queue_id: i32, consume_queue: ArcConsumeQueue) {
        let mut consume_queue_table = self.inner.consume_queue_table.lock();
        consume_queue_table
            .entry(topic.clone())
            .or_default()
            .insert(queue_id, consume_queue);
        self.inner.publish_topic_index(&consume_queue_table, &topic);
    }

    #[inline]
    fn queue_type_should_be(&self, topic: &CheetahString, cq_type: CQType) -> bool {
        let context = self.inner.context.read().clone();
        let Some(context) = context.as_ref() else {
            error!("Consume queue context must be set before loading consume queues for topic {topic}");
            return false;
        };

        let topic_config = context.get_topic_config(topic);
        let act = QueueTypeUtils::get_cq_type_arc_mut(topic_config.as_ref());
        if self.is_rocksdb_cq_compat(act, cq_type) {
            return true;
        }
        if act != cq_type {
            error!("The queue type of topic: {topic} should be {cq_type:?}, but is {act:?}");
            return false;
        }

        true
    }

    #[inline]
    fn is_rocksdb_cq_compat(&self, actual: CQType, expected: CQType) -> bool {
        self.inner.message_store_config.is_enable_rocksdb_store()
            && actual == CQType::RocksDBCQ
            && expected == CQType::SimpleCQ
    }

    #[inline]
    fn truncate_dirty_logic_files(&self, topic: &CheetahString, queue_id: i32, phy_offset: i64) {
        let _ = self.truncate_dirty_logic_files_with_outcome(topic, queue_id, phy_offset);
    }

    fn truncate_dirty_logic_files_with_outcome(&self, topic: &CheetahString, queue_id: i32, phy_offset: i64) -> bool {
        let file_queue_life_cycle = self.get_life_cycle(topic, queue_id);
        let complete = file_queue_life_cycle
            .write()
            .truncate_dirty_logic_files_with_outcome(phy_offset);
        complete
    }
    #[inline]
    fn create_consume_queue_by_type(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        cq_type: CQType,
        store_path: CheetahString,
    ) -> ArcConsumeQueue {
        let context = self
            .inner
            .context
            .read()
            .clone()
            .expect("consume queue context must be set before creating consume queues");
        match cq_type {
            CQType::SimpleCQ | CQType::RocksDBCQ => {
                let consume_queue = ConsumeQueue::new(
                    topic.clone(),
                    queue_id,
                    store_path,
                    self.inner.message_store_config.get_mapped_file_size_consume_queue(),
                    context,
                    self.lookup_handle(),
                );
                ArcConsumeQueue::new(Box::new(consume_queue))
            }
            CQType::BatchCQ => {
                let consume_queue = BatchConsumeQueue::new(
                    topic.clone(),
                    queue_id,
                    store_path,
                    self.inner.message_store_config.mapper_file_size_batch_consume_queue,
                    None,
                    self.inner.message_store_config.clone(),
                );
                ArcConsumeQueue::new(Box::new(consume_queue))
            }
        }
    }

    #[inline]
    fn get_life_cycle(&self, topic: &CheetahString, queue_id: i32) -> ArcConsumeQueue {
        self.find_or_create_consume_queue(topic, queue_id)
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicI64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use crate::config::store_runtime_config::StoreRuntimeConfig;
    use bytes::Buf;
    use cheetah_string::CheetahString;
    use dashmap::DashMap;
    use rocketmq_model::common::attribute::topic_attributes::TopicAttributes;
    use rocketmq_model::common::attribute::Attribute;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_store_local::consume_queue::record::ConsumeQueueRecord;
    use tempfile::tempdir;

    use super::*;
    use crate::base::commit_log_dispatcher::CommitLogDispatcher;
    use crate::base::store_enum::StoreType;
    use crate::base::swappable::Swappable;
    use crate::filter::MessageFilter;
    use crate::message_store::local_file_message_store::LocalFileMessageStore;
    use crate::queue::batch_consume_queue;
    use crate::queue::build_consume_queue::CommitLogDispatcherBuildConsumeQueue;
    use crate::queue::FileQueueLifeCycle;

    #[tokio::test]
    async fn ha_recovery_reserves_undispatched_batch_spans_and_visible_transactions() {
        use crate::base::message_store_engine::MessageStoreEngine;
        use crate::ha::test_support::new_test_message_store;
        use rocketmq_model::common::message::message_single::Message;
        use rocketmq_model::common::message::MessageConst;
        use rocketmq_model::message::{StoreMeta, StoredMessage, SysFlag};
        use rocketmq_protocol::common::message::message_decoder;
        use rocketmq_protocol::message::frame::encode_frame;

        let root = tempdir().unwrap();
        let mut store = new_test_message_store(root.path(), true);
        let topic = CheetahString::from_static_str("ReplicatedBatch");
        let mut config = TopicConfig::new(topic.clone());
        config.attributes.insert(
            TopicAttributes::queue_type_attribute().name().clone(),
            CQType::BatchCQ.to_string().into(),
        );
        store
            .consume_queue_context()
            .topic_config_table
            .insert(topic.clone(), Arc::new(config));
        store.init().await.unwrap();
        let queues = store
            .get_queue_store()
            .downcast_ref::<ConsumeQueueStore>()
            .unwrap()
            .clone();
        let child = Message::builder()
            .topic(topic.clone())
            .body_slice(b"child")
            .build_unchecked();
        let packed = message_decoder::encode_message(&child).unwrap();
        let inner = MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG;
        for (queue_id, queue_offset, sys_flag) in [
            (0, 0, 0),
            (0, 1, inner),
            (1, 0, MessageSysFlag::TRANSACTION_COMMIT_TYPE),
            (2, 0, MessageSysFlag::TRANSACTION_PREPARED_TYPE),
            (2, 0, MessageSysFlag::TRANSACTION_ROLLBACK_TYPE),
        ] {
            let start = store.get_max_phy_offset();
            let mut record = StoredMessage {
                topic: topic.clone(),
                body: child.body(),
                meta: StoreMeta {
                    queue_id,
                    queue_offset,
                    sys_flag: SysFlag::from_bits(sys_flag),
                    commit_log_offset: start,
                    ..Default::default()
                },
                ..Default::default()
            };
            if sys_flag == inner {
                record.body = Some(packed.repeat(3).into());
                record
                    .properties
                    .set(MessageConst::PROPERTY_INNER_BASE, &queue_offset.to_string())
                    .unwrap();
                record.properties.set(MessageConst::PROPERTY_INNER_NUM, "3").unwrap();
            }
            let mut frame = bytes::BytesMut::new();
            encode_frame(&record, &mut frame).unwrap();
            let mut bytes = frame.freeze();
            store
                .get_commit_log_mut()
                .append_data(start, &bytes, 0, bytes.len() as i32)
                .await
                .unwrap();
            if start == 0 {
                // Reput has dispatched only the first record. Its physical end is the scan frontier.
                let request = check_message_and_return_size(
                    &mut bytes,
                    false,
                    false,
                    false,
                    &queues.inner.message_store_config,
                    0,
                    &BTreeMap::new(),
                );
                assert!(request.success);
                queues.put_message_position_info_wrapper(&request);
                assert_eq!(
                    queues.get_max_phy_offset_in_consume_queue_global(),
                    store.get_max_phy_offset()
                );
            }
        }
        assert!(queues.get_max_phy_offset_in_consume_queue_global() < store.get_max_phy_offset());
        store.recover_topic_queue_table();

        for (queue_id, next) in [(0, 4), (1, 1), (2, 0)] {
            let mut next_message = crate::append::test_message();
            next_message.message_mut().set_topic(topic.clone());
            next_message.metadata_mut().queue_id = queue_id;
            store.assign_offset(&mut next_message).unwrap();
            assert_eq!(next_message.queue_offset(), next);
            assert!(!queues
                .get_topic_queue_table()
                .contains_key(&topic_queue_key(&topic, queue_id)));
        }
    }

    #[test]
    fn consume_queue_store_root_uses_standard_arc_and_narrow_context() {
        let source = include_str!("local_file_consume_queue_store.rs").replace("\r\n", "\n");
        let production = source
            .split_once("#[cfg(test)]\nmod tests")
            .map(|(source, _)| source)
            .expect("ConsumeQueueStore production section");

        assert!(production.contains("inner: ConsumeQueueStoreRoot<Arc<Inner>>"));
        assert!(!production.contains("inner: ConsumeQueueStoreRoot<ArcMut<Inner>>"));
        assert!(production.contains("inner: ConsumeQueueStoreRoot::new(Arc::new(Inner {"));
        assert!(!production.contains("ConsumeQueueStoreRoot::new(ArcMut::new(Inner {"));
        assert!(production.contains("context: RwLock<Option<ConsumeQueueStoreContext>>"));
        assert!(production.contains("inner: Weak<Inner>"));
        assert!(production.contains("*self.inner.context.write() = Some(context);"));
        assert!(!production.contains("ArcMut<LocalFileMessageStore>"));
    }

    struct TrackingQueueState {
        recover_count: AtomicUsize,
        active_recoveries: Arc<AtomicUsize>,
        max_active_recoveries: Arc<AtomicUsize>,
        delay: Duration,
        panic_on_recover: bool,
        recovered_max_physic_offset: i64,
        recovered_max_offset_in_queue: i64,
        recovered_min_logic_offset: i64,
        visible_max_physic_offset: AtomicI64,
        destroy_attempts: AtomicUsize,
        destroy_succeeds: AtomicBool,
        /// Queue ID and CommitLog offset of every position written to any queue of the store.
        position_log: Arc<Mutex<Vec<(i32, i64)>>>,
    }

    impl TrackingQueueState {
        fn new(
            queue_id: i32,
            delay: Duration,
            panic_on_recover: bool,
            active_recoveries: Arc<AtomicUsize>,
            max_active_recoveries: Arc<AtomicUsize>,
        ) -> Self {
            Self {
                recover_count: AtomicUsize::new(0),
                active_recoveries,
                max_active_recoveries,
                delay,
                panic_on_recover,
                recovered_max_physic_offset: 1_000 + i64::from(queue_id),
                recovered_max_offset_in_queue: 100 + i64::from(queue_id),
                recovered_min_logic_offset: i64::from(queue_id),
                visible_max_physic_offset: AtomicI64::new(-1),
                destroy_attempts: AtomicUsize::new(0),
                destroy_succeeds: AtomicBool::new(true),
                position_log: Arc::default(),
            }
        }
    }

    struct ActiveRecoveryGuard {
        state: Arc<TrackingQueueState>,
    }

    impl ActiveRecoveryGuard {
        fn enter(state: Arc<TrackingQueueState>) -> Self {
            let active = state.active_recoveries.fetch_add(1, Ordering::SeqCst) + 1;
            state.max_active_recoveries.fetch_max(active, Ordering::SeqCst);
            Self { state }
        }
    }

    impl Drop for ActiveRecoveryGuard {
        fn drop(&mut self) {
            self.state.active_recoveries.fetch_sub(1, Ordering::SeqCst);
        }
    }

    struct TrackingConsumeQueue {
        topic: CheetahString,
        queue_id: i32,
        mapped_file_count: usize,
        max_physic_offset: i64,
        max_offset_in_queue: i64,
        min_logic_offset: i64,
        state: Arc<TrackingQueueState>,
    }

    impl TrackingConsumeQueue {
        fn new(topic: CheetahString, queue_id: i32, state: Arc<TrackingQueueState>) -> Self {
            Self {
                topic,
                queue_id,
                mapped_file_count: (queue_id as usize) + 1,
                max_physic_offset: -1,
                max_offset_in_queue: 0,
                min_logic_offset: 0,
                state,
            }
        }
    }

    impl Swappable for TrackingConsumeQueue {
        fn swap_map(&self, _reserve_num: i32, _force_swap_interval_ms: i64, _normal_swap_interval_ms: i64) {}

        fn clean_swapped_map(&self, _force_clean_swap_interval_ms: i64) {}
    }

    impl FileQueueLifeCycle for TrackingConsumeQueue {
        fn load(&mut self) -> bool {
            true
        }

        fn recover(&mut self) {
            let _guard = ActiveRecoveryGuard::enter(self.state.clone());
            if !self.state.delay.is_zero() {
                std::thread::sleep(self.state.delay);
            }
            self.state.recover_count.fetch_add(1, Ordering::SeqCst);
            if self.state.panic_on_recover {
                panic!("tracking queue recovery failed");
            }
            self.max_physic_offset = self.state.recovered_max_physic_offset;
            self.state
                .visible_max_physic_offset
                .store(self.max_physic_offset, Ordering::SeqCst);
            self.max_offset_in_queue = self.state.recovered_max_offset_in_queue;
            self.min_logic_offset = self.state.recovered_min_logic_offset;
        }

        fn recover_with_outcome(&mut self) -> bool {
            self.recover();
            true
        }

        fn check_self(&self) {}

        fn flush(&self, _flush_least_pages: i32) -> bool {
            true
        }

        fn destroy(&mut self) {
            let _ = self.destroy_with_outcome();
        }

        fn destroy_with_outcome(&mut self) -> bool {
            self.state.destroy_attempts.fetch_add(1, Ordering::SeqCst);
            self.state.destroy_succeeds.load(Ordering::SeqCst)
        }

        fn truncate_dirty_logic_files(&mut self, _max_commit_log_pos: i64) {}

        fn truncate_dirty_logic_files_with_outcome(&mut self, _max_commit_log_pos: i64) -> bool {
            true
        }

        fn delete_expired_file(&self, _min_commit_log_pos: i64) -> i32 {
            0
        }

        fn roll_next_file(&self, next_begin_offset: i64) -> i64 {
            next_begin_offset
        }

        fn is_first_file_available(&self) -> bool {
            true
        }

        fn is_first_file_exist(&self) -> bool {
            true
        }
    }

    impl ConsumeQueueTrait for TrackingConsumeQueue {
        fn get_topic(&self) -> &CheetahString {
            &self.topic
        }

        fn get_queue_id(&self) -> i32 {
            self.queue_id
        }

        fn iterate_from(&self, _start_index: i64) -> Option<Box<dyn Iterator<Item = CqUnit> + Send + '_>> {
            None
        }

        fn iterate_from_with_count(
            &self,
            _start_index: i64,
            _count: i32,
        ) -> Option<Box<dyn Iterator<Item = CqUnit> + Send + '_>> {
            None
        }

        fn get(&self, _index: i64) -> Option<CqUnit> {
            None
        }

        fn get_cq_unit_and_store_time(&self, _index: i64) -> Option<(CqUnit, i64)> {
            None
        }

        fn get_earliest_unit_and_store_time(&self) -> Option<(CqUnit, i64)> {
            None
        }

        fn get_earliest_unit(&self) -> Option<CqUnit> {
            None
        }

        fn get_latest_unit(&self) -> Option<CqUnit> {
            None
        }

        fn get_last_offset(&self) -> i64 {
            self.max_physic_offset
        }

        fn get_min_offset_in_queue(&self) -> i64 {
            self.min_logic_offset
        }

        fn get_max_offset_in_queue(&self) -> i64 {
            self.max_offset_in_queue
        }

        fn get_message_total_in_queue(&self) -> i64 {
            self.max_offset_in_queue.saturating_sub(self.min_logic_offset)
        }

        fn get_offset_in_queue_by_time(&self, _timestamp: i64) -> i64 {
            0
        }

        fn get_offset_in_queue_by_time_with_boundary(&self, _timestamp: i64, _boundary_type: BoundaryType) -> i64 {
            0
        }

        fn get_max_physic_offset(&self) -> i64 {
            self.state.visible_max_physic_offset.load(Ordering::SeqCst)
        }

        fn get_min_logic_offset(&self) -> i64 {
            self.min_logic_offset
        }

        fn get_cq_type(&self) -> CQType {
            CQType::SimpleCQ
        }

        fn get_total_size(&self) -> i64 {
            (self.mapped_file_count * 1024) as i64
        }

        fn get_mapped_file_count(&self) -> usize {
            self.mapped_file_count
        }

        fn get_unit_size(&self) -> i32 {
            CQ_STORE_UNIT_SIZE
        }

        fn correct_min_offset(&self, _min_commit_log_offset: i64) {}

        fn put_message_position_info_wrapper(&mut self, request: &DispatchRequest) {
            let mut positions = self.state.position_log.lock();
            positions.push((self.queue_id, request.commit_log_offset));
        }

        fn assign_queue_offset(&self, _queue_offset_assigner: &QueueOffsetOperator, _msg: &mut AppendMessage) {}

        fn increase_queue_offset(
            &self,
            _queue_offset_assigner: &QueueOffsetOperator,
            _msg: &AppendMessage,
            _message_num: i16,
        ) {
        }

        fn estimate_message_count(&self, _from: i64, _to: i64, _filter: &dyn MessageFilter) -> i64 {
            0
        }
    }

    fn tracking_store(
        queue_count: i32,
        delay: Duration,
        panic_queue_id: Option<i32>,
    ) -> (ConsumeQueueStore, Vec<Arc<TrackingQueueState>>) {
        let store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-recovery-test"),
            Arc::new(MessageStoreConfig::default()),
            Arc::new(StoreRuntimeConfig::default()),
        );
        let mut states = Vec::new();
        let active_recoveries = Arc::new(AtomicUsize::new(0));
        let max_active_recoveries = Arc::new(AtomicUsize::new(0));
        let position_log = Arc::default();
        for queue_id in 0..queue_count {
            let topic = CheetahString::from_string(format!("TrackingTopic{}", queue_id % 2));
            let state = Arc::new(TrackingQueueState {
                position_log: Arc::clone(&position_log),
                ..TrackingQueueState::new(
                    queue_id,
                    delay,
                    panic_queue_id == Some(queue_id),
                    active_recoveries.clone(),
                    max_active_recoveries.clone(),
                )
            });
            let queue: Box<dyn ConsumeQueueTrait> =
                Box::new(TrackingConsumeQueue::new(topic.clone(), queue_id, state.clone()));
            store.put_consume_queue(topic, queue_id, ArcConsumeQueue::new(queue));
            states.push(state);
        }
        (store, states)
    }

    fn recovery_offsets(store: &ConsumeQueueStore) -> Vec<(String, i32, i64, i64, i64)> {
        let mut offsets = store
            .inner
            .consume_queue_table
            .lock()
            .iter()
            .flat_map(|(topic, queues)| {
                queues.values().map(|queue| {
                    let queue = queue.read();
                    (
                        topic.to_string(),
                        queue.get_queue_id(),
                        queue.get_min_logic_offset(),
                        queue.get_max_offset_in_queue(),
                        queue.get_max_physic_offset(),
                    )
                })
            })
            .collect::<Vec<_>>();
        offsets.sort();
        offsets
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recover_concurrently_with_parallelism_bounds_topic_queue_recovery() {
        let (store, states) = tracking_store(4, Duration::from_millis(30), None);

        assert!(store.recover_concurrently_with_parallelism(2).await);

        let recovered = states
            .iter()
            .map(|state| state.recover_count.load(Ordering::SeqCst))
            .sum::<usize>();
        let max_active = states
            .iter()
            .map(|state| state.max_active_recoveries.load(Ordering::SeqCst))
            .max()
            .unwrap_or_default();
        assert_eq!(recovered, 4);
        assert!(
            max_active <= 2,
            "max active recoveries should be bounded by parallelism"
        );
        assert!(max_active > 1, "recovery should run more than one queue concurrently");
    }

    #[tokio::test]
    async fn expired_queue_remains_tracked_until_destroy_retry_succeeds() {
        let (store, states) = tracking_store(1, Duration::ZERO, None);
        store.recover().await;
        let topic = CheetahString::from_static_str("TrackingTopic0");
        states[0].destroy_succeeds.store(false, Ordering::SeqCst);

        store.clean_expired_sync(2_000);

        assert!(store.find_consume_queue(&topic, 0).is_some());
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 1);

        states[0].destroy_succeeds.store(true, Ordering::SeqCst);
        store.clean_expired_sync(2_000);

        assert!(store.find_consume_queue(&topic, 0).is_none());
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn destroy_outcome_reports_partial_failure_and_retries_only_failed_identity() {
        let (store, states) = tracking_store(2, Duration::ZERO, None);
        states[1].destroy_succeeds.store(false, Ordering::SeqCst);
        let successful_topic = CheetahString::from_static_str("TrackingTopic0");
        let failed_topic = CheetahString::from_static_str("TrackingTopic1");

        assert!(!store.destroy_with_outcome());
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(states[1].destroy_attempts.load(Ordering::SeqCst), 1);
        assert!(store.find_consume_queue_map(&successful_topic).is_none());
        assert!(store.find_consume_queue_map(&failed_topic).is_some());

        states[1].destroy_succeeds.store(true, Ordering::SeqCst);
        assert!(store.destroy_with_outcome());
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(states[1].destroy_attempts.load(Ordering::SeqCst), 2);
        assert!(store.find_consume_queue_map(&failed_topic).is_none());
    }

    #[tokio::test]
    async fn expired_queue_is_revalidated_before_closing() {
        let (store, states) = tracking_store(1, Duration::ZERO, None);
        store.recover().await;
        let topic = CheetahString::from_static_str("TrackingTopic0");

        store.clean_expired_sync_after_candidates(2_000, || {
            states[0].visible_max_physic_offset.store(3_000, Ordering::SeqCst);
        });

        assert!(store.find_consume_queue(&topic, 0).is_some());
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn in_flight_append_finishes_before_expired_cleanup_revalidates() {
        let (store, states) = tracking_store(1, Duration::ZERO, None);
        store.recover().await;
        let topic = CheetahString::from_static_str("TrackingTopic0");
        let cleanup_store = store.clone();
        let (candidate_ready_tx, candidate_ready_rx) = std::sync::mpsc::sync_channel(0);
        let (release_cleanup_tx, release_cleanup_rx) = std::sync::mpsc::sync_channel(0);
        let cleanup = std::thread::spawn(move || {
            cleanup_store.clean_expired_sync_after_candidates(2_000, || {
                candidate_ready_tx.send(()).expect("report expired candidate");
                release_cleanup_rx
                    .recv()
                    .expect("release cleanup after append admission");
            });
        });

        candidate_ready_rx.recv().expect("cleanup collected expired candidate");
        let append_topic = topic.clone();
        let append_store = store.clone();
        let append_state = states[0].clone();
        let (append_entered_tx, append_entered_rx) = std::sync::mpsc::sync_channel(0);
        let (release_append_tx, release_append_rx) = std::sync::mpsc::sync_channel(0);
        let append = std::thread::spawn(move || {
            append_store.with_topic_queue_for_append(&append_topic, 0, |_| {
                let lifecycle = append_store.topic_lifecycle_lock(&append_topic);
                assert!(
                    lifecycle.try_write().is_none(),
                    "the topic read guard must remain held while the queue append executes"
                );
                append_entered_tx.send(()).expect("report append admission");
                release_append_rx.recv().expect("release append");
                append_state.visible_max_physic_offset.store(3_000, Ordering::SeqCst);
            });
        });

        append_entered_rx.recv().expect("append reached queue operation");
        release_cleanup_tx
            .send(())
            .expect("allow cleanup to wait on the topic closing fence");
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 0);
        release_append_tx.send(()).expect("finish append");
        append.join().expect("append thread");
        cleanup.join().expect("cleanup thread");

        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 0);
        assert!(store.find_consume_queue(&topic, 0).is_some());
    }

    #[test]
    fn topic_removal_requires_an_empty_queue_table() {
        let (store, _) = tracking_store(1, Duration::ZERO, None);
        let topic = CheetahString::from_static_str("TrackingTopic0");
        let expected = store.find_consume_queue_map(&topic).expect("tracked topic");
        let unexpected = expected.get(&0).expect("tracked queue").clone();
        store.put_consume_queue(topic.clone(), 1, unexpected);

        assert!(!store.remove_topic_if_empty(&topic));
        assert_eq!(store.find_consume_queue_map(&topic).expect("topic retained").len(), 2);
    }

    #[test]
    fn topic_partial_success_retry_does_not_destroy_a_removed_identity_twice() {
        let (mut store, states) = tracking_store(3, Duration::ZERO, None);
        let topic = CheetahString::from_static_str("TrackingTopic0");
        states[2].destroy_succeeds.store(false, Ordering::SeqCst);

        store.with_topic_closing(&topic, |store| {
            let first_generation = store.find_consume_queue_map(&topic).expect("tracked topic");
            assert_eq!(store.retire_topic_queue_snapshot(&topic, &first_generation), vec![2]);
        });
        let retained = store.find_consume_queue_map(&topic).expect("failed queue retained");
        assert_eq!(retained.len(), 1);
        assert!(retained.contains_key(&2));
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(states[2].destroy_attempts.load(Ordering::SeqCst), 1);

        states[2].destroy_succeeds.store(true, Ordering::SeqCst);
        store.with_topic_closing(&topic, |store| {
            let retry_generation = store.find_consume_queue_map(&topic).expect("retry identity");
            assert!(store.retire_topic_queue_snapshot(&topic, &retry_generation).is_empty());
            assert!(store.remove_topic_if_empty(&topic));
        });

        assert!(store.find_consume_queue_map(&topic).is_none());
        assert_eq!(states[0].destroy_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(states[2].destroy_attempts.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn topic_closing_excludes_queue_admission() {
        let (mut store, _) = tracking_store(1, Duration::ZERO, None);
        let topic = CheetahString::from_static_str("TrackingTopic0");

        store.with_topic_closing(&topic, |store| {
            let lifecycle = store.topic_lifecycle_lock(&topic);
            assert!(lifecycle.try_read().is_none());
        });
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recover_concurrently_with_summary_reports_successes() {
        let (store, _) = tracking_store(3, Duration::ZERO, None);

        let summary = store.recover_concurrently_with_summary(2).await;

        assert!(summary.is_success());
        assert_eq!(summary.queue_count, 3);
        assert_eq!(summary.success_count, 3);
        assert_eq!(summary.failure_count, 0);
        assert!(summary.failures.is_empty());
        assert_eq!(summary.failure_description(), "none");
    }

    #[tokio::test]
    async fn recovery_result_preserves_executor_failure_and_awaits_other_queues() {
        let (store, states) = tracking_store(3, Duration::ZERO, Some(1));
        let error = store.recover_result_with_parallelism(2).await.unwrap_err();
        assert!(std::error::Error::source(&error).is_some());
        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_INTERNAL_FAILURE);
        assert!(states
            .iter()
            .all(|state| state.recover_count.load(Ordering::SeqCst) == 1));
        assert_eq!(states[1].visible_max_physic_offset.load(Ordering::SeqCst), -1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recover_concurrently_with_summary_reports_failed_queue_identity() {
        let (store, states) = tracking_store(3, Duration::ZERO, Some(1));

        let summary = store.recover_concurrently_with_summary(2).await;

        assert!(!summary.is_success());
        assert_eq!(summary.queue_count, 3);
        assert_eq!(summary.success_count, 2);
        assert_eq!(summary.failure_count, 1);
        assert_eq!(states[1].recover_count.load(Ordering::SeqCst), 1);
        let failure = summary.failures.first().expect("failed queue");
        assert_eq!(failure.topic, CheetahString::from_static_str("TrackingTopic1"));
        assert_eq!(failure.queue_id, 1);
        assert_eq!(failure.cq_type, CQType::SimpleCQ);
        assert!(failure.error.contains("tracking queue recovery failed"));
        assert!(summary.failure_description().contains("TrackingTopic1:1"));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recover_concurrently_matches_serial_queue_offsets() {
        let (serial_store, _) = tracking_store(3, Duration::ZERO, None);
        let (concurrent_store, _) = tracking_store(3, Duration::ZERO, None);

        serial_store.recover().await;
        assert!(concurrent_store.recover_concurrently_with_parallelism(2).await);

        assert_eq!(recovery_offsets(&serial_store), recovery_offsets(&concurrent_store));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn recover_concurrently_returns_false_when_queue_recovery_panics() {
        let (store, states) = tracking_store(3, Duration::ZERO, Some(1));

        assert!(!store.recover_concurrently_with_parallelism(2).await);
        assert_eq!(states[1].recover_count.load(Ordering::SeqCst), 1);
    }

    fn consume_queue_load_store(root: &Path, topic: &CheetahString) -> (ConsumeQueueStore, String) {
        consume_queue_load_store_with(root, std::slice::from_ref(topic), MessageStoreConfig::default())
    }

    fn consume_queue_load_store_with(
        root: &Path,
        topics: &[CheetahString],
        config: MessageStoreConfig,
    ) -> (ConsumeQueueStore, String) {
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: root.to_string_lossy().to_string().into(),
            ..config
        });
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let topic_config_table = Arc::new(DashMap::<CheetahString, Arc<TopicConfig>>::new());
        for topic in topics {
            topic_config_table.insert(topic.clone(), Arc::new(TopicConfig::new(topic.clone())));
        }
        let message_store = LocalFileMessageStore::new(
            message_store_config.clone(),
            rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
                .expect("valid test policy"),
            broker_config.clone(),
            topic_config_table,
            None,
            false,
            crate::runtime::test_service_context("consume-queue-namespace-load-test"),
        )
        .expect("create consume queue namespace test Store")
        .expect("test Timer Store configuration is valid");
        let simple_store_path = get_store_path_consume_queue(message_store_config.store_path_root_dir.as_str());
        let store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-namespace-load-test"),
            message_store_config,
            broker_config,
        );
        store.set_context(message_store.consume_queue_context());
        (store, simple_store_path)
    }

    #[test]
    fn parallel_load_matches_sequential_load() {
        const QUEUES: i32 = 5;
        const FILE_RECORDS: i32 = 4;
        let root = tempdir().expect("tempdir");
        let topics: Vec<_> = (0..4)
            .map(|index| CheetahString::from_string(format!("LoadTopic{index}")))
            .collect();
        let consume_queue_path = root.path().join("consumequeue");
        // Queue 0 of every topic has no file. The others have 1 to 7 entries in one or two files.
        for (topic_index, topic) in topics.iter().enumerate() {
            for queue_id in 0..QUEUES {
                let queue_path = consume_queue_path.join(topic.as_str()).join(queue_id.to_string());
                fs::create_dir_all(&queue_path).expect("queue directory");
                let records = if queue_id == 0 {
                    0
                } else {
                    queue_id + topic_index as i32
                };
                for file in 0..(records + FILE_RECORDS - 1) / FILE_RECORDS {
                    let mut content = Vec::new();
                    for record in file * FILE_RECORDS..(file + 1) * FILE_RECORDS {
                        let entry = if record < records {
                            ConsumeQueueRecord::new(i64::from(record) * 32, 32, 0).encode()
                        } else {
                            [0; CQ_STORE_UNIT_SIZE as usize]
                        };
                        content.extend_from_slice(&entry);
                    }
                    let name = format!("{:020}", file * FILE_RECORDS * CQ_STORE_UNIT_SIZE);
                    fs::write(queue_path.join(name), content).expect("consume queue file");
                }
            }
        }
        let load = |parallelism| {
            let (mut store, path) = consume_queue_load_store_with(
                root.path(),
                &topics,
                MessageStoreConfig {
                    mapped_file_size_consume_queue: (FILE_RECORDS * CQ_STORE_UNIT_SIZE) as usize,
                    local_file_consume_queue_recovery_parallelism: parallelism,
                    ..MessageStoreConfig::default()
                },
            );
            let loaded = store.load_consume_queues(&path, CQType::SimpleCQ);
            let mut queues = Vec::new();
            for queue in store.snapshot_consume_queues() {
                let mut queue = queue.write();
                let files = queue.get_mapped_file_count();
                assert!(queue.recover_with_outcome());
                queues.push((
                    queue.get_topic().clone(),
                    queue.get_queue_id(),
                    files,
                    queue.get_max_offset_in_queue(),
                    queue.get_max_physic_offset(),
                ));
            }
            queues.sort();
            (loaded, queues)
        };

        let (loaded, sequential) = load(1);
        assert!(loaded);
        assert_eq!(sequential.len(), topics.len() * QUEUES as usize);
        assert_eq!(sequential[4], (topics[0].clone(), 4, 1, 4, 128));
        assert_eq!(sequential[19], (topics[3].clone(), 4, 2, 7, 224));
        for parallelism in [2, 3, 0] {
            assert_eq!(load(parallelism), (true, sequential.clone()));
        }

        let damaged = consume_queue_path
            .join(topics[1].as_str())
            .join("2")
            .join("0".repeat(20));
        fs::write(damaged, [1; 7]).expect("damaged consume queue file");
        assert!(!load(1).0);
        assert!(!load(0).0);
    }

    #[test]
    fn queue_lookups_follow_every_table_write() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("IndexedTopic");
        let (store, _) = consume_queue_load_store(root.path(), &topic);

        assert!(store.find_consume_queue(&topic, 0).is_none());
        let created = store.find_or_create_consume_queue(&topic, 0);
        let found = store.find_consume_queue(&topic, 0).expect("a created queue is indexed");
        assert!(found.ptr_eq(&created));
        assert!(store.find_or_create_consume_queue(&topic, 0).ptr_eq(&created));

        assert!(store.remove_destroyed_topic_queue(&topic, 0, &created));
        assert!(
            store.find_consume_queue(&topic, 0).is_none(),
            "a removed queue leaves the index"
        );
        assert!(store.remove_topic_if_empty(&topic));
        assert!(!store.inner.queue_index.contains_key(&topic));

        let replacement = store.find_or_create_consume_queue(&topic, 0);
        assert!(!replacement.ptr_eq(&created));
        assert!(store
            .find_consume_queue(&topic, 0)
            .expect("the replacement is indexed")
            .ptr_eq(&replacement));
    }

    /// `count` messages with increasing CommitLog offsets in a fixed pseudo-random order of queues.
    fn interleaved_requests(topics: &[&str], queues: i32, count: usize) -> Vec<DispatchRequest> {
        let mut next_offsets = HashMap::<(usize, i32), i64>::new();
        let mut random = 0x9e37_79b9_u32;
        (0..count)
            .map(|index| {
                random ^= random << 13;
                random ^= random >> 17;
                random ^= random << 5;
                let topic = random as usize % topics.len();
                let queue_id = (random >> 8) as i32 % queues;
                let sys_flag = match random >> 28 {
                    0 => MessageSysFlag::TRANSACTION_PREPARED_TYPE,
                    1 => MessageSysFlag::TRANSACTION_ROLLBACK_TYPE,
                    2 => MessageSysFlag::TRANSACTION_COMMIT_TYPE,
                    _ => MessageSysFlag::TRANSACTION_NOT_TYPE,
                };
                let next = next_offsets.entry((topic, queue_id)).or_default();
                let consume_queue_offset = *next;
                let visible = matches!(
                    sys_flag,
                    MessageSysFlag::TRANSACTION_NOT_TYPE | MessageSysFlag::TRANSACTION_COMMIT_TYPE
                );
                *next += i64::from(visible);
                DispatchRequest {
                    topic: CheetahString::from_string(topics[topic].to_owned()),
                    queue_id,
                    commit_log_offset: index as i64 * 200,
                    msg_size: 200,
                    tags_code: i64::from(random),
                    store_timestamp: 1_000_000 + index as i64,
                    consume_queue_offset,
                    sys_flag,
                    success: true,
                    ..DispatchRequest::default()
                }
            })
            .collect()
    }

    /// The written part of every consume queue file below `root`, by relative path.
    fn consume_queue_files(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut directories = vec![root.join("consumequeue")];
        while let Some(directory) = directories.pop() {
            for entry in fs::read_dir(directory).expect("list a consume queue directory") {
                let path = entry.expect("consume queue entry").path();
                if path.is_dir() {
                    directories.push(path);
                } else {
                    let mut contents = fs::read(&path).expect("read a consume queue file");
                    let written = contents.iter().rposition(|byte| *byte != 0).map_or(0, |last| last + 1);
                    contents.truncate(written);
                    files.insert(
                        path.strip_prefix(root).expect("a path below the root").to_owned(),
                        contents,
                    );
                }
            }
        }
        files
    }

    #[test]
    fn a_dispatch_batch_writes_the_files_of_single_dispatches() {
        let requests = interleaved_requests(&["TopicA", "TopicB"], 3, 400);
        let files = [false, true].map(|batched| {
            let root = tempdir().expect("tempdir");
            let topic = CheetahString::from_static_str("TopicA");
            let (store, _) = consume_queue_load_store(root.path(), &topic);
            let dispatcher = CommitLogDispatcherBuildConsumeQueue::new(store.clone());
            for batch in requests.clone().chunks_mut(32) {
                if batched {
                    dispatcher.dispatch_batch(batch);
                } else {
                    batch.iter_mut().for_each(|request| dispatcher.dispatch(request));
                }
            }
            consume_queue_files(root.path())
        });

        assert_eq!(files[0].len(), 6);
        assert!(files[0].values().all(|contents| !contents.is_empty()));
        assert!(files[0] == files[1], "consume queue files differ");
    }

    #[test]
    fn a_dispatch_batch_keeps_the_commit_log_order_across_queues() {
        let (store, states) = tracking_store(6, Duration::ZERO, None);
        let mut requests = interleaved_requests(&["TrackingTopic0", "TrackingTopic1"], 3, 32);
        // The tracked queue of a topic is the one with the topic's parity.
        for request in &mut requests {
            let parity = i32::from(request.topic == "TrackingTopic1");
            request.queue_id = request.queue_id * 2 + parity;
            request.sys_flag = MessageSysFlag::TRANSACTION_NOT_TYPE;
        }

        CommitLogDispatcherBuildConsumeQueue::new(store).dispatch_batch(&mut requests);

        // Reput resumes at the highest offset in any queue, so each prefix of the writes must hold
        // every message up to its last one.
        let expected: Vec<_> = requests
            .iter()
            .map(|request| (request.queue_id, request.commit_log_offset))
            .collect();
        assert_eq!(*states[0].position_log.lock(), expected);
    }

    #[test]
    fn readers_see_queues_grow_during_batch_dispatch_and_topic_deletion_waits() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("TopicA");
        let deleted = CheetahString::from_static_str("TopicB");
        let (store, _) = consume_queue_load_store(root.path(), &topic);
        let mut requests = interleaved_requests(&["TopicA", "TopicB"], 2, 8_000);
        requests.retain(|request| request.sys_flag == MessageSysFlag::TRANSACTION_NOT_TYPE);
        let mut next = HashMap::<(CheetahString, i32), i64>::new();
        for request in &mut requests {
            let offset = next.entry((request.topic.clone(), request.queue_id)).or_default();
            request.consume_queue_offset = *offset;
            *offset += 1;
        }
        let expected = next[&(topic.clone(), 0)];
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let mut last = 0;
                while !done.load(Ordering::Acquire) {
                    let current = store
                        .find_consume_queue(&topic, 0)
                        .map_or(0, |queue| queue.read().get_max_offset_in_queue());
                    assert!(current >= last, "{current} follows {last}");
                    last = current;
                }
            });
            scope.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    store.clone().with_topic_closing(&deleted, |_| {});
                }
            });
            let dispatcher = CommitLogDispatcherBuildConsumeQueue::new(store.clone());
            for batch in requests.chunks_mut(32) {
                dispatcher.dispatch_batch(batch);
            }
            done.store(true, Ordering::Release);
        });
        let queue = store.find_consume_queue(&topic, 0).expect("a dispatched queue");
        assert_eq!(queue.read().get_max_offset_in_queue(), expected);
    }

    /// Destroys every queue of `topic` as a topic deletion does.
    fn delete_topic(store: &ConsumeQueueStore, topic: &CheetahString) {
        store.clone().with_topic_closing(topic, |store| {
            if let Some(queues) = store.find_consume_queue_map(topic) {
                assert!(store.retire_topic_queue_snapshot(topic, &queues).is_empty());
            }
            assert!(store.remove_topic_if_empty(topic));
        });
    }

    #[test]
    fn a_deleted_topic_resolves_new_queues_from_offset_zero() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("RecreatedTopic");
        let (store, _) = consume_queue_load_store(root.path(), &topic);
        for _ in 0..3 {
            let mut handle = store.resolve_queue_offset(&topic, 1);
            store.increase_resolved_queue_offset(&mut handle, 1);
        }
        let first = store
            .find_consume_queue(&topic, 1)
            .expect("the append created the queue");
        let mut held = store.resolve_queue_offset(&topic, 1);
        assert_eq!(held.live_slot(&store.inner.queue_offset_operator).next_offset(), 3);

        delete_topic(&store, &topic);
        assert!(store.find_consume_queue(&topic, 1).is_none());

        let mut handle = store.resolve_queue_offset(&topic, 1);
        assert_eq!(handle.live_slot(&store.inner.queue_offset_operator).next_offset(), 0);
        let second = store
            .find_consume_queue(&topic, 1)
            .expect("the next append creates it again");
        assert!(!second.ptr_eq(&first));
        // A handle held across the deletion moves to the new slot as well.
        store.increase_resolved_queue_offset(&mut held, 2);
        assert_eq!(handle.live_slot(&store.inner.queue_offset_operator).next_offset(), 2);
    }

    /// Appends race with topic deletions. Once a deletion has returned, a resolved queue must have
    /// a tracked consume queue, and its slot must be the one the offset table holds.
    #[test]
    fn resolutions_after_a_concurrent_deletion_use_the_replacement_queue() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("ChurnTopic");
        let (store, _) = consume_queue_load_store(root.path(), &topic);
        let stop = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for queue_id in 0..4 {
                let (store, topic, stop) = (&store, &topic, &stop);
                scope.spawn(move || {
                    while !stop.load(Ordering::Acquire) {
                        let mut handle = store.resolve_queue_offset(topic, queue_id % 2);
                        store.increase_resolved_queue_offset(&mut handle, 1);
                    }
                });
            }
            for _ in 0..200 {
                delete_topic(&store, &topic);
                // No deletion runs now, so what an append resolves must stay current.
                let mut handle = store.resolve_queue_offset(&topic, 0);
                assert!(store.find_consume_queue(&topic, 0).is_some());
                let before = store
                    .inner
                    .queue_offset_operator
                    .current_queue_offset(&topic_queue_key(&topic, 0));
                store.increase_resolved_queue_offset(&mut handle, 1);
                let after = handle.live_slot(&store.inner.queue_offset_operator).next_offset();
                assert!(after > before, "{after} follows {before}");
            }
            stop.store(true, Ordering::Release);
        });
        assert_eq!(
            store
                .inner
                .queue_offset_operator
                .current_queue_offset(&topic_queue_key(&topic, 0)),
            store
                .resolve_queue_offset(&topic, 0)
                .live_slot(&store.inner.queue_offset_operator)
                .next_offset()
        );
    }

    #[test]
    fn concurrent_creators_of_one_queue_share_a_single_instance() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("RacingTopic");
        let (store, _) = consume_queue_load_store(root.path(), &topic);

        let queues = std::thread::scope(|scope| {
            let creators = (0..8)
                .map(|_| scope.spawn(|| store.find_or_create_consume_queue(&topic, 3)))
                .collect::<Vec<_>>();
            creators
                .into_iter()
                .map(|creator| creator.join().expect("creator thread"))
                .collect::<Vec<_>>()
        });

        assert!(queues.iter().all(|queue| queue.ptr_eq(&queues[0])));
        assert!(store
            .find_consume_queue(&topic, 3)
            .expect("the shared queue is indexed")
            .ptr_eq(&queues[0]));
        assert_eq!(store.inner.consume_queue_table.lock()[&topic].len(), 1);
    }

    #[test]
    fn load_consume_queues_rejects_a_root_that_is_a_file() {
        let root = tempdir().expect("tempdir");
        let store_path = root.path().join("consumequeue");
        fs::write(&store_path, b"not a directory").expect("root file");
        let mut store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-root-file-load-test"),
            Arc::new(MessageStoreConfig::default()),
            Arc::new(StoreRuntimeConfig::default()),
        );

        assert!(!store.load_consume_queues(store_path.to_string_lossy().as_ref(), CQType::SimpleCQ));
        assert!(store_path.is_file());
        assert!(store.inner.consume_queue_table.lock().is_empty());
    }

    #[test]
    fn load_consume_queues_retains_and_rejects_a_topic_level_unknown_file() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("KnownTopic");
        let (mut store, store_path) = consume_queue_load_store(root.path(), &topic);
        fs::create_dir_all(Path::new(&store_path).join(topic.as_str()).join("0")).expect("known queue directory");
        let unknown = Path::new(&store_path).join("unknown-topic-entry");
        fs::write(&unknown, b"retained").expect("unknown topic entry");

        assert!(!store.load_consume_queues(&store_path, CQType::SimpleCQ));
        assert!(unknown.is_file());
        assert!(store.find_consume_queue_map(&topic).is_none());
    }

    #[test]
    fn load_consume_queues_retains_and_rejects_a_queue_level_unknown_file() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("KnownTopic");
        let (mut store, store_path) = consume_queue_load_store(root.path(), &topic);
        let topic_path = Path::new(&store_path).join(topic.as_str());
        fs::create_dir_all(topic_path.join("0")).expect("known queue directory");
        let unknown = topic_path.join("unknown-queue-entry");
        fs::write(&unknown, b"retained").expect("unknown queue entry");

        assert!(!store.load_consume_queues(&store_path, CQType::SimpleCQ));
        assert!(unknown.is_file());
        assert!(store.find_consume_queue_map(&topic).is_none());
    }

    #[test]
    fn load_consume_queues_returns_false_when_topic_queue_type_mismatches_directory() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("MismatchTopic");
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            ..MessageStoreConfig::default()
        });
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let topic_config_table = Arc::new(DashMap::<CheetahString, Arc<TopicConfig>>::new());
        topic_config_table.insert(topic.clone(), Arc::new(TopicConfig::new(topic.clone())));
        let message_store = LocalFileMessageStore::new(
            message_store_config.clone(),
            rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
                .expect("valid test policy"),
            broker_config.clone(),
            topic_config_table,
            None,
            false,
            crate::runtime::test_service_context("consume-queue-load-test"),
        )
        .expect("create consume queue load test Store")
        .expect("test Timer Store configuration is valid");

        let batch_store_path = get_store_path_batch_consume_queue(message_store_config.store_path_root_dir.as_str());
        fs::create_dir_all(Path::new(&batch_store_path).join(topic.as_str()).join("0"))
            .expect("batch consume queue directory");
        let mut store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-load-test"),
            message_store_config,
            broker_config,
        );
        store.set_context(message_store.consume_queue_context());

        assert!(!store.load_consume_queues(&batch_store_path, CQType::BatchCQ));
    }

    #[test]
    fn load_consume_queues_returns_false_for_invalid_persisted_queue_id() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("InvalidQueueIdTopic");
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            ..MessageStoreConfig::default()
        });
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let simple_store_path = get_store_path_consume_queue(message_store_config.store_path_root_dir.as_str());
        fs::create_dir_all(
            Path::new(&simple_store_path)
                .join(topic.as_str())
                .join("not-a-queue-id"),
        )
        .expect("invalid queue ID directory");
        let mut store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-invalid-id-load-test"),
            message_store_config,
            broker_config,
        );

        assert!(!store.load_consume_queues(&simple_store_path, CQType::SimpleCQ));
        assert!(store.find_consume_queue_map(&topic).is_none());
    }

    #[test]
    fn rocksdb_cq_loads_from_simple_cq_path_in_compat_mode() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("RocksCompatTopic");
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            store_type: StoreType::RocksDB,
            ..MessageStoreConfig::default()
        });
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let topic_config_table = Arc::new(DashMap::<CheetahString, Arc<TopicConfig>>::new());
        let mut topic_config = TopicConfig::new(topic.clone());
        topic_config.attributes.insert(
            TopicAttributes::queue_type_attribute().name().clone(),
            CQType::RocksDBCQ.to_string().into(),
        );
        topic_config_table.insert(topic.clone(), Arc::new(topic_config));
        let message_store = LocalFileMessageStore::new(
            message_store_config.clone(),
            rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
                .expect("valid test policy"),
            broker_config.clone(),
            topic_config_table,
            None,
            false,
            crate::runtime::test_service_context("consume-queue-rocks-compat-test"),
        )
        .expect("create consume queue compatibility test Store")
        .expect("test Timer Store configuration is valid");

        let simple_store_path = get_store_path_consume_queue(message_store_config.store_path_root_dir.as_str());
        fs::create_dir_all(Path::new(&simple_store_path).join(topic.as_str()).join("0"))
            .expect("simple consume queue directory");
        let mut store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-rocks-compat-test"),
            message_store_config,
            broker_config,
        );
        store.set_context(message_store.consume_queue_context());

        assert!(store.load_consume_queues(&simple_store_path, CQType::SimpleCQ));
        let queue = store
            .find_consume_queue(&topic, 0)
            .expect("rocksdb compatibility queue should load");
        assert_eq!(queue.read().get_cq_type(), CQType::SimpleCQ);
    }

    #[test]
    fn create_consume_queue_by_type_maps_rocksdb_cq_to_simple_cq() {
        let root = tempdir().expect("tempdir");
        let topic = CheetahString::from_static_str("RocksCreateTopic");
        let message_store_config = Arc::new(MessageStoreConfig {
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            store_type: StoreType::RocksDB,
            ..MessageStoreConfig::default()
        });
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let topic_config_table = Arc::new(DashMap::<CheetahString, Arc<TopicConfig>>::new());
        let message_store = LocalFileMessageStore::new(
            message_store_config.clone(),
            rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
                .expect("valid test policy"),
            broker_config.clone(),
            topic_config_table,
            None,
            false,
            crate::runtime::test_service_context("consume-queue-create-type-test"),
        )
        .expect("create consume queue type test Store")
        .expect("test Timer Store configuration is valid");
        let store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-create-type-test"),
            message_store_config,
            broker_config,
        );
        store.set_context(message_store.consume_queue_context());

        let queue = store.create_consume_queue_by_type(
            &topic,
            0,
            CQType::RocksDBCQ,
            CheetahString::from_string(root.path().join("compat-cq").to_string_lossy().to_string()),
        );

        assert_eq!(queue.read().get_cq_type(), CQType::SimpleCQ);
    }

    #[test]
    fn batch_consume_queue_store_get_returns_full_batch_unit() {
        let message_store_config = Arc::new(MessageStoreConfig::default());
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let store = ConsumeQueueStore::new(
            crate::runtime::test_scope("consume-queue-batch-get-test"),
            message_store_config.clone(),
            broker_config,
        );
        let root = tempdir().expect("tempdir");
        let store_path = CheetahString::from_string(root.path().join("batch-cq").to_string_lossy().to_string());
        let topic = CheetahString::from_static_str("BatchTopic");
        let queue_id = 1;

        let mut batch_queue = BatchConsumeQueue::new(
            topic.clone(),
            queue_id,
            store_path,
            (batch_consume_queue::CQ_STORE_UNIT_SIZE * 2) as usize,
            None,
            message_store_config,
        );
        batch_queue.put_message_position_info_wrapper(&DispatchRequest {
            topic: topic.clone(),
            queue_id,
            commit_log_offset: 100,
            msg_size: 32,
            tags_code: 7,
            store_timestamp: 1_000,
            msg_base_offset: 0,
            batch_size: 3,
            success: true,
            ..DispatchRequest::default()
        });

        store.put_consume_queue(topic.clone(), queue_id, ArcConsumeQueue::new(Box::new(batch_queue)));

        let bytes = crate::runtime::test_runtime_owner().block_on(store.get(&topic, queue_id, 0));

        assert_eq!(bytes.len(), batch_consume_queue::CQ_STORE_UNIT_SIZE as usize);
        let mut bytes = bytes;
        assert_eq!(bytes.get_i64(), 100);
        assert_eq!(bytes.get_i32(), 32);
        assert_eq!(bytes.get_i64(), 7);
        assert_eq!(bytes.get_i64(), 1_000);
        assert_eq!(bytes.get_i64(), 0);
        assert_eq!(bytes.get_i16(), 3);
    }
}
