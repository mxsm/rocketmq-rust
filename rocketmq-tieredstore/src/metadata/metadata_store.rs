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

use crate::file::FileSegmentType;
use crate::provider::TieredStoreProvider;
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;

use parking_lot::RwLock;
use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio::fs;

use crate::config::TieredStoreConfig;
use crate::error;
use crate::file::index_file_segment::DEFAULT_INDEX_FILE_PATH;
use crate::file::TieredIndexEntry;
use crate::index::IndexObject;
use crate::metadata::FileSegmentMetadata;
use crate::metadata::TopicMetadata;
use crate::metadata::TopicQueueMetadata;
use crate::provider::TieredProviderDescriptor;
use crate::provider::TieredProviderPersistence;
use crate::runtime::PersistenceOperation;

#[cfg(feature = "serde")]
const METADATA_FORMAT: &str = "rocketmq-tiered-metadata";
#[cfg(feature = "serde")]
const METADATA_VERSION: u32 = 2;
#[cfg(feature = "serde")]
const NAMESPACED_VERSION: u32 = 3;

#[cfg(feature = "serde")]
fn legacy_version() -> u32 {
    1
}

type SyncFuture = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), StoreError>> + Send>>;
type SyncSegment = dyn Fn(String) -> SyncFuture + Send + Sync;

#[cfg_attr(feature = "serde", derive(serde::Deserialize, serde::Serialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
#[derive(Debug, Clone, PartialEq, Eq)]
struct PersistedProviderContract {
    id: String,
    config_version: u32,
    format: Option<String>,
    version: Option<u32>,
}

impl From<TieredProviderDescriptor> for PersistedProviderContract {
    fn from(descriptor: TieredProviderDescriptor) -> Self {
        let (format, version) = match descriptor.persistence() {
            TieredProviderPersistence::Ephemeral => (None, None),
            TieredProviderPersistence::Stable { format, version } => (Some(format.to_owned()), Some(version)),
        };
        Self {
            id: descriptor.id().to_owned(),
            config_version: descriptor.config_version(),
            format,
            version,
        }
    }
}

#[allow(async_fn_in_trait)]
pub trait TieredMetadataStore: Send + Sync {
    async fn load(&self) -> Result<(), StoreError>;

    async fn persist(&self) -> Result<(), StoreError>;

    async fn destroy(&self) -> Result<(), StoreError>;

    async fn get_topic(&self, topic: &str) -> Result<Option<TopicMetadata>, StoreError>;

    async fn upsert_topic(&self, metadata: TopicMetadata) -> Result<(), StoreError>;

    async fn delete_topic(&self, topic: &str) -> Result<(), StoreError>;

    async fn get_queue(&self, topic: &str, queue_id: i32) -> Result<Option<TopicQueueMetadata>, StoreError>;

    async fn list_queues(&self) -> Result<Vec<TopicQueueMetadata>, StoreError>;

    async fn upsert_queue(&self, metadata: TopicQueueMetadata) -> Result<(), StoreError>;

    async fn delete_queue(&self, topic: &str, queue_id: i32) -> Result<(), StoreError>;

    async fn list_file_segments(&self, topic: &str, queue_id: i32) -> Result<Vec<FileSegmentMetadata>, StoreError>;

    async fn list_all_file_segments(&self) -> Result<Vec<FileSegmentMetadata>, StoreError>;

    async fn upsert_file_segment(&self, metadata: FileSegmentMetadata) -> Result<(), StoreError>;

    async fn mark_file_segment_deleted(&self, path: &str, base_offset: u64) -> Result<(), StoreError>;
}

// Keep the public queue type and all existing JSON keys unchanged. Older
// snapshots have no explicit ends and recover from their remaining segments.
#[cfg_attr(feature = "serde", derive(serde::Deserialize, serde::Serialize))]
#[derive(Debug, Clone)]
struct PersistedQueue {
    #[cfg_attr(feature = "serde", serde(flatten))]
    queue: TopicQueueMetadata,
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "Option::is_none"))]
    consume_queue_end: Option<i64>,
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "Option::is_none"))]
    commit_log_end: Option<u64>,
    // Sparse, half-open queue offset ranges. Old snapshots have no gaps.
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "Vec::is_empty"))]
    gaps: Vec<[i64; 2]>,
    /// End of this history in the last snapshot that reached the disk.
    #[cfg_attr(feature = "serde", serde(skip))]
    durable_end: Option<i64>,
    /// Revision that started this history. A snapshot taken before a rewind
    /// or a deletion must not vouch for the rows that replaced it.
    #[cfg_attr(feature = "serde", serde(skip))]
    since: u64,
}

impl PersistedQueue {
    fn new(queue: TopicQueueMetadata, since: u64) -> Self {
        Self {
            queue,
            consume_queue_end: None,
            commit_log_end: None,
            gaps: Vec::new(),
            durable_end: None,
            since,
        }
    }

    fn end(&self) -> i64 {
        self.queue.max_offset.max(self.gaps.last().map_or(0, |gap| gap[1]))
    }

    fn replace(&mut self, queue: TopicQueueMetadata, revision: u64) {
        self.queue = queue;
        if self.durable_end.is_some_and(|durable| self.end() < durable) {
            self.durable_end = None;
            self.since = revision;
        }
    }
}

#[cfg_attr(feature = "serde", derive(serde::Deserialize, serde::Serialize))]
#[cfg_attr(feature = "serde", serde(default, rename_all = "camelCase"))]
#[derive(Debug, Clone)]
struct MetadataState {
    #[cfg(feature = "serde")]
    format: String,
    #[cfg(feature = "serde")]
    #[serde(default = "legacy_version")]
    version: u32,
    #[cfg(feature = "serde")]
    provider: Option<PersistedProviderContract>,
    topics: HashMap<String, TopicMetadata>,
    queues: HashMap<String, PersistedQueue>,
    segments: HashMap<String, FileSegmentMetadata>,
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "Vec::is_empty"))]
    index_objects: Vec<IndexObject>,
    // Retain the old map only until its index generation is published.
    #[cfg_attr(feature = "serde", serde(default, skip_serializing_if = "HashMap::is_empty"))]
    index: HashMap<String, Vec<TieredIndexEntry>>,
    #[cfg_attr(feature = "serde", serde(skip))]
    revision: u64,
    #[cfg_attr(feature = "serde", serde(skip))]
    pending_sync: HashMap<String, u64>,
}

impl MetadataState {
    fn upsert_topic(&mut self, metadata: TopicMetadata) {
        self.topics.insert(metadata.topic.clone(), metadata);
        self.revision += 1;
    }

    fn new(provider: Option<PersistedProviderContract>) -> Self {
        #[cfg(not(feature = "serde"))]
        let _ = provider;
        Self {
            #[cfg(feature = "serde")]
            format: METADATA_FORMAT.to_owned(),
            #[cfg(feature = "serde")]
            version: METADATA_VERSION,
            #[cfg(feature = "serde")]
            provider,
            topics: HashMap::new(),
            queues: HashMap::new(),
            segments: HashMap::new(),
            index: HashMap::new(),
            index_objects: Vec::new(),
            revision: 0,
            pending_sync: HashMap::new(),
        }
    }
}

impl Default for MetadataState {
    fn default() -> Self {
        Self::new(None)
    }
}

pub struct JsonMetadataStore {
    path: PathBuf,
    state: Arc<RwLock<MetadataState>>,
    expected_provider: Option<PersistedProviderContract>,
    persist_lock: Arc<tokio::sync::Mutex<()>>,
    successful_persists: Arc<AtomicU64>,
    flushed: Arc<AtomicU64>,
    sync_segment: OnceLock<Arc<SyncSegment>>,
    persistence: Option<PersistenceOperation>,
    #[cfg(all(test, feature = "serde"))]
    commit_gate: Option<Arc<CommitGate>>,
}

#[cfg(all(test, feature = "serde"))]
#[derive(Default)]
struct CommitGate {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}

impl JsonMetadataStore {
    /// Publish an in-memory change in the same revision stream as queue updates.
    /// The Broker publishes topic snapshots synchronously. Only the periodic
    /// checkpoint performs I/O.
    pub(crate) fn update_topic_retention(&self, topic: &str, reserve_hours: i64) {
        let millis = if reserve_hours > 0 {
            reserve_hours.saturating_mul(3_600_000)
        } else {
            reserve_hours
        };
        let mut state = self.state.write();
        let previous = state.topics.get(topic);
        if previous.is_some_and(|record| record.reserve_time_millis == millis) {
            return;
        }
        let record = TopicMetadata {
            topic_id: previous.map_or(0, |record| record.topic_id),
            topic: topic.to_owned(),
            reserve_time_millis: millis,
            status: previous.map_or(0, |record| record.status),
            update_timestamp: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |time| i64::try_from(time.as_millis()).unwrap_or(i64::MAX)),
        };
        state.upsert_topic(record);
    }

    pub(crate) fn retention_cutoff(&self, topic: &str, now: i64, global: std::time::Duration) -> i64 {
        let retention = self
            .state
            .read()
            .topics
            .get(topic)
            .map(|record| record.reserve_time_millis)
            .filter(|millis| *millis > 0)
            .unwrap_or_else(|| i64::try_from(global.as_millis()).unwrap_or(i64::MAX));
        now.saturating_sub(retention)
    }

    pub(crate) fn bind_provider<P: TieredStoreProvider>(&self, provider: &P) {
        self.sync_segment.get_or_init(|| {
            let provider = provider.clone();
            Arc::new(move |path| {
                let provider = provider.clone();
                Box::pin(async move { provider.sync(StoreOperation::AppendDerived, path).await })
            })
        });
    }

    /// Sync dirty segments before publishing the durable queue ends.
    pub async fn flush(&self) -> Result<(), StoreError> {
        if self.state.read().revision == self.flushed.load(Ordering::Acquire) {
            return Ok(());
        }
        let flushed = self.flushed.clone();
        let sync_segment = self.sync_segment.get().cloned();
        let path = self.path.clone();
        let persist_lock = self.persist_lock.clone();
        let state = self.state.clone();
        #[cfg(feature = "serde")]
        let successful_persists = self.successful_persists.clone();
        #[cfg(all(test, feature = "serde"))]
        let commit_gate = self.commit_gate.clone();
        let write = async move {
            let _persist_guard = persist_lock.lock().await;
            // Recheck after queuing. Concurrent callers share a completed
            // generation, while intervening writes get a subsequent snapshot.
            let snapshot = {
                let current = state.read();
                if current.revision == flushed.load(Ordering::Acquire) {
                    return Ok(());
                }
                current.clone()
            };
            if let Some(sync) = sync_segment {
                let mut paths: Vec<_> = snapshot.pending_sync.keys().collect();
                paths.sort_unstable_by_key(|path| path.contains("/consumequeue/"));
                for path in paths {
                    sync(path.clone()).await?;
                }
            }
            let Some(parent) = path.parent() else {
                return Err(error::internal_failure(StoreOperation::AppendDerived));
            };
            fs::create_dir_all(parent)
                .await
                .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?;

            #[cfg(feature = "serde")]
            {
                let data = serde_json::to_vec(&snapshot)
                    .map_err(|source| error::write_failed(StoreOperation::AppendDerived, source))?;
                let tmp_path = path.with_extension("json.tmp");
                fs::write(&tmp_path, data)
                    .await
                    .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?;
                fs::OpenOptions::new()
                    .write(true)
                    .open(&tmp_path)
                    .await
                    .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?
                    .sync_all()
                    .await
                    .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?;
                #[cfg(all(test, feature = "serde"))]
                if let Some(gate) = commit_gate {
                    gate.entered.notify_one();
                    gate.release.notified().await;
                }
                fs::rename(&tmp_path, &path)
                    .await
                    .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?;
                #[cfg(unix)]
                fs::File::open(parent)
                    .await
                    .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?
                    .sync_all()
                    .await
                    .map_err(|source| error::io_failed(StoreOperation::AppendDerived, source))?;
                successful_persists.fetch_add(1, Ordering::Relaxed);
            }

            // A failed sync/replace leaves every generation pending.
            let mut current = state.write();
            current.pending_sync.retain(|_, revision| *revision > snapshot.revision);
            for (key, saved) in &snapshot.queues {
                if let Some(row) = current.queues.get_mut(key).filter(|row| row.since == saved.since) {
                    row.durable_end = Some(saved.end());
                }
            }
            flushed.store(snapshot.revision, Ordering::Release);
            Ok(())
        };
        match &self.persistence {
            Some(persistence) => persistence.run(write).await,
            None => write.await,
        }
    }

    #[cfg(feature = "serde")]
    fn decode_state(&self, data: &[u8], max_version: u32) -> Result<MetadataState, StoreError> {
        let mut state = serde_json::from_slice::<MetadataState>(data)
            .map_err(|source| error::state_corrupted_source(StoreOperation::Load, source))?;
        if state.format != METADATA_FORMAT || !(1..=max_version).contains(&state.version) {
            return Err(error::state_corrupted(StoreOperation::Load));
        }
        match (&state.provider, &self.expected_provider) {
            (Some(stored), Some(expected)) if stored != expected => {
                return Err(error::state_corrupted(StoreOperation::Load));
            }
            (None, Some(expected)) => state.provider = Some(expected.clone()),
            _ => {}
        }
        state.version = state.version.max(METADATA_VERSION);
        for row in state.queues.values_mut() {
            row.durable_end = Some(row.end());
        }
        Ok(state)
    }

    pub(crate) fn validate_legacy(&self, data: &[u8]) -> Result<(), StoreError> {
        #[cfg(feature = "serde")]
        self.decode_state(data, METADATA_VERSION)?;
        #[cfg(not(feature = "serde"))]
        let _ = data;
        Ok(())
    }

    pub(crate) async fn publish_layout(&self) -> Result<(), StoreError> {
        #[cfg(feature = "serde")]
        {
            let mut state = self.state.write();
            if state.version != NAMESPACED_VERSION {
                state.version = NAMESPACED_VERSION;
                state.revision += 1;
            }
        }
        self.flush().await
    }

    pub fn new(config: Arc<TieredStoreConfig>) -> Self {
        Self::new_with_provider_descriptor(config, None)
    }

    pub fn new_with_provider_descriptor(
        config: Arc<TieredStoreConfig>,
        provider_descriptor: Option<TieredProviderDescriptor>,
    ) -> Self {
        let expected_provider = provider_descriptor.map(PersistedProviderContract::from);
        Self {
            path: config
                .store_path_root_dir
                .join("config")
                .join("tieredStoreMetadata.json"),
            state: Arc::new(RwLock::new(MetadataState::new(expected_provider.clone()))),
            expected_provider,
            persist_lock: Arc::new(tokio::sync::Mutex::new(())),
            successful_persists: Arc::new(AtomicU64::new(0)),
            flushed: Arc::new(AtomicU64::new(0)),
            sync_segment: OnceLock::new(),
            persistence: None,
            #[cfg(all(test, feature = "serde"))]
            commit_gate: None,
        }
    }

    pub(crate) fn with_task_group(mut self, task_group: TaskGroup) -> Self {
        self.persistence = Some(PersistenceOperation::new(task_group));
        self
    }

    pub(crate) async fn drain_pending_writes(&self) -> Result<(), StoreError> {
        if let Some(persistence) = &self.persistence {
            persistence.drain().await?;
        }
        Ok(())
    }

    /// Returns metadata snapshots this store instance successfully replaced on disk.
    pub fn successful_persist_count(&self) -> u64 {
        self.successful_persists.load(Ordering::Relaxed)
    }

    pub(crate) async fn purge_topic(&self, topic: &str) -> Result<(), StoreError> {
        {
            let prefix = format!("{topic}/");
            let mut state = self.state.write();
            state.revision += 1;
            state.pending_sync.retain(|path, _| !path.starts_with(&prefix));
            state.topics.remove(topic);
            state.queues.retain(|_, record| record.queue.topic != topic);
            state.segments.retain(|_, segment| !segment.path.starts_with(&prefix));
        }
        self.persist().await
    }

    pub(crate) fn index_catalog(&self) -> Vec<IndexObject> {
        self.state.read().index_objects.clone()
    }

    pub(crate) fn index_objects(&self) -> Vec<IndexObject> {
        self.state
            .read()
            .index_objects
            .iter()
            .filter(|o| !o.path.starts_with(DEFAULT_INDEX_FILE_PATH))
            .cloned()
            .collect()
    }

    pub(crate) fn legacy_index(&self) -> Option<IndexObject> {
        self.state
            .read()
            .index_objects
            .iter()
            .find(|o| o.path.starts_with(DEFAULT_INDEX_FILE_PATH))
            .cloned()
    }

    pub(crate) async fn forget_index(&self, path: &str) -> Result<(), StoreError> {
        {
            let mut state = self.state.write();
            state.index_objects.retain(|o| o.path != path);
            state.revision += 1;
        }
        self.flush().await
    }

    pub(crate) fn longest_retention(&self, global: std::time::Duration) -> i64 {
        let millis = i64::try_from(global.as_millis()).unwrap_or(i64::MAX);
        self.state
            .read()
            .topics
            .values()
            .map(|record| record.reserve_time_millis)
            .fold(millis, i64::max)
    }

    pub(crate) async fn publish_index(&self, object: &IndexObject) -> Result<(), StoreError> {
        {
            let mut state = self.state.write();
            if let Some(previous) = state.index_objects.iter().find(|o| o.path == object.path) {
                if previous != object {
                    return Err(error::state_corrupted(StoreOperation::AppendDerived));
                }
            } else {
                state.index_objects.push(object.clone());
                state.revision += 1;
            }
        }
        self.flush().await
    }

    pub(crate) fn topic_names(&self) -> std::collections::HashSet<String> {
        let state = self.state.read();
        state
            .topics
            .keys()
            .map(String::as_str)
            .chain(state.queues.values().map(|record| record.queue.topic.as_str()))
            .chain(
                state
                    .segments
                    .values()
                    .filter_map(|segment| segment.path.split_once('/').map(|(topic, _)| topic)),
            )
            .map(str::to_owned)
            .collect()
    }

    /// Synchronous access to a committed queue for in-process handle reload.
    pub(crate) fn committed_queue(&self, topic: &str, id: i32) -> Option<(TopicQueueMetadata, u64)> {
        let state = self.state.read();
        let record = state.queues.get(&Self::queue_key(topic, id))?;
        Some((record.queue.clone(), record.commit_log_end?))
    }

    pub(crate) fn queue_segments(&self, topic: &str, queue_id: i32) -> Vec<FileSegmentMetadata> {
        let queue_prefix = format!("{topic}/{queue_id}/");
        let mut segments = self
            .state
            .read()
            .segments
            .values()
            .filter(|segment| segment.path.starts_with(&queue_prefix))
            .cloned()
            .collect::<Vec<_>>();
        segments.sort_by_key(|segment| (segment.segment_type, segment.base_offset));
        segments
    }

    pub(crate) fn queue_ends(&self, topic: &str, queue_id: i32) -> (i64, u64) {
        self.state
            .read()
            .queues
            .get(&Self::queue_key(topic, queue_id))
            .map(|record| {
                (
                    record.consume_queue_end.unwrap_or(record.queue.max_offset),
                    record.commit_log_end.unwrap_or(0),
                )
            })
            .unwrap_or_default()
    }

    /// Keep a notified but empty queue discoverable across a restart. An
    /// in-flight checkpoint must never replace a worker's newer queue end.
    pub(crate) fn register_pull_queue(&self, topic: &str, queue_id: i32, start: i64) -> i64 {
        let key = Self::queue_key(topic, queue_id);
        let mut state = self.state.write();
        if let Some(record) = state.queues.get(&key) {
            return record.consume_queue_end.unwrap_or(record.queue.max_offset);
        }
        let queue = TopicQueueMetadata {
            topic: topic.to_owned(),
            queue_id,
            min_offset: start,
            max_offset: start,
            update_timestamp: rocketmq_runtime::common::time_utils::current_millis() as i64,
        };
        state.revision += 1;
        let row = PersistedQueue::new(queue, state.revision);
        state.queues.insert(key, row);
        start
    }

    /// Queue ends in the last snapshot on disk, including recorded gaps.
    /// This performs no I/O. A queue without a durable end is left out.
    pub(crate) fn durable_queues(&self) -> Vec<TopicQueueMetadata> {
        self.state
            .read()
            .queues
            .values()
            .filter_map(|row| {
                Some(TopicQueueMetadata {
                    max_offset: row.durable_end?,
                    ..row.queue.clone()
                })
            })
            .collect()
    }

    pub(crate) fn queue_gap_summary(&self, topic: &str, queue_id: i32) -> (u64, i64) {
        self.state
            .read()
            .queues
            .get(&Self::queue_key(topic, queue_id))
            .map_or((0, 0), |row| {
                (row.gaps.len() as u64, row.gaps.last().map_or(0, |range| range[1]))
            })
    }

    pub(crate) fn record_queue_gap(&self, topic: &str, queue_id: i32, start: i64, end: i64) -> Result<u64, StoreError> {
        let mut state = self.state.write();
        let row = state
            .queues
            .get_mut(&Self::queue_key(topic, queue_id))
            .ok_or_else(|| error::state_corrupted(StoreOperation::AppendDerived))?;
        match row.gaps.last_mut() {
            Some(last) if last[1] >= start => last[1] = last[1].max(end),
            _ => row.gaps.push([start, end]),
        }
        let count = row.gaps.len() as u64;
        state.revision += 1;
        Ok(count)
    }

    pub(crate) async fn persist_queue_ends(
        &self,
        queue: TopicQueueMetadata,
        commit_log_end: u64,
    ) -> Result<(), StoreError> {
        let key = Self::queue_key(&queue.topic, queue.queue_id);
        let mut state = self.state.write();
        state.revision += 1;
        let revision = state.revision;
        let end = queue.max_offset;
        let row = match state.queues.entry(key) {
            Entry::Occupied(row) => {
                let row = row.into_mut();
                row.replace(queue, revision);
                row
            }
            Entry::Vacant(slot) => slot.insert(PersistedQueue::new(queue, revision)),
        };
        row.consume_queue_end = Some(end);
        row.commit_log_end = Some(commit_log_end);
        Ok(())
    }

    /// Publish a shortened logical suffix and both queue ends as one
    /// revision. A periodic checkpoint must never see half of a rewind.
    pub(crate) fn rewind_queue(&self, queue: TopicQueueMetadata, log_end: u64, sealed: Vec<FileSegmentMetadata>) {
        let mut state = self.state.write();
        let key = Self::queue_key(&queue.topic, queue.queue_id);
        for segment in sealed {
            let id = Self::segment_key(&segment.path, segment.base_offset);
            state.segments.insert(id, segment);
        }
        let mut gaps = state.queues.remove(&key).map(|old| old.gaps).unwrap_or_default();
        gaps.retain(|gap| gap[0] < queue.max_offset);
        if let Some(last) = gaps.last_mut() {
            last[1] = last[1].min(queue.max_offset);
        }
        state.revision += 1;
        let mut row = PersistedQueue::new(queue, state.revision);
        row.consume_queue_end = Some(row.queue.max_offset);
        row.commit_log_end = Some(log_end);
        row.gaps = gaps;
        state.queues.insert(key, row);
    }

    pub(crate) async fn purge_deleted_segments(&self) -> Result<(), StoreError> {
        let changed = {
            let mut state = self.state.write();
            let before = state.segments.len();
            state
                .segments
                .retain(|_, segment| segment.status != crate::file::FileSegmentStatus::Deleted);
            let changed = before != state.segments.len();
            if changed {
                state.revision += 1;
            }
            changed
        };
        if changed {
            self.persist().await?;
        }
        Ok(())
    }

    fn queue_key(topic: &str, queue_id: i32) -> String {
        format!("{topic}@{queue_id}")
    }

    fn segment_key(path: &str, base_offset: u64) -> String {
        format!("{path}@{base_offset:020}")
    }

    pub(crate) fn legacy_entries(&self) -> Vec<TieredIndexEntry> {
        self.state.read().index.values().flatten().cloned().collect()
    }

    /// Publish the migration and retire the old JSON entries in a single checkpoint.
    pub(crate) async fn migrate_legacy_index(&self, objects: Vec<IndexObject>) -> Result<(), StoreError> {
        let (previous, legacy) = {
            let mut state = self.state.write();
            if objects.is_empty() && state.index.is_empty() {
                return Ok(());
            }
            let previous = state.index_objects.len();
            state.index_objects.extend(objects);
            state.revision += 1;
            (previous, std::mem::take(&mut state.index))
        };
        if let Err(error) = self.flush().await {
            let mut state = self.state.write();
            state.index = legacy;
            state.index_objects.truncate(previous);
            state.revision += 1;
            return Err(error);
        }
        Ok(())
    }
}

impl TieredMetadataStore for JsonMetadataStore {
    async fn load(&self) -> Result<(), StoreError> {
        if !metadata_exists(fs::metadata(&self.path).await)? {
            return Ok(());
        }

        #[cfg(feature = "serde")]
        {
            let data = fs::read(&self.path)
                .await
                .map_err(|source| error::io_failed(StoreOperation::Load, source))?;
            let state = self.decode_state(&data, NAMESPACED_VERSION)?;
            *self.state.write() = state;
            self.flushed.store(0, Ordering::Release);
        }

        Ok(())
    }

    async fn persist(&self) -> Result<(), StoreError> {
        // Explicit initialization must materialize an empty snapshot for
        // upgrade readers. A clean periodic flush still performs no I/O.
        let initial = self.state.read().revision == 0;
        if initial && !metadata_exists(fs::metadata(&self.path).await)? {
            let mut state = self.state.write();
            state.revision = state.revision.max(1);
        }
        self.flush().await
    }

    async fn destroy(&self) -> Result<(), StoreError> {
        *self.state.write() = MetadataState::new(self.expected_provider.clone());
        self.flushed.store(0, Ordering::Release);
        Ok(())
    }

    async fn get_topic(&self, topic: &str) -> Result<Option<TopicMetadata>, StoreError> {
        Ok(self.state.read().topics.get(topic).cloned())
    }

    async fn upsert_topic(&self, metadata: TopicMetadata) -> Result<(), StoreError> {
        self.state.write().upsert_topic(metadata);
        Ok(())
    }

    async fn delete_topic(&self, topic: &str) -> Result<(), StoreError> {
        {
            let mut state = self.state.write();
            state.topics.remove(topic);
            state.revision += 1;
        }
        self.persist().await
    }

    async fn get_queue(&self, topic: &str, queue_id: i32) -> Result<Option<TopicQueueMetadata>, StoreError> {
        Ok(self
            .state
            .read()
            .queues
            .get(&Self::queue_key(topic, queue_id))
            .map(|record| record.queue.clone()))
    }

    async fn list_queues(&self) -> Result<Vec<TopicQueueMetadata>, StoreError> {
        Ok(self
            .state
            .read()
            .queues
            .values()
            .map(|record| record.queue.clone())
            .collect())
    }

    async fn upsert_queue(&self, metadata: TopicQueueMetadata) -> Result<(), StoreError> {
        let key = Self::queue_key(&metadata.topic, metadata.queue_id);
        {
            let mut state = self.state.write();
            state.revision += 1;
            let revision = state.revision;
            match state.queues.entry(key) {
                Entry::Occupied(mut row) => row.get_mut().replace(metadata, revision),
                Entry::Vacant(slot) => {
                    slot.insert(PersistedQueue::new(metadata, revision));
                }
            }
        }
        Ok(())
    }

    async fn delete_queue(&self, topic: &str, queue_id: i32) -> Result<(), StoreError> {
        {
            let mut state = self.state.write();
            state.queues.remove(&Self::queue_key(topic, queue_id));
            state.revision += 1;
        }
        self.persist().await
    }

    async fn list_file_segments(&self, topic: &str, queue_id: i32) -> Result<Vec<FileSegmentMetadata>, StoreError> {
        Ok(self.queue_segments(topic, queue_id))
    }

    async fn list_all_file_segments(&self) -> Result<Vec<FileSegmentMetadata>, StoreError> {
        let mut segments = self.state.read().segments.values().cloned().collect::<Vec<_>>();
        segments.sort_by_key(|segment| (segment.path.clone(), segment.segment_type, segment.base_offset));
        Ok(segments)
    }

    async fn upsert_file_segment(&self, metadata: FileSegmentMetadata) -> Result<(), StoreError> {
        let mut state = self.state.write();
        let key = Self::segment_key(&metadata.path, metadata.base_offset);
        let previous = state.segments.get(&key);
        if previous == Some(&metadata) {
            return Ok(());
        }
        let changed = metadata.size != 0
            && metadata.segment_type != FileSegmentType::Index
            && previous.is_none_or(|old| old.size != metadata.size);
        state.revision += 1;
        if changed {
            let revision = state.revision;
            state.pending_sync.insert(metadata.path.clone(), revision);
        }
        state.segments.insert(key, metadata);
        Ok(())
    }

    async fn mark_file_segment_deleted(&self, path: &str, base_offset: u64) -> Result<(), StoreError> {
        {
            let mut state = self.state.write();
            if let Some(segment) = state.segments.get_mut(&Self::segment_key(path, base_offset)) {
                segment.status = crate::file::FileSegmentStatus::Deleted;
                state.pending_sync.remove(path);
                state.revision += 1;
            }
        }
        self.flush().await
    }
}

fn metadata_exists(result: std::io::Result<std::fs::Metadata>) -> Result<bool, StoreError> {
    match result {
        Ok(_) => Ok(true),
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(source) => Err(error::io_failed(StoreOperation::Load, source)),
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "serde")]
    use std::future::Future;
    use std::sync::Arc;

    use rocketmq_store_api::StoreError;

    use crate::config::TieredStoreConfig;
    #[cfg(feature = "serde")]
    use crate::file::FileSegmentType;
    #[cfg(feature = "serde")]
    use crate::metadata::FileSegmentMetadata;
    use crate::metadata::JsonMetadataStore;
    use crate::metadata::TieredMetadataStore;
    use crate::metadata::TopicMetadata;
    #[cfg(feature = "serde")]
    use crate::metadata::TopicQueueMetadata;

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn topic_retention_persists_hours_without_changing_identity_or_dirtying_duplicate_updates(
    ) -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..Default::default()
        });
        let store = JsonMetadataStore::new(config.clone());
        store
            .upsert_topic(TopicMetadata {
                topic: "Orders".into(),
                topic_id: 9,
                status: 3,
                reserve_time_millis: -1,
                update_timestamp: 0,
            })
            .await?;
        store.update_topic_retention("Orders", 2);
        store.update_topic_retention("Overflow", i64::MAX);
        store.update_topic_retention("Default", -1);
        store.flush().await?;
        store.update_topic_retention("Orders", 2);
        store.flush().await?;
        assert_eq!(store.successful_persist_count(), 1);
        let restored = JsonMetadataStore::new(config);
        restored.load().await?;
        let topic = restored.get_topic("Orders").await?.unwrap();
        assert_eq!(
            (topic.topic_id, topic.status, topic.reserve_time_millis),
            (9, 3, 7_200_000)
        );
        assert_eq!(
            restored.get_topic("Overflow").await?.unwrap().reserve_time_millis,
            i64::MAX
        );
        assert_eq!(restored.get_topic("Default").await?.unwrap().reserve_time_millis, -1);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn checkpoint_coalesces_concurrent_flushes_without_losing_dirty_updates() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..Default::default()
        });
        let mut store = JsonMetadataStore::new(config.clone());
        let gate = Arc::new(super::CommitGate::default());
        store.commit_gate = Some(gate.clone());
        let mut topic = TopicMetadata {
            topic_id: 1,
            topic: "Concurrent".into(),
            reserve_time_millis: 1000,
            status: 0,
            update_timestamp: 1,
        };
        store.upsert_topic(topic.clone()).await?;
        let first = store.flush();
        let during = async {
            gate.entered.notified().await;
            topic.update_timestamp = 2;
            store.upsert_topic(topic.clone()).await?;
            gate.release.notify_one();
            let release = async {
                gate.entered.notified().await;
                assert_eq!(store.successful_persist_count(), 1);
                gate.release.notify_one();
            };
            let (a, b, c, _) = tokio::join!(store.flush(), store.flush(), store.flush(), release);
            a.and(b).and(c)
        };
        let (first, rest) = tokio::join!(first, during);
        first?;
        rest?;
        assert_eq!(store.successful_persist_count(), 2);
        let reloaded = JsonMetadataStore::new(config);
        reloaded.load().await?;
        assert_eq!(reloaded.get_topic("Concurrent").await?, Some(topic));
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn durable_queue_ends_follow_completed_checkpoints_of_the_same_history() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..Default::default()
        });
        let mut store = JsonMetadataStore::new(config.clone());
        let gate = Arc::new(super::CommitGate::default());
        store.commit_gate = Some(gate.clone());
        let queue = |max_offset| TopicQueueMetadata {
            topic: "Orders".into(),
            queue_id: 0,
            min_offset: 0,
            max_offset,
            update_timestamp: 1,
        };
        let ends = |store: &JsonMetadataStore| store.durable_queues().iter().map(|q| q.max_offset).collect::<Vec<_>>();

        store.persist_queue_ends(queue(10), 100).await?;
        assert!(ends(&store).is_empty());
        assert_eq!(store.successful_persist_count(), 0);
        gate.release.notify_one();
        store.flush().await?;
        assert_eq!(ends(&store), [10]);

        // Later progress stays invisible, and neither a rewind nor a new
        // topic with the same name inherits the end of an older snapshot.
        store.persist_queue_ends(queue(20), 200).await?;
        store.record_queue_gap("Orders", 0, 20, 25)?;
        assert_eq!(ends(&store), [10]);
        for recreate in [false, true] {
            gate.entered.notified().await;
            let change = async {
                gate.entered.notified().await;
                if recreate {
                    store.state.write().queues.clear();
                } else {
                    store.rewind_queue(queue(5), 50, Vec::new());
                }
                store.persist_queue_ends(queue(30), 300).await?;
                gate.release.notify_one();
                Ok::<_, StoreError>(())
            };
            let (saved, changed) = tokio::join!(store.flush(), change);
            saved?;
            changed?;
            assert!(ends(&store).is_empty(), "recreate={recreate}");
            gate.release.notify_one();
            store.flush().await?;
            assert_eq!(ends(&store), [30]);
            store.persist_queue_ends(queue(40), 400).await?;
        }

        let reloaded = JsonMetadataStore::new(config);
        reloaded.load().await?;
        assert_eq!(ends(&reloaded), [30]);
        // Recovery can find less data than the snapshot promised.
        reloaded.persist_queue_ends(queue(12), 120).await?;
        reloaded.persist_queue_ends(queue(30), 300).await?;
        assert!(ends(&reloaded).is_empty());
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn checkpoint_upgrades_unversioned_pretty_json_and_ignores_unknown_fields() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let store = JsonMetadataStore::new(Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..Default::default()
        }));
        let old = serde_json::json!({"queues":{"A@1":{"topic":"A","queue_id":1,"min_offset":2,"max_offset":6,"update_timestamp":77}},"indexEntries":[{"unknown":1}],"future":true});
        std::fs::create_dir_all(root.path().join("config")).unwrap();
        std::fs::write(&store.path, serde_json::to_vec_pretty(&old).unwrap()).unwrap();
        store.load().await?;
        assert_eq!(store.queue_ends("A", 1), (6, 0));
        store.delete_queue("A", 1).await?;
        let bytes = std::fs::read(&store.path).unwrap();
        assert!(!bytes.contains(&b'\n'));
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["version"], 2);
        assert!(json.get("indexEntries").is_none());
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn checkpoint_syncs_both_segments_before_publishing_the_queue_end() -> Result<(), StoreError> {
        use crate::provider::TieredStoreProvider;
        use rocketmq_store_api::StoreOperation;

        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..Default::default()
        });
        let mut metadata = JsonMetadataStore::new(config.clone());
        let gate = Arc::new(super::CommitGate::default());
        metadata.commit_gate = Some(gate.clone());
        let provider = crate::provider::MemoryProvider::default();
        let recorded = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let observed = recorded.clone();
        let path = metadata.path.clone();
        let checkpoint = path.with_file_name("tieredDispatchProgress.bin");
        let sync_provider = provider.clone();
        metadata.sync_segment.get_or_init(|| {
            Arc::new(move |name| {
                let provider = sync_provider.clone();
                let observed = observed.clone();
                assert!(!path.exists() && !path.with_extension("json.tmp").exists());
                Box::pin(async move {
                    provider.sync(StoreOperation::AppendDerived, name.clone()).await?;
                    observed.lock().push(name);
                    Ok(())
                })
            })
        });
        let metadata = Arc::new(metadata);
        let file = crate::file::TieredFlatFile::new("Order".into(), 0, config.clone(), metadata.clone(), provider);
        file.append_commit_log(bytes::Bytes::from_static(b"data"), 1).await?;
        file.append_consume_queue(
            0,
            crate::file::ConsumeQueueUnit {
                commit_log_offset: 0,
                size: 4,
                tags_code: 1,
            },
            1,
        )
        .await?;
        file.commit().await?;
        let verify = async {
            gate.entered.notified().await;
            assert_eq!(
                recorded.lock().as_slice(),
                [
                    "Order/0/commitlog/00000000000000000000",
                    "Order/0/consumequeue/00000000000000000000"
                ]
            );
            assert!(!checkpoint.exists() && !metadata.path.exists());
            gate.release.notify_one();
        };
        let (result, ()) = tokio::join!(metadata.flush(), verify);
        result?;
        assert!(!checkpoint.exists());
        let recovered = JsonMetadataStore::new(config);
        recovered.load().await?;
        assert_eq!(recovered.list_queues().await?[0].max_offset, 1);
        assert_eq!(metadata.successful_persist_count(), 1);
        Ok(())
    }

    fn assert_redacted(error: &StoreError, sentinel: &str) {
        assert!(!error.to_string().contains(sentinel));
        assert!(!format!("{error:?}").contains(sentinel));
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn cleanup_loads_legacy_queue_records_without_explicit_end_offsets() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..TieredStoreConfig::default()
        });
        let store = JsonMetadataStore::new(config.clone());
        store
            .upsert_queue(TopicQueueMetadata {
                topic: "Idle".into(),
                queue_id: 3,
                min_offset: 7,
                max_offset: 7,
                update_timestamp: 15,
            })
            .await?;
        store.flush().await?;
        let json: serde_json::Value = serde_json::from_slice(&std::fs::read(&store.path).unwrap()).unwrap();
        let queue = &json["queues"]["Idle@3"];
        assert_eq!(queue["max_offset"], 7);
        assert!(queue.get("consume_queue_end").is_none());
        assert!(queue.get("commit_log_end").is_none());
        let reloaded = JsonMetadataStore::new(config);
        reloaded.load().await?;
        assert_eq!(reloaded.queue_ends("Idle", 3), (7, 0));
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn cancelled_metadata_write_finishes_before_restart() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().expect("metadata cancellation temp dir");
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            ..TieredStoreConfig::default()
        });
        let context = rocketmq_runtime::RuntimeContext::from_current("metadata-cancellation-test");
        let mut store = JsonMetadataStore::new(config.clone()).with_task_group(context.root_group().clone());
        let gate = Arc::new(super::CommitGate::default());
        store.commit_gate = Some(gate.clone());
        let topic = TopicMetadata {
            topic_id: 1,
            topic: "TopicA".to_owned(),
            reserve_time_millis: 10_000,
            status: 0,
            update_timestamp: 100,
        };
        store.upsert_topic(topic.clone()).await?;
        let mut write = Box::pin(store.flush());
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::select! {
                result = &mut write => panic!("write completed before the commit gate: {result:?}"),
                _ = gate.entered.notified() => {}
            }
        })
        .await
        .expect("write should reach the commit gate");

        drop(write);
        context.root_group().cancel();
        let mut drain = Box::pin(store.drain_pending_writes());
        std::future::poll_fn(|cx| {
            assert!(
                drain.as_mut().poll(cx).is_pending(),
                "shutdown must wait for the file replacement"
            );
            std::task::Poll::Ready(())
        })
        .await;
        gate.release.notify_one();
        drain.await?;

        let reloaded = JsonMetadataStore::new(config);
        reloaded.load().await?;
        assert_eq!(reloaded.get_topic("TopicA").await?, Some(topic));
        assert_eq!(store.successful_persist_count(), 1);
        assert!(!store.path.with_extension("json.tmp").exists());
        assert_eq!(context.root_group().task_count(), 0);
        Ok(())
    }

    #[test]
    fn load_preserves_non_not_found_io_source_without_rendering_path() {
        let sentinel = "sensitive-metadata-io-canary";
        let error = super::metadata_exists(Err(std::io::Error::new(std::io::ErrorKind::PermissionDenied, sentinel)))
            .expect_err("metadata stat should fail");

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_IO_FAILED);
        assert_eq!(error.operation(), rocketmq_store_api::StoreOperation::Load);
        assert!(std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<std::io::Error>())
            .is_some());
        assert_redacted(&error, sentinel);
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn load_preserves_json_source_without_rendering_payload() {
        let temp_dir = tempfile::tempdir().expect("temporary directory");
        let sentinel = "sensitive-metadata-json-canary";
        let config_dir = temp_dir.path().join("config");
        tokio::fs::create_dir_all(&config_dir).await.expect("config directory");
        tokio::fs::write(
            config_dir.join("tieredStoreMetadata.json"),
            format!("{{\"{sentinel}\":"),
        )
        .await
        .expect("corrupt metadata");
        let store = JsonMetadataStore::new(Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            ..TieredStoreConfig::default()
        }));

        let error = store.load().await.expect_err("invalid metadata JSON should fail");

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_STATE_CORRUPTED);
        assert_eq!(error.operation(), rocketmq_store_api::StoreOperation::Load);
        assert!(std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<serde_json::Error>())
            .is_some());
        assert_redacted(&error, sentinel);
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn persists_and_loads_metadata() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            ..TieredStoreConfig::default()
        });

        let metadata_store = JsonMetadataStore::new(config.clone());
        let topic_metadata = TopicMetadata {
            topic_id: 1,
            topic: "TopicA".to_owned(),
            reserve_time_millis: 72 * 60 * 60 * 1000,
            status: 0,
            update_timestamp: 100,
        };
        let queue_metadata = TopicQueueMetadata {
            topic: "TopicA".to_owned(),
            queue_id: 0,
            min_offset: 10,
            max_offset: 20,
            update_timestamp: 101,
        };

        metadata_store.upsert_topic(topic_metadata.clone()).await?;
        metadata_store.upsert_queue(queue_metadata.clone()).await?;
        let segment = FileSegmentMetadata::new(
            "TopicA/0/commitlog/00000000000000000000".to_owned(),
            FileSegmentType::CommitLog,
            0,
        );
        metadata_store.upsert_file_segment(segment.clone()).await?;
        assert_eq!(metadata_store.successful_persist_count(), 0);
        metadata_store.flush().await?;
        assert_eq!(metadata_store.successful_persist_count(), 1);

        let reloaded_store = JsonMetadataStore::new(config);
        reloaded_store.load().await?;
        assert_eq!(reloaded_store.successful_persist_count(), 0);

        assert_eq!(reloaded_store.get_topic("TopicA").await?, Some(topic_metadata));
        assert_eq!(reloaded_store.get_queue("TopicA", 0).await?, Some(queue_metadata));
        assert_eq!(reloaded_store.list_file_segments("TopicA", 0).await?.len(), 1);
        assert_eq!(reloaded_store.list_all_file_segments().await?, vec![segment]);
        let json: serde_json::Value = serde_json::from_slice(&std::fs::read(&metadata_store.path).unwrap()).unwrap();
        assert!(json.get("index").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn failed_metadata_replace_does_not_advance_persist_counter() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let blocked_root = temp_dir.path().join("not-a-directory");
        tokio::fs::write(&blocked_root, b"blocked").await.map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let metadata_store = JsonMetadataStore::new(Arc::new(TieredStoreConfig {
            store_path_root_dir: blocked_root,
            ..TieredStoreConfig::default()
        }));

        metadata_store
            .upsert_topic(TopicMetadata {
                topic_id: 1,
                topic: "TopicA".to_owned(),
                reserve_time_millis: 10_000,
                status: 0,
                update_timestamp: 100,
            })
            .await?;
        assert!(metadata_store.flush().await.is_err());
        assert_eq!(metadata_store.successful_persist_count(), 0);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn supports_topic_queue_and_segment_delete_semantics() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            ..TieredStoreConfig::default()
        });
        let metadata_store = JsonMetadataStore::new(config.clone());
        metadata_store
            .upsert_topic(TopicMetadata {
                topic_id: 1,
                topic: "TopicA".to_owned(),
                reserve_time_millis: 10_000,
                status: 0,
                update_timestamp: 100,
            })
            .await?;
        metadata_store
            .upsert_queue(TopicQueueMetadata {
                topic: "TopicA".to_owned(),
                queue_id: 0,
                min_offset: 0,
                max_offset: 2,
                update_timestamp: 101,
            })
            .await?;
        let segment = FileSegmentMetadata::new(
            "TopicA/0/consumequeue/00000000000000000000".to_owned(),
            FileSegmentType::ConsumeQueue,
            0,
        );
        metadata_store.upsert_file_segment(segment.clone()).await?;

        metadata_store.delete_topic("TopicA").await?;
        metadata_store.delete_queue("TopicA", 0).await?;
        metadata_store
            .mark_file_segment_deleted(&segment.path, segment.base_offset)
            .await?;

        let reloaded_store = JsonMetadataStore::new(config);
        reloaded_store.load().await?;

        assert_eq!(reloaded_store.get_topic("TopicA").await?, None);
        assert_eq!(reloaded_store.get_queue("TopicA", 0).await?, None);
        let segments = reloaded_store.list_file_segments("TopicA", 0).await?;
        assert_eq!(segments.len(), 1);
        assert_eq!(segments[0].status, crate::file::FileSegmentStatus::Deleted);
        Ok(())
    }
}
