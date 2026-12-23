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

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use dashmap::DashMap;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;

use crate::config::TieredStoreConfig;
use crate::fetcher::read_ahead_cache::ReadAheadCache;
use crate::file::FileSegmentStatus;
use crate::file::FileSegmentType;
use crate::file::IndexFileSegment;
use crate::file::TieredFlatFile;
use crate::file::TieredIndexEntry;
use crate::index::IndexObject;
use crate::metadata::JsonMetadataStore;
use crate::metadata::TieredMetadataStore;
use crate::provider::TieredProviderCapabilities;
use crate::provider::TieredProviderCapability;
use crate::provider::TieredStoreProvider;
use crate::service::TopicDeletions;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct FlatFileKey {
    topic: String,
    queue_id: i32,
}

/// Per-store cleanup gauges. The error is a bounded catalog code and is
/// retained for diagnosis after a successful pass resets the failure count.
#[derive(Clone, Copy, Debug, Default)]
pub struct CleanupMetrics {
    pub consecutive_failures: u64,
    pub last_error: Option<&'static str>,
}

pub struct TieredFlatFileStore<P>
where
    P: TieredStoreProvider,
{
    config: Arc<TieredStoreConfig>,
    pub(crate) metadata_store: Arc<JsonMetadataStore>,
    provider: P,
    metrics: Arc<TieredStoreMetrics>,
    pub(crate) read_ahead_cache: Arc<ReadAheadCache>,
    files: DashMap<FlatFileKey, Arc<TieredFlatFile<P>>>,
    index_file: IndexFileSegment<P>,
    pub(crate) index: crate::index::LocalIndex<P>,
    cleanup_metrics: parking_lot::Mutex<CleanupMetrics>,
    pub(crate) deletions: Arc<TopicDeletions>,
    capabilities: TieredProviderCapabilities,
    index_updates: tokio::sync::RwLock<()>,
    last_cleanup: AtomicI64,
    deleted_topics: dashmap::DashSet<String>,
}

impl<P> TieredFlatFileStore<P>
where
    P: TieredStoreProvider,
{
    pub fn new(config: Arc<TieredStoreConfig>, metadata_store: Arc<JsonMetadataStore>, provider: P) -> Self {
        Self::new_with_metrics(
            config,
            metadata_store,
            provider,
            Arc::new(TieredStoreMetrics::default()),
        )
    }

    pub fn new_with_metrics(
        config: Arc<TieredStoreConfig>,
        metadata_store: Arc<JsonMetadataStore>,
        provider: P,
        metrics: Arc<TieredStoreMetrics>,
    ) -> Self {
        metadata_store.bind_provider(&provider);
        let read_ahead_cache = Arc::new(ReadAheadCache::configured(&config, metrics.clone()));
        let index_file = IndexFileSegment::with_limits_and_metrics(
            IndexFileSegment::<P>::default_path().to_owned(),
            provider.clone(),
            config.index_file_max_hash_slot_num as usize,
            config.index_file_max_index_num as usize,
            metrics.clone(),
        );
        Self {
            index: crate::index::LocalIndex::new(
                config.clone(),
                provider.clone(),
                metadata_store.clone(),
                metrics.clone(),
            ),
            config,
            metadata_store,
            provider,
            metrics,
            read_ahead_cache,
            files: DashMap::new(),
            index_file,
            cleanup_metrics: parking_lot::Mutex::default(),
            deletions: Arc::default(),
            capabilities: TieredProviderCapabilities::default(),
            index_updates: tokio::sync::RwLock::new(()),
            last_cleanup: AtomicI64::new(i64::MIN),
            deleted_topics: dashmap::DashSet::new(),
        }
    }

    pub(crate) fn with_capabilities(mut self, capabilities: TieredProviderCapabilities) -> Self {
        self.capabilities = capabilities;
        self
    }

    pub(crate) fn topic_names(&self) -> std::collections::HashSet<String> {
        let mut names = self.metadata_store.topic_names();
        names.extend(self.files.iter().map(|entry| entry.key().topic.clone()));
        names
    }

    pub async fn load(&self) -> Result<(), StoreError> {
        // A queue created since the last checkpoint has no entry to
        // enumerate. Only adopt canonical CL/CQ paths, never the index,
        // metadata, or temporary files under the provider root.
        let known: std::collections::HashSet<_> = self
            .metadata_store
            .list_all_file_segments()
            .await?
            .into_iter()
            .map(|segment| segment.path)
            .collect();
        for path in self.provider.list(StoreOperation::Load, String::new()).await? {
            if known.contains(&path) {
                continue;
            }
            let Some(key) = flat_file_key_from_segment_path(&path) else {
                continue;
            };
            let mut parts = path.rsplit('/');
            let Some(base) = parts.next().and_then(|value| value.parse::<u64>().ok()) else {
                continue;
            };
            let segment_type = match parts.next() {
                Some("commitlog") => FileSegmentType::CommitLog,
                Some("consumequeue") => FileSegmentType::ConsumeQueue,
                _ => continue,
            };
            if key.topic.contains('/')
                || key.queue_id < 0
                || path != super::flat_file::segment_path(&key.topic, key.queue_id, segment_type, base)
            {
                continue;
            }
            self.metadata_store
                .upsert_file_segment(crate::metadata::FileSegmentMetadata::new(path, segment_type, base))
                .await?;
        }
        let keys = self.recoverable_flat_file_keys().await?;
        for key in keys {
            let flat_file = self.get_or_create(key.topic, key.queue_id)?;
            flat_file.recover().await?;
        }
        self.recover_index_file().await?;
        self.index.restore().await?;
        let legacy = self.metadata_store.legacy_index().map(|_| &self.index_file);
        let recovered: Vec<_> = self.files.iter().map(|f| f.value().clone()).collect();
        for file in recovered {
            self.index.recover_queue(&file, legacy).await?;
        }
        Ok(())
    }

    pub fn get(&self, topic: &str, queue_id: i32) -> Option<Arc<TieredFlatFile<P>>> {
        let key = FlatFileKey {
            topic: topic.to_owned(),
            queue_id,
        };
        let file = self.files.get(&key)?;
        (!self.deletions.pending(topic)).then(|| file.value().clone())
    }

    pub(crate) fn consume_queue_min_offset(&self, topic: &str, queue_id: i32) -> Option<i64> {
        // An empty queue can still have a retained append position after cleanup.
        self.get(topic, queue_id)?.next_queue_extent(-1)
    }

    pub(crate) fn earliest_message_timestamp(&self, topic: &str, queue_id: i32) -> Option<i64> {
        let timestamp = self.get(topic, queue_id)?.first_queue_timestamp()?;
        (0..i64::MAX).contains(&timestamp).then_some(timestamp)
    }

    pub fn flat_file_count(&self) -> usize {
        self.files.len()
    }

    pub async fn index_segment_count(&self) -> Result<usize, StoreError> {
        Ok(self.index.count().await + usize::from(self.metadata_store.legacy_index().is_some()))
    }

    pub fn get_or_create(&self, topic: String, queue_id: i32) -> Result<Arc<TieredFlatFile<P>>, StoreError> {
        let key = FlatFileKey {
            topic: topic.clone(),
            queue_id,
        };
        // Check under the map entry guard so an old writer cannot insert a
        // new file between a successful watermark check and map removal.
        let entry = self.files.entry(key);
        if self.deletions.pending(&topic) {
            return Err(crate::error::unavailable(StoreOperation::AppendDerived));
        }
        let entry = entry.or_insert_with(|| {
            self.deleted_topics.remove(&topic);
            Arc::new(TieredFlatFile::new_with_read_ahead_cache(
                topic,
                queue_id,
                self.config.clone(),
                self.metadata_store.clone(),
                self.provider.clone(),
                self.read_ahead_cache.clone(),
                self.metrics.clone(),
            ))
        });
        Ok(entry.value().clone())
    }

    pub(crate) async fn delete_topic(&self, topic: &str) -> Result<(), StoreError> {
        let mut retired = Vec::new();
        self.files.retain(|key, value| {
            if key.topic == topic {
                retired.push(value.clone());
                return false;
            }
            true
        });
        for file in retired {
            file.retire().await;
        }

        let prefix = format!("{topic}/");
        let operation = StoreOperation::AppendDerived;
        // Reserved roots may also contain checkpoints and the shared index.
        let shared = matches!(topic, "config" | "index");
        if !shared && self.capabilities.supports(TieredProviderCapability::PrefixDelete) {
            self.provider.delete_prefix(operation, prefix.clone()).await?;
        } else {
            for path in self.provider.list(operation, prefix.clone()).await? {
                if path.starts_with(&prefix)
                    && (!shared || flat_file_key_from_segment_path(&path).is_some_and(|key| key.topic == topic))
                {
                    self.provider.delete(operation, path).await?;
                }
            }
        }

        // Immutable indexes can contain other topics. Hide the deleted name
        // immediately and verify keys against the actual frame on recreation.
        self.deleted_topics.insert(topic.to_owned());
        self.metadata_store.purge_topic(topic).await
    }

    pub fn cleanup_metrics(&self) -> CleanupMetrics {
        *self.cleanup_metrics.lock()
    }

    pub async fn cleanup_expired(&self, now_millis: i64) -> Result<(), StoreError> {
        let flat_files = self.files.iter().map(|entry| entry.value().clone()).collect::<Vec<_>>();
        let mut failure = None;
        for flat_file in flat_files {
            if let Err(error) = flat_file.cleanup_expired(now_millis).await {
                tracing::warn!(
                    code = error.descriptor().code().as_str(),
                    queue_id = flat_file.queue_id(),
                    "tiered queue cleanup failed, retrying next pass"
                );
                failure = Some(error);
            }
        }
        // Also retire legacy tombstones when no live segments remain.
        if let Err(error) = self.metadata_store.purge_deleted_segments().await {
            failure = Some(error);
        }
        self.last_cleanup.fetch_max(now_millis, Ordering::Release);
        if let Err(error) = self.expire_index_objects(now_millis).await {
            failure = Some(error);
        }

        let mut metrics = self.cleanup_metrics.lock();
        if let Some(error) = failure {
            metrics.consecutive_failures = metrics.consecutive_failures.saturating_add(1);
            metrics.last_error = Some(error.descriptor().code().as_str());
            tracing::warn!(
                consecutive_failures = metrics.consecutive_failures,
                code = metrics.last_error,
                "tiered cleanup pass incomplete"
            );
            return Err(error);
        }
        metrics.consecutive_failures = 0;
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<(), StoreError> {
        Ok(())
    }

    pub async fn destroy(&self) -> Result<(), StoreError> {
        self.files.clear();
        self.read_ahead_cache.clear();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn append_index(
        &self,
        request: &IndexFixture,
        tiered_commit_log_offset: u64,
    ) -> Result<(), StoreError> {
        if !self.config.message_index_enable || request.store_timestamp < 0 || request.message_size <= 0 {
            return Ok(());
        }

        let entries = build_index_entries(request, tiered_commit_log_offset);
        if entries.is_empty() {
            return Ok(());
        }

        self.append_index_fixture(&entries).await
    }

    /// Seed an active index using the regular local builder for benchmarks
    /// and cross-crate compatibility fixtures. No legacy writes are exposed.
    #[doc(hidden)]
    pub async fn append_index_fixture(&self, entries: &[TieredIndexEntry]) -> Result<(), StoreError> {
        self.index.append(entries, &mut 0).await
    }

    pub(crate) async fn append_index_group(
        &self,
        topic: &str,
        queue_id: i32,
        mut offset: u64,
        messages: &[crate::dispatcher::local_source::LocalMessage],
        indexed: &mut usize,
    ) -> Result<(), StoreError> {
        let mut entries = Vec::with_capacity(messages.len());
        for message in messages {
            crate::index::collect(&mut entries, topic, queue_id, offset, message);
            offset += message.unit.size as u64;
        }
        if entries.is_empty() {
            return Ok(());
        }
        let _shared = self
            .index_updates
            .try_read()
            .map_err(|_| crate::error::unavailable(StoreOperation::AppendDerived))?;
        self.index.append(&entries, indexed).await
    }

    pub async fn query_index_entries(
        &self,
        topic: &str,
        key: &str,
        max_num: usize,
        begin: i64,
        end: i64,
    ) -> Result<Vec<TieredIndexEntry>, StoreError> {
        let _lease = self.index_updates.read().await;
        let last = self.last_cleanup.load(Ordering::Acquire);
        let begin = begin.max(
            self.metadata_store
                .retention_cutoff(topic, last, self.config.file_reserved_time),
        );
        if max_num == 0 || topic.is_empty() || key.is_empty() || end < begin || self.deleted_topics.contains(topic) {
            return Ok(Vec::new());
        }

        let mut hits = self.index.query(topic, key, max_num, begin, end).await?;
        if hits.len() < max_num
            && self
                .metadata_store
                .legacy_index()
                .is_some_and(|o| o.begin_timestamp <= end && o.end_timestamp >= begin)
        {
            hits.extend(self.index_file.query_entries(topic, key, max_num, begin, end).await?);
        }
        crate::index::merge(&mut hits, max_num);
        Ok(hits)
    }

    fn validate_object(&self, object: &IndexObject) -> Result<(), StoreError> {
        let root = self.index_file.path();
        let path = &object.path;
        let valid = path == root
            || path
                .strip_prefix(root)
                .and_then(|p| p.strip_prefix("/generations/gen-"))
                .is_some_and(|n| n.parse::<u64>().is_ok_and(|id| id > 0 && id.to_string() == n))
            || *path == format!("index/{:020}-{:020}", object.begin_timestamp, object.end_timestamp);
        if !valid || object.end_timestamp < object.begin_timestamp || object.entry_count == 0 {
            return Err(crate::error::state_corrupted(StoreOperation::Load));
        }
        Ok(())
    }

    async fn recover_index_file(&self) -> Result<(), StoreError> {
        for object in self.metadata_store.index_catalog() {
            self.validate_object(&object)?;
        }
        if let Some(object) = self.metadata_store.legacy_index() {
            self.index_file.bind_catalog(&object.path);
            return Ok(());
        }
        if let Some(object) = self.index_file.load_entries_for_registration().await? {
            self.index_file.bind_catalog(&object.path);
            return self.metadata_store.migrate_legacy_index(vec![object]).await;
        }
        // Very old metadata-only snapshots have no provider index. Convert
        // them directly to immutable files and checkpoint all of them together.
        let mut entries = self.metadata_store.legacy_entries();
        if entries.is_empty() {
            return Ok(());
        }
        entries.sort_by_key(|e| e.store_timestamp);
        let op = StoreOperation::Load;
        let mut objects = self.metadata_store.index_catalog();
        let start = objects.len();
        for group in entries.chunks(self.config.index_file_max_index_num.max(1) as usize) {
            let begin = group[0].store_timestamp;
            let mut end = group[group.len() - 1].store_timestamp;
            for object in &objects {
                if object.begin_timestamp == begin && object.end_timestamp >= end {
                    end = object
                        .end_timestamp
                        .checked_add(1)
                        .ok_or_else(|| crate::error::capacity_exhausted(op))?;
                }
            }
            let path = format!("index/{begin:020}-{end:020}");
            let bytes = self.index_file.encode_group(group, begin)?;
            let length = bytes.len();
            if self.provider.write(op, path.clone(), 0, bytes).await? != length {
                return Err(crate::error::contract_error(&rocketmq_error::STORAGE_WRITE_FAILED, op));
            }
            self.provider.sync(op, path.clone()).await?;
            objects.push(IndexObject {
                path,
                begin_timestamp: begin,
                end_timestamp: end,
                entry_count: group.len() as u32,
            });
        }
        self.metadata_store.migrate_legacy_index(objects.split_off(start)).await
    }

    async fn expire_index_objects(&self, now: i64) -> Result<(), StoreError> {
        let cutoff = now.saturating_sub(self.metadata_store.longest_retention(self.config.file_reserved_time));
        let mut failure = None;
        for object in self.metadata_store.index_catalog() {
            if object.end_timestamp >= cutoff {
                continue;
            }
            self.validate_object(&object)?;
            let _lease = self.index_updates.write().await;
            let op = StoreOperation::AppendDerived;
            // Only the validated legacy directory can ever be removed recursively.
            let result = if object.path.starts_with(self.index_file.path()) {
                self.provider.delete_prefix(op, self.index_file.path().into()).await
            } else {
                self.provider.delete(op, object.path.clone()).await
            };
            if let Err(error) = result {
                failure = Some(error);
            } else if let Err(error) = self.metadata_store.forget_index(&object.path).await {
                failure = Some(error);
            }
        }
        failure.map_or(Ok(()), Err)
    }

    async fn recoverable_flat_file_keys(&self) -> Result<Vec<FlatFileKey>, StoreError> {
        let mut keys = self
            .metadata_store
            .list_queues()
            .await?
            .into_iter()
            .map(|queue| FlatFileKey {
                topic: queue.topic,
                queue_id: queue.queue_id,
            })
            .collect::<Vec<_>>();

        for segment in self.metadata_store.list_all_file_segments().await? {
            if segment.status == FileSegmentStatus::Deleted || segment.segment_type == FileSegmentType::Index {
                continue;
            }
            let Some(key) = flat_file_key_from_segment_path(&segment.path) else {
                continue;
            };
            if !keys.contains(&key) {
                keys.push(key);
            }
        }

        keys.sort_by(|left, right| left.topic.cmp(&right.topic).then(left.queue_id.cmp(&right.queue_id)));
        keys.dedup();
        Ok(keys)
    }
}

fn flat_file_key_from_segment_path(path: &str) -> Option<FlatFileKey> {
    let mut parts = path.rsplitn(4, '/');
    let _base_offset = parts.next()?;
    let segment_name = parts.next()?;
    let queue_id = parts.next()?.parse::<i32>().ok()?;
    let topic = parts.next()?;
    if topic.is_empty() {
        return None;
    }
    match segment_name {
        "commitlog" | "consumequeue" => Some(FlatFileKey {
            topic: topic.to_owned(),
            queue_id,
        }),
        _ => None,
    }
}

/// Input for tests that write old single-entry index segments.
#[cfg(test)]
pub(crate) struct IndexFixture {
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub message_size: i32,
    pub store_timestamp: i64,
    pub keys: Option<String>,
    pub uniq_key: Option<String>,
    pub offset_id: Option<String>,
}

#[cfg(test)]
fn build_index_entries(request: &IndexFixture, tiered_commit_log_offset: u64) -> Vec<TieredIndexEntry> {
    collect_index_keys(
        request.keys.as_deref(),
        request.uniq_key.as_deref(),
        request.offset_id.as_deref(),
    )
    .into_iter()
    .map(|key| TieredIndexEntry {
        topic: request.topic.clone(),
        key,
        queue_id: request.queue_id,
        queue_offset: request.queue_offset,
        commit_log_offset: tiered_commit_log_offset,
        message_size: request.message_size as usize,
        store_timestamp: request.store_timestamp,
    })
    .collect()
}

pub(crate) fn collect_index_keys(
    raw_keys: Option<&str>,
    uniq_key: Option<&str>,
    offset_id: Option<&str>,
) -> Vec<String> {
    let mut keys = Vec::new();
    if let Some(raw_keys) = raw_keys {
        for key in raw_keys.split_whitespace() {
            push_unique_key(&mut keys, key);
        }
    }
    if let Some(uniq_key) = uniq_key {
        push_unique_key(&mut keys, uniq_key);
    }
    if let Some(offset_id) = offset_id {
        push_unique_key(&mut keys, offset_id);
    }
    keys
}

fn push_unique_key(keys: &mut Vec<String>, key: &str) {
    if key.is_empty() || keys.iter().any(|existing| existing == key) {
        return;
    }
    keys.push(key.to_owned());
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    #[cfg(feature = "serde")]
    use bytes::Bytes;
    use rocketmq_store_api::StoreError;
    #[cfg(feature = "serde")]
    use rocketmq_store_api::StoreOperation;

    use super::*;
    #[cfg(feature = "serde")]
    use crate::file::ConsumeQueueUnit;
    #[cfg(feature = "serde")]
    use crate::file::FileSegment;
    use crate::metadata::JsonMetadataStore;
    use crate::provider::MemoryProvider;
    #[cfg(feature = "serde")]
    use crate::provider::TieredStoreProvider;

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn topic_deletion_removes_cached_and_indexed_data_for_exactly_one_topic() -> Result<(), StoreError> {
        use crate::provider::TieredStoreProviderFactory;
        for prefix_delete in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let config = Arc::new(TieredStoreConfig {
                store_path_root_dir: root.path().into(),
                storage_provider_id: "memory".into(),
                read_ahead_cache_enable: true,
                message_index_enable: true,
                index_file_max_hash_slot_num: 8,
                index_file_max_index_num: 16,
                ..TieredStoreConfig::default()
            });
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            let provider = MemoryProvider::default();
            let mut store = TieredFlatFileStore::new(config.clone(), metadata.clone(), provider.clone());
            if prefix_delete {
                store = store.with_capabilities(crate::provider::MemoryProviderFactory.descriptor().capabilities());
            }
            for (topic, queue) in [("TopicA", 0), ("TopicA", 1), ("TopicAB", 0)] {
                let file = store.get_or_create(topic.into(), queue)?;
                let cl = file.append_commit_log(Bytes::from_static(b"past"), 100).await?;
                file.append_consume_queue(
                    1,
                    ConsumeQueueUnit {
                        commit_log_offset: cl as i64,
                        size: 4,
                        tags_code: 0,
                    },
                    100,
                )
                .await?;
                file.commit().await?;
                let mut request = test_request(100, "old-key");
                request.topic = topic.into();
                request.queue_id = queue;
                store.append_index(&request, cl).await?;
                if topic == "TopicA" {
                    assert_eq!(
                        file.read_message_by_queue_offset(1).await?.unwrap(),
                        Bytes::from_static(b"past")
                    );
                }
            }
            assert!(store.read_ahead_cache.retained_bytes() > 0);
            assert!(!store
                .query_index_entries("TopicA", "old-key", 8, 0, 1000)
                .await?
                .is_empty());
            store.delete_topic("TopicA").await?;
            assert_eq!(store.flat_file_count(), 1);
            assert!(store.get("TopicA", 0).is_none());
            assert!(store.get("TopicAB", 0).is_some());
            assert_eq!(store.read_ahead_cache.retained_bytes(), 0);
            assert!(provider.list(StoreOperation::Read, "TopicA".into()).await?.is_empty());
            assert!(!provider.list(StoreOperation::Read, "TopicAB".into()).await?.is_empty());
            assert!(store
                .query_index_entries("TopicA", "old-key", 8, 0, 1000)
                .await?
                .is_empty());
            assert_eq!(
                store.query_index_entries("TopicAB", "old-key", 8, 0, 1000).await?.len(),
                1
            );
            let reloaded = JsonMetadataStore::new(config);
            reloaded.load().await?;
            assert_eq!(
                reloaded.topic_names(),
                std::collections::HashSet::from(["TopicAB".to_owned()])
            );
            for queue in [0, 1] {
                assert!(reloaded.get_queue("TopicA", queue).await?.is_none());
                assert!(reloaded.list_file_segments("TopicA", queue).await?.is_empty());
            }
        }
        Ok(())
    }

    #[cfg(feature = "serde")]
    fn index_config(root: &std::path::Path) -> Arc<TieredStoreConfig> {
        Arc::new(TieredStoreConfig {
            store_path_root_dir: root.into(),
            storage_provider_id: "memory".into(),
            message_index_enable: true,
            index_file_max_hash_slot_num: 32,
            index_file_max_index_num: 1024,
            ..TieredStoreConfig::default()
        })
    }

    #[cfg(feature = "serde")]
    fn write_legacy_index(root: &std::path::Path, entries: &[TieredIndexEntry]) -> std::path::PathBuf {
        let dir = root.join("config");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("tieredStoreMetadata.json");
        let snapshot = serde_json::json!({"version":1,"index":{"TopicA@keyA":entries}});
        std::fs::write(&path, serde_json::to_vec_pretty(&snapshot).unwrap()).unwrap();
        path
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn index_metadata_size_depends_on_segments_not_message_count() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = index_config(root.path());
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let store = TieredFlatFileStore::new(config, metadata.clone(), MemoryProvider::default());
        let file = store.get_or_create("TopicA".into(), 0)?;
        let path = root.path().join("config/tieredStoreMetadata.json");
        let mut sizes = Vec::new();
        for offset in 0..1000 {
            let stamp = 1000 * (offset + 1);
            let mut request = test_request(stamp, "keyA");
            request.uniq_key = None;
            request.queue_offset = offset;
            let position = file.append_commit_log(Bytes::from_static(b"data"), stamp).await?;
            file.append_consume_queue(
                offset,
                ConsumeQueueUnit {
                    commit_log_offset: position as i64,
                    size: 4,
                    tags_code: 1,
                },
                stamp,
            )
            .await?;
            file.commit().await?;
            store.append_index(&request, position).await?;
            if offset == 9 || offset == 999 {
                metadata.flush().await?;
                sizes.push(std::fs::metadata(&path).unwrap().len());
            }
        }
        println!("index metadata bytes after 10 and 1000 messages = {sizes:?}");
        assert!(sizes[0].abs_diff(sizes[1]) < 1024);
        assert_eq!(
            store
                .query_index_entries("TopicA", "keyA", 1000, 0, i64::MAX)
                .await?
                .len(),
            1000
        );
        assert_eq!(metadata.successful_persist_count(), 2);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn index_metadata_migrates_once_and_respects_existing_index_files() -> Result<(), StoreError> {
        for populated in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let config = index_config(root.path());
            let provider = MemoryProvider::default();
            let entries: Vec<_> = (0..10)
                .map(|offset| TieredIndexEntry {
                    topic: "TopicA".into(),
                    key: "keyA".into(),
                    queue_id: 0,
                    queue_offset: offset,
                    commit_log_offset: offset as u64 * 4,
                    message_size: 4,
                    store_timestamp: 1000 * (offset + 1),
                })
                .collect();
            let path = write_legacy_index(root.path(), &entries);
            if populated {
                let store = TieredFlatFileStore::new(
                    config.clone(),
                    Arc::new(JsonMetadataStore::new(config.clone())),
                    provider.clone(),
                );
                store.index_file.append_entry(&entries[5]).await?;
            }
            for restart in [false, true] {
                let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
                metadata.load().await?;
                let store = TieredFlatFileStore::new(config.clone(), metadata.clone(), provider.clone());
                store.load().await?;
                let mut found = store.query_index_entries("TopicA", "keyA", 20, 0, i64::MAX).await?;
                found.sort_by_key(|entry| entry.queue_offset);
                if populated {
                    assert_eq!(found, vec![entries[5].clone()]);
                } else {
                    assert_eq!(found, entries);
                }
                let json: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                assert!(json.get("index").is_none());
                assert_eq!(metadata.successful_persist_count(), u64::from(!restart));
                assert_eq!(store.index_segment_count().await?, 1);
            }
        }
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn index_metadata_retry_after_snapshot_failure_reuses_published_generation() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = index_config(root.path());
        let entries = build_index_entries(&test_request(100, "keyA"), 0);
        let path = write_legacy_index(root.path(), &entries);
        let blocker = path.with_extension("json.tmp");
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        metadata.load().await?;
        let provider = MemoryProvider::default();
        let store = TieredFlatFileStore::new(config, metadata.clone(), provider.clone());
        std::fs::create_dir(&blocker).unwrap();
        assert!(store.load().await.is_err());
        let old: serde_json::Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
        assert_eq!(old["index"]["TopicA@keyA"].as_array().unwrap().len(), entries.len());
        let published = provider.list(StoreOperation::Load, "index".into()).await?;
        assert!(!published.is_empty());
        std::fs::remove_dir(blocker).unwrap();
        store.load().await?;
        assert_eq!(provider.list(StoreOperation::Load, "index".into()).await?, published);
        let objects = metadata.index_catalog();
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].entry_count as usize, entries.len());
        for entry in &entries {
            assert_eq!(
                store
                    .query_index_entries(&entry.topic, &entry.key, 10, 0, i64::MAX)
                    .await?,
                std::slice::from_ref(entry)
            );
        }
        assert_eq!(metadata.successful_persist_count(), 1);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn object_expiry_observes_the_longest_retention_and_strict_end_bound() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            file_reserved_time: Duration::from_secs(3600),
            index_file_max_hash_slot_num: 16,
            index_file_max_index_num: 2,
            ..Default::default()
        });
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        metadata.update_topic_retention("IdleTopic", 2);
        let provider = MemoryProvider::default();
        let store = TieredFlatFileStore::new(config, metadata.clone(), provider.clone());
        let entries: Vec<_> = [10, 20, 30, 40, 50]
            .into_iter()
            .map(|stamp| {
                let mut request = test_request(stamp, "key");
                request.uniq_key = None;
                request.queue_offset = stamp;
                build_index_entries(&request, stamp as u64).remove(0)
            })
            .collect();
        store.index.append(&entries, &mut 0).await?;
        let objects = metadata.index_objects();
        assert_eq!(objects.len(), 2);
        store.cleanup_expired(7_200_020).await?;
        assert_eq!(metadata.index_objects(), objects);
        store.cleanup_expired(7_200_021).await?;
        assert_eq!(metadata.index_objects(), objects[1..]);
        assert_eq!(
            provider
                .segment_size(StoreOperation::Read, objects[0].path.clone())
                .await?,
            0
        );
        assert!(
            provider
                .segment_size(StoreOperation::Read, objects[1].path.clone())
                .await?
                > 0
        );
        assert_eq!(store.index.count().await, 2, "keep the active file");
        metadata.update_topic_retention("IdleTopic", 0);
        store.cleanup_expired(3_600_040).await?;
        assert_eq!(metadata.index_objects(), objects[1..]);
        store.cleanup_expired(3_600_041).await?;
        assert!(metadata.index_objects().is_empty());
        assert_eq!(store.index.count().await, 1);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn object_expiry_legacy_registration_survives_restart_and_expires_once() -> Result<(), StoreError> {
        for generation in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let config = Arc::new(TieredStoreConfig {
                file_reserved_time: Duration::from_millis(100),
                ..(*index_config(root.path())).clone()
            });
            let provider = crate::PosixProvider::new(root.path().into());
            let file = IndexFileSegment::with_limits(
                IndexFileSegment::<crate::PosixProvider>::default_path().into(),
                provider.clone(),
                16,
                8,
            );
            let values = build_index_entries(&test_request(1000, "key"), 0);
            if generation {
                file.compact_entries(&values).await?;
            } else {
                file.append_group(values.clone(), true).await?;
            }
            for first in [true, false] {
                let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
                metadata.load().await?;
                let store = TieredFlatFileStore::new(config.clone(), metadata.clone(), provider.clone());
                let before = provider.io_snapshot();
                store.load().await?;
                if !first {
                    assert_eq!(provider.io_snapshot().read_operations, before.read_operations);
                }
                let catalog = metadata.index_catalog();
                assert_eq!(catalog.len(), 1);
                let item = &catalog[0];
                let expected = if generation {
                    format!("{}/generations/gen-1", file.path())
                } else {
                    file.path().to_owned()
                };
                assert_eq!(item.path, expected);
                assert_eq!(
                    (item.begin_timestamp, item.end_timestamp, item.entry_count),
                    (1000, 1000, 2)
                );
                assert_eq!(metadata.successful_persist_count(), u64::from(first));
                assert_eq!(
                    store.query_index_entries("TopicA", "key", 8, 0, 2000).await?,
                    values[..1]
                );
                store.cleanup_expired(1100).await?;
                assert_eq!(metadata.index_catalog(), catalog);
                if !first {
                    store.cleanup_expired(1101).await?;
                    assert!(metadata.index_catalog().is_empty());
                    assert!(provider
                        .list(StoreOperation::Read, file.path().into())
                        .await?
                        .is_empty());
                    assert!(store.query_index_entries("TopicA", "key", 8, 0, 2000).await?.is_empty());
                }
            }
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            metadata.load().await?;
            let store = TieredFlatFileStore::new(config, metadata.clone(), provider);
            store.load().await?;
            assert!(metadata.index_catalog().is_empty());
            assert_eq!(metadata.successful_persist_count(), 0);
        }
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn object_expiry_combines_generation_delta_sealed_and_active_hits() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            index_file_max_index_num: 2,
            file_reserved_time: Duration::from_millis(100),
            ..(*index_config(root.path())).clone()
        });
        let provider = MemoryProvider::default();
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let store = TieredFlatFileStore::new(config, metadata.clone(), provider.clone());
        let values: Vec<_> = (1..=5)
            .map(|n| {
                let mut value = build_index_entries(&test_request(n * 1000, "key"), n as u64 * 4).remove(0);
                value.queue_offset = n;
                value
            })
            .collect();
        store.index_file.compact_entries(&values[..1]).await?;
        store.index_file.append_entry(&values[1]).await?;
        store.load().await?;
        let legacy = metadata.legacy_index().unwrap();
        assert_eq!(
            (legacy.begin_timestamp, legacy.end_timestamp, legacy.entry_count),
            (1000, 2000, 2)
        );
        store.index.append(&values[2..], &mut 0).await?;
        assert_eq!(store.query_index_entries("TopicA", "key", 8, 0, 6000).await?, values);
        store.cleanup_expired(2100).await?;
        assert!(metadata.legacy_index().is_some());
        assert_eq!(
            store.query_index_entries("TopicA", "key", 8, 0, 6000).await?,
            values[1..]
        );
        store.cleanup_expired(2101).await?;
        assert!(metadata.legacy_index().is_none());
        assert_eq!(
            store.query_index_entries("TopicA", "key", 8, 0, 6000).await?,
            values[2..]
        );
        assert_eq!(provider.list(StoreOperation::Read, "index".into()).await?.len(), 1);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn object_expiry_does_not_read_index_entries_during_cleanup() -> Result<(), StoreError> {
        let mut samples = Vec::new();
        for n in [10, 10_000] {
            let root = tempfile::tempdir().unwrap();
            let config = Arc::new(TieredStoreConfig {
                index_file_max_index_num: 1024,
                index_file_max_hash_slot_num: 2048,
                ..(*index_config(root.path())).clone()
            });
            let provider = crate::PosixProvider::new(root.path().into());
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            let store = TieredFlatFileStore::new(config, metadata, provider.clone());
            let entries: Vec<_> = (0..n)
                .map(|id| {
                    let mut entry = build_index_entries(&test_request(1000, "key"), id).remove(0);
                    entry.queue_offset = id as i64;
                    entry
                })
                .collect();
            store.index_file.append_group(entries.clone(), true).await?;
            store.load().await?;
            store.index.append(&entries, &mut 0).await?;
            let before = provider.io_snapshot();
            store.cleanup_expired(1001).await?;
            let after = provider.io_snapshot();
            let reads = after.read_operations - before.read_operations;
            let bytes = after.bytes_read - before.bytes_read;
            println!("entries={n} cleanup reads={reads} bytes={bytes}");
            samples.push((reads, bytes));
            assert_eq!(after.write_operations, before.write_operations);
        }
        assert_eq!(samples, [(0, 0), (0, 0)]);
        Ok(())
    }

    fn test_request(timestamp: i64, keys: &str) -> IndexFixture {
        IndexFixture {
            topic: "TopicA".to_owned(),
            queue_id: 0,
            queue_offset: 1,
            message_size: 4,
            store_timestamp: timestamp,
            keys: Some(keys.to_owned()),
            uniq_key: Some("uniqA".to_owned()),
            offset_id: None,
        }
    }

    #[cfg(feature = "serde")]
    #[tokio::test(start_paused = true)]
    async fn topic_retention_applies_to_log_queue_and_index_at_each_cleanup() -> Result<(), StoreError> {
        use crate::metadata::TopicMetadata;
        const HOUR: i64 = 3_600_000;
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            file_reserved_time: Duration::from_secs(72 * 3600),
            ..index_config(root.path()).as_ref().clone()
        });
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let store = TieredFlatFileStore::new(config, metadata.clone(), MemoryProvider::default());
        let record = |topic: &str, millis| TopicMetadata {
            topic_id: 0,
            topic: topic.into(),
            reserve_time_millis: millis,
            status: 0,
            update_timestamp: 1,
        };
        let topics = [
            ("Short", Some(HOUR)),
            ("Changed", Some(12 * HOUR)),
            ("Global", None),
            ("Default", Some(-1)),
            ("Zero", Some(0)),
            ("Long", Some(96 * HOUR)),
        ];
        for (name, millis) in topics {
            if let Some(millis) = millis {
                metadata.upsert_topic(record(name, millis)).await?;
            }
            let file = store.get_or_create(name.into(), 0)?;
            let offset = file.append_commit_log(Bytes::from_static(b"data"), 100).await?;
            file.append_consume_queue(
                1,
                ConsumeQueueUnit {
                    commit_log_offset: offset as i64,
                    size: 4,
                    tags_code: 1,
                },
                100,
            )
            .await?;
            file.commit().await?;
            let mut request = test_request(100, "key");
            request.topic = name.into();
            store.append_index(&request, offset).await?;
        }
        let start = tokio::time::Instant::now();
        for (hour, expected) in [
            (1, [false, true, true, true, true, true]),
            (2, [false, false, true, true, true, true]),
            (72, [false, false, false, false, false, true]),
            (96, [false; 6]),
        ] {
            if hour == 2 {
                metadata.upsert_topic(record("Changed", HOUR)).await?;
            }
            let age = Duration::from_secs(hour * 3600) + Duration::from_millis(1);
            tokio::time::advance(age.saturating_sub(start.elapsed())).await;
            store.cleanup_expired(100 + start.elapsed().as_millis() as i64).await?;
            for ((name, _), present) in topics.into_iter().zip(expected) {
                let file = store.get(name, 0).unwrap();
                assert_eq!(
                    file.read_consume_queue_unit(1).await?.is_some(),
                    present,
                    "CQ {name} after {hour} h"
                );
                assert_eq!(
                    file.read_commit_log(0, 4).await?.is_some(),
                    present,
                    "log {name} after {hour} h"
                );
                assert_eq!(
                    !store.query_index_entries(name, "key", 1, 0, 200).await?.is_empty(),
                    present,
                    "index {name} after {hour} h"
                );
            }
        }
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn cleanup_cannot_redirect_an_expired_index_entry_to_a_new_message() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            file_reserved_time: Duration::from_millis(10),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let store = TieredFlatFileStore::new(config, metadata, MemoryProvider::default());
        let file = store.get_or_create("TopicA".into(), 0)?;
        let old = test_request(1, "expired");
        let cl = file.append_commit_log(Bytes::from_static(b"past"), 1).await?;
        file.append_consume_queue(
            1,
            ConsumeQueueUnit {
                commit_log_offset: cl as i64,
                size: 4,
                tags_code: 0,
            },
            1,
        )
        .await?;
        file.commit().await?;
        store.append_index(&old, cl).await?;
        let entries = store.query_index_entries("TopicA", "expired", 1, 0, 100).await?;
        assert_eq!(entries.len(), 1);
        store.cleanup_expired(100).await?;
        let next = file.append_commit_log(Bytes::from_static(b"next"), 100).await?;
        file.append_consume_queue(
            2,
            ConsumeQueueUnit {
                commit_log_offset: next as i64,
                size: 4,
                tags_code: 0,
            },
            100,
        )
        .await?;
        file.commit().await?;
        assert_eq!(next, cl + 4);
        assert_eq!(
            file.read_message_by_queue_offset(2).await?,
            Some(Bytes::from_static(b"next"))
        );
        assert!(store
            .query_index_entries("TopicA", "expired", 1, 0, 100)
            .await?
            .is_empty());
        assert!(file
            .read_commit_log(entries[0].commit_log_offset, entries[0].message_size)
            .await?
            .is_none());
        Ok(())
    }

    #[tokio::test]
    async fn index_query_deduplicates_keys_and_cleanup_removes_expired_entries() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            file_reserved_time: Duration::from_millis(10_000),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 2,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let store = TieredFlatFileStore::new(config, metadata_store, MemoryProvider::default());

        let old_request = test_request(100_000, "keyA keyA");
        let recent_request = test_request(195_000, "keyA");
        store.append_index(&old_request, 0).await?;
        store.append_index(&recent_request, 4).await?;

        assert_eq!(
            store.query_index_entries("TopicA", "keyA", 10, 0, 500_000).await?.len(),
            2
        );
        assert_eq!(
            store
                .query_index_entries("TopicA", "uniqA", 10, 0, 500_000)
                .await?
                .len(),
            2
        );

        store.cleanup_expired(200_000).await?;

        let entries = store.query_index_entries("TopicA", "keyA", 10, 0, 500_000).await?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].store_timestamp, 195_000);
        let objects = store.metadata_store.index_objects();
        assert_eq!(objects.len(), 1);
        assert!(objects.iter().all(|object| object.begin_timestamp >= 190_000));
        let remaining = store.provider.list(StoreOperation::Read, "index".into()).await?;
        assert_eq!(remaining, [objects[0].path.clone()]);
        Ok(())
    }

    #[tokio::test]
    async fn load_restores_persisted_index_entries() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        metadata_store.load().await?;
        let provider = MemoryProvider::default();
        let store = TieredFlatFileStore::new(config.clone(), metadata_store.clone(), provider.clone());

        let request = test_request(100, "keyA");
        store.append_index(&request, 0).await?;
        assert_eq!(store.query_index_entries("TopicA", "keyA", 10, 0, 500).await?.len(), 1);

        metadata_store.flush().await?;
        let reloaded_metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        reloaded_metadata_store.load().await?;
        let reloaded_store = TieredFlatFileStore::new(config, reloaded_metadata_store, provider);
        reloaded_store.load().await?;

        let entries = reloaded_store.query_index_entries("TopicA", "keyA", 10, 0, 500).await?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].store_timestamp, 100);
        Ok(())
    }

    #[tokio::test]
    async fn load_restores_index_entries_from_provider_index_file() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().join("metadata-a"),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let provider = MemoryProvider::default();
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let store = TieredFlatFileStore::new(config.clone(), metadata_store, provider.clone());

        let request = test_request(100, "keyA");
        for entry in build_index_entries(&request, 0) {
            store.index_file.append_entry(&entry).await?;
        }

        let reloaded_config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().join("metadata-b"),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let reloaded_metadata_store = Arc::new(JsonMetadataStore::new(reloaded_config.clone()));
        reloaded_metadata_store.load().await?;
        let reloaded_store = TieredFlatFileStore::new(reloaded_config, reloaded_metadata_store, provider);

        reloaded_store.load().await?;
        let entries = reloaded_store.query_index_entries("TopicA", "keyA", 10, 0, 500).await?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].store_timestamp, 100);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn load_recovers_index_file_from_metadata_when_index_file_is_absent() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let entry = TieredIndexEntry {
            topic: "TopicA".to_owned(),
            key: "keyA".to_owned(),
            queue_id: 0,
            queue_offset: 1,
            commit_log_offset: 0,
            message_size: 4,
            store_timestamp: 100,
        };
        write_legacy_index(temp_dir.path(), std::slice::from_ref(&entry));
        let reloaded_metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        reloaded_metadata_store.load().await?;
        let store = TieredFlatFileStore::new(config, reloaded_metadata_store, MemoryProvider::default());
        store.load().await?;
        assert_eq!(store.index_segment_count().await?, 1);

        let entries = store.query_index_entries("TopicA", "keyA", 10, 0, 500).await?;

        assert_eq!(entries, vec![entry]);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn load_recovers_queue_from_segment_metadata_when_queue_metadata_is_missing() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            commit_log_segment_size: 8,
            consume_queue_segment_size: crate::file::CONSUME_QUEUE_UNIT_SIZE as u64,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();

        let commit_log_segment = provider
            .create_segment(
                StoreOperation::Load,
                "TopicA/0/commitlog/00000000000000000000".to_owned(),
                FileSegmentType::CommitLog,
                0,
                config.commit_log_segment_size,
            )
            .await?;
        commit_log_segment.append(Bytes::from_static(b"body"), 100).await?;
        commit_log_segment.commit().await?;
        metadata_store
            .upsert_file_segment(commit_log_segment.metadata())
            .await?;

        let consume_queue_segment = provider
            .create_segment(
                StoreOperation::Load,
                "TopicA/0/consumequeue/00000000000000000000".to_owned(),
                FileSegmentType::ConsumeQueue,
                0,
                config.consume_queue_segment_size,
            )
            .await?;
        consume_queue_segment
            .append(
                ConsumeQueueUnit {
                    commit_log_offset: 0,
                    size: 4,
                    tags_code: 1,
                }
                .encode(),
                100,
            )
            .await?;
        consume_queue_segment.commit().await?;
        metadata_store
            .upsert_file_segment(consume_queue_segment.metadata())
            .await?;

        metadata_store.flush().await?;
        let reloaded_metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        reloaded_metadata_store.load().await?;
        let store = TieredFlatFileStore::new(config, reloaded_metadata_store.clone(), provider);
        store.load().await?;

        let flat_file = store
            .get("TopicA", 0)
            .ok_or_else(|| crate::error::internal_failure(rocketmq_store_api::StoreOperation::Load))?;
        assert_eq!(
            flat_file.read_message_by_queue_offset(0).await?,
            Some(Bytes::from_static(b"body"))
        );
        let queue_metadata = reloaded_metadata_store
            .get_queue("TopicA", 0)
            .await?
            .ok_or_else(|| crate::error::internal_failure(rocketmq_store_api::StoreOperation::Load))?;
        assert_eq!(queue_metadata.min_offset, 0);
        assert_eq!(queue_metadata.max_offset, 1);
        Ok(())
    }

    #[test]
    fn parses_flat_file_key_from_segment_path() {
        assert_eq!(
            flat_file_key_from_segment_path("TopicA/3/commitlog/00000000000000000000"),
            Some(FlatFileKey {
                topic: "TopicA".to_owned(),
                queue_id: 3,
            })
        );
        assert_eq!(flat_file_key_from_segment_path("TopicA/3/index/000"), None);
        assert_eq!(flat_file_key_from_segment_path("bad-path"), None);
    }
}
