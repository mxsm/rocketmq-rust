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

use dashmap::DashMap;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;

use crate::config::TieredStoreConfig;
use crate::dispatcher::TieredDispatchRequest;
use crate::fetcher::read_ahead_cache::ReadAheadCache;
use crate::file::FileSegmentStatus;
use crate::file::FileSegmentType;
use crate::file::IndexFileSegment;
use crate::file::TieredFlatFile;
use crate::file::TieredIndexEntry;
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
    cleanup_metrics: parking_lot::Mutex<CleanupMetrics>,
    pub(crate) deletions: Arc<TopicDeletions>,
    capabilities: TieredProviderCapabilities,
    index_updates: tokio::sync::RwLock<()>,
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
        self.index_file.segment_count().await
    }

    pub fn get_or_create(&self, topic: String, queue_id: i32) -> Result<Arc<TieredFlatFile<P>>, StoreError> {
        self.open_file(topic, queue_id, None)
            .ok()
            .flatten()
            .ok_or_else(|| crate::error::unavailable(StoreOperation::AppendDerived))
    }

    pub(crate) async fn for_dispatch(
        &self,
        request: &TieredDispatchRequest,
    ) -> Result<Option<Arc<TieredFlatFile<P>>>, StoreError> {
        loop {
            match self.open_file(request.topic.clone(), request.queue_id, Some(request.commit_log_offset)) {
                Ok(file) => return Ok(file),
                // Only a recreated topic must wait. Recheck the watermark in
                // case the new generation was deleted while this one drained.
                Err(done) => tokio::select! {
                    _ = done.cancelled() => {}
                    _ = self.deletions.stopped.cancelled() => return Err(crate::error::unavailable(StoreOperation::AppendDerived)),
                },
            }
        }
    }

    fn open_file(
        &self,
        topic: String,
        queue_id: i32,
        source_offset: Option<i64>,
    ) -> Result<Option<Arc<TieredFlatFile<P>>>, tokio_util::sync::CancellationToken> {
        let key = FlatFileKey {
            topic: topic.clone(),
            queue_id,
        };
        // Check under the map entry guard so an old writer cannot insert a
        // new file between a successful watermark check and map removal.
        let entry = self.files.entry(key);
        if source_offset.is_some_and(|offset| self.deletions.skips(&topic, offset)) {
            return Ok(None);
        }
        if let Some(done) = self.deletions.completion(&topic) {
            return Err(done);
        }
        let entry = entry.or_insert_with(|| {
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
        Ok(Some(entry.value().clone()))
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

        // Recreated queues can reuse physical offsets, so remove stale keys
        // before admitting writes under this name again.
        {
            let _exclusive = self.index_updates.write().await;
            let mut entries = self.index_entries_for_compaction().await?;
            let previous = entries.len();
            entries.retain(|entry| entry.topic != topic);
            if entries.len() < previous {
                self.index_file.compact_entries(&entries).await?;
            }
        }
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
        if let Err(error) = self.compact_index_file(now_millis).await {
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

    pub async fn append_index(
        &self,
        request: &TieredDispatchRequest,
        tiered_commit_log_offset: u64,
    ) -> Result<(), StoreError> {
        if !self.config.message_index_enable || request.store_timestamp < 0 || request.message_size <= 0 {
            return Ok(());
        }

        let entries = build_index_entries(request, tiered_commit_log_offset);
        if entries.is_empty() {
            return Ok(());
        }

        let _shared = self
            .index_updates
            .try_read()
            .map_err(|_| crate::error::unavailable(StoreOperation::AppendDerived))?;
        for entry in entries {
            self.index_file.append_entry(&entry).await?;
        }
        Ok(())
    }

    pub(crate) async fn append_index_group(
        &self,
        topic: &str,
        queue_id: i32,
        mut offset: u64,
        messages: &[crate::dispatcher::local_source::LocalMessage],
    ) -> Result<(), StoreError> {
        let mut entries = Vec::with_capacity(messages.len());
        for message in messages {
            if message.store_timestamp >= 0 {
                let keys = collect_index_keys(message.keys.as_deref(), message.uniq_key.as_deref(), None);
                entries.extend(keys.into_iter().map(|key| TieredIndexEntry {
                    topic: topic.to_owned(),
                    key,
                    queue_id,
                    queue_offset: message.unit.queue_offset,
                    commit_log_offset: offset,
                    message_size: message.unit.size as usize,
                    store_timestamp: message.store_timestamp,
                }));
            }
            offset += message.unit.size as u64;
        }
        if entries.is_empty() {
            return Ok(());
        }
        let _shared = self
            .index_updates
            .try_read()
            .map_err(|_| crate::error::unavailable(StoreOperation::AppendDerived))?;
        self.index_file
            .append_group(
                entries,
                self.capabilities.supports(TieredProviderCapability::AtomicWrite),
            )
            .await
    }

    pub(crate) async fn query_index_entries(
        &self,
        topic: &str,
        key: &str,
        max_num: usize,
        begin: i64,
        end: i64,
    ) -> Result<Vec<TieredIndexEntry>, StoreError> {
        if max_num == 0 || topic.is_empty() || key.is_empty() || end < begin {
            return Ok(Vec::new());
        }

        if self.index_file.segment_count().await? == 0 {
            return Ok(Vec::new());
        }

        self.index_file.query_entries(topic, key, max_num, begin, end).await
    }

    async fn recover_index_file(&self) -> Result<(), StoreError> {
        // Validate the authoritative file before retiring the old copy.
        let populated = self.index_file.segment_count().await? > 0 && !self.index_file.load_entries().await?.is_empty();
        self.metadata_store
            .migrate_legacy_index(&self.index_file, populated)
            .await
    }

    async fn compact_index_file(&self, now_millis: i64) -> Result<(), StoreError> {
        let _exclusive = self.index_updates.write().await;
        let mut entries = self.index_entries_for_compaction().await?;
        let original_len = entries.len();
        // Compaction entries are sorted by topic. Resolve the retention once
        // per group, including topics that have no open flat files.
        let mut group: Option<(String, i64)> = None;
        entries.retain(|entry| {
            if let Some((topic, cutoff)) = &group {
                if *topic == entry.topic {
                    return entry.store_timestamp >= *cutoff;
                }
            }
            let cutoff = self
                .metadata_store
                .retention_cutoff(&entry.topic, now_millis, self.config.file_reserved_time);
            group = Some((entry.topic.clone(), cutoff));
            entry.store_timestamp >= cutoff
        });
        if entries.len() == original_len {
            return Ok(());
        }
        self.index_file.compact_entries(&entries).await
    }

    async fn index_entries_for_compaction(&self) -> Result<Vec<TieredIndexEntry>, StoreError> {
        let mut entries = self.index_file.load_entries().await?;
        entries.sort_by_key(|entry| {
            (
                entry.topic.clone(),
                entry.key.clone(),
                entry.store_timestamp,
                entry.queue_id,
                entry.queue_offset,
            )
        });
        entries.dedup();
        Ok(entries)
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

fn build_index_entries(request: &TieredDispatchRequest, tiered_commit_log_offset: u64) -> Vec<TieredIndexEntry> {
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

fn collect_index_keys(raw_keys: Option<&str>, uniq_key: Option<&str>, offset_id: Option<&str>) -> Vec<String> {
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
            request.commit_log_offset = 4 * offset;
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
        assert_eq!(store.index_file.load_entries().await?.len(), 1000);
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
                assert_eq!(store.index_file.segment_count().await?, 1);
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
        assert_eq!(store.index_file.load_entries().await?.len(), entries.len());
        assert_eq!(metadata.successful_persist_count(), 1);
        Ok(())
    }

    fn test_request(timestamp: i64, keys: &str) -> TieredDispatchRequest {
        TieredDispatchRequest {
            topic: "TopicA".to_owned(),
            queue_id: 0,
            queue_offset: 1,
            commit_log_offset: 0,
            message_size: 4,
            tags_code: 0,
            store_timestamp: timestamp,
            keys: Some(keys.to_owned()),
            uniq_key: Some("uniqA".to_owned()),
            offset_id: None,
            sys_flag: 0,
            body: None,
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
            index_file_max_index_num: 16,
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
        let compacted_entries = store.index_file.load_entries().await?;
        assert!(!compacted_entries.is_empty());
        assert!(compacted_entries.iter().all(|entry| entry.store_timestamp >= 190_000));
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
        store.append_index(&request, 0).await?;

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
        assert_eq!(store.index_file.segment_count().await?, 1);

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
