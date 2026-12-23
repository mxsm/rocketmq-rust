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

//! Local writable index and immutable, range-readable provider objects.

mod builder;
mod query;
mod sealed;

use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::sync::Mutex;

use self::builder::Builder;
use self::query::Lookup;
pub(crate) use self::sealed::IndexObject;
use crate::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueSource};
use crate::file::flat_file_store::collect_index_keys;
use crate::file::index_file_segment::codec::normalize_entries;
use crate::{error, JsonMetadataStore, TieredFlatFile, TieredIndexEntry, TieredStoreConfig, TieredStoreProvider};

#[derive(Default)]
struct Active {
    builder: Option<Builder>,
    pending: Option<IndexObject>,
}

pub(crate) struct LocalIndex<P> {
    config: Arc<TieredStoreConfig>,
    provider: P,
    metadata: Arc<JsonMetadataStore>,
    metrics: Arc<TieredStoreMetrics>,
    path: PathBuf,
    active: Mutex<Active>,
    pub(crate) source: OnceLock<Arc<dyn LocalQueueSource>>,
}

fn corrupt() -> StoreError {
    error::state_corrupted(StoreOperation::Load)
}

fn io(e: std::io::Error) -> StoreError {
    error::io_failed(StoreOperation::AppendDerived, e)
}

impl<P: TieredStoreProvider> LocalIndex<P> {
    pub fn new(
        config: Arc<TieredStoreConfig>,
        provider: P,
        metadata: Arc<JsonMetadataStore>,
        metrics: Arc<TieredStoreMetrics>,
    ) -> Self {
        let path = config
            .store_path_root_dir
            .join("config")
            .join("tiered-index")
            .join("UNSEALED");
        Self {
            config,
            provider,
            metadata,
            metrics,
            path,
            active: Mutex::default(),
            source: OnceLock::new(),
        }
    }

    pub fn tick_interval(&self) -> std::time::Duration {
        self.config
            .index_seal_interval
            .clamp(std::time::Duration::from_millis(1), std::time::Duration::from_secs(1))
    }

    pub async fn count(&self) -> usize {
        let active = self.active.lock().await;
        self.metadata.index_objects().len() + usize::from(active.builder.is_some() && active.pending.is_none())
    }

    /// The cursor belongs to the in-flight group. A publication error may occur
    /// after several complete files and before the remaining entries have been staged.
    pub async fn append(&self, entries: &[TieredIndexEntry], cursor: &mut usize) -> Result<(), StoreError> {
        let mut active = self.active.lock().await;
        loop {
            let next = entries.get(*cursor);
            if active.pending.is_some()
                || active
                    .builder
                    .as_ref()
                    .is_some_and(|b| b.due(self.config.index_seal_interval))
            {
                self.seal(&mut active).await?;
            }
            let Some(next) = next else { return Ok(()) };
            let builder = active
                .builder
                .get_or_insert_with(|| Builder::new(&self.config, next.store_timestamp));
            let written = match builder.append(&self.path, &entries[*cursor..]) {
                Ok(count) => count,
                Err(err) => {
                    if builder.header.item_count == 0 {
                        active.builder = None;
                    }
                    return Err(err);
                }
            };
            if written == 0 {
                return Err(corrupt());
            }
            *cursor += written;
        }
    }

    pub async fn query(
        &self,
        topic: &str,
        key: &str,
        limit: usize,
        begin: i64,
        end: i64,
    ) -> Result<Vec<TieredIndexEntry>, StoreError> {
        self.lookup(&Lookup {
            topic,
            key,
            limit,
            begin,
            end,
        })
        .await
    }

    pub async fn restore(&self) -> Result<(), StoreError> {
        let builder = match Builder::restore(&self.path) {
            Ok(builder) => builder,
            Err(e)
                if e.descriptor() == &rocketmq_error::STORAGE_STATE_CORRUPTED
                    && self.source.get().is_some()
                    && self.config.message_index_enable =>
            {
                tracing::warn!("rebuilding damaged local tiered index");
                tokio::fs::remove_file(&self.path).await.map_err(io)?;
                None
            }
            Err(e) => return Err(e),
        };
        // A crash after the catalog flush can leave its exact local copy.
        // File bounds alone are not unique when two groups share a millisecond.
        if let Some(file) = &builder {
            if self.already_published(file).await? {
                tokio::fs::remove_file(&self.path).await.map_err(io)?;
                return Ok(());
            }
        }
        self.active.lock().await.builder = builder;
        Ok(())
    }

    /// Catch up a missing or torn active tail, including the boundary millisecond:
    /// a full object can end partway through a single record's key list.
    pub async fn recover_queue(
        &self,
        file: &TieredFlatFile<P>,
        legacy: Option<&crate::IndexFileSegment<P>>,
    ) -> Result<(), StoreError> {
        let Some(source) = self.source.get().filter(|_| self.config.message_index_enable) else {
            return Ok(());
        };
        let end = file.consume_queue_commit_offset();
        let mut offset = file.consume_queue_min_offset();
        if end <= offset {
            return Ok(());
        }
        let objects = self.metadata.index_objects();
        let boundary = objects.last().map_or(0, |object| object.end_timestamp);
        // Inspect the tail first. A valid local file normally covers the last
        // record already. Older queues may lag the last object's global time.
        let mut start = end;
        while start > offset {
            let Some(message) = decode(file, source.as_ref(), start - 1).await? else {
                // No decoder means a synthetic source. A missing unit is a gap:
                // include earlier retained extents when replaying the tail.
                if file.read_consume_queue_unit(start - 1).await?.is_none() {
                    start = offset;
                }
                break;
            };
            let mut entries = Vec::new();
            collect(
                &mut entries,
                file.topic(),
                file.queue_id(),
                message.unit.commit_log_offset as u64,
                &message,
            );
            if !entries.is_empty() {
                let mut complete = true;
                for entry in &entries {
                    if !self.contains(entry, legacy).await? {
                        complete = false;
                        break;
                    }
                }
                if complete {
                    break;
                }
            }
            start -= 1;
            if message.store_timestamp < boundary && entries.is_empty() {
                break;
            }
        }
        offset = start;
        let mut batch = Vec::new();
        while offset < end {
            let Some(message) = decode(file, source.as_ref(), offset).await? else {
                let Some(next) = file.next_queue_extent(offset) else {
                    break;
                };
                offset = next;
                continue;
            };
            let position = message.unit.commit_log_offset as u64;
            let mut keys = Vec::new();
            collect(&mut keys, file.topic(), file.queue_id(), position, &message);
            for key in keys {
                if !self.contains(&key, legacy).await? {
                    batch.push(key);
                }
            }
            offset += 1;
            if batch.len() >= 1024 {
                self.append(&batch, &mut 0).await?;
                batch.clear();
            }
        }
        self.append(&batch, &mut 0).await
    }

    /// Deleted topics may reuse both a queue offset and a physical position.
    /// Check the original keys before exposing a record through an older object.
    pub(crate) fn matches(&self, entry: &TieredIndexEntry, bytes: &bytes::Bytes) -> Result<bool, StoreError> {
        let Some(source) = self.source.get() else {
            return Ok(true);
        };
        let unit = LocalCqUnit {
            queue_offset: entry.queue_offset,
            commit_log_offset: entry.commit_log_offset as i64,
            size: entry.message_size as i32,
            tags_code: 0,
        };
        let Some(decoded) = source.decode_index_message(&unit, bytes.clone())? else {
            return Ok(true);
        };
        Ok(decoded.uniq_key.as_deref() == Some(&entry.key)
            || decoded
                .keys
                .as_deref()
                .is_some_and(|keys| keys.split_whitespace().any(|key| key == entry.key)))
    }

    async fn contains(
        &self,
        entry: &TieredIndexEntry,
        legacy: Option<&crate::IndexFileSegment<P>>,
    ) -> Result<bool, StoreError> {
        let hits = self
            .query(
                &entry.topic,
                &entry.key,
                usize::MAX,
                entry.store_timestamp.saturating_sub(999),
                entry.store_timestamp.saturating_add(999),
            )
            .await?;
        let matches = |hit: &TieredIndexEntry| {
            hit.queue_id == entry.queue_id
                && hit.queue_offset == entry.queue_offset
                && hit.commit_log_offset == entry.commit_log_offset
                && hit.message_size == entry.message_size
        };
        if hits.iter().any(matches) {
            return Ok(true);
        }
        if let Some(file) = legacy {
            let old = file
                .query_entries(
                    &entry.topic,
                    &entry.key,
                    usize::MAX,
                    entry.store_timestamp.saturating_sub(999),
                    entry.store_timestamp,
                )
                .await?;
            return Ok(old.iter().any(matches));
        }
        Ok(false)
    }
}

async fn decode<P: TieredStoreProvider>(
    file: &TieredFlatFile<P>,
    source: &dyn LocalQueueSource,
    offset: i64,
) -> Result<Option<LocalMessage>, StoreError> {
    let Some(cq) = file.read_consume_queue_unit(offset).await? else {
        return Ok(None);
    };
    let unit = LocalCqUnit {
        queue_offset: offset,
        commit_log_offset: cq.commit_log_offset,
        size: cq.size,
        tags_code: cq.tags_code,
    };
    let Some(bytes) = file
        .read_commit_log(unit.commit_log_offset as u64, unit.size as usize)
        .await?
    else {
        return Ok(None);
    };
    source.decode_index_message(&unit, bytes)
}

pub(crate) fn collect(
    entries: &mut Vec<TieredIndexEntry>,
    topic: &str,
    queue_id: i32,
    offset: u64,
    message: &LocalMessage,
) {
    if message.store_timestamp < 0 {
        return;
    }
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

pub(crate) fn merge(entries: &mut Vec<TieredIndexEntry>, limit: usize) {
    normalize_entries(entries);
    entries.dedup_by(|a, b| {
        a.queue_id == b.queue_id && a.queue_offset == b.queue_offset && a.commit_log_offset == b.commit_log_offset
    });
    if entries.len() > limit {
        entries.drain(..entries.len() - limit);
    }
}

#[cfg(all(test, feature = "serde"))]
mod tests;
