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

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::sync::{Mutex, Notify};

use self::builder::Builder;
use self::query::Lookup;
pub(crate) use self::sealed::IndexObject;
use self::sealed::SealedFile;
use crate::dispatcher::local_source::{LocalCqUnit, LocalIndexMessage, LocalKeyText, LocalMessage, LocalQueueSource};
use crate::file::flat_file_store::collect_index_keys;
use crate::file::index_file_segment::codec::normalize_entries;
use crate::file::index_file_segment::codec::IndexRecordRef;
use crate::{error, JsonMetadataStore, TieredFlatFile, TieredIndexEntry, TieredStoreConfig, TieredStoreProvider};

const SEALED_PREFIX: &str = "SEALED-";
/// Full local files that may wait for their upload. Beyond this, queues with
/// message keys wait too, so that a failing provider cannot fill the disk.
const MAX_SEALED_FILES: usize = 4;

#[derive(Default)]
struct Active {
    builder: Option<Builder>,
    // Immutable files in publication order. Queries read them until the
    // catalog lists their objects.
    sealed: VecDeque<Arc<SealedFile>>,
}

pub(crate) struct LocalIndex<P> {
    config: Arc<TieredStoreConfig>,
    provider: P,
    metadata: Arc<JsonMetadataStore>,
    metrics: Arc<TieredStoreMetrics>,
    path: PathBuf,
    active: Mutex<Active>,
    // Serializes uploads. Never held while entries are appended or queried.
    publisher: Mutex<()>,
    pub(crate) rotated: Notify,
    pub(crate) source: OnceLock<Arc<dyn LocalQueueSource>>,
}

fn corrupt() -> StoreError {
    error::state_corrupted(StoreOperation::Load)
}

fn io(e: std::io::Error) -> StoreError {
    error::io_failed(StoreOperation::AppendDerived, e)
}

async fn remove(path: &Path) -> Result<(), StoreError> {
    match tokio::fs::remove_file(path).await {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(io(e)),
        _ => Ok(()),
    }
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
            publisher: Mutex::default(),
            rotated: Notify::new(),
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
        let objects = self.metadata.index_objects();
        // A failed checkpoint can leave a file that the catalog already lists.
        let local = active.sealed.iter().filter(|file| !file.listed_in(&objects)).count();
        objects.len() + local + usize::from(active.builder.is_some())
    }

    /// Stages index entries locally, starting at `*cursor`. Each successful batch
    /// advances the cursor, even if a later batch fails. A background publisher
    /// uploads sealed files.
    ///
    /// # Errors
    ///
    /// Returns an error if the sealed-file limit prevents further staging,
    /// rotation, encoding or local file operations fail, or the builder makes
    /// no progress.
    #[cfg(test)]
    pub async fn append(&self, entries: &[TieredIndexEntry], cursor: &mut usize) -> Result<(), StoreError> {
        self.stage(entries, cursor, MAX_SEALED_FILES).await
    }

    /// Stages one upload group whose keys share one text, starting at `*cursor`.
    /// The cursor counts individual key records.
    ///
    /// # Errors
    ///
    /// Returns an error if the sealed-file limit prevents further staging,
    /// rotation, encoding or local file operations fail, or the builder makes
    /// no progress.
    pub(crate) async fn append_group(
        &self,
        group: &IndexGroup<'_>,
        records: &[IndexRecordRef<'_>],
        cursor: &mut usize,
    ) -> Result<(), StoreError> {
        self.stage_group(group, records, cursor, MAX_SEALED_FILES).await
    }

    /// Recovery and fixtures run before the publisher and must stage every entry.
    pub(crate) async fn append_all(&self, entries: &[TieredIndexEntry]) -> Result<(), StoreError> {
        self.stage(entries, &mut 0, usize::MAX).await
    }

    async fn stage(&self, entries: &[TieredIndexEntry], cursor: &mut usize, limit: usize) -> Result<(), StoreError> {
        let mut active = self.active.lock().await;
        loop {
            let next = entries.get(*cursor);
            if !self.rotate_due(&mut active, limit)? && next.is_some() {
                return Err(error::unavailable(StoreOperation::AppendDerived));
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

    async fn stage_group(
        &self,
        group: &IndexGroup<'_>,
        records: &[IndexRecordRef<'_>],
        cursor: &mut usize,
        limit: usize,
    ) -> Result<(), StoreError> {
        let mut active = self.active.lock().await;
        loop {
            let Some(first) = records.get(*cursor).copied() else {
                // A group that exactly fills the file rotates now, like the
                // entry-based path. At the sealed limit it waits like before.
                self.rotate_due(&mut active, limit)?;
                return Ok(());
            };
            if !self.rotate_due(&mut active, limit)? {
                return Err(error::unavailable(StoreOperation::AppendDerived));
            }
            let begin = first.store_timestamp;
            let builder = active.builder.get_or_insert_with(|| Builder::new(&self.config, begin));
            let pending = records[*cursor..].iter().copied();
            let written = match builder.append_records(&self.path, pending, group.messages_len()) {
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
        let _publisher = self.publisher.lock().await;
        let mut active = Active::default();
        let mut rebuild = false;
        let mut files = self.sealed_paths().await?;
        files.push((0, self.path.clone()));
        for (sequence, path) in files {
            if rebuild {
                remove(&path).await?;
                continue;
            }
            let builder = match Builder::restore(&path) {
                Ok(Some(builder)) => builder,
                Ok(None) => continue,
                Err(e)
                    if e.descriptor() == &rocketmq_error::STORAGE_STATE_CORRUPTED
                        && self.source.get().is_some()
                        && self.config.message_index_enable =>
                {
                    // Queue recovery only fills in a missing tail. Drop the
                    // later files too, or it would stop at their records.
                    tracing::warn!("rebuilding damaged local tiered index");
                    rebuild = true;
                    remove(&path).await?;
                    continue;
                }
                Err(e) => return Err(e),
            };
            // A crash after the catalog flush can leave its exact local copy.
            // File bounds alone are not unique when two groups share a
            // millisecond. Only the oldest file can have been published.
            if active.sealed.is_empty() && self.already_published(&path, &builder).await? {
                remove(&path).await?;
            } else if path == self.path {
                active.builder = Some(builder);
            } else {
                active
                    .sealed
                    .push_back(Arc::new(SealedFile::new(sequence, path, builder)));
            }
        }
        *self.active.lock().await = active;
        Ok(())
    }

    async fn sealed_paths(&self) -> Result<Vec<(u64, PathBuf)>, StoreError> {
        let mut files = Vec::new();
        let Some(directory) = self.path.parent() else {
            return Ok(files);
        };
        let mut entries = match tokio::fs::read_dir(directory).await {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(files),
            Err(e) => return Err(io(e)),
        };
        while let Some(entry) = entries.next_entry().await.map_err(io)? {
            let name = entry.file_name();
            let sequence = name
                .to_str()
                .and_then(|name| name.strip_prefix(SEALED_PREFIX))
                .and_then(|sequence| sequence.parse().ok());
            if let Some(sequence) = sequence {
                files.push((sequence, entry.path()));
            }
        }
        files.sort_unstable();
        Ok(files)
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
                self.append_all(&batch).await?;
                batch.clear();
            }
        }
        self.append_all(&batch).await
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

/// Index records of one upload group. The keys borrow one shared text, so
/// staging does not allocate per key.
pub(crate) struct IndexGroup<'a> {
    topic: &'a str,
    queue_id: i32,
    offset: u64,
    messages: &'a [LocalIndexMessage],
    keys: &'a LocalKeyText,
}

impl<'a> IndexGroup<'a> {
    pub(crate) fn new(
        topic: &'a str,
        queue_id: i32,
        offset: u64,
        messages: &'a [LocalIndexMessage],
        keys: &'a LocalKeyText,
    ) -> Self {
        Self {
            topic,
            queue_id,
            offset,
            messages,
            keys,
        }
    }

    fn entries(&self) -> IndexGroupEntries<'a> {
        IndexGroupEntries {
            topic: self.topic,
            queue_id: self.queue_id,
            messages: self.messages,
            keys: self.keys,
            next_message: 0,
            offset: self.offset,
            current: None,
            seen: Vec::new(),
        }
    }

    /// Splits and deduplicates the group keys once, in group order, before
    /// the active index lock is taken.
    pub(crate) fn prepare(&self) -> Vec<IndexRecordRef<'a>> {
        self.entries().collect()
    }

    #[cfg(test)]
    pub(crate) fn prepare_with(&self, mut on_record: impl FnMut()) -> Vec<IndexRecordRef<'a>> {
        let mut records = Vec::new();
        for record in self.entries() {
            on_record();
            records.push(record);
        }
        records
    }

    fn messages_len(&self) -> usize {
        self.messages.len()
    }
}

struct CurrentKeys<'a> {
    message: &'a LocalIndexMessage,
    offset: u64,
    keys: std::str::SplitWhitespace<'a>,
    uniq_key: Option<&'a str>,
    uniq_done: bool,
}

struct IndexGroupEntries<'a> {
    topic: &'a str,
    queue_id: i32,
    messages: &'a [LocalIndexMessage],
    keys: &'a LocalKeyText,
    next_message: usize,
    offset: u64,
    current: Option<CurrentKeys<'a>>,
    seen: Vec<&'a str>,
}

impl<'a> IndexGroupEntries<'a> {
    fn load_next(&mut self) -> bool {
        while self.next_message < self.messages.len() {
            let message: &'a LocalIndexMessage = &self.messages[self.next_message];
            self.next_message += 1;
            let offset = self.offset;
            self.offset = self.offset.saturating_add(message.unit.size as u64);
            if message.store_timestamp < 0 {
                continue;
            }
            self.seen.clear();
            self.current = Some(CurrentKeys {
                message,
                offset,
                keys: message.keys(self.keys).unwrap_or_default().split_whitespace(),
                uniq_key: message.uniq_key(self.keys),
                uniq_done: false,
            });
            return true;
        }
        false
    }
}

impl<'a> Iterator for IndexGroupEntries<'a> {
    type Item = IndexRecordRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.current.is_none() && !self.load_next() {
                return None;
            }
            let key = {
                let Some(current) = &mut self.current else {
                    continue;
                };
                let next = current.keys.next().or_else(|| {
                    if current.uniq_done {
                        None
                    } else {
                        current.uniq_done = true;
                        current.uniq_key
                    }
                });
                let Some(key) = next else {
                    self.current = None;
                    continue;
                };
                if key.is_empty() || self.seen.contains(&key) {
                    continue;
                }
                key
            };
            self.seen.push(key);
            let current = self.current.as_ref()?;
            return Some(IndexRecordRef {
                topic: self.topic,
                key,
                queue_id: self.queue_id,
                queue_offset: current.message.unit.queue_offset,
                commit_log_offset: current.offset,
                message_size: current.message.unit.size as usize,
                store_timestamp: current.message.store_timestamp,
            });
        }
    }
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
