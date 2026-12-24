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

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use parking_lot::Mutex;
use rocketmq_store_api::{StoreError, StoreOperation};

use super::builder::SlotTable;
use super::{corrupt, io, remove, Active, Builder, LocalIndex, MAX_SEALED_FILES, SEALED_PREFIX};
use crate::{error, TieredStoreProvider};

/// One provider write of a sealed file. A default file can exceed 600 MB.
pub(super) const UPLOAD_BYTES: u64 = 8 * 1024 * 1024;

#[cfg_attr(feature = "serde", derive(serde::Deserialize, serde::Serialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct IndexObject {
    pub path: String,
    pub begin_timestamp: i64,
    pub end_timestamp: i64,
    pub entry_count: u32,
}

/// An immutable local file that waits for its publication.
pub(super) struct SealedFile {
    pub path: PathBuf,
    sequence: u64,
    begin_timestamp: i64,
    end_timestamp: i64,
    entry_count: u32,
    // Taken once the slot table on disk is complete.
    heads: Mutex<Option<Arc<SlotTable>>>,
    // Fixed before the first write, so every retry targets the same object.
    object: OnceLock<IndexObject>,
    uploaded: AtomicBool,
}

impl SealedFile {
    pub fn new(sequence: u64, path: PathBuf, builder: Builder) -> Self {
        Self {
            path,
            sequence,
            begin_timestamp: builder.earliest,
            end_timestamp: builder.header.end_timestamp,
            entry_count: builder.header.item_count,
            heads: Mutex::new(Some(Arc::new(builder.heads))),
            object: OnceLock::new(),
            uploaded: AtomicBool::new(false),
        }
    }

    /// Queries need these heads until the file itself is complete.
    pub fn heads(&self) -> Option<Arc<SlotTable>> {
        self.heads.lock().clone()
    }

    /// Add the slot table to the file. A retry or a restart writes the same bytes.
    async fn complete(&self) -> Result<(), StoreError> {
        use tokio::io::{AsyncSeekExt, AsyncWriteExt};
        let Some(heads) = self.heads() else {
            return Ok(());
        };
        let mut file = tokio::fs::OpenOptions::new()
            .write(true)
            .open(&self.path)
            .await
            .map_err(io)?;
        for (position, block) in heads.encoded() {
            file.seek(std::io::SeekFrom::Start(position)).await.map_err(io)?;
            file.write_all(&block).await.map_err(io)?;
        }
        file.flush().await.map_err(io)?;
        *self.heads.lock() = None;
        Ok(())
    }

    pub fn listed_in(&self, objects: &[IndexObject]) -> bool {
        self.object.get().is_some_and(|object| objects.contains(object))
    }
}

impl<P: TieredStoreProvider> LocalIndex<P> {
    /// Only recovery needs this comparison, and only if the last checkpoint
    /// and the leftover file have identical bounds and counts.
    pub(super) async fn already_published(&self, path: &Path, builder: &Builder) -> Result<bool, StoreError> {
        use tokio::io::AsyncReadExt;
        let Some(object) = self.metadata.index_objects().pop() else {
            return Ok(false);
        };
        let h = &builder.header;
        if object.begin_timestamp > builder.earliest
            || object.end_timestamp < h.end_timestamp
            || object.entry_count != h.item_count
        {
            return Ok(false);
        }
        let mut file = tokio::fs::File::open(path).await.map_err(io)?;
        let len = file.metadata().await.map_err(io)?.len();
        let op = StoreOperation::Load;
        if self.provider.segment_size(op, object.path.clone()).await? != len {
            return Ok(false);
        }
        let mut buf = vec![0; 64 * 1024];
        let mut offset = 0;
        while offset < len {
            let n = file.read(&mut buf).await.map_err(io)?;
            if n == 0 || self.provider.read(op, object.path.clone(), offset, n).await?.as_ref() != &buf[..n] {
                return Ok(false);
            }
            offset += n as u64;
        }
        Ok(true)
    }

    /// Move a full or old file aside so that new entries never wait for its
    /// upload. Returns false while too many files are waiting.
    pub(super) fn rotate_due(&self, active: &mut Active, limit: usize) -> Result<bool, StoreError> {
        if !active
            .builder
            .as_ref()
            .is_some_and(|b| b.due(self.config.index_seal_interval))
        {
            return Ok(true);
        }
        if active.sealed.len() >= limit {
            return Ok(false);
        }
        let sequence = active.sealed.back().map_or(1, |file| file.sequence + 1);
        let path = self.path.with_file_name(format!("{SEALED_PREFIX}{sequence:020}"));
        std::fs::rename(&self.path, &path).map_err(io)?;
        if let Some(builder) = active.builder.take() {
            let file = SealedFile::new(sequence, path, builder);
            active.sealed.push_back(Arc::new(file));
            self.rotated.notify_one();
        }
        Ok(true)
    }

    /// Publish the waiting files in order. Appends and queries continue
    /// meanwhile. A file that fails stays first in line for the next call.
    /// `may_write` is checked before each provider or catalog write.
    pub(crate) async fn seal_due(&self, may_write: impl Fn() -> bool + Send + Sync) -> Result<(), StoreError> {
        self.rotate_due(&mut *self.active.lock().await, MAX_SEALED_FILES)?;
        let _publisher = self.publisher.lock().await;
        loop {
            let waiting: Vec<_> = self.active.lock().await.sealed.iter().cloned().collect();
            // Release the memory of every table before a slow or failing upload.
            for file in &waiting {
                file.complete().await?;
            }
            let Some(file) = waiting.first() else {
                return Ok(());
            };
            if !self.publish(file, &may_write).await? {
                return Ok(());
            }
            self.active.lock().await.sealed.pop_front();
        }
    }

    /// Wait for a publication that started before the write permission ended.
    pub(crate) async fn publisher_idle(&self) {
        drop(self.publisher.lock().await);
    }

    /// Publish once per file. A failed checkpoint leaves the same object and
    /// the local file available for a retry, including after a lost acknowledgement.
    async fn publish(&self, file: &SealedFile, may_write: &(impl Fn() -> bool + Sync)) -> Result<bool, StoreError> {
        let object = match file.object.get() {
            Some(object) => object,
            None => {
                let mut end = file.end_timestamp;
                // Two full files can cover exactly the same millisecond. Widen only
                // the inclusive catalog upper bound to keep published paths immutable.
                for object in self.metadata.index_objects() {
                    if object.begin_timestamp == file.begin_timestamp && object.end_timestamp >= end {
                        end = object.end_timestamp.checked_add(1).ok_or_else(corrupt)?;
                    }
                }
                file.object.get_or_init(|| IndexObject {
                    path: format!("index/{:020}-{end:020}", file.begin_timestamp),
                    begin_timestamp: file.begin_timestamp,
                    end_timestamp: end,
                    entry_count: file.entry_count,
                })
            }
        };
        if !file.uploaded.load(Ordering::Acquire) {
            if !self.upload(&file.path, &object.path, may_write).await? {
                return Ok(false);
            }
            file.uploaded.store(true, Ordering::Release);
        }
        if !may_write() {
            return Ok(false);
        }
        self.metadata.publish_index(object).await?;
        remove(&file.path).await?;
        Ok(true)
    }

    async fn upload(
        &self,
        local: &Path,
        path: &str,
        may_write: &(impl Fn() -> bool + Sync),
    ) -> Result<bool, StoreError> {
        use tokio::io::AsyncReadExt;
        let op = StoreOperation::AppendDerived;
        let mut file = tokio::fs::File::open(local).await.map_err(io)?;
        let length = file.metadata().await.map_err(io)?.len();
        let mut offset = 0;
        while offset < length {
            if !may_write() {
                return Ok(false);
            }
            let size = (length - offset).min(UPLOAD_BYTES) as usize;
            let mut chunk = vec![0; size];
            file.read_exact(&mut chunk).await.map_err(io)?;
            let start = std::time::Instant::now();
            let result = self.provider.write(op, path.to_owned(), offset, chunk.into()).await;
            self.metrics.record_provider_write(
                path,
                result.as_ref().copied().unwrap_or_default() as u64,
                matches!(result, Ok(written) if written == size),
                start.elapsed().as_millis() as u64,
            );
            if result? != size {
                return Err(error::contract_error(&rocketmq_error::STORAGE_WRITE_FAILED, op));
            }
            offset += size as u64;
        }
        self.provider.sync(op, path.to_owned()).await?;
        Ok(true)
    }
}
