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

//! Per-queue Java V1 publication. The dispatcher owns the uploader and polls
//! its deadline. Only an acknowledged CURRENT moves the durable watermark.

pub mod handoff;
mod index;
pub(super) mod multipart;
mod prepend;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::Properties;
use tokio::time::Instant;

use super::backend::{CloudObjectBackend, CloudStoreError, RequestContext};
use super::fencing::{WriterSession, WriterState};
use super::format::ManifestPageV1;
use super::metadata::{MetadataError, Publication};
use super::{
    ChunkManifestV1, ChunkV1, Digest, FormatError, ObjectKind, ObjectRef, QueueCheckpointV1, StorageFormat, UploadMode,
};
use crate::codec::{IndexRecord, JavaIndex, JavaV1Codec, RecordCodecError, TieredRecordCodec};
use crate::file::{ConsumeQueueUnit, CONSUME_QUEUE_UNIT_SIZE};

pub const COMMIT_LOG_PAGE_BYTES: usize = 1024 * 1024;
pub const CONSUME_QUEUE_PAGE_BYTES: usize = 64 * 1024;
pub const INDEX_SLOTS: u32 = 1024;

#[derive(Clone, Copy, Debug)]
pub struct ChunkConfig {
    pub target_size: usize,
    pub max_delay: Duration,
    pub index_enabled: bool,
    pub part_size: usize,
}

impl Default for ChunkConfig {
    fn default() -> Self {
        Self {
            target_size: 16 * 1024 * 1024,
            max_delay: Duration::from_secs(30),
            index_enabled: true,
            part_size: 16 * 1024 * 1024,
        }
    }
}

#[derive(Debug)]
pub enum UploadError {
    InvalidConfig,
    UnsupportedProfile,
    Position,
    Record(RecordCodecError),
    Metadata(MetadataError),
}

impl fmt::Display for UploadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidConfig => f.write_str("invalid tiered chunk configuration"),
            Self::UnsupportedProfile => f.write_str("expected Java V1 streaming chunks"),
            Self::Position => f.write_str("record does not match the next queue or log position"),
            Self::Record(error) => error.fmt(f),
            Self::Metadata(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for UploadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Record(error) => Some(error),
            Self::Metadata(error) => Some(error),
            Self::InvalidConfig | Self::UnsupportedProfile | Self::Position => None,
        }
    }
}

impl From<RecordCodecError> for UploadError {
    fn from(error: RecordCodecError) -> Self {
        Self::Record(error)
    }
}

impl From<MetadataError> for UploadError {
    fn from(error: MetadataError) -> Self {
        Self::Metadata(error)
    }
}

impl From<CloudStoreError> for UploadError {
    fn from(error: CloudStoreError) -> Self {
        MetadataError::from(error).into()
    }
}

impl From<FormatError> for UploadError {
    fn from(error: FormatError) -> Self {
        MetadataError::Invalid(error).into()
    }
}

#[derive(Default)]
struct Batch {
    log: Vec<u8>,
    cq: Vec<u8>,
    deadline: Option<Instant>,
    first_ms: u64,
    last_ms: u64,
}

struct Sealed {
    log: Bytes,
    cq: Bytes,
    index: Option<Bytes>,
    manifest: ChunkManifestV1,
    next: QueueCheckpointV1,
}

/// In-memory data survives transient failures. After a process restart,
/// replay the local queue from the remote checkpoint's exclusive end.
pub struct ChunkUploader<B> {
    owner: WriterSession<B>,
    topic: String,
    config: ChunkConfig,
    base: Digest,
    log_start: u64,
    next_offset: u64,
    source_end: u64,
    batch: Batch,
    pending: Option<Sealed>,
    staged: Option<tokio::sync::OwnedRwLockReadGuard<()>>,
}

impl<B: CloudObjectBackend> ChunkUploader<B> {
    /// Resume a queue, loading only the final manifest to derive its CL end.
    ///
    /// # Errors
    /// Rejects an invalid configuration, an incompatible profile, or a broken
    /// chain. The controller must have authorized this writer term.
    pub async fn open(
        ctx: &RequestContext,
        mut owner: WriterSession<B>,
        topic: impl Into<String>,
        config: ChunkConfig,
    ) -> Result<Self, UploadError> {
        let topic = topic.into();
        if topic.trim().is_empty()
            || config.target_size == 0
            || config.part_size == 0
            || config.max_delay.is_zero()
            || Instant::now().checked_add(config.max_delay).is_none()
        {
            return Err(UploadError::InvalidConfig);
        }
        owner.refresh(ctx).await?;
        let publication = owner.publication();
        let cp = publication.checkpoint();
        if cp.profile.storage_format != StorageFormat::JavaV1 || cp.profile.upload_mode != UploadMode::StreamingChunk {
            return Err(UploadError::UnsupportedProfile);
        }
        if config.index_enabled && i32::try_from(cp.queue.topic_id).is_err() {
            return Err(UploadError::InvalidConfig);
        }
        let log_start = if cp.visible_queue_offset == cp.min_queue_offset {
            cp.source_commit_log_offset
        } else {
            owner
                .store()
                .manifest_at(ctx, publication, cp.visible_queue_offset - 1)
                .await?
                .and_then(|m| m.chunks.last().map(|c| c.commit_log.end))
                .ok_or(UploadError::Position)?
        };
        Ok(Self {
            base: publication.digest(),
            next_offset: cp.visible_queue_offset,
            source_end: cp.source_commit_log_offset,
            owner,
            topic,
            config,
            log_start,
            batch: Batch::default(),
            pending: None,
            staged: None,
        })
    }

    pub fn session(&self) -> &WriterSession<B> {
        &self.owner
    }

    /// Reopen the uploader if another operation publishes a new checkpoint.
    pub fn session_mut(&mut self) -> &mut WriterSession<B> {
        &mut self.owner
    }

    pub fn into_session(self) -> WriterSession<B> {
        self.owner
    }

    pub fn publication(&self) -> &Publication {
        self.owner.publication()
    }

    /// Includes buffered records. This value cannot release the local WAL.
    pub fn next_queue_offset(&self) -> u64 {
        self.next_offset
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.batch.deadline
    }

    /// Encoded bytes that wait for the next publication.
    pub fn buffered_bytes(&self) -> usize {
        self.batch.log.len() + self.batch.cq.len()
    }

    fn check_owner(&self, ctx: &RequestContext) -> Result<(), UploadError> {
        if self.owner.state() != WriterState::Active || ctx.writer_epoch != self.publication().checkpoint().writer_epoch
        {
            return Err(MetadataError::Fenced.into());
        }
        if matches!(self.publication().deletion(), Some(super::format::DeletionV1::Sweep(_))) {
            return Err(MetadataError::Conflict.into());
        }
        if self.base != self.publication().digest() {
            return Err(MetadataError::Conflict.into());
        }
        Ok(())
    }

    /// Validate and copy a complete local CommitLog frame. Only its original
    /// physical offset is replaced. If automatic flush fails, retry [`Self::flush`]
    /// before replaying anything from [`Self::next_queue_offset`].
    ///
    /// # Errors
    /// Reports invalid frames, out-of-order positions or a failed publication.
    pub async fn append(&mut self, ctx: &RequestContext, frame: &[u8], tags_code: i64) -> Result<(), UploadError> {
        self.flush_due(ctx).await?;
        self.check_owner(ctx)?;
        let message = JavaV1Codec.decode_commit_log(frame)?;
        let meta = &message.meta;
        let source = meta.commit_log_offset as u64;
        let timestamp = u64::try_from(meta.store_timestamp).map_err(|_| UploadError::Position)?;
        if message.topic != self.topic
            || meta.queue_id as u32 != self.publication().checkpoint().queue.queue_id
            || meta.queue_offset as u64 != self.next_offset
            || source < self.source_end
        {
            return Err(UploadError::Position);
        }
        let offset = self
            .log_start
            .checked_add(self.batch.log.len() as u64)
            .and_then(|n| i64::try_from(n).ok())
            .ok_or(UploadError::Position)?;
        let unit = ConsumeQueueUnit {
            commit_log_offset: offset,
            size: meta.store_size,
            tags_code,
        };
        let cq = JavaV1Codec.encode_consume_queue(&unit)?;
        let batch = &mut self.batch;
        if batch.log.is_empty() {
            batch.deadline = Some(
                Instant::now()
                    .checked_add(self.config.max_delay)
                    .ok_or(UploadError::InvalidConfig)?,
            );
            batch.first_ms = timestamp;
        }
        batch.last_ms = batch.last_ms.max(timestamp);
        message.append_to(&mut batch.log, offset)?;
        batch.cq.extend_from_slice(&cq);
        self.source_end = source + frame.len() as u64;
        self.next_offset += 1;
        self.flush_due(ctx).await
    }

    /// Called by the owning dispatch task at the oldest buffered deadline.
    ///
    /// # Errors
    /// Propagates publication failures and keeps the sealed batch available.
    pub async fn flush_due(&mut self, ctx: &RequestContext) -> Result<(), UploadError> {
        if self.pending.is_some()
            || self.batch.log.len() >= self.config.target_size
            || self.deadline().is_some_and(|t| Instant::now() >= t)
        {
            self.flush(ctx).await?;
        }
        Ok(())
    }

    /// Publish the CL, CQ, optional Java index and manifest in one CAS.
    ///
    /// # Errors
    /// Incomplete uploads stay invisible. The same sealed proposal and object
    /// keys are reused across retries until a confirmed swap or ownership loss.
    pub async fn flush(&mut self, ctx: &RequestContext) -> Result<(), UploadError> {
        self.check_owner(ctx)?;
        if self.pending.is_none() {
            if self.batch.log.is_empty() {
                return Ok(());
            }
            // Keep staged objects pinned across cancellation and retries.
            let staged = self
                .owner
                .store()
                .uploads(self.publication().checkpoint().queue)
                .try_read_owned()
                .map_err(|_| MetadataError::Conflict)?;
            self.pending = Some(self.seal()?);
            self.staged = Some(staged);
        }
        let batch = self.pending.as_ref().ok_or(UploadError::Position)?;
        let ctx = RequestContext {
            expected_checksum: None,
            ..ctx.clone()
        };
        let mut next = batch.next.clone();
        let chunk = &batch.manifest.chunks[0];
        let put = |reference: ObjectRef, body: Bytes| (reference.key(next.queue, next.source_epoch), reference, body);
        let mut writes = vec![
            put(chunk.commit_log, batch.log.clone()),
            put(chunk.consume_queue, batch.cq.clone()),
        ];
        if let (Some(reference), Some(index)) = (batch.manifest.index, &batch.index) {
            writes.push(put(reference, index.clone()));
        }
        let reference = batch.manifest.reference()?;
        writes.push(put(reference, Bytes::from(batch.manifest.encode()?)));
        for (key, object, bytes) in writes {
            multipart::put(&mut self.owner, &ctx, &key, object, bytes, self.config.part_size).await?;
        }
        next.manifests.push(reference);
        compact(&self.owner, &ctx, &mut next).await?;
        let published = self.owner.publish(&ctx, &next).await?;
        self.base = published.digest();
        self.log_start = chunk.commit_log.end;
        self.pending = None;
        self.staged = None;
        self.batch = Batch::default();
        Ok(())
    }

    fn seal(&mut self) -> Result<Sealed, UploadError> {
        let mut next = self.publication().successor();
        let start = next.visible_queue_offset;
        let batch = &mut self.batch;
        let log = ObjectRef::new(
            ObjectKind::CommitLog,
            self.log_start,
            self.log_start + batch.log.len() as u64,
            &batch.log,
        )?;
        let cq = ObjectRef::new(ObjectKind::ConsumeQueue, start, self.next_offset, &batch.cq)?;
        let index = if self.config.index_enabled {
            Some(build_index(batch, &next, &self.topic)?)
        } else {
            None
        };
        let index_ref = index
            .as_ref()
            .map(|bytes| ObjectRef::new(ObjectKind::Index, start, self.next_offset, bytes))
            .transpose()?;
        if let Some(reference) =
            index_ref.filter(|_| start == next.index_visible_queue_offset.max(next.min_queue_offset))
        {
            next.index_generation = Some(reference);
            next.index_visible_queue_offset = reference.end;
        }
        next.visible_queue_offset = self.next_offset;
        next.source_commit_log_offset = self.source_end;
        next.created_at_ms = next.created_at_ms.max(batch.last_ms);
        let manifest = ChunkManifestV1 {
            queue: next.queue,
            source_epoch: next.source_epoch,
            chunks: vec![ChunkV1 {
                commit_log: log,
                consume_queue: cq,
                first_timestamp_ms: batch.first_ms,
                last_timestamp_ms: batch.last_ms,
                commit_log_pages: pages(&batch.log, COMMIT_LOG_PAGE_BYTES),
                consume_queue_pages: pages(&batch.cq, CONSUME_QUEUE_PAGE_BYTES),
            }],
            index: index_ref,
        };
        Ok(Sealed {
            log: Bytes::from(std::mem::take(&mut batch.log)),
            cq: Bytes::from(std::mem::take(&mut batch.cq)),
            index,
            manifest,
            next,
        })
    }
}

fn pages(bytes: &[u8], size: usize) -> Vec<Digest> {
    if bytes.len() <= size {
        Vec::new()
    } else {
        bytes.chunks(size).map(Digest::of).collect()
    }
}

fn build_index(batch: &Batch, next: &QueueCheckpointV1, topic: &str) -> Result<Bytes, UploadError> {
    let id = i32::try_from(next.queue.topic_id).map_err(|_| UploadError::InvalidConfig)?;
    let mut index = JavaIndex::new(
        batch.first_ms as i64,
        INDEX_SLOTS,
        64_000_000,
        BTreeMap::from([(topic.to_owned(), id)]),
    )?;
    let mut cursor = 0;
    for bytes in batch.cq.chunks_exact(CONSUME_QUEUE_UNIT_SIZE) {
        let unit = JavaV1Codec.decode_consume_queue(bytes)?;
        let end = cursor + unit.size as usize;
        let frame = batch.log.get(cursor..end).ok_or(UploadError::Position)?;
        let message = JavaV1Codec.validate_reference(&unit, frame)?;
        let [keys, unique] = Properties::get_all_from_text(
            message.properties,
            [
                MessageConst::PROPERTY_KEYS,
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
            ],
        );
        let mut seen = HashSet::new();
        for key in keys.unwrap_or_default().split_whitespace().chain(unique) {
            if !key.is_empty() && seen.insert(key) {
                index.push(IndexRecord {
                    topic,
                    key,
                    queue_id: message.meta.queue_id,
                    offset: unit.commit_log_offset,
                    size: unit.size,
                    timestamp: message.meta.store_timestamp,
                })?;
            }
        }
        cursor = end;
    }
    Ok(index.encode_compact()?)
}

// Base-32 carry. Each directory is written once and never expanded into
// future checkpoints. At most 31 roots per height fit even for u64 offsets.
async fn compact<B: CloudObjectBackend>(
    owner: &WriterSession<B>,
    ctx: &RequestContext,
    next: &mut QueueCheckpointV1,
) -> Result<(), UploadError> {
    compact_with_backend(owner.store().backend(), ctx, next).await
}

async fn compact_with_backend<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    next: &mut QueueCheckpointV1,
) -> Result<(), UploadError> {
    while let Some(start) = next.manifests.len().checked_sub(ManifestPageV1::WIDTH) {
        let tail = &next.manifests[start..];
        let kind = tail[0].kind;
        if !tail.iter().all(|entry| entry.kind == kind) {
            break;
        }
        let level = match kind {
            ObjectKind::Manifest => 1,
            ObjectKind::ManifestPage(n) => n + 1,
            ObjectKind::CommitLog | ObjectKind::ConsumeQueue | ObjectKind::Index => return Err(UploadError::Position),
        };
        let page = ManifestPageV1 {
            queue: next.queue,
            source_epoch: next.source_epoch,
            level,
            children: tail.to_vec(),
        };
        let entry = store_page(backend, ctx, &page).await?;
        next.manifests.truncate(start);
        next.manifests.push(entry);
    }
    Ok(())
}

async fn write_page<B: CloudObjectBackend>(
    owner: &WriterSession<B>,
    ctx: &RequestContext,
    page: &ManifestPageV1,
) -> Result<ObjectRef, UploadError> {
    store_page(owner.store().backend(), ctx, page).await
}

async fn store_page<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    page: &ManifestPageV1,
) -> Result<ObjectRef, UploadError> {
    let bytes = Bytes::from(page.encode()?);
    let start = page.children.first().ok_or(UploadError::Position)?.start;
    let end = page.children.last().ok_or(UploadError::Position)?.end;
    let entry = ObjectRef::new(ObjectKind::ManifestPage(page.level), start, end, &bytes)?;
    let key = entry.key(page.queue, page.source_epoch);
    backend
        .put_if_absent(&ctx.clone().with_checksum(entry.sha256), &key, bytes)
        .await?;
    Ok(entry)
}
