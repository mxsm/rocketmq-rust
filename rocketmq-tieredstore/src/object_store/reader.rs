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

//! Foreground-only, authenticated range reads against one published snapshot.
//! A request owns its read lease and provider futures. No speculative work
//! outlives it, including when the caller drops or cancels the future.

mod cache;
mod query;
#[cfg(test)]
mod tests;

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::OwnedRwLockReadGuard;
use tokio::time::Instant;

use super::backend::{CloudObjectBackend, CloudStoreError, CloudStoreErrorKind, RequestContext};
use super::metadata::{MetadataError, ObjectMetadataStore, Publication, TieredRemoteMetadataStore};
use super::policy::TieredDataScopePolicy;
use super::upload::{COMMIT_LOG_PAGE_BYTES, CONSUME_QUEUE_PAGE_BYTES};
use super::{ChunkManifestV1, ChunkV1, Digest, ObjectKind, ObjectRef, QueueId, StorageFormat};
use crate::codec::{JavaV1Codec, TieredRecordCodec};
use crate::fetcher::read_ahead_cache::ReadAheadCache;
use crate::fetcher::tiered_message_fetcher::TieredMessage;
use crate::file::{ConsumeQueueUnit, CONSUME_QUEUE_UNIT_SIZE};
use cache::Cache;

/// Retention on other brokers waits at least this long after retiring a
/// snapshot. Opening a view and all requests using it share this limit.
pub const MAX_READER_LIFETIME: Duration = Duration::from_secs(300);

/// Loads of CURRENT before a reader gives up. The request deadline also applies.
const CURRENT_ATTEMPTS: u32 = 16;

/// Separate budgets keep long payloads from evicting all locating metadata.
#[derive(Clone, Copy, Debug)]
pub struct ReadCacheLimits {
    pub checkpoint_bytes: usize,
    pub manifest_bytes: usize,
    pub index_bytes: usize,
    pub data_bytes: usize,
    pub message_bytes: usize,
    pub message_ttl: Duration,
    /// Bounds a single merged GET, even if the remote size is unreasonable.
    pub max_request_bytes: usize,
}

impl Default for ReadCacheLimits {
    fn default() -> Self {
        Self {
            checkpoint_bytes: 4 << 20,
            manifest_bytes: 8 << 20,
            index_bytes: 8 << 20,
            data_bytes: 32 << 20,
            message_bytes: 16 << 20,
            message_ttl: Duration::from_secs(60),
            max_request_bytes: 32 << 20,
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum ReadError {
    Corrupt,
    Restricted,
    UnsupportedFormat,
    InvalidRange,
    Timeout,
    Cancelled,
    Metadata(MetadataError),
    Backend(Box<CloudStoreError>),
}

impl fmt::Display for ReadError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Metadata(e) => e.fmt(f),
            Self::Backend(e) => e.fmt(f),
            other => write!(f, "tiered object read failed ({other:?})"),
        }
    }
}

impl std::error::Error for ReadError {}

impl From<MetadataError> for ReadError {
    fn from(error: MetadataError) -> Self {
        match error {
            MetadataError::MissingObject | MetadataError::Corrupt(_) => Self::Corrupt,
            MetadataError::Backend(error) => (*error).into(),
            other => Self::Metadata(other),
        }
    }
}

impl From<CloudStoreError> for ReadError {
    fn from(error: CloudStoreError) -> Self {
        match error.kind {
            CloudStoreErrorKind::NotFound
            | CloudStoreErrorKind::ChecksumMismatch
            | CloudStoreErrorKind::Corruption
            | CloudStoreErrorKind::InvalidRange => Self::Corrupt,
            CloudStoreErrorKind::Timeout => Self::Timeout,
            CloudStoreErrorKind::Cancelled => Self::Cancelled,
            _ => Self::Backend(Box::new(error)),
        }
    }
}

async fn bounded<T>(ctx: &RequestContext, work: impl Future<Output = Result<T, ReadError>>) -> Result<T, ReadError> {
    tokio::select! {
        biased;
        _ = ctx.cancellation.cancelled() => Err(ReadError::Cancelled),
        _ = tokio::time::sleep_until(ctx.deadline) => Err(ReadError::Timeout),
        result = work => result,
    }
}

/// Holds the local reader lease from before CURRENT was loaded. Drop at the
/// end of the operation so retention can retire the previous snapshot.
pub struct QueueView {
    publication: Publication,
    first_timestamp_ms: Option<i64>,
    topic: Arc<str>,
    cache_id: Arc<str>,
    owner: Arc<()>,
    lease_deadline: Instant,
    _lease: OwnedRwLockReadGuard<()>,
}

impl QueueView {
    pub fn first_timestamp_ms(&self) -> Option<i64> {
        self.first_timestamp_ms
    }

    pub fn publication(&self) -> &Publication {
        &self.publication
    }
}

struct Block {
    start: u64,
    data: Bytes,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct ReadStats {
    /// Payload GETs only. Loading CURRENT and its metadata is accounted separately.
    pub range_requests: u64,
    pub range_bytes: u64,
    pub message_hits: u64,
}

pub struct ObjectReader<B> {
    store: ObjectMetadataStore<B>,
    policy: TieredDataScopePolicy,
    owner: Arc<()>,
    checkpoints: Cache<Publication>,
    manifests: Cache<ChunkManifestV1>,
    index: Cache<Block>,
    data: Cache<Block>,
    messages: ReadAheadCache,
    max_bytes: usize,
    requests: AtomicU64,
    transferred: AtomicU64,
    hits: AtomicU64,
}

impl<B: CloudObjectBackend> ObjectReader<B> {
    pub fn new(store: ObjectMetadataStore<B>, policy: TieredDataScopePolicy, limits: ReadCacheLimits) -> Self {
        Self {
            store,
            policy,
            owner: Arc::new(()),
            checkpoints: Cache::new(limits.checkpoint_bytes),
            manifests: Cache::new(limits.manifest_bytes),
            index: Cache::new(limits.index_bytes),
            data: Cache::new(limits.data_bytes),
            messages: ReadAheadCache::new(true, limits.message_bytes, limits.message_ttl),
            max_bytes: limits.max_request_bytes,
            requests: AtomicU64::new(0),
            transferred: AtomicU64::new(0),
            hits: AtomicU64::new(0),
        }
    }

    pub fn stats(&self) -> ReadStats {
        ReadStats {
            range_requests: self.requests.load(Ordering::Relaxed),
            range_bytes: self.transferred.load(Ordering::Relaxed),
            message_hits: self.hits.load(Ordering::Relaxed),
        }
    }

    fn authorize(&self, ctx: &RequestContext, view: &QueueView) -> Result<(), ReadError> {
        if ctx.cancellation.is_cancelled() {
            return Err(ReadError::Cancelled);
        }
        if ctx.deadline <= Instant::now() || ctx.deadline > view.lease_deadline {
            return Err(ReadError::Timeout);
        }
        // Check even on hits. The runtime system-topic registry can change
        // without replacing the configuration used to open the reader.
        if !Arc::ptr_eq(&view.owner, &self.owner) || !self.policy.decide(&view.topic).allows_read() {
            return Err(ReadError::Restricted);
        }
        Ok(())
    }

    /// The writer can replace CURRENT while its old value is being loaded. That
    /// is normal on a busy queue, so load the new value instead of failing.
    async fn current(&self, ctx: &RequestContext, queue: QueueId) -> Result<Option<Publication>, ReadError> {
        let mut attempt = 1;
        loop {
            match self.try_current(ctx, queue).await {
                Err(ReadError::Metadata(MetadataError::Conflict)) if attempt < CURRENT_ATTEMPTS => attempt += 1,
                result => return result,
            }
        }
    }

    // A version can select a verified checkpoint. It is never a checksum.
    // HEAD is mandatory even on hot queues and always runs inside a new
    // reader lease. Neither the cache nor a suspended flight holds a lease.
    async fn try_current(&self, ctx: &RequestContext, queue: QueueId) -> Result<Option<Publication>, ReadError> {
        queue.validate().map_err(|_| ReadError::InvalidRange)?;
        let key = queue.current_key();
        let ctx = RequestContext {
            expected_checksum: None,
            ..ctx.clone()
        };
        let head = match self.store.backend().head(&ctx, &key).await {
            Err(error) if error.kind == CloudStoreErrorKind::NotFound => return Ok(None),
            result => result?,
        };
        if head.version.0.is_empty() {
            return Ok(self.store.load(&ctx, queue).await?);
        }
        // Incorporate checksum and size too. A provider returning inconsistent
        // metadata under a stable token must go through full validation.
        let identity = Digest::of(format!("{key}/{}/{:?}/{}", head.size, head.checksum, head.version.0).as_bytes());
        let current = self
            .checkpoints
            .get(&ctx, identity, 0..1, async {
                let publication = self.store.load(&ctx, queue).await?.ok_or(ReadError::Corrupt)?;
                // Do not cache a concurrent writer's new snapshot under a stale
                // version label, even if the inner load itself succeeded.
                if self.store.backend().head(&ctx, &key).await? != head {
                    return Err(MetadataError::Conflict.into());
                }
                let weight = publication
                    .checkpoint()
                    .encode()
                    .map_err(|_| ReadError::Corrupt)?
                    .len()
                    .saturating_add(head.version.0.len());
                Ok((0..1, weight, publication))
            })
            .await?;
        Ok(Some(current.as_ref().clone()))
    }

    /// Load CURRENT, verify the checkpoint and warm its first manifest.
    /// An unpublished queue has no view. Use one view for one logical read.
    ///
    /// # Errors
    /// Rejects excluded or archive-only topics, mismatched policy generations,
    /// unsupported formats and missing or damaged published objects.
    pub async fn open(
        &self,
        ctx: &RequestContext,
        queue: QueueId,
        topic: &str,
    ) -> Result<Option<QueueView>, ReadError> {
        if !self.policy.decide(topic).allows_read() {
            return Err(ReadError::Restricted);
        }
        let lease_deadline = Instant::now() + MAX_READER_LIFETIME;
        if ctx.deadline > lease_deadline {
            return Err(ReadError::Timeout);
        }
        let lease = bounded(ctx, async { Ok(self.store.acquire_reader(queue).await) }).await?;
        let Some(publication) = self.current(ctx, queue).await? else {
            return Ok(None);
        };
        let checkpoint = publication.checkpoint();
        let policy = self.policy.descriptor();
        if checkpoint.profile.storage_format != StorageFormat::JavaV1 {
            return Err(ReadError::UnsupportedFormat);
        }
        if policy.data_scope != checkpoint.profile.data_scope
            || policy.policy_epoch != checkpoint.policy_epoch
            || policy.policy_sha256 != checkpoint.policy_sha256
        {
            return Err(ReadError::Restricted);
        }
        let start = checkpoint.min_queue_offset;
        let end = checkpoint.visible_queue_offset;
        if end > i64::MAX as u64 {
            return Err(ReadError::Corrupt);
        }
        let mut view = QueueView {
            first_timestamp_ms: None,
            cache_id: Arc::from(format!("{}:{topic}", publication.digest())),
            publication,
            topic: Arc::from(topic),
            owner: self.owner.clone(),
            lease_deadline,
            _lease: lease,
        };
        if start < end {
            let manifest = self.manifest(ctx, &view, start).await?;
            let timestamp = manifest.chunks.first().ok_or(ReadError::Corrupt)?.first_timestamp_ms;
            view.first_timestamp_ms = Some(i64::try_from(timestamp).map_err(|_| ReadError::Corrupt)?);
        }
        Ok(Some(view))
    }

    async fn manifest(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        offset: u64,
    ) -> Result<Arc<ChunkManifestV1>, ReadError> {
        self.manifests
            .get(ctx, view.publication.digest(), offset..offset + 1, async {
                let manifest = self
                    .store
                    .manifest_at(ctx, &view.publication, offset)
                    .await?
                    .ok_or(ReadError::Corrupt)?;
                let start = manifest.chunks.first().ok_or(ReadError::Corrupt)?.consume_queue.start;
                let end = manifest.chunks.last().ok_or(ReadError::Corrupt)?.consume_queue.end;
                let weight = manifest.encode().map_err(|_| ReadError::Corrupt)?.len();
                Ok((start..end, weight, manifest))
            })
            .await
    }

    // Authenticate the smallest covering page range. Older unpaged chunks
    // must be verified in full against their original whole-object digest.
    async fn bytes(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        object: ObjectRef,
        pages: &[Digest],
        wanted: Range<u64>,
    ) -> Result<Bytes, ReadError> {
        if wanted.is_empty() || wanted.end > object.size {
            return Err(ReadError::Corrupt);
        }
        let (cache, width) = match object.kind {
            ObjectKind::CommitLog => (&self.data, COMMIT_LOG_PAGE_BYTES),
            ObjectKind::ConsumeQueue => (&self.index, CONSUME_QUEUE_PAGE_BYTES),
            ObjectKind::Index => (&self.index, 1),
            _ => return Err(ReadError::Corrupt),
        };
        let page = width as u64;
        let span = if pages.is_empty() {
            0..object.size
        } else {
            let start = wanted.start / page * page;
            let end = wanted.end.div_ceil(page).saturating_mul(page).min(object.size);
            start..end
        };
        if span.end - span.start > self.max_bytes as u64 {
            return Err(ReadError::InvalidRange);
        }
        let cp = view.publication.checkpoint();
        let key = object.key(cp.queue, cp.source_epoch);
        let block = cache
            .get(ctx, Digest::of(key.as_bytes()), span.clone(), async {
                let mut call = ctx.clone();
                call.expected_checksum = None;
                let size = span.end - span.start;
                self.requests.fetch_add(1, Ordering::Relaxed);
                let data = self.store.backend().get_range(&call, &key, span.clone()).await?;
                self.transferred.fetch_add(data.len() as u64, Ordering::Relaxed);
                if data.len() as u64 != size {
                    return Err(ReadError::Corrupt);
                }
                if span.start == 0 && span.end == object.size {
                    object.verify(&data).map_err(|_| ReadError::Corrupt)?;
                }
                if !pages.is_empty() {
                    let first = (span.start / page) as usize;
                    for (i, bytes) in data.chunks(width).enumerate() {
                        if pages.get(first + i) != Some(&Digest::of(bytes)) {
                            return Err(ReadError::Corrupt);
                        }
                    }
                }
                Ok((
                    span.clone(),
                    data.len(),
                    Block {
                        start: span.start,
                        data,
                    },
                ))
            })
            .await?;
        let start = (wanted.start - block.start) as usize;
        let end = (wanted.end - block.start) as usize;
        Ok(block.data.slice(start..end))
    }

    async fn units(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        chunk: &ChunkV1,
        range: Range<u64>,
    ) -> Result<Vec<ConsumeQueueUnit>, ReadError> {
        let cq = chunk.consume_queue;
        if range.start < cq.start || range.end > cq.end {
            return Err(ReadError::Corrupt);
        }
        let unit = CONSUME_QUEUE_UNIT_SIZE as u64;
        let span = (range.start - cq.start) * unit..(range.end - cq.start) * unit;
        let raw = self.bytes(ctx, view, cq, &chunk.consume_queue_pages, span).await?;
        let mut next = (range.start == cq.start).then_some(chunk.commit_log.start);
        let mut entries = Vec::with_capacity(raw.len() / CONSUME_QUEUE_UNIT_SIZE);
        for bytes in raw.chunks_exact(CONSUME_QUEUE_UNIT_SIZE) {
            let entry = JavaV1Codec
                .decode_consume_queue(bytes)
                .map_err(|_| ReadError::Corrupt)?;
            let start = entry.commit_log_offset as u64;
            let end = start + entry.size as u64;
            if start < chunk.commit_log.start || end > chunk.commit_log.end || next.is_some_and(|pos| pos != start) {
                return Err(ReadError::Corrupt);
            }
            entries.push(entry);
            next = Some(end);
        }
        if range.end == cq.end && next != Some(chunk.commit_log.end) {
            return Err(ReadError::Corrupt);
        }
        Ok(entries)
    }

    /// Returns an ordered batch. Offsets outside the snapshot have no results.
    /// A large request can return a valid prefix bounded by one read window.
    ///
    /// # Errors
    /// Rejects stale policy, invalid or missing CQ/CL references, corrupt frames,
    /// expired requests and provider failures. A failed read never fabricates a gap.
    pub async fn read(
        &self,
        ctx: &RequestContext,
        view: &QueueView,
        offset: u64,
        count: usize,
    ) -> Result<Vec<TieredMessage>, ReadError> {
        self.authorize(ctx, view)?;
        let cp = view.publication.checkpoint();
        if offset < cp.min_queue_offset || offset >= cp.visible_queue_offset || count == 0 {
            return Ok(Vec::new());
        }
        if self.max_bytes == 0 {
            return Err(ReadError::InvalidRange);
        }
        let end = (offset + count.min(4096) as u64).min(cp.visible_queue_offset);
        let id = cp.queue.queue_id as i32;
        if let Some(messages) = self.messages.lookup(
            &view.cache_id,
            id,
            offset as i64,
            (end - offset) as usize,
            self.max_bytes,
        ) {
            self.hits.fetch_add(messages.len() as u64, Ordering::Relaxed);
            self.store
                .backend()
                .record_event(super::backend::ObjectStoreEvent::CacheHit);
            return Ok(messages);
        }
        let mut at = offset;
        let mut output = Vec::new();
        let mut budget = self.max_bytes;
        while at < end && budget > 0 {
            let manifest = self.manifest(ctx, view, at).await?;
            let chunk = manifest
                .chunks
                .iter()
                .find(|c| c.consume_queue.start <= at && at < c.consume_queue.end)
                .ok_or(ReadError::Corrupt)?;
            let demanded = end.min(chunk.consume_queue.end);
            // Piggyback read-ahead on one verified GET. No background fetch
            // or extra CL request just to fill a speculative window.
            let suggested = (at + 512).min(chunk.consume_queue.end);
            let ahead = self
                .messages
                .prefetch_start(&view.cache_id, id, demanded as i64..suggested as i64);
            let until = if ahead == Some(demanded as i64) {
                suggested
            } else {
                demanded
            };
            let entries = self.units(ctx, view, chunk, at..until).await?;
            let start = entries.first().ok_or(ReadError::Corrupt)?.commit_log_offset as u64 - chunk.commit_log.start;
            let mut size = 0;
            let mut n = 0;
            for entry in &entries {
                let total = size + entry.size as usize;
                if total > budget || (at + n >= demanded && total > COMMIT_LOG_PAGE_BYTES) {
                    break;
                }
                size = total;
                n += 1;
            }
            if n == 0 {
                if output.is_empty() {
                    return Err(ReadError::InvalidRange);
                }
                break;
            }
            let bytes = self
                .bytes(
                    ctx,
                    view,
                    chunk.commit_log,
                    &chunk.commit_log_pages,
                    start..start + size as u64,
                )
                .await?;
            let mut batch = Vec::with_capacity(n as usize);
            let mut pos = 0;
            for (i, unit) in entries.iter().take(n as usize).enumerate() {
                let frame = bytes.slice(pos..pos + unit.size as usize);
                let decoded = JavaV1Codec
                    .validate_reference(unit, &frame)
                    .map_err(|_| ReadError::Corrupt)?;
                let queue_offset = (at + i as u64) as i64;
                if decoded.topic != view.topic.as_ref()
                    || decoded.meta.queue_id != id
                    || decoded.meta.queue_offset != queue_offset
                {
                    return Err(ReadError::Corrupt);
                }
                pos += frame.len();
                batch.push(TieredMessage {
                    queue_offset,
                    tags_code: unit.tags_code,
                    bytes: frame,
                });
            }
            let delivered = n.min(demanded - at) as usize;
            self.messages
                .publish(self.messages.epoch(), &view.cache_id, id, &batch, delivered);
            output.extend(batch.into_iter().take(delivered));
            budget -= size;
            at += delivered as u64;
            if at < demanded {
                break;
            }
        }
        Ok(output)
    }
}
