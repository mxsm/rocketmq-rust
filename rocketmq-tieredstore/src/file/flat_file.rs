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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use parking_lot::Mutex;
use rocketmq_model::boundary_type::BoundaryType;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;

use crate::config::TieredStoreConfig;
use crate::dispatcher::pull::group_commit::{time_roll_due, BatchWrite, WritePhase};
use crate::error;
use crate::fetcher::read_ahead_cache::block_size;
use crate::fetcher::read_ahead_cache::ReadAheadCache;
use crate::file::FileSegment;
use crate::file::FileSegmentStatus;
use crate::file::FileSegmentType;
use crate::file::TieredFileSegment;
use crate::metadata::FileSegmentMetadata;
use crate::metadata::JsonMetadataStore;
use crate::metadata::TieredMetadataStore;
use crate::metadata::TopicQueueMetadata;
use crate::provider::TieredStoreProvider;

pub const CONSUME_QUEUE_UNIT_SIZE: usize = 20;
pub const MESSAGE_STORE_TIMESTAMP_POSITION: usize = 56;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConsumeQueueUnit {
    pub commit_log_offset: i64,
    pub size: i32,
    pub tags_code: i64,
}

impl ConsumeQueueUnit {
    pub fn encode(self) -> Bytes {
        let mut bytes = BytesMut::with_capacity(CONSUME_QUEUE_UNIT_SIZE);
        bytes.put_i64(self.commit_log_offset);
        bytes.put_i32(self.size);
        bytes.put_i64(self.tags_code);
        bytes.freeze()
    }

    pub fn decode(operation: StoreOperation, bytes: Bytes) -> Result<Self, StoreError> {
        Self::decode_slice(operation, bytes.as_ref())
    }

    /// Decodes one borrowed ConsumeQueue unit without allocating a temporary buffer.
    pub fn decode_slice(operation: StoreOperation, bytes: &[u8]) -> Result<Self, StoreError> {
        if bytes.len() != CONSUME_QUEUE_UNIT_SIZE {
            return Err(error::request_invalid(operation));
        }
        let mut commit_log_offset = [0_u8; 8];
        commit_log_offset.copy_from_slice(&bytes[..8]);
        let mut size = [0_u8; 4];
        size.copy_from_slice(&bytes[8..12]);
        let mut tags_code = [0_u8; 8];
        tags_code.copy_from_slice(&bytes[12..20]);
        Ok(Self {
            commit_log_offset: i64::from_be_bytes(commit_log_offset),
            size: i32::from_be_bytes(size),
            tags_code: i64::from_be_bytes(tags_code),
        })
    }
}

#[derive(Clone, Copy)]
struct RecoveryReference {
    index: usize,
    relative: u64,
    size: usize,
}

#[derive(Clone)]
struct RecoverySegment {
    metadata: FileSegmentMetadata,
    object_size: u64,
    actual: u64,
    committed: u64,
    first: Option<RecoveryReference>,
    last: Option<RecoveryReference>,
}
impl RecoverySegment {
    fn accept(&mut self, unit: RecoveryReference, end: u64) {
        self.committed = end;
        self.first.get_or_insert(unit);
        self.last = Some(unit);
    }
}

pub struct TieredFlatFile<P>
where
    P: TieredStoreProvider,
{
    topic: String,
    queue_id: i32,
    config: Arc<TieredStoreConfig>,
    metadata_store: Arc<JsonMetadataStore>,
    provider: P,
    metrics: Arc<TieredStoreMetrics>,
    read_ahead_cache: Arc<ReadAheadCache>,
    // Cleanup owns the exclusive guard. Dispatch never waits for provider
    // deletion and readers can continue using their segment snapshots.
    cleanup_guard: tokio::sync::RwLock<()>,
    retired: tokio::sync::RwLock<bool>,
    reviewing: AtomicBool,
    displaced: Mutex<Vec<FileSegmentMetadata>>,
    pub(super) retained_cl_end: AtomicU64,
    pub(super) retained_cq_end: AtomicI64,
    // A time-rolled log can expire inside a still-live physical CQ segment.
    // Persist this logical boundary as the existing queue minimum.
    pub(super) cq_floor: AtomicI64,
    pub(super) cq_floor_timestamp: AtomicI64,
    pub(super) commit_log_segments: Mutex<Vec<Arc<TieredFileSegment<P>>>>,
    pub(super) consume_queue_segments: Mutex<Vec<Arc<TieredFileSegment<P>>>>,
}

impl<P> TieredFlatFile<P>
where
    P: TieredStoreProvider,
{
    pub fn new(
        topic: String,
        queue_id: i32,
        config: Arc<TieredStoreConfig>,
        metadata_store: Arc<JsonMetadataStore>,
        provider: P,
    ) -> Self {
        let read_ahead_cache = Arc::new(ReadAheadCache::new(
            config.read_ahead_cache_enable,
            config.read_ahead_cache_max_bytes,
            config.read_ahead_cache_expire,
        ));
        Self::new_with_read_ahead_cache(
            topic,
            queue_id,
            config,
            metadata_store,
            provider,
            read_ahead_cache,
            Arc::new(TieredStoreMetrics::default()),
        )
    }

    pub(crate) fn new_with_read_ahead_cache(
        topic: String,
        queue_id: i32,
        config: Arc<TieredStoreConfig>,
        metadata_store: Arc<JsonMetadataStore>,
        provider: P,
        read_ahead_cache: Arc<ReadAheadCache>,
        metrics: Arc<TieredStoreMetrics>,
    ) -> Self {
        metadata_store.bind_provider(&provider);
        Self {
            topic,
            queue_id,
            config,
            metadata_store,
            provider,
            metrics,
            read_ahead_cache,
            cleanup_guard: tokio::sync::RwLock::new(()),
            retired: tokio::sync::RwLock::new(false),
            reviewing: AtomicBool::new(false),
            displaced: Mutex::default(),
            retained_cl_end: AtomicU64::new(0),
            retained_cq_end: AtomicI64::new(0),
            cq_floor: AtomicI64::new(0),
            cq_floor_timestamp: AtomicI64::new(i64::MAX),
            commit_log_segments: Mutex::new(Vec::new()),
            consume_queue_segments: Mutex::new(Vec::new()),
        }
    }

    // Readers and dispatch operations never wait for a deletion. The service
    // waits for operations that already hold a reference before it reuses paths.
    pub(crate) fn active(&self) -> Option<tokio::sync::RwLockReadGuard<'_, bool>> {
        if self.reviewing.load(Ordering::Acquire) {
            return None;
        }
        self.retired.try_read().ok().filter(|retired| !**retired)
    }

    // Ordinary reads are fenced immediately on a local history change. Only
    // the serialized lineage check can inspect the old tail while fenced.
    pub(crate) fn fence_lineage(&self, pending: bool) {
        self.reviewing.store(pending, Ordering::Release);
    }

    pub(crate) async fn lineage_guard(
        &self,
    ) -> Option<(
        tokio::sync::RwLockReadGuard<'_, bool>,
        tokio::sync::RwLockWriteGuard<'_, ()>,
    )> {
        let live = self.retired.read().await;
        if *live {
            return None;
        }
        Some((live, self.cleanup_guard.write().await))
    }

    pub(crate) fn previous_entry(&self, next: i64) -> Option<i64> {
        let width = CONSUME_QUEUE_UNIT_SIZE as u64;
        let floor = self.consume_queue_min_offset();
        self.consume_queue_segments.lock().iter().rev().find_map(|segment| {
            let end = next.min((segment.committed_absolute_end() / width) as i64);
            (end > floor.max((segment.base_offset() / width) as i64)).then_some(end - 1)
        })
    }

    pub(crate) async fn lineage_message(&self, offset: i64) -> Result<Option<(ConsumeQueueUnit, Bytes)>, StoreError> {
        let op = StoreOperation::Load;
        let position = (offset as u64).saturating_mul(CONSUME_QUEUE_UNIT_SIZE as u64);
        let Some(raw) = self
            .read_committed(op, FileSegmentType::ConsumeQueue, position, CONSUME_QUEUE_UNIT_SIZE)
            .await?
        else {
            return Ok(None);
        };
        let unit = ConsumeQueueUnit::decode(op, raw)?;
        if unit.commit_log_offset < 0 || unit.size <= 0 {
            return Err(error::state_corrupted(op));
        }
        Ok(self
            .read_committed(
                op,
                FileSegmentType::CommitLog,
                unit.commit_log_offset as u64,
                unit.size as usize,
            )
            .await?
            .map(|bytes| (unit, bytes)))
    }

    /// A sealed segment's size is its visible prefix. Zero visible bytes
    /// retain the physical object solely for expiry and diagnosis.
    pub(super) fn restore_retired(&self, metadata: &FileSegmentMetadata) -> bool {
        if metadata.status != FileSegmentStatus::Sealed || metadata.size != 0 {
            return false;
        }
        self.displaced.lock().push(metadata.clone());
        true
    }

    /// Keep physical log positions monotone to prevent old key hits from
    /// aliasing a replacement record. Only the logical queue end rewinds.
    pub(crate) async fn invalidate_tail(&self, next: i64, log_end: u64) -> Result<(), StoreError> {
        let physical_end = self.commit_log_append_offset();
        let queue_end = (next as u64)
            .checked_mul(CONSUME_QUEUE_UNIT_SIZE as u64)
            .ok_or_else(|| error::state_corrupted(StoreOperation::Load))?;
        let now = current_time_millis();
        let mut updates = Vec::new();
        for (segments, limit) in [
            (&self.consume_queue_segments, queue_end),
            (&self.commit_log_segments, log_end),
        ] {
            segments.lock().retain_mut(|segment| {
                let mut meta = segment.metadata();
                if meta.status == FileSegmentStatus::Sealed && segment.committed_absolute_end() <= limit {
                    return true;
                }
                meta.status = FileSegmentStatus::Sealed;
                meta.seal_timestamp = now;
                meta.size = segment.commit_position().min(limit.saturating_sub(meta.base_offset));
                if meta.end_timestamp == i64::MIN {
                    meta.end_timestamp = now;
                }
                segment.mark_deleted();
                self.read_ahead_cache.invalidate_path(&meta.path);
                updates.push(meta.clone());
                if self.restore_retired(&meta) {
                    return false;
                }
                *segment = Arc::new(TieredFileSegment::new_with_metrics(
                    meta.path.clone(),
                    meta.segment_type,
                    meta.base_offset,
                    segment.max_size(),
                    meta,
                    self.provider.clone(),
                    self.metrics.clone(),
                ));
                true
            });
        }
        self.retained_cl_end.store(physical_end, Ordering::Release);
        self.retained_cq_end.store(next, Ordering::Release);
        self.cq_floor.fetch_min(next, Ordering::AcqRel);
        self.metadata_store.rewind_queue(
            TopicQueueMetadata {
                topic: self.topic.clone(),
                queue_id: self.queue_id,
                min_offset: self.consume_queue_min_offset(),
                max_offset: next,
                update_timestamp: now,
            },
            physical_end,
            updates,
        );
        self.metadata_store.flush().await
    }

    // A second fork can start exactly at a previously sealed CQ base.
    // Keep its original file intact. Allocate a free numeric provider key
    // and checkpoint its logical base before writing any replacement bytes.
    fn fresh_path(&self, kind: FileSegmentType, base: u64) -> Result<(String, bool), StoreError> {
        let mut key = base;
        let mut path = segment_path(&self.topic, self.queue_id, kind, base);
        if !self.displaced.lock().iter().any(|meta| meta.path == path) {
            return Ok((path, false));
        }
        let active = match kind {
            FileSegmentType::ConsumeQueue => &self.consume_queue_segments,
            FileSegmentType::CommitLog => &self.commit_log_segments,
            FileSegmentType::Index => return Err(error::unsupported(StoreOperation::AppendDerived)),
        };
        loop {
            key = key
                .checked_add(1)
                .ok_or_else(|| error::capacity_exhausted(StoreOperation::AppendDerived))?;
            if kind == FileSegmentType::ConsumeQueue && key.is_multiple_of(CONSUME_QUEUE_UNIT_SIZE as u64) {
                continue;
            }
            path = segment_path(&self.topic, self.queue_id, kind, key);
            if active.lock().iter().any(|segment| segment.path() == path) {
                continue;
            }
            if !self.displaced.lock().iter().any(|meta| meta.path == path) {
                break;
            }
        }
        Ok((path, true))
    }

    async fn expire_displaced(&self, cutoff: i64) -> Result<(), StoreError> {
        let expired: Vec<_> = self
            .displaced
            .lock()
            .iter()
            .filter(|meta| meta.end_timestamp < cutoff)
            .cloned()
            .collect();
        for meta in expired {
            self.provider
                .delete(StoreOperation::AppendDerived, meta.path.clone())
                .await?;
            self.metadata_store
                .mark_file_segment_deleted(&meta.path, meta.base_offset)
                .await?;
            self.displaced.lock().retain(|old| old.path != meta.path);
        }
        Ok(())
    }

    pub(super) async fn retire(&self) {
        let mut retired = self.retired.write().await;
        *retired = true;
        for segments in [&self.consume_queue_segments, &self.commit_log_segments] {
            for segment in segments.lock().drain(..) {
                segment.mark_deleted();
                self.read_ahead_cache.invalidate_path(segment.path());
            }
        }
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn queue_id(&self) -> i32 {
        self.queue_id
    }

    pub async fn append_commit_log(&self, message: Bytes, store_timestamp: i64) -> Result<u64, StoreError> {
        let _writer = self.try_writer()?;
        let append_len = message.len();
        let absolute_offset = self.commit_log_append_offset();
        let segment = self
            .ensure_writable_segment(
                FileSegmentType::CommitLog,
                self.config.commit_log_segment_size,
                absolute_offset,
                append_len,
            )
            .await?;
        let offset = segment.next_absolute_offset();
        segment.append(message, store_timestamp).await?;
        Ok(offset)
    }

    /// Starts a sparse queue extent after confirmed source loss. The old
    /// extents remain readable. Never insert a synthetic CQ unit for a hole.
    pub(crate) async fn roll_after_gap(&self, next: i64) -> Result<(), StoreError> {
        let _writer = self.try_writer()?;
        if next <= self.consume_queue_append_offset() {
            return Err(error::request_invalid(StoreOperation::AppendDerived));
        }
        let byte_offset = (next as u64)
            .checked_mul(CONSUME_QUEUE_UNIT_SIZE as u64)
            .ok_or_else(|| error::request_invalid(StoreOperation::AppendDerived))?;
        let cl = self.commit_log_segments.lock().last().cloned();
        let cq = self.consume_queue_segments.lock().last().cloned();
        for segment in [cl, cq].into_iter().flatten() {
            self.seal_segment(&segment).await?;
        }
        // The next CL append allocates its segment at the sealed end.
        self.ensure_writable_segment(
            FileSegmentType::ConsumeQueue,
            self.config.consume_queue_segment_size,
            byte_offset,
            CONSUME_QUEUE_UNIT_SIZE,
        )
        .await?;
        Ok(())
    }

    pub(crate) fn next_queue_extent(&self, offset: i64) -> Option<i64> {
        self.consume_queue_segments
            .lock()
            .iter()
            .filter(|segment| segment.commit_position() >= CONSUME_QUEUE_UNIT_SIZE as u64)
            .map(|segment| (segment.base_offset() / CONSUME_QUEUE_UNIT_SIZE as u64) as i64)
            .map(|base| base.max(self.cq_floor.load(Ordering::Acquire)))
            .find(|base| *base > offset)
    }

    pub async fn append_consume_queue(
        &self,
        queue_offset: i64,
        unit: ConsumeQueueUnit,
        store_timestamp: i64,
    ) -> Result<(), StoreError> {
        let _writer = self.try_writer()?;
        if queue_offset < 0 {
            return Err(error::request_invalid(StoreOperation::AppendDerived));
        }
        let absolute_offset = (queue_offset as u64).saturating_mul(CONSUME_QUEUE_UNIT_SIZE as u64);
        let expected_offset = self.consume_queue_append_byte_offset();
        if absolute_offset < expected_offset
            || (!self.consume_queue_segments.lock().is_empty() && absolute_offset != expected_offset)
        {
            return Err(error::request_invalid(StoreOperation::AppendDerived));
        }
        let segment = self
            .ensure_writable_segment(
                FileSegmentType::ConsumeQueue,
                self.config.consume_queue_segment_size,
                absolute_offset,
                CONSUME_QUEUE_UNIT_SIZE,
            )
            .await?;
        segment.append(unit.encode(), store_timestamp).await?;
        Ok(())
    }

    /// Seal both tails before advancing to a new logical extent. Record the
    /// missing interval even if no message after the gap is visible yet.
    pub(crate) async fn record_pull_gap(&self, start: i64, end: i64) -> Result<u64, StoreError> {
        if self.consume_queue_append_offset() < end {
            self.roll_after_gap(end).await?;
        }
        self.refresh_queue_metadata().await?;
        self.metadata_store
            .record_queue_gap(&self.topic, self.queue_id, start, end)
    }

    /// Stage one buffer per tail. The pending queue write also keeps cleanup
    /// away from a log whose acknowledgement was lost.
    pub(crate) async fn append_group(&self, batch: &mut BatchWrite) -> Result<(), StoreError> {
        let operation = StoreOperation::AppendDerived;
        if batch.phase == WritePhase::Committed {
            return Ok(());
        }
        let _writer = self.try_writer()?;
        let mut retry = batch.phase != WritePhase::New;
        if !retry {
            let expected = self.consume_queue_append_offset();
            if (expected != 0 && expected != batch.queue_start) || self.commit_log_append_offset() != batch.log_start {
                return Err(error::state_corrupted(operation));
            }
            let queue_start = (batch.queue_start as u64)
                .checked_mul(CONSUME_QUEUE_UNIT_SIZE as u64)
                .ok_or_else(|| error::state_corrupted(operation))?;
            let log = self
                .ensure_writable_segment(
                    FileSegmentType::CommitLog,
                    self.config.commit_log_segment_size,
                    batch.log_start,
                    batch.log.len(),
                )
                .await?;
            let queue = self
                .ensure_writable_segment(
                    FileSegmentType::ConsumeQueue,
                    self.config.consume_queue_segment_size,
                    queue_start,
                    batch.queue.len(),
                )
                .await?;
            if log.next_absolute_offset() != batch.log_start || queue.next_absolute_offset() != queue_start {
                return Err(error::state_corrupted(operation));
            }
            log.append(batch.log.clone(), batch.earliest).await?;
            queue.append(batch.queue.clone(), batch.earliest).await?;
            batch.phase = WritePhase::Log;
        }
        loop {
            let (segments, len, next) = match batch.phase {
                WritePhase::Log => (&self.commit_log_segments, batch.log.len(), WritePhase::Queue),
                WritePhase::Queue => (&self.consume_queue_segments, batch.queue.len(), WritePhase::Committed),
                WritePhase::Committed => break,
                WritePhase::New => return Err(error::state_corrupted(operation)),
            };
            let segment = segments
                .lock()
                .last()
                .cloned()
                .ok_or_else(|| error::state_corrupted(operation))?;
            let end = segment.append_position();
            if segment
                .commit_position()
                .checked_add(len as u64)
                .is_none_or(|n| n < end)
            {
                return Err(error::state_corrupted(operation));
            }
            let acknowledged = if retry {
                let opened = segment.opened_size();
                let actual = self.provider.segment_size(operation, segment.path().to_owned()).await?;
                if actual < segment.commit_position() || actual > end.max(opened) {
                    // Committed bytes are gone, or another writer extended the object.
                    return Err(error::state_corrupted(operation));
                }
                // The end proves the write only if the object was shorter
                // before. Otherwise replace an interrupted write or a tail
                // left by recovery: the group retains its bytes, and nothing
                // reads beyond the commit position.
                actual == end && opened < end
            } else {
                false
            };
            if !acknowledged {
                segment.commit().await?;
            }
            let mut metadata = segment.metadata();
            // Rebuild the tail on an ambiguous acknowledgement to discard the
            // retained pending bytes. Also preserve both timestamp extrema of
            // a group even though FileSegment::append takes only one timestamp.
            if acknowledged || batch.latest > metadata.end_timestamp {
                metadata.size = end;
                metadata.end_timestamp = metadata.end_timestamp.max(batch.latest);
                let restored = Arc::new(
                    TieredFileSegment::new_with_metrics(
                        metadata.path.clone(),
                        metadata.segment_type,
                        metadata.base_offset,
                        segment.max_size(),
                        metadata.clone(),
                        self.provider.clone(),
                        self.metrics.clone(),
                    )
                    .with_opened_size(segment.opened_size()),
                );
                let mut tails = segments.lock();
                let tail = tails.last_mut().ok_or_else(|| error::state_corrupted(operation))?;
                if !Arc::ptr_eq(tail, &segment) {
                    return Err(error::state_corrupted(operation));
                }
                *tail = restored;
            }
            self.metadata_store.upsert_file_segment(metadata).await?;
            retry = false;
            batch.phase = next;
        }
        self.refresh_queue_metadata().await
    }

    pub async fn commit(&self) -> Result<(), StoreError> {
        let _writer = match self.try_writer() {
            Ok(guard) => guard,
            // Cleanup cannot run over staged writes. A concurrent clean
            // commit has no data to publish and must not restore old metadata.
            Err(_) if !self.has_staged_writes() => return Ok(()),
            Err(error) => return Err(error),
        };
        // Rolled segments are already committed and sealed. Touch only
        // the two writable tails, independent of the queue history.
        let cl = self.commit_log_segments.lock().last().cloned();
        let cq = self.consume_queue_segments.lock().last().cloned();
        let mut changed = false;
        for segment in [cl, cq].into_iter().flatten() {
            if segment.append_position() != segment.commit_position() {
                segment.commit().await?;
                self.metadata_store.upsert_file_segment(segment.metadata()).await?;
                changed = true;
            }
        }
        if changed && !self.consume_queue_segments.lock().is_empty() {
            self.refresh_queue_metadata().await?;
        }
        Ok(())
    }

    pub async fn recover(&self) -> Result<(), StoreError> {
        let _writer = self.try_writer()?;
        let (cq_end, cl_end) = self.metadata_store.queue_ends(&self.topic, self.queue_id);
        let mut logs = Vec::new();
        let mut queues = Vec::new();
        for metadata in self
            .metadata_store
            .list_file_segments(&self.topic, self.queue_id)
            .await?
        {
            if metadata.status == FileSegmentStatus::Deleted || self.restore_retired(&metadata) {
                continue;
            }
            let actual = self
                .provider
                .segment_size(StoreOperation::Load, metadata.path.clone())
                .await?;
            let object_size = actual;
            // A sealed prefix can deliberately be shorter than its object.
            let actual = if metadata.status == FileSegmentStatus::Sealed {
                actual.min(metadata.size)
            } else {
                actual
            };
            let segments = match metadata.segment_type {
                FileSegmentType::CommitLog => &mut logs,
                FileSegmentType::ConsumeQueue => &mut queues,
                FileSegmentType::Index => continue,
            };
            segments.push(RecoverySegment {
                metadata,
                object_size,
                actual,
                committed: 0,
                first: None,
                last: None,
            });
        }
        // Only a persisted prefix inside the first CQ can cover deleted
        // log bytes. Every subsequent reference still needs full validation.
        if let (Some(first), Some(queue)) = (
            queues.first_mut(),
            self.metadata_store.get_queue(&self.topic, self.queue_id).await?,
        ) {
            let unit = CONSUME_QUEUE_UNIT_SIZE as u64;
            let base = first.metadata.base_offset / unit;
            let skip = (queue.min_offset.max(0) as u64)
                .saturating_sub(base)
                .saturating_mul(unit);
            if skip > 0 && skip < first.actual && skip < first.metadata.size {
                first.committed = skip;
                self.cq_floor.store(queue.min_offset, Ordering::Release);
            }
        }
        let mut clipped = false;
        for queue in &mut queues {
            if self.scan_queue(queue, &mut logs).await? {
                clipped = true;
                break;
            }
            clipped |= queue.committed < queue.actual || queue.committed < queue.metadata.size;
        }
        // Retain ends across expiry, but never let a stale snapshot move
        // append beyond an incomplete tail. Sparse, sealed extents can have
        // a higher retained end when newer segments have already expired.
        let retained = !clipped
            && queues
                .iter()
                .all(|segment| segment.metadata.status == FileSegmentStatus::Sealed);
        self.retained_cq_end
            .store(if retained { cq_end } else { 0 }, Ordering::Release);
        self.retained_cl_end
            .store(if retained { cl_end } else { 0 }, Ordering::Release);
        let mut cl = Vec::new();
        let mut cq = Vec::new();
        // The minimum was checkpointed before deletion. A crash or a failed
        // delete can leave older sealed logs awaiting the next cleanup.
        let first_live_log = queues
            .first()
            .and_then(|q| q.first)
            .filter(|_| self.cq_floor.load(Ordering::Acquire) > 0)
            .map(|reference| logs[reference.index].metadata.base_offset);

        for mut segment in logs.iter().chain(&queues).cloned() {
            let target = match segment.metadata.segment_type {
                FileSegmentType::ConsumeQueue => &mut cq,
                _ => &mut cl,
            };
            // Reconstruct only the two timestamps needed for expiry. Never
            // read the payload of every message during recovery.
            if segment.metadata.size != segment.committed || segment.metadata.begin_timestamp == i64::MAX {
                if let Some(first) = segment.first {
                    if let Some(stamp) = self.recovery_timestamp(first, &logs).await? {
                        segment.metadata.begin_timestamp = stamp;
                    }
                }
                if let Some(last) = segment.last {
                    if let Some(stamp) = self.recovery_timestamp(last, &logs).await? {
                        segment.metadata.end_timestamp = stamp;
                    }
                }
            }
            let mut metadata = segment.metadata;
            let trimmed_log = metadata.segment_type == FileSegmentType::CommitLog
                && first_live_log.is_some_and(|base| metadata.base_offset < base);
            let pending_expiry =
                (retained || trimmed_log) && segment.committed == 0 && metadata.status == FileSegmentStatus::Sealed;
            if metadata.segment_type == FileSegmentType::CommitLog && first_live_log == Some(metadata.base_offset) {
                self.cq_floor_timestamp
                    .store(metadata.begin_timestamp, Ordering::Release);
            }
            if !pending_expiry && (segment.committed < segment.actual || segment.committed < metadata.size) {
                metadata.status = FileSegmentStatus::New;
            }
            metadata.size = segment.committed;
            self.metadata_store.upsert_file_segment(metadata.clone()).await?;
            if metadata.size == 0 && !pending_expiry && (!target.is_empty() || retained) {
                continue;
            }
            let max_size = self.max_segment_size(StoreOperation::Load, metadata.segment_type)?;
            target.push(Arc::new(
                TieredFileSegment::new_with_metrics(
                    metadata.path.clone(),
                    metadata.segment_type,
                    metadata.base_offset,
                    max_size,
                    metadata,
                    self.provider.clone(),
                    self.metrics.clone(),
                )
                .with_opened_size(segment.object_size),
            ));
        }
        *self.commit_log_segments.lock() = cl;
        *self.consume_queue_segments.lock() = cq;
        if !self.consume_queue_segments.lock().is_empty() {
            self.refresh_queue_metadata().await?;
        }
        Ok(())
    }

    async fn scan_queue(&self, queue: &mut RecoverySegment, logs: &mut [RecoverySegment]) -> Result<bool, StoreError> {
        const UNIT: u64 = CONSUME_QUEUE_UNIT_SIZE as u64;
        let aligned = queue.actual / UNIT * UNIT;
        while queue.committed < aligned {
            let len = (aligned - queue.committed).min(UNIT * 4096) as usize;
            let bytes = self
                .provider
                .read(StoreOperation::Load, queue.metadata.path.clone(), queue.committed, len)
                .await?;
            if bytes.len() != len {
                return Err(error::state_corrupted(StoreOperation::Load));
            }
            for chunk in bytes.chunks_exact(CONSUME_QUEUE_UNIT_SIZE) {
                let unit = ConsumeQueueUnit::decode_slice(StoreOperation::Load, chunk)?;
                if unit.size <= 0 || unit.commit_log_offset < 0 {
                    return Ok(true);
                }
                let pos = unit.commit_log_offset as u64;
                let Some(index) = logs.partition_point(|s| s.metadata.base_offset <= pos).checked_sub(1) else {
                    return Ok(true);
                };
                let log = &mut logs[index];
                let relative = pos - log.metadata.base_offset;
                let end = relative + unit.size as u64;
                if end > log.actual || relative < log.committed {
                    return Ok(true);
                }
                let reference = RecoveryReference {
                    index,
                    relative,
                    size: unit.size as usize,
                };
                log.accept(reference, end);
                queue.accept(reference, queue.committed + UNIT);
            }
        }
        Ok(false)
    }

    async fn recovery_timestamp(
        &self,
        reference: RecoveryReference,
        logs: &[RecoverySegment],
    ) -> Result<Option<i64>, StoreError> {
        const HEADER: usize = MESSAGE_STORE_TIMESTAMP_POSITION + 8;
        if reference.size < HEADER {
            return Ok(None);
        }
        let bytes = self
            .provider
            .read(
                StoreOperation::Load,
                logs[reference.index].metadata.path.clone(),
                reference.relative,
                HEADER,
            )
            .await?;
        Ok(decode_message_store_timestamp(&bytes))
    }

    pub fn commit_log_append_offset(&self) -> u64 {
        self.commit_log_segments
            .lock()
            .last()
            .map(|segment| segment.next_absolute_offset())
            .unwrap_or(0)
            .max(self.retained_cl_end.load(Ordering::Acquire))
    }

    pub(super) fn first_queue_timestamp(&self) -> Option<i64> {
        let first = self
            .consume_queue_segments
            .lock()
            .iter()
            .find(|segment| segment.commit_position() >= CONSUME_QUEUE_UNIT_SIZE as u64)
            .cloned()?;
        if self.cq_floor.load(Ordering::Acquire) > (first.base_offset() / CONSUME_QUEUE_UNIT_SIZE as u64) as i64 {
            return Some(self.cq_floor_timestamp.load(Ordering::Acquire));
        }
        Some(first.min_timestamp())
    }

    pub fn consume_queue_min_offset(&self) -> i64 {
        self.consume_queue_segments
            .lock()
            .first()
            .map(|segment| (segment.base_offset() / CONSUME_QUEUE_UNIT_SIZE as u64) as i64)
            .unwrap_or_else(|| self.retained_cq_end.load(Ordering::Acquire))
            .max(self.cq_floor.load(Ordering::Acquire))
    }

    pub fn consume_queue_append_offset(&self) -> i64 {
        (self.consume_queue_append_byte_offset() / CONSUME_QUEUE_UNIT_SIZE as u64) as i64
    }

    pub fn consume_queue_commit_offset(&self) -> i64 {
        self.consume_queue_segments
            .lock()
            .last()
            .map(|segment| {
                ((segment.base_offset().saturating_add(segment.commit_position())) / CONSUME_QUEUE_UNIT_SIZE as u64)
                    as i64
            })
            .unwrap_or(0)
            .max(self.retained_cq_end.load(Ordering::Acquire))
    }

    fn try_writer(&self) -> Result<tokio::sync::RwLockReadGuard<'_, ()>, StoreError> {
        self.cleanup_guard
            .try_read()
            .map_err(|_| error::unavailable(StoreOperation::AppendDerived))
    }

    pub(crate) fn has_staged_writes(&self) -> bool {
        let pending = |segment: &Arc<TieredFileSegment<P>>| segment.append_position() != segment.commit_position();
        self.commit_log_segments.lock().last().is_some_and(pending)
            || self.consume_queue_segments.lock().last().is_some_and(pending)
    }

    pub async fn cleanup_expired(&self, now_millis: i64) -> Result<(), StoreError> {
        let Some(_active) = self.active() else {
            return Ok(());
        };
        // Defer a busy queue until the next tick. In particular, do not seal
        // an append between staging its CL bytes and committing the CQ unit.
        let Ok(_cleanup) = self.cleanup_guard.try_write() else {
            return Ok(());
        };
        if self.has_staged_writes() {
            return Ok(());
        }
        let cutoff = self
            .metadata_store
            .retention_cutoff(&self.topic, now_millis, self.config.file_reserved_time);
        let cl = self.commit_log_segments.lock().last().cloned();
        let cq = self.consume_queue_segments.lock().last().cloned();
        for segment in [cl, cq].into_iter().flatten() {
            self.seal_if_expired(&segment, cutoff).await?;
        }

        self.expire_displaced(cutoff).await?;
        let expired_cq = self.expired_segments(FileSegmentType::ConsumeQueue, cutoff);
        let expired_cl = self.expired_segments(FileSegmentType::CommitLog, cutoff);
        if expired_cq.is_empty() && expired_cl.is_empty() {
            return Ok(());
        }
        // Record both ends before any object can disappear, even if a later
        // delete succeeds while an earlier one has to be retried.
        self.refresh_queue_metadata().await?;
        self.metadata_store.flush().await?;
        self.retained_cq_end
            .store(self.consume_queue_commit_offset(), Ordering::Release);
        self.retained_cl_end
            .store(self.commit_log_append_offset(), Ordering::Release);
        let mut failure = None;
        for segment in expired_cq {
            if let Err(error) = self.delete_segment(segment).await {
                failure = Some(error);
            }
        }
        if failure.is_none() && !expired_cl.is_empty() {
            self.expire_log_prefix(cutoff).await?;
        }
        self.refresh_queue_metadata().await?;
        if !expired_cl.is_empty() {
            let retained = self.retained_commit_log_ranges().await?;
            for segment in expired_cl {
                if retained
                    .iter()
                    .any(|range| range.start < segment.committed_absolute_end() && segment.base_offset() < range.end)
                {
                    continue;
                }
                if let Err(error) = self.delete_segment(segment).await {
                    failure = Some(error);
                }
            }
        }
        self.metadata_store.purge_deleted_segments().await?;
        failure.map_or(Ok(()), Err)
    }

    async fn seal_segment(&self, segment: &TieredFileSegment<P>) -> Result<(), StoreError> {
        if segment.metadata().status == FileSegmentStatus::New {
            segment.commit().await?;
            segment.seal().await?;
        }
        // Retry the checkpoint even if a previous attempt sealed in memory.
        self.metadata_store.upsert_file_segment(segment.metadata()).await?;
        self.metadata_store.flush().await
    }

    async fn seal_if_expired(&self, segment: &TieredFileSegment<P>, cutoff: i64) -> Result<(), StoreError> {
        let newest = segment.max_timestamp();
        if newest != i64::MIN && newest < cutoff && segment.metadata().status == FileSegmentStatus::New {
            self.seal_segment(segment).await?;
        }
        Ok(())
    }

    pub async fn read_consume_queue_unit(&self, queue_offset: i64) -> Result<Option<ConsumeQueueUnit>, StoreError> {
        self.read_consume_queue_unit_with_operation(StoreOperation::Read, queue_offset)
            .await
    }

    pub(crate) async fn read_consume_queue_unit_with_operation(
        &self,
        operation: StoreOperation,
        queue_offset: i64,
    ) -> Result<Option<ConsumeQueueUnit>, StoreError> {
        if queue_offset < 0 {
            return Err(error::request_invalid(operation));
        }
        if queue_offset < self.cq_floor.load(Ordering::Acquire) {
            return Ok(None);
        }
        let byte_offset = (queue_offset as u64).saturating_mul(CONSUME_QUEUE_UNIT_SIZE as u64);
        let Some(bytes) = self
            .read_from_segments(
                operation,
                FileSegmentType::ConsumeQueue,
                byte_offset,
                CONSUME_QUEUE_UNIT_SIZE,
            )
            .await?
        else {
            return Ok(None);
        };
        ConsumeQueueUnit::decode_slice(operation, bytes.as_ref()).map(Some)
    }

    pub async fn read_message_by_queue_offset(&self, queue_offset: i64) -> Result<Option<Bytes>, StoreError> {
        self.read_message_by_queue_offset_with_operation(StoreOperation::Read, queue_offset)
            .await
    }

    async fn read_message_by_queue_offset_with_operation(
        &self,
        operation: StoreOperation,
        queue_offset: i64,
    ) -> Result<Option<Bytes>, StoreError> {
        let Some(unit) = self
            .read_consume_queue_unit_with_operation(operation, queue_offset)
            .await?
        else {
            return Ok(None);
        };
        if unit.commit_log_offset < 0 || unit.size <= 0 {
            return Ok(None);
        }
        self.read_from_segments(
            operation,
            FileSegmentType::CommitLog,
            unit.commit_log_offset as u64,
            unit.size as usize,
        )
        .await
    }

    pub async fn read_message_store_timestamp(&self, queue_offset: i64) -> Result<Option<i64>, StoreError> {
        self.read_message_store_timestamp_with_operation(StoreOperation::QueryOffset, queue_offset)
            .await
    }

    async fn read_message_store_timestamp_with_operation(
        &self,
        operation: StoreOperation,
        queue_offset: i64,
    ) -> Result<Option<i64>, StoreError> {
        let Some(message) = self
            .read_message_by_queue_offset_with_operation(operation, queue_offset)
            .await?
        else {
            return Ok(None);
        };
        Ok(decode_message_store_timestamp(&message))
    }

    pub async fn read_commit_log(&self, offset: u64, length: usize) -> Result<Option<Bytes>, StoreError> {
        self.read_from_segments(StoreOperation::Read, FileSegmentType::CommitLog, offset, length)
            .await
    }

    /// Read one message that was found through an index. Cleanup can expire
    /// it at any time after the lookup, which is not an error.
    pub(crate) async fn read_retained_message(&self, offset: u64, length: usize) -> Result<Option<Bytes>, StoreError> {
        let read = self.read_commit_log(offset, length).await;
        let retained = self
            .commit_log_segments
            .lock()
            .iter()
            .any(|segment| segment.contains_committed_range(offset, length));
        match read {
            _ if !retained => Ok(None),
            Ok(Some(bytes)) if bytes.is_empty() => Ok(None),
            Err(err) if error::is_missing_object(&err) => Ok(None),
            read => read,
        }
    }

    pub async fn queue_offset_by_time(&self, timestamp_millis: i64) -> Result<i64, StoreError> {
        self.queue_offset_by_time_with_boundary(timestamp_millis, BoundaryType::Lower)
            .await
    }

    pub async fn queue_offset_by_time_with_boundary(
        &self,
        timestamp_millis: i64,
        boundary_type: BoundaryType,
    ) -> Result<i64, StoreError> {
        let cq_min = self.consume_queue_min_offset();
        let cq_commit = self.consume_queue_commit_offset();
        let cq_max = cq_commit.saturating_sub(1);
        if cq_max == -1 || cq_max < cq_min {
            return Ok(cq_min);
        }

        let Some(max_store_time) = self
            .read_message_store_timestamp_with_operation(StoreOperation::QueryOffset, cq_max)
            .await?
        else {
            return Ok(cq_min);
        };
        if max_store_time < timestamp_millis {
            return Ok(match boundary_type {
                BoundaryType::Lower => cq_commit,
                BoundaryType::Upper => cq_max,
            });
        }

        let Some(min_store_time) = self
            .read_message_store_timestamp_with_operation(StoreOperation::QueryOffset, cq_min)
            .await?
        else {
            return Ok(cq_min);
        };
        if min_store_time > timestamp_millis {
            return Ok(cq_min);
        }

        let (mut low, mut high) = self.timestamp_search_range(timestamp_millis, cq_min, cq_max);
        match boundary_type {
            BoundaryType::Lower => {
                while low < high {
                    let middle = low.saturating_add((high - low) / 2);
                    let Some(store_time) = self
                        .read_message_store_timestamp_with_operation(StoreOperation::QueryOffset, middle)
                        .await?
                    else {
                        return Ok(low);
                    };
                    if store_time < timestamp_millis {
                        low = middle.saturating_add(1);
                    } else {
                        high = middle;
                    }
                }
                Ok(low)
            }
            BoundaryType::Upper => {
                let mut result = cq_min;
                while low <= high {
                    let middle = low.saturating_add((high - low) / 2);
                    let Some(store_time) = self
                        .read_message_store_timestamp_with_operation(StoreOperation::QueryOffset, middle)
                        .await?
                    else {
                        return Ok(result);
                    };
                    if store_time <= timestamp_millis {
                        result = middle;
                        low = middle.saturating_add(1);
                    } else if middle == 0 {
                        break;
                    } else {
                        high = middle.saturating_sub(1);
                    }
                }
                Ok(result)
            }
        }
    }

    pub fn min_store_timestamp(&self) -> i64 {
        let mut min_store_time = -1;
        if let Some(timestamp) = segment_min_timestamp(&self.commit_log_segments.lock()) {
            min_store_time = min_store_time.max(timestamp);
        }
        if let Some(timestamp) = segment_min_timestamp(&self.consume_queue_segments.lock()) {
            min_store_time = min_store_time.max(timestamp);
        }
        min_store_time
    }

    pub fn max_store_timestamp(&self) -> i64 {
        segment_max_timestamp(&self.commit_log_segments.lock()).unwrap_or(-1)
    }

    async fn ensure_writable_segment(
        &self,
        segment_type: FileSegmentType,
        max_size: u64,
        absolute_offset: u64,
        append_len: usize,
    ) -> Result<Arc<TieredFileSegment<P>>, StoreError> {
        let existing = match segment_type {
            FileSegmentType::CommitLog => self.commit_log_segments.lock().last().cloned(),
            FileSegmentType::ConsumeQueue => self.consume_queue_segments.lock().last().cloned(),
            FileSegmentType::Index => {
                return Err(error::unsupported(StoreOperation::AppendDerived));
            }
        };
        if let Some(segment) = existing {
            let time_roll = segment_type == FileSegmentType::CommitLog
                && time_roll_due(
                    &self.config,
                    current_time_millis(),
                    segment.min_timestamp(),
                    segment.append_position(),
                );
            if !time_roll && segment.can_hold(absolute_offset, append_len) {
                return Ok(segment);
            }
            self.seal_segment(&segment).await?;
        }

        let (path, checkpoint) = self.fresh_path(segment_type, absolute_offset)?;
        // An interrupted first group can leave an object at the same path.
        let opened = self
            .provider
            .segment_size(StoreOperation::AppendDerived, path.clone())
            .await?;
        let segment = Arc::new(
            self.provider
                .create_segment(
                    StoreOperation::AppendDerived,
                    path,
                    segment_type,
                    absolute_offset,
                    max_size,
                )
                .await?
                .with_opened_size(opened)
                .with_metrics(self.metrics.clone()),
        );
        self.metadata_store.upsert_file_segment(segment.metadata()).await?;
        if checkpoint {
            self.metadata_store.flush().await?;
        }
        match segment_type {
            FileSegmentType::CommitLog => {
                let mut segments = self.commit_log_segments.lock();
                if let Some(existing) = segments
                    .last()
                    .filter(|segment| segment.can_hold(absolute_offset, append_len))
                    .cloned()
                {
                    return Ok(existing);
                }
                segments.push(segment.clone());
            }
            FileSegmentType::ConsumeQueue => {
                let mut segments = self.consume_queue_segments.lock();
                if let Some(existing) = segments
                    .last()
                    .filter(|segment| segment.can_hold(absolute_offset, append_len))
                    .cloned()
                {
                    return Ok(existing);
                }
                segments.push(segment.clone());
            }
            FileSegmentType::Index => {}
        }
        Ok(segment)
    }

    fn consume_queue_append_byte_offset(&self) -> u64 {
        self.consume_queue_segments
            .lock()
            .last()
            .map(|segment| segment.next_absolute_offset())
            .unwrap_or(0)
            .max((self.retained_cq_end.load(Ordering::Acquire) as u64).saturating_mul(CONSUME_QUEUE_UNIT_SIZE as u64))
    }

    fn max_segment_size(&self, operation: StoreOperation, segment_type: FileSegmentType) -> Result<u64, StoreError> {
        match segment_type {
            FileSegmentType::CommitLog => Ok(self.config.commit_log_segment_size),
            FileSegmentType::ConsumeQueue => Ok(self.config.consume_queue_segment_size),
            FileSegmentType::Index => Err(error::unsupported(operation)),
        }
    }

    fn expired_segments(
        &self,
        segment_type: FileSegmentType,
        expire_before_millis: i64,
    ) -> Vec<Arc<TieredFileSegment<P>>> {
        let segments = match segment_type {
            FileSegmentType::CommitLog => self.commit_log_segments.lock().clone(),
            FileSegmentType::ConsumeQueue => self.consume_queue_segments.lock().clone(),
            FileSegmentType::Index => Vec::new(),
        };
        segments
            .into_iter()
            .filter(|segment| segment.is_expired_sealed(expire_before_millis))
            .collect()
    }

    fn remove_segment(&self, segment_type: FileSegmentType, base_offset: u64, path: &str) {
        let mut segments = match segment_type {
            FileSegmentType::CommitLog => self.commit_log_segments.lock(),
            FileSegmentType::ConsumeQueue => self.consume_queue_segments.lock(),
            FileSegmentType::Index => return,
        };
        segments.retain(|segment| segment.base_offset() != base_offset || segment.path() != path);
    }

    async fn delete_segment(&self, segment: Arc<TieredFileSegment<P>>) -> Result<(), StoreError> {
        let metadata = segment.metadata();
        self.provider
            .delete(StoreOperation::AppendDerived, metadata.path.clone())
            .await?;
        // Detach the object before the next await. A failed metadata write must
        // never allow a later commit to publish the deleted segment again.
        segment.mark_deleted();
        self.read_ahead_cache.invalidate_path(&metadata.path);
        self.remove_segment(metadata.segment_type, metadata.base_offset, &metadata.path);
        self.metadata_store
            .mark_file_segment_deleted(&metadata.path, metadata.base_offset)
            .await
    }

    async fn refresh_queue_metadata(&self) -> Result<(), StoreError> {
        self.metadata_store
            .persist_queue_ends(
                TopicQueueMetadata {
                    topic: self.topic.clone(),
                    queue_id: self.queue_id,
                    min_offset: self.consume_queue_min_offset(),
                    max_offset: self.consume_queue_commit_offset(),
                    update_timestamp: current_time_millis(),
                },
                self.commit_log_append_offset(),
            )
            .await
    }

    // Java exposes the greater of the CQ base and the first live log's
    // queue offset. Locate the same boundary without decoding payloads.
    // Never trim past a live log or a CQ whose deletion needs a retry.
    async fn expire_log_prefix(&self, cutoff: i64) -> Result<(), StoreError> {
        let Some(boundary) = self
            .commit_log_segments
            .lock()
            .iter()
            .take_while(|log| log.is_expired_sealed(cutoff))
            .last()
            .filter(|log| {
                time_roll_due(
                    &self.config,
                    log.metadata().seal_timestamp,
                    log.min_timestamp(),
                    log.commit_position(),
                )
            })
            .map(|log| log.committed_absolute_end())
        else {
            return Ok(());
        };
        let Some(queue) = self.consume_queue_segments.lock().first().cloned() else {
            return Ok(());
        };
        let min = self.consume_queue_min_offset();
        let end = (queue.committed_absolute_end() / CONSUME_QUEUE_UNIT_SIZE as u64) as i64;
        let mut low = min;
        let mut high = end;
        while low < high {
            let mid = low + (high - low) / 2;
            let unit = self
                .read_consume_queue_unit_with_operation(StoreOperation::AppendDerived, mid)
                .await?
                .filter(|unit| unit.commit_log_offset >= 0 && unit.size > 0)
                .ok_or_else(|| error::state_corrupted(StoreOperation::AppendDerived))?;
            if (unit.commit_log_offset as u64) < boundary {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        if low > min && low < end {
            let stamp = self
                .commit_log_segments
                .lock()
                .iter()
                .find(|log| log.base_offset() >= boundary)
                .map(|log| log.min_timestamp())
                .ok_or_else(|| error::state_corrupted(StoreOperation::AppendDerived))?;
            self.cq_floor_timestamp.store(stamp, Ordering::Release);
            self.cq_floor.store(low, Ordering::Release);
            self.refresh_queue_metadata().await?;
            self.metadata_store.flush().await?;
        }
        Ok(())
    }

    // Failed CQ deletes may leave several disjoint ranges. Protect each one
    // while allowing unrelated CL segments on either side to expire.
    async fn retained_commit_log_ranges(&self) -> Result<Vec<std::ops::Range<u64>>, StoreError> {
        let segments = self.consume_queue_segments.lock().clone();
        let mut ranges = Vec::with_capacity(segments.len());
        let unit_size = CONSUME_QUEUE_UNIT_SIZE as u64;
        for segment in segments {
            if segment.commit_position() == 0 {
                continue;
            }
            let segment = &segment;
            let read_unit = |position: u64| async move {
                let bytes = self
                    .read_ahead_cache
                    .read(
                        StoreOperation::AppendDerived,
                        segment,
                        position..position + unit_size,
                        block_size(segment.segment_type()),
                    )
                    .await?;
                ConsumeQueueUnit::decode_slice(StoreOperation::AppendDerived, bytes.as_ref())
            };
            let floor = (self.cq_floor.load(Ordering::Acquire) as u64).saturating_mul(unit_size);
            let start = floor.saturating_sub(segment.base_offset());
            let first = read_unit(start).await?;
            let last = if segment.commit_position() > start + unit_size {
                read_unit(segment.commit_position() - unit_size).await?
            } else {
                first
            };
            if first.commit_log_offset < 0 || last.commit_log_offset < first.commit_log_offset || last.size <= 0 {
                return Err(error::state_corrupted(StoreOperation::AppendDerived));
            }
            let end = (last.commit_log_offset as u64).saturating_add(last.size as u64);
            ranges.push(first.commit_log_offset as u64..end);
        }
        Ok(ranges)
    }

    fn timestamp_search_range(&self, timestamp_millis: i64, cq_min: i64, cq_max: i64) -> (i64, i64) {
        let segments = self.consume_queue_segments.lock().clone();
        for segment in segments {
            let min_timestamp = segment.min_timestamp();
            let max_timestamp = segment.max_timestamp();
            if min_timestamp <= timestamp_millis && timestamp_millis <= max_timestamp {
                let min_offset = (segment.base_offset() / CONSUME_QUEUE_UNIT_SIZE as u64) as i64;
                let max_offset =
                    (segment.committed_absolute_end() / CONSUME_QUEUE_UNIT_SIZE as u64).saturating_sub(1) as i64;
                return (min_offset.max(cq_min), max_offset.min(cq_max));
            }
        }
        (cq_min, cq_max)
    }

    /// Read the committed prefix of a physical range. Each chunk belongs to a
    /// single segment. A gap ends the prefix, whereas None means retention
    /// invalidated the lookup and the caller must refresh its queue bounds.
    pub(crate) async fn read_batch_range(
        &self,
        kind: FileSegmentType,
        start: u64,
        length: u64,
    ) -> Result<Option<Vec<Bytes>>, StoreError> {
        let Some(_active) = self.active() else {
            return Ok(None);
        };
        let operation = StoreOperation::Read;
        let end = start
            .checked_add(length)
            .ok_or_else(|| error::request_invalid(operation))?;
        let segments = {
            let files = match kind {
                FileSegmentType::CommitLog => self.commit_log_segments.lock(),
                FileSegmentType::ConsumeQueue => self.consume_queue_segments.lock(),
                FileSegmentType::Index => return Err(error::unsupported(operation)),
            };
            let first = files.partition_point(|file| file.committed_absolute_end() <= start);
            files[first..]
                .iter()
                .take_while(|file| file.base_offset() < end)
                .cloned()
                .collect::<Vec<_>>()
        };
        let mut chunks = Vec::with_capacity(segments.len());
        let mut cursor = start;
        for segment in segments {
            if segment.base_offset() > cursor {
                break;
            }
            let limit = end.min(segment.committed_absolute_end());
            if limit <= cursor {
                continue;
            }
            let range = (cursor - segment.base_offset())..(limit - segment.base_offset());
            let width = batch_cache_window(block_size(kind), range.start, range.end);
            let read = self.read_ahead_cache.read(operation, &segment, range, width).await;
            if !segment.contains_committed_range(cursor, 1) {
                // A cache miss might have completed after cleanup invalidated this path.
                self.read_ahead_cache.invalidate_path(segment.path());
                return Ok(None);
            }
            let bytes = match read {
                Ok(bytes) if bytes.is_empty() => return Ok(None),
                Ok(bytes) => bytes,
                Err(err) if error::is_missing_object(&err) => return Ok(None),
                Err(err) => return Err(err),
            };
            if bytes.len() as u64 != limit - cursor {
                return Err(error::state_corrupted(operation));
            }
            chunks.push(bytes);
            cursor = limit;
        }
        Ok(Some(chunks))
    }

    async fn read_from_segments(
        &self,
        operation: StoreOperation,
        segment_type: FileSegmentType,
        absolute_offset: u64,
        length: usize,
    ) -> Result<Option<Bytes>, StoreError> {
        let Some(_active) = self.active() else {
            return Ok(None);
        };
        self.read_committed(operation, segment_type, absolute_offset, length)
            .await
    }

    async fn read_committed(
        &self,
        operation: StoreOperation,
        segment_type: FileSegmentType,
        absolute_offset: u64,
        length: usize,
    ) -> Result<Option<Bytes>, StoreError> {
        if length == 0 {
            return Ok(Some(Bytes::new()));
        }
        let segments = match segment_type {
            FileSegmentType::CommitLog => self.commit_log_segments.lock().clone(),
            FileSegmentType::ConsumeQueue => self.consume_queue_segments.lock().clone(),
            FileSegmentType::Index => return Ok(None),
        };
        let Some(segment) = segments
            .into_iter()
            .find(|segment| segment.contains_committed_range(absolute_offset, length))
        else {
            return Ok(None);
        };
        let relative_offset = absolute_offset.saturating_sub(segment.base_offset());
        let bytes = self
            .read_ahead_cache
            .read(
                operation,
                &segment,
                relative_offset..relative_offset.saturating_add(length as u64),
                block_size(segment_type),
            )
            .await?;
        Ok(Some(bytes))
    }
}

/// Keep the usual block for small pulls. When a range straddles blocks,
/// choose a single aligned window with its right edge at (or just past)
/// the requested end. Bound extra read-ahead even late in a large segment.
fn batch_cache_window(block: usize, start: u64, end: u64) -> usize {
    let block = block as u64;
    if start / block == (end - 1) / block {
        return block as usize;
    }
    let target = block.max(end - start).saturating_mul(2);
    let windows = (end / target).max(1);
    let width = end.div_ceil(windows);
    if start / width != (end - 1) / width {
        // For extreme offsets, rounding can still put a boundary inside
        // the range. Ask the cache for one exact uncached read in this case.
        return 0;
    }
    usize::try_from(width).unwrap_or(0)
}

pub(super) fn segment_path(topic: &str, queue_id: i32, segment_type: FileSegmentType, base_offset: u64) -> String {
    let segment_name = match segment_type {
        FileSegmentType::CommitLog => "commitlog",
        FileSegmentType::ConsumeQueue => "consumequeue",
        FileSegmentType::Index => "index",
    };
    format!("{topic}/{queue_id}/{segment_name}/{base_offset:020}")
}

fn current_time_millis() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i64,
        Err(_) => 0,
    }
}

fn decode_message_store_timestamp(message: &Bytes) -> Option<i64> {
    let end = MESSAGE_STORE_TIMESTAMP_POSITION.saturating_add(std::mem::size_of::<i64>());
    if message.len() < end {
        return None;
    }
    let mut bytes = [0; std::mem::size_of::<i64>()];
    bytes.copy_from_slice(&message[MESSAGE_STORE_TIMESTAMP_POSITION..end]);
    Some(i64::from_be_bytes(bytes))
}

fn segment_min_timestamp<P>(segments: &[Arc<TieredFileSegment<P>>]) -> Option<i64> {
    segments
        .iter()
        .map(|segment| segment.min_timestamp())
        .filter(|timestamp| *timestamp != i64::MAX)
        .min()
}

fn segment_max_timestamp<P>(segments: &[Arc<TieredFileSegment<P>>]) -> Option<i64> {
    segments
        .iter()
        .map(|segment| segment.max_timestamp())
        .filter(|timestamp| *timestamp != i64::MIN)
        .max()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use bytes::BytesMut;
    use rocketmq_store_api::StoreError;

    use super::*;
    use crate::metadata::JsonMetadataStore;
    use crate::metadata::TieredMetadataStore;
    use crate::provider::MemoryProvider;
    use crate::provider::TieredStoreProvider;

    fn test_config(root: std::path::PathBuf) -> Arc<TieredStoreConfig> {
        Arc::new(TieredStoreConfig {
            store_path_root_dir: root,
            storage_provider_id: "memory".to_owned(),
            commit_log_segment_size: 8,
            consume_queue_segment_size: CONSUME_QUEUE_UNIT_SIZE as u64 * 2,
            file_reserved_time: Duration::from_millis(1),
            ..TieredStoreConfig::default()
        })
    }

    fn message_with_store_timestamp(store_timestamp: i64, body: &[u8]) -> Bytes {
        let mut bytes = BytesMut::zeroed(MESSAGE_STORE_TIMESTAMP_POSITION + std::mem::size_of::<i64>());
        bytes[MESSAGE_STORE_TIMESTAMP_POSITION..MESSAGE_STORE_TIMESTAMP_POSITION + std::mem::size_of::<i64>()]
            .copy_from_slice(&store_timestamp.to_be_bytes());
        bytes.extend_from_slice(body);
        bytes.freeze()
    }

    #[test]
    fn consume_queue_unit_supports_owned_and_borrowed_decode() -> Result<(), StoreError> {
        let unit = ConsumeQueueUnit {
            commit_log_offset: 42,
            size: 128,
            tags_code: 7,
        };
        let encoded = unit.encode();

        assert_eq!(ConsumeQueueUnit::decode(StoreOperation::Read, encoded.clone())?, unit);
        assert_eq!(
            ConsumeQueueUnit::decode_slice(StoreOperation::Read, encoded.as_ref())?,
            unit
        );
        Ok(())
    }

    #[tokio::test]
    async fn consume_queue_reads_retain_query_and_derived_owners() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().expect("create consume queue owner fixture");
        let config = test_config(temp_dir.path().to_path_buf());
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let flat_file = TieredFlatFile::new(
            "TopicA".to_owned(),
            0,
            config,
            metadata_store,
            MemoryProvider::default(),
        );

        let query_error = flat_file
            .read_message_store_timestamp(-1)
            .await
            .expect_err("a negative timestamp lookup must retain its query owner");
        assert_eq!(query_error.descriptor(), &rocketmq_error::STORAGE_REQUEST_INVALID);
        assert_eq!(query_error.operation(), StoreOperation::QueryOffset);
        assert_eq!(query_error.component(), rocketmq_store_api::StoreComponent::TieredStore);

        let derived_error = flat_file
            .read_consume_queue_unit_with_operation(StoreOperation::AppendDerived, -1)
            .await
            .expect_err("a derived validation read must retain its write owner");
        assert_eq!(derived_error.descriptor(), &rocketmq_error::STORAGE_REQUEST_INVALID);
        assert_eq!(derived_error.operation(), StoreOperation::AppendDerived);
        assert_eq!(
            derived_error.component(),
            rocketmq_store_api::StoreComponent::TieredStore
        );
        Ok(())
    }

    #[tokio::test]
    async fn consume_queue_offsets_are_contiguous() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = test_config(temp_dir.path().to_path_buf());
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let flat_file = TieredFlatFile::new(
            "TopicA".to_owned(),
            0,
            config,
            metadata_store,
            MemoryProvider::default(),
        );

        flat_file
            .append_consume_queue(
                10,
                ConsumeQueueUnit {
                    commit_log_offset: 0,
                    size: 4,
                    tags_code: 1,
                },
                100,
            )
            .await?;
        assert_eq!(flat_file.consume_queue_min_offset(), 10);
        assert_eq!(flat_file.consume_queue_append_offset(), 11);

        let result = flat_file
            .append_consume_queue(
                12,
                ConsumeQueueUnit {
                    commit_log_offset: 4,
                    size: 4,
                    tags_code: 1,
                },
                101,
            )
            .await;
        assert!(result.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn append_rolls_commit_log_and_consume_queue_segments() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = test_config(temp_dir.path().to_path_buf());
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file = TieredFlatFile::new("TopicA".to_owned(), 0, config, metadata_store, provider.clone());

        for (queue_offset, body, timestamp) in [
            (0, Bytes::from_static(b"aaaa"), 100),
            (1, Bytes::from_static(b"bbbb"), 101),
            (2, Bytes::from_static(b"cccc"), 102),
        ] {
            let commit_log_offset = flat_file.append_commit_log(body.clone(), timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 1,
                    },
                    timestamp,
                )
                .await?;
        }
        flat_file.commit().await?;

        assert_eq!(
            provider
                .segment_size(
                    StoreOperation::Read,
                    segment_path("TopicA", 0, FileSegmentType::CommitLog, 0)
                )
                .await?,
            8
        );
        assert_eq!(
            provider
                .segment_size(
                    StoreOperation::Read,
                    segment_path("TopicA", 0, FileSegmentType::CommitLog, 8)
                )
                .await?,
            4
        );
        assert_eq!(
            provider
                .segment_size(
                    StoreOperation::Read,
                    segment_path("TopicA", 0, FileSegmentType::ConsumeQueue, 0)
                )
                .await?,
            (CONSUME_QUEUE_UNIT_SIZE * 2) as u64
        );
        assert_eq!(
            provider
                .segment_size(
                    StoreOperation::Read,
                    segment_path("TopicA", 0, FileSegmentType::ConsumeQueue, 40)
                )
                .await?,
            CONSUME_QUEUE_UNIT_SIZE as u64
        );
        assert_eq!(
            flat_file.read_message_by_queue_offset(0).await?,
            Some(Bytes::from_static(b"aaaa"))
        );
        assert_eq!(
            flat_file.read_message_by_queue_offset(2).await?,
            Some(Bytes::from_static(b"cccc"))
        );
        Ok(())
    }

    #[tokio::test]
    async fn queue_offset_by_time_respects_lower_and_upper_boundaries() -> Result<(), StoreError> {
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
            commit_log_segment_size: 512,
            consume_queue_segment_size: CONSUME_QUEUE_UNIT_SIZE as u64 * 4,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let flat_file = TieredFlatFile::new(
            "TopicA".to_owned(),
            0,
            config,
            metadata_store,
            MemoryProvider::default(),
        );

        for (queue_offset, timestamp) in [(0, 100), (1, 200), (2, 300)] {
            let body = message_with_store_timestamp(timestamp, format!("body-{queue_offset}").as_bytes());
            let commit_log_offset = flat_file.append_commit_log(body.clone(), timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 1,
                    },
                    timestamp,
                )
                .await?;
        }
        flat_file.commit().await?;

        assert_eq!(flat_file.queue_offset_by_time(50).await?, 0);
        assert_eq!(flat_file.queue_offset_by_time(150).await?, 1);
        assert_eq!(flat_file.queue_offset_by_time(301).await?, 3);
        assert_eq!(
            flat_file
                .queue_offset_by_time_with_boundary(150, BoundaryType::Upper)
                .await?,
            0
        );
        assert_eq!(
            flat_file
                .queue_offset_by_time_with_boundary(300, BoundaryType::Upper)
                .await?,
            2
        );
        assert_eq!(
            flat_file
                .queue_offset_by_time_with_boundary(301, BoundaryType::Upper)
                .await?,
            2
        );
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_cost_is_independent_of_history_and_sealing_forces_a_flush() -> Result<(), StoreError> {
        for segments in [1, 50] {
            let root = tempfile::tempdir().unwrap();
            let config = Arc::new(TieredStoreConfig {
                store_path_root_dir: root.path().into(),
                commit_log_segment_size: 130,
                consume_queue_segment_size: 40,
                ..Default::default()
            });
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            let file = TieredFlatFile::new("Cost".into(), 0, config, metadata.clone(), MemoryProvider::default());
            for offset in 0..(segments * 2 - 1) {
                let before = metadata.successful_persist_count();
                put_recovery_pair(&file, offset).await?;
                if offset > 0 && offset % 2 == 0 {
                    assert!(metadata.successful_persist_count() > before);
                }
            }
            assert_eq!(file.commit_log_segments.lock().len(), segments as usize);
            let before = metadata.successful_persist_count();
            put_recovery_pair(&file, segments * 2 - 1).await?;
            assert_eq!(metadata.successful_persist_count() - before, 0);
        }
        Ok(())
    }

    #[tokio::test]
    async fn checkpoint_recovers_new_segments_after_the_last_snapshot() -> Result<(), StoreError> {
        use crate::file::TieredFlatFileStore;
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            commit_log_segment_size: 130,
            consume_queue_segment_size: 40,
            ..Default::default()
        });
        let provider = MemoryProvider::default();
        {
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            let file = TieredFlatFile::new("New".into(), 0, config.clone(), metadata.clone(), provider.clone());
            for offset in 0..2 {
                put_recovery_pair(&file, offset).await?;
            }
            metadata.flush().await?;
            for offset in 2..4 {
                put_recovery_pair(&file, offset).await?;
            }
        }
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        metadata.load().await?;
        assert!(metadata.list_all_file_segments().await?.len() < 4);
        let files = TieredFlatFileStore::new(config, metadata.clone(), provider);
        files.load().await?;
        let file = files.get("New", 0).unwrap();
        assert_eq!(file.consume_queue_commit_offset(), 4);
        let segments = metadata.list_all_file_segments().await?;
        assert_eq!(segments.len(), 4);
        for segment in segments.iter().filter(|record| record.base_offset > 0) {
            assert_eq!((segment.begin_timestamp, segment.end_timestamp), (102, 103));
        }
        Ok(())
    }

    async fn put_recovery_pair<P: TieredStoreProvider>(
        file: &TieredFlatFile<P>,
        offset: i64,
    ) -> Result<(), StoreError> {
        let stamp = 100 + offset;
        let data = message_with_store_timestamp(stamp, b"x");
        let size = data.len() as i32;
        let pos = file.append_commit_log(data, stamp).await?;
        file.append_consume_queue(
            offset,
            ConsumeQueueUnit {
                commit_log_offset: pos as i64,
                size,
                tags_code: 1,
            },
            stamp,
        )
        .await?;
        file.commit().await
    }

    #[tokio::test]
    async fn recovery_without_a_snapshot_discovers_orphan_segments_and_times() -> Result<(), StoreError> {
        use crate::file::TieredFlatFileStore;
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            ..Default::default()
        });
        let provider = crate::provider::PosixProvider::new(root.path().into());
        {
            let files = TieredFlatFileStore::new(
                config.clone(),
                Arc::new(JsonMetadataStore::new(config.clone())),
                provider.clone(),
            );
            let file = files.get_or_create("Crash".into(), 3)?;
            for i in 0..3 {
                put_recovery_pair(&file, i).await?;
            }
        }
        assert!(!root.path().join("config/tieredStoreMetadata.json").exists());
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        metadata.load().await?;
        let files = TieredFlatFileStore::new(config.clone(), metadata.clone(), provider);
        files.load().await?;
        let file = files.get("Crash", 3).unwrap();
        for i in 0..3 {
            assert_eq!(
                file.read_message_by_queue_offset(i).await?,
                Some(message_with_store_timestamp(100 + i, b"x"))
            );
        }
        let segments = metadata.list_all_file_segments().await?;
        assert_eq!(segments.len(), 2);
        for segment in segments {
            assert_eq!((segment.begin_timestamp, segment.end_timestamp), (100, 102));
        }
        // A second recovery must discover the same durable end even before
        // the metadata checkpoint gets a chance to run.
        files.load().await?;
        let reopened = files.get("Crash", 3).unwrap();
        assert_eq!(reopened.commit_log_append_offset(), 195);
        assert_eq!(reopened.consume_queue_commit_offset(), 3);
        assert_eq!(file.commit_log_append_offset(), 195);
        assert_eq!(file.consume_queue_commit_offset(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn recovery_clips_torn_cq_and_stops_at_first_out_of_range_reference() -> Result<(), StoreError> {
        for torn in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let config = Arc::new(TieredStoreConfig {
                store_path_root_dir: root.path().into(),
                ..Default::default()
            });
            let provider = MemoryProvider::default();
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            let file = TieredFlatFile::new("Crash".into(), 0, config.clone(), metadata.clone(), provider.clone());
            for i in 0..3 {
                put_recovery_pair(&file, i).await?;
            }
            metadata.persist().await?;
            let cq = segment_path("Crash", 0, FileSegmentType::ConsumeQueue, 0);
            let bad_unit = ConsumeQueueUnit {
                commit_log_offset: 194,
                size: 2,
                tags_code: 1,
            }
            .encode();
            let (start, tail, end) = if torn {
                (60, Bytes::from_static(b"trailer"), 3)
            } else {
                (20, bad_unit, 1)
            };
            provider
                .write(StoreOperation::AppendDerived, cq.clone(), start, tail)
                .await?;
            drop(file);
            let recovered = TieredFlatFile::new("Crash".into(), 0, config, metadata, provider.clone());
            recovered.recover().await?;
            assert_eq!(recovered.consume_queue_commit_offset(), end);
            assert_eq!(recovered.commit_log_append_offset(), end as u64 * 65);
            assert_eq!(recovered.read_message_by_queue_offset(end).await?, None);
            assert_eq!(recovered.read_commit_log(end as u64 * 65, 1).await?, None);
            assert_eq!(
                provider.segment_size(StoreOperation::Load, cq).await?,
                if torn { 67 } else { 60 }
            );
            put_recovery_pair(&recovered, end).await?;
            assert_eq!(recovered.read_message_store_timestamp(end).await?, Some(100 + end));
        }
        Ok(())
    }

    #[tokio::test]
    async fn recovers_segments_from_metadata_and_provider_size() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = test_config(temp_dir.path().to_path_buf());
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file = TieredFlatFile::new(
            "TopicA".to_owned(),
            0,
            config.clone(),
            metadata_store.clone(),
            provider.clone(),
        );

        flat_file.append_commit_log(Bytes::from_static(b"abcd"), 100).await?;
        flat_file
            .append_consume_queue(
                0,
                ConsumeQueueUnit {
                    commit_log_offset: 0,
                    size: 4,
                    tags_code: 1,
                },
                100,
            )
            .await?;
        flat_file.commit().await?;

        let recovered = TieredFlatFile::new("TopicA".to_owned(), 0, config, metadata_store, provider);
        recovered.recover().await?;

        assert_eq!(recovered.commit_log_append_offset(), 4);
        assert_eq!(recovered.consume_queue_min_offset(), 0);
        assert_eq!(recovered.consume_queue_commit_offset(), 1);
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_deletes_expired_sealed_segments() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = test_config(temp_dir.path().to_path_buf());
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file = TieredFlatFile::new("TopicA".to_owned(), 0, config, metadata_store, provider.clone());

        flat_file.append_commit_log(Bytes::from_static(b"abcd"), 10).await?;
        flat_file.append_commit_log(Bytes::from_static(b"efgh"), 11).await?;
        flat_file.append_commit_log(Bytes::from_static(b"ijkl"), 1_000).await?;
        flat_file.commit().await?;

        let first_path = segment_path("TopicA", 0, FileSegmentType::CommitLog, 0);
        assert_eq!(
            provider.segment_size(StoreOperation::Read, first_path.clone()).await?,
            8
        );

        flat_file.cleanup_expired(2_000).await?;

        assert_eq!(provider.segment_size(StoreOperation::Read, first_path).await?, 0);
        assert_eq!(flat_file.commit_log_append_offset(), 12);
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_keeps_expired_commit_log_referenced_by_retained_consume_queue() -> Result<(), StoreError> {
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
            consume_queue_segment_size: CONSUME_QUEUE_UNIT_SIZE as u64 * 3,
            file_reserved_time: Duration::from_millis(1),
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file = TieredFlatFile::new("TopicA".to_owned(), 0, config, metadata_store, provider.clone());

        for (queue_offset, body, timestamp) in [
            (0, Bytes::from_static(b"abcd"), 10),
            (1, Bytes::from_static(b"efgh"), 11),
            (2, Bytes::from_static(b"ijkl"), 1_000),
        ] {
            let commit_log_offset = flat_file.append_commit_log(body.clone(), timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 1,
                    },
                    timestamp,
                )
                .await?;
        }
        flat_file.commit().await?;

        let first_path = segment_path("TopicA", 0, FileSegmentType::CommitLog, 0);
        flat_file.cleanup_expired(1_001).await?;

        assert_eq!(provider.segment_size(StoreOperation::Read, first_path).await?, 8);
        assert_eq!(
            flat_file.read_message_by_queue_offset(0).await?,
            Some(Bytes::from_static(b"abcd"))
        );

        // Once the open tail itself expires, even an idle queue must empty.
        flat_file.cleanup_expired(2_000).await?;
        assert_eq!(flat_file.consume_queue_min_offset(), 3);
        assert_eq!(flat_file.consume_queue_commit_offset(), 3);
        assert_eq!(flat_file.commit_log_append_offset(), 12);
        assert!(flat_file.read_message_by_queue_offset(2).await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_deletes_commit_log_after_referencing_consume_queue_expires() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = test_config(temp_dir.path().to_path_buf());
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file = TieredFlatFile::new("TopicA".to_owned(), 0, config, metadata_store.clone(), provider.clone());

        for (queue_offset, body, timestamp) in [
            (0, Bytes::from_static(b"abcd"), 10),
            (1, Bytes::from_static(b"efgh"), 11),
            (2, Bytes::from_static(b"ijkl"), 1_000),
        ] {
            let commit_log_offset = flat_file.append_commit_log(body.clone(), timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 1,
                    },
                    timestamp,
                )
                .await?;
        }
        flat_file.commit().await?;

        let first_path = segment_path("TopicA", 0, FileSegmentType::CommitLog, 0);
        flat_file.cleanup_expired(1_001).await?;

        assert_eq!(provider.segment_size(StoreOperation::Read, first_path).await?, 0);
        assert_eq!(flat_file.consume_queue_min_offset(), 2);
        let queue_metadata = metadata_store
            .get_queue("TopicA", 0)
            .await?
            .ok_or_else(|| crate::error::internal_failure(rocketmq_store_api::StoreOperation::Load))?;
        assert_eq!(queue_metadata.min_offset, 2);
        assert_eq!(queue_metadata.max_offset, 3);

        // Once the open tail itself expires, even an idle queue must empty.
        flat_file.cleanup_expired(2_000).await?;
        assert_eq!(flat_file.consume_queue_min_offset(), 3);
        assert_eq!(flat_file.consume_queue_commit_offset(), 3);
        assert_eq!(flat_file.commit_log_append_offset(), 12);
        assert!(flat_file.read_message_by_queue_offset(2).await?.is_none());
        Ok(())
    }
}
