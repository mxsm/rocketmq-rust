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

//! Stream a frozen export into unreachable, content-addressed objects. Compare
//! the original CL and CQ bytes against fresh provider reads before publishing
//! any queue metadata. A failed comparison cannot switch a reader.

use super::segments::SegmentStream;
use super::*;
use crate::file::FileSegmentType;
use crate::object_store::backfill::CoverageTarget;
use std::path::Path;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenQueue {
    pub cluster: String,
    pub broker: String,
    pub topic: String,
    pub topic_id: u64,
    pub queue_id: i32,
    pub source_epoch: u64,
    /// Exclusive local Broker WAL watermark from the export. Java physical
    /// offsets in the copied frames already refer to tiered bytes and must
    /// never be reused as WAL cleanup positions.
    pub source_commit_log_offset: u64,
    pub commit_log: Vec<JavaSegment>,
    pub consume_queue: Vec<JavaSegment>,
}

impl FrozenQueue {
    /// Use an immutable Java POSIX export and its trusted segment metadata.
    /// The importer owns its own controller term. A successful conditional
    /// create selects the verified snapshot and supplies a transfer receipt.
    ///
    /// # Errors
    /// Rejects excluded topics, invalid positions or hashes, foreign frames,
    /// interrupted uploads and any queue that already has a CURRENT object.
    pub async fn import<B: CloudObjectBackend>(
        &self,
        root: &Path,
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
        policy: &TieredDataScopePolicy,
    ) -> Result<HandoffBarrier, HandoffError> {
        tokio::select! {
            biased;
            _=ctx.cancellation.cancelled()=>Err(HandoffError::Cancelled),
            _=tokio::time::sleep_until(ctx.deadline)=>Err(HandoffError::Timeout),
            result=self.import_frozen(root,store,ctx,policy)=>result,
        }
    }

    async fn import_frozen<B: CloudObjectBackend>(
        &self,
        root: &Path,
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
        policy: &TieredDataScopePolicy,
    ) -> Result<HandoffBarrier, HandoffError> {
        if !policy.decide(&self.topic).allows_read() {
            return Err(HandoffError::Restricted);
        }
        let queue = QueueId::new(&self.cluster, &self.broker, self.topic_id, self.queue_id)?;
        if self.source_epoch == 0
            || ctx.writer_epoch == 0
            || self.source_commit_log_offset > i64::MAX as u64
            || i32::try_from(self.topic_id).is_err()
        {
            return Err(HandoffError::Inventory);
        }
        if store.load(ctx, queue).await?.is_some() {
            return Err(MetadataError::Conflict.into());
        }
        let root = tokio::fs::canonicalize(root).await?;
        let mut log = SegmentStream::new(self, &root, FileSegmentType::CommitLog)?;
        let mut cq = SegmentStream::new(self, &root, FileSegmentType::ConsumeQueue)?;
        log.preflight().await?;
        cq.preflight().await?;
        let unit = CONSUME_QUEUE_UNIT_SIZE as u64;
        let first = cq.cursor / unit;
        let end = cq.end / unit;
        let descriptor = policy.descriptor();
        let mut next = QueueCheckpointV1 {
            queue,
            profile: Profile {
                data_scope: descriptor.data_scope,
                ..Profile::default()
            },
            policy_epoch: descriptor.policy_epoch,
            policy_sha256: descriptor.policy_sha256,
            writer_id: WriterId::fresh().digest(),
            writer_epoch: ctx.writer_epoch,
            source_epoch: self.source_epoch,
            previous: None,
            min_queue_offset: first,
            visible_queue_offset: first,
            source_commit_log_offset: self.source_commit_log_offset,
            manifests: Vec::new(),
            index_generation: None,
            index_visible_queue_offset: 0,
            created_at_ms: 0,
            coverage: Some(CoverageTarget {
                requested: first,
                barrier: end,
                can_complete: true,
                retention_floor: None,
            }),
        };
        let mut batch = Batch::default();
        let mut raw = [0u8; CONSUME_QUEUE_UNIT_SIZE];
        let limit = ChunkConfig::default().target_size;
        let mut base = log.cursor;
        while cq.cursor < cq.end {
            let offset = cq.cursor / unit;
            cq.read(&mut raw).await?;
            let entry = JavaV1Codec.decode_consume_queue(&raw)?;
            let len = entry.size as usize;
            if entry.commit_log_offset as u64 != log.cursor || len > ReadCacheLimits::default().max_request_bytes {
                return Err(HandoffError::Inventory);
            }
            if !batch.log.is_empty() && batch.log.len() + len > limit {
                self.stage(store.backend(), ctx, &mut next, base, std::mem::take(&mut batch))
                    .await?;
                base = log.cursor;
            }
            let start = batch.log.len();
            batch.log.resize(start + len, 0);
            let frame = &mut batch.log[start..];
            log.read(frame).await?;
            let record = JavaV1Codec.validate_reference(&entry, frame)?;
            if record.topic != self.topic
                || record.meta.queue_id != self.queue_id
                || record.meta.queue_offset as u64 != offset
            {
                return Err(HandoffError::Inventory);
            }
            // Retention uses the greatest timestamp, even across a clock rollback.
            batch.last_ms = batch
                .last_ms
                .max(u64::try_from(record.meta.store_timestamp).map_err(|_| HandoffError::Inventory)?);
            if start == 0 {
                batch.first_ms = batch.last_ms;
            }
            batch.cq.extend_from_slice(&raw);
        }
        if log.cursor != log.end {
            return Err(HandoffError::Inventory);
        }
        self.stage(store.backend(), ctx, &mut next, base, batch).await?;
        if next.visible_queue_offset != end || next.index_visible_queue_offset != end {
            return Err(HandoffError::Position);
        }
        if !policy.decide(&self.topic).allows_read() {
            return Err(HandoffError::Restricted);
        }
        let current = store.publish(ctx, None, &next).await?;
        HandoffBarrier::new(self.topic.clone(), &current, log.end)
    }

    async fn stage<B: CloudObjectBackend>(
        &self,
        backend: &B,
        ctx: &RequestContext,
        next: &mut QueueCheckpointV1,
        base: u64,
        batch: Batch,
    ) -> Result<(), HandoffError> {
        let start = next.visible_queue_offset;
        let end = start + (batch.cq.len() / CONSUME_QUEUE_UNIT_SIZE) as u64;
        let log = ObjectRef::new(ObjectKind::CommitLog, base, base + batch.log.len() as u64, &batch.log)?;
        let cq = ObjectRef::new(ObjectKind::ConsumeQueue, start, end, &batch.cq)?;
        let bytes = build_index(&batch, next, &self.topic)?;
        let index = ObjectRef::new(ObjectKind::Index, start, end, &bytes)?;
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
            index: Some(index),
        };
        let leaf = manifest.reference()?;
        for (object, original) in [
            (log, Bytes::from(batch.log)),
            (cq, Bytes::from(batch.cq)),
            (index, bytes),
            (leaf, Bytes::from(manifest.encode()?)),
        ] {
            let key = object.key(next.queue, next.source_epoch);
            let checked = ctx.clone().with_checksum(object.sha256);
            backend.put_if_absent(&checked, &key, original.clone()).await?;
            let shadow = backend.get_range(&checked, &key, 0..object.size).await?;
            if shadow != original || object.verify(&shadow).is_err() {
                return Err(HandoffError::Mismatch);
            }
        }
        next.manifests.push(leaf);
        next.visible_queue_offset = end;
        next.index_generation = Some(index);
        next.index_visible_queue_offset = end;
        next.created_at_ms = next.created_at_ms.max(batch.last_ms);
        compact_with_backend(backend, ctx, next).await?;
        Ok(())
    }
}
