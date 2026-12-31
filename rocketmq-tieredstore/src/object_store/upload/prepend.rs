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

//! An immutable historical prefix uses the same owner and publication point
//! as live chunks. The checkpoint minimum is the durable reverse cursor.

use super::*;
use crate::dispatcher::local_source::LocalMessage;

impl<B: CloudObjectBackend> ChunkUploader<B> {
    /// Attach a contiguous set of older records without modifying any current
    /// offsets. The caller pins the source until this publication is confirmed.
    pub(crate) async fn prepend(&mut self, ctx: &RequestContext, messages: &[LocalMessage]) -> Result<(), UploadError> {
        self.check_owner(ctx)?;
        if self.publication().deletion().is_some() {
            return Err(MetadataError::Conflict.into());
        }
        let _staged = self
            .owner
            .store()
            .uploads(self.publication().checkpoint().queue)
            .try_read_owned()
            .map_err(|_| MetadataError::Conflict)?;
        let mut next = self.publication().successor();
        let end = next.min_queue_offset;
        let start = end.checked_sub(messages.len() as u64).ok_or(UploadError::Position)?;
        if messages.is_empty() || self.pending.is_some() || !self.batch.log.is_empty() {
            return Err(UploadError::Position);
        }
        let log_end = if end == next.visible_queue_offset {
            self.log_start
        } else {
            self.owner
                .store()
                .manifest_at(ctx, self.publication(), end)
                .await?
                .and_then(|m| m.chunks.first().map(|c| c.commit_log.start))
                .ok_or(UploadError::Position)?
        };
        let total = messages
            .iter()
            .try_fold(0_u64, |total, m| total.checked_add(m.bytes.len() as u64))
            .ok_or(UploadError::Position)?;
        let log_start = log_end.checked_sub(total).ok_or(UploadError::Position)?;
        let mut batch = Batch::default();
        let mut physical = 0;
        for (i, message) in messages.iter().enumerate() {
            let m = JavaV1Codec.decode_commit_log(&message.bytes)?;
            let meta = m.meta;
            let offset = i64::try_from(log_start + batch.log.len() as u64).map_err(|_| UploadError::Position)?;
            if meta.queue_offset < 0
                || meta.queue_offset as u64 != start + i as u64
                || meta.queue_id as u32 != next.queue.queue_id
                || m.topic != self.topic
                || meta.queue_offset != message.unit.queue_offset
                || meta.store_size != message.unit.size
                || meta.commit_log_offset != message.unit.commit_log_offset
                || meta.commit_log_offset < physical
            {
                return Err(UploadError::Position);
            }
            physical = meta
                .commit_log_offset
                .checked_add(i64::from(meta.store_size))
                .ok_or(UploadError::Position)?;
            batch.last_ms = batch
                .last_ms
                .max(u64::try_from(meta.store_timestamp).map_err(|_| UploadError::Position)?);
            if i == 0 {
                batch.first_ms = batch.last_ms;
            }
            m.append_to(&mut batch.log, offset)?;
            batch
                .cq
                .extend_from_slice(&JavaV1Codec.encode_consume_queue(&ConsumeQueueUnit {
                    commit_log_offset: offset,
                    size: meta.store_size,
                    tags_code: message.unit.tags_code,
                })?);
        }
        let log = ObjectRef::new(ObjectKind::CommitLog, log_start, log_end, &batch.log)?;
        let cq = ObjectRef::new(ObjectKind::ConsumeQueue, start, end, &batch.cq)?;
        let mut manifest = ChunkManifestV1 {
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
            index: None,
        };
        let index = if self.config.index_enabled {
            Some(build_index(&batch, &next, &self.topic)?)
        } else {
            None
        };
        let mut writes = vec![(log, Bytes::from(batch.log)), (cq, Bytes::from(batch.cq))];
        if let Some(bytes) = index {
            let reference = ObjectRef::new(ObjectKind::Index, start, end, &bytes)?;
            manifest.index = Some(reference);
            writes.push((reference, bytes));
            if next.index_visible_queue_offset == 0 {
                next.index_generation = Some(reference);
                next.index_visible_queue_offset = end;
            }
        } else {
            // The watermark covers all offsets from the minimum. Without an
            // index below it, start again when the message index is enabled.
            next.index_generation = None;
            next.index_visible_queue_offset = 0;
        }
        let reference = manifest.reference()?;
        writes.push((reference, Bytes::from(manifest.encode()?)));
        for (object, bytes) in writes {
            let key = object.key(next.queue, next.source_epoch);
            multipart::put(&mut self.owner, ctx, &key, object, bytes, self.config.part_size).await?;
        }
        next.min_queue_offset = start;
        next.manifests.insert(0, reference);
        while next.manifests.len() >= ManifestPageV1::WIDTH {
            let head = &next.manifests[..ManifestPageV1::WIDTH];
            if !head.iter().all(|r| r.kind == head[0].kind) {
                break;
            }
            let level = match head[0].kind {
                ObjectKind::Manifest => 1,
                ObjectKind::ManifestPage(n) => n + 1,
                _ => return Err(UploadError::Position),
            };
            let page = ManifestPageV1 {
                queue: next.queue,
                source_epoch: next.source_epoch,
                level,
                children: head.to_vec(),
            };
            let entry = write_page(&self.owner, ctx, &page).await?;
            next.manifests.splice(..ManifestPageV1::WIDTH, [entry]);
        }
        self.base = self.owner.publish(ctx, &next).await?.digest();
        Ok(())
    }
}
