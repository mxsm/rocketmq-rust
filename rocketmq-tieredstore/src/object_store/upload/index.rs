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

//! Backfill one missing Java index by replacing only the affected directory
//! path. Previous CURRENT snapshots keep their original data references.

use super::*;

impl<B: CloudObjectBackend> ChunkUploader<B> {
    /// Advance the index by one immutable batch. Run on the owner task with
    /// no pending writes. Returns false when caught up. No new CL or CQ bytes
    /// are written, and existing indexed batches are reused after a gap.
    ///
    /// # Errors
    /// Rejects incomplete input, a lost writer term or a failed publication.
    pub async fn index_next(&mut self, parent: &RequestContext) -> Result<bool, UploadError> {
        self.check_owner(parent)?;
        if self.pending.is_some() || !self.batch.log.is_empty() {
            return Err(MetadataError::Conflict.into());
        }
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        let mut next = self.publication().successor();
        let offset = next.index_visible_queue_offset.max(next.min_queue_offset);
        if offset >= next.visible_queue_offset {
            return Ok(false);
        }
        let store = self.owner.store().clone();
        let _staged = store
            .uploads(next.queue)
            .try_read_owned()
            .map_err(|_| MetadataError::Conflict)?;
        let mut manifest = store
            .manifest_at(&ctx, self.publication(), offset)
            .await?
            .ok_or(UploadError::Position)?;
        let index = match manifest.index {
            Some(reference) => reference,
            None => {
                // Streaming writes produce one pair of objects per manifest.
                let [chunk] = manifest.chunks.as_slice() else {
                    return Err(UploadError::UnsupportedProfile);
                };
                let mut batch = Batch {
                    first_ms: chunk.first_timestamp_ms,
                    ..Batch::default()
                };
                for (reference, output) in [(chunk.commit_log, &mut batch.log), (chunk.consume_queue, &mut batch.cq)] {
                    let request = ctx.clone().with_checksum(reference.sha256);
                    let key = reference.key(next.queue, next.source_epoch);
                    let bytes = store.backend().get_range(&request, &key, 0..reference.size).await?;
                    reference.verify(&bytes).map_err(MetadataError::Corrupt)?;
                    output.extend_from_slice(&bytes);
                }
                let bytes = build_index(&batch, &next, &self.topic)?;
                let index = ObjectRef::new(
                    ObjectKind::Index,
                    chunk.consume_queue.start,
                    chunk.consume_queue.end,
                    &bytes,
                )?;
                let key = index.key(next.queue, next.source_epoch);
                multipart::put(&mut self.owner, &ctx, &key, index, bytes, self.config.part_size).await?;
                manifest.index = Some(index);
                let replacement = manifest.reference()?;
                let key = replacement.key(next.queue, next.source_epoch);
                let bytes = Bytes::from(manifest.encode()?);
                store
                    .backend()
                    .put_if_absent(&ctx.clone().with_checksum(replacement.sha256), &key, bytes)
                    .await?;
                self.replace_leaf(&ctx, &mut next, replacement).await?;
                index
            }
        };
        next.index_generation = Some(index);
        next.index_visible_queue_offset = index.end;
        self.base = self.owner.publish(&ctx, &next).await?.digest();
        Ok(true)
    }

    async fn replace_leaf(
        &self,
        ctx: &RequestContext,
        next: &mut QueueCheckpointV1,
        mut replacement: ObjectRef,
    ) -> Result<(), UploadError> {
        let store = self.owner.store();
        let root = next.manifests.partition_point(|r| r.end <= replacement.start);
        let mut cursor = *next.manifests.get(root).ok_or(UploadError::Position)?;
        let mut path = Vec::new();
        while matches!(cursor.kind, ObjectKind::ManifestPage(_)) {
            let page = store.page(ctx, next, cursor).await?;
            let i = page.children.partition_point(|r| r.end <= replacement.start);
            cursor = *page.children.get(i).ok_or(UploadError::Position)?;
            path.push((page, i));
        }
        if (cursor.start, cursor.end) != (replacement.start, replacement.end) {
            return Err(UploadError::Position);
        }
        while let Some((mut page, i)) = path.pop() {
            page.children[i] = replacement;
            replacement = write_page(&self.owner, ctx, &page).await?;
        }
        next.manifests[root] = replacement;
        Ok(())
    }
}
