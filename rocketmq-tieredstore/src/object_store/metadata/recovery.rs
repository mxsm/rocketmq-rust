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

//! Reconstruct a disposable local view from the Broker's queue inventory.
//! Any failure discards the partial view. No directory or listing is trusted.

use std::collections::HashMap;

use super::super::{ChunkManifestV1, ObjectKind, ObjectRef};
use super::*;

/// Immutable startup view. Refresh from CURRENT before writing or when
/// ownership changes. The cache has no independent durable watermark.
#[derive(Default)]
pub struct MetadataCache {
    queues: HashMap<QueueId, Publication>,
    manifests: HashMap<(QueueId, Digest), ChunkManifestV1>,
}

impl MetadataCache {
    pub fn get(&self, queue: QueueId) -> Option<&Publication> {
        self.queues.get(&queue)
    }

    /// Only manifests named by the recovered queue checkpoint are inserted.
    pub fn manifest(&self, queue: QueueId, digest: Digest) -> Option<&ChunkManifestV1> {
        self.manifests.get(&(queue, digest))
    }
}

impl<B: CloudObjectBackend> ObjectMetadataStore<B> {
    /// Rebuild directly from CURRENT, its checkpoint, the preceding checkpoint
    /// and referenced objects. The Broker supplies queue identities separately
    /// so an incomplete inventory or stale prefix listing cannot select data.
    ///
    /// # Errors
    /// Returns no cache if a chain is incomplete or corrupt or a request fails.
    pub async fn rebuild(&self, parent: &RequestContext, queues: &[QueueId]) -> Result<MetadataCache, MetadataError> {
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        let mut cache = MetadataCache::default();
        for &queue in queues {
            if cache.queues.contains_key(&queue) {
                continue;
            }
            let Some(publication) = self.load(&ctx, queue).await? else {
                continue;
            };
            let checkpoint = publication.checkpoint();
            // Keep one predecessor for recovery. Its payload can already have
            // expired; only the current snapshot's data objects are required.
            if let Some(previous) = checkpoint.previous {
                let key = CurrentV1 {
                    queue,
                    writer_epoch: checkpoint.writer_epoch,
                    checkpoint: previous,
                    deletion: None,
                }
                .checkpoint_key();
                let bytes = self
                    .immutable(&ctx, &key, previous, QueueCheckpointV1::MAX_BYTES)
                    .await?;
                let predecessor = QueueCheckpointV1::decode(&bytes).map_err(MetadataError::Corrupt)?;
                check_lineage(&predecessor, checkpoint).map_err(|_| MetadataError::Corrupt(FormatError::Conflict))?;
            }
            let mut log_end = None;
            for reference in self.manifest_leaves(&ctx, &publication).await? {
                let manifest = self.verify_manifest(&ctx, checkpoint, &reference).await?;
                if log_end.is_some_and(|end| manifest.chunks.first().is_none_or(|c| c.commit_log.start != end)) {
                    return Err(MetadataError::Corrupt(FormatError::InvalidRange));
                }
                log_end = manifest.chunks.last().map(|chunk| chunk.commit_log.end);
                cache.manifests.insert((queue, reference.sha256), manifest);
            }
            if let Some(index) = checkpoint.index_generation {
                self.verify_payload(&ctx, checkpoint, index).await?;
            }
            cache.queues.insert(queue, publication);
        }
        Ok(cache)
    }

    // Reuse unchanged subtrees. A new directory may group existing roots,
    // but cannot replace a retained leaf with a different logical history.
    pub(super) async fn verify_additions(
        &self,
        ctx: &RequestContext,
        prior: Option<&Publication>,
        next: &QueueCheckpointV1,
    ) -> Result<(), MetadataError> {
        let old = prior
            .map(Publication::checkpoint)
            .filter(|old| old.source_epoch == next.source_epoch);
        let mut stack: Vec<_> = next.manifests.iter().rev().copied().collect();
        let mut end = None;
        while let Some(reference) = stack.pop() {
            let previous = if let Some(old) =
                old.filter(|old| reference.start < old.visible_queue_offset && reference.end > old.min_queue_offset)
            {
                Some(
                    self.entry_at(ctx, old, reference.start.max(old.min_queue_offset), reference.kind)
                        .await?,
                )
            } else {
                None
            };
            let shared = previous == Some(reference);
            if shared {
                if let Some(previous_end) = end {
                    let first = self.leaf_at(ctx, next, reference.start).await?;
                    let head = self.read_leaf(ctx, next, first).await?;
                    if head.chunks.first().is_none_or(|c| c.commit_log.start != previous_end) {
                        return Err(MetadataError::Invalid(FormatError::InvalidRange));
                    }
                }
                end = None;
                continue;
            }
            if matches!(reference.kind, ObjectKind::ManifestPage(_)) {
                let page = self.page(ctx, next, reference).await?;
                stack.extend(page.children.into_iter().rev());
                continue;
            }
            if let Some(old) = old {
                if let Some(prior) = previous {
                    // Attaching an index is allowed only when all previously
                    // published CL, CQ and integrity references are identical.
                    let mut before = self.read_leaf(ctx, old, prior).await?;
                    let after = self.read_leaf(ctx, next, reference).await?;
                    if before.index.is_some() || after.index.is_none() {
                        return Err(MetadataError::Invalid(FormatError::Conflict));
                    }
                    before.index = after.index;
                    if before != after {
                        return Err(MetadataError::Invalid(FormatError::Conflict));
                    }
                }
                if end.is_none() && reference.start > next.min_queue_offset {
                    let previous = self.leaf_at(ctx, old, reference.start - 1).await?;
                    end = self
                        .read_leaf(ctx, old, previous)
                        .await?
                        .chunks
                        .last()
                        .map(|c| c.commit_log.end);
                }
            }
            let manifest = self.verify_manifest(ctx, next, &reference).await?;
            if end.is_some_and(|e| manifest.chunks.first().is_none_or(|c| c.commit_log.start != e)) {
                return Err(MetadataError::Invalid(FormatError::InvalidRange));
            }
            end = manifest.chunks.last().map(|chunk| chunk.commit_log.end);
        }
        if let Some(index) = next.index_generation {
            if old.and_then(|old| old.index_generation) != Some(index) {
                self.verify_payload(ctx, next, index).await?;
            }
        }
        Ok(())
    }

    async fn verify_manifest(
        &self,
        ctx: &RequestContext,
        checkpoint: &QueueCheckpointV1,
        reference: &ObjectRef,
    ) -> Result<ChunkManifestV1, MetadataError> {
        let manifest = self.read_leaf(ctx, checkpoint, *reference).await?;
        if let Some(index) = manifest.index {
            self.verify_payload(ctx, checkpoint, index).await?;
        }
        for chunk in &manifest.chunks {
            self.verify_payload(ctx, checkpoint, chunk.commit_log).await?;
            self.verify_payload(ctx, checkpoint, chunk.consume_queue).await?;
        }
        Ok(manifest)
    }

    async fn verify_payload(
        &self,
        ctx: &RequestContext,
        checkpoint: &QueueCheckpointV1,
        reference: ObjectRef,
    ) -> Result<(), MetadataError> {
        let key = reference.key(checkpoint.queue, checkpoint.source_epoch);
        let head = self.backend.head(ctx, &key).await?;
        if head.size != reference.size || head.checksum.is_some_and(|actual| actual != reference.sha256) {
            return Err(MetadataError::Corrupt(FormatError::DigestMismatch));
        }
        if head.checksum.is_none() {
            let bytes = self
                .backend
                .get_range(&ctx.clone().with_checksum(reference.sha256), &key, 0..head.size)
                .await?;
            reference.verify(&bytes).map_err(MetadataError::Corrupt)?;
        }
        Ok(())
    }
}
