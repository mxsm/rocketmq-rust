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

use super::super::{ChunkManifestV1, ObjectRef};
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
                }
                .checkpoint_key();
                let bytes = self
                    .immutable(&ctx, &key, previous, QueueCheckpointV1::MAX_BYTES)
                    .await?;
                let predecessor = QueueCheckpointV1::decode(&bytes).map_err(MetadataError::Corrupt)?;
                check_lineage(&predecessor, checkpoint).map_err(|_| MetadataError::Corrupt(FormatError::Conflict))?;
            }
            let mut log_end = None;
            for reference in &checkpoint.manifests {
                let manifest = self.verify_manifest(&ctx, checkpoint, reference).await?;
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

    /// Check new manifests and their immediate neighbors. Rechecking the
    /// entire history on every append would make network traffic quadratic.
    pub(super) async fn verify_additions(
        &self,
        ctx: &RequestContext,
        prior: Option<&Publication>,
        next: &QueueCheckpointV1,
    ) -> Result<(), MetadataError> {
        let old = prior
            .map(Publication::checkpoint)
            .filter(|old| old.source_epoch == next.source_epoch);
        let added = |entry: &ObjectRef| {
            old.is_none_or(|old| entry.start < old.min_queue_offset || entry.end > old.visible_queue_offset)
        };
        let mut log_end = None;
        for (i, reference) in next.manifests.iter().enumerate() {
            let touches_addition = added(reference)
                || (i > 0 && added(&next.manifests[i - 1]))
                || next.manifests.get(i + 1).is_some_and(added);
            if !touches_addition {
                log_end = None;
                continue;
            }
            let manifest = self.verify_manifest(ctx, next, reference).await?;
            if log_end.is_some_and(|end| manifest.chunks.first().is_none_or(|c| c.commit_log.start != end)) {
                return Err(MetadataError::Invalid(FormatError::InvalidRange));
            }
            log_end = manifest.chunks.last().map(|chunk| chunk.commit_log.end);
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
        let key = reference.key(checkpoint.queue, checkpoint.source_epoch);
        let bytes = self
            .immutable(ctx, &key, reference.sha256, ChunkManifestV1::MAX_BYTES)
            .await?;
        let manifest = checkpoint
            .resolve_manifest(reference, &bytes)
            .map_err(MetadataError::Corrupt)?;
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
        Ok(())
    }
}
