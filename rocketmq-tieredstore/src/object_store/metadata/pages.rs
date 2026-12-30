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

//! Lookup descends one path. Recovery and retention walk reachable child
//! pointers only, with strictly decreasing page heights.

use super::super::format::ManifestPageV1;
use super::super::{ChunkManifestV1, ObjectKind, ObjectRef};
use super::*;

impl<B: CloudObjectBackend> ObjectMetadataStore<B> {
    pub(in crate::object_store) async fn page(
        &self,
        ctx: &RequestContext,
        checkpoint: &QueueCheckpointV1,
        reference: ObjectRef,
    ) -> Result<ManifestPageV1, MetadataError> {
        let key = reference.key(checkpoint.queue, checkpoint.source_epoch);
        let bytes = self
            .immutable(ctx, &key, reference.sha256, ManifestPageV1::MAX_BYTES)
            .await?;
        let page = ManifestPageV1::decode(&bytes).map_err(MetadataError::Corrupt)?;
        if reference.kind != ObjectKind::ManifestPage(page.level)
            || reference.size != bytes.len() as u64
            || page.queue != checkpoint.queue
            || page.source_epoch != checkpoint.source_epoch
            || page.children.first().is_none_or(|first| first.start != reference.start)
            || page.children.last().is_none_or(|last| last.end != reference.end)
        {
            return Err(MetadataError::Corrupt(FormatError::WrongObject));
        }
        Ok(page)
    }

    pub(super) async fn leaf_at(
        &self,
        ctx: &RequestContext,
        checkpoint: &QueueCheckpointV1,
        offset: u64,
    ) -> Result<ObjectRef, MetadataError> {
        self.entry_at(ctx, checkpoint, offset, ObjectKind::Manifest).await
    }

    pub(super) async fn entry_at(
        &self,
        ctx: &RequestContext,
        checkpoint: &QueueCheckpointV1,
        offset: u64,
        kind: ObjectKind,
    ) -> Result<ObjectRef, MetadataError> {
        fn containing(refs: &[ObjectRef], offset: u64) -> Result<ObjectRef, MetadataError> {
            let i = refs.partition_point(|r| r.end <= offset);
            refs.get(i)
                .filter(|r| r.start <= offset)
                .copied()
                .ok_or(MetadataError::Corrupt(FormatError::InvalidRange))
        }
        let mut entry = containing(&checkpoint.manifests, offset)?;
        while let ObjectKind::ManifestPage(current) = entry.kind {
            if matches!(kind, ObjectKind::ManifestPage(level) if current <= level) {
                break;
            }
            entry = containing(&self.page(ctx, checkpoint, entry).await?.children, offset)?;
        }
        Ok(entry)
    }

    pub(in crate::object_store) async fn read_leaf(
        &self,
        ctx: &RequestContext,
        checkpoint: &QueueCheckpointV1,
        reference: ObjectRef,
    ) -> Result<ChunkManifestV1, MetadataError> {
        let key = reference.key(checkpoint.queue, checkpoint.source_epoch);
        let bytes = self
            .immutable(ctx, &key, reference.sha256, ChunkManifestV1::MAX_BYTES)
            .await?;
        checkpoint
            .decode_leaf(&reference, &bytes)
            .map_err(MetadataError::Corrupt)
    }

    /// Read one verified manifest without probing data objects.
    ///
    /// # Errors
    /// Reports broken page chains, corrupt objects or transport failures.
    pub async fn manifest_at(
        &self,
        parent: &RequestContext,
        publication: &Publication,
        offset: u64,
    ) -> Result<Option<ChunkManifestV1>, MetadataError> {
        let checkpoint = publication.checkpoint();
        if !(checkpoint.min_queue_offset..checkpoint.visible_queue_offset).contains(&offset) {
            return Ok(None);
        }
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        let reference = self.leaf_at(&ctx, checkpoint, offset).await?;
        self.read_leaf(&ctx, checkpoint, reference).await.map(Some)
    }

    /// Directory pages and leaves reachable from a snapshot, in pre-order.
    ///
    /// # Errors
    /// Reports corrupt pages, missing objects or provider failures.
    pub async fn manifest_tree(
        &self,
        parent: &RequestContext,
        publication: &Publication,
    ) -> Result<Vec<ObjectRef>, MetadataError> {
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        let checkpoint = publication.checkpoint();
        let mut stack: Vec<_> = checkpoint.manifests.iter().rev().copied().collect();
        let mut result = Vec::new();
        while let Some(entry) = stack.pop() {
            if matches!(entry.kind, ObjectKind::ManifestPage(_)) {
                let page = self.page(&ctx, checkpoint, entry).await?;
                stack.extend(page.children.into_iter().rev());
            }
            result.push(entry);
        }
        Ok(result)
    }

    /// Return the data manifest references in queue order.
    ///
    /// # Errors
    /// Reports failures loading the reachable directory pages.
    pub async fn manifest_leaves(
        &self,
        ctx: &RequestContext,
        publication: &Publication,
    ) -> Result<Vec<ObjectRef>, MetadataError> {
        let mut refs = self.manifest_tree(ctx, publication).await?;
        refs.retain(|entry| entry.kind == ObjectKind::Manifest);
        Ok(refs)
    }

    /// Read all reachable data manifests in queue order.
    ///
    /// # Errors
    /// Reports missing or corrupt manifests and provider errors.
    pub async fn manifests(
        &self,
        parent: &RequestContext,
        publication: &Publication,
    ) -> Result<Vec<ChunkManifestV1>, MetadataError> {
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        let mut manifests = Vec::new();
        for reference in self.manifest_leaves(&ctx, publication).await? {
            manifests.push(self.read_leaf(&ctx, publication.checkpoint(), reference).await?);
        }
        Ok(manifests)
    }
}
