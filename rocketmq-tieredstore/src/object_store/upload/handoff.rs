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

//! Import and hand over one frozen Java queue. The Broker controller owns
//! the term and the handoff receipt. This code never nominates a master.
//! The default Apache Java Broker has no remote publication protocol and
//! can be a source of frozen POSIX files or a reader only.

mod import;
mod segments;
#[cfg(test)]
mod tests;

use super::*;
use crate::object_store::backend::CloudObjectBackend;
use crate::object_store::fencing::WriterId;
use crate::object_store::metadata::{ObjectMetadataStore, TieredRemoteMetadataStore};
use crate::object_store::policy::TieredDataScopePolicy;
use crate::object_store::reader::{ObjectReader, ReadCacheLimits, ReadError};
use crate::object_store::{CurrentV1, Profile, QueueId};
use serde::{Deserialize, Serialize};

pub use import::FrozenQueue;
pub use segments::JavaSegment;

#[derive(Debug)]
pub enum HandoffError {
    /// The target has no checkpoint and conditional publication support.
    ReadOnly,
    /// No bytes are read or staged for excluded or archive-only topics.
    Restricted,
    /// Missing, overlapping or unaligned segment ranges, or mismatched frames.
    Inventory,
    /// Source digest or remote shadow data differs from the frozen export.
    Mismatch,
    /// The new term, last CQ, CL or index position did not match the receipt.
    Position,
    Cancelled,
    Timeout,
    Io(std::io::Error),
    Upload(UploadError),
    Read(ReadError),
    Metadata(MetadataError),
}

impl fmt::Display for HandoffError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => e.fmt(f),
            Self::Upload(e) => e.fmt(f),
            Self::Read(e) => e.fmt(f),
            Self::Metadata(e) => e.fmt(f),
            other => write!(f, "tiered queue handoff rejected ({other:?})"),
        }
    }
}

impl std::error::Error for HandoffError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Upload(e) => Some(e),
            Self::Read(e) => Some(e),
            Self::Metadata(e) => Some(e),
            _ => None,
        }
    }
}

impl From<MetadataError> for HandoffError {
    fn from(e: MetadataError) -> Self {
        Self::Metadata(e)
    }
}
impl From<CloudStoreError> for HandoffError {
    fn from(e: CloudStoreError) -> Self {
        Self::Metadata(e.into())
    }
}
impl From<ReadError> for HandoffError {
    fn from(e: ReadError) -> Self {
        Self::Read(e)
    }
}
impl From<std::io::Error> for HandoffError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
impl From<UploadError> for HandoffError {
    fn from(e: UploadError) -> Self {
        Self::Upload(e)
    }
}
impl From<RecordCodecError> for HandoffError {
    fn from(e: RecordCodecError) -> Self {
        Self::Upload(e.into())
    }
}
impl From<FormatError> for HandoffError {
    fn from(e: FormatError) -> Self {
        Self::Metadata(MetadataError::Invalid(e))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BrokerProtocol {
    Rust,
    /// Stock Java lacks CURRENT, checkpoint verification and writer fencing.
    JavaReadOnly,
    /// Only for an adapter implementing all three operations with CAS.
    JavaCheckpointV1,
}

/// Carry this receipt across processes via the trusted controller. All
/// positions are exclusive. The digest binds the complete immutable manifest
/// tree, queue identity, source generation and writer being retired.
#[derive(Debug, Clone, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HandoffBarrier {
    pub topic: String,
    pub current: CurrentV1,
    pub next_queue_offset: u64,
    pub next_tiered_log_offset: u64,
    pub index_queue_offset: u64,
}

impl HandoffBarrier {
    fn new(topic: String, current: &Publication, next_log: u64) -> Result<Self, HandoffError> {
        let cp = current.checkpoint();
        let mut pointer = CurrentV1::for_checkpoint(cp)?;
        // Preserve unknown fields in newer persisted checkpoint encodings.
        pointer.checkpoint = current.digest();
        Ok(Self {
            topic,
            current: pointer,
            next_queue_offset: cp.visible_queue_offset,
            next_tiered_log_offset: next_log,
            index_queue_offset: cp.index_visible_queue_offset,
        })
    }

    /// Flush through the last append, publish a distinct barrier checkpoint
    /// and destroy the old writer before returning a transferable receipt.
    ///
    /// # Errors
    /// Returns no receipt on failed drain or failed conditional publication.
    pub async fn release<B: CloudObjectBackend>(
        ctx: &RequestContext,
        mut uploader: ChunkUploader<B>,
    ) -> Result<Self, HandoffError> {
        if uploader.publication().deletion().is_some() {
            return Err(MetadataError::Conflict.into());
        }
        uploader.flush(ctx).await?;
        let next = uploader.publication().successor();
        let publication = uploader.owner.publish(ctx, &next).await?;
        let receipt = Self::new(uploader.topic, publication, uploader.log_start);
        uploader.owner.fence();
        receipt
    }

    /// Recover the receipt after an interrupted or failed verification. Only
    /// one exact, empty ownership claim may follow the old barrier. A completed
    /// acknowledgement, changed history or concurrent maintenance invalidates
    /// this recovery path. The result does not grant write access.
    ///
    /// # Errors
    /// A stale receipt, unavailable predecessor or incompatible successor is
    /// rejected. Recheck the repaired payload through [`Self::accept`] with
    /// another higher controller term.
    pub async fn recover_claim<B: CloudObjectBackend>(
        &self,
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
    ) -> Result<Self, HandoffError> {
        let latest = store
            .load(ctx, self.current.queue)
            .await?
            .ok_or(MetadataError::MissingObject)?;
        let cp = latest.checkpoint();
        if latest.deletion().is_some()
            || cp.previous != Some(self.current.checkpoint)
            || cp.writer_epoch <= self.current.writer_epoch
        {
            return Err(MetadataError::Conflict.into());
        }
        let key = self.current.checkpoint_key();
        let backend = store.backend();
        let size = backend.head(ctx, &key).await?.size;
        if size > QueueCheckpointV1::MAX_BYTES as u64 {
            return Err(HandoffError::Mismatch);
        }
        let bytes = backend
            .get_range(&ctx.clone().with_checksum(self.current.checkpoint), &key, 0..size)
            .await?;
        let mut expected = self.current.resolve(self.current.queue, &bytes)?;
        expected.previous = Some(self.current.checkpoint);
        expected.writer_id = cp.writer_id;
        expected.writer_epoch = cp.writer_epoch;
        if &expected != cp
            || self.next_queue_offset != cp.visible_queue_offset
            || self.index_queue_offset != cp.index_visible_queue_offset
        {
            return Err(HandoffError::Mismatch);
        }
        Self::new(self.topic.clone(), &latest, self.next_tiered_log_offset)
    }

    /// The controller grants a strictly higher epoch. Claim using *exactly*
    /// the receipt's predecessor, with a private writer ID which cannot be
    /// reused by a failed claimant. Only return it in an active session after
    /// remote verification and a second, empty checkpoint.
    ///
    /// # Errors
    /// A legacy target, stale receipt, lost CAS, inaccessible data or invalid
    /// position leaves the target without a writable session.
    pub async fn accept<B: CloudObjectBackend>(
        &self,
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
        protocol: BrokerProtocol,
        policy: &TieredDataScopePolicy,
    ) -> Result<WriterSession<B>, HandoffError> {
        if protocol == BrokerProtocol::JavaReadOnly {
            return Err(HandoffError::ReadOnly);
        }
        if ctx.writer_epoch <= self.current.writer_epoch {
            return Err(MetadataError::Fenced.into());
        }
        let prior = store
            .load(ctx, self.current.queue)
            .await?
            .ok_or(MetadataError::MissingObject)?;
        let cp = prior.checkpoint();
        if prior.deletion().is_some()
            || prior.digest() != self.current.checkpoint
            || cp.writer_epoch != self.current.writer_epoch
        {
            return Err(MetadataError::Conflict.into());
        }
        let descriptor = policy.descriptor();
        if !policy.decide(&self.topic).allows_read()
            || cp.profile.storage_format != StorageFormat::JavaV1
            || cp.profile.data_scope != descriptor.data_scope
            || cp.policy_epoch != descriptor.policy_epoch
            || cp.policy_sha256 != descriptor.policy_sha256
        {
            return Err(HandoffError::Restricted);
        }
        let writer = WriterId::fresh();
        let mut claim = prior.successor();
        claim.writer_id = writer.digest();
        claim.writer_epoch = ctx.writer_epoch;
        let claimed = store.publish(ctx, Some(&prior), &claim).await?;
        self.verify_tail(store, ctx, policy, &claimed).await?;
        let next = claimed.successor();
        let approved = store.publish(ctx, Some(&claimed), &next).await?;
        let owner = WriterSession::acquire(store, ctx, writer, &next).await?;
        if owner.publication().digest() != approved.digest() {
            return Err(MetadataError::Conflict.into());
        }
        Ok(owner)
    }

    async fn verify_tail<B: CloudObjectBackend>(
        &self,
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
        policy: &TieredDataScopePolicy,
        claimed: &Publication,
    ) -> Result<(), HandoffError> {
        let reader = ObjectReader::new(store.clone(), policy.clone(), ReadCacheLimits::default());
        let view = reader
            .open(ctx, self.current.queue, &self.topic)
            .await?
            .ok_or(MetadataError::MissingObject)?;
        let cp = claimed.checkpoint();
        if view.publication().digest() != claimed.digest()
            || cp.visible_queue_offset != self.next_queue_offset
            || cp.index_visible_queue_offset != self.index_queue_offset
        {
            return Err(HandoffError::Position);
        }
        if cp.visible_queue_offset == cp.min_queue_offset {
            if cp.source_commit_log_offset != self.next_tiered_log_offset || cp.index_generation.is_some() {
                return Err(HandoffError::Position);
            }
            return Ok(());
        }
        let last = cp.visible_queue_offset - 1;
        let batch = reader.read(ctx, &view, last, 1).await?;
        let tail = batch.first().ok_or(HandoffError::Position)?;
        let frame = JavaV1Codec.decode_commit_log(&tail.bytes)?;
        if frame.meta.queue_offset as u64 != last
            || frame.meta.commit_log_offset as u64 + tail.bytes.len() as u64 != self.next_tiered_log_offset
        {
            return Err(HandoffError::Position);
        }
        if let Some(index) = cp.index_generation {
            if index.end <= cp.min_queue_offset || index.size > ReadCacheLimits::default().max_request_bytes as u64 {
                return Err(HandoffError::Position);
            }
            let leaf = store
                .manifest_at(ctx, claimed, index.end - 1)
                .await?
                .ok_or(HandoffError::Position)?;
            if leaf.index != Some(index) {
                return Err(HandoffError::Position);
            }
            let key = index.key(cp.queue, cp.source_epoch);
            let raw = store
                .backend()
                .get_range(&ctx.clone().with_checksum(index.sha256), &key, 0..index.size)
                .await?;
            index.verify(&raw).map_err(|_| HandoffError::Mismatch)?;
            let id = i32::try_from(cp.queue.topic_id).map_err(|_| HandoffError::Position)?;
            JavaIndex::decode_compact(&raw, INDEX_SLOTS, BTreeMap::from([(self.topic.clone(), id)]))?;
        }
        Ok(())
    }
}
