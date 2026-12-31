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

//! The only mutable object for a queue is CURRENT. Neither a local cache nor
//! the existence of a checkpoint is evidence that it was published.

mod pages;
mod recovery;
#[cfg(test)]
mod tests;

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};

use super::backend::{CloudObjectBackend, CloudStoreError, CloudStoreErrorKind as Kind, ObjectVersion, RequestContext};
use super::format::DeletionV1;
use super::{check_publication_support, CurrentV1, Digest, FormatError, QueueCheckpointV1, QueueId};
pub use recovery::MetadataCache;

#[derive(Debug, Clone, Eq, PartialEq)]
pub enum MetadataError {
    /// The caller's proposed checkpoint violates the queue contract.
    Invalid(FormatError),
    /// A published or content-addressed object failed verification.
    Corrupt(FormatError),
    /// CURRENT or its chain named an absent object.
    MissingObject,
    /// Another update won the same precondition. Refresh before recomputing.
    Conflict,
    /// A different writer owns this queue or source generation.
    Fenced,
    /// Provider errors retain their kind, including timeout and cancellation.
    Backend(Box<CloudStoreError>),
}

impl fmt::Display for MetadataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(reason) => write!(f, "invalid proposed checkpoint ({reason})"),
            Self::Corrupt(reason) => write!(f, "corrupt remote metadata ({reason})"),
            Self::MissingObject => f.write_str("published object missing"),
            Self::Conflict => f.write_str("queue publication conflict"),
            Self::Fenced => f.write_str("queue owner fenced"),
            Self::Backend(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for MetadataError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Invalid(error) | Self::Corrupt(error) => Some(error),
            Self::Backend(error) => Some(error.as_ref()),
            Self::MissingObject | Self::Conflict | Self::Fenced => None,
        }
    }
}

impl From<CloudStoreError> for MetadataError {
    fn from(error: CloudStoreError) -> Self {
        match error.kind {
            Kind::NotFound => Self::MissingObject,
            Kind::ChecksumMismatch => Self::Corrupt(FormatError::DigestMismatch),
            Kind::Corruption => Self::Corrupt(FormatError::InvalidEncoding),
            Kind::Conflict | Kind::PreconditionFailed => Self::Conflict,
            Kind::Fenced => Self::Fenced,
            Kind::Authentication
            | Kind::PermissionDenied
            | Kind::Throttled
            | Kind::Timeout
            | Kind::Cancelled
            | Kind::Network
            | Kind::ServiceUnavailable
            | Kind::InvalidRequest
            | Kind::InvalidRange
            | Kind::QuotaExceeded
            | Kind::Unsupported => Self::Backend(Box::new(error)),
        }
    }
}

/// A verified snapshot bound to its opaque CURRENT precondition. Callers
/// cannot change the checkpoint while keeping another snapshot's token.
#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Publication {
    checkpoint: Arc<QueueCheckpointV1>,
    digest: Digest,
    version: ObjectVersion,
    deletion: Option<DeletionV1>,
}

impl Publication {
    pub fn checkpoint(&self) -> &QueueCheckpointV1 {
        &self.checkpoint
    }

    pub fn deletion(&self) -> Option<DeletionV1> {
        self.deletion
    }

    pub fn digest(&self) -> Digest {
        self.digest
    }

    /// Start a new proposal from the exact persisted bytes, even if the
    /// checkpoint contains forward-compatible fields unknown to this reader.
    pub fn successor(&self) -> QueueCheckpointV1 {
        let mut next = self.checkpoint.as_ref().clone();
        next.previous = Some(self.digest);
        next
    }
}

/// Conditional, per-queue metadata operations. Use a fresh request context
/// to reload CURRENT after a write whose deadline expired before reconciliation.
#[trait_variant::make(Send)]
pub trait TieredRemoteMetadataStore: Sync {
    /// Returns None only if the queue has no CURRENT.
    ///
    /// # Errors
    /// Reports provider failures, a concurrent pointer change or damaged metadata.
    async fn load(&self, ctx: &RequestContext, queue: QueueId) -> Result<Option<Publication>, MetadataError>;

    /// Use None to create a queue or a prior publication to replace CURRENT.
    ///
    /// # Errors
    /// Fails on broken lineage, invalid data, ownership loss, a competing
    /// publication or an unconfirmed provider operation.
    async fn publish(
        &self,
        ctx: &RequestContext,
        prior: Option<&Publication>,
        next: &QueueCheckpointV1,
    ) -> Result<Publication, MetadataError>;
}

#[derive(Clone)]
pub struct ObjectMetadataStore<B> {
    backend: B,
    // Fixed shards bound memory even when a large number of queues comes and goes.
    leases: Arc<[Arc<RwLock<()>>; 64]>,
    uploads: Arc<[Arc<RwLock<()>>; 64]>,
}

impl<B: CloudObjectBackend> ObjectMetadataStore<B> {
    /// # Errors
    /// Both atomic creation and conditional replacement are mandatory.
    pub fn new(backend: B) -> Result<Self, MetadataError> {
        let caps = backend.capabilities();
        check_publication_support(caps.put_if_absent, caps.compare_and_swap).map_err(MetadataError::Invalid)?;
        Ok(Self {
            backend,
            leases: Arc::new(std::array::from_fn(|_| Arc::new(RwLock::new(())))),
            uploads: Arc::new(std::array::from_fn(|_| Arc::new(RwLock::new(())))),
        })
    }

    pub(super) fn uploads(&self, queue: QueueId) -> Arc<RwLock<()>> {
        let shard = queue.topic_id.wrapping_mul(31).wrapping_add(u64::from(queue.queue_id)) % 64;
        self.uploads[shard as usize].clone()
    }

    pub(super) fn lease(&self, queue: QueueId) -> Arc<RwLock<()>> {
        let shard = queue.topic_id.wrapping_mul(31).wrapping_add(u64::from(queue.queue_id)) % 64;
        self.leases[shard as usize].clone()
    }

    /// Enter before loading CURRENT and hold through the final data read.
    /// All local readers and deletion workers must use clones of one store.
    pub async fn acquire_reader(&self, queue: QueueId) -> OwnedRwLockReadGuard<()> {
        self.lease(queue).read_owned().await
    }

    pub fn backend(&self) -> &B {
        &self.backend
    }

    // HEAD may omit a digest. Hash the bytes independently and never use an
    // ETag as a checksum. Bound the GET even if an object has a malicious size.
    pub(super) async fn immutable(
        &self,
        ctx: &RequestContext,
        key: &str,
        digest: Digest,
        limit: usize,
    ) -> Result<Bytes, MetadataError> {
        let head = self.backend.head(ctx, key).await?;
        if head.size > limit as u64 {
            return Err(MetadataError::Corrupt(FormatError::TooLarge));
        }
        if head.checksum.is_some_and(|actual| actual != digest) {
            return Err(MetadataError::Corrupt(FormatError::DigestMismatch));
        }
        let bytes = self
            .backend
            .get_range(&ctx.clone().with_checksum(digest), key, 0..head.size)
            .await?;
        if bytes.len() as u64 != head.size || Digest::of(&bytes) != digest {
            return Err(MetadataError::Corrupt(FormatError::DigestMismatch));
        }
        Ok(bytes)
    }

    async fn create_checkpoint(
        &self,
        ctx: &RequestContext,
        pointer: CurrentV1,
        bytes: Bytes,
    ) -> Result<(), MetadataError> {
        let key = pointer.checkpoint_key();
        let put = ctx.clone().with_checksum(pointer.checkpoint);
        match self.backend.put_if_absent(&put, &key, bytes).await {
            Ok(_) => Ok(()),
            Err(error) if ambiguous(error.kind) => {
                match self
                    .immutable(ctx, &key, pointer.checkpoint, QueueCheckpointV1::MAX_BYTES)
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(MetadataError::MissingObject) => Err(error.into()),
                    Err(other) => Err(other),
                }
            }
            Err(error) if error.kind == Kind::Conflict => Err(MetadataError::Corrupt(FormatError::DigestMismatch)),
            Err(error) => Err(error.into()),
        }
    }

    // One read after an uncertain conditional write, never an unconditional
    // replacement or a retry against the winner's new version.
    async fn reconcile(
        &self,
        ctx: &RequestContext,
        next: &QueueCheckpointV1,
        pointer: CurrentV1,
        error: CloudStoreError,
    ) -> Result<Publication, MetadataError> {
        let observed = self.load(ctx, next.queue).await?;
        if observed
            .as_ref()
            .is_some_and(|p| p.digest == pointer.checkpoint && p.deletion == pointer.deletion)
        {
            return observed.ok_or(MetadataError::Conflict);
        }
        if ambiguous(error.kind) && observed.as_ref().map(Publication::digest) == next.previous {
            return Err(error.into());
        }
        if observed.is_some_and(|p| fenced_by(next, p.checkpoint())) {
            return Err(MetadataError::Fenced);
        }
        Err(MetadataError::Conflict)
    }
}

fn ambiguous(kind: Kind) -> bool {
    matches!(kind, Kind::Timeout | Kind::Network | Kind::ServiceUnavailable)
}

fn fenced_by(proposed: &QueueCheckpointV1, actual: &QueueCheckpointV1) -> bool {
    proposed.writer_epoch < actual.writer_epoch
        || (proposed.writer_epoch == actual.writer_epoch && proposed.writer_id != actual.writer_id)
        || proposed.source_epoch < actual.source_epoch
}

/// Whether the checkpoint only passes the same term to another writer.
fn continues_term(previous: &QueueCheckpointV1, next: &QueueCheckpointV1) -> bool {
    next.writer_epoch == previous.writer_epoch
        && next.writer_id != previous.writer_id
        && next.source_epoch == previous.source_epoch
}

fn check_lineage(previous: &QueueCheckpointV1, next: &QueueCheckpointV1) -> Result<(), MetadataError> {
    if previous.queue != next.queue {
        return Err(MetadataError::Invalid(FormatError::InvalidIdentity));
    }
    // Who may continue a term is decided before the publication, see `publish`.
    if fenced_by(next, previous) && !continues_term(previous, next) {
        return Err(MetadataError::Fenced);
    }
    let policy_changed =
        previous.profile.data_scope != next.profile.data_scope || previous.policy_sha256 != next.policy_sha256;
    if previous.profile.storage_format != next.profile.storage_format
        || previous.profile.upload_mode != next.profile.upload_mode
        || next.policy_epoch < previous.policy_epoch
        || (policy_changed && next.policy_epoch == previous.policy_epoch)
    {
        return Err(MetadataError::Invalid(FormatError::Conflict));
    }
    // Start a new source namespace with an empty publication, before any
    // physical offsets or object references from the new log can be used.
    if next.source_epoch != previous.source_epoch {
        if !next.manifests.is_empty() || next.index_generation.is_some() {
            return Err(MetadataError::Invalid(FormatError::WrongObject));
        }
        return Ok(());
    }
    if next.visible_queue_offset < previous.visible_queue_offset
        || next.source_commit_log_offset < previous.source_commit_log_offset
    {
        return Err(MetadataError::Invalid(FormatError::InvalidRange));
    }
    // Immutable overlap is verified during page traversal before publication.
    Ok(())
}

impl<B: CloudObjectBackend> TieredRemoteMetadataStore for ObjectMetadataStore<B> {
    async fn load(&self, parent: &RequestContext, queue: QueueId) -> Result<Option<Publication>, MetadataError> {
        queue.validate().map_err(MetadataError::Invalid)?;
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        let key = queue.current_key();
        let before = match self.backend.head(&ctx, &key).await {
            Err(error) if error.kind == Kind::NotFound => return Ok(None),
            result => result?,
        };
        if before.size > CurrentV1::MAX_BYTES as u64 {
            return Err(MetadataError::Corrupt(FormatError::TooLarge));
        }
        // The range operation does not return a version. Bracket it with
        // HEADs so that a concurrent update cannot pair old bytes with a new token.
        let read = self.backend.get_range(&ctx, &key, 0..before.size).await;
        let after = self.backend.head(&ctx, &key).await?;
        if before.version != after.version {
            return Err(MetadataError::Conflict);
        }
        let bytes = read?;
        if bytes.len() as u64 != before.size || before.checksum.is_some_and(|hash| hash != Digest::of(&bytes)) {
            return Err(MetadataError::Corrupt(FormatError::DigestMismatch));
        }
        let pointer = CurrentV1::decode(&bytes).map_err(MetadataError::Corrupt)?;
        if pointer.queue != queue {
            return Err(MetadataError::Corrupt(FormatError::WrongObject));
        }
        let raw = self
            .immutable(
                &ctx,
                &pointer.checkpoint_key(),
                pointer.checkpoint,
                QueueCheckpointV1::MAX_BYTES,
            )
            .await?;
        let checkpoint = pointer.resolve(queue, &raw).map_err(MetadataError::Corrupt)?;
        Ok(Some(Publication {
            checkpoint: Arc::new(checkpoint),
            digest: pointer.checkpoint,
            version: before.version,
            deletion: pointer.deletion,
        }))
    }

    async fn publish(
        &self,
        parent: &RequestContext,
        prior: Option<&Publication>,
        next: &QueueCheckpointV1,
    ) -> Result<Publication, MetadataError> {
        if prior.is_some_and(|old| continues_term(old.checkpoint(), next)) {
            return Err(MetadataError::Fenced);
        }
        self.publish_unchecked(parent, prior, next).await
    }
}

impl<B: CloudObjectBackend> ObjectMetadataStore<B> {
    /// Like `publish`, but another writer may continue the term of the prior
    /// checkpoint. The caller must know that the prior writer has ended.
    pub(super) async fn publish_unchecked(
        &self,
        parent: &RequestContext,
        prior: Option<&Publication>,
        next: &QueueCheckpointV1,
    ) -> Result<Publication, MetadataError> {
        let deletion = prior.and_then(Publication::deletion);
        if let Some(old) = prior.filter(|_| deletion.is_some()) {
            let checkpoint = old.checkpoint();
            if next.source_epoch != checkpoint.source_epoch || next.min_queue_offset != checkpoint.min_queue_offset {
                return Err(MetadataError::Conflict);
            }
            if matches!(deletion, Some(DeletionV1::Sweep(_))) {
                // Only a takeover may cross an interrupted sweep. It keeps
                // both the cursor and the exact published ranges intact.
                let mut takeover = old.successor();
                takeover.writer_id = next.writer_id;
                takeover.writer_epoch = next.writer_epoch;
                takeover.created_at_ms = next.created_at_ms;
                let same_writer =
                    next.writer_epoch == checkpoint.writer_epoch && next.writer_id == checkpoint.writer_id;
                if same_writer || next != &takeover {
                    return Err(MetadataError::Conflict);
                }
            }
        }
        self.swap(parent, prior, next, deletion).await
    }

    pub(super) async fn swap(
        &self,
        parent: &RequestContext,
        prior: Option<&Publication>,
        next: &QueueCheckpointV1,
        deletion: Option<DeletionV1>,
    ) -> Result<Publication, MetadataError> {
        if parent.writer_epoch != next.writer_epoch {
            return Err(MetadataError::Fenced);
        }
        if next.previous != prior.map(Publication::digest) {
            return Err(MetadataError::Conflict);
        }
        let bytes = next.encode().map_err(MetadataError::Invalid)?;
        if let Some(old) = prior {
            check_lineage(old.checkpoint(), next)?;
        }
        let ctx = RequestContext {
            expected_checksum: None,
            ..parent.clone()
        };
        self.verify_additions(&ctx, prior, next).await?;
        let pointer = CurrentV1 {
            queue: next.queue,
            writer_epoch: next.writer_epoch,
            checkpoint: Digest::of(&bytes),
            deletion,
        };
        self.create_checkpoint(&ctx, pointer, Bytes::from(bytes)).await?;
        let key = next.queue.current_key();
        let body = Bytes::from(pointer.encode().map_err(MetadataError::Invalid)?);
        let request = ctx.clone().with_checksum(Digest::of(&body));
        let write = match prior {
            Some(old) => self.backend.compare_and_swap(&request, &key, &old.version, body).await,
            None => self.backend.put_if_absent(&request, &key, body).await,
        };
        match write {
            Ok(version) => Ok(Publication {
                checkpoint: Arc::new(next.clone()),
                version,
                digest: pointer.checkpoint,
                deletion,
            }),
            Err(error) if ambiguous(error.kind) || matches!(error.kind, Kind::Conflict | Kind::PreconditionFailed) => {
                self.reconcile(&ctx, next, pointer, error).await
            }
            Err(error) => Err(error.into()),
        }
        .inspect(|_| self.backend.record_event(super::backend::ObjectStoreEvent::Published))
    }
}
