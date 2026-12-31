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

//! Queue ownership is part of the published checkpoint. A lease timeout or
//! a process-local flag alone never authorizes another writer.

#[cfg(test)]
mod tests;

use std::fmt;

use rocketmq_model::utils::correlation_id_util::CorrelationIdUtil;

use super::backend::{
    confirm_multipart, CloudObjectBackend, CloudStoreErrorKind as Kind, MultipartUpload, ObjectVersion, RequestContext,
    UploadedPart,
};
use super::format::DeletionV1;
use super::metadata::{MetadataError, ObjectMetadataStore, Publication, TieredRemoteMetadataStore};
use super::{Digest, FormatError, QueueCheckpointV1};

/// Create once per tiered service start. Reuse across that service's queues,
/// never across restarts. Another Broker needs a higher controller epoch. The
/// next process of the same store continues the term, see [`WriterIdentity`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WriterId(Digest);

impl WriterId {
    pub fn fresh() -> Self {
        Self(Digest::of(CorrelationIdUtil::create_correlation_id_simple().as_bytes()))
    }

    pub fn digest(self) -> Digest {
        self.0
    }
}

mod identity;
pub use identity::WriterIdentity;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterState {
    Active,
    Fenced,
}

/// A single queue's master term. Use one session per queue and call
/// [`Self::fence`] immediately on demotion. No background tasks are started.
pub struct WriterSession<B> {
    store: ObjectMetadataStore<B>,
    publication: Publication,
    state: WriterState,
}

impl<B: CloudObjectBackend> WriterSession<B> {
    /// Acquire ownership using the master term granted by the controller
    /// in `ctx.writer_epoch`. For a new queue, `initial` supplies the empty
    /// checkpoint, including its profile, policy and initial source positions.
    /// For an existing queue only its ID and the new timestamp are used.
    /// A takeover preserves every committed position and object reference.
    ///
    /// # Errors
    /// Rejects a lower epoch, another writer at the same epoch, a nonempty
    /// initial snapshot, a lost ownership race or an unverified publication.
    pub async fn acquire(
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
        writer: WriterId,
        initial: &QueueCheckpointV1,
    ) -> Result<Self, MetadataError> {
        Self::acquire_checked(store, ctx, &writer.into(), initial, |_| true).await
    }

    /// Run the compatibility check on exactly the generation used for CAS.
    /// A misconfigured standby must never displace a healthy primary.
    /// An earlier process of the same store is replaced within its term.
    pub(crate) async fn acquire_checked(
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
        writer: &WriterIdentity,
        initial: &QueueCheckpointV1,
        compatible: impl FnOnce(&QueueCheckpointV1) -> bool + Send,
    ) -> Result<Self, MetadataError> {
        if ctx.writer_epoch == 0 {
            return Err(MetadataError::Invalid(FormatError::InvalidIdentity));
        }
        let prior = store.load(ctx, initial.queue).await?;
        let mut proposal = match &prior {
            Some(current) => {
                let active = current.checkpoint();
                if !compatible(active) {
                    return Err(MetadataError::Invalid(FormatError::Conflict));
                }
                let owned = writer.id().digest() == active.writer_id;
                if ctx.writer_epoch < active.writer_epoch
                    || (ctx.writer_epoch == active.writer_epoch && !owned && !writer.was(active.writer_id))
                {
                    store.backend().record_event(super::backend::ObjectStoreEvent::Fenced);
                    return Err(MetadataError::Fenced);
                }
                if ctx.writer_epoch == active.writer_epoch && owned {
                    // Reconciliation after an indeterminate acquisition uses
                    // the published token and does not issue another write.
                    return Ok(Self {
                        store: store.clone(),
                        publication: current.clone(),
                        state: WriterState::Active,
                    });
                }
                current.successor()
            }
            None => {
                if initial.previous.is_some() || !initial.manifests.is_empty() || initial.index_generation.is_some() {
                    return Err(MetadataError::Invalid(FormatError::InvalidRange));
                }
                initial.clone()
            }
        };
        proposal.writer_id = writer.id().digest();
        proposal.writer_epoch = ctx.writer_epoch;
        proposal.created_at_ms = initial.created_at_ms;
        let publication = store.publish_unchecked(ctx, prior.as_ref(), &proposal).await?;
        Ok(Self {
            store: store.clone(),
            publication,
            state: WriterState::Active,
        })
    }

    pub fn state(&self) -> WriterState {
        self.state
    }

    pub fn fence(&mut self) {
        if self.state != WriterState::Fenced {
            self.store
                .backend()
                .record_event(super::backend::ObjectStoreEvent::Fenced);
            self.state = WriterState::Fenced;
        }
    }

    pub fn publication(&self) -> &Publication {
        &self.publication
    }

    pub fn store(&self) -> &ObjectMetadataStore<B> {
        &self.store
    }

    fn check_term(&self, ctx: &RequestContext) -> Result<(), MetadataError> {
        if self.state == WriterState::Fenced || ctx.writer_epoch != self.publication.checkpoint().writer_epoch {
            return Err(MetadataError::Fenced);
        }
        Ok(())
    }

    fn observe<T>(&mut self, result: Result<T, MetadataError>) -> Result<T, MetadataError> {
        if matches!(result, Err(MetadataError::Fenced | MetadataError::Conflict)) {
            self.fence();
        }
        result
    }

    /// Reload authoritative state after an uncertain write. Never adopt a
    /// publication belonging to a different writer.
    ///
    /// # Errors
    /// Ownership loss permanently fences this session. Read errors propagate.
    pub async fn refresh(&mut self, ctx: &RequestContext) -> Result<&Publication, MetadataError> {
        self.check_term(ctx)?;
        let queue = self.publication.checkpoint().queue;
        let loaded = self.store.load(ctx, queue).await;
        let latest = self.observe(loaded)?;
        let current = self.publication.checkpoint();
        let Some(latest) = latest.filter(|p| {
            p.checkpoint().writer_epoch == current.writer_epoch && p.checkpoint().writer_id == current.writer_id
        }) else {
            self.fence();
            return Err(MetadataError::Fenced);
        };
        self.publication = latest;
        Ok(&self.publication)
    }

    /// Publish through the CAS token acquired for this queue. In-flight writes
    /// from the old master cannot move CURRENT after another term takes over.
    ///
    /// # Errors
    /// A changed owner, source or stale token fences the session. An ambiguous
    /// deadline requires a fresh [`Self::refresh`] before recomputing the batch.
    pub async fn publish(
        &mut self,
        ctx: &RequestContext,
        next: &QueueCheckpointV1,
    ) -> Result<&Publication, MetadataError> {
        self.check_term(ctx)?;
        let current = self.publication.checkpoint();
        if next.queue != current.queue
            || next.writer_epoch != current.writer_epoch
            || next.writer_id != current.writer_id
            || next.source_epoch != current.source_epoch
        {
            self.fence();
            return Err(MetadataError::Fenced);
        }
        self.commit(ctx, next).await
    }

    /// Start an empty namespace for a rewritten local CommitLog. New objects
    /// can be staged only after the source boundary has been published.
    ///
    /// # Errors
    /// Rejects repeated or lower source epochs and failed publication attempts.
    pub async fn start_source(
        &mut self,
        ctx: &RequestContext,
        source_epoch: u64,
        first_queue_offset: u64,
        source_commit_log_offset: u64,
    ) -> Result<&Publication, MetadataError> {
        self.check_term(ctx)?;
        let mut next = self.publication.successor();
        if source_epoch <= next.source_epoch {
            return Err(MetadataError::Invalid(FormatError::InvalidIdentity));
        }
        next.coverage = None;
        next.source_epoch = source_epoch;
        next.min_queue_offset = first_queue_offset;
        next.visible_queue_offset = first_queue_offset;
        next.source_commit_log_offset = source_commit_log_offset;
        next.manifests.clear();
        next.index_generation = None;
        next.index_visible_queue_offset = 0;
        self.commit(ctx, &next).await
    }

    pub(super) async fn commit_deletion(
        &mut self,
        ctx: &RequestContext,
        next: &QueueCheckpointV1,
        deletion: Option<DeletionV1>,
    ) -> Result<(), MetadataError> {
        self.check_term(ctx)?;
        let current = self.publication.checkpoint();
        if next.queue != current.queue
            || next.source_epoch != current.source_epoch
            || next.writer_epoch != current.writer_epoch
            || next.writer_id != current.writer_id
        {
            return Err(MetadataError::Fenced);
        }
        let result = self.store.swap(ctx, Some(&self.publication), next, deletion).await;
        self.publication = self.observe(result)?;
        Ok(())
    }

    async fn commit(&mut self, ctx: &RequestContext, next: &QueueCheckpointV1) -> Result<&Publication, MetadataError> {
        let result = self.store.publish(ctx, Some(&self.publication), next).await;
        self.publication = self.observe(result)?;
        Ok(&self.publication)
    }

    /// Check the remote owner and source before completing an upload, then
    /// check ownership again before accepting the result. If takeover races
    /// the provider operation, any completed bytes remain unreferenced. Only
    /// CAS publication can make them visible.
    ///
    /// # Errors
    /// Rejects stale handles, a lost term, malformed receipts, and completion
    /// timeouts that cannot be confirmed by a trusted size and checksum.
    pub async fn complete_multipart(
        &mut self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        parts: &[UploadedPart],
    ) -> Result<ObjectVersion, MetadataError> {
        let current = self.refresh(ctx).await?.checkpoint();
        let prefix = format!("{}sources/{:020}/", current.queue.prefix(), current.source_epoch);
        if upload.writer_epoch != current.writer_epoch || !upload.key.starts_with(&prefix) {
            return Err(MetadataError::Fenced);
        }
        let request = ctx.clone().with_checksum(upload.checksum);
        let backend = self.store.backend();
        let result = backend.complete_multipart(&request, upload, parts).await;
        let version = match result {
            Ok(version) => version,
            Err(error) if matches!(error.kind, Kind::Timeout | Kind::Network | Kind::ServiceUnavailable) => {
                confirm_multipart(backend, ctx, upload)
                    .await?
                    .ok_or_else(|| MetadataError::from(error))?
            }
            Err(error) => return self.observe(Err(error.into())),
        };
        self.refresh(ctx).await?;
        Ok(version)
    }
}

/// Lifecycle of an immutable data copy. CopyFinished means the bytes were
/// verified. Readers still require a published checkpoint. DeleteStarted
/// requires a committed retention tombstone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CopyState {
    #[default]
    CopyStarted,
    Uploading,
    Verifying,
    CopyFinished,
    Aborted,
    DeleteStarted,
    DeleteFinished,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidTransition {
    pub from: CopyState,
    pub to: CopyState,
}

impl fmt::Display for InvalidTransition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "invalid tiered copy transition from {:?} to {:?}",
            self.from, self.to
        )
    }
}

impl std::error::Error for InvalidTransition {}

impl CopyState {
    /// Apply one transition after the corresponding operation is confirmed.
    ///
    /// # Errors
    /// An illegal transition leaves the state unchanged.
    pub fn transition(&mut self, to: Self) -> Result<(), InvalidTransition> {
        let allowed = match *self {
            Self::CopyStarted => matches!(to, Self::Uploading | Self::Aborted),
            Self::Uploading => matches!(to, Self::Verifying | Self::CopyStarted),
            Self::Verifying => matches!(to, Self::CopyFinished | Self::CopyStarted),
            Self::CopyFinished => to == Self::DeleteStarted,
            Self::DeleteStarted => matches!(to, Self::DeleteStarted | Self::DeleteFinished),
            Self::Aborted | Self::DeleteFinished => false,
        };
        if !allowed {
            return Err(InvalidTransition { from: *self, to });
        }
        *self = to;
        Ok(())
    }
}
