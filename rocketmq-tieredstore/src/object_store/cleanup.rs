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

//! Metadata-first retention and orphan collection for an individual queue.
//! The writer owns the worker. Each tick does at most one delete batch.
//! CURRENT is also the recovery cursor, so no listing decides which data is
//! live. Dropping a worker only restarts the conservative reader grace period.

mod schedule;
mod sweep;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::backend::{CloudObjectBackend, CloudStoreErrorKind as Kind, ObjectMetadata, RequestContext};
use super::fencing::WriterSession;
use super::format::DeletionV1;
use super::metadata::{MetadataError, ObjectMetadataStore};
use super::reader::MAX_READER_LIFETIME;
use super::upload::multipart::read_journal;
use super::{Digest, FormatError, ObjectKind, QueueCheckpointV1, QueueId};
pub use schedule::{CleanupConfig, CleanupSchedule};
pub use sweep::{GcConfig, GcReport};

const BATCH: usize = 64;
const MAX_PAGE: usize = 128 * 1024;
const MAX_EXPIRED_LEAVES: usize = 256;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CleanupProgress {
    Idle,
    WaitingForReaders,
    More,
    Finished,
}

#[derive(Default)]
pub struct CleanupWorker {
    observed: Option<(QueueId, u64, DeletionV1, Instant)>,
    unreferenced: Option<sweep::Census>,
    scan: Option<Box<sweep::Scan>>,
    /// The last withdrawal stopped at its size or time limit.
    more_expired: bool,
}

#[derive(Serialize, Deserialize)]
struct Tombstone {
    queue: QueueId,
    next: Option<Digest>,
    keys: Vec<String>,
}

fn page_key(queue: QueueId, digest: Digest) -> String {
    format!("{}tombstones/{digest}", queue.prefix())
}

fn deletion_digest(deletion: DeletionV1) -> Digest {
    match deletion {
        DeletionV1::Retention(hash) | DeletionV1::Sweep(hash) => hash,
    }
}

fn request(ctx: &RequestContext) -> RequestContext {
    RequestContext {
        // A takeover starts its own full grace period. Old delete calls must
        // expire before the new owner can finish and reuse any key.
        deadline: ctx.deadline.min(Instant::now() + MAX_READER_LIFETIME),
        expected_checksum: None,
        ..ctx.clone()
    }
}

async fn persist<B: CloudObjectBackend>(
    ctx: &RequestContext,
    owner: &WriterSession<B>,
    keys: BTreeSet<String>,
) -> Result<Digest, MetadataError> {
    let queue = owner.publication().checkpoint().queue;
    let keys: Vec<_> = keys.into_iter().collect();
    let mut next = None;
    for slice in keys.rchunks(BATCH) {
        let page = Tombstone {
            queue,
            next,
            keys: slice.to_vec(),
        };
        let bytes = serde_json::to_vec(&page).map_err(|_| MetadataError::Invalid(FormatError::InvalidEncoding))?;
        if bytes.len() > MAX_PAGE {
            return Err(MetadataError::Invalid(FormatError::TooLarge));
        }
        let digest = Digest::of(&bytes);
        let key = page_key(queue, digest);
        owner
            .store()
            .backend()
            .put_if_absent(&ctx.clone().with_checksum(digest), &key, Bytes::from(bytes))
            .await?;
        next = Some(digest);
    }
    next.ok_or(MetadataError::Invalid(FormatError::InvalidRange))
}

async fn read_page<B: CloudObjectBackend>(
    store: &ObjectMetadataStore<B>,
    ctx: &RequestContext,
    queue: QueueId,
    digest: Digest,
) -> Result<Tombstone, MetadataError> {
    let raw = store.immutable(ctx, &page_key(queue, digest), digest, MAX_PAGE).await?;
    let page: Tombstone =
        serde_json::from_slice(&raw).map_err(|_| MetadataError::Corrupt(FormatError::InvalidEncoding))?;
    if page.queue != queue || !(1..=BATCH).contains(&page.keys.len()) || page.next == Some(digest) {
        return Err(MetadataError::Corrupt(FormatError::WrongObject));
    }
    Ok(page)
}

impl CleanupWorker {
    /// Withdraw complete manifests ending at or before the exclusive queue
    /// cutoff. Repeat after completion to expire very large prefixes.
    ///
    /// # Errors
    /// Propagates provider failures, corruption and a lost writer term.
    pub async fn expire_before<B: CloudObjectBackend>(
        &mut self,
        parent: &RequestContext,
        owner: &mut WriterSession<B>,
        cutoff: u64,
    ) -> Result<CleanupProgress, MetadataError> {
        let ctx = request(parent);
        owner.refresh(&ctx).await?;
        self.retire(&ctx, owner, cutoff, None).await
    }

    async fn retire<B: CloudObjectBackend>(
        &mut self,
        ctx: &RequestContext,
        owner: &mut WriterSession<B>,
        cutoff: u64,
        older_than_ms: Option<u64>,
    ) -> Result<CleanupProgress, MetadataError> {
        if owner.publication().deletion().is_some() {
            return self.resume(ctx, owner).await;
        }
        let mut next = owner.publication().successor();
        let queue = next.queue;
        let mut stop = next.min_queue_offset;
        let mut keys = BTreeSet::new();
        let mut leaves = 0;
        self.more_expired = false;
        // Keep half of the request budget to publish what this scan found. A
        // long expired prefix is then withdrawn in several steps.
        let started = Instant::now();
        let limit = started + ctx.deadline.saturating_duration_since(started) / 2;
        let mut stack: Vec<_> = next.manifests.iter().rev().copied().collect();
        while let Some(entry) = stack.pop() {
            if stop >= cutoff {
                break;
            }
            if leaves == MAX_EXPIRED_LEAVES || (leaves > 0 && Instant::now() >= limit) {
                self.more_expired = true;
                break;
            }
            if matches!(entry.kind, ObjectKind::ManifestPage(_)) {
                let page = owner.store().page(ctx, &next, entry).await?;
                stack.extend(page.children.into_iter().rev());
                continue;
            }
            let manifest = owner.store().read_leaf(ctx, &next, entry).await?;
            if entry.end > cutoff
                || older_than_ms.is_some_and(|time| {
                    manifest
                        .chunks
                        .iter()
                        .any(|chunk| chunk.last_timestamp_ms >= time || chunk.first_timestamp_ms >= time)
                })
            {
                break;
            }
            stop = entry.end;
            leaves += 1;
            for chunk in manifest.chunks {
                keys.insert(chunk.commit_log.key(queue, next.source_epoch));
                keys.insert(chunk.consume_queue.key(queue, next.source_epoch));
            }
            if let Some(index) = manifest.index {
                keys.insert(index.key(queue, next.source_epoch));
            }
        }
        if stop == next.min_queue_offset {
            return Ok(CleanupProgress::Idle);
        }
        // Split only directories that intersect the removed prefix. Untouched
        // subtrees are reused, including siblings on the boundary path.
        let mut stack: Vec<_> = next.manifests.iter().rev().copied().collect();
        let mut retained = Vec::new();
        while let Some(entry) = stack.pop() {
            if entry.start >= stop {
                retained.push(entry);
                continue;
            }
            if matches!(entry.kind, ObjectKind::ManifestPage(_)) {
                let page = owner.store().page(ctx, &next, entry).await?;
                stack.extend(page.children.into_iter().rev());
            } else if entry.end > stop {
                return Err(MetadataError::Corrupt(FormatError::InvalidRange));
            }
            keys.insert(entry.key(queue, next.source_epoch));
        }
        if let Some(index) = next.index_generation.filter(|index| index.start < stop) {
            if index.end <= stop {
                keys.insert(index.key(queue, next.source_epoch));
            }
            next.index_generation = None;
            next.index_visible_queue_offset = 0;
        }
        // Keep the user-requested lower bound for reporting. Never put
        // intentionally expired messages back into the automatic backfill.
        if let Some(target) = &mut next.coverage {
            target.retention_floor = Some(stop);
        }
        next.min_queue_offset = stop;
        next.manifests = retained;
        let deletion = DeletionV1::Retention(persist(ctx, owner, keys).await?);
        owner.commit_deletion(ctx, &next, Some(deletion)).await?;
        self.observed = Some((queue, ctx.writer_epoch, deletion, Instant::now()));
        self.unreferenced = None;
        // The pending pages of a scan can be among the withdrawn objects.
        self.scan = None;
        Ok(CleanupProgress::WaitingForReaders)
    }

    fn ready(&mut self, queue: QueueId, epoch: u64, deletion: DeletionV1) -> bool {
        if let Some((seen, writer, marker, instant)) = self.observed {
            if seen == queue && writer == epoch && marker == deletion {
                return instant.elapsed() >= MAX_READER_LIFETIME;
            }
        }
        self.observed = Some((queue, epoch, deletion, Instant::now()));
        false
    }

    /// Retry a persisted batch, treating an already absent key as success.
    /// A new worker restarts the wait. A remote reader can use its view only
    /// until its fixed deadline. Local leases are checked independently.
    ///
    /// # Errors
    /// On partial deletion, failed verification, cancellation or loss of
    /// ownership, the cursor stays on the last unconfirmed batch.
    pub async fn resume<B: CloudObjectBackend>(
        &mut self,
        parent: &RequestContext,
        owner: &mut WriterSession<B>,
    ) -> Result<CleanupProgress, MetadataError> {
        let ctx = request(parent);
        owner.refresh(&ctx).await?;
        let queue = owner.publication().checkpoint().queue;
        let Some(deletion) = owner.publication().deletion() else {
            self.observed = None;
            return Ok(CleanupProgress::Idle);
        };
        if !self.ready(queue, ctx.writer_epoch, deletion) {
            return Ok(CleanupProgress::WaitingForReaders);
        }
        let Ok(_readers) = owner.store().lease(queue).try_write_owned() else {
            return Ok(CleanupProgress::WaitingForReaders);
        };
        let _uploads = if matches!(deletion, DeletionV1::Sweep(_)) {
            let Ok(guard) = owner.store().uploads(queue).try_write_owned() else {
                return Ok(CleanupProgress::More);
            };
            Some(guard)
        } else {
            None
        };
        self.remove_batch(&ctx, owner, deletion).await
    }

    async fn remove_batch<B: CloudObjectBackend>(
        &mut self,
        ctx: &RequestContext,
        owner: &mut WriterSession<B>,
        deletion: DeletionV1,
    ) -> Result<CleanupProgress, MetadataError> {
        let next = owner.publication().successor();
        let queue = next.queue;
        let digest = deletion_digest(deletion);
        let store = owner.store();
        let mut page = read_page(store, ctx, queue, digest).await?;
        if matches!(deletion, DeletionV1::Sweep(_)) {
            // The plan may predate a takeover or a progress CAS. Protect the
            // live metadata at execution time, including the empty-batch case.
            let publication = owner.publication();
            let mut protected = BTreeSet::from([page_key(queue, digest)]);
            for hash in publication
                .checkpoint()
                .previous
                .into_iter()
                .chain([publication.digest()])
            {
                protected.insert(format!("{}checkpoints/{hash}", queue.prefix()));
            }
            let prefix = format!("{}tombstones/", queue.prefix());
            if page.keys.iter().any(|key| key.starts_with(&prefix)) {
                // An abandoned page can have the very same content as a
                // later page of this sweep. Do not delete our restart cursor.
                let mut cursor = page.next;
                while let Some(hash) = cursor {
                    if !protected.insert(page_key(queue, hash)) {
                        return Err(MetadataError::Corrupt(FormatError::WrongObject));
                    }
                    cursor = read_page(store, ctx, queue, hash).await?.next;
                }
            }
            page.keys.retain(|key| !protected.contains(key));
        }
        for key in &page.keys {
            if !sweep::managed(queue, key) {
                return Err(MetadataError::Corrupt(FormatError::WrongObject));
            }
            if key.starts_with(&format!("{}uploads/", queue.prefix())) {
                sweep::abort_stale(store.backend(), ctx, queue, key).await?;
            }
        }
        if !page.keys.is_empty() {
            let result = store.backend().delete_batch(ctx, &page.keys).await?;
            if result.outcomes.len() != page.keys.len() {
                return Err(MetadataError::Corrupt(FormatError::InvalidRange));
            }
            for (outcome, key) in result.outcomes.into_iter().zip(&page.keys) {
                match outcome {
                    Err(error) if error.kind == Kind::NotFound => (),
                    other => other?,
                }
                match store.backend().head(ctx, key).await {
                    Err(error) if error.kind == Kind::NotFound => (),
                    Err(error) => return Err(error.into()),
                    Ok(_) => return Err(MetadataError::Conflict),
                }
            }
        }
        let marker = page.next.map(|hash| match deletion {
            DeletionV1::Retention(_) => DeletionV1::Retention(hash),
            DeletionV1::Sweep(_) => DeletionV1::Sweep(hash),
        });
        owner.commit_deletion(ctx, &next, marker).await?;
        if let Some(marker) = marker {
            self.observed = self.observed.map(|(_, epoch, _, start)| (queue, epoch, marker, start));
            Ok(CleanupProgress::More)
        } else {
            self.observed = None;
            Ok(CleanupProgress::Finished)
        }
    }
}
