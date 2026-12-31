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

//! Mark all retained checkpoints and active journals, then sweep only stable
//! versions from two complete, separated scans. Losing the census is safe.
//! A scan of a long history continues over several turns of its queue.

use std::collections::HashSet;
use std::sync::Arc;

use super::*;
use crate::object_store::backend::MultipartUpload;
use crate::object_store::metadata::Publication;
use crate::object_store::ObjectRef;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "camelCase")]
pub struct GcConfig {
    pub dry_run: bool,
    pub grace_ms: u64,
    pub max_objects: usize,
    pub max_bytes: u64,
}

pub(super) struct Census {
    queue: QueueId,
    root: Digest,
    entries: BTreeMap<String, (ObjectMetadata, Instant)>,
    bytes: u64,
}

#[cfg(test)]
impl Census {
    pub(super) fn keys(&self) -> impl Iterator<Item = &String> {
        self.entries.keys()
    }
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            dry_run: true,
            grace_ms: 86_400_000,
            max_objects: 1024,
            max_bytes: 1024 * 1024 * 1024,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GcReport {
    pub candidates: usize,
    pub bytes: u64,
    pub eligible: usize,
    pub stopped: bool,
    pub busy: bool,
    pub scheduled: bool,
    /// The turn ended before the scan did. The next call continues it.
    pub incomplete: bool,
}

/// Loads per turn, also when they take longer than the turn. One publication adds fewer entries than
/// this, so the scan of a queue that never stops receiving still ends.
const MIN_LOADS: usize = 16;

/// The state of one inventory between two turns. A publication in between adds
/// its new objects to the marks. What it dropped stays marked until the next scan.
pub(super) struct Scan {
    queue: QueueId,
    /// Hashes of all keys that a marked checkpoint or an active upload needs.
    live: HashSet<Digest>,
    checkpoints: Vec<Digest>,
    pending: Vec<(Arc<QueueCheckpointV1>, ObjectRef)>,
    /// Listed keys that are not classified yet, and the position after them.
    listed: Vec<String>,
    cursor: Option<String>,
    exhausted: bool,
    unmarked: BTreeSet<String>,
    found: BTreeMap<String, ObjectMetadata>,
}

// Restrict deletion to this queue's generated V1 namespaces. Unrelated
// inventory, unknown extensions, CURRENT and malformed paths are untouched.
pub(super) fn managed(queue: QueueId, key: &str) -> bool {
    let Some(path) = key.strip_prefix(&queue.prefix()) else {
        return false;
    };
    let number = |s: &str| s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit()) && s.parse::<u64>().is_ok();
    let parts: Vec<_> = path.split('/').collect();
    match parts.as_slice() {
        ["checkpoints" | "tombstones", hash] => hash.parse::<Digest>().is_ok(),
        ["uploads", epoch, hash] => number(epoch) && hash.parse::<Digest>().is_ok(),
        ["sources", epoch, "commitlog" | "consumequeue" | "index" | "manifests" | "pages", suffix] => {
            let extent: Vec<_> = suffix.split('-').collect();
            matches!(extent.as_slice(), [start, end, hash]
                if number(epoch) && number(start) && number(end) && start < end && hash.parse::<Digest>().is_ok())
        }
        _ => false,
    }
}

fn validate_upload(queue: QueueId, journal: &str, upload: &MultipartUpload) -> Result<(), MetadataError> {
    let expected = format!(
        "{}uploads/{:020}/{}",
        queue.prefix(),
        upload.writer_epoch,
        Digest::of(upload.key.as_bytes())
    );
    if expected != journal
        || !upload.key.starts_with(&format!("{}sources/", queue.prefix()))
        || !managed(queue, &upload.key)
    {
        return Err(MetadataError::Corrupt(FormatError::WrongObject));
    }
    Ok(())
}

pub(super) async fn abort_stale<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    queue: QueueId,
    journal: &str,
) -> Result<(), MetadataError> {
    let Some(upload) = read_journal(backend, ctx, journal).await? else {
        return Ok(());
    };
    validate_upload(queue, journal, &upload)?;
    if upload.writer_epoch >= ctx.writer_epoch {
        return Err(MetadataError::Conflict);
    }
    let old = RequestContext {
        writer_epoch: upload.writer_epoch,
        ..ctx.clone()
    };
    match backend.abort_multipart(&old, &upload).await {
        Err(error) if error.kind == Kind::NotFound => (),
        result => result?,
    }
    Ok(())
}

impl Scan {
    fn new(queue: QueueId) -> Self {
        Self {
            queue,
            live: HashSet::new(),
            checkpoints: Vec::new(),
            pending: Vec::new(),
            listed: Vec::new(),
            cursor: None,
            exhausted: false,
            unmarked: BTreeSet::new(),
            found: BTreeMap::new(),
        }
    }

    fn marked(&self, key: &str) -> bool {
        self.live.contains(&Digest::of(key.as_bytes()))
    }

    /// Returns false for a key that is already marked.
    fn mark(&mut self, key: &str) -> bool {
        self.live.insert(Digest::of(key.as_bytes()))
    }

    fn checkpoint_key(&self, hash: Digest) -> String {
        format!("{}checkpoints/{hash}", self.queue.prefix())
    }

    /// Add CURRENT, its predecessor and the retained snapshots.
    fn add_roots(&mut self, publication: &Publication, retained: &[Digest]) {
        let checkpoint = publication.checkpoint();
        if self.mark(&self.checkpoint_key(publication.digest())) {
            self.add_checkpoint(checkpoint.clone());
        }
        self.checkpoints
            .extend(checkpoint.previous.into_iter().chain(retained.iter().copied()));
    }

    fn add_checkpoint(&mut self, checkpoint: QueueCheckpointV1) {
        let checkpoint = Arc::new(checkpoint);
        if let Some(index) = checkpoint.index_generation {
            self.mark(&index.key(checkpoint.queue, checkpoint.source_epoch));
        }
        let entries = checkpoint.manifests.iter();
        self.pending
            .extend(entries.map(|entry| (Arc::clone(&checkpoint), *entry)));
    }

    /// Load one more checkpoint, page or manifest. Returns false when every
    /// object below the added roots is marked. Marked subtrees are not read again.
    async fn mark_next<B: CloudObjectBackend>(
        &mut self,
        store: &ObjectMetadataStore<B>,
        ctx: &RequestContext,
    ) -> Result<bool, MetadataError> {
        while let Some((checkpoint, entry)) = self.pending.pop() {
            let key = |reference: ObjectRef| reference.key(checkpoint.queue, checkpoint.source_epoch);
            if !self.mark(&key(entry)) {
                continue;
            }
            if matches!(entry.kind, ObjectKind::ManifestPage(_)) {
                let page = store.page(ctx, &checkpoint, entry).await?;
                let children = page.children.into_iter();
                self.pending
                    .extend(children.map(|child| (Arc::clone(&checkpoint), child)));
            } else {
                let manifest = store.read_leaf(ctx, &checkpoint, entry).await?;
                if let Some(index) = manifest.index {
                    self.mark(&key(index));
                }
                for chunk in manifest.chunks {
                    self.mark(&key(chunk.commit_log));
                    self.mark(&key(chunk.consume_queue));
                }
            }
            return Ok(true);
        }
        while let Some(hash) = self.checkpoints.pop() {
            let key = self.checkpoint_key(hash);
            if !self.mark(&key) {
                continue;
            }
            let bytes = store.immutable(ctx, &key, hash, QueueCheckpointV1::MAX_BYTES).await?;
            let checkpoint = QueueCheckpointV1::decode(&bytes).map_err(MetadataError::Corrupt)?;
            if checkpoint.queue != self.queue {
                return Err(MetadataError::Corrupt(FormatError::WrongObject));
            }
            self.add_checkpoint(checkpoint);
            return Ok(true);
        }
        Ok(false)
    }

    /// Classify listed keys until one needs a request, or load the next page.
    /// Also returns after each unmarked key above the maximum. Returns false at
    /// the end.
    async fn list_next<B: CloudObjectBackend>(
        &mut self,
        backend: &B,
        ctx: &RequestContext,
        maximum: usize,
    ) -> Result<bool, MetadataError> {
        let uploads = format!("{}uploads/", self.queue.prefix());
        while let Some(key) = self.listed.pop() {
            if !managed(self.queue, &key) || self.marked(&key) {
                continue;
            }
            if !key.starts_with(&uploads) {
                self.unmarked.insert(key);
                if self.unmarked.len() > maximum {
                    return Ok(true);
                }
                continue;
            }
            if let Some(upload) = read_journal(backend, ctx, &key).await? {
                validate_upload(self.queue, &key, &upload)?;
                if upload.writer_epoch >= ctx.writer_epoch {
                    self.mark(&upload.key);
                } else {
                    self.unmarked.insert(key);
                }
            }
            return Ok(true);
        }
        if self.exhausted {
            return Ok(false);
        }
        let page = backend
            .list_page(ctx, &self.queue.prefix(), self.cursor.as_deref(), 1000)
            .await?;
        if page.next.is_some() && self.cursor == page.next {
            return Err(MetadataError::Corrupt(FormatError::InvalidRange));
        }
        self.exhausted = page.next.is_none();
        self.cursor = page.next;
        self.listed = page.keys;
        self.listed.reverse();
        Ok(true)
    }

    fn drop_marked(&mut self) {
        let live = &self.live;
        let unreferenced = |key: &String| !live.contains(&Digest::of(key.as_bytes()));
        self.unmarked.retain(unreferenced);
        self.found.retain(|key, _| unreferenced(key));
    }
}

impl CleanupWorker {
    /// Supply any externally retained snapshots in addition to CURRENT and
    /// its predecessor. The default configuration never mutates the bucket.
    /// A configured sweep runs under the owner's exclusive upload barrier.
    ///
    /// # Errors
    /// Rejects invalid thresholds, an incomplete census, failed provider
    /// operations or an invalid writer. An unsuccessful scan authorizes no
    /// deletion. A committed sweep can be continued with [Self::resume].
    pub async fn sweep<B: CloudObjectBackend>(
        &mut self,
        parent: &RequestContext,
        owner: &mut WriterSession<B>,
        config: &GcConfig,
        retained: &[Digest],
    ) -> Result<GcReport, MetadataError> {
        self.sweep_for(parent, owner, config, retained, Duration::MAX).await
    }

    /// Like [Self::sweep], but end the turn after about `turn`. An incomplete
    /// report authorizes no deletion. Call again with the same arguments.
    pub(super) async fn sweep_for<B: CloudObjectBackend>(
        &mut self,
        parent: &RequestContext,
        owner: &mut WriterSession<B>,
        config: &GcConfig,
        retained: &[Digest],
        turn: Duration,
    ) -> Result<GcReport, MetadataError> {
        let started = Instant::now();
        let end = started.checked_add(turn);
        // On a very slow store even a few loads need most of the request time.
        let half = started + parent.deadline.saturating_duration_since(started) / 2;
        let mut loads = 0;
        let mut spent = || {
            loads += 1;
            let now = Instant::now();
            end.is_some_and(|end| now >= half || (loads >= MIN_LOADS && now >= end))
        };
        let grace = Duration::from_millis(config.grace_ms);
        if grace < MAX_READER_LIFETIME || config.max_objects == 0 || config.max_bytes == 0 {
            return Err(MetadataError::Invalid(FormatError::InvalidRange));
        }
        let ctx = request(parent);
        let queue = owner.publication().checkpoint().queue;
        let busy = GcReport {
            busy: true,
            ..GcReport::default()
        };
        let Ok(_uploads) = owner.store().uploads(queue).try_write_owned() else {
            return Ok(busy);
        };
        owner.refresh(&ctx).await?;
        if owner.publication().deletion().is_some() {
            return Ok(busy);
        }
        let incomplete = GcReport {
            incomplete: true,
            ..GcReport::default()
        };
        // An error drops the scan, and the next one starts from the beginning.
        let mut scan = self
            .scan
            .take()
            .filter(|scan| scan.queue == queue)
            .unwrap_or_else(|| Box::new(Scan::new(queue)));
        let backend = owner.store().backend();
        let mut report = GcReport::default();
        scan.add_roots(owner.publication(), retained);
        while scan.mark_next(owner.store(), &ctx).await? {
            if spent() {
                self.scan = Some(scan);
                return Ok(incomplete);
            }
        }
        scan.drop_marked();
        while scan.list_next(backend, &ctx, config.max_objects).await? {
            if scan.unmarked.len() > config.max_objects {
                self.unreferenced = None;
                report.candidates = scan.unmarked.len();
                report.stopped = true;
                return Ok(report);
            }
            if spent() {
                self.scan = Some(scan);
                return Ok(incomplete);
            }
        }
        // An active upload that was listed later than its object protects it.
        scan.drop_marked();
        while let Some(key) = scan.unmarked.pop_first() {
            match backend.head(&ctx, &key).await {
                Err(error) if error.kind == Kind::NotFound => (),
                result => {
                    scan.found.insert(key, result?);
                }
            }
            if spent() && !scan.unmarked.is_empty() {
                self.scan = Some(scan);
                return Ok(incomplete);
            }
        }
        let current = scan.found;
        for head in current.values() {
            report.candidates += 1;
            let Some(total) = report.bytes.checked_add(head.size).filter(|n| *n <= config.max_bytes) else {
                self.unreferenced = None;
                report.stopped = true;
                return Ok(report);
            };
            report.bytes = total;
        }
        let previous = self.unreferenced.as_ref().filter(|seen| seen.queue == queue);
        // An operator-set absolute ceiling is always enforced. A sudden
        // increase beyond four times the last complete scan also stops GC.
        if previous.is_some_and(|baseline| {
            report.candidates > baseline.entries.len().saturating_mul(4).max(16)
                || report.bytes > baseline.bytes.saturating_mul(4).max(64 * 1024 * 1024)
        }) {
            report.stopped = true;
            return Ok(report);
        }
        let now = Instant::now();
        // Two observations of the same immutable object do not prove it was
        // continuously unreachable. An intermediate checkpoint could have
        // published and then replaced it while another Broker held a lease.
        // Restart the grace period across a root change. The checkpoint's
        // previous digest prevents a normal publication from restoring a root.
        let root = owner.publication().digest();
        let stable = previous.filter(|seen| seen.root == root);
        let mut entries = BTreeMap::new();
        let mut eligible = BTreeSet::new();
        let mut started = now;
        for (key, metadata) in current {
            let first = stable
                .and_then(|c| c.entries.get(&key))
                .filter(|(old, _)| old == &metadata)
                .map_or(now, |(_, since)| *since);
            if first.elapsed() >= grace {
                eligible.insert(key.clone());
                started = started.min(first);
                entries.insert(key, (metadata, now));
            } else {
                entries.insert(key, (metadata, first));
            }
        }
        // A failed pointer CAS may have left this exact successor behind.
        // CURRENT will select it again because the deletion cursor lives in
        // the pointer, outside the checkpoint digest.
        if !eligible.is_empty() {
            let next = owner.publication().successor();
            let pointer = crate::object_store::CurrentV1::for_checkpoint(&next).map_err(MetadataError::Invalid)?;
            eligible.remove(&pointer.checkpoint_key());
        }
        report.eligible = eligible.len();
        self.unreferenced = Some(Census {
            queue,
            root,
            entries,
            bytes: report.bytes,
        });
        if !config.dry_run && !eligible.is_empty() {
            let Ok(_readers) = owner.store().lease(queue).try_write_owned() else {
                report.busy = true;
                return Ok(report);
            };
            let next = owner.publication().successor();
            let deletion = DeletionV1::Sweep(persist(&ctx, owner, eligible).await?);
            owner.commit_deletion(&ctx, &next, Some(deletion)).await?;
            self.observed = Some((queue, ctx.writer_epoch, deletion, started));
            self.unreferenced = None;
            report.scheduled = true;
            self.remove_batch(&ctx, owner, deletion).await?;
        }
        Ok(report)
    }
}
