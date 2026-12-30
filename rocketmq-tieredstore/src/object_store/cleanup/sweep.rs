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

use super::*;
use crate::object_store::backend::MultipartUpload;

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
}

// Restrict deletion to this queue's generated V1 namespaces. Unrelated
// inventory, unknown extensions, CURRENT and malformed paths are untouched.
pub(super) fn managed(queue: QueueId, key: &str) -> bool {
    let Some(path) = key.strip_prefix(&queue.prefix()) else {
        return false;
    };
    let number = |s: &str| {
        s.len() == 20 && s.bytes().all(|c| c.is_ascii_digit()) && s.parse::<u64>().is_ok()
    };
    let parts: Vec<_> = path.split('/').collect();
    match parts.as_slice() {
        ["checkpoints" | "tombstones", hash] => hash.parse::<Digest>().is_ok(),
        ["uploads", epoch, hash] => number(epoch) && hash.parse::<Digest>().is_ok(),
        ["sources", epoch, "commitlog" | "consumequeue" | "index" | "manifests" | "pages", suffix] =>
        {
            let extent: Vec<_> = suffix.split('-').collect();
            matches!(extent.as_slice(), [start, end, hash]
                if number(epoch) && number(start) && number(end) && start < end && hash.parse::<Digest>().is_ok())
        }
        _ => false,
    }
}

fn validate_upload(
    queue: QueueId,
    journal: &str,
    upload: &MultipartUpload,
) -> Result<(), MetadataError> {
    let expected = format!(
        "{}uploads/{:020}/{}",
        queue.prefix(),
        upload.writer_epoch,
        Digest::of(upload.key.as_bytes())
    );
    if expected != journal
        || !upload
            .key
            .starts_with(&format!("{}sources/", queue.prefix()))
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

async fn mark<B: CloudObjectBackend>(
    store: &ObjectMetadataStore<B>,
    ctx: &RequestContext,
    cp: &QueueCheckpointV1,
    live: &mut BTreeSet<String>,
) -> Result<(), MetadataError> {
    let key = |reference: crate::object_store::ObjectRef| reference.key(cp.queue, cp.source_epoch);
    if let Some(index) = cp.index_generation {
        live.insert(key(index));
    }
    let mut stack = cp.manifests.clone();
    while let Some(entry) = stack.pop() {
        if !live.insert(key(entry)) {
            continue;
        }
        if matches!(entry.kind, ObjectKind::ManifestPage(_)) {
            stack.extend(store.page(ctx, cp, entry).await?.children);
        } else {
            let manifest = store.read_leaf(ctx, cp, entry).await?;
            if let Some(index) = manifest.index {
                live.insert(key(index));
            }
            for chunk in manifest.chunks {
                live.insert(key(chunk.commit_log));
                live.insert(key(chunk.consume_queue));
            }
        }
    }
    Ok(())
}

async fn reachable<B: CloudObjectBackend>(
    owner: &WriterSession<B>,
    ctx: &RequestContext,
    retained: &[Digest],
) -> Result<BTreeSet<String>, MetadataError> {
    let cp = owner.publication().checkpoint();
    let store = owner.store();
    let mut live = BTreeSet::new();
    let prefix = format!("{}checkpoints/", cp.queue.prefix());
    live.insert(format!("{prefix}{}", owner.publication().digest()));
    mark(store, ctx, cp, &mut live).await?;
    for hash in cp.previous.into_iter().chain(retained.iter().copied()) {
        let key = format!("{prefix}{hash}");
        if !live.insert(key.clone()) {
            continue;
        }
        let bytes = store
            .immutable(ctx, &key, hash, QueueCheckpointV1::MAX_BYTES)
            .await?;
        let previous = QueueCheckpointV1::decode(&bytes).map_err(MetadataError::Corrupt)?;
        if previous.queue != cp.queue {
            return Err(MetadataError::Corrupt(FormatError::WrongObject));
        }
        mark(store, ctx, &previous, &mut live).await?;
    }
    Ok(live)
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
        let mut live = reachable(owner, &ctx, retained).await?;
        let backend = owner.store().backend();
        let mut cursor = None;
        let mut unmarked = BTreeSet::new();
        let prefix = queue.prefix();
        let uploads = format!("{prefix}uploads/");
        let mut report = GcReport::default();
        loop {
            let page = backend
                .list_page(&ctx, &prefix, cursor.as_deref(), 1000)
                .await?;
            for key in page.keys {
                if !managed(queue, &key) || live.contains(&key) {
                    continue;
                }
                if key.starts_with(&uploads) {
                    let Some(upload) = read_journal(backend, &ctx, &key).await? else {
                        continue;
                    };
                    validate_upload(queue, &key, &upload)?;
                    if upload.writer_epoch >= ctx.writer_epoch {
                        unmarked.remove(&upload.key);
                        live.insert(upload.key);
                        continue;
                    }
                }
                unmarked.insert(key);
                if unmarked.len() > config.max_objects {
                    self.unreferenced = None;
                    report.candidates = unmarked.len();
                    report.stopped = true;
                    return Ok(report);
                }
            }
            if page.next.is_none() {
                break;
            }
            if cursor == page.next {
                return Err(MetadataError::Corrupt(FormatError::InvalidRange));
            }
            cursor = page.next;
        }
        let mut current = BTreeMap::new();
        for key in unmarked {
            let head = match backend.head(&ctx, &key).await {
                Err(error) if error.kind == Kind::NotFound => continue,
                result => result?,
            };
            report.candidates += 1;
            let Some(total) = report
                .bytes
                .checked_add(head.size)
                .filter(|n| *n <= config.max_bytes)
            else {
                self.unreferenced = None;
                report.stopped = true;
                return Ok(report);
            };
            report.bytes = total;
            current.insert(key, head);
        }
        let previous = self
            .unreferenced
            .as_ref()
            .filter(|seen| seen.queue == queue);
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
            let pointer = crate::object_store::CurrentV1::for_checkpoint(&next)
                .map_err(MetadataError::Invalid)?;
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
