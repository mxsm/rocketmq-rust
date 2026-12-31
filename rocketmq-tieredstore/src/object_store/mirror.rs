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

//! Replicate durable local CQ entries independently of the send and reput lanes.
//! The WAL sampler never consults speculative offsets or the local file provider
//! when deciding how far the object copy has progressed.

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use super::backend::{CloudObjectBackend, RequestContext};
use super::backfill::{anchor, previous_batch, Backfill, ByteBudget, CoverageReport, CoverageTarget, QueueCoverage};
use super::cleanup::{CleanupConfig, CleanupSchedule, GcReport};
use super::fencing::{WriterId, WriterIdentity, WriterSession};
use super::metadata::{MetadataError, ObjectMetadataStore};
use super::policy::{ScopeRules, TieredDataScopePolicy};
use super::s3_config::S3StorageConfig;
use super::upload::{ChunkConfig, ChunkUploader};
use super::{DataScope, Profile, QueueCheckpointV1, QueueId};
use crate::dispatcher::local_source::{LocalMessage, LocalQueueSource};

/// The deployment supplies a persistent incarnation ID. On deletion, allocate
/// a new ID before allowing that topic name to be used for another queue.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct TopicBinding {
    pub topic_id: u64,
    pub queues: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ObjectStorageConfig {
    #[serde(default)]
    pub cleanup: CleanupConfig,
    #[serde(default)]
    pub backfill: Backfill,
    pub s3: Option<S3StorageConfig>,
    pub topics: BTreeMap<String, TopicBinding>,
    pub writer_epoch: u64,
    pub source_epoch: u64,
    pub policy_epoch: u64,
    #[serde(default)]
    pub data_scope: DataScope,
    #[serde(default)]
    pub rules: ScopeRules,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum MirrorError {
    InvalidConfiguration,
    Fenced,
    Unavailable,
    Gap,
    InvalidSource,
    PolicyMismatch,
}

impl fmt::Display for MirrorError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tiered object replication failed ({self:?})")
    }
}
impl std::error::Error for MirrorError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteProgress {
    pub target: Option<CoverageTarget>,
    pub first: u64,
    pub next: u64,
    pub source_end: u64,
    pub error: Option<MirrorError>,
}

type Lane = (String, i32);

#[derive(Default)]
struct State {
    published: BTreeMap<Lane, RemoteProgress>,
    retired: BTreeSet<String>,
    in_flight: BTreeMap<String, tokio_util::sync::CancellationToken>,
    /// Selected queues without a topic binding.
    unbound: usize,
    inventory_seen: bool,
}

/// Clones share the last confirmed remote snapshot. A bound queue without a sample always pins.
#[derive(Clone)]
pub struct MirrorStatus {
    policy: TieredDataScopePolicy,
    topics: Arc<BTreeMap<String, TopicBinding>>,
    state: Arc<RwLock<State>>,
}

impl MirrorStatus {
    /// Compare every configured queue to the current local boundary. Unknown
    /// offsets and unavailable input count against completeness.
    pub fn coverage(&self, source: &dyn LocalQueueSource) -> CoverageReport {
        // The WAL sampler supplies the complete Broker inventory, including
        // topics missing from the configured bindings. Unknown is never complete.
        let missing = {
            let state = self.state.read();
            state.unbound + usize::from(!state.inventory_seen)
        };
        let mut report = CoverageReport {
            queues: Vec::new(),
            missing,
            scope: self.policy.descriptor().data_scope,
        };
        for (topic, binding) in self.topics.iter() {
            let decision = self.policy.decide(topic);
            if !decision.uploads() {
                continue;
            }
            for id in 0..binding.queues as i32 {
                let entry = self
                    .progress(topic, id)
                    .zip(source.queue_range(topic, id))
                    .and_then(|(p, r)| QueueCoverage::from_source(topic, id, decision.reason().code(), p, r));
                match entry {
                    Some(q) => report.queues.push(q),
                    None => report.missing += 1,
                }
            }
        }
        report
    }
    pub fn progress(&self, topic: &str, id: i32) -> Option<RemoteProgress> {
        self.state.read().published.get(&(topic.to_owned(), id)).copied()
    }

    pub fn permits_read(&self, topic: &str) -> bool {
        self.policy.decide(topic).allows_read() && !self.state.read().retired.contains(topic)
    }

    pub fn retire(&self, topic: &str) {
        let mut state = self.state.write();
        if self.topics.contains_key(topic) {
            state.retired.insert(topic.to_owned());
            if let Some(token) = state.in_flight.remove(topic) {
                token.cancel();
            }
            state.published.retain(|(name, _), _| name != topic);
        }
    }

    fn bound(&self, topic: &str, id: i32) -> bool {
        self.topics
            .get(topic)
            .is_some_and(|binding| u32::try_from(id).is_ok_and(|id| id < binding.queues))
    }

    /// Refresh from the same queue inventory used by the local WAL sampler.
    pub fn observe_inventory<'a>(&self, queues: impl Iterator<Item = (&'a str, i32)>) {
        let mut unbound = queues
            .filter(|(name, id)| !self.bound(name, *id) && self.policy.decide(name).uploads())
            .peekable();
        let example = unbound.peek().map(|(topic, _)| *topic);
        let count = unbound.count();
        let known = {
            let mut state = self.state.write();
            state.inventory_seen = true;
            std::mem::replace(&mut state.unbound, count)
        };
        if let Some(topic) = example.filter(|_| count != known) {
            tracing::warn!(
                queues = count,
                topic,
                "queues without a binding in objectStorage.topics are not copied to object storage"
            );
        }
    }

    /// Selected queues that are not copied because no topic binding covers them.
    pub fn unbound_queues(&self) -> usize {
        self.state.read().unbound
    }

    /// Whether every bound queue is copied without an error.
    pub fn ready(&self) -> bool {
        let state = self.state.read();
        self.topics.iter().all(|(topic, binding)| {
            !self.policy.decide(topic).uploads()
                || (!state.retired.contains(topic)
                    && (0..binding.queues).all(|id| {
                        state
                            .published
                            .get(&(topic.clone(), id as i32))
                            .is_some_and(|p| p.error.is_none())
                    }))
        })
    }

    /// Merge this offset with the other retention owners. A queue that is never
    /// copied, because its topic has no binding or a retired one, protects
    /// nothing. A bound queue protects the whole log until its first copy.
    pub fn protected_offset(&self, source: &dyn LocalQueueSource, topic: &str, id: i32) -> Option<u64> {
        if !self.bound(topic, id) || !self.policy.decide(topic).uploads() || self.state.read().retired.contains(topic) {
            return None;
        }
        let Some(progress) = self.progress(topic, id) else {
            return Some(0);
        };
        let Some(range) = source.queue_range(topic, id) else {
            return Some(0);
        };
        let historical = progress
            .target
            .map(|t| {
                t.requested
                    .max(t.retention_floor.unwrap_or(0))
                    .max(range.min_offset.max(0) as u64)
            })
            .filter(|start| *start < progress.first);
        let Ok(cursor) = i64::try_from(historical.unwrap_or(progress.next)) else {
            return Some(0);
        };
        if cursor < range.min_offset || cursor > range.max_offset || range.min_offset < 0 {
            return Some(0);
        }
        if cursor == range.max_offset {
            return None;
        }
        let units = source.read_units(topic, id, cursor, 1);
        match units.as_deref() {
            Ok([unit]) if unit.queue_offset == cursor && unit.size > 0 && unit.commit_log_offset >= 0 => {
                Some(unit.commit_log_offset as u64)
            }
            _ => Some(0),
        }
    }
}

/// Queue entries read at once. A turn repeats this until its budget is used.
pub(super) const COPY_WINDOW: usize = 256;
/// Time per round for orphan scans and missing indexes. The uploads of all
/// queues wait for it.
const MAINTENANCE_TIME: Duration = Duration::from_millis(500);
/// Pause before a queue tries to add a missing index again after a failure.
const INDEX_RETRY: Duration = Duration::from_secs(60);
/// A scan of a long history holds the hashes of its live keys between rounds.
const MAX_SCANS: usize = 8;
/// Idle sessions kept open. Lanes with a partial chunk are always kept.
const OPEN_LANES: usize = 1024;

/// The owner drives this from a cancellable task, never from the send path.
/// Dropping the task discards pending buffers. The remote watermark is the
/// restart cursor, so the unconfirmed suffix remains pinned and is replayed.
pub struct ObjectMirror<B> {
    store: ObjectMetadataStore<B>,
    status: MirrorStatus,
    writer: WriterIdentity,
    config: ObjectStorageConfig,
    chunk: ChunkConfig,
    lanes: Vec<(Lane, QueueId)>,
    active: BTreeMap<Lane, ChunkUploader<B>>,
    /// Partial chunks held by the parked lanes, in bytes.
    buffered: usize,
    cleanup: BTreeMap<Lane, CleanupSchedule>,
    /// Lanes with an unfinished scan.
    scans: BTreeSet<Lane>,
    /// Lanes that wait after a failed attempt to add an index.
    index_retry: BTreeMap<Lane, Instant>,
    /// Maintenance time left in this round.
    spare: Duration,
    budget: ByteBudget,

    refresh: BTreeMap<Lane, Instant>,
}

fn metadata_error(error: MetadataError) -> MirrorError {
    match error {
        MetadataError::Fenced | MetadataError::Conflict => MirrorError::Fenced,
        _ => MirrorError::Unavailable,
    }
}

fn upload_error(error: super::upload::UploadError) -> MirrorError {
    use super::upload::UploadError;
    match error {
        UploadError::Metadata(reason) => metadata_error(reason),
        UploadError::Position | UploadError::Record(_) => MirrorError::InvalidSource,
        _ => MirrorError::InvalidConfiguration,
    }
}

impl<B: CloudObjectBackend> ObjectMirror<B> {
    /// # Errors
    /// Rejects ambiguous topic ownership, invalid policies and missing epochs.
    pub fn new(
        backend: B,
        cluster: &str,
        broker: &str,
        config: ObjectStorageConfig,
        chunk: ChunkConfig,
    ) -> Result<Self, MirrorError> {
        let bad = MirrorError::InvalidConfiguration;
        if !config.cleanup.valid()
            || config.topics.is_empty()
            || config.writer_epoch == 0
            || config.source_epoch == 0
            || config.policy_epoch == 0
            || chunk.target_size == 0
            || chunk.max_delay.is_zero()
            || chunk.part_size == 0
        {
            return Err(bad);
        }
        let policy = TieredDataScopePolicy::from_scope(cluster, broker, config.data_scope, config.rules.clone())
            .map_err(|_| bad)?;
        let mut ids = BTreeSet::new();
        let mut lanes = Vec::new();
        for (name, topic) in &config.topics {
            if name.trim().is_empty()
                || !ids.insert(topic.topic_id)
                || topic.queues == 0
                || topic.queues > 65536
                || topic.topic_id == 0
                || (chunk.index_enabled && i32::try_from(topic.topic_id).is_err())
            {
                return Err(bad);
            }
            if !policy.decide(name).uploads() {
                continue;
            }
            for id in 0..topic.queues as i32 {
                let queue = QueueId::new(cluster, broker, topic.topic_id, id).map_err(|_| bad)?;
                lanes.push(((name.clone(), id), queue));
            }
        }
        let status = MirrorStatus {
            policy,
            topics: Arc::new(config.topics.clone()),
            state: Arc::default(),
        };
        Ok(Self {
            store: ObjectMetadataStore::new(backend).map_err(metadata_error)?,
            status,
            writer: WriterId::fresh().into(),
            config,
            chunk,
            lanes,
            active: BTreeMap::new(),
            buffered: 0,
            cleanup: BTreeMap::new(),
            scans: BTreeSet::new(),
            index_retry: BTreeMap::new(),
            spare: MAINTENANCE_TIME,
            budget: ByteBudget::default(),
            refresh: BTreeMap::new(),
        })
    }

    /// Continue the terms of earlier processes of the same store. Without
    /// this, every start needs a higher writer epoch.
    pub fn with_writer(mut self, writer: WriterIdentity) -> Self {
        self.writer = writer;
        self
    }

    pub fn metadata_store(&self) -> &ObjectMetadataStore<B> {
        &self.store
    }
    pub fn status(&self) -> MirrorStatus {
        self.status.clone()
    }

    pub fn writer_epoch(&self) -> u64 {
        self.config.writer_epoch
    }

    /// Sample locally available but unpublished messages and the latest GC
    /// inventory. Unavailable or retired source queues contribute no backlog.
    /// The health and coverage reports remain authoritative for missing input.
    pub fn sample_metrics(&self, source: &dyn LocalQueueSource) {
        let mut backlog = 0_u64;
        for (lane, _) in &self.lanes {
            let progress = {
                let state = self.status.state.read();
                if state.retired.contains(&lane.0) {
                    continue;
                }
                state.published.get(lane).copied()
            };
            let Some(range) = source.queue_range(&lane.0, lane.1) else {
                continue;
            };
            let (Ok(min), Ok(end)) = (u64::try_from(range.min_offset), u64::try_from(range.max_offset)) else {
                continue;
            };
            let live = end.saturating_sub(progress.map_or(min, |p| p.next.max(min)));
            let history = progress.map_or(0, |p| {
                p.target.map_or(0, |t| {
                    let from = min.max(t.requested).max(t.retention_floor.unwrap_or(0));
                    p.first.min(end).saturating_sub(from)
                })
            });
            backlog = backlog.saturating_add(live).saturating_add(history);
        }
        let orphans = self
            .cleanup
            .values()
            .filter_map(CleanupSchedule::report)
            .fold(0_u64, |total, report| total.saturating_add(report.candidates as u64));
        self.store
            .backend()
            .record_event(super::backend::ObjectStoreEvent::Inventory { backlog, orphans });
    }

    pub fn cleanup_report(&self, topic: &str, id: i32) -> Option<&GcReport> {
        self.cleanup
            .get(&(topic.to_owned(), id))
            .and_then(CleanupSchedule::report)
    }

    pub fn queue_count(&self) -> usize {
        self.lanes.len()
    }

    pub fn discard_buffers(&mut self) {
        self.active.clear();
        self.buffered = 0;
        self.refresh.clear();
        self.status.state.write().published.clear();
    }

    fn checkout(&mut self, lane: &Lane) -> Option<ChunkUploader<B>> {
        let uploader = self.active.remove(lane)?;
        self.buffered = self.buffered.saturating_sub(uploader.buffered_bytes());
        Some(uploader)
    }

    fn park(&mut self, lane: Lane, uploader: ChunkUploader<B>) {
        self.buffered = self.buffered.saturating_add(uploader.buffered_bytes());
        self.active.insert(lane, uploader);
    }

    /// Run the cleanup that is due, within the maintenance time of this round.
    async fn maintain(
        &mut self,
        ctx: &RequestContext,
        lane: &Lane,
        owner: &mut WriterSession<B>,
        now_ms: u64,
        retired: bool,
    ) -> Result<(), MirrorError> {
        let time = if self.scans.contains(lane) || self.scans.len() < MAX_SCANS {
            self.spare
        } else {
            Duration::ZERO
        };
        let schedule = self.cleanup.entry(lane.clone()).or_default();
        let started = Instant::now();
        let result = schedule
            .tick_for(ctx, owner, now_ms, &self.config.cleanup, retired, time)
            .await;
        self.spare = self.spare.saturating_sub(started.elapsed());
        if schedule.scanning() {
            self.scans.insert(lane.clone());
        } else {
            self.scans.remove(lane);
        }
        result.map(|_| ()).map_err(metadata_error)
    }

    /// Index the oldest published chunks that have no index. They can come from
    /// a period without the message index. Returns false if the uploader must be
    /// reopened. A failure delays only the index, never the records.
    async fn add_indexes(&mut self, ctx: &RequestContext, lane: &Lane, uploader: &mut ChunkUploader<B>) -> bool {
        let started = Instant::now();
        if !self.chunk.index_enabled
            || uploader.deadline().is_some()
            || uploader.publication().deletion().is_some()
            || self.index_retry.get(lane).is_some_and(|due| *due > started)
        {
            return true;
        }
        self.index_retry.remove(lane);
        let mut added = 0;
        // Two per turn, so that a queue which publishes one chunk per turn
        // still catches up.
        while !self.spare.is_zero() && (added < 2 || started.elapsed() < self.spare) {
            match uploader.index_next(ctx).await {
                Ok(true) => added += 1,
                Ok(false) => break,
                Err(error) => {
                    tracing::warn!(%error, queue_id = lane.1, "tiered index of a published chunk is delayed");
                    self.index_retry.insert(lane.clone(), started + INDEX_RETRY);
                    return false;
                }
            }
        }
        if added > 0 {
            self.spare = self.spare.saturating_sub(started.elapsed());
        }
        true
    }

    async fn acquire(
        &mut self,
        ctx: &RequestContext,
        lane: &Lane,
        queue: QueueId,
        source: &dyn LocalQueueSource,
        now: u64,
    ) -> Result<ChunkUploader<B>, MirrorError> {
        let descriptor = self.status.policy.descriptor();
        let range = source.queue_range(&lane.0, lane.1);
        let target = range
            .map(|range| self.config.backfill.plan(source, &lane.0, lane.1, range, now))
            .transpose()?;
        // Begin at the confirmed cutover. Historical records below it are
        // prepended with separate credit, independently of live publication.
        let first = target.map_or(0, |t| t.barrier);
        let physical = range
            .map(|r| anchor(source, &lane.0, lane.1, r, first))
            .transpose()?
            .unwrap_or_default();
        let initial = QueueCheckpointV1 {
            queue,
            profile: Profile {
                data_scope: descriptor.data_scope,
                ..Profile::default()
            },
            policy_epoch: self.config.policy_epoch,
            policy_sha256: descriptor.policy_sha256,
            writer_id: self.writer.id().digest(),
            writer_epoch: ctx.writer_epoch,
            source_epoch: self.config.source_epoch,
            previous: None,
            min_queue_offset: first,
            visible_queue_offset: first,
            source_commit_log_offset: physical,
            coverage: target,
            manifests: Vec::new(),
            index_generation: None,
            index_visible_queue_offset: 0,
            created_at_ms: now,
        };
        let mut owner = WriterSession::acquire_checked(&self.store, ctx, &self.writer, &initial, |cp| {
            let changed = cp.policy_sha256 != initial.policy_sha256 || cp.profile != initial.profile;
            cp.source_epoch == initial.source_epoch
                && cp.profile.storage_format == initial.profile.storage_format
                && cp.profile.upload_mode == initial.profile.upload_mode
                && cp.policy_epoch <= initial.policy_epoch
                && (!changed
                    || (cp.policy_epoch < initial.policy_epoch
                        && (cp.profile.data_scope != DataScope::RuleBased
                            || cp.manifests.is_empty()
                            || !self.status.permits_read(&lane.0))))
        })
        .await
        .map_err(|error| match error {
            MetadataError::Invalid(super::FormatError::Conflict) => MirrorError::PolicyMismatch,
            other => metadata_error(other),
        })?;
        // A sweep only allows an exact takeover. Finish its persisted work
        // before a policy or coverage update can publish a different snapshot.
        if matches!(owner.publication().deletion(), Some(super::DeletionV1::Sweep(_))) {
            self.cleanup
                .entry(lane.clone())
                .or_default()
                .tick(ctx, &mut owner, now, &self.config.cleanup, false)
                .await
                .map_err(metadata_error)?;
            if owner.publication().deletion().is_some() {
                return Err(MirrorError::Unavailable);
            }
        }
        let cp = owner.publication().checkpoint();
        if cp.source_epoch != initial.source_epoch {
            return Err(MirrorError::InvalidSource);
        }
        if initial.policy_epoch > cp.policy_epoch || (cp.coverage.is_none() && target.is_some()) {
            let mut next = owner.publication().successor();
            if cp.coverage.is_none() && cp.visible_queue_offset == 0 && cp.manifests.is_empty() && target.is_some() {
                next.min_queue_offset = first;
                next.visible_queue_offset = first;
                next.source_commit_log_offset = physical;
            }
            next.policy_epoch = initial.policy_epoch;
            next.policy_sha256 = initial.policy_sha256;
            next.profile = initial.profile;
            let floor = cp.coverage.and_then(|c| c.retention_floor);
            next.coverage = target
                .map(|mut t| {
                    t.retention_floor = floor;
                    t
                })
                .or(cp.coverage);
            owner.publish(ctx, &next).await.map_err(metadata_error)?;
        }
        ChunkUploader::open(ctx, owner, lane.0.clone(), self.chunk)
            .await
            .map_err(upload_error)
    }

    /// Drive one slot of a rotating sweep. Visit 0..queue_count() in order. Callers must discard buffers when
    /// a term ends, including a cancellation that interrupted this method.
    ///
    /// # Errors
    /// Reports missing data, an unavailable store, or a rejected publication.
    pub async fn pump(
        &mut self,
        ctx: &RequestContext,
        source: &dyn LocalQueueSource,
        slot: usize,
        now_ms: u64,
    ) -> Result<(), MirrorError> {
        let index = self
            .budget
            .lane(slot, self.lanes.len(), self.chunk.target_size.max(16 * 1024 * 1024))?;
        if slot == 0 {
            self.spare = MAINTENANCE_TIME;
        }
        let (lane, queue) = self.lanes[index].clone();
        if ctx.writer_epoch != self.writer_epoch() || ctx.cancellation.is_cancelled() {
            return Err(MirrorError::Fenced);
        }
        if self.status.state.read().retired.contains(&lane.0) {
            self.checkout(&lane);
            if !self.config.cleanup.delete_retired {
                return Err(MirrorError::Fenced);
            }
            // A retired queue may no longer have local source files. Load
            // only its existing remote incarnation, never create an empty one.
            use super::metadata::TieredRemoteMetadataStore;
            let Some(prior) = self.store.load(ctx, queue).await.map_err(metadata_error)? else {
                return Ok(());
            };
            let descriptor = self.status.policy.descriptor();
            let mut owner = WriterSession::acquire_checked(&self.store, ctx, &self.writer, prior.checkpoint(), |cp| {
                cp.source_epoch == self.config.source_epoch
                    && cp.policy_epoch == self.config.policy_epoch
                    && cp.policy_sha256 == descriptor.policy_sha256
            })
            .await
            .map_err(metadata_error)?;
            return self.maintain(ctx, &lane, &mut owner, now_ms, true).await;
        }
        let mut scoped = ctx.clone();
        scoped.cancellation = ctx.cancellation.child_token();
        {
            let mut state = self.status.state.write();
            if state.retired.contains(&lane.0) {
                return Err(MirrorError::Fenced);
            }
            state.in_flight.insert(lane.0.clone(), scoped.cancellation.clone());
        }
        let result = tokio::select! {
            biased;
            ()=scoped.cancellation.cancelled()=>Err(MirrorError::Fenced),
            result=self.replicate(&scoped,source,&lane,queue,now_ms)=>result,
        };
        self.status.state.write().in_flight.remove(&lane.0);
        if let Err(error) = result {
            // Discard any in-memory guesses after an ambiguous write. Reopen
            // CURRENT before the next local read. Do not advance on an error.
            self.checkout(&lane);
            self.refresh.remove(&lane);
            let mut state = self.status.state.write();
            if !state.retired.contains(&lane.0) {
                state
                    .published
                    .entry(lane)
                    .or_insert(RemoteProgress {
                        first: 0,
                        next: 0,
                        source_end: 0,
                        target: None,
                        error: None,
                    })
                    .error = Some(error);
            }
        }
        result
    }

    /// Collect the records right below the published minimum, up to one chunk
    /// or the credit for historical data.
    async fn history(
        &mut self,
        source: &dyn LocalQueueSource,
        (topic, id): &Lane,
        range: Range<u64>,
    ) -> Result<Vec<LocalMessage>, MirrorError> {
        let mut parts = Vec::new();
        let mut bytes = 0_usize;
        let mut end = range.end;
        while end > range.start && bytes < self.chunk.target_size {
            let part = previous_batch(source, topic, *id, range.start..end, &mut self.budget)?;
            let window = (end - range.start).min(COPY_WINDOW as u64);
            let complete = part.len() as u64 == window;
            end -= part.len() as u64;
            bytes += part.iter().map(|message| message.bytes.len()).sum::<usize>();
            parts.push(part);
            if !complete {
                break;
            }
            tokio::task::yield_now().await;
        }
        Ok(parts.into_iter().rev().flatten().collect())
    }

    async fn replicate(
        &mut self,
        ctx: &RequestContext,
        source: &dyn LocalQueueSource,
        lane: &Lane,
        queue: QueueId,
        now_ms: u64,
    ) -> Result<(), MirrorError> {
        let (topic, id) = lane;
        let range = source.queue_range(topic, *id);
        if range.is_some_and(|r| r.min_offset < 0 || r.max_offset < r.min_offset) {
            return Err(MirrorError::Gap);
        }
        let first = range.map_or(0, |r| r.min_offset as u64);
        // Avoid remote traffic on every idle tick. Poll ownership periodically,
        // and always reconcile immediately before resuming an evicted lane.
        let now = Instant::now();
        let expired = self.refresh.get(lane).is_none_or(|due| *due <= now);
        if !expired
            && !self.active.contains_key(lane)
            && self.status.progress(topic, *id).is_some_and(|p| {
                p.error.is_none()
                    && range.is_none_or(|r| {
                        p.next == r.max_offset as u64
                            && p.target
                                .is_some_and(|t| p.first <= t.requested.max(first).max(t.retention_floor.unwrap_or(0)))
                    })
            })
        {
            return Ok(());
        }
        if range.is_some()
            && self
                .active
                .get(lane)
                .is_some_and(|active| active.publication().checkpoint().coverage.is_none())
        {
            self.checkout(lane);
        }
        let mut uploader = match self.checkout(lane) {
            Some(mut active) => {
                if expired {
                    let before = active.publication().digest();
                    if active
                        .session_mut()
                        .refresh(ctx)
                        .await
                        .map_err(metadata_error)?
                        .digest()
                        != before
                    {
                        return Err(MirrorError::Fenced);
                    }
                }
                active
            }
            None => self.acquire(ctx, lane, queue, source, now_ms).await?,
        };
        if expired {
            self.refresh.insert(lane.clone(), now + Duration::from_secs(30));
        }
        if ctx.cancellation.is_cancelled() {
            return Err(MirrorError::Fenced);
        }
        // Maintenance needs an empty buffer. Publish a due chunk first, and end a
        // copy turn at a chunk boundary, so that a busy lane also reaches it.
        uploader.flush_due(ctx).await.map_err(upload_error)?;
        if uploader.deadline().is_none() {
            let base = uploader.publication().digest();
            self.maintain(ctx, lane, uploader.session_mut(), now_ms, false).await?;
            if matches!(uploader.publication().deletion(), Some(super::DeletionV1::Sweep(_))) {
                return Err(MirrorError::Unavailable);
            }
            if base != uploader.publication().digest() {
                uploader = ChunkUploader::open(ctx, uploader.into_session(), topic.clone(), self.chunk)
                    .await
                    .map_err(upload_error)?;
            }
        }
        let cursor = uploader.next_queue_offset();
        if let Some(range) = range {
            if cursor < first || cursor > range.max_offset as u64 {
                return Err(MirrorError::Gap);
            }
            // The byte budget bounds a turn, together with one published chunk.
            let base = uploader.publication().digest();
            'copy: while uploader.next_queue_offset() < range.max_offset as u64 {
                let units = source
                    .read_units(topic, *id, uploader.next_queue_offset() as i64, COPY_WINDOW)
                    .map_err(|_| MirrorError::InvalidSource)?;
                if units.is_empty() {
                    return Err(MirrorError::Gap);
                }
                for unit in units {
                    if unit.queue_offset < 0
                        || unit.queue_offset as u64 != uploader.next_queue_offset()
                        || unit.size <= 0
                        || unit.commit_log_offset < 0
                    {
                        return Err(MirrorError::Gap);
                    }
                    let end = unit
                        .commit_log_offset
                        .checked_add(i64::from(unit.size))
                        .ok_or(MirrorError::InvalidSource)?;
                    if end > source.upload_limit() || !self.budget.live(unit.size as usize) {
                        break 'copy;
                    }
                    let message = source
                        .read_message(&unit)
                        .map_err(|_| MirrorError::InvalidSource)?
                        .ok_or(MirrorError::Gap)?;
                    if message.unit != unit
                        || message.bytes.len() != unit.size as usize
                        || message.bytes.get(28..36) != Some(unit.commit_log_offset.to_be_bytes().as_slice())
                    {
                        return Err(MirrorError::InvalidSource);
                    }
                    if ctx.cancellation.is_cancelled() {
                        return Err(MirrorError::Fenced);
                    }
                    uploader
                        .append(ctx, &message.bytes, unit.tags_code)
                        .await
                        .map_err(upload_error)?;
                    if uploader.publication().digest() != base {
                        break 'copy;
                    }
                }
                // Local reads complete without waiting. Let other tasks run.
                tokio::task::yield_now().await;
            }
        }
        if ctx.cancellation.is_cancelled() {
            return Err(MirrorError::Fenced);
        }
        // Every lane fills its own chunk until the size or delay limit. Only a
        // shortage of buffer memory publishes a partial chunk earlier.
        let limit = self.chunk.target_size.saturating_mul(4);
        if self.buffered.saturating_add(uploader.buffered_bytes()) > limit {
            uploader.flush(ctx).await.map_err(upload_error)?;
        } else {
            uploader.flush_due(ctx).await.map_err(upload_error)?;
        }
        if let Some(target) = uploader.publication().checkpoint().coverage {
            let end = uploader.publication().checkpoint().min_queue_offset;
            let start = first.max(target.requested).max(target.retention_floor.unwrap_or(0));
            if start < end && range.is_some() && uploader.publication().deletion().is_none() {
                let records = self.history(source, lane, start..end).await?;
                if !records.is_empty() {
                    uploader.flush(ctx).await.map_err(upload_error)?;
                    uploader.prepend(ctx, &records).await.map_err(upload_error)?;
                }
            }
        }
        let cp = uploader.publication().checkpoint();
        let progress = RemoteProgress {
            first: cp.min_queue_offset,
            next: cp.visible_queue_offset,
            source_end: cp.source_commit_log_offset,
            target: cp.coverage,
            error: None,
        };
        {
            let mut state = self.status.state.write();
            if state.retired.contains(topic) || ctx.cancellation.is_cancelled() {
                return Err(MirrorError::Fenced);
            }
            state.published.insert(lane.clone(), progress);
        }
        if !self.add_indexes(ctx, lane, &mut uploader).await {
            return Ok(());
        }
        if uploader.deadline().is_some() || self.active.len() < OPEN_LANES {
            self.park(lane.clone(), uploader);
        }
        Ok(())
    }
}
