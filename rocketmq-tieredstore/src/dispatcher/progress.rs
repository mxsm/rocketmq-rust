// Copyright 2026 The RocketMQ Rust Authors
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

use std::collections::BTreeMap;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::RwLock;
use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::CursorAdvanceDisposition;
use rocketmq_store_api::DerivedCheckpoint;
use rocketmq_store_api::DerivedCursor;
use rocketmq_store_api::DerivedEngine;
use rocketmq_store_api::DerivedRecordId;
use rocketmq_store_api::StoreContractViolation;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use super::progress_persistence::PersistedTieredProgress;
use super::progress_persistence::TieredProgressPersistence;
use crate::config::TieredStoreConfig;
use crate::dispatcher::TieredDispatchRequest;
use crate::metadata::JsonMetadataStore;

/// Readiness state of the Tiered CommitLog-derived delivery path.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TieredDispatchReadiness {
    Healthy,
    RetryLedgerFull,
    RetryLedgerBytesExceeded,
    RetryLedgerExpired,
    ProgressPersistenceFailed,
    RetryPayloadUnavailable,
    CursorInvariantViolated,
    DispatcherFailed,
    Shutdown,
}

/// Bounded progress and WAL-pin snapshot exposed to readiness and alert owners.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TieredDispatchHealth {
    readiness: TieredDispatchReadiness,
    cursor: Option<DerivedCursor>,
    retry_count: usize,
    retry_source_bytes: u64,
    oldest_retry_age: Duration,
    oldest_failed_at_millis: Option<u64>,
    minimum_pinned_offset: Option<u64>,
    minimum_pinned_wal_segment: Option<u64>,
    persistence_failures: u64,
}

impl TieredDispatchHealth {
    pub(crate) const fn initial() -> Self {
        Self {
            readiness: TieredDispatchReadiness::Healthy,
            cursor: None,
            retry_count: 0,
            retry_source_bytes: 0,
            oldest_retry_age: Duration::ZERO,
            oldest_failed_at_millis: None,
            minimum_pinned_offset: None,
            minimum_pinned_wal_segment: Some(0),
            persistence_failures: 0,
        }
    }

    /// Returns whether intake may continue without violating a hard retry bound.
    pub const fn is_ready(&self) -> bool {
        matches!(self.readiness, TieredDispatchReadiness::Healthy)
    }

    /// Consecutive failed checkpoint writes, reset after a successful write.
    pub const fn persistence_failures(&self) -> u64 {
        self.persistence_failures
    }

    /// Returns the stable readiness/alert reason.
    pub const fn readiness(&self) -> TieredDispatchReadiness {
        self.readiness
    }

    /// Returns live dispatch progress. During a checkpoint error this falls back to the durable cursor.
    /// Only the durable cursor is used to release WAL segments.
    pub const fn cursor(&self) -> Option<DerivedCursor> {
        self.cursor
    }

    /// Returns the number of payload-free retry records.
    pub const fn retry_count(&self) -> usize {
        self.retry_count
    }

    /// Returns the source CommitLog bytes represented by retry records.
    pub const fn retry_source_bytes(&self) -> u64 {
        self.retry_source_bytes
    }

    /// Returns the age of the oldest retry record.
    pub const fn oldest_retry_age(&self) -> Duration {
        self.oldest_retry_age
    }

    /// Computes ledger age at the reader's timestamp without refreshing retry state.
    /// A clock before the first failure cannot establish an age.
    pub fn oldest_retry_age_at(&self, now_millis: u64) -> Option<Duration> {
        match self.oldest_failed_at_millis {
            Some(first) => now_millis.checked_sub(first).map(Duration::from_millis),
            None if self.retry_count == 0 => Some(Duration::ZERO),
            None => None,
        }
    }

    /// Returns the minimum physical offset that must remain available for retry.
    pub const fn minimum_pinned_offset(&self) -> Option<u64> {
        self.minimum_pinned_offset
    }

    /// Returns the base offset of the minimum source WAL segment that must remain pinned.
    pub const fn minimum_pinned_wal_segment(&self) -> Option<u64> {
        self.minimum_pinned_wal_segment
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize, PartialEq, Eq)]
pub(crate) struct TieredRetryEntry {
    source_epoch: u64,
    physical_offset: u64,
    length: u32,
    topic: String,
    queue_id: i32,
    queue_offset: i64,
    message_size: i32,
    tags_code: i64,
    store_timestamp: i64,
    keys: Option<String>,
    uniq_key: Option<String>,
    offset_id: Option<String>,
    sys_flag: i32,
    attempts: u32,
    first_failed_at_millis: u64,
    next_attempt_at_millis: u64,
}

impl TieredRetryEntry {
    fn new(
        record: DerivedRecordId,
        request: &TieredDispatchRequest,
        now_millis: u64,
        initial_backoff: Duration,
    ) -> Self {
        Self {
            source_epoch: record.source_epoch(),
            physical_offset: record.physical_offset(),
            length: record.length(),
            topic: request.topic.clone(),
            queue_id: request.queue_id,
            queue_offset: request.queue_offset,
            message_size: request.message_size,
            tags_code: request.tags_code,
            store_timestamp: request.store_timestamp,
            keys: request.keys.clone(),
            uniq_key: request.uniq_key.clone(),
            offset_id: request.offset_id.clone(),
            sys_flag: request.sys_flag,
            attempts: 1,
            first_failed_at_millis: now_millis,
            next_attempt_at_millis: now_millis.saturating_add(duration_millis(initial_backoff)),
        }
    }

    pub(crate) fn record(&self) -> Result<DerivedRecordId, StoreError> {
        DerivedRecordId::try_new(self.source_epoch, self.physical_offset, self.length)
            .map_err(|source| crate::error::state_corrupted_source(StoreOperation::Load, source))
    }

    pub(crate) fn request_with_body(&self, body: Bytes) -> TieredDispatchRequest {
        TieredDispatchRequest {
            topic: self.topic.clone(),
            queue_id: self.queue_id,
            queue_offset: self.queue_offset,
            commit_log_offset: i64::try_from(self.physical_offset).unwrap_or(i64::MAX),
            message_size: self.message_size,
            tags_code: self.tags_code,
            store_timestamp: self.store_timestamp,
            keys: self.keys.clone(),
            uniq_key: self.uniq_key.clone(),
            offset_id: self.offset_id.clone(),
            sys_flag: self.sys_flag,
            body: Some(body),
        }
    }

    pub(crate) const fn next_attempt_at_millis(&self) -> u64 {
        self.next_attempt_at_millis
    }

    fn bump(&mut self, now_millis: u64, initial: Duration, maximum: Duration) {
        self.attempts = self.attempts.saturating_add(1);
        let exponent = self.attempts.saturating_sub(1).min(31);
        let delay = duration_millis(initial)
            .saturating_mul(1_u64 << exponent)
            .min(duration_millis(maximum));
        self.next_attempt_at_millis = now_millis.saturating_add(delay);
    }
}

#[derive(Clone, Default)]
struct TieredProgressState {
    cursor: Option<DerivedCursor>,
    retries: BTreeMap<DerivedRecordId, TieredRetryEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RecordDisposition {
    Deliver,
    RetryPending,
    AlreadyCommitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetryLedgerRecordResult {
    Recorded,
    AlreadyCommitted,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RetryCapacityRejection {
    Entries,
    Bytes,
    Age,
}

pub(crate) struct TieredProgressTracker {
    source_epoch: u64,
    retry_max_entries: usize,
    retry_max_bytes: u64,
    retry_max_age: Duration,
    retry_backoff_initial: Duration,
    retry_backoff_max: Duration,
    source_wal_segment_size: u64,
    metadata: Arc<JsonMetadataStore>,
    durable: RwLock<Option<DerivedCursor>>,
    persistence: TieredProgressPersistence,
    state: Mutex<TieredProgressState>,
    health: Arc<RwLock<TieredDispatchHealth>>,
    loaded: AtomicBool,
    shutdown: CancellationToken,
    source_minimum: OnceLock<Box<dyn Fn() -> u64 + Send + Sync>>,
}

impl TieredProgressTracker {
    pub(crate) fn new(
        config: &TieredStoreConfig,
        health: Arc<RwLock<TieredDispatchHealth>>,
        task_group: TaskGroup,
        shutdown: CancellationToken,
        metadata: Arc<JsonMetadataStore>,
    ) -> Self {
        Self {
            source_epoch: config.source_epoch,
            retry_max_entries: config.retry_ledger_max_entries.max(1),
            retry_max_bytes: config.retry_ledger_max_bytes.max(1),
            retry_max_age: config.retry_ledger_max_age,
            retry_backoff_initial: config.retry_backoff_initial.max(Duration::from_millis(1)),
            retry_backoff_max: config.retry_backoff_max.max(config.retry_backoff_initial),
            source_wal_segment_size: config.source_wal_segment_size.max(1),
            metadata,
            durable: RwLock::new(None),
            persistence: TieredProgressPersistence::new(config.store_path_root_dir.clone(), task_group),
            state: Mutex::new(TieredProgressState::default()),
            health,
            loaded: AtomicBool::new(false),
            shutdown,
            source_minimum: OnceLock::new(),
        }
    }

    pub(crate) async fn load(&self, now_millis: u64) -> Result<(), StoreError> {
        if self
            .loaded
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Ok(());
        }
        let result = self.load_inner(now_millis).await;
        if result.is_err() {
            self.loaded.store(false, Ordering::Release);
        }
        result
    }

    async fn load_inner(&self, now_millis: u64) -> Result<(), StoreError> {
        let Some(persisted) = self.persistence.load().await? else {
            self.refresh_health(&TieredProgressState::default(), now_millis, None);
            return Ok(());
        };
        let checkpoint = DerivedCheckpoint::decode(&persisted.checkpoint, DerivedEngine::Tiered)
            .map_err(|source| crate::error::state_corrupted_source(StoreOperation::Load, source))?;
        let cursor = checkpoint.cursor();
        if cursor.source_epoch() != self.source_epoch {
            self.mark_unready(TieredDispatchReadiness::CursorInvariantViolated);
            tracing::error!(
                expected = self.source_epoch,
                actual = cursor.source_epoch(),
                "tiered source epoch changed"
            );
            return Ok(());
        }

        let mut retries = BTreeMap::new();
        for entry in persisted.retries {
            let record = entry.record()?;
            if record.source_epoch() != self.source_epoch || record.end_offset() > cursor.next_offset() {
                return Err(crate::error::state_corrupted(StoreOperation::Load));
            }
            if retries.insert(record, entry).is_some() {
                return Err(crate::error::state_corrupted(StoreOperation::Load));
            }
        }
        let state = TieredProgressState {
            cursor: Some(cursor),
            retries,
        };
        *self.durable.write() = Some(cursor);
        let readiness = self.health_readiness(&state, now_millis);
        self.refresh_health(&state, now_millis, readiness);
        *self.state.lock().await = state;
        Ok(())
    }

    pub(crate) fn register_source(&self, minimum: impl Fn() -> u64 + Send + Sync + 'static) -> Result<(), StoreError> {
        self.source_minimum
            .set(Box::new(minimum))
            .map_err(|_| crate::error::request_invalid(StoreOperation::Start))
    }

    // A forced deletion can retire an older retry even if the reader is
    // already caught up or paused on a full ledger. Do not skip queued data.
    pub(crate) async fn retire_missing_retries(&self, now: u64) -> Result<(), StoreError> {
        let Some(minimum) = self.source_minimum.get() else {
            return Ok(());
        };
        let (Some(pin), Some(cursor)) = ({
            let health = self.health.read();
            (health.minimum_pinned_offset(), health.cursor())
        }) else {
            return Ok(());
        };
        let floor = minimum().min(cursor.next_offset());
        if pin < floor {
            self.resume_at(floor, now).await?;
        }
        Ok(())
    }

    pub(crate) async fn initialize(&self, start: u64, now: u64) -> Result<u64, StoreError> {
        let mut state = self.state.lock().await;
        if let Some(cursor) = state.cursor {
            return Ok(cursor.next_offset());
        }
        let candidate = TieredProgressState {
            cursor: Some(DerivedCursor::restore(self.source_epoch, start)),
            retries: BTreeMap::new(),
        };
        self.persist_candidate(&candidate).await?;
        *state = candidate;
        self.refresh_health(&state, now, None);
        Ok(start)
    }

    pub(crate) async fn resume_at(&self, minimum: u64, now: u64) -> Result<(), StoreError> {
        let mut state = self.state.lock().await;
        let start = state.cursor.map_or(0, |cursor| cursor.next_offset());
        let mut candidate = state.clone();
        candidate
            .retries
            .retain(|record, _| record.physical_offset() >= minimum);
        if start >= minimum && candidate.retries.len() == state.retries.len() {
            return Ok(());
        }
        let lost_retries = state.retries.len() - candidate.retries.len();
        let gap_start = state
            .retries
            .keys()
            .map(|record| record.physical_offset())
            .min()
            .unwrap_or(start)
            .min(start);
        tracing::warn!(
            start = gap_start,
            end = minimum,
            lost_retries,
            "local CommitLog expired before tiered upload"
        );
        candidate.cursor = Some(DerivedCursor::restore(self.source_epoch, start.max(minimum)));
        self.persist_candidate(&candidate).await?;
        *state = candidate;
        self.refresh_health(&state, now, self.health_readiness(&state, now));
        Ok(())
    }

    pub(crate) fn persistence_failed(&self) -> bool {
        self.health.read().readiness == TieredDispatchReadiness::ProgressPersistenceFailed
    }

    pub(crate) async fn destroy(&self) -> Result<(), StoreError> {
        self.persistence.destroy().await?;
        *self.durable.write() = None;
        let state = TieredProgressState::default();
        *self.state.lock().await = state.clone();
        self.refresh_health(&state, 0, None);
        self.loaded.store(false, Ordering::Release);
        Ok(())
    }

    pub(crate) async fn drain_pending_writes(&self) -> Result<(), StoreError> {
        self.persistence.drain().await
    }

    pub(crate) const fn retry_poll_interval(&self) -> Duration {
        self.retry_backoff_initial
    }

    pub(crate) async fn classify(&self, record: DerivedRecordId) -> Result<RecordDisposition, StoreError> {
        self.validate_epoch(record)?;
        let state = self.state.lock().await;
        if state.retries.contains_key(&record) {
            return Ok(RecordDisposition::RetryPending);
        }
        let Some(cursor) = state.cursor else {
            return Ok(RecordDisposition::Deliver);
        };
        match cursor.prepare(record).map_err(|source| {
            self.mark_unready(TieredDispatchReadiness::CursorInvariantViolated);
            tiered_contract(StoreOperation::AppendDerived, source)
        })? {
            CursorAdvanceDisposition::AlreadyCommitted => Ok(RecordDisposition::AlreadyCommitted),
            CursorAdvanceDisposition::Advance(_) => Ok(RecordDisposition::Deliver),
        }
    }

    pub(crate) async fn record_success(&self, record: DerivedRecordId, now_millis: u64) -> Result<(), StoreError> {
        self.validate_epoch(record)?;
        let mut state_guard = self.state.lock().await;
        let mut candidate = state_guard.clone();
        let current = candidate
            .cursor
            .unwrap_or_else(|| DerivedCursor::restore(record.source_epoch(), record.physical_offset()));
        match current.prepare(record).map_err(|source| {
            self.mark_unready(TieredDispatchReadiness::CursorInvariantViolated);
            tiered_contract(StoreOperation::AppendDerived, source)
        })? {
            CursorAdvanceDisposition::AlreadyCommitted => {
                if candidate.retries.remove(&record).is_none() {
                    return Ok(());
                }
            }
            CursorAdvanceDisposition::Advance(advance) => {
                candidate.cursor = Some(advance.next_cursor());
                candidate.retries.remove(&record);
            }
        }
        if state_guard.retries.len() != candidate.retries.len() {
            self.persist_candidate(&candidate).await?;
        }
        *state_guard = candidate;
        self.refresh_health(
            &state_guard,
            now_millis,
            self.health_readiness(&state_guard, now_millis),
        );
        Ok(())
    }

    pub(crate) async fn record_failure(
        &self,
        record: DerivedRecordId,
        request: &TieredDispatchRequest,
        now_millis: u64,
    ) -> Result<Result<RetryLedgerRecordResult, RetryCapacityRejection>, StoreError> {
        self.validate_epoch(record)?;
        let mut state_guard = self.state.lock().await;
        let mut candidate = state_guard.clone();
        let current = candidate
            .cursor
            .unwrap_or_else(|| DerivedCursor::restore(record.source_epoch(), record.physical_offset()));
        let advance = match current.prepare(record).map_err(|source| {
            self.mark_unready(TieredDispatchReadiness::CursorInvariantViolated);
            tiered_contract(StoreOperation::AppendDerived, source)
        })? {
            CursorAdvanceDisposition::AlreadyCommitted => {
                if !candidate.retries.contains_key(&record) {
                    return Ok(Ok(RetryLedgerRecordResult::AlreadyCommitted));
                }
                None
            }
            CursorAdvanceDisposition::Advance(advance) => Some(advance),
        };

        match candidate.retries.get_mut(&record) {
            Some(entry) => entry.bump(now_millis, self.retry_backoff_initial, self.retry_backoff_max),
            None => {
                candidate.retries.insert(
                    record,
                    TieredRetryEntry::new(record, request, now_millis, self.retry_backoff_initial),
                );
            }
        }
        if let Some(advance) = advance {
            candidate.cursor = Some(advance.next_cursor());
        }
        if let Some(readiness) = self.capacity_violation(&candidate, now_millis) {
            let capacity = if readiness == TieredDispatchReadiness::RetryLedgerFull {
                RetryCapacityRejection::Entries
            } else if readiness == TieredDispatchReadiness::RetryLedgerBytesExceeded {
                RetryCapacityRejection::Bytes
            } else if readiness == TieredDispatchReadiness::RetryLedgerExpired {
                RetryCapacityRejection::Age
            } else {
                return Err(crate::error::internal_failure(StoreOperation::AppendDerived));
            };
            self.refresh_health(
                &state_guard,
                now_millis,
                self.health_readiness(&state_guard, now_millis),
            );
            return Ok(Err(capacity));
        }

        self.persist_candidate(&candidate).await?;
        *state_guard = candidate.clone();
        self.refresh_health(&candidate, now_millis, self.health_readiness(&candidate, now_millis));
        Ok(Ok(RetryLedgerRecordResult::Recorded))
    }

    pub(crate) async fn has_earlier_retry(&self, request: &TieredDispatchRequest) -> bool {
        self.state.lock().await.retries.values().any(|retry| {
            retry.queue_id == request.queue_id
                && retry.topic == request.topic
                && retry.queue_offset < request.queue_offset
        })
    }

    pub(crate) async fn due_retries(&self, now_millis: u64) -> Vec<TieredRetryEntry> {
        let state = self.state.lock().await;
        let mut due = state
            .retries
            .values()
            .filter(|entry| entry.next_attempt_at_millis() <= now_millis)
            .cloned()
            .collect::<Vec<_>>();
        due.sort_by_key(|entry| (entry.next_attempt_at_millis, entry.topic.clone(), entry.queue_id));
        due
    }

    pub(crate) async fn record_retry_failure(
        &self,
        record: DerivedRecordId,
        now_millis: u64,
    ) -> Result<(), StoreError> {
        let mut state_guard = self.state.lock().await;
        let Some(_) = state_guard.retries.get(&record) else {
            return Ok(());
        };
        let mut candidate = state_guard.clone();
        if let Some(entry) = candidate.retries.get_mut(&record) {
            entry.bump(now_millis, self.retry_backoff_initial, self.retry_backoff_max);
        }
        self.persist_candidate(&candidate).await?;
        *state_guard = candidate.clone();
        self.refresh_health(&candidate, now_millis, self.health_readiness(&candidate, now_millis));
        Ok(())
    }

    pub(crate) async fn record_retry_success(
        &self,
        record: DerivedRecordId,
        now_millis: u64,
    ) -> Result<(), StoreError> {
        let mut state_guard = self.state.lock().await;
        if !state_guard.retries.contains_key(&record) {
            return Ok(());
        }
        let mut candidate = state_guard.clone();
        candidate.retries.remove(&record);
        self.persist_candidate(&candidate).await?;
        *state_guard = candidate.clone();
        self.refresh_health(&candidate, now_millis, self.health_readiness(&candidate, now_millis));
        Ok(())
    }

    pub(crate) fn mark_unready(&self, readiness: TieredDispatchReadiness) {
        self.health.write().readiness = readiness;
    }

    pub(crate) fn mark_unready_if_healthy(&self, readiness: TieredDispatchReadiness) {
        let mut health = self.health.write();
        if health.readiness == TieredDispatchReadiness::Healthy {
            health.readiness = readiness;
        }
    }

    pub(crate) fn hard_backpressure(&self) -> bool {
        matches!(
            self.health.read().readiness,
            TieredDispatchReadiness::RetryLedgerFull
                | TieredDispatchReadiness::RetryLedgerBytesExceeded
                | TieredDispatchReadiness::RetryLedgerExpired
        )
    }

    pub(crate) async fn flush(&self) -> Result<(), StoreError> {
        let state = self.state.lock().await;
        if state.cursor == *self.durable.read() {
            return self.metadata.flush_metadata().await;
        }
        self.persist_candidate(&state).await?;
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(duration_millis)
            .unwrap_or_default();
        self.refresh_health(&state, now, self.health_readiness(&state, now));
        Ok(())
    }

    async fn persist_candidate(&self, candidate: &TieredProgressState) -> Result<(), StoreError> {
        let Some(cursor) = candidate.cursor else {
            return Ok(());
        };
        let persisted = PersistedTieredProgress {
            checkpoint: DerivedCheckpoint::new(DerivedEngine::Tiered, cursor).encode().to_vec(),
            retries: candidate.retries.values().cloned().collect(),
        };
        // Retry the very same checkpoint without repeating the provider write.
        // The published cursor and pin stay at their last durable values.
        let mut delay = self.retry_backoff_initial;
        loop {
            // Holding the asynchronous state mutex fixes the cursor before
            // any provider sync. Later dispatches cannot overtake this snapshot.
            let write = async {
                self.metadata.flush_metadata().await?;
                self.persistence.persist(&persisted).await
            };
            let Err(error) = write.await else {
                *self.durable.write() = Some(cursor);
                return Ok(());
            };
            {
                let durable = *self.durable.read();
                let mut health = self.health.write();
                health.cursor = durable;
                health.readiness = TieredDispatchReadiness::ProgressPersistenceFailed;
                health.persistence_failures = health.persistence_failures.saturating_add(1);
            }
            tokio::select! {
                _ = self.shutdown.cancelled() => return Err(error),
                _ = tokio::time::sleep(delay) => {}
            }
            delay = delay.saturating_mul(2).min(self.retry_backoff_max);
        }
    }

    pub(crate) fn validate_epoch(&self, record: DerivedRecordId) -> Result<(), StoreError> {
        if record.source_epoch() == self.source_epoch {
            return Ok(());
        }
        self.mark_unready(TieredDispatchReadiness::CursorInvariantViolated);
        Err(crate::error::request_invalid(StoreOperation::AppendDerived))
    }

    fn capacity_violation(&self, state: &TieredProgressState, now_millis: u64) -> Option<TieredDispatchReadiness> {
        if state.retries.len() > self.retry_max_entries {
            return Some(TieredDispatchReadiness::RetryLedgerFull);
        }
        if retry_source_bytes(&state.retries) > self.retry_max_bytes {
            return Some(TieredDispatchReadiness::RetryLedgerBytesExceeded);
        }
        let oldest_age = oldest_retry_age(&state.retries, now_millis);
        if oldest_age > self.retry_max_age {
            return Some(TieredDispatchReadiness::RetryLedgerExpired);
        }
        None
    }

    fn health_readiness(&self, state: &TieredProgressState, now_millis: u64) -> Option<TieredDispatchReadiness> {
        if state.retries.len() >= self.retry_max_entries {
            return Some(TieredDispatchReadiness::RetryLedgerFull);
        }
        if retry_source_bytes(&state.retries) >= self.retry_max_bytes {
            return Some(TieredDispatchReadiness::RetryLedgerBytesExceeded);
        }
        let oldest_age = oldest_retry_age(&state.retries, now_millis);
        if oldest_age > self.retry_max_age {
            return Some(TieredDispatchReadiness::RetryLedgerExpired);
        }
        None
    }

    fn refresh_health(&self, state: &TieredProgressState, now_millis: u64, readiness: Option<TieredDispatchReadiness>) {
        let minimum_pinned_offset = state.retries.keys().map(|record| record.physical_offset()).min();
        let cursor_offset = self.durable.read().map_or(0, |cursor| cursor.next_offset());
        let pin = minimum_pinned_offset.map_or(cursor_offset, |retry| retry.min(cursor_offset));
        let minimum_pinned_wal_segment = Some(pin / self.source_wal_segment_size * self.source_wal_segment_size);
        let oldest_failed_at_millis = state.retries.values().map(|entry| entry.first_failed_at_millis).min();
        let mut health = self.health.write();
        let readiness = if health.readiness == TieredDispatchReadiness::CursorInvariantViolated {
            TieredDispatchReadiness::CursorInvariantViolated
        } else {
            readiness.unwrap_or(TieredDispatchReadiness::Healthy)
        };
        *health = TieredDispatchHealth {
            readiness,
            cursor: state.cursor,
            retry_count: state.retries.len(),
            retry_source_bytes: retry_source_bytes(&state.retries),
            oldest_retry_age: Duration::from_millis(
                oldest_failed_at_millis.map_or(0, |first| now_millis.saturating_sub(first)),
            ),
            oldest_failed_at_millis,
            minimum_pinned_offset,
            minimum_pinned_wal_segment,
            persistence_failures: 0,
        };
    }
}

fn tiered_contract(operation: StoreOperation, source: StoreContractViolation) -> StoreError {
    crate::error::source_error(&rocketmq_error::STORAGE_REQUEST_INVALID, operation, source)
}

fn retry_source_bytes(retries: &BTreeMap<DerivedRecordId, TieredRetryEntry>) -> u64 {
    retries
        .keys()
        .map(|record| u64::from(record.length()))
        .fold(0_u64, u64::saturating_add)
}

fn oldest_retry_age(retries: &BTreeMap<DerivedRecordId, TieredRetryEntry>, now_millis: u64) -> Duration {
    retries
        .values()
        .map(|entry| now_millis.saturating_sub(entry.first_failed_at_millis))
        .max()
        .map(Duration::from_millis)
        .unwrap_or(Duration::ZERO)
}

fn duration_millis(duration: Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use super::*;

    #[tokio::test]
    async fn forced_expiry_releases_an_unreadable_retry_without_rewinding_the_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let config = TieredStoreConfig {
            store_path_root_dir: dir.path().into(),
            retry_ledger_max_entries: 1,
            source_wal_segment_size: 16,
            ..TieredStoreConfig::default()
        };
        let runtime = rocketmq_runtime::RuntimeContext::from_current("tiered-retire-retry");
        let health = Arc::new(RwLock::new(TieredDispatchHealth::initial()));
        let tracker = TieredProgressTracker::new(
            &config,
            health.clone(),
            runtime.root_group().clone(),
            CancellationToken::new(),
            Arc::new(JsonMetadataStore::new(Arc::new(config.clone()))),
        );
        let request = TieredDispatchRequest {
            topic: "A".into(),
            queue_id: 0,
            queue_offset: 0,
            commit_log_offset: 0,
            message_size: 16,
            tags_code: 0,
            store_timestamp: 1,
            keys: None,
            uniq_key: None,
            offset_id: None,
            sys_flag: 0,
            body: Some(Bytes::from_static(&[0; 16])),
        };
        tracker
            .record_failure(DerivedRecordId::try_new(0, 0, 16).unwrap(), &request, 1)
            .await
            .unwrap()
            .unwrap();
        assert!(tracker.hard_backpressure());
        assert_eq!(health.read().minimum_pinned_wal_segment(), Some(0));
        tracker.register_source(|| 32).unwrap();
        tracker.retire_missing_retries(2).await.unwrap();
        assert!(health.read().is_ready());
        assert_eq!(health.read().retry_count(), 0);
        assert_eq!(health.read().cursor().unwrap().next_offset(), 16);
        assert_eq!(health.read().minimum_pinned_wal_segment(), Some(16));
        tracker.resume_at(32, 3).await.unwrap();
        assert_eq!(health.read().minimum_pinned_wal_segment(), Some(32));

        let overlap = DerivedRecordId::try_new(0, 28, 8).unwrap();
        assert!(tracker.classify(overlap).await.is_err());
        assert_eq!(
            health.read().readiness(),
            TieredDispatchReadiness::CursorInvariantViolated
        );
        assert_eq!(health.read().cursor().unwrap().next_offset(), 32);
    }

    #[test]
    fn derived_checkpoint_contract_remains_a_typed_source() {
        let error = DerivedCheckpoint::decode(&[], DerivedEngine::Tiered)
            .map_err(|source| tiered_contract(StoreOperation::Load, source))
            .expect_err("an empty checkpoint must fail");

        assert!(error
            .source()
            .and_then(|source| source.downcast_ref::<StoreContractViolation>())
            .is_some());
    }

    #[test]
    fn persisted_retry_record_violation_is_load_corruption_with_typed_source() {
        let entry = TieredRetryEntry {
            source_epoch: 1,
            physical_offset: 10,
            length: 0,
            topic: "TopicA".to_owned(),
            queue_id: 0,
            queue_offset: 0,
            message_size: 1,
            tags_code: 0,
            store_timestamp: 1,
            keys: None,
            uniq_key: None,
            offset_id: None,
            sys_flag: 0,
            attempts: 1,
            first_failed_at_millis: 1,
            next_attempt_at_millis: 2,
        };

        let error = entry.record().expect_err("zero persisted record length must fail");

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_STATE_CORRUPTED);
        assert_eq!(error.operation(), StoreOperation::Load);
        assert_eq!(error.component(), rocketmq_store_api::StoreComponent::TieredStore);
        assert!(error
            .source()
            .and_then(|source| source.downcast_ref::<StoreContractViolation>())
            .is_some());
    }
}
