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

use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::boundary_type::BoundaryType;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetricsRecorder;
use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::DerivedRecordId;
use rocketmq_store_api::StoreContractViolation;
use rocketmq_store_local::consume_queue::extension::is_cq_ext_address;
use rocketmq_tieredstore::dispatcher::local_source::LocalQueueSource;
use rocketmq_tieredstore::dispatcher::pull::PullDispatcher;
use rocketmq_tieredstore::dispatcher::TieredDispatchRequest;
use rocketmq_tieredstore::fetcher::TieredGetMessageResult;
use rocketmq_tieredstore::fetcher::TieredGetMessageStatus;
use rocketmq_tieredstore::fetcher::TieredQueryResult;
use rocketmq_tieredstore::TieredLifecycle;
use rocketmq_tieredstore::TieredLocalResidency;
use rocketmq_tieredstore::TieredMessageFetcher;
use rocketmq_tieredstore::TieredProviderOpenPlan;
use rocketmq_tieredstore::TieredReadContext;
use rocketmq_tieredstore::TieredReadErrorDisposition;
use rocketmq_tieredstore::TieredReadPolicy;
use rocketmq_tieredstore::TieredReadSource;
use rocketmq_tieredstore::TieredStore;
use rocketmq_tieredstore::TieredStoreConfig;
use rocketmq_tieredstore::TieredStoreProvider;
use tracing::warn;

use crate::base::commit_log_dispatcher::CommitLogDispatcher;
use crate::base::dispatch_request::DispatchRequest;
use crate::base::get_message_result::GetMessageResult;
use crate::base::message_status_enum::GetMessageStatus;
use crate::base::query_message_result::QueryMessageResult;
use crate::base::select_result::SelectMappedBufferCacheState;
use crate::base::select_result::SelectMappedBufferResult;
use crate::filter::ArcMessageFilter;
use crate::log_file::commit_log::CommitLog;
use crate::log_file::commit_log::CommitLogReadHandle;
use crate::store_error::StoreComponent;
use crate::store_error::StoreError;
use crate::store_error::StoreOperation;

mod commit_log_reader;
pub(crate) mod local_queue_source;

use commit_log_reader::CommitLogReader;
use tokio::sync::Notify;

pub(crate) struct RoutedRead {
    pub(crate) result: GetMessageResult,
    pub(crate) skipped_gap: bool,
}

/// A missing or empty local queue has no lower bound, even when its
/// placeholder offset is zero and tiered history starts later.
pub(crate) fn merged_queue_min(local: std::ops::Range<i64>, tiered_min: i64) -> i64 {
    if local.is_empty() || local.start < 0 {
        tiered_min
    } else {
        local.start.min(tiered_min)
    }
}

/// Resolve the two half-open queue ranges after the residency policy has selected
/// a tiered lookup. Even Force must keep a suffix that only exists locally.
pub(crate) fn route_tiered_read(
    offset: i64,
    mut local: GetMessageResult,
    tiered: Option<GetMessageResult>,
) -> RoutedRead {
    // A failed lookup or an absent queue supplies no committed boundary.
    let Some(mut tiered) = tiered.filter(|r| r.status() != Some(GetMessageStatus::NoMatchedLogicQueue)) else {
        return RoutedRead {
            result: local,
            skipped_gap: false,
        };
    };
    let local_min = local.min_offset();
    let local_max = local.max_offset();
    let committed = tiered.max_offset();
    let mut skipped_gap = false;
    let mut result = if offset >= committed && offset >= local_min {
        local
    } else if offset >= committed && offset < local_min && local_min < local_max {
        local.set_status(Some(GetMessageStatus::OffsetTooSmall));
        local.set_next_begin_offset(local_min);
        skipped_gap = true;
        local
    } else if tiered.status() == Some(GetMessageStatus::Found) {
        tiered
    } else if (local_min..local_max).contains(&offset) {
        local
    } else {
        tiered.set_min_offset(merged_queue_min(local_min..local_max, tiered.min_offset()));
        tiered
    };
    // An overflow correction may rewind only beyond both ends.
    if offset <= committed.max(local_max) && result.next_begin_offset() < offset {
        result.set_next_begin_offset(offset);
    }
    RoutedRead { result, skipped_gap }
}

/// The last safe *physical* frontier. Even when every sampled queue had
/// caught up, the next append can share the last segment of that sample.
pub(crate) struct PullWalPin {
    frontier: AtomicU64,
    log: CommitLogReadHandle,
    completed: Arc<AtomicI64>,
    recovered: Box<dyn Fn() -> i64 + Send + Sync>,
    queues: Arc<crate::queue::ConsumeQueueTable>,
    source: Arc<dyn LocalQueueSource>,
    group: TaskGroup,
}

impl PullWalPin {
    pub(crate) fn new(
        log: CommitLogReadHandle,
        completed: Arc<AtomicI64>,
        recovered: impl Fn() -> i64 + Send + Sync + 'static,
        queues: Arc<crate::queue::ConsumeQueueTable>,
        source: Arc<dyn LocalQueueSource>,
        group: TaskGroup,
    ) -> Self {
        Self {
            frontier: AtomicU64::new(u64::MAX),
            log,
            completed,
            recovered: Box::new(recovered),
            queues,
            source,
            group,
        }
    }

    pub(crate) fn minimum_pinned_wal_segment(&self, segment_size: u64) -> Option<u64> {
        let offset = self.frontier.load(Ordering::Acquire);
        if offset == u64::MAX || segment_size == 0 {
            return Some(0);
        }
        let end = self.log.get_max_offset();
        if end < 0 {
            return Some(0);
        }
        (offset < end as u64).then(|| offset / segment_size * segment_size)
    }

    async fn sample<P: TieredStoreProvider>(
        &self,
        pull: &PullDispatcher<P>,
        recovered: i64,
    ) -> Result<u64, StoreError> {
        // Sample before inspecting the CQ. Notifications can precede local
        // visibility, and new queues can arrive while a checkpoint is in flight.
        let mut safe = self.completed.load(Ordering::Acquire).max(recovered).max(0);
        let mut cursors = std::collections::HashMap::new();
        for queue in pull.checkpointed_queues().await? {
            cursors.insert((CheetahString::from(queue.topic), queue.queue_id), queue.max_offset);
        }
        let keys: Vec<_> = self
            .queues
            .lock()
            .iter()
            .flat_map(|(topic, queues)| queues.keys().map(move |&id| (topic.clone(), id)))
            .collect();
        for key in keys {
            let (name, id) = &key;
            let topic = name.as_str();
            let id = *id;
            if pull.watermarks().state(topic, id).is_none() {
                continue;
            }
            let Some(range) = self.source.queue_range(topic, id) else {
                // A concurrent deletion makes this sample inconclusive.
                return Ok(0);
            };
            if range.min_offset < 0 || range.max_offset < range.min_offset {
                return Ok(0);
            }
            // Until the first checkpoint protect even a buffered first group.
            let cursor = cursors.get(&key).copied().unwrap_or(range.min_offset);
            if cursor < range.min_offset || cursor >= range.max_offset {
                // The dispatcher owns gap recording and resumption after expiry.
                continue;
            }
            let units = self.source.read_units(topic, id, cursor, 1)?;
            let [unit] = units.as_slice() else {
                return Ok(0);
            };
            if unit.queue_offset != cursor || unit.commit_log_offset < 0 || unit.size <= 0 {
                return Ok(0);
            }
            safe = safe.min(unit.commit_log_offset);
        }
        Ok(safe as u64)
    }

    pub(crate) async fn start<P: TieredStoreProvider>(
        self: &Arc<Self>,
        pull: Arc<PullDispatcher<P>>,
    ) -> Result<(), StoreError> {
        // Local-only queues wait for their first notification. Recovered queues
        // must also drain writes that occurred while the uploader was offline.
        for queue in pull.checkpointed_queues().await? {
            let high = self
                .source
                .queue_range(&queue.topic, queue.queue_id)
                .map_or(0, |range| range.max_offset);
            pull.watermarks().notify(&queue.topic, queue.queue_id, high);
        }
        let recovered = (self.recovered)();
        let pin = Arc::clone(self);
        self.group
            .spawn_cancellable_service("tiered-wal-pin", async move {
                let mut ticker = tokio::time::interval(Duration::from_secs(1));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                loop {
                    ticker.tick().await;
                    let next = match pin.sample(&pull, recovered).await {
                        Ok(offset) => offset,
                        Err(error) => {
                            warn!(%error, "tiered WAL position unavailable, retaining all local segments");
                            u64::MAX
                        }
                    };
                    pin.frontier.store(next, Ordering::Release);
                }
            })
            .map_err(|error| {
                StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, StoreOperation::Start)
                    .in_component(StoreComponent::TieredStore)
                    .with_source(error)
            })?;
        Ok(())
    }

    pub(crate) async fn shutdown(&self) -> Result<(), StoreError> {
        let report = self.group.shutdown(Duration::from_secs(5)).await;
        self.frontier.store(u64::MAX, Ordering::Release);
        crate::runtime::shutdown_report_result("tiered-wal-pin", report)
    }
}

/// Store-facade decorator that composes Local fallback semantics with the Tiered owner.
pub struct TieredStoreDecorator {
    store: Arc<TieredStore>,
    reader: Option<CommitLogReader>,
    pin: Option<Arc<PullWalPin>>,
    pub(crate) read_gap_skips: AtomicU64,
}

impl TieredStoreDecorator {
    /// Validates and opens a Tiered Store decorator.
    ///
    /// Returns `Ok(None)` when Tiered Store is disabled, unsupported, or invalid.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational provider or Store composition fails.
    pub fn new(config: TieredStoreConfig, parent_task_group: TaskGroup) -> Result<Option<Self>, StoreError> {
        Self::new_with_metrics(config, TieredStoreMetricsRecorder::noop(), parent_task_group)
    }

    /// Validates and opens a Tiered Store decorator with the supplied metrics recorder.
    ///
    /// Returns `Ok(None)` before provider or filesystem I/O when Tiered Store is
    /// disabled, unsupported, or its raw configuration cannot form a capability.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational provider or Store composition fails.
    pub fn new_with_metrics(
        config: TieredStoreConfig,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Option<Self>, StoreError> {
        TieredStore::new_with_metrics(config, metrics, parent_task_group).map(|store| {
            store.map(|store| Self {
                store: Arc::new(store),
                reader: None,
                pin: None,
                read_gap_skips: AtomicU64::new(0),
            })
        })
    }

    /// Opens a Tiered Store decorator from a validated capability plan.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational provider or Store composition fails.
    pub fn new_planned(
        plan: TieredProviderOpenPlan<rocketmq_tieredstore::provider::BuiltinTieredStoreProviderFactory>,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        Self::new_planned_with_metrics(plan, TieredStoreMetricsRecorder::noop(), parent_task_group)
    }

    /// Opens a Tiered Store decorator with metrics from a validated capability plan.
    ///
    /// # Errors
    ///
    /// Because validation is complete, returns an error only when operational
    /// provider or Store composition fails.
    pub fn new_planned_with_metrics(
        plan: TieredProviderOpenPlan<rocketmq_tieredstore::provider::BuiltinTieredStoreProviderFactory>,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        let store = TieredStore::new_planned_with_metrics(plan, metrics, parent_task_group)?;
        Ok(Self::from_store(store, None))
    }

    pub(crate) fn from_store(store: TieredStore, pin: Option<Arc<PullWalPin>>) -> Self {
        Self {
            store: Arc::new(store),
            reader: None,
            pin,
            read_gap_skips: AtomicU64::new(0),
        }
    }

    pub(crate) fn set_retry_resolver(
        &self,
        resolve: impl Fn(&DispatchRequest) -> Option<Bytes> + Send + Sync + 'static,
    ) {
        self.store
            .dispatcher()
            .set_retry_payload_resolver(Arc::new(move |offset, length| {
                resolve(&DispatchRequest {
                    commit_log_offset: i64::try_from(offset).ok()?,
                    msg_size: i32::try_from(length).ok()?,
                    ..DispatchRequest::default()
                })
            }));
    }

    pub(crate) fn commit_log_dispatcher(
        &mut self,
        commit_log: CommitLogReadHandle,
        completed: Arc<std::sync::atomic::AtomicI64>,
        recovery_offset: impl Fn() -> i64 + Send + Sync + 'static,
    ) -> Arc<dyn CommitLogDispatcher> {
        let wake = Arc::new(Notify::new());
        self.reader = Some(CommitLogReader::new(
            commit_log,
            &self.store,
            completed,
            recovery_offset,
            wake.clone(),
        ));
        Arc::new(TieredCommitLogDispatcher::<rocketmq_tieredstore::ProviderKind>::Legacy(
            wake,
        ))
    }

    pub async fn load(&self) -> Result<(), StoreError> {
        self.store.load().await
    }

    pub async fn start(&self) -> Result<(), StoreError> {
        self.store.start().await?;
        if let (Some(pin), Some(pull)) = (&self.pin, self.store.pull_dispatcher()) {
            pin.start(pull.clone()).await?;
        } else if let Some(reader) = &self.reader {
            reader
                .start(self.store.dispatcher(), self.store.config().source_epoch)
                .await?;
        }
        Ok(())
    }

    pub async fn shutdown(&self) -> Result<(), StoreError> {
        let pin_result = match &self.pin {
            Some(pin) => pin.shutdown().await,
            None => Ok(()),
        };
        self.store.shutdown().await?;
        pin_result
    }

    pub(crate) fn cleanup_metrics(&self) -> rocketmq_tieredstore::file::flat_file_store::CleanupMetrics {
        self.store.cleanup_metrics()
    }

    pub fn metrics(&self) -> Arc<TieredStoreMetrics> {
        self.store.metrics()
    }

    pub fn minimum_pinned_wal_segment(&self) -> Option<u64> {
        match &self.pin {
            Some(pin) => pin.minimum_pinned_wal_segment(self.store.config().source_wal_segment_size),
            None => self.store.dispatcher().health().minimum_pinned_wal_segment(),
        }
    }

    /// Only the forced disk watermark may release tiered retention. Other
    /// owners (including timers) keep their own independent pins.
    pub(crate) fn cleanup_pin(&self, forced: bool) -> Option<u64> {
        if forced {
            warn!("forced CommitLog cleanup may leave gaps in tiered data");
            None
        } else {
            self.minimum_pinned_wal_segment()
        }
    }

    pub(crate) fn wal_point(
        &self,
        first_available: i64,
        written: u64,
    ) -> rocketmq_protocol::protocol::body::store_progress::TieredWalPoint {
        let health = self.pin.is_none().then(|| self.store.dispatcher().health());
        let config = self.store.config();
        let pinned = match &self.pin {
            Some(pin) => pin.minimum_pinned_wal_segment(config.source_wal_segment_size),
            None => health.as_ref().and_then(|state| state.minimum_pinned_wal_segment()),
        };
        let protected_wal_span_bytes = match (pinned, u64::try_from(first_available).ok()) {
            (Some(pin), Some(first)) => written.checked_sub(pin.max(first)),
            _ => None,
        };
        rocketmq_protocol::protocol::body::store_progress::TieredWalPoint {
            retry_records: health.as_ref().map_or(0, |state| state.retry_count() as u64),
            retry_source_bytes: health.as_ref().map_or(0, |state| state.retry_source_bytes()),
            oldest_retry_age_millis: health
                .as_ref()
                .and_then(|state| state.oldest_retry_age_at(rocketmq_runtime::common::time_utils::current_millis()))
                .and_then(|age| u64::try_from(age.as_millis()).ok()),
            retry_max_bytes: config.retry_ledger_max_bytes.max(1),
            retry_max_age_millis: u64::try_from(config.retry_ledger_max_age.as_millis()).unwrap_or(u64::MAX),
            protected_wal_span_bytes,
            cursor_source_epoch: health
                .as_ref()
                .and_then(|state| state.cursor())
                .map(|cursor| cursor.source_epoch()),
            cursor_next_offset: health
                .as_ref()
                .and_then(|state| state.cursor())
                .map(|cursor| cursor.next_offset()),
        }
    }

    pub fn is_dispatch_ready(&self) -> bool {
        self.dispatch_status().0
    }

    pub(crate) fn dispatch_status(&self) -> (bool, usize) {
        match self.store.pull_dispatcher() {
            Some(pull) => {
                let blocked = pull.watermarks().summary().blocked;
                (blocked == 0, blocked)
            }
            None => (self.store.dispatcher().health().is_ready(), 0),
        }
    }

    /// Returns whether read routing depends on whether local data is in the page cache.
    pub fn reads_by_local_page_cache_residency(&self) -> bool {
        self.store.config().storage_level == rocketmq_tieredstore::TieredStorageLevel::NotInMem
    }

    pub fn should_try_get_message(&self, status: GetMessageStatus, local_residency: TieredLocalResidency) -> bool {
        let residency = if status == GetMessageStatus::Found {
            local_residency
        } else if matches!(
            status,
            GetMessageStatus::NoMatchedLogicQueue
                | GetMessageStatus::NoMessageInQueue
                | GetMessageStatus::OffsetTooSmall
                | GetMessageStatus::OffsetFoundNull
                | GetMessageStatus::MessageWasRemoving
        ) {
            TieredLocalResidency::Missing
        } else {
            return false;
        };
        TieredReadPolicy::new(self.store.config().storage_level).select(TieredReadContext::new(residency))
            == TieredReadSource::Tiered
    }

    pub(crate) fn consume_queue_min_offset(&self, topic: &str, queue_id: i32) -> Option<i64> {
        self.store.consume_queue_min_offset(topic, queue_id)
    }

    pub(crate) fn earliest_message_timestamp(&self, topic: &str, queue_id: i32) -> Option<i64> {
        self.store.earliest_message_timestamp(topic, queue_id)
    }

    pub fn should_try_query(&self, local_result_empty: bool) -> bool {
        let residency = if local_result_empty {
            TieredLocalResidency::Missing
        } else {
            TieredLocalResidency::Disk
        };
        TieredReadPolicy::new(self.store.config().storage_level).select(TieredReadContext::new(residency))
            == TieredReadSource::Tiered
    }

    pub fn should_try_offset_by_time(&self, local_range_missing: bool) -> bool {
        self.should_try_query(local_range_missing)
    }

    pub async fn get_message(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
        max_total_msg_size: i32,
        message_filter: Option<ArcMessageFilter>,
        local_available: bool,
    ) -> Result<Option<GetMessageResult>, StoreError> {
        let metrics = self.store.metrics();
        metrics.record_get_message_fallback(topic.as_str(), group.as_str());
        match self
            .store
            .fetcher()
            .get_message_for_group(group.as_str(), topic.to_string(), queue_id, offset, max_msg_nums)
            .await
        {
            Ok(fetched) => {
                let result = Self::to_store_get_message_result(fetched, offset, max_total_msg_size, message_filter);
                if result.status() == Some(GetMessageStatus::Found) {
                    metrics.record_messages_out(topic.as_str(), group.as_str(), result.message_count().max(0) as u64);
                }
                Ok(Some(result))
            }
            Err(error) => {
                warn!(
                    descriptor = ?error.descriptor().code(),
                    operation = error.operation().as_str(),
                    component = error.component().as_str(),
                    source_present = std::error::Error::source(&error).is_some(),
                    "tieredstore get_message fallback failed"
                );
                match TieredReadPolicy::classify_error(&error, local_available) {
                    TieredReadErrorDisposition::FallbackToLocal | TieredReadErrorDisposition::Miss => Ok(None),
                    TieredReadErrorDisposition::Fatal => Err(error),
                }
            }
        }
    }

    pub async fn query_message(
        &self,
        topic: &CheetahString,
        key: &CheetahString,
        max_num: i32,
        begin_timestamp: i64,
        end_timestamp: i64,
        local_available: bool,
    ) -> Result<Option<QueryMessageResult>, StoreError> {
        match self
            .store
            .fetcher()
            .query_message(
                topic.to_string(),
                key.to_string(),
                max_num,
                begin_timestamp,
                end_timestamp,
            )
            .await
        {
            Ok(fetched) if !fetched.values.is_empty() => {
                Ok(Some(Self::to_store_query_message_result(fetched, end_timestamp)))
            }
            Ok(_) => Ok(None),
            Err(error) => {
                warn!(
                    descriptor = ?error.descriptor().code(),
                    operation = error.operation().as_str(),
                    component = error.component().as_str(),
                    source_present = std::error::Error::source(&error).is_some(),
                    "tieredstore query_message fallback failed"
                );
                match TieredReadPolicy::classify_error(&error, local_available) {
                    TieredReadErrorDisposition::FallbackToLocal | TieredReadErrorDisposition::Miss => Ok(None),
                    TieredReadErrorDisposition::Fatal => Err(error),
                }
            }
        }
    }

    pub async fn offset_by_time(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
        boundary_type: BoundaryType,
    ) -> Result<Option<i64>, StoreError> {
        self.store
            .fetcher()
            .get_offset_by_time_with_boundary(topic.to_string(), queue_id, timestamp, boundary_type)
            .await
            .map(|offset| (offset >= 0).then_some(offset))
    }

    pub async fn message_timestamp(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        consume_queue_offset: i64,
    ) -> Result<i64, StoreError> {
        self.store
            .fetcher()
            .get_message_timestamp(topic.to_string(), queue_id, consume_queue_offset)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn start_test_reader<P: rocketmq_tieredstore::TieredStoreProvider>(&self, store: &TieredStore<P>) {
        self.reader
            .as_ref()
            .unwrap()
            .start(store.dispatcher(), store.config().source_epoch)
            .await
            .unwrap();
    }

    pub(crate) const fn inner(&self) -> &Arc<TieredStore> {
        &self.store
    }

    fn to_store_get_message_result(
        fetched: TieredGetMessageResult,
        requested_offset: i64,
        max_total_msg_size: i32,
        message_filter: Option<ArcMessageFilter>,
    ) -> GetMessageResult {
        let mut result = GetMessageResult::new_result_size(fetched.messages.len());
        result.set_min_offset(fetched.min_offset);
        result.set_max_offset(fetched.max_offset);

        let status = map_tiered_get_status(fetched.status);
        // An unreadable entry can follow a readable prefix. Deliver the prefix
        // first and report the missing entry on the next pull.
        let readable_prefix = status == GetMessageStatus::OffsetFoundNull && !fetched.messages.is_empty();
        if status != GetMessageStatus::Found && !readable_prefix {
            result.set_next_begin_offset(fetched.next_begin_offset);
            result.set_status(Some(status));
            return result;
        }

        let max_total_msg_size = max_total_msg_size.max(0);
        let mut next_queue_offset = requested_offset;
        for message in fetched.messages {
            if let Some(filter) = message_filter.as_ref() {
                // Tiered queues do not persist the extension unit. As in CqUnit,
                // an extension address cannot be interpreted as a tag hash.
                let tags_code = (!is_cq_ext_address(message.tags_code)).then_some(message.tags_code);
                if !filter.is_matched_by_consume_queue(tags_code, None)
                    || !filter.is_matched_by_commit_log(
                        filter.requires_commit_log_payload().then_some(message.bytes.as_ref()),
                        None,
                    )
                {
                    next_queue_offset = message.queue_offset.saturating_add(1);
                    continue;
                }
            }
            let Ok(message_size) = i32::try_from(message.bytes.len()) else {
                warn!(
                    message_size = message.bytes.len(),
                    "tiered message exceeds the selected-buffer size limit"
                );
                break;
            };
            if result.buffer_total_size() > 0
                && result.buffer_total_size().saturating_add(message_size) > max_total_msg_size
            {
                break;
            }
            let queue_offset = message.queue_offset.max(0) as u64;
            let Some(selected) = select_result_from_tiered_message(message.bytes) else {
                warn!(message_size, "tiered message exceeds the selected-buffer size limit");
                break;
            };
            result.add_message(selected, queue_offset, 1);
            next_queue_offset = message.queue_offset.saturating_add(1);
        }

        // Read-ahead may have fetched more than the client can accept.
        result.set_next_begin_offset(next_queue_offset);
        result.set_status(Some(if result.message_count() > 0 {
            GetMessageStatus::Found
        } else {
            GetMessageStatus::NoMatchedMessage
        }));
        result
    }

    fn to_store_query_message_result(fetched: TieredQueryResult<Bytes>, fallback_timestamp: i64) -> QueryMessageResult {
        let mut result = QueryMessageResult {
            index_last_update_timestamp: fallback_timestamp,
            ..QueryMessageResult::default()
        };
        for message in fetched.values {
            let message_size = message.len();
            let Some(selected) = select_result_from_tiered_message(message) else {
                warn!(
                    message_size,
                    "tiered query message exceeds the selected-buffer size limit"
                );
                continue;
            };
            result.add_message(selected);
        }
        result
    }
}

pub fn resolve_tiered_dispatch_body(commit_log: &CommitLog, request: &DispatchRequest) -> Option<Bytes> {
    resolve_tiered_dispatch_body_with(request, |offset, size| commit_log.get_message(offset, size))
}

pub(crate) fn resolve_tiered_dispatch_body_with_reader(
    commit_log: &CommitLogReadHandle,
    request: &DispatchRequest,
) -> Option<Bytes> {
    resolve_tiered_dispatch_body_with(request, |offset, size| commit_log.get_message(offset, size))
}

fn resolve_tiered_dispatch_body_with(
    request: &DispatchRequest,
    read_message: impl FnOnce(i64, i32) -> Option<SelectMappedBufferResult>,
) -> Option<Bytes> {
    if request.commit_log_offset < 0 || request.msg_size <= 0 {
        return None;
    }

    let size = usize::try_from(request.msg_size).ok()?;
    let result = read_message(request.commit_log_offset, request.msg_size)?;
    let bytes = result.get_bytes()?;
    if bytes.len() < size {
        return None;
    }
    Some(bytes.slice(..size))
}

fn select_result_from_tiered_message(message: Bytes) -> Option<SelectMappedBufferResult> {
    SelectMappedBufferResult::from_bytes_with_metadata(0, 0, message, false, SelectMappedBufferCacheState::Unknown)
}

fn map_tiered_get_status(status: TieredGetMessageStatus) -> GetMessageStatus {
    match status {
        TieredGetMessageStatus::Found => GetMessageStatus::Found,
        TieredGetMessageStatus::NoMatchedMessage => GetMessageStatus::NoMatchedMessage,
        TieredGetMessageStatus::OffsetFoundNull => GetMessageStatus::OffsetFoundNull,
        TieredGetMessageStatus::OffsetOverflowBadly => GetMessageStatus::OffsetOverflowBadly,
        TieredGetMessageStatus::OffsetOverflowOne => GetMessageStatus::OffsetOverflowOne,
        TieredGetMessageStatus::OffsetTooSmall => GetMessageStatus::OffsetTooSmall,
        TieredGetMessageStatus::NoMatchedLogicQueue => GetMessageStatus::NoMatchedLogicQueue,
    }
}

/// Reput only signals that another batch may soon be visible. Its published
/// frontier, rather than any single lane's wakeup, bounds the reader.
pub(crate) enum TieredCommitLogDispatcher<P: TieredStoreProvider> {
    Legacy(Arc<Notify>),
    Pull(Arc<PullDispatcher<P>>),
}

impl<P: TieredStoreProvider> CommitLogDispatcher for TieredCommitLogDispatcher<P> {
    fn supports_parallel_dispatch(&self) -> bool {
        true
    }

    fn dispatch(&self, request: &mut DispatchRequest) {
        match self {
            Self::Legacy(wake) => wake.notify_one(),
            Self::Pull(pull) => pull.watermarks().notify(
                request.topic.as_str(),
                request.queue_id,
                request.consume_queue_offset.saturating_add(1),
            ),
        }
    }

    fn dispatch_batch(&self, requests: &mut [DispatchRequest]) {
        match self {
            Self::Legacy(wake) => wake.notify_one(),
            Self::Pull(_) => {
                for request in requests {
                    self.dispatch(request);
                }
            }
        }
    }

    fn dispatch_commit_log_blank(&self, _: i64, _: i64) {
        if let Self::Legacy(wake) = self {
            wake.notify_one();
        }
    }

    fn dispatch_progress_offset(&self, _: i64) -> Option<i64> {
        None
    }
}

fn derived_record(epoch: u64, offset: i64, length: i64) -> Result<DerivedRecordId, StoreError> {
    let offset = u64::try_from(offset).map_err(|_| tiered_request_invalid())?;
    let length = u32::try_from(length).map_err(|_| tiered_request_invalid())?;
    DerivedRecordId::try_new(epoch, offset, length).map_err(tiered_contract)
}

fn tiered_request_invalid() -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_REQUEST_INVALID, StoreOperation::AppendDerived)
        .in_component(StoreComponent::TieredStore)
}

fn tiered_contract(source: StoreContractViolation) -> StoreError {
    tiered_request_invalid().with_source(source)
}

pub fn to_tiered_dispatch_request(dispatch_request: &DispatchRequest, body: Bytes) -> TieredDispatchRequest {
    let keys = dispatch_request.keys.to_string();
    TieredDispatchRequest {
        topic: dispatch_request.topic.to_string(),
        queue_id: dispatch_request.queue_id,
        queue_offset: dispatch_request.consume_queue_offset,
        commit_log_offset: dispatch_request.commit_log_offset,
        message_size: dispatch_request.msg_size,
        tags_code: dispatch_request.tags_code,
        store_timestamp: dispatch_request.store_timestamp,
        keys: (!keys.is_empty()).then_some(keys),
        uniq_key: dispatch_request.uniq_key.as_ref().map(ToString::to_string),
        offset_id: dispatch_request.offset_id.as_ref().map(ToString::to_string),
        sys_flag: dispatch_request.sys_flag,
        body: Some(body),
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as _;

    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use rocketmq_tieredstore::fetcher::tiered_message_fetcher::TieredMessage;
    use rocketmq_tieredstore::fetcher::TieredGetMessageStatus;
    use rocketmq_tieredstore::TieredLifecycle;
    use rocketmq_tieredstore::TieredMessageFetcher;
    use rocketmq_tieredstore::TieredStorageLevel;
    use rocketmq_tieredstore::TieredStore;
    use rocketmq_tieredstore::TieredStoreConfig;

    use super::*;

    mod tiered_filter {
        use std::collections::HashMap;

        use rocketmq_model::common::message::message_single::tags_string2tags_code;

        use super::*;
        use crate::consume_queue::cq_ext_unit::CqExtUnit;
        use crate::filter::MessageFilter;

        enum Subscription {
            Tag(i64),
            Sql92,
        }

        impl MessageFilter for Subscription {
            fn requires_commit_log_payload(&self) -> bool {
                matches!(self, Self::Sql92)
            }

            fn is_matched_by_consume_queue(&self, code: Option<i64>, ext: Option<&CqExtUnit>) -> bool {
                assert!(ext.is_none());
                match self {
                    Self::Tag(expected) => code.is_none_or(|actual| actual == *expected),
                    Self::Sql92 => true,
                }
            }

            fn is_matched_by_commit_log(
                &self,
                bytes: Option<&[u8]>,
                _: Option<&HashMap<CheetahString, CheetahString>>,
            ) -> bool {
                match self {
                    Self::Tag(_) => true,
                    // SQL92 has no CQ extension to consult and must still see the payload.
                    Self::Sql92 => bytes == Some(b"price=20"),
                }
            }
        }

        fn tag(value: &str) -> Subscription {
            Subscription::Tag(tags_string2tags_code(Some(&CheetahString::from(value))))
        }

        async fn pull(filter: Option<Subscription>, limit: i32) -> GetMessageResult {
            let root = tempfile::tempdir().unwrap();
            let runtime = rocketmq_runtime::RuntimeContext::from_current("tiered-filter");
            let store = TieredStore::new(
                TieredStoreConfig {
                    storage_level: TieredStorageLevel::Force,
                    storage_provider_id: "memory".to_owned(),
                    store_path_root_dir: root.path().into(),
                    ..TieredStoreConfig::default()
                },
                runtime.root_group().clone(),
            )
            .unwrap()
            .unwrap();
            store.load().await.unwrap();
            store.start().await.unwrap();
            let dispatcher = store.dispatcher();
            for (offset, name, body) in [
                (0, "TagA", b"price=10"),
                (1, "TagB", b"price=20"),
                (2, "TagA", b"price=30"),
            ] {
                let request = DispatchRequest {
                    topic: "prices".into(),
                    commit_log_offset: offset * 8,
                    msg_size: 8,
                    consume_queue_offset: offset,
                    tags_code: tags_string2tags_code(Some(&CheetahString::from(name))),
                    success: true,
                    ..DispatchRequest::default()
                };
                commit_log_reader::submit(
                    &dispatcher,
                    derived_record(0, request.commit_log_offset, 8).unwrap(),
                    &request,
                    Bytes::from_static(body),
                )
                .await
                .unwrap();
            }
            store.shutdown().await.unwrap();
            let fetched = store.fetcher().get_message("prices".into(), 0, 0, limit).await.unwrap();
            TieredStoreDecorator::to_store_get_message_result(
                fetched,
                0,
                1024,
                filter.map(|f| Arc::new(f) as ArcMessageFilter),
            )
        }

        #[tokio::test]
        async fn tag_subscription_only_returns_matching_offsets() {
            let result = pull(Some(tag("TagA")), 3).await;
            assert_eq!(result.status(), Some(GetMessageStatus::Found));
            assert_eq!(result.message_queue_offset(), &[0, 2]);
            assert_eq!(result.message_mapped_list()[1].get_buffer(), b"price=30");
            assert_eq!(result.next_begin_offset(), 3);
        }

        #[tokio::test]
        async fn no_match_advances_only_through_the_request_window() {
            let result = pull(Some(tag("TagC")), 2).await;
            assert_eq!(result.status(), Some(GetMessageStatus::NoMatchedMessage));
            assert_eq!(result.message_count(), 0);
            assert_eq!(result.next_begin_offset(), 2);
        }

        #[tokio::test]
        async fn sql92_still_filters_on_the_commit_log() {
            let result = pull(Some(Subscription::Sql92), 3).await;
            assert_eq!(result.status(), Some(GetMessageStatus::Found));
            assert_eq!(result.message_queue_offset(), &[1]);
            assert_eq!(result.next_begin_offset(), 3);
        }

        #[test]
        fn extension_addresses_are_unknown_tags_and_skipped_suffixes_advance() {
            let fetched = TieredGetMessageResult {
                status: TieredGetMessageStatus::Found,
                min_offset: 7,
                max_offset: 9,
                next_begin_offset: 9,
                messages: vec![
                    TieredMessage {
                        queue_offset: 7,
                        tags_code: i64::MIN,
                        bytes: Bytes::from_static(b"unknown"),
                    },
                    TieredMessage {
                        queue_offset: 8,
                        tags_code: 0,
                        bytes: Bytes::from_static(b"untagged"),
                    },
                ],
            };
            let result =
                TieredStoreDecorator::to_store_get_message_result(fetched, 7, 1024, Some(Arc::new(tag("TagA"))));
            assert_eq!(result.message_queue_offset(), &[7]);
            assert_eq!(result.next_begin_offset(), 9);
        }

        #[tokio::test]
        async fn no_filter_returns_every_message() {
            let result = pull(None, 3).await;
            assert_eq!(result.status(), Some(GetMessageStatus::Found));
            assert_eq!(result.message_queue_offset(), &[0, 1, 2]);
            assert_eq!(result.next_begin_offset(), 3);
        }
    }

    mod tiered_truncation {
        use std::collections::HashMap;

        use super::*;
        use crate::consume_queue::cq_ext_unit::CqExtUnit;
        use crate::filter::MessageFilter;

        fn batch(status: TieredGetMessageStatus, first: i64, count: i64) -> TieredGetMessageResult {
            TieredGetMessageResult {
                status,
                messages: (first..first + count)
                    .map(|offset| TieredMessage {
                        queue_offset: offset,
                        tags_code: 0,
                        bytes: Bytes::from(vec![offset as u8; 100]),
                    })
                    .collect(),
                min_offset: 0,
                max_offset: 20,
                next_begin_offset: first + count,
            }
        }

        #[test]
        fn a_byte_limit_leaves_the_first_unreturned_message_for_the_next_pull() {
            let result = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::Found, 0, 3),
                0,
                150,
                None,
            );
            assert_eq!(result.message_count(), 1);
            assert_eq!(result.message_queue_offset(), &[0]);
            assert_eq!(result.next_begin_offset(), 1);
            let next = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::Found, 1, 2),
                result.next_begin_offset(),
                200,
                None,
            );
            assert_eq!(next.message_queue_offset(), &[1, 2]);
            assert_eq!(next.next_begin_offset(), 3);
        }

        #[test]
        fn the_first_message_can_exceed_the_limit_without_skipping_the_second() {
            let result = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::Found, 7, 3),
                7,
                50,
                None,
            );
            assert_eq!(result.status(), Some(GetMessageStatus::Found));
            assert_eq!(result.buffer_total_size(), 100);
            assert_eq!(result.message_queue_offset(), &[7]);
            assert_eq!(result.next_begin_offset(), 8);
        }

        #[test]
        fn an_unreadable_message_is_reported_only_after_the_readable_prefix() {
            let result = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::OffsetFoundNull, 0, 3),
                0,
                400,
                None,
            );
            assert_eq!(result.message_count(), 3);
            assert_eq!(result.status(), Some(GetMessageStatus::Found));
            assert_eq!(result.message_queue_offset(), &[0, 1, 2]);
            assert_eq!(result.next_begin_offset(), 3);

            let missing = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::OffsetFoundNull, 3, 0),
                3,
                400,
                None,
            );
            assert_eq!(missing.status(), Some(GetMessageStatus::OffsetFoundNull));
            assert_eq!(missing.next_begin_offset(), 3);
            assert_eq!(missing.message_count(), 0);
        }

        #[test]
        fn a_byte_limit_also_applies_to_a_readable_prefix() {
            let result = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::OffsetFoundNull, 8, 3),
                8,
                200,
                None,
            );
            assert_eq!(result.message_queue_offset(), &[8, 9]);
            assert_eq!(result.next_begin_offset(), 10);
            assert_eq!(result.status(), Some(GetMessageStatus::Found));
        }

        struct SkipFirst;

        impl MessageFilter for SkipFirst {
            fn is_matched_by_consume_queue(&self, _: Option<i64>, _: Option<&CqExtUnit>) -> bool {
                true
            }

            fn is_matched_by_commit_log(
                &self,
                bytes: Option<&[u8]>,
                _: Option<&HashMap<CheetahString, CheetahString>>,
            ) -> bool {
                bytes.is_some_and(|message| message[0] != 0)
            }
        }

        #[test]
        fn a_filter_advances_the_offset_before_the_byte_limit() {
            let result = TieredStoreDecorator::to_store_get_message_result(
                batch(TieredGetMessageStatus::Found, 0, 3),
                0,
                150,
                Some(Arc::new(SkipFirst)),
            );
            assert_eq!(result.message_queue_offset(), &[1]);
            assert_eq!(result.message_mapped_list()[0].get_buffer(), &[1; 100]);
            assert_eq!(result.next_begin_offset(), 2);
        }

        #[test]
        fn an_empty_hole_keeps_the_fetchers_next_extent() {
            let mut fetched = batch(TieredGetMessageStatus::OffsetFoundNull, 3, 0);
            fetched.next_begin_offset = 14;
            let result = TieredStoreDecorator::to_store_get_message_result(fetched, 3, 400, None);
            assert_eq!(result.status(), Some(GetMessageStatus::OffsetFoundNull));
            assert_eq!(result.next_begin_offset(), 14);
        }
    }

    fn read_result(status: GetMessageStatus, min: i64, max: i64, next: i64) -> GetMessageResult {
        let mut result = GetMessageResult::new_result_size(0);
        result.set_status(Some(status));
        result.set_min_offset(min);
        result.set_max_offset(max);
        result.set_next_begin_offset(next);
        result
    }

    #[test]
    fn tiered_minimum_ignores_empty_local_ranges_and_preserves_earlier_local_offsets() {
        assert_eq!(merged_queue_min(0..0, 30), 30);
        assert_eq!(merged_queue_min(100..100, 30), 30);
        assert_eq!(merged_queue_min(7..12, 30), 7);
    }

    #[test]
    fn tiered_misses_inside_the_local_range_preserve_the_local_pull() {
        use GetMessageStatus::*;
        for miss in [NoMatchedMessage, NoMatchedLogicQueue, OffsetFoundNull, OffsetTooSmall] {
            let local = read_result(Found, 10, 60, 16);
            let tiered = read_result(miss, 20, 42, 20);
            let read = route_tiered_read(15, local, Some(tiered));
            assert!(!read.skipped_gap);
            assert_eq!(read.result.status(), Some(Found));
            assert_eq!(read.result.next_begin_offset(), 16);
        }
    }

    #[test]
    fn tiered_overflow_cannot_skip_to_an_empty_local_queue_or_rewind_within_either_range() {
        use GetMessageStatus::*;
        for offset in 21..=43 {
            let local = read_result(OffsetTooSmall, 42, 42, 42);
            let tiered = read_result(OffsetOverflowBadly, 2, 21, 21);
            let read = route_tiered_read(offset, local, Some(tiered));
            assert!(!read.skipped_gap);
            assert_eq!(read.result.next_begin_offset(), offset.min(42));
        }
    }

    #[test]
    fn tiered_offset_correction_reports_the_earliest_readable_minimum() {
        use GetMessageStatus::*;
        for (local_min, local_max, expected_min) in [(4, 25, 4), (10, 25, 8), (0, 0, 8)] {
            let local = read_result(OffsetTooSmall, local_min, local_max, local_min);
            let tiered = read_result(OffsetTooSmall, 8, 20, 8);
            let read = route_tiered_read(1, local, Some(tiered));
            assert_eq!(read.result.min_offset(), expected_min);
            assert_eq!(read.result.next_begin_offset(), 8);
        }
    }

    #[test]
    fn converts_store_dispatch_request_to_tiered_request() {
        let dispatch_request = DispatchRequest {
            topic: CheetahString::from("TopicA"),
            queue_id: 1,
            commit_log_offset: 1024,
            msg_size: 4,
            tags_code: 7,
            store_timestamp: 100,
            consume_queue_offset: 9,
            keys: CheetahString::from("keyA"),
            success: true,
            uniq_key: Some(CheetahString::from("uniqA")),
            offset_id: Some(CheetahString::from("offsetA")),
            ..DispatchRequest::default()
        };

        let tiered_request = to_tiered_dispatch_request(&dispatch_request, Bytes::from_static(b"test"));

        assert_eq!(tiered_request.topic, "TopicA");
        assert_eq!(tiered_request.queue_id, 1);
        assert_eq!(tiered_request.queue_offset, 9);
        assert_eq!(tiered_request.commit_log_offset, 1024);
        assert_eq!(tiered_request.message_size, 4);
        assert_eq!(tiered_request.tags_code, 7);
        assert_eq!(tiered_request.store_timestamp, 100);
        assert_eq!(tiered_request.keys.as_deref(), Some("keyA"));
        assert_eq!(tiered_request.uniq_key.as_deref(), Some("uniqA"));
        assert_eq!(tiered_request.offset_id.as_deref(), Some("offsetA"));
        assert_eq!(tiered_request.body, Some(Bytes::from_static(b"test")));
    }

    #[test]
    fn dispatcher_derived_record_preserves_contract_violation_source() {
        let error = derived_record(0, 1, 0).expect_err("an empty derived record must fail");
        assert_eq!(
            Some(&StoreContractViolation::DerivedRecordEmpty),
            error
                .source()
                .and_then(|source| source.downcast_ref::<StoreContractViolation>())
        );
    }

    #[tokio::test]
    async fn dispatcher_wakes_without_waiting_for_data_or_rewinding_reput() {
        let wake = Arc::new(Notify::new());
        let adapter = TieredCommitLogDispatcher::<rocketmq_tieredstore::ProviderKind>::Legacy(wake.clone());
        let mut request = DispatchRequest::default();
        adapter.dispatch(&mut request);
        wake.notified().await;
        adapter.dispatch_async(&mut request).await;
        wake.notified().await;
        adapter.dispatch_commit_log_blank(10, 64);
        wake.notified().await;
        assert_eq!(adapter.dispatch_progress_offset(0), None);
    }

    #[tokio::test]
    async fn dispatcher_adapter_writes_commitlog_and_consumequeue_to_tieredstore() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            StoreError::new(&rocketmq_error::STORAGE_IO_FAILED, StoreOperation::Load)
                .in_component(StoreComponent::TieredStore)
                .with_source(source)
        })?;
        let runtime = rocketmq_runtime::RuntimeContext::from_current("tieredstore-adapter-test");
        let tiered_store = TieredStore::new(
            TieredStoreConfig {
                storage_level: TieredStorageLevel::Force,
                storage_provider_id: "memory".to_owned(),
                store_path_root_dir: temp_dir.path().join("tieredstore"),
                max_pending_tasks: 8,
                ..TieredStoreConfig::default()
            },
            runtime.root_group().clone(),
        )?
        .expect("valid tiered store configuration");
        tiered_store.load().await?;
        tiered_store.start().await?;

        let body = Bytes::from_static(b"adapter-dispatched-body");
        let dispatch_request = DispatchRequest {
            topic: CheetahString::from("TopicA"),
            queue_id: 0,
            commit_log_offset: 1024,
            msg_size: body.len() as i32,
            tags_code: 7,
            store_timestamp: 100,
            consume_queue_offset: 0,
            keys: CheetahString::from("keyA"),
            success: true,
            uniq_key: Some(CheetahString::from("uniqA")),
            offset_id: Some(CheetahString::from("offsetA")),
            sys_flag: 0,
            ..DispatchRequest::default()
        };

        let record = derived_record(
            0,
            dispatch_request.commit_log_offset,
            i64::from(dispatch_request.msg_size),
        )?;
        let dispatcher = tiered_store.dispatcher();
        commit_log_reader::submit(&dispatcher, record, &dispatch_request, body.clone()).await?;
        tiered_store.shutdown().await?;

        let fetched = tiered_store.fetcher().get_message("TopicA".to_owned(), 0, 0, 1).await?;
        assert_eq!(fetched.status, TieredGetMessageStatus::Found);
        assert_eq!(
            fetched.messages,
            vec![TieredMessage {
                queue_offset: 0,
                tags_code: 7,
                bytes: body
            }]
        );
        Ok(())
    }
    #[tokio::test]
    async fn invalid_records_advance_the_cursor_without_inserting_queue_entries() {
        let root = tempfile::tempdir().unwrap();
        let runtime = rocketmq_runtime::RuntimeContext::from_current("tiered-skips");
        let store = TieredStore::new(
            TieredStoreConfig {
                storage_level: TieredStorageLevel::Force,
                storage_provider_id: "memory".to_owned(),
                store_path_root_dir: root.path().into(),
                ..TieredStoreConfig::default()
            },
            runtime.root_group().clone(),
        )
        .unwrap()
        .unwrap();
        store.load().await.unwrap();
        store.start().await.unwrap();
        let dispatcher = store.dispatcher();
        for (offset, queue_offset, success) in [(0, 0, true), (4, -1, true), (8, 1, false), (12, 1, true)] {
            let request = DispatchRequest {
                topic: "records".into(),
                commit_log_offset: offset,
                msg_size: 4,
                consume_queue_offset: queue_offset,
                success,
                ..DispatchRequest::default()
            };
            commit_log_reader::submit(
                &dispatcher,
                derived_record(0, offset, 4).unwrap(),
                &request,
                Bytes::from(vec![offset as u8; 4]),
            )
            .await
            .unwrap();
        }
        store.shutdown().await.unwrap();
        assert_eq!(dispatcher.health().cursor().unwrap().next_offset(), 16);
        let found = store.fetcher().get_message("records".into(), 0, 0, 4).await.unwrap();
        assert_eq!(
            found.messages,
            vec![
                TieredMessage {
                    queue_offset: 0,
                    tags_code: 0,
                    bytes: Bytes::from_static(&[0; 4])
                },
                TieredMessage {
                    queue_offset: 1,
                    tags_code: 0,
                    bytes: Bytes::from_static(&[12; 4])
                },
            ]
        );
    }
}
