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

mod overdue;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::path::Path;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use crate::append::AppendMessage;
use crate::append::AppendWait;
use crate::timer::source::decode_timer_frame;
use cheetah_string::CheetahString;
use futures_util::stream::FuturesOrdered;
use futures_util::StreamExt;
use parking_lot::Mutex;
use parking_lot::RwLock;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::pop_ack_constants::PopAckConstants;
use rocketmq_model::message::PropertyError;
use rocketmq_model::message::StoredMessage;
use rocketmq_observability::metrics::store::StoreMetricsRecorder;
use rocketmq_observability::metrics::timer::TimerMetricsRecorder;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_runtime::common::time_utils::is_it_time_to_do;
use rocketmq_runtime::BlockingExecutor;
use rocketmq_runtime::ScheduledExecutionPolicy;
use rocketmq_runtime::ScheduledTaskConfig;
use rocketmq_runtime::ScheduledTaskGroup;
use rocketmq_runtime::ScheduledTaskSnapshot;
use rocketmq_runtime::ShutdownReport;
use rocketmq_store_api::TimerEngineId;
use rocketmq_store_api::TimerFileFormat;
use rocketmq_store_api::TimerId;
use rocketmq_store_api::TimerStoreMode;
use rocketmq_store_api::JAVA_COMPAT_TIMER_FORMAT_VERSION;
use rocketmq_store_local::timer::java_format::java_topic_hash;
use rocketmq_store_local::timer::java_timer_log::JavaTimerLog;
use rocketmq_store_local::timer::java_timer_log::JavaTimerLogScan;
use rocketmq_store_local::timer::java_timer_wheel::JavaTimerWheel;
use rocketmq_store_local::timer::metrics::TimerStorageMetrics;
use rocketmq_store_local::timer::metrics::TimerStorageMetricsSnapshot;
use rocketmq_store_local::timer::segmented_timer_log::TIMER_LOG_V2_PHYSICAL_RECORD_SIZE;
use rocketmq_store_local::timer::service::clamp_queue_offset;
use rocketmq_store_local::timer::service::is_due_not_before;
use rocketmq_store_local::timer::service::recover_timer_log_len as plan_recovered_timer_log_len;
use rocketmq_store_local::timer::service::timer_slot_is_valid;
use rocketmq_store_local::timer::service::TimerBacklogMetrics;
use rocketmq_store_local::timer::service::TimerLogRecord;
use rocketmq_store_local::timer::service::TimerSchedulePolicy;
use rocketmq_store_local::timer::service::TimerTpsCounter;
use rocketmq_store_local::timer::storage_format::TimerStorageFingerprint;
use rocketmq_store_local::timer::storage_format::TIMER_LOG_RECORD_VERSION;
use tokio::sync::Mutex as AsyncMutex;
use tracing::error;
use tracing::warn;

use crate::base::message_result::PutMessageResult;
use crate::base::message_status_enum::PutMessageStatus;
use crate::config::message_store_config::MessageStoreConfig;
use crate::log_file::commit_log::CommitLogReadHandle;
use crate::message_store::local_file_message_store::TimerMessageWriteHandle;
use crate::queue::local_file_consume_queue_store::ConsumeQueueLookupHandle;
use crate::queue::ArcConsumeQueue;
use crate::queue::CqUnit;
use crate::store_path_config_helper::get_timer_check_path;
use crate::store_path_config_helper::get_timer_log_path;
use crate::store_path_config_helper::get_timer_metrics_path;
use crate::store_path_config_helper::get_timer_wheel_path;
use crate::timer::clock::SystemTimerClock;
use crate::timer::clock::TimerClock;
use crate::timer::delivery::classify_delivery_status;
use crate::timer::error::CorruptionReason;
use crate::timer::error::QuarantineManifest;
use crate::timer::error::QuarantineRecord;
use crate::timer::error::TimerWorkResult;
use crate::timer::format_registry::other_format;
use crate::timer::format_registry::plan_formats;
use crate::timer::format_registry::TimerFormatRegistry;
use crate::timer::java_compat::JavaCompatEngine;
use crate::timer::pipeline::TimerPipeline;
use crate::timer::pipeline::TimerPipelineDiagnostics;
use crate::timer::role::TimerRoleState;
use crate::timer::slot::Slot;
use crate::timer::slot_drain::slot_drain_generation;
use crate::timer::slot_drain::SlotDrainEntry as TimerLogEntry;
use crate::timer::slot_drain::SlotDrainPlan;
use crate::timer::slot_drain::SlotDrainPlanBuilder;
use crate::timer::slot_drain::DEFAULT_IN_MEMORY_DRAIN_ENTRIES;
use crate::timer::source::read_timer_source_frames;
use crate::timer::source::TimerSourceRead;
use crate::timer::source_wake::TimerSourceWake;
use crate::timer::storage::holds_java_timer_log;
use crate::timer::storage::TimerLayout;
use crate::timer::storage::TimerLogAppend;
use crate::timer::storage::TimerStorage;
use crate::timer::timer_checkpoint::TimerCheckpoint;
use crate::timer::timer_checkpoint::TimerCheckpointSnapshot;
use crate::timer::timer_log::TimerLog;
use crate::timer::timer_metrics::TimerMetrics;
use crate::timer::timer_metrics::TimerMetricsSerializeWrapper;
use crate::timer::timer_wheel::TimerWheel;
use overdue::OverdueTimers;
use overdue::SourceBatch;
use overdue::SourceFrame;

pub const TIMER_TOPIC: &str = concat!("rmq_sys_", "wheel_timer");
pub const TIMER_OUT_MS: &str = MessageConst::PROPERTY_TIMER_OUT_MS;
pub const TIMER_ENQUEUE_MS: &str = MessageConst::PROPERTY_TIMER_ENQUEUE_MS;
pub const TIMER_DEQUEUE_MS: &str = MessageConst::PROPERTY_TIMER_DEQUEUE_MS;
pub const TIMER_ROLL_TIMES: &str = MessageConst::PROPERTY_TIMER_ROLL_TIMES;
pub const TIMER_DELETE_UNIQUE_KEY: &str = MessageConst::PROPERTY_TIMER_DEL_UNIQKEY;

pub const PUT_OK: i32 = 0;
pub const PUT_NEED_RETRY: i32 = 1;
pub const PUT_NO_RETRY: i32 = 2;
pub const DAY_SECS: i32 = 24 * 3600;
pub const DEFAULT_CAPACITY: usize = 1024;

// The total days in the timer wheel when precision is 1000ms.
// If the broker shutdown last more than the configured days, will cause message loss
pub const TIMER_WHEEL_TTL_DAY: i32 = 7;
pub const TIMER_BLANK_SLOTS: i32 = 60;
pub const MAGIC_DEFAULT: i32 = 1;
pub const MAGIC_ROLL: i32 = 1 << 1;
pub const MAGIC_DELETE: i32 = 1 << 2;
const EMPTY_TIMER_LOG_POS: i64 = -1;
pub(crate) const MIN_SCHEDULER_INTERVAL_MS: u64 = 100;
const MAX_FUTURE_CURSOR_SKEW_SLOTS: i64 = 2;
/// Writes one slot drain keeps in flight. Java runs three put threads; more concurrent puts let
/// the CommitLog append path merge them, which matters most when each put waits for a flush or
/// a replica.
const SLOT_DELIVERY_PIPELINE_DEPTH: usize = 32;
/// Drain entries read and converted together on one storage I/O thread. A chunk is a few
/// hundred microseconds of work, enough to cover the hand-off, and small enough that its writes
/// start while later chunks are still prepared. A batch no larger than one chunk is prepared on
/// the delivering task.
const PREPARE_CHUNK_ENTRIES: usize = 16;
/// Writes one delivery gets while `timerEnableRetryUntilSuccess` is off, as in Java.
pub(crate) const TIMER_WRITE_ATTEMPTS: u32 = 3;
/// How often a checkpoint deletes TimerLog files no pending timer reads; Java runs its TimerLog
/// cleanup every 30 seconds too.
const TIMER_LOG_CLEANUP_INTERVAL_MS: i64 = 30_000;

/// What one slot entry needs before the slot can move past it.
enum SlotEntryAction {
    /// Nothing to write: a recall tombstone, or a message a tombstone of the slot cancels.
    Skip { cancelled_topic: Option<CheetahString> },
    /// Writes a message that is not due yet back to the Timer topic for its next round.
    Roll {
        source_offset: i64,
        message: AppendMessage,
        real_topic: Option<CheetahString>,
    },
    /// Delivers a due message to its real topic.
    Deliver {
        source_offset: i64,
        message: AppendMessage,
        original_deliver_ms: i64,
    },
}

/// One drain entry with its payload read and converted, before the in-order pass decides
/// whether the slot can move past it. Preparing has no side effects, so a batch is prepared on
/// several threads.
enum PreparedSlotEntry {
    /// The CommitLog cannot return the payload, although it should still hold it.
    MissingPayload { queue_offset: i64 },
    /// CommitLog cleanup deleted the payload.
    CleanedUp,
    /// Not due yet; `message` is `None` when it cannot be written back.
    Roll {
        source_offset: i64,
        message: Option<AppendMessage>,
        real_topic: Option<CheetahString>,
    },
    /// Needs no write.
    Skip { cancelled_topic: Option<CheetahString> },
    /// The message carries no valid original deadline.
    InvalidDeadline {
        source_offset: i64,
        real_topic: Option<CheetahString>,
    },
    /// The slot is not due for this message yet.
    NotDue,
    /// Due, but it cannot be converted for its real topic.
    Unsupported { source_offset: i64 },
    /// Due and ready for its real topic.
    Deliver {
        source_offset: i64,
        message: AppendMessage,
        original_deliver_ms: i64,
    },
}

/// The wall time a drain batch is prepared against. The write of each delivery checks the
/// clock again.
#[derive(Clone, Copy)]
struct PrepareClock {
    now_ms: i64,
    floor_now_ms: i64,
    precision_ms: i64,
}

/// What a delivery write means for its slot entry.
enum SlotEntryDisposition {
    /// The message reached its topic.
    Written,
    /// The timer leaves the slot without a write, as `timerSkipUnknownError` or
    /// `timerEnableRetryUntilSuccess = false` allows.
    Dropped,
    /// The entry stays in the slot for a later attempt or an operator.
    Stays,
}

impl SlotEntryDisposition {
    fn slot_entry_done(self, counted_topic: Option<CheetahString>) -> Option<SlotEntryDone> {
        match self {
            Self::Written => Some(SlotEntryDone {
                counted_topic,
                dequeued: true,
            }),
            Self::Dropped => Some(SlotEntryDone {
                counted_topic,
                dequeued: false,
            }),
            Self::Stays => None,
        }
    }
}

/// What a completed slot entry adds to the timer metrics.
struct SlotEntryDone {
    /// Real topic whose timing count drops by one.
    counted_topic: Option<CheetahString>,
    /// Whether the entry left the timer through a write.
    dequeued: bool,
}

/// Where a timer write goes.
enum TimerWriteTarget {
    /// Back to the Timer topic, for the timer's next round.
    NextRound,
    /// To the timer's real topic, and to its real queue when it names one.
    Real {
        topic: CheetahString,
        queue_id: Option<i32>,
    },
}

/// Why a due timer cannot be written to its real topic.
enum InvalidRealTarget {
    MissingTopic,
    InvalidQueue,
}

#[derive(Clone, Copy, Debug)]
struct RecoveredTimerState {
    read_time_ms: i64,
    queue_offset: i64,
}

/// Timer files of one format, loaded and recovered.
struct LoadedTimerStorage {
    checkpoint: TimerCheckpoint,
    storage: TimerStorage,
    recovered: RecoveredTimerState,
}

/// The read slot and drain cursor of the checkpoint a store loads from.
#[derive(Clone, Copy, Debug)]
struct CommittedDrain {
    slot_time_ms: i64,
    /// Generation of the slot's remaining entries, then the processed count as page and record.
    cursor: (u64, u32, u32),
}

/// A wall-clock time paired with the Timer CQ max offset read after it.
///
/// Once the enqueue cursor reaches `queue_offset`, every Timer CQ entry that was visible at
/// `observed_at_ms` has been indexed.
#[derive(Clone, Copy, Debug)]
struct SourceVisibilitySnapshot {
    observed_at_ms: i64,
    queue_offset: i64,
}

/// One Source batch, planned against the wheel before anything is written.
///
/// A record links to the previous record of its slot, which can be an earlier record of the same
/// batch, so record positions are assigned from the timer log end before the batch is appended.
struct TimerIndexPlan {
    layout: TimerLayout,
    /// Timer log end once the planned records are written.
    log_end: i64,
    records: Vec<TimerLogAppend>,
    /// Position of each planned record.
    positions: Vec<i64>,
    /// Every touched slot as it stands after the batch.
    slots: BTreeMap<i64, Slot>,
    sources: Vec<IndexedTimerSource>,
}

impl TimerIndexPlan {
    fn new(log_end: i64, layout: TimerLayout) -> Self {
        Self {
            layout,
            log_end,
            records: Vec::new(),
            positions: Vec::new(),
            slots: BTreeMap::new(),
            sources: Vec::new(),
        }
    }

    /// Plans `append` after the records planned so far and returns its position.
    fn push_record(&mut self, append: TimerLogAppend) -> i64 {
        let position = self.layout.place(self.log_end);
        self.log_end = self.layout.end_after(position);
        self.records.push(append);
        self.positions.push(position);
        position
    }
}

/// Metric inputs of one planned source, reported once its batch is committed.
struct IndexedTimerSource {
    real_topic: Option<CheetahString>,
    deliver_time_ms: i64,
    born_timestamp: i64,
    is_delete: bool,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct TimerDeleteIdentity {
    key: CheetahString,
    generation: u64,
}

/// Result of reading and decoding a Timer payload from the CommitLog.
///
/// Invalid locators and unavailable or malformed payload bytes are bounded dispositions used by
/// the existing quarantine path, not operational storage errors.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "the public read result preserves the decoded StoredMessage payload by value"
)]
pub enum TimerPayloadReadResult {
    /// The CommitLog payload decoded successfully.
    Decoded(StoredMessage),
    /// The locator is empty, negative, or exceeds the caller's byte budget.
    InvalidLocator,
    /// The CommitLog no longer contains the requested payload.
    Missing,
    /// The selected CommitLog range is shorter than declared.
    ShortRead,
    /// The selected bytes are not a supported message record.
    Decode,
}

struct ActiveSlotDrain {
    plan: SlotDrainPlan,
    delete_keys: Arc<HashSet<TimerDeleteIdentity>>,
}

/// One storage the due stage delivers from, with its read cursor and slot drains.
struct DeliveryTrack<'a> {
    storage: &'a TimerStorage,
    read_time_ms: &'a AtomicI64,
    slot_drains: &'a Mutex<HashMap<i64, ActiveSlotDrain>>,
    /// Root under which slot drains spill.
    drain_root: &'a str,
}

/// The file format that was active before `timerFileFormat` changed. It no longer indexes new
/// timers; it delivers the ones it holds, and receives recalls that may target them, until it is
/// empty.
struct DrainingTimerStorage {
    format: TimerFileFormat,
    storage: TimerStorage,
    checkpoint: TimerCheckpoint,
    read_time_ms: AtomicI64,
    slot_drains: Mutex<HashMap<i64, ActiveSlotDrain>>,
    drain_root: String,
    /// Latest slot that held records when draining started. Nothing new reaches the storage, so
    /// a recall for a later slot cannot target it.
    horizon_ms: i64,
}

/// A loaded storage of either role.
enum LoadedStorage {
    Active(Arc<TimerStorage>),
    Draining(Arc<DrainingTimerStorage>),
}

impl LoadedStorage {
    fn get(&self) -> &TimerStorage {
        match self {
            Self::Active(storage) => storage,
            Self::Draining(draining) => &draining.storage,
        }
    }
}

impl DrainingTimerStorage {
    fn track(&self) -> DeliveryTrack<'_> {
        DeliveryTrack {
            storage: &self.storage,
            read_time_ms: &self.read_time_ms,
            slot_drains: &self.slot_drains,
            drain_root: &self.drain_root,
        }
    }

    /// Whether every timer it held is delivered or rolled into the active format.
    fn is_empty(&self) -> bool {
        self.slot_drains.lock().is_empty()
            && self
                .storage
                .latest_slot_with_records(self.read_time_ms.load(Ordering::Acquire))
                .is_none()
    }
}

struct AtomicActivityGuard<'a> {
    counter: &'a AtomicUsize,
    gate: &'a RwLock<()>,
}

impl<'a> AtomicActivityGuard<'a> {
    fn new(counter: &'a AtomicUsize, gate: &'a RwLock<()>) -> Self {
        let _gate = gate.read();
        counter.fetch_add(1, Ordering::AcqRel);
        Self { counter, gate }
    }
}

impl Drop for AtomicActivityGuard<'_> {
    fn drop(&mut self) {
        let _gate = self.gate.read();
        self.counter.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PersistenceStage {
    BeforeTimerLog,
    AfterTimerLog,
    AfterTimerWheel,
    AfterCheckpoint,
}

#[cfg(test)]
type PersistenceObserver = Arc<dyn Fn(PersistenceStage) -> std::io::Result<()> + Send + Sync>;

/// Narrow Store capabilities used by Timer's active runtime path.
#[derive(Clone)]
pub(crate) struct TimerStoreContext {
    consume_queues: ConsumeQueueLookupHandle,
    commit_log: CommitLogReadHandle,
    message_write: TimerMessageWriteHandle,
    source_wake: Arc<TimerSourceWake>,
}

impl TimerStoreContext {
    pub(crate) fn new(
        consume_queues: ConsumeQueueLookupHandle,
        commit_log: CommitLogReadHandle,
        message_write: TimerMessageWriteHandle,
        source_wake: Arc<TimerSourceWake>,
    ) -> Self {
        Self {
            consume_queues,
            commit_log,
            message_write,
            source_wake,
        }
    }

    pub(crate) fn find_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        self.consume_queues.find_or_create_consume_queue(topic, queue_id)
    }

    pub(crate) fn commit_log(&self) -> &CommitLogReadHandle {
        &self.commit_log
    }

    pub(crate) fn source_wake(&self) -> &TimerSourceWake {
        &self.source_wake
    }

    pub(crate) fn look_message_by_offset_with_size(&self, commit_log_offset: i64, size: i32) -> Option<StoredMessage> {
        let result = self.commit_log.get_message(commit_log_offset, size)?;
        decode_timer_frame(&result.get_bytes()?, true).ok()
    }

    /// Whether CommitLog cleanup has deleted the file that held `commit_log_offset`.
    pub(crate) fn is_cleaned_up(&self, commit_log_offset: i64) -> bool {
        commit_log_offset < self.commit_log.get_min_offset()
    }

    pub(crate) async fn put_message(&self, message: AppendMessage) -> crate::base::message_result::PutMessageResult {
        self.message_write.put_message(message).await
    }
}

pub struct TimerMessageStore {
    runtime_scope: crate::runtime::StoreRuntimeScope,
    otel_timer_metrics: TimerMetricsRecorder,
    otel_store_metrics: StoreMetricsRecorder,
    pub curr_read_time_ms: AtomicI64,
    pub curr_queue_offset: AtomicI64,
    pub last_enqueue_but_expired_time: u64,
    pub last_enqueue_but_expired_store_time: u64,
    /// When the enqueue stage last read a timer source, and how long that source had waited then.
    last_source_read_time_ms: AtomicI64,
    last_source_wait_ms: AtomicI64,
    pub timer_metrics: TimerMetrics,
    store_context: Option<TimerStoreContext>,
    message_store_config: Arc<MessageStoreConfig>,
    timer_checkpoint: Mutex<Option<TimerCheckpoint>>,
    /// The loaded TimerLog and TimerWheel. Callers clone the handle out of the lock, so file I/O
    /// never runs under it.
    timer_storage: Mutex<Option<Arc<TimerStorage>>>,
    /// The previously active file format while it still holds timers.
    draining: Mutex<Option<Arc<DrainingTimerStorage>>>,
    storage_metrics: Arc<TimerStorageMetrics>,
    slot_drains: Mutex<HashMap<i64, ActiveSlotDrain>>,
    clock: RwLock<Arc<dyn TimerClock>>,
    role_state: TimerRoleState,
    should_running_dequeue: AtomicBool,
    enqueue_suspended: AtomicBool,
    process_lock: AsyncMutex<()>,
    enqueue_stage_lock: Mutex<()>,
    due_stage_lock: AsyncMutex<()>,
    checkpoint_lock: Mutex<()>,
    persistence_gate: RwLock<()>,
    active_source_mutations: AtomicUsize,
    active_due_mutations: AtomicUsize,
    pending_progress: AtomicBool,
    /// Wall time of the last TimerLog cleanup; `0` before the first.
    last_timer_log_cleanup_ms: AtomicI64,
    /// Latest wall-clock time at which every visible Timer CQ entry was indexed; `0` until the
    /// first snapshot resolves. Due delivery drains only slots that end at or before it.
    source_visible_through_ms: AtomicI64,
    /// The oldest unresolved snapshot. It is kept, not replaced, so the watermark still advances
    /// while new sources arrive faster than one enqueue pass drains them.
    pending_source_visibility: Mutex<Option<SourceVisibilitySnapshot>>,
    scheduler_group: Mutex<Option<rocketmq_runtime::TaskGroup>>,
    scheduler_tasks: Mutex<Option<ScheduledTaskGroup>>,
    pipeline: Mutex<Option<Arc<TimerPipeline>>>,
    quarantine_manifest: QuarantineManifest,
    /// Failed write attempts per Timer CQ offset, kept only while `timerEnableRetryUntilSuccess`
    /// is off.
    write_failures: Mutex<HashMap<i64, u32>>,
    enqueue_tps_counter: TimerTpsCounter,
    dequeue_tps_counter: TimerTpsCounter,
    #[cfg(test)]
    persistence_observer: Mutex<Option<PersistenceObserver>>,
}

impl TimerMessageStore {
    pub fn load(&self) -> bool {
        // Under `native`, this engine still delivers the timers it admitted before the switch.
        if self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline {
            error!("extended timer timeline is configured but its storage capability is not installed");
            return false;
        }
        let root_dir = self.message_store_config.store_path_root_dir.as_str();
        if self.quarantine_manifest.load().is_err() {
            error!(source_present = true, "load timer quarantine manifest failed");
            return false;
        }
        if self.message_store_config.timer_policy_snapshot().is_err() {
            error!("load timer store failed because timer configuration is invalid");
            return false;
        }
        if self.role_state.load().is_err() {
            error!(source_present = true, "load timer role epoch failed");
            return false;
        }
        let Some((loaded, draining)) = self.load_timer_formats(root_dir) else {
            return false;
        };
        let LoadedTimerStorage {
            checkpoint: timer_checkpoint,
            storage,
            recovered: recovered_state,
        } = loaded;
        // Recovery keeps the drain cursor with the read slot it names.
        let committed_drain = CommittedDrain {
            slot_time_ms: recovered_state.read_time_ms,
            cursor: timer_checkpoint.drain_cursor(),
        };

        self.curr_read_time_ms
            .store(recovered_state.read_time_ms, Ordering::Relaxed);
        self.curr_queue_offset
            .store(recovered_state.queue_offset, Ordering::Relaxed);
        let storage = Arc::new(storage);
        *self.timer_checkpoint.lock() = Some(timer_checkpoint);
        *self.timer_storage.lock() = Some(Arc::clone(&storage));
        if let Err(_error) = self.restore_partial_slot_drain(&self.active_track(&storage), committed_drain) {
            error!(source_present = true, "restore the partially drained timer slot failed");
            return false;
        }
        if let Some(draining) = draining {
            let committed_drain = CommittedDrain {
                slot_time_ms: draining.read_time_ms.load(Ordering::Acquire),
                cursor: draining.checkpoint.drain_cursor(),
            };
            if let Err(_error) = self.restore_partial_slot_drain(&draining.track(), committed_drain) {
                error!(
                    source_present = true,
                    "restore the partially drained slot of the draining timer format failed"
                );
                return false;
            }
            *self.draining.lock() = Some(Arc::new(draining));
        }
        let _ = self.timer_metrics.load();
        self.refresh_timer_backlog_distribution();
        if self.should_check_and_revise_metrics() {
            self.check_and_revise_metrics();
            if self.timer_metrics.persist().is_err() {
                error!(source_present = true, "persist revised timer metrics failed");
                return false;
            }
        }
        true
    }

    /// Loads the configured file format and, after a switch, the previously active one for
    /// draining. The previous format loads first: the Timer CQ offset it committed is where the
    /// configured format starts indexing, so no Timer CQ entry is indexed twice.
    fn load_timer_formats(&self, root_dir: &str) -> Option<(LoadedTimerStorage, Option<DrainingTimerStorage>)> {
        let configured = self.message_store_config.timer_file_format;
        let registry = match TimerFormatRegistry::load(root_dir) {
            Ok(registry) => registry,
            Err(_error) => {
                error!(source_present = true, "load the timer file format registry failed");
                return None;
            }
        };
        let other_has_records = match self.format_has_records(other_format(configured), root_dir) {
            Ok(present) => present,
            Err(_error) => {
                error!(
                    source_present = true,
                    "inspect the timer files of the other format failed"
                );
                return None;
            }
        };
        let plan = plan_formats(configured, registry, other_has_records);
        let previous = match plan.draining {
            Some(format) => Some((format, self.load_format(format, root_dir)?)),
            None => None,
        };
        let mut active = self.load_format(configured, root_dir)?;
        if let Some((format, previous)) = previous.as_ref() {
            if plan.handover_from == Some(*format) {
                let queue_offset = previous.recovered.queue_offset;
                active.recovered.queue_offset = queue_offset;
                active.checkpoint.set_last_timer_queue_offset(queue_offset);
                active.checkpoint.set_master_timer_queue_offset(queue_offset);
                if active.checkpoint.flush().is_err() {
                    error!(
                        source_present = true,
                        "hand the timer queue cursor to the new file format failed"
                    );
                    return None;
                }
                warn!(
                    from = format.as_str(),
                    to = configured.as_str(),
                    "timerFileFormat changed; the new format indexes from where the previous one stopped"
                );
            }
        }
        let draining = previous.and_then(|(format, previous)| Self::start_draining(format, previous, root_dir));
        let settled = TimerFormatRegistry {
            active: configured,
            draining: draining.as_ref().map(|draining| draining.format),
        };
        if registry != Some(settled) && settled.persist(root_dir).is_err() {
            error!(source_present = true, "persist the timer file format registry failed");
            return None;
        }
        Some((active, draining))
    }

    fn load_format(&self, format: TimerFileFormat, root_dir: &str) -> Option<LoadedTimerStorage> {
        match format {
            TimerFileFormat::RustV2 => self.load_rust_v2_storage(root_dir),
            TimerFileFormat::Java => self.load_java_storage(root_dir),
        }
    }

    /// Whether `format` has indexed timers in the store at `root_dir`.
    fn format_has_records(&self, format: TimerFileFormat, root_dir: &str) -> std::io::Result<bool> {
        match format {
            TimerFileFormat::RustV2 => rust_v2_timer_records_present(root_dir),
            TimerFileFormat::Java => holds_java_timer_log(
                Path::new(&get_timer_log_path(root_dir)),
                self.message_store_config.mapped_file_size_timer_log as u64,
            ),
        }
    }

    /// Keeps a previously active format while it still holds timers to deliver.
    fn start_draining(
        format: TimerFileFormat,
        previous: LoadedTimerStorage,
        root_dir: &str,
    ) -> Option<DrainingTimerStorage> {
        let read_time_ms = previous.recovered.read_time_ms;
        let Some(horizon_ms) = previous.storage.latest_slot_with_records(read_time_ms) else {
            previous.storage.shutdown();
            return None;
        };
        warn!(
            format = format.as_str(),
            "the previous timer file format delivers the timers it holds until it is empty"
        );
        Some(DrainingTimerStorage {
            format,
            storage: previous.storage,
            checkpoint: previous.checkpoint,
            read_time_ms: AtomicI64::new(read_time_ms),
            slot_drains: Mutex::new(HashMap::new()),
            drain_root: Path::new(root_dir)
                .join("timer")
                .join("draining")
                .to_string_lossy()
                .into_owned(),
            horizon_ms,
        })
    }

    /// Loads the Rust V2 files and recovers them to their last committed checkpoint.
    fn load_rust_v2_storage(&self, root_dir: &str) -> Option<LoadedTimerStorage> {
        // A Java log or wheel at the legacy names belongs to the Java format, not to a V1 store.
        let java_files = match self.format_has_records(TimerFileFormat::Java, root_dir) {
            Ok(java_files) => java_files,
            Err(_error) => {
                error!(source_present = true, "inspect the timer log directory failed");
                return None;
            }
        };
        let fingerprint = match self.timer_storage_fingerprint() {
            Some(fingerprint) => fingerprint,
            None => {
                error!("load timer storage format rejected the configured policy");
                return None;
            }
        };
        let format_path = PathBuf::from(root_dir).join("timer-v2").join("FORMAT");
        if fingerprint.load_or_create(&format_path).is_err() {
            error!(source_present = true, "load timer storage fingerprint failed");
            return None;
        }
        let timer_checkpoint =
            match TimerCheckpoint::new_with_policy(get_timer_check_path(root_dir), fingerprint.policy_hash()) {
                Ok(timer_checkpoint) => timer_checkpoint,
                Err(_error) => {
                    error!(source_present = true, "load timer checkpoint failed");
                    return None;
                }
            };

        let mut timer_log = TimerLog::with_metrics(
            get_timer_log_path(root_dir),
            self.message_store_config.mapped_file_size_timer_log,
            Arc::clone(&self.storage_metrics),
        );
        if java_files {
            timer_log = timer_log.ignoring_legacy_file();
        }
        if timer_log.load().is_err() {
            error!(source_present = true, "load timer log failed");
            return None;
        }
        let timer_log_len = match timer_log.durable_length() {
            Ok(length) => length as i64,
            Err(_error) => {
                error!(
                    source_present = true,
                    "read timer log length during checkpoint selection failed"
                );
                return None;
            }
        };
        if timer_checkpoint.local_generation() > 0 {
            match timer_checkpoint.select_for_storage(timer_log_len, None) {
                Ok(true) => {}
                Ok(false) => {
                    error!("no V2 timer checkpoint references available durable log data");
                    return None;
                }
                Err(_error) => {
                    error!(
                        source_present = true,
                        "select timer checkpoint against durable log failed"
                    );
                    return None;
                }
            }
        }

        let mut timer_wheel = TimerWheel::with_page_size_and_metrics(
            get_timer_wheel_path(root_dir),
            TIMER_WHEEL_TTL_DAY as usize * DAY_SECS as usize,
            self.message_store_config.timer_precision_ms,
            4_096,
            Arc::clone(&self.storage_metrics),
        );
        if java_files {
            timer_wheel = timer_wheel.ignoring_legacy_file();
        }
        if let Err(_first_error) = timer_wheel.load_at_generation(timer_checkpoint.wheel_generation()) {
            let rejected_generation = timer_checkpoint.local_generation();
            let fallback_loaded = rejected_generation > 0
                && timer_checkpoint
                    .select_for_storage(timer_log_len, Some(rejected_generation))
                    .ok()
                    .unwrap_or(false)
                && timer_wheel
                    .load_at_generation(timer_checkpoint.wheel_generation())
                    .is_ok();
            if !fallback_loaded {
                let rebuilt_slots = match self.rebuild_timer_wheel_from_log(&timer_checkpoint, &timer_log) {
                    Ok(slots) => slots,
                    Err(_rebuild_error) => {
                        error!(
                            source_present = true,
                            "rebuilding the timer wheel from committed data failed"
                        );
                        return None;
                    }
                };
                if let Err(_rebuild_error) =
                    timer_wheel.load_rebuilt(timer_checkpoint.wheel_generation(), &rebuilt_slots)
                {
                    error!(source_present = true, "installing rebuilt timer wheel pages failed");
                    return None;
                }
                warn!("rebuilt timer wheel pages from committed timer data");
            } else {
                warn!("selected an earlier timer checkpoint because the latest wheel pages were invalid");
            }
        }

        let recovered = match self.recover_and_revise(&timer_checkpoint, &timer_log, &timer_wheel) {
            Ok(recovered) => recovered,
            Err(_error) => {
                error!(source_present = true, "recover timer state failed");
                return None;
            }
        };
        Some(LoadedTimerStorage {
            checkpoint: timer_checkpoint,
            storage: TimerStorage::RustV2 {
                log: timer_log,
                wheel: timer_wheel,
            },
            recovered,
        })
    }

    /// Loads the Apache RocketMQ 5.x `timerlog`, `timerwheel` and `config/timercheck`, and
    /// recovers them with Java's rules.
    fn load_java_storage(&self, root_dir: &str) -> Option<LoadedTimerStorage> {
        // A Java unit stores the distance from its write time to its slot as an int.
        if i32::try_from(self.timer_roll_window_ms()).is_err() {
            error!("timerRollWindowSlot is too long for the Java timer format, which keeps delays within an int");
            return None;
        }
        let checkpoint = match TimerCheckpoint::new_java(get_timer_check_path(root_dir)) {
            Ok(checkpoint) => checkpoint,
            Err(_error) => {
                error!(source_present = true, "load the Java timer checkpoint failed");
                return None;
            }
        };
        let log = match JavaTimerLog::new(
            get_timer_log_path(root_dir),
            self.message_store_config.mapped_file_size_timer_log as u64,
        ) {
            Ok(log) => log,
            Err(_error) => {
                error!(source_present = true, "the Java timer log file size is invalid");
                return None;
            }
        };
        if log.load().is_err() {
            error!(source_present = true, "load the Java timer log failed");
            return None;
        }
        let precision_ms = i64::try_from(self.message_store_config.timer_precision_ms).unwrap_or(i64::MAX);
        let wheel = match JavaTimerWheel::open(
            get_timer_wheel_path(root_dir),
            TIMER_WHEEL_TTL_DAY as usize * DAY_SECS as usize,
            precision_ms,
        ) {
            Ok(wheel) => wheel,
            Err(_error) => {
                error!(source_present = true, "load the Java timer wheel failed");
                return None;
            }
        };
        let recovered = match self.recover_java_storage(&checkpoint, &log, &wheel) {
            Ok(recovered) => recovered,
            Err(_error) => {
                error!(source_present = true, "recover the Java timer files failed");
                return None;
            }
        };
        Some(LoadedTimerStorage {
            checkpoint,
            storage: TimerStorage::Java { log, wheel },
            recovered,
        })
    }

    /// Recovers Java-format files as Java's `TimerMessageStore.recover` does. The TimerLog is
    /// checked from one file before the last flush position, every valid unit is linked back
    /// into its wheel slot, and the log is cut at the first invalid unit. Slots that still point
    /// past the log end are rescanned from their first unit and then dropped. The Timer CQ
    /// cursor follows the last unit's source message, but never passes the master's.
    ///
    /// Units written after the last checkpoint stay, and their Timer CQ entries are indexed
    /// again when the master offset lags them, as in Java; delivery is at least once.
    fn recover_java_storage(
        &self,
        checkpoint: &TimerCheckpoint,
        log: &JavaTimerLog,
        wheel: &JavaTimerWheel,
    ) -> std::io::Result<RecoveredTimerState> {
        let begin = u64::try_from(checkpoint.last_timer_log_flush_pos())
            .unwrap_or_default()
            .saturating_sub(log.file_size());
        let mut last_unit = None;
        let log_end = log
            .recover(begin, JavaTimerLogScan::Repair, |offset, unit| {
                wheel.revise_last_pos(unit.slot_time_ms(), offset as i64);
                last_unit = Some(*unit);
            })
            .map_err(std::io::Error::other)?;
        let log_end = i64::try_from(log_end).map_err(std::io::Error::other)?;

        let read_time_ms = self.recover_read_time_ms(checkpoint.last_read_time_ms());
        let min_first = wheel.check_phy_pos(read_time_ms, log_end);
        if min_first < log_end {
            warn!("recheck the timer log because the timer wheel points past its end");
            log.recover(
                u64::try_from(min_first).unwrap_or_default(),
                JavaTimerLogScan::Revise,
                |offset, unit| wheel.revise_last_pos(unit.slot_time_ms(), offset as i64),
            )
            .map_err(std::io::Error::other)?;
        }
        if wheel.clear_slots_beyond(log_end) > 0 {
            warn!("dropped timer wheel slots whose units are past the recovered timer log end");
        }

        let resumed_offset = last_unit
            .and_then(|unit| self.look_store_message(unit.commit_log_offset, unit.size))
            .map(|message| message.meta.queue_offset.saturating_add(1))
            .unwrap_or_else(|| checkpoint.last_timer_queue_offset());
        let queue_offset = self.recover_queue_offset(resumed_offset.min(checkpoint.master_timer_queue_offset().max(0)));

        checkpoint.set_last_read_time_ms(read_time_ms);
        checkpoint.set_last_timer_queue_offset(queue_offset);
        checkpoint.set_master_timer_queue_offset(queue_offset);
        checkpoint.set_last_timer_log_flush_pos(log_end);
        log.flush().map_err(std::io::Error::other)?;
        wheel.flush().map_err(std::io::Error::other)?;
        checkpoint.flush()?;
        Ok(RecoveredTimerState {
            read_time_ms,
            queue_offset,
        })
    }

    pub fn start(self: &Arc<Self>) {
        let mut scheduler_group_guard = self.scheduler_group.lock();
        if scheduler_group_guard.is_some() {
            return;
        }

        // A running stage keeps going while its batches come back full, so the tick only
        // restarts idle stages. Like Java's idle wait, it polls ten times per precision interval.
        // Reput wakes the Source stage as soon as Timer topic records are dispatched.
        let interval_ms = (self.message_store_config.timer_precision_ms / 10).max(MIN_SCHEDULER_INTERVAL_MS);
        let scheduler_group = crate::runtime::task_group(&self.runtime_scope, "rocketmq-store.timer.scheduler");
        let pipeline = match TimerPipeline::new(&self.runtime_scope, &self.message_store_config) {
            Some(pipeline) => pipeline,
            None => {
                error!("failed to create TimerMessageStore pipeline: invalid configuration");
                return;
            }
        };
        if !pipeline.spawn(
            &scheduler_group,
            JavaCompatEngine::new(Arc::clone(self)),
            self.message_store_config.timer_put_message_thread_num,
            self.message_store_config.timer_get_message_thread_num,
            self.message_store_config.timer_completion_gap_limit,
            self.store_context
                .as_ref()
                .map(|store_context| store_context.source_wake.subscribe()),
        ) {
            error!("failed to spawn TimerMessageStore pipeline: scheduler closed");
            pipeline.close();
            scheduler_group.cancel();
            return;
        }
        let scheduler_tasks = ScheduledTaskGroup::new(scheduler_group.clone());
        let scheduler = Arc::clone(self);
        let scheduled_pipeline = Arc::clone(&pipeline);
        if let Err(_error) = scheduler_tasks.schedule(
            ScheduledTaskConfig::fixed_delay("timer-message-scheduler", Duration::from_millis(interval_ms)),
            ScheduledExecutionPolicy::default(),
            move || {
                let scheduler = scheduler.clone();
                let pipeline = Arc::clone(&scheduled_pipeline);
                async move {
                    pipeline.submit_tick(scheduler.capture_delivery_epoch());
                }
            },
        ) {
            error!(source_present = true, "failed to spawn TimerMessageStore scheduler");
            pipeline.close();
            scheduler_group.cancel();
            return;
        }
        *self.pipeline.lock() = Some(pipeline);
        *self.scheduler_tasks.lock() = Some(scheduler_tasks);
        *scheduler_group_guard = Some(scheduler_group);
    }

    pub fn is_reject(&self, deliver_ms: u64) -> bool {
        if self.message_store_config.timer_congest_num_each_slot == 0 {
            return false;
        }
        self.get_timer_wheel_slot(deliver_ms as i64)
            .map(|slot| slot.num as usize > self.message_store_config.timer_congest_num_each_slot)
            .unwrap_or(false)
    }

    pub fn get_dequeue_behind(&self) -> i64 {
        self.get_dequeue_behind_millis() / 1000
    }

    pub fn get_dequeue_behind_millis(&self) -> i64 {
        self.clock
            .read()
            .wall_time_ms()
            .saturating_sub(self.curr_read_time_ms.load(Ordering::Relaxed))
    }

    /// How long the last indexed timer source waited in the timer topic, in milliseconds.
    /// Returns 0 when no source was read in the last two seconds, and never a negative value.
    pub fn get_enqueue_behind_millis(&self) -> i64 {
        let now_ms = self.clock.read().wall_time_ms();
        let since_read_ms = now_ms.saturating_sub(self.last_source_read_time_ms.load(Ordering::Acquire));
        // A read time ahead of the clock means the clock moved back, so that read is not recent.
        if (0..2000).contains(&since_read_ms) {
            self.last_source_wait_ms.load(Ordering::Relaxed)
        } else {
            0
        }
    }

    pub fn get_enqueue_behind(&self) -> i64 {
        self.get_enqueue_behind_millis() / 1000
    }

    pub fn get_enqueue_behind_messages(&self) -> i64 {
        let temp_queue_offset = self.curr_queue_offset.load(Ordering::Relaxed);
        let consume_queue = self.find_store_consume_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0);
        let max_offset_in_queue = match consume_queue {
            Some(queue) => queue.read().get_max_offset_in_queue(),
            None => 0,
        };
        max_offset_in_queue - temp_queue_offset
    }

    pub fn get_all_congest_num(&self) -> i64 {
        let active = self
            .timer_storage()
            .map(|storage| storage.all_num(self.curr_read_time_ms.load(Ordering::Relaxed)))
            .unwrap_or_default();
        let draining = self
            .draining_storage()
            .map(|draining| draining.storage.all_num(draining.read_time_ms.load(Ordering::Relaxed)))
            .unwrap_or_default();
        active.saturating_add(draining)
    }

    /// The occupied slots of each loaded storage from its read cursor on: the active format's,
    /// then the draining one's. The wheels are read first, so no log is read under a wheel lock.
    fn pending_slots(&self) -> Vec<(LoadedStorage, Vec<Slot>)> {
        let mut storages = Vec::with_capacity(2);
        if let Some(storage) = self.timer_storage() {
            storages.push((
                LoadedStorage::Active(storage),
                self.curr_read_time_ms.load(Ordering::Relaxed),
            ));
        }
        if let Some(draining) = self.draining_storage() {
            let read_time_ms = draining.read_time_ms.load(Ordering::Relaxed);
            storages.push((LoadedStorage::Draining(draining), read_time_ms));
        }
        storages
            .into_iter()
            .map(|(storage, read_time_ms)| {
                let mut slots = Vec::new();
                storage.get().visit_occupied_slots(|slot| {
                    if slot.time_ms > 0 && slot.time_ms >= read_time_ms {
                        slots.push(slot);
                    }
                });
                (storage, slots)
            })
            .collect()
    }

    /// Indexed timer messages per real topic, and the wheel's records over `timerDist` by their
    /// remaining time. The topic counts are the timing counters the stages maintain; the
    /// distribution is summed from wheel slot counts, like Java's `calcTimerDistribution`. No
    /// payload is read and the wheel is not copied, so metric callbacks can poll it.
    pub fn runtime_backlog_metrics(&self) -> (HashMap<String, i64>, HashMap<i32, i64>) {
        let distribution = self.wheel_backlog_distribution();
        self.timer_metrics
            .replace_timing_distribution_snapshot(distribution.clone());
        let topics = self
            .timer_metrics
            .get_timing_count_snapshot()
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .collect();
        (topics, distribution)
    }

    pub fn get_enqueue_tps(&self) -> f32 {
        self.enqueue_tps_counter.get_tps(current_millis() as i64)
    }

    pub fn get_dequeue_tps(&self) -> f32 {
        self.dequeue_tps_counter.get_tps(current_millis() as i64)
    }

    pub fn storage_metrics_snapshot(&self) -> TimerStorageMetricsSnapshot {
        self.storage_metrics.snapshot()
    }

    fn read_source_frames(&self, locators: &[(i64, i32)], max_bytes: usize) -> Vec<TimerSourceRead> {
        let Some(store_context) = self.store_context.as_ref() else {
            return locators.iter().map(|_| TimerSourceRead::Missing).collect();
        };
        read_timer_source_frames(&store_context.commit_log, locators, max_bytes)
    }

    /// Returns the immutable normalization policy fingerprint written at timer admission.
    pub fn normalization_policy_fingerprint(&self) -> Option<u64> {
        self.message_store_config.timer_policy_fingerprint().ok()
    }

    pub fn is_should_running_dequeue(&self) -> bool {
        self.should_running_dequeue.load(Ordering::Acquire) && self.role_state.is_active()
    }

    pub fn timer_metrics_wrapper(&self) -> TimerMetricsSerializeWrapper {
        self.timer_metrics.to_wrapper()
    }

    pub fn timer_metrics_payload(&self) -> Vec<u8> {
        self.timer_metrics.encode().into_bytes()
    }

    pub fn timer_checkpoint_payload(&self) -> Option<Vec<u8>> {
        self.timer_checkpoint
            .lock()
            .as_ref()
            .map(|timer_checkpoint| timer_checkpoint.snapshot().encode())
    }

    pub fn timer_checkpoint_snapshot(&self) -> Option<TimerCheckpointSnapshot> {
        self.timer_checkpoint
            .lock()
            .as_ref()
            .map(|timer_checkpoint| timer_checkpoint.snapshot())
    }

    pub fn sync_checkpoint_from_master(&self, snapshot: &TimerCheckpointSnapshot) -> std::io::Result<bool> {
        let _checkpoint_guard = self.checkpoint_lock.lock();
        let _persistence_guard = self.persistence_gate.write();
        if self.active_source_mutations.load(Ordering::Acquire) > 0
            || self.active_due_mutations.load(Ordering::Acquire) > 0
            || !self.slot_drains.lock().is_empty()
        {
            return Ok(false);
        }
        let checkpoint_guard = self.timer_checkpoint.lock();
        let Some(timer_checkpoint) = checkpoint_guard.as_ref() else {
            return Ok(false);
        };
        timer_checkpoint.sync_from_master_snapshot(snapshot);
        let caught_up = self.curr_queue_offset.load(Ordering::Relaxed) >= snapshot.master_timer_queue_offset();
        if caught_up {
            timer_checkpoint.set_last_read_time_ms(snapshot.last_read_time_ms());
        }
        timer_checkpoint.flush()?;
        Ok(true)
    }

    /// Creates a standalone Timer store from immutable configuration.
    ///
    /// Store-owned Timer instances should instead be created by
    /// [`crate::message_store::local_file_message_store::LocalFileMessageStore::wire_owned_root_dependencies`],
    /// which injects
    /// narrow queue, CommitLog-read, and message-write capabilities.
    pub fn new_with_message_store_config(
        message_store_config: Arc<MessageStoreConfig>,
        service_context: rocketmq_runtime::ChildServiceContext,
    ) -> Self {
        Self::new_with_runtime_scope(
            message_store_config,
            crate::runtime::StoreRuntimeScope::new(service_context),
        )
    }

    fn new_with_runtime_scope(
        message_store_config: Arc<MessageStoreConfig>,
        runtime_scope: crate::runtime::StoreRuntimeScope,
    ) -> Self {
        Self::new_with_runtime_scope_and_telemetry(
            message_store_config,
            runtime_scope,
            TimerMetricsRecorder::noop(),
            StoreMetricsRecorder::noop(),
        )
    }

    fn new_with_runtime_scope_and_telemetry(
        message_store_config: Arc<MessageStoreConfig>,
        runtime_scope: crate::runtime::StoreRuntimeScope,
        otel_timer_metrics: TimerMetricsRecorder,
        otel_store_metrics: StoreMetricsRecorder,
    ) -> Self {
        let timer_metrics_path = get_timer_metrics_path(message_store_config.store_path_root_dir.as_str());
        let role_state = TimerRoleState::new(message_store_config.store_path_root_dir.as_str());
        let quarantine_manifest = QuarantineManifest::new(message_store_config.store_path_root_dir.as_str());
        Self {
            runtime_scope,
            otel_timer_metrics,
            otel_store_metrics,
            curr_read_time_ms: AtomicI64::new(0),
            curr_queue_offset: AtomicI64::new(0),
            last_enqueue_but_expired_time: 0,
            last_enqueue_but_expired_store_time: 0,
            last_source_read_time_ms: AtomicI64::new(0),
            last_source_wait_ms: AtomicI64::new(0),
            timer_metrics: TimerMetrics::new(Some(timer_metrics_path)),
            store_context: None,
            message_store_config,
            timer_checkpoint: Mutex::new(None),
            timer_storage: Mutex::new(None),
            draining: Mutex::new(None),
            storage_metrics: Arc::new(TimerStorageMetrics::default()),
            slot_drains: Mutex::new(HashMap::new()),
            clock: RwLock::new(Arc::new(SystemTimerClock::default())),
            role_state,
            should_running_dequeue: AtomicBool::new(false),
            enqueue_suspended: AtomicBool::new(false),
            process_lock: AsyncMutex::new(()),
            enqueue_stage_lock: Mutex::new(()),
            due_stage_lock: AsyncMutex::new(()),
            checkpoint_lock: Mutex::new(()),
            persistence_gate: RwLock::new(()),
            active_source_mutations: AtomicUsize::new(0),
            active_due_mutations: AtomicUsize::new(0),
            pending_progress: AtomicBool::new(false),
            last_timer_log_cleanup_ms: AtomicI64::new(0),
            source_visible_through_ms: AtomicI64::new(0),
            pending_source_visibility: Mutex::new(None),
            scheduler_group: Mutex::new(None),
            scheduler_tasks: Mutex::new(None),
            pipeline: Mutex::new(None),
            quarantine_manifest,
            write_failures: Mutex::new(HashMap::new()),
            enqueue_tps_counter: TimerTpsCounter::default(),
            dequeue_tps_counter: TimerTpsCounter::default(),
            #[cfg(test)]
            persistence_observer: Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_clock(&self, clock: Arc<dyn TimerClock>) {
        *self.clock.write() = clock;
    }

    pub(crate) fn new_with_store_context(
        store_context: TimerStoreContext,
        message_store_config: Arc<MessageStoreConfig>,
        runtime_scope: crate::runtime::StoreRuntimeScope,
        otel_timer_metrics: TimerMetricsRecorder,
        otel_store_metrics: StoreMetricsRecorder,
    ) -> Self {
        let mut store = Self::new_with_runtime_scope_and_telemetry(
            message_store_config,
            runtime_scope,
            otel_timer_metrics,
            otel_store_metrics,
        );
        store.store_context = Some(store_context);
        store
    }

    pub fn new_empty(service_context: rocketmq_runtime::ChildServiceContext) -> Self {
        Self::new_with_message_store_config(Arc::new(MessageStoreConfig::default()), service_context)
    }

    fn find_store_consume_queue(&self, topic: &CheetahString, queue_id: i32) -> Option<ArcConsumeQueue> {
        self.store_context
            .as_ref()
            .and_then(|context| context.find_consume_queue(topic, queue_id))
    }

    fn look_store_message(&self, commit_log_offset: i64, size: i32) -> Option<StoredMessage> {
        self.store_context
            .as_ref()
            .and_then(|context| context.look_message_by_offset_with_size(commit_log_offset, size))
    }

    /// Whether CommitLog cleanup has deleted the payload at `commit_log_offset`. Apache RocketMQ
    /// drops such a timer or recall whatever `timerSkipUnknownError` says, since nothing can
    /// bring the payload back; any other unreadable payload stays under the switch.
    fn is_cleaned_up(&self, commit_log_offset: i64) -> bool {
        self.store_context
            .as_ref()
            .is_some_and(|context| context.is_cleaned_up(commit_log_offset))
    }

    async fn put_store_message(&self, message: AppendMessage) -> PutMessageResult {
        match self.store_context.as_ref() {
            Some(context) => context.put_message(message).await,
            None => PutMessageResult::new_default(PutMessageStatus::ServiceNotAvailable),
        }
    }

    pub fn shutdown(&self) {
        if let Some(pipeline) = self.pipeline.lock().take() {
            pipeline.close();
        }
        self.scheduler_tasks.lock().take();
        if let Some(scheduler_group) = self.scheduler_group.lock().take() {
            let _ = scheduler_group.shutdown_now();
        }
        self.shutdown_storage_with_persistence();
    }

    pub async fn shutdown_gracefully(&self) {
        let _ = self.shutdown_gracefully_with_report().await;
    }

    pub async fn shutdown_gracefully_with_report(&self) -> Option<ShutdownReport> {
        let report = self.stop_gracefully().await;
        self.shutdown_storage_with_persistence();
        report
    }

    /// Stops and awaits scheduler work without invoking configured-path shutdown persistence.
    pub(crate) async fn stop_gracefully(&self) -> Option<ShutdownReport> {
        if let Some(pipeline) = self.pipeline.lock().take() {
            pipeline.close();
        }
        self.scheduler_tasks.lock().take();
        let scheduler_group = self.scheduler_group.lock().take();
        if let Some(scheduler_group) = scheduler_group {
            let report = scheduler_group.shutdown(Duration::from_secs(5)).await;
            if crate::runtime::shutdown_report_result("TimerMessageStore scheduler", report.clone()).is_err() {
                warn!(
                    source_present = true,
                    "TimerMessageStore scheduler failed during shutdown"
                );
                return None;
            }
            return Some(report);
        }
        None
    }

    #[cfg(test)]
    pub(crate) fn has_scheduler_handle(&self) -> bool {
        self.scheduler_group.lock().is_some()
    }

    pub(crate) fn scheduler_task_count(&self) -> usize {
        let root_count = self
            .scheduler_group
            .lock()
            .as_ref()
            .map(rocketmq_runtime::TaskGroup::task_count)
            .unwrap_or_default();
        let scheduled_count = self
            .scheduler_tasks
            .lock()
            .as_ref()
            .map(|scheduler_tasks| scheduler_tasks.group().task_count())
            .unwrap_or_default();
        // ScheduledTaskGroup is backed by the same root TaskGroup; summing both snapshots counts
        // every scheduled task twice.
        root_count.max(scheduled_count)
    }

    pub(crate) fn scheduler_snapshot(&self) -> Vec<ScheduledTaskSnapshot> {
        self.scheduler_tasks
            .lock()
            .as_ref()
            .map(ScheduledTaskGroup::snapshot)
            .unwrap_or_default()
    }

    /// Persists timer state and releases its storage objects after scheduler work has stopped.
    pub(crate) fn shutdown_storage_with_persistence(&self) {
        self.sync_last_read_time_ms();
        if self.timer_metrics.persist().is_err() {
            error!(source_present = true, "persist timer metrics during shutdown failed");
        }
        if let Some(storage) = self.timer_storage.lock().take() {
            storage.shutdown();
        }
        if let Some(timer_checkpoint) = self.timer_checkpoint.lock().take() {
            let _ = timer_checkpoint.shutdown();
        }
        if let Some(draining) = self.draining.lock().take() {
            draining.storage.shutdown();
            let _ = draining.checkpoint.shutdown();
        }
    }

    pub fn sync_last_read_time_ms(&self) {
        if self.commit_durable_progress().is_err() {
            error!(source_present = true, "commit durable timer progress failed");
        }
    }

    fn commit_durable_progress(&self) -> std::io::Result<bool> {
        let _checkpoint_guard = self.checkpoint_lock.lock();
        let _persistence_guard = self.persistence_gate.write();
        if self.active_source_mutations.load(Ordering::Acquire) > 0
            || self.active_due_mutations.load(Ordering::Acquire) > 0
            || !self.slot_drains_fit_checkpoint()
        {
            return Ok(false);
        }
        // The checkpoint is a commit record, never a write-ahead declaration. Advancing it before
        // either data file is durable can permanently skip Timer CQ entries after a crash.
        self.observe_persistence_stage(PersistenceStage::BeforeTimerLog)?;
        let storage = self.timer_storage();
        let durable_timer_log_len = match storage.as_deref() {
            Some(storage) => storage.flush_log()?,
            None => 0,
        };
        self.observe_persistence_stage(PersistenceStage::AfterTimerLog)?;

        let wheel_generation = match storage.as_deref() {
            Some(storage) => storage.flush_wheel()?,
            None => 0,
        };
        self.observe_persistence_stage(PersistenceStage::AfterTimerWheel)?;

        let read_slot_time_ms = self.curr_read_time_ms.load(Ordering::Acquire);
        let processed = self
            .slot_drains
            .lock()
            .get(&read_slot_time_ms)
            .map_or(0, |active| active.plan.cursor());
        let (drain_generation, drain_page, drain_record) =
            drain_cursor_of(self.get_timer_wheel_slot(read_slot_time_ms), processed);
        let checkpoint_generation = if let Some(timer_checkpoint) = self.timer_checkpoint.lock().as_ref() {
            let queue_offset = self.curr_queue_offset.load(Ordering::Acquire);
            let enqueue_suspended = self.enqueue_suspended.load(Ordering::Acquire);
            let master_queue_offset = if enqueue_suspended {
                timer_checkpoint.master_timer_queue_offset()
            } else {
                queue_offset
            };
            timer_checkpoint.set_last_read_time_ms(self.curr_read_time_ms.load(Ordering::Acquire));
            timer_checkpoint.set_last_timer_queue_offset(queue_offset.min(master_queue_offset));
            timer_checkpoint.set_master_timer_queue_offset(master_queue_offset);
            timer_checkpoint.set_last_timer_log_flush_pos(durable_timer_log_len);
            timer_checkpoint.set_wheel_generation(wheel_generation);
            timer_checkpoint.set_role_epoch(self.role_state.epoch());
            timer_checkpoint.set_drain_cursor(drain_generation, drain_page, drain_record);
            timer_checkpoint.flush()?;
            timer_checkpoint.local_generation()
        } else {
            0
        };
        if let Some(storage) = storage.as_deref() {
            storage.commit_checkpoint(wheel_generation, checkpoint_generation)?;
        }
        self.commit_draining_progress()?;
        self.clean_timer_logs_if_due();
        self.observe_persistence_stage(PersistenceStage::AfterCheckpoint)?;
        self.pending_progress.store(false, Ordering::Release);
        Ok(true)
    }

    /// Commits what the draining format delivered, like the active format's commit, and retires
    /// the format from the registry once it holds nothing more. A drain it cannot describe keeps
    /// its previous checkpoint authoritative.
    /// Deletes the TimerLog files of each loaded format that no pending timer can read, at most
    /// once per [`TIMER_LOG_CLEANUP_INTERVAL_MS`]. It runs inside a checkpoint, so no stage
    /// changes a slot meanwhile; a failure is logged and retried at the next interval.
    fn clean_timer_logs_if_due(&self) {
        let now_ms = self.clock.read().wall_time_ms();
        if now_ms.saturating_sub(self.last_timer_log_cleanup_ms.load(Ordering::Acquire)) < TIMER_LOG_CLEANUP_INTERVAL_MS
        {
            return;
        }
        self.last_timer_log_cleanup_ms.store(now_ms, Ordering::Release);
        let mut tracks = Vec::with_capacity(2);
        let active = self.timer_storage();
        if let Some(storage) = active.as_deref() {
            tracks.push(self.active_track(storage));
        }
        let draining = self.draining_storage();
        if let Some(draining) = draining.as_deref() {
            tracks.push(draining.track());
        }
        for track in tracks {
            if oldest_live_position(&track)
                .and_then(|oldest| track.storage.collect_garbage(oldest))
                .is_err()
            {
                warn!(
                    source_present = true,
                    "delete timer log files that no pending timer reads failed"
                );
            }
        }
    }

    fn commit_draining_progress(&self) -> std::io::Result<()> {
        let Some(draining) = self.draining_storage() else {
            return Ok(());
        };
        let read_time_ms = draining.read_time_ms.load(Ordering::Acquire);
        if !slot_drains_fit(&draining.slot_drains, read_time_ms) {
            return Ok(());
        }
        let log_len = draining.storage.flush_log()?;
        let wheel_generation = draining.storage.flush_wheel()?;
        let processed = draining
            .slot_drains
            .lock()
            .get(&read_time_ms)
            .map_or(0, |active| active.plan.cursor());
        let (drain_generation, drain_page, drain_record) =
            drain_cursor_of(draining.storage.get_slot(read_time_ms), processed);
        draining.checkpoint.set_last_read_time_ms(read_time_ms);
        draining.checkpoint.set_last_timer_log_flush_pos(log_len);
        draining.checkpoint.set_wheel_generation(wheel_generation);
        draining.checkpoint.set_role_epoch(self.role_state.epoch());
        draining
            .checkpoint
            .set_drain_cursor(drain_generation, drain_page, drain_record);
        draining.checkpoint.flush()?;
        draining
            .storage
            .commit_checkpoint(wheel_generation, draining.checkpoint.local_generation())?;
        if draining.is_empty() {
            TimerFormatRegistry {
                active: self.message_store_config.timer_file_format,
                draining: None,
            }
            .persist(self.message_store_config.store_path_root_dir.as_str())?;
            *self.draining.lock() = None;
            draining.storage.shutdown();
            warn!(
                format = draining.format.as_str(),
                "the previous timer file format delivered every timer it held and is retired"
            );
        }
        Ok(())
    }

    /// A partially drained slot is committed with its drain cursor: the generation of its
    /// remaining wheel slot and the number of entries already processed in front of it. On
    /// restart the plan is rebuilt over the processed entries too, so a tombstone among them still
    /// cancels entries that are pending. The cursor describes one slot, the one at the read
    /// cursor; any other drain keeps the previous checkpoint authoritative.
    fn slot_drains_fit_checkpoint(&self) -> bool {
        slot_drains_fit(&self.slot_drains, self.curr_read_time_ms.load(Ordering::Acquire))
    }

    fn observe_persistence_stage(&self, stage: PersistenceStage) -> std::io::Result<()> {
        #[cfg(test)]
        if let Some(observer) = self.persistence_observer.lock().as_ref() {
            observer(stage)?;
        }
        #[cfg(not(test))]
        let _ = stage;
        Ok(())
    }

    pub fn set_should_running_dequeue(&self, should_start: bool) {
        let previous = self.should_running_dequeue.load(Ordering::Acquire);
        if previous == should_start {
            return;
        }

        if should_start {
            self.restore_progress_on_dequeue_resume();
            // Visibility observed under the previous role is not carried into a new delivery
            // epoch; the first due pass or enqueue snapshot re-establishes it.
            self.reset_source_visibility();
            self.enqueue_suspended.store(false, Ordering::Relaxed);
            match self.role_state.transition(true) {
                Ok(_) => self.should_running_dequeue.store(true, Ordering::Release),
                Err(_error) => {
                    self.should_running_dequeue.store(false, Ordering::Release);
                    error!(
                        source_present = true,
                        "keep timer delivery stopped because activating role epoch failed"
                    );
                }
            }
        } else if previous {
            self.should_running_dequeue.store(false, Ordering::Release);
            if self.role_state.transition(false).is_err() {
                error!(source_present = true, "persist timer role downgrade epoch failed");
            }
            self.enqueue_suspended.store(true, Ordering::Relaxed);
            self.sync_last_read_time_ms();
        }
    }

    pub fn append_timer_log(&self, payload: &[u8]) -> std::io::Result<u64> {
        self.loaded_timer_storage()?.append_raw(payload)
    }

    pub fn read_timer_log(&self, offset: u64, length: usize) -> std::io::Result<Vec<u8>> {
        self.loaded_timer_storage()?.read_raw(offset, length)
    }

    pub fn put_timer_wheel_slot(
        &self,
        time_ms: i64,
        first_pos: i64,
        last_pos: i64,
        num: i32,
        magic: i32,
    ) -> std::io::Result<()> {
        self.loaded_timer_storage()?
            .put_slot(Slot::new_with_num_magic(time_ms, first_pos, last_pos, num, magic))
    }

    pub fn get_timer_wheel_slot(&self, time_ms: i64) -> Option<Slot> {
        self.timer_storage()?.get_slot(time_ms)
    }

    fn slot_with_records(&self, time_ms: i64) -> Option<Slot> {
        self.timer_storage()?.slot_with_records(time_ms)
    }

    fn timer_storage(&self) -> Option<Arc<TimerStorage>> {
        self.timer_storage.lock().clone()
    }

    fn loaded_timer_storage(&self) -> std::io::Result<Arc<TimerStorage>> {
        self.timer_storage()
            .ok_or_else(|| std::io::Error::other("timer storage is not loaded"))
    }

    fn restore_progress_on_dequeue_resume(&self) {
        let timer_checkpoint_guard = self.timer_checkpoint.lock();
        let Some(timer_checkpoint) = timer_checkpoint_guard.as_ref() else {
            return;
        };
        let master_queue_offset = timer_checkpoint.master_timer_queue_offset().max(0);
        let restored_queue_offset = self.curr_queue_offset.load(Ordering::Relaxed).min(master_queue_offset);
        self.curr_queue_offset.store(restored_queue_offset, Ordering::Relaxed);

        let last_read_time_ms = timer_checkpoint.last_read_time_ms();
        if last_read_time_ms > 0 {
            let now_floor = self.floor_time_ms(self.clock.read().wall_time_ms());
            self.curr_read_time_ms
                .store(self.floor_time_ms(last_read_time_ms).min(now_floor), Ordering::Relaxed);
        }
    }

    fn should_check_and_revise_metrics(&self) -> bool {
        if !self.message_store_config.timer_enable_check_metrics
            || self.message_store_config.timer_metric_small_threshold == 0
        {
            return false;
        }

        let when = self.message_store_config.timer_check_metrics_when.as_str();
        when.is_empty() || is_it_time_to_do(when)
    }

    fn refresh_timer_backlog_distribution(&self) {
        self.timer_metrics
            .replace_timing_distribution_snapshot(self.wheel_backlog_distribution());
    }

    /// Records in the wheel at or after the read cursor, over `timerDist` by the remaining time
    /// of their slot. Slot counts include recall tombstones.
    fn wheel_backlog_distribution(&self) -> HashMap<i32, i64> {
        let now_ms = self.floor_time_ms(current_millis() as i64);
        let mut backlog_metrics = TimerBacklogMetrics::new(self.timer_metrics.timer_dist_list());
        for (_, slots) in self.pending_slots() {
            for slot in slots {
                backlog_metrics.observe_due(slot.time_ms, now_ms, i64::from(slot.num));
            }
        }
        backlog_metrics.distribution_snapshot()
    }

    fn check_and_revise_metrics(&self) {
        let threshold = self.message_store_config.timer_metric_small_threshold as i64;
        if threshold <= 0 {
            return;
        }

        let actual_topic_backlog = self.collect_indexed_topic_backlog();
        let current_topic_backlog = self.timer_metrics.get_timing_count_snapshot();
        let mut revised_topic_backlog = current_topic_backlog.clone();
        let mut candidate_topics = HashSet::new();

        for (topic, count) in &current_topic_backlog {
            if *count < threshold {
                candidate_topics.insert(topic.clone());
            }
        }
        for (topic, count) in &actual_topic_backlog {
            if *count < threshold {
                candidate_topics.insert(topic.clone());
            }
        }

        for topic in candidate_topics {
            match actual_topic_backlog.get(&topic).copied().unwrap_or_default() {
                0 => {
                    revised_topic_backlog.remove(&topic);
                }
                count => {
                    revised_topic_backlog.insert(topic, count);
                }
            }
        }

        if revised_topic_backlog != current_topic_backlog {
            self.timer_metrics.replace_timing_count_snapshot(revised_topic_backlog);
        }
        self.refresh_timer_backlog_distribution();
    }

    /// Counts the indexed timer messages of each real topic by reading every pending payload in
    /// the wheel. Only the metric revision pays for this scan. Like the timing counters it
    /// corrects, it leaves out Timer CQ entries that are not indexed yet: indexing counts them.
    fn collect_indexed_topic_backlog(&self) -> HashMap<String, i64> {
        let now_ms = self.floor_time_ms(current_millis() as i64);
        let slot_entries: Vec<_> = self
            .pending_slots()
            .into_iter()
            .flat_map(|(storage, slots)| {
                slots
                    .into_iter()
                    .map(move |slot| Self::load_slot_entries(storage.get(), slot))
                    .collect::<Vec<_>>()
            })
            .collect();

        let mut backlog_metrics = TimerBacklogMetrics::new(self.timer_metrics.timer_dist_list());
        for entries in slot_entries {
            let entries = match entries {
                Ok(entries) => entries,
                Err(_error) => {
                    warn!(
                        source_present = true,
                        "skip timer backlog metrics because loading entries failed"
                    );
                    continue;
                }
            };

            for entry in entries {
                let Some(message) = self.look_store_message(entry.record.commit_log_offset, entry.record.size) else {
                    warn!("skip timer backlog metrics because a persisted payload is missing");
                    continue;
                };
                observe_backlog_message(&mut backlog_metrics, &message, now_ms);
            }
        }
        backlog_metrics.topic_snapshot()
    }

    fn recover_and_revise(
        &self,
        timer_checkpoint: &TimerCheckpoint,
        timer_log: &TimerLog,
        timer_wheel: &TimerWheel,
    ) -> std::io::Result<RecoveredTimerState> {
        let recovered_log_len = self.recover_timer_log_len(timer_checkpoint, timer_log)?;
        let recovered_read_time_ms = self.recover_read_time_ms(timer_checkpoint.last_read_time_ms());
        let recovered_queue_offset = self.recover_queue_offset(timer_checkpoint.last_timer_queue_offset());
        self.repair_timer_wheel(timer_wheel, recovered_log_len)?;
        self.persist_recovered_state(
            timer_checkpoint,
            timer_log,
            timer_wheel,
            recovered_read_time_ms,
            recovered_queue_offset,
            recovered_log_len,
        )?;
        Ok(RecoveredTimerState {
            read_time_ms: recovered_read_time_ms,
            queue_offset: recovered_queue_offset,
        })
    }

    fn recover_timer_log_len(&self, timer_checkpoint: &TimerCheckpoint, timer_log: &TimerLog) -> std::io::Result<i64> {
        let current_len = timer_log.len()? as i64;
        let checkpoint_len = timer_checkpoint.last_timer_log_flush_pos();
        let target_len = plan_recovered_timer_log_len(current_len, checkpoint_len);
        if target_len != current_len {
            warn!("revise the timer log to the durable checkpoint boundary");
            timer_log.truncate(target_len as u64)?;
        }
        Ok(target_len)
    }

    fn recover_read_time_ms(&self, checkpoint_read_time_ms: i64) -> i64 {
        self.timer_policy()
            .recover_read_time_ms(checkpoint_read_time_ms, self.clock.read().wall_time_ms())
    }

    fn recover_queue_offset(&self, checkpoint_queue_offset: i64) -> i64 {
        let consume_queue = self.find_store_consume_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0);
        let Some(consume_queue) = consume_queue else {
            return clamp_queue_offset(checkpoint_queue_offset, None, None);
        };
        let consume_queue = consume_queue.read();
        let min_offset = consume_queue.get_min_offset_in_queue();
        let max_offset = consume_queue.get_max_offset_in_queue();
        let recovered_offset = clamp_queue_offset(checkpoint_queue_offset, Some(min_offset), Some(max_offset));
        if recovered_offset == min_offset && checkpoint_queue_offset < min_offset {
            warn!("revise the timer queue cursor to its durable lower bound");
        } else if recovered_offset == max_offset && checkpoint_queue_offset > max_offset {
            warn!("revise the timer queue cursor to its durable upper bound");
        }
        recovered_offset
    }

    fn repair_timer_wheel(&self, timer_wheel: &TimerWheel, recovered_log_len: i64) -> std::io::Result<()> {
        timer_wheel.revise_slots(|slot| {
            if slot.num <= 0 {
                return Slot::new_with_num_magic(0, 0, 0, 0, 0);
            }
            if !timer_slot_is_valid(slot, recovered_log_len) {
                warn!("clear an invalid persisted timer wheel slot");
                Slot::new_with_num_magic(0, 0, 0, 0, 0)
            } else {
                slot
            }
        })
    }

    fn rebuild_timer_wheel_from_log(
        &self,
        timer_checkpoint: &TimerCheckpoint,
        timer_log: &TimerLog,
    ) -> std::io::Result<Vec<Slot>> {
        const REBUILD_BATCH_RECORDS: usize = 4_096;

        let committed_length = u64::try_from(timer_checkpoint.last_timer_log_flush_pos()).map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "timer checkpoint has a negative committed log length",
            )
        })?;
        let read_slot_ms = timer_checkpoint.last_read_time_ms();
        let mut records_by_slot = HashMap::<i64, Vec<(i64, i32)>>::new();
        let mut cursor = timer_log.min_live_offset()?.min(committed_length);
        while cursor < committed_length {
            let batch = timer_log.read_batch(
                cursor,
                REBUILD_BATCH_RECORDS,
                REBUILD_BATCH_RECORDS * TimerLogRecord::SIZE,
            )?;
            self.storage_metrics.record_recovery_replay(batch.entries.len() as u64);
            for entry in batch.entries {
                if entry.offset.get() >= committed_length {
                    break;
                }
                if entry.record.slot_time_ms >= read_slot_ms {
                    let logical_offset = i64::try_from(entry.offset.get()).map_err(|_| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, "timer log logical offset exceeds i64")
                    })?;
                    records_by_slot
                        .entry(entry.record.slot_time_ms)
                        .or_default()
                        .push((logical_offset, entry.record.timer_magic));
                }
            }
            let next_cursor = batch.next_cursor.get().min(committed_length);
            if next_cursor <= cursor {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("timer log rebuild did not advance from logical offset {cursor}"),
                ));
            }
            cursor = next_cursor;
        }

        // The drain generation identifies the read slot's remaining entries as committed; entries
        // in front of them were processed before the checkpoint.
        let (drain_generation, _, _) = timer_checkpoint.drain_cursor();
        let mut rebuilt = Vec::with_capacity(records_by_slot.len());
        for (slot_time_ms, entries) in records_by_slot {
            let last_position = entries.last().map(|entry| entry.0).ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "timer rebuild produced an empty slot")
            })?;
            let mut start = 0usize;
            if slot_time_ms == read_slot_ms && !entries.is_empty() {
                if drain_generation == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("active timer slot {slot_time_ms} has no durable continuation identity"),
                    ));
                }
                let mut suffix_magic = 0;
                let mut matched = None;
                for candidate in (0..entries.len()).rev() {
                    suffix_magic |= entries[candidate].1;
                    let candidate_slot = Slot::new_with_num_magic(
                        slot_time_ms,
                        entries[candidate].0,
                        last_position,
                        i32::try_from(entries.len() - candidate).map_err(|_| {
                            std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                format!("timer slot {slot_time_ms} contains more than i32::MAX records"),
                            )
                        })?,
                        suffix_magic,
                    );
                    if slot_drain_generation(candidate_slot) == drain_generation {
                        matched = Some(candidate);
                        break;
                    }
                }
                start = matched.ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "timer drain generation {drain_generation} does not identify a suffix of slot {slot_time_ms}"
                        ),
                    )
                })?;
            }
            if start == entries.len() {
                continue;
            }
            let magic = entries[start..].iter().fold(0, |combined, (_, magic)| combined | magic);
            rebuilt.push(Slot::new_with_num_magic(
                slot_time_ms,
                entries[start].0,
                last_position,
                i32::try_from(entries.len() - start).map_err(|_| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!("timer slot {slot_time_ms} contains more than i32::MAX records"),
                    )
                })?,
                magic,
            ));
        }
        Ok(rebuilt)
    }

    fn persist_recovered_state(
        &self,
        timer_checkpoint: &TimerCheckpoint,
        timer_log: &TimerLog,
        timer_wheel: &TimerWheel,
        recovered_read_time_ms: i64,
        recovered_queue_offset: i64,
        recovered_log_len: i64,
    ) -> std::io::Result<()> {
        // A read cursor moved past the wheel window leaves the committed read slot behind, and
        // its drain cursor with it. The recovered slot starts with nothing processed.
        if recovered_read_time_ms != timer_checkpoint.last_read_time_ms() {
            let (generation, page, record) = drain_cursor_of(timer_wheel.get_slot(recovered_read_time_ms), 0);
            timer_checkpoint.set_drain_cursor(generation, page, record);
        }
        timer_checkpoint.set_last_read_time_ms(recovered_read_time_ms);
        timer_checkpoint.set_last_timer_queue_offset(recovered_queue_offset);
        timer_checkpoint.set_master_timer_queue_offset(recovered_queue_offset);
        timer_checkpoint.set_last_timer_log_flush_pos(recovered_log_len);
        timer_log.flush()?;
        let wheel_generation = timer_wheel.flush_generation()?;
        timer_checkpoint.set_wheel_generation(wheel_generation);
        timer_checkpoint.set_role_epoch(self.role_state.epoch());
        timer_checkpoint.flush()?;
        timer_wheel.commit_generation(wheel_generation)?;
        timer_log.mark_clean_checkpoint(timer_checkpoint.local_generation())
    }

    pub async fn process_once(&self) -> usize {
        let _guard = self.process_lock.lock().await;
        let delivery_epoch = self.role_state.capture_delivery_epoch();
        let recall_visibility_watermark = delivery_epoch.and_then(|_| self.timer_queue_high_watermark());
        let mut indexed = self
            .process_source_stage(self.enqueue_batch_limit(), delivery_epoch)
            .await;
        let recall_visible = if let Some(watermark) = recall_visibility_watermark {
            while self.curr_queue_offset.load(Ordering::Acquire) < watermark {
                let indexed_now = self
                    .process_source_stage(self.enqueue_batch_limit(), delivery_epoch)
                    .await;
                if indexed_now == 0 {
                    break;
                }
                indexed = indexed.saturating_add(indexed_now);
            }
            self.curr_queue_offset.load(Ordering::Acquire) >= watermark
        } else {
            false
        };
        let delivered = match delivery_epoch {
            Some(epoch) if recall_visible && self.role_state.is_current_delivery_epoch(epoch) => {
                self.process_due_stage(self.dequeue_batch_limit(), epoch).await
            }
            _ => 0,
        };
        if indexed > 0 || delivered > 0 {
            self.sync_last_read_time_ms();
        }
        indexed + delivered
    }

    pub fn pipeline_diagnostics(&self) -> Option<TimerPipelineDiagnostics> {
        self.pipeline.lock().as_ref().map(|pipeline| pipeline.snapshot())
    }

    /// Runs one Source batch and commits it. Holding a delivery epoch, the batch writes the
    /// overdue timers it reads straight to their topics.
    async fn process_source_stage(&self, limit: usize, delivery_epoch: Option<u64>) -> usize {
        let batch = self.index_source_batch(limit, OverdueTimers::with_epoch(delivery_epoch));
        let mut processed = batch.processed;
        if let Some(epoch) = delivery_epoch {
            processed += self.deliver_overdue_timers(batch.overdue, epoch).await;
        }
        self.commit_source_stage(processed)
    }

    /// Indexes and commits one Source batch, overdue timers included.
    #[cfg(test)]
    pub(crate) fn process_enqueue_stage(&self, limit: usize) -> usize {
        let indexed = self.index_source_batch(limit, OverdueTimers::Index).processed;
        self.commit_source_stage(indexed)
    }

    /// Commits a Source batch; a failed commit reports the batch as having done nothing.
    fn commit_source_stage(&self, processed: usize) -> usize {
        if self.pending_progress.load(Ordering::Acquire) && self.commit_durable_progress().is_err() {
            error!(source_present = true, "commit timer source stage failed");
            return 0;
        }
        processed
    }

    /// Indexes one Source batch without committing it.
    fn index_source_batch(&self, limit: usize, overdue: OverdueTimers) -> SourceBatch {
        let _stage_guard = self.enqueue_stage_lock.lock();
        let batch = {
            let _mutation = AtomicActivityGuard::new(&self.active_source_mutations, &self.persistence_gate);
            self.enqueue_from_timer_topic(limit.max(1), overdue)
        };
        self.advance_source_visibility();
        if batch.processed > 0 {
            self.pending_progress.store(true, Ordering::Release);
        }
        batch
    }

    pub(crate) async fn process_due_stage(&self, limit: usize, delivery_epoch: u64) -> usize {
        match self.process_due_stage_with_durability(limit, delivery_epoch).await {
            Ok((messages, _)) => messages,
            Err(_error) => {
                error!(source_present = true, "commit timer due stage failed");
                0
            }
        }
    }

    pub(crate) async fn process_due_stage_with_durability(
        &self,
        limit: usize,
        delivery_epoch: u64,
    ) -> std::io::Result<(usize, bool)> {
        let delivered = self.process_due_stage_mutation(limit, delivery_epoch).await;
        let durable = if self.pending_progress.load(Ordering::Acquire) {
            self.commit_durable_progress()?
        } else {
            true
        };
        Ok((delivered, durable))
    }

    async fn process_due_stage_mutation(&self, limit: usize, delivery_epoch: u64) -> usize {
        let _stage_guard = self.due_stage_lock.lock().await;
        if !self.role_state.is_current_delivery_epoch(delivery_epoch) {
            return 0;
        }
        // A Recall tombstone that is visible in the Timer CQ before its target slot ends must be
        // indexed before that slot is drained. Draining only up to the source visibility
        // watermark keeps that guarantee without waiting for a Timer CQ that keeps growing.
        let visible_through_ms = self.advance_source_visibility();
        let delivered = {
            let _mutation = AtomicActivityGuard::new(&self.active_due_mutations, &self.persistence_gate);
            self.dequeue_due_messages(limit.max(1), delivery_epoch, visible_through_ms)
                .await
        };
        if delivered > 0 {
            self.pending_progress.store(true, Ordering::Release);
        }
        delivered
    }

    /// Runs one pipeline Source batch, writing its overdue timers like `process_once` does. Its
    /// changes become durable with the next pipeline checkpoint, so the batch reports itself as
    /// not durable.
    pub(crate) async fn process_pipeline_enqueue_stage(
        self: &Arc<Self>,
        limit: usize,
    ) -> std::io::Result<(usize, bool)> {
        let _pipeline_guard = self.process_lock.lock().await;
        let delivery_epoch = self.capture_delivery_epoch();
        let overdue = OverdueTimers::with_epoch(delivery_epoch);
        let store = Arc::clone(self);
        let batch = self
            .runtime_scope
            .storage_io()
            .spawn_io("timer-source-materialization", move || {
                store.index_source_batch(limit, overdue)
            })
            .await
            .map_err(|error| std::io::Error::other(format!("timer source materialization task failed: {error}")))?;
        let mut processed = batch.processed;
        if let Some(epoch) = delivery_epoch {
            processed += self.deliver_overdue_timers(batch.overdue, epoch).await;
        }
        Ok((processed, false))
    }

    /// Runs one pipeline Due batch; like a Source batch, it is committed by the next pipeline
    /// checkpoint.
    pub(crate) async fn process_pipeline_due_stage(
        self: &Arc<Self>,
        limit: usize,
        delivery_epoch: u64,
    ) -> std::io::Result<(usize, bool)> {
        let _pipeline_guard = self.process_lock.lock().await;
        let delivered = self.process_due_stage_mutation(limit, delivery_epoch).await;
        Ok((delivered, false))
    }

    /// Commits pipeline progress, once per `timerFlushIntervalMs` from the pipeline's checkpoint
    /// worker. Holding the process lock places the commit between stage batches, so no stage
    /// change is in flight. Returns whether every finished batch is now durable.
    pub(crate) async fn process_pipeline_checkpoint(self: &Arc<Self>) -> std::io::Result<bool> {
        let _pipeline_guard = self.process_lock.lock().await;
        // Every batch marks pending progress after its changes, and a commit clears the flag
        // only once those changes are on disk.
        if !self.pending_progress.load(Ordering::Acquire) {
            return Ok(true);
        }
        let store = Arc::clone(self);
        self.runtime_scope
            .storage_io()
            .spawn_io("timer-checkpoint", move || store.commit_durable_progress())
            .await
            .map_err(|error| std::io::Error::other(format!("timer checkpoint task failed: {error}")))?
    }

    pub(crate) fn is_storage_loaded(&self) -> bool {
        self.timer_checkpoint.lock().is_some() && self.timer_storage.lock().is_some()
    }

    pub(crate) fn is_current_delivery_epoch(&self, epoch: u64) -> bool {
        self.role_state.is_current_delivery_epoch(epoch)
    }

    pub(crate) fn capture_delivery_epoch(&self) -> Option<u64> {
        self.role_state.capture_delivery_epoch()
    }

    pub fn quarantine_count(&self) -> usize {
        self.quarantine_manifest.snapshot().len()
    }

    /// Indexes the next Timer CQ entries. With `OverdueTimers::Deliver`, a run of overdue timers
    /// ends the batch instead: they are returned for the caller to write, and the enqueue cursor
    /// stays in front of them.
    fn enqueue_from_timer_topic(&self, limit: usize, overdue: OverdueTimers) -> SourceBatch {
        if !self.should_running_enqueue() {
            return SourceBatch::default();
        }
        let timer_topic = CheetahString::from_static_str(TIMER_TOPIC);
        let Some(consume_queue) = self.find_store_consume_queue(&timer_topic, 0) else {
            return SourceBatch::default();
        };

        let wall_time_ms = self.clock.read().wall_time_ms();
        let now_ms = self.floor_time_ms(wall_time_ms);
        let dequeue_cursor = self.ensure_dequeue_cursor(now_ms);
        let overdue_bound = self.overdue_bound(overdue, wall_time_ms, dequeue_cursor);
        let enqueue_reference_time_ms = dequeue_cursor.max(now_ms);
        let (min_offset, max_offset) = {
            let queue = consume_queue.read();
            (queue.get_min_offset_in_queue(), queue.get_max_offset_in_queue())
        };
        let mut queue_offset = self.curr_queue_offset.load(Ordering::Relaxed);
        // Timers CommitLog cleanup deleted are skipped, as in Apache RocketMQ; that includes the
        // Timer CQ entries cleanup removed with them.
        let mut cleaned_up = 0usize;
        let mut next_queue_offset = None;
        if queue_offset < min_offset {
            cleaned_up = usize::try_from(min_offset - queue_offset).unwrap_or(usize::MAX);
            queue_offset = min_offset;
            next_queue_offset = Some(min_offset);
        }
        let mut batch = Vec::with_capacity(limit.min(1_024));
        let mut batch_bytes = 0usize;
        while queue_offset < max_offset && batch.len().saturating_add(cleaned_up) < limit {
            let Some(cq_unit) = consume_queue.read().get(queue_offset) else {
                break;
            };
            // Timer CQ entries follow the CommitLog, so cleaned ones lead the batch. They are not
            // read: offset 0 of a cleaned CommitLog reads the oldest file left.
            if batch.is_empty() && self.is_cleaned_up(cq_unit.pos) {
                cleaned_up += 1;
                queue_offset = cq_unit.queue_offset + 1;
                next_queue_offset = Some(queue_offset);
                continue;
            }
            let Ok(size) = usize::try_from(cq_unit.size) else {
                break;
            };
            if !batch.is_empty()
                && batch_bytes.saturating_add(size) > self.message_store_config.timer_pipeline_queue_bytes
            {
                break;
            }
            batch_bytes = batch_bytes.saturating_add(size);
            queue_offset = cq_unit.queue_offset + 1;
            batch.push(cq_unit);
        }
        let Some(storage) = self.timer_storage() else {
            return SourceBatch::default();
        };
        let Some(log_end) = storage.log_end().ok().and_then(|end| i64::try_from(end).ok()) else {
            return SourceBatch::default();
        };
        let locators: Vec<_> = batch.iter().map(|unit| (unit.pos, unit.size)).collect();
        let frames = self.read_source_frames(&locators, self.message_store_config.timer_pipeline_queue_bytes);
        let mut plan = TimerIndexPlan::new(log_end, storage.layout());
        // Recalls also reach the draining format, which may hold their targets.
        let draining = self.draining_storage();
        let mut draining_plan = match draining.as_deref() {
            Some(draining) => {
                let Some(end) = draining.storage.log_end().ok().and_then(|end| i64::try_from(end).ok()) else {
                    return SourceBatch::default();
                };
                Some(TimerIndexPlan::new(end, draining.storage.layout()))
            }
            None => None,
        };
        let mut owned_elsewhere = 0usize;
        let mut overdue_timers = Vec::new();
        // The frames have just been read, which can be well after the batch started.
        let read_time_ms = self.clock.read().wall_time_ms();

        for (cq_unit, frame) in batch.into_iter().zip(frames) {
            if let TimerSourceRead::Frame { message, .. } = &frame {
                let waited_ms = read_time_ms.saturating_sub(message.meta.store_timestamp).max(0);
                self.last_source_wait_ms.store(waited_ms, Ordering::Relaxed);
                self.last_source_read_time_ms.store(read_time_ms, Ordering::Release);
            }
            let frame = match overdue_bound {
                Some(bound) => match self.check_overdue(frame, cq_unit.queue_offset, bound) {
                    SourceFrame::Overdue(timer) => {
                        overdue_timers.push(timer);
                        continue;
                    }
                    // The overdue run ends the batch, so the enqueue cursor can pass each of its
                    // timers once that timer is written.
                    SourceFrame::Index(_) if !overdue_timers.is_empty() => break,
                    SourceFrame::Index(frame) => frame,
                },
                None => frame,
            };
            let message = match frame {
                TimerSourceRead::Frame { message, .. } => message,
                reason => {
                    let corruption = match reason {
                        TimerSourceRead::Missing => CorruptionReason::MissingPayload,
                        TimerSourceRead::ShortRead => CorruptionReason::ShortRead,
                        TimerSourceRead::Undecodable | TimerSourceRead::InvalidLocator => {
                            CorruptionReason::UnsupportedRecord
                        }
                        TimerSourceRead::Frame { .. } => continue,
                    };
                    self.quarantine_source(cq_unit.queue_offset, corruption);
                    if self.message_store_config.timer_skip_unknown_error {
                        warn!("skip an unreadable timer source; timerSkipUnknownError is on");
                        next_queue_offset = Some(cq_unit.queue_offset.saturating_add(1));
                        continue;
                    }
                    warn!("timer materialization is blocked by an unreadable persisted payload");
                    break;
                }
            };
            let engine = message.properties.get(MessageConst::TIMER_ENGINE_TYPE);
            let foreign = engine.is_some_and(|engine| {
                engine == TimerEngineId::ExtendedTimeline.as_str() || engine == TimerEngineId::Native.as_str()
            });
            if foreign && !self.may_recall_own_timer(&message, wall_time_ms) {
                // The Extended materializer or the native engine owns this source. Advancing the
                // Java-compatible enqueue cursor is safe because each keeps its own cleanup pin
                // until the sources it indexed are durable.
                next_queue_offset = Some(cq_unit.queue_offset.saturating_add(1));
                owned_elsewhere = owned_elsewhere.saturating_add(1);
                continue;
            }
            if let (false, Err(reason)) = (foreign, validate_timer_source_route(&message)) {
                self.quarantine_source(cq_unit.queue_offset, reason);
                if self.message_store_config.timer_skip_unknown_error {
                    warn!("skip a timer source with invalid routing data; timerSkipUnknownError is on");
                    next_queue_offset = Some(cq_unit.queue_offset.saturating_add(1));
                    continue;
                }
                warn!("timer materialization is blocked by invalid persisted routing data");
                break;
            }
            let Some(deliver_time_ms) = parse_deliver_time_ms(&message) else {
                warn!("skip a persisted timer payload with an invalid delivery deadline");
                next_queue_offset = Some(cq_unit.queue_offset + 1);
                continue;
            };

            let is_delete = is_delete_timer_message(&message);
            let (slot_time_ms, magic) =
                self.plan_timer_slot(deliver_time_ms, enqueue_reference_time_ms, dequeue_cursor, is_delete);
            let real_topic = message
                .properties
                .get(MessageConst::PROPERTY_REAL_TOPIC)
                .map(CheetahString::from_slice);
            let topic_hash = real_topic.as_ref().map_or(0, |topic| java_topic_hash(topic.as_str()));
            let generation = timer_generation(&message);
            Self::plan_timer_index(
                &storage,
                &mut plan,
                slot_time_ms,
                magic,
                generation,
                enqueue_reference_time_ms,
                &cq_unit,
                topic_hash,
                is_delete,
            );
            if let (true, Some(draining), Some(draining_plan)) =
                (is_delete, draining.as_deref(), draining_plan.as_mut())
            {
                // A slot the draining format has passed, or one later than any it holds, cannot
                // hold the target.
                if slot_time_ms >= draining.read_time_ms.load(Ordering::Acquire) && slot_time_ms <= draining.horizon_ms
                {
                    Self::plan_timer_index(
                        &draining.storage,
                        draining_plan,
                        slot_time_ms,
                        magic,
                        generation,
                        enqueue_reference_time_ms,
                        &cq_unit,
                        topic_hash,
                        is_delete,
                    );
                }
            }
            plan.sources.push(IndexedTimerSource {
                real_topic,
                deliver_time_ms,
                born_timestamp: message.meta.born_timestamp,
                is_delete,
            });
            next_queue_offset = Some(cq_unit.queue_offset + 1);
        }

        // The draining format takes its recalls first: a failed commit of either keeps the cursor,
        // and the batch is planned again, at worst repeating a tombstone there.
        if let (Some(draining), Some(draining_plan)) = (draining.as_deref(), draining_plan.as_ref()) {
            if let Err(_error) = Self::commit_timer_index_plan(&draining.storage, draining_plan) {
                error!(
                    source_present = true,
                    "index a recall into the draining timer file format failed"
                );
                return SourceBatch::default();
            }
        }
        // Nothing of the batch is visible before this commit; a failed commit keeps the cursor so
        // the whole batch, its overdue run included, is planned again.
        if let Err(_error) = Self::commit_timer_index_plan(&storage, &plan) {
            error!(
                source_present = true,
                "index a timer payload batch into the wheel failed"
            );
            return SourceBatch::default();
        }
        let indexed = plan.records.len();
        for source in plan.sources {
            let real_topic = source.real_topic.as_ref().map(|topic| topic.as_str());
            self.otel_timer_metrics.record_enqueue_total(real_topic);
            self.otel_store_metrics.record_delay_message_latency_from_timestamps(
                source.deliver_time_ms,
                source.born_timestamp,
                real_topic,
            );
            if let Some(real_topic) = source.real_topic.as_ref() {
                if !source.is_delete {
                    self.timer_metrics.add_timing_count(real_topic, 1);
                }
            }
        }
        self.enqueue_tps_counter.record(indexed, current_millis() as i64);
        if cleaned_up > 0 {
            warn!(cleaned_up, "skip timer sources whose CommitLog payload was cleaned up");
        }
        if let Some(queue_offset) = next_queue_offset {
            self.curr_queue_offset.store(queue_offset, Ordering::Relaxed);
        }

        SourceBatch {
            processed: indexed + owned_elsewhere + cleaned_up,
            overdue: overdue_timers,
        }
    }

    /// Whether `message`, a record of the native engine, is a recall that may name a timer this
    /// engine admitted. Recall tags a tombstone for the engine that admits new timers, so after a
    /// switch to `native` the recall of a timer admitted here carries the native tag. Only a
    /// recall due within this engine's maximum delay can name one of its timers.
    fn may_recall_own_timer(&self, message: &StoredMessage, wall_time_ms: i64) -> bool {
        let native = message
            .properties
            .get(MessageConst::TIMER_ENGINE_TYPE)
            .is_some_and(|engine| engine == TimerEngineId::Native.as_str());
        let horizon_ms =
            i64::try_from(self.message_store_config.timer_max_delay_sec.saturating_mul(1_000)).unwrap_or(i64::MAX);
        native
            && is_delete_timer_message(message)
            && parse_deliver_time_ms(message)
                .is_some_and(|deliver_ms| deliver_ms <= wall_time_ms.saturating_add(horizon_ms))
    }

    fn quarantine_source(&self, source_offset: i64, reason: CorruptionReason) {
        if let Err(_error) = self.quarantine_manifest.record(QuarantineRecord {
            timer_id: TimerId::new(source_offset.max(0) as u128),
            reason,
            source_offset,
            attempts: 0,
        }) {
            error!(source_present = true, "persist timer quarantine record failed");
        }
    }

    /// Delivers due slots of the active format, then of the draining one with what is left of
    /// `limit`.
    async fn dequeue_due_messages(&self, limit: usize, delivery_epoch: u64, visible_through_ms: i64) -> usize {
        let Some(storage) = self.timer_storage() else {
            return 0;
        };
        let mut delivered = self
            .deliver_due_slots(&self.active_track(&storage), limit, delivery_epoch, visible_through_ms)
            .await;
        if let Some(draining) = self.draining_storage() {
            let remaining = limit.saturating_sub(delivered);
            if remaining > 0 {
                delivered += self
                    .deliver_due_slots(&draining.track(), remaining, delivery_epoch, visible_through_ms)
                    .await;
            }
        }
        delivered
    }

    async fn deliver_due_slots(
        &self,
        track: &DeliveryTrack<'_>,
        limit: usize,
        delivery_epoch: u64,
        visible_through_ms: i64,
    ) -> usize {
        let now_ms = self.clock.read().wall_time_ms();
        let current_tick_ms = self.floor_time_ms(now_ms);
        let mut cursor = self.ensure_read_cursor(track.read_time_ms, current_tick_ms);
        let drain_bound_ms = current_tick_ms.min(self.floor_time_ms(visible_through_ms));
        let mut remaining_budget = limit;
        let mut delivered = 0usize;

        while cursor < drain_bound_ms && remaining_budget > 0 {
            if let Some(slot) = track.storage.slot_with_records(cursor) {
                let delivered_now = self
                    .deliver_slot(track, cursor, slot, remaining_budget, delivery_epoch)
                    .await;
                delivered += delivered_now;
                remaining_budget = remaining_budget.saturating_sub(delivered_now);
                if track.storage.slot_with_records(cursor).is_some() {
                    track.read_time_ms.store(cursor, Ordering::Relaxed);
                    break;
                }
                if remaining_budget == 0 {
                    cursor += self.precision_ms();
                    track.read_time_ms.store(cursor, Ordering::Relaxed);
                    break;
                }
            }
            cursor += self.precision_ms();
            track.read_time_ms.store(cursor, Ordering::Relaxed);
        }

        delivered
    }

    /// The active format's storage with its read cursor and slot drains.
    fn active_track<'a>(&'a self, storage: &'a TimerStorage) -> DeliveryTrack<'a> {
        DeliveryTrack {
            storage,
            read_time_ms: &self.curr_read_time_ms,
            slot_drains: &self.slot_drains,
            drain_root: self.message_store_config.store_path_root_dir.as_str(),
        }
    }

    fn draining_storage(&self) -> Option<Arc<DrainingTimerStorage>> {
        self.draining.lock().clone()
    }

    /// The format still delivering timers it indexed before `timerFileFormat` changed.
    pub fn draining_file_format(&self) -> Option<TimerFileFormat> {
        self.draining_storage().map(|draining| draining.format)
    }

    fn timer_queue_high_watermark(&self) -> Option<i64> {
        self.find_store_consume_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0)
            .map(|queue| queue.read().get_max_offset_in_queue())
    }

    /// Resolves the pending source visibility snapshot when the enqueue cursor has reached it,
    /// starts a new one, and returns the current watermark.
    ///
    /// The clock is read before the Timer CQ max offset, so the snapshot covers every entry that
    /// was visible at its time. A snapshot whose entries are all indexed when it is taken
    /// resolves immediately, which keeps an idle Timer CQ at zero added latency.
    fn advance_source_visibility(&self) -> i64 {
        let mut pending = self.pending_source_visibility.lock();
        if let Some(snapshot) = *pending {
            if self.curr_queue_offset.load(Ordering::Acquire) < snapshot.queue_offset {
                return self.source_visible_through_ms.load(Ordering::Acquire);
            }
            self.source_visible_through_ms
                .fetch_max(snapshot.observed_at_ms, Ordering::AcqRel);
        }
        let observed_at_ms = self.clock.read().wall_time_ms();
        *pending = match self.timer_queue_high_watermark() {
            Some(queue_offset) if self.curr_queue_offset.load(Ordering::Acquire) < queue_offset => {
                Some(SourceVisibilitySnapshot {
                    observed_at_ms,
                    queue_offset,
                })
            }
            _ => {
                self.source_visible_through_ms
                    .fetch_max(observed_at_ms, Ordering::AcqRel);
                None
            }
        };
        self.source_visible_through_ms.load(Ordering::Acquire)
    }

    fn reset_source_visibility(&self) {
        let mut pending = self.pending_source_visibility.lock();
        *pending = None;
        self.source_visible_through_ms.store(0, Ordering::Release);
    }

    /// Adds one source to `plan` for `storage`, linked after the last record of its slot as the
    /// wheel will hold it once the earlier records of the batch are committed.
    #[allow(
        clippy::too_many_arguments,
        reason = "each argument is one field of the timer log record the source becomes"
    )]
    fn plan_timer_index(
        storage: &TimerStorage,
        plan: &mut TimerIndexPlan,
        slot_time_ms: i64,
        magic: i32,
        generation: u64,
        write_time_ms: i64,
        cq_unit: &CqUnit,
        topic_hash: i32,
        is_delete: bool,
    ) {
        let current_slot = plan
            .slots
            .get(&slot_time_ms)
            .copied()
            .or_else(|| storage.get_slot(slot_time_ms));
        let layout = plan.layout;
        let linked_slot = current_slot.filter(|slot| layout.has_records(slot));
        let record_pos = plan.push_record(TimerLogAppend {
            record: TimerLogRecord {
                deliver_time_ms: slot_time_ms,
                commit_log_offset: cq_unit.pos,
                size: cq_unit.size,
                queue_offset: cq_unit.queue_offset,
                prev_pos: linked_slot.map(|slot| slot.last_pos).unwrap_or(EMPTY_TIMER_LOG_POS),
                magic,
            },
            generation,
            write_time_ms,
            topic_hash,
        });
        plan.slots.insert(
            slot_time_ms,
            Slot::new_with_num_magic(
                slot_time_ms,
                linked_slot.map(|slot| slot.first_pos).unwrap_or(record_pos),
                record_pos,
                layout.count_after(current_slot.map(|slot| slot.num), is_delete),
                current_slot.map(|slot| slot.magic | magic).unwrap_or(magic),
            ),
        );
    }

    /// Appends the planned records in one timer log write, then updates every touched slot.
    fn commit_timer_index_plan(storage: &TimerStorage, plan: &TimerIndexPlan) -> std::io::Result<()> {
        if plan.records.is_empty() {
            return Ok(());
        }
        let positions = storage.append_records(&plan.records)?;
        // The records link to the positions the plan assigned. Records placed anywhere else
        // would break their slot chains, so the wheel is left untouched.
        let placed_as_planned = positions.len() == plan.positions.len()
            && positions
                .iter()
                .zip(&plan.positions)
                .all(|(placed, planned)| i64::try_from(*placed).is_ok_and(|placed| placed == *planned));
        if !placed_as_planned {
            return Err(std::io::Error::other(
                "timer log placed an index batch away from its planned positions",
            ));
        }
        let slots: Vec<_> = plan.slots.values().copied().collect();
        storage.put_slots(&slots)
    }

    async fn deliver_slot(
        &self,
        track: &DeliveryTrack<'_>,
        slot_time_ms: i64,
        slot: Slot,
        limit: usize,
        delivery_epoch: u64,
    ) -> usize {
        let mut active_drain = match self.take_or_build_slot_drain(track, slot) {
            Ok(active_drain) => active_drain,
            Err(_error) => {
                error!(source_present = true, "prepare a timer slot drain plan failed");
                return 0;
            }
        };
        let entries = match active_drain.plan.read_batch(limit) {
            Ok(entries) => entries,
            Err(_error) => {
                error!(source_present = true, "read a timer slot continuation failed");
                track.slot_drains.lock().insert(slot_time_ms, active_drain);
                return 0;
            }
        };

        let processed = self
            .drain_slot_batch(&entries, &active_drain.delete_keys, slot_time_ms, delivery_epoch)
            .await;

        active_drain.plan.advance(&entries[..processed]);
        let remaining_slot = match active_drain.plan.remaining_slot() {
            Ok(remaining_slot) => remaining_slot,
            Err(_error) => {
                error!(source_present = true, "read a remaining timer slot plan failed");
                track.slot_drains.lock().insert(slot_time_ms, active_drain);
                return 0;
            }
        };
        let rewrite_result = match remaining_slot {
            Some(remaining) => track.storage.put_slot(remaining),
            None => track.storage.clear_slot(slot_time_ms),
        };
        if let Err(_error) = rewrite_result {
            error!(source_present = true, "rewrite a timer slot continuation failed");
            track.slot_drains.lock().insert(slot_time_ms, active_drain);
            return 0;
        }
        if active_drain.plan.remaining() == 0 {
            if let Err(_error) = active_drain.plan.remove() {
                warn!(source_present = true, "remove a completed timer slot drain plan failed");
            }
        } else {
            track.slot_drains.lock().insert(slot_time_ms, active_drain);
        }
        processed
    }

    /// Delivers a drain batch and returns how many leading entries are done.
    ///
    /// Entries are read and converted in chunks of `PREPARE_CHUNK_ENTRIES`, up to
    /// `timerGetMessageThreadNum` chunks at a time on the storage I/O executor, as Java spreads
    /// this work over its get-message threads. Chunks come back in slot order, and the writes of
    /// one chunk start while later chunks are still being prepared. Up to
    /// `SLOT_DELIVERY_PIPELINE_DEPTH` writes stay in flight so the CommitLog can merge them.
    ///
    /// Planning stops at the first entry that cannot go now (see `plan_prepared_chunk`). Write
    /// outcomes are taken in slot order: the first rejected write ends the prefix and no further
    /// write starts. Writes already in flight behind it may still land; their entries are
    /// delivered again with the same token when the slot resumes, which at-least-once delivery
    /// allows. Every chunk is awaited or dropped before this returns; a dropped chunk only reads.
    async fn drain_slot_batch(
        &self,
        entries: &[TimerLogEntry],
        delete_keys: &Arc<HashSet<TimerDeleteIdentity>>,
        slot_time_ms: i64,
        delivery_epoch: u64,
    ) -> usize {
        let now_ms = self.clock.read().wall_time_ms();
        let clock = PrepareClock {
            now_ms,
            floor_now_ms: self.floor_time_ms(now_ms),
            precision_ms: self.precision_ms(),
        };
        let offload = entries.len() > PREPARE_CHUNK_ENTRIES;
        let storage_io = self.runtime_scope.storage_io();
        let prepare_threads = self.message_store_config.timer_get_message_thread_num.max(1);
        let mut chunks = entries.chunks(PREPARE_CHUNK_ENTRIES);
        let mut preparing = FuturesOrdered::new();

        let mut actions = VecDeque::new();
        let mut in_flight = FuturesOrdered::new();
        let mut planning = true;
        let mut rejected = false;
        let mut processed = 0usize;
        loop {
            while !rejected && in_flight.len() < SLOT_DELIVERY_PIPELINE_DEPTH {
                let Some(action) = actions.pop_front() else {
                    break;
                };
                in_flight.push_back(self.run_slot_entry(action, slot_time_ms, delivery_epoch));
            }
            if planning && !rejected {
                while preparing.len() < prepare_threads {
                    let Some(chunk) = chunks.next() else {
                        break;
                    };
                    preparing.push_back(self.prepare_chunk(
                        &storage_io,
                        offload,
                        chunk,
                        delete_keys,
                        slot_time_ms,
                        clock,
                    ));
                }
                planning = !preparing.is_empty();
            }
            let planning_open = planning && !rejected;
            if in_flight.is_empty() && !planning_open {
                break;
            }
            tokio::select! {
                biased;
                Some(outcome) = in_flight.next(), if !in_flight.is_empty() => {
                    if rejected {
                        continue;
                    }
                    let Some(done) = outcome else {
                        rejected = true;
                        continue;
                    };
                    if let Some(topic) = done.counted_topic {
                        self.timer_metrics.add_timing_count(&topic, -1);
                        self.otel_timer_metrics.record_dequeue_total(topic.as_str());
                    }
                    if done.dequeued {
                        self.dequeue_tps_counter.record(1, current_millis() as i64);
                    }
                    processed += 1;
                }
                Some(chunk) = preparing.next(), if planning_open => {
                    planning = self.plan_prepared_chunk(chunk, &mut actions, delivery_epoch);
                }
            }
        }
        processed
    }

    /// Reads and converts one chunk of a drain batch, on the storage I/O executor when
    /// `offload` is set. Preparing only reads, so a chunk the executor refuses is prepared here.
    async fn prepare_chunk(
        &self,
        storage_io: &BlockingExecutor,
        offload: bool,
        chunk: &[TimerLogEntry],
        delete_keys: &Arc<HashSet<TimerDeleteIdentity>>,
        slot_time_ms: i64,
        clock: PrepareClock,
    ) -> Vec<PreparedSlotEntry> {
        if offload {
            let entries = chunk.to_vec();
            let context = self.store_context.clone();
            let shared_delete_keys = Arc::clone(delete_keys);
            let prepared = storage_io
                .spawn_io("timer-slot-prepare", move || {
                    entries
                        .iter()
                        .map(|entry| {
                            Self::prepare_slot_entry(context.as_ref(), entry, &shared_delete_keys, slot_time_ms, clock)
                        })
                        .collect::<Vec<_>>()
                })
                .await;
            if let Ok(prepared) = prepared {
                return prepared;
            }
        }
        chunk
            .iter()
            .map(|entry| Self::prepare_slot_entry(self.store_context.as_ref(), entry, delete_keys, slot_time_ms, clock))
            .collect()
    }

    /// Turns a prepared chunk into actions, in slot order, and returns whether planning goes on.
    /// It stops at a message that is not due yet and at a roll after the delivery epoch moved
    /// on. A timer that cannot be handled (a missing or unsupported payload, an invalid
    /// deadline) is quarantined here; it stops the slot too unless `timerSkipUnknownError` lets
    /// planning go past it. A timer whose payload CommitLog cleanup deleted is skipped.
    fn plan_prepared_chunk(
        &self,
        chunk: Vec<PreparedSlotEntry>,
        actions: &mut VecDeque<SlotEntryAction>,
        delivery_epoch: u64,
    ) -> bool {
        let mut cleaned_up = 0usize;
        let goes_on = 'chunk: {
            for entry in chunk {
                match entry {
                    PreparedSlotEntry::MissingPayload { queue_offset } => {
                        if !self.quarantine_slot_entry(queue_offset, CorruptionReason::MissingPayload, None, actions) {
                            warn!("timer delivery is blocked by a missing persisted payload");
                            break 'chunk false;
                        }
                    }
                    PreparedSlotEntry::Roll {
                        source_offset,
                        message,
                        real_topic,
                    } => {
                        if !self.role_state.is_current_delivery_epoch(delivery_epoch) {
                            warn!("reject a stale timer roll batch");
                            break 'chunk false;
                        }
                        let Some(message) = message else {
                            if !self.quarantine_slot_entry(
                                source_offset,
                                CorruptionReason::UnsupportedRecord,
                                real_topic,
                                actions,
                            ) {
                                break 'chunk false;
                            }
                            continue;
                        };
                        actions.push_back(SlotEntryAction::Roll {
                            source_offset,
                            message,
                            real_topic,
                        });
                    }
                    PreparedSlotEntry::Skip { cancelled_topic } => {
                        actions.push_back(SlotEntryAction::Skip { cancelled_topic });
                    }
                    PreparedSlotEntry::InvalidDeadline {
                        source_offset,
                        real_topic,
                    } => {
                        if !self.quarantine_slot_entry(
                            source_offset,
                            CorruptionReason::UnsupportedRecord,
                            real_topic,
                            actions,
                        ) {
                            warn!("delay delivery blocked because the original timer deadline is invalid");
                            break 'chunk false;
                        }
                    }
                    PreparedSlotEntry::CleanedUp => {
                        cleaned_up += 1;
                        actions.push_back(SlotEntryAction::Skip { cancelled_topic: None });
                    }
                    PreparedSlotEntry::NotDue => break 'chunk false,
                    PreparedSlotEntry::Unsupported { source_offset } => {
                        if !self.quarantine_slot_entry(
                            source_offset,
                            CorruptionReason::UnsupportedRecord,
                            None,
                            actions,
                        ) {
                            break 'chunk false;
                        }
                    }
                    PreparedSlotEntry::Deliver {
                        source_offset,
                        message,
                        original_deliver_ms,
                    } => actions.push_back(SlotEntryAction::Deliver {
                        source_offset,
                        message,
                        original_deliver_ms,
                    }),
                }
            }
            true
        };
        if cleaned_up > 0 {
            warn!(cleaned_up, "skip timers whose CommitLog payload was cleaned up");
        }
        goes_on
    }

    /// Quarantines a slot entry that cannot be handled and returns whether the slot can move
    /// past it, which `timerSkipUnknownError` allows: the entry then leaves like a cancelled
    /// timer, without a write.
    fn quarantine_slot_entry(
        &self,
        source_offset: i64,
        reason: CorruptionReason,
        real_topic: Option<CheetahString>,
        actions: &mut VecDeque<SlotEntryAction>,
    ) -> bool {
        self.quarantine_source(source_offset, reason);
        if !self.message_store_config.timer_skip_unknown_error {
            return false;
        }
        warn!("skip a timer that cannot be delivered; timerSkipUnknownError is on");
        actions.push_back(SlotEntryAction::Skip {
            cancelled_topic: real_topic,
        });
        true
    }

    /// Reads one drain entry's payload and works out what it needs, without side effects.
    fn prepare_slot_entry(
        context: Option<&TimerStoreContext>,
        entry: &TimerLogEntry,
        delete_keys: &HashSet<TimerDeleteIdentity>,
        slot_time_ms: i64,
        clock: PrepareClock,
    ) -> PreparedSlotEntry {
        // Checked before the read: offset 0 of a cleaned CommitLog reads the oldest file left.
        if context.is_some_and(|context| context.is_cleaned_up(entry.record.commit_log_offset)) {
            return PreparedSlotEntry::CleanedUp;
        }
        let Some(message) = context.and_then(|context| {
            context.look_message_by_offset_with_size(entry.record.commit_log_offset, entry.record.size)
        }) else {
            return PreparedSlotEntry::MissingPayload {
                queue_offset: entry.record.queue_offset,
            };
        };
        // A Java timer log unit does not keep the Timer CQ offset; the source message does.
        let source_offset = if entry.record.queue_offset >= 0 {
            entry.record.queue_offset
        } else {
            message.meta.queue_offset
        };
        if need_roll(entry.record.magic)
            && parse_deliver_time_ms(&message).is_some_and(|deliver_time_ms| deliver_time_ms > clock.floor_now_ms)
        {
            let real_topic = message
                .properties
                .get(MessageConst::PROPERTY_REAL_TOPIC)
                .map(CheetahString::from_slice);
            return PreparedSlotEntry::Roll {
                source_offset,
                message: Self::convert_timer_message(message, true),
                real_topic,
            };
        }
        if is_delete_timer_message(&message) {
            return PreparedSlotEntry::Skip { cancelled_topic: None };
        }
        if delete_identities_for_message(&message)
            .iter()
            .any(|identity| delete_keys.contains(identity))
        {
            return PreparedSlotEntry::Skip {
                cancelled_topic: message
                    .properties
                    .get(MessageConst::PROPERTY_REAL_TOPIC)
                    .map(CheetahString::from_slice),
            };
        }

        let Some(original_deliver_ms) = original_deliver_time_ms(&message, clock.precision_ms) else {
            return PreparedSlotEntry::InvalidDeadline {
                source_offset,
                real_topic: message
                    .properties
                    .get(MessageConst::PROPERTY_REAL_TOPIC)
                    .map(CheetahString::from_slice),
            };
        };
        if !is_due_not_before(original_deliver_ms, slot_time_ms, clock.floor_now_ms, clock.now_ms) {
            return PreparedSlotEntry::NotDue;
        }
        let generation = timer_generation(&message);
        let Some(mut message) = Self::convert_timer_message(message, false) else {
            return PreparedSlotEntry::Unsupported { source_offset };
        };
        if let Err(error) = Self::ensure_delivery_token(&mut message, source_offset, generation) {
            warn!(%error, "drop timer message because its properties cannot take a delivery token");
            return PreparedSlotEntry::Unsupported { source_offset };
        }
        PreparedSlotEntry::Deliver {
            source_offset,
            message,
            original_deliver_ms,
        }
    }

    /// Gives a converted timer a delivery token when it was admitted without one.
    ///
    /// # Errors
    ///
    /// Returns `TooLong` when the properties cannot take the token.
    fn ensure_delivery_token(
        message: &mut AppendMessage,
        source_offset: i64,
        generation: u64,
    ) -> Result<(), PropertyError> {
        let properties = message.message_mut().properties_mut();
        if properties.get(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN).is_none() {
            // V1 records predate admission-time tokens. The fallback is deterministic for
            // replay; new records always persist the token before entering the timer topic.
            properties.set(
                MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN,
                stable_delivery_token(source_offset, generation).as_str(),
            )?;
        }
        Ok(())
    }

    /// Performs one planned entry and returns what to count for it, or `None` when the entry
    /// must stay in the slot.
    async fn run_slot_entry(
        &self,
        action: SlotEntryAction,
        slot_time_ms: i64,
        delivery_epoch: u64,
    ) -> Option<SlotEntryDone> {
        match action {
            SlotEntryAction::Skip { cancelled_topic } => Some(SlotEntryDone {
                counted_topic: cancelled_topic,
                dequeued: false,
            }),
            SlotEntryAction::Roll {
                source_offset,
                message,
                real_topic,
            } => {
                let put_result = self.put_store_message(message).await;
                self.accept_delivery_result(source_offset, &put_result)
                    .slot_entry_done(real_topic)
            }
            SlotEntryAction::Deliver {
                source_offset,
                message,
                original_deliver_ms,
            } => {
                // Recheck both time and ownership immediately before the externally visible
                // write. A backward wall-clock jump may delay delivery, but it must never make it
                // early.
                let final_now_ms = self.clock.read().wall_time_ms();
                if !is_due_not_before(
                    original_deliver_ms,
                    slot_time_ms,
                    self.floor_time_ms(final_now_ms),
                    final_now_ms,
                ) {
                    return None;
                }
                if !self.role_state.is_current_delivery_epoch(delivery_epoch) {
                    warn!("reject a stale timer delivery batch");
                    return None;
                }
                let delivered_topic = message.topic().clone();
                let put_result = self.put_store_message(message).await;
                self.accept_delivery_result(source_offset, &put_result)
                    .slot_entry_done(Some(delivered_topic))
            }
        }
    }

    /// Decides what a write result means for its slot entry, applying `timerSkipUnknownError` to
    /// terminal Store responses and `timerEnableRetryUntilSuccess` to transient ones.
    fn accept_delivery_result(&self, source_offset: i64, result: &PutMessageResult) -> SlotEntryDisposition {
        let status = result.put_message_status();
        match classify_delivery_status(status) {
            TimerWorkResult::Complete if result.is_ok() => {
                if !self.message_store_config.timer_enable_retry_until_success {
                    self.write_failures.lock().remove(&source_offset);
                }
                SlotEntryDisposition::Written
            }
            TimerWorkResult::Complete | TimerWorkResult::Retry(_) => {
                if self.message_store_config.timer_enable_retry_until_success {
                    warn!("timer delivery will retry after a transient Store response");
                    return SlotEntryDisposition::Stays;
                }
                let attempts = {
                    let mut failures = self.write_failures.lock();
                    let attempts = failures.entry(source_offset).or_insert(0);
                    *attempts += 1;
                    let attempts = *attempts;
                    if attempts >= TIMER_WRITE_ATTEMPTS {
                        failures.remove(&source_offset);
                    }
                    attempts
                };
                if attempts < TIMER_WRITE_ATTEMPTS {
                    warn!(attempts, "timer delivery will retry after a transient Store response");
                    return SlotEntryDisposition::Stays;
                }
                error!(
                    source_offset,
                    attempts, "drop a timer whose delivery write kept failing; timerEnableRetryUntilSuccess is off"
                );
                SlotEntryDisposition::Dropped
            }
            TimerWorkResult::Quarantine(reason) => {
                self.quarantine_source(source_offset, reason);
                if self.message_store_config.timer_skip_unknown_error {
                    warn!("skip a timer whose delivery the Store rejected; timerSkipUnknownError is on");
                    return SlotEntryDisposition::Dropped;
                }
                warn!("timer delivery is quarantined after a terminal Store response");
                SlotEntryDisposition::Stays
            }
            TimerWorkResult::Cancelled | TimerWorkResult::StaleGeneration => SlotEntryDisposition::Stays,
        }
    }

    fn take_or_build_slot_drain(&self, track: &DeliveryTrack<'_>, slot: Slot) -> std::io::Result<ActiveSlotDrain> {
        let Some(active) = track.slot_drains.lock().remove(&slot.time_ms) else {
            return self.build_slot_drain(track, slot, 0);
        };
        if active.plan.matches_slot(slot)? {
            return Ok(active);
        }
        // Records reached the slot while it was being drained. The processed entries stay part of
        // the plan, so their tombstones keep cancelling entries that are still pending.
        let processed = active.plan.cursor();
        let first_position = active.plan.first_position()?;
        active.plan.remove()?;
        if processed > 0 {
            match self.build_slot_drain(track, slot, processed) {
                Ok(rebuilt) if rebuilt.plan.first_position()? == first_position => return Ok(rebuilt),
                Ok(rebuilt) => rebuilt.plan.remove()?,
                Err(_error) => {}
            }
            warn!("a timer slot no longer extends its drain plan; rebuilding it from its remaining entries");
        }
        self.build_slot_drain(track, slot, 0)
    }

    /// Rebuilds the drain plan of a slot committed in the middle of its drain. It runs during
    /// load, before any new record can reach the slot, so the remaining wheel slot is still the
    /// committed one.
    fn restore_partial_slot_drain(&self, track: &DeliveryTrack<'_>, committed: CommittedDrain) -> std::io::Result<()> {
        let (generation, page, record) = committed.cursor;
        let processed = (page as usize)
            .checked_mul(DEFAULT_IN_MEMORY_DRAIN_ENTRIES)
            .and_then(|value| value.checked_add(record as usize))
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "timer drain cursor overflow"))?;
        if processed == 0 {
            return Ok(());
        }
        let slot = track
            .storage
            .slot_with_records(committed.slot_time_ms)
            .filter(|slot| slot_drain_generation(*slot) == generation)
            .ok_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "timer drain cursor does not match the committed wheel slot {}",
                        committed.slot_time_ms
                    ),
                )
            })?;
        let drain = self.build_slot_drain(track, slot, processed)?;
        track.slot_drains.lock().insert(committed.slot_time_ms, drain);
        Ok(())
    }

    /// Builds the drain plan of `slot` when `processed` entries in front of it were drained
    /// already. The plan covers those entries too, for their tombstones, and starts after them.
    fn build_slot_drain(
        &self,
        track: &DeliveryTrack<'_>,
        slot: Slot,
        processed: usize,
    ) -> std::io::Result<ActiveSlotDrain> {
        let total = usize::try_from(slot.num.max(0))
            .ok()
            .and_then(|remaining| remaining.checked_add(processed))
            .and_then(|total| i32::try_from(total).ok())
            .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "timer drain plan is too large"))?;
        // The plan's own identity names its spill file only; checkpoints identify a slot by its
        // remaining wheel state.
        let chain = Slot::new_with_num_magic(slot.time_ms, slot.first_pos, slot.last_pos, total, slot.magic);
        let mut builder = SlotDrainPlanBuilder::new(
            track.drain_root,
            chain,
            DEFAULT_IN_MEMORY_DRAIN_ENTRIES,
            Arc::clone(&self.storage_metrics),
        )?;
        let storage = track.storage;
        let mut delete_keys = HashSet::new();
        let mut cleaned_up_recalls = 0usize;
        let processed = storage.walk_slot(slot, processed, |position, record, generation| {
            builder.push_reverse(TimerLogEntry {
                position,
                record,
                generation,
            })?;
            if record.magic & MAGIC_DELETE != 0 {
                // As in Apache RocketMQ, a recall whose payload is gone cancels nothing. Checked
                // before the read: offset 0 of a cleaned CommitLog reads the oldest file left.
                if self.is_cleaned_up(record.commit_log_offset) {
                    cleaned_up_recalls += 1;
                    return Ok(());
                }
                match self.look_store_message(record.commit_log_offset, record.size) {
                    Some(message) => {
                        if let Some(identity) = extract_delete_timer_identity(&message) {
                            delete_keys.insert(identity);
                        }
                    }
                    None => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::NotFound,
                            format!(
                                "recall scan cannot read commitlog {}:{} at timer log {}",
                                record.commit_log_offset, record.size, position
                            ),
                        ));
                    }
                }
            }
            Ok(())
        })?;
        if cleaned_up_recalls > 0 {
            warn!(
                cleaned_up_recalls,
                "skip timer recalls whose CommitLog payload was cleaned up"
            );
        }
        let mut plan = builder.finish()?;
        if let Some(declared) = storage.exact_chain_len(slot, processed) {
            if plan.remaining() != declared {
                let found = plan.remaining();
                plan.remove()?;
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "timer slot {} declares {declared} records but its chain contains {found}",
                        slot.time_ms
                    ),
                ));
            }
        }
        plan.skip(processed)?;
        Ok(ActiveSlotDrain {
            plan,
            delete_keys: Arc::new(delete_keys),
        })
    }

    /// Pending entries of `slot` in `storage`, oldest first.
    fn load_slot_entries(storage: &TimerStorage, slot: Slot) -> std::io::Result<Vec<TimerLogEntry>> {
        let mut entries = Vec::with_capacity(slot.num.max(0) as usize);
        let processed = storage.walk_slot(slot, 0, |position, record, generation| {
            entries.push(TimerLogEntry {
                position,
                record,
                generation,
            });
            Ok(())
        })?;
        entries.reverse();
        entries.drain(..processed.min(entries.len()));
        Ok(entries)
    }

    /// Builds the write for one slot entry: the timer message again for its next round when
    /// `need_roll`, otherwise the original message for its real topic. Returns `None` when the
    /// message names no real topic or a real queue that is not a number.
    fn convert_timer_message(message: StoredMessage, need_roll: bool) -> Option<AppendMessage> {
        let target = if need_roll {
            TimerWriteTarget::NextRound
        } else {
            match real_write_target(&message) {
                Ok(target) => target,
                Err(InvalidRealTarget::MissingTopic) => {
                    warn!("drop timer message because REAL_TOPIC is missing");
                    return None;
                }
                Err(InvalidRealTarget::InvalidQueue) => {
                    warn!("drop timer message because REAL_QID is invalid");
                    return None;
                }
            }
        };
        Self::timer_write(&message, target)
    }

    /// Builds a timer write for `target`, or `None` when the stored message has no body or its
    /// properties cannot take the timer fields.
    fn timer_write(message: &StoredMessage, target: TimerWriteTarget) -> Option<AppendMessage> {
        let mut inner = AppendMessage::resend(message).ok()?;
        inner.set_append_wait(AppendWait::Skip);
        let next_round = matches!(target, TimerWriteTarget::NextRound);
        if let Err(error) = Self::stamp_timer_write(&mut inner, message.meta.store_timestamp, next_round) {
            warn!(%error, "drop timer message because its properties cannot take the timer fields");
            return None;
        }
        if let TimerWriteTarget::Real { topic, queue_id } = target {
            let keeps_deliver_time = keeps_deliver_time(&topic);
            inner.message_mut().set_topic(topic);
            inner.metadata_mut().queue_id = queue_id.unwrap_or_default();
            let properties = inner.message_mut().properties_mut();
            if !keeps_deliver_time {
                properties.remove(MessageConst::PROPERTY_TIMER_DELIVER_MS);
            }
            for property in [
                MessageConst::PROPERTY_REAL_TOPIC,
                MessageConst::PROPERTY_REAL_QUEUE_ID,
                MessageConst::PROPERTY_TIMER_OUT_MS,
                MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS,
                MessageConst::PROPERTY_TIMER_DELAY_SEC,
                MessageConst::PROPERTY_TIMER_DELAY_MS,
                MessageConst::PROPERTY_TIMER_ENQUEUE_MS,
                MessageConst::PROPERTY_TIMER_DEQUEUE_MS,
                MessageConst::PROPERTY_TIMER_ROLL_TIMES,
                MessageConst::PROPERTY_TIMER_ROLL_LABEL,
                MessageConst::PROPERTY_TIMER_DEL_UNIQKEY,
                MessageConst::PROPERTY_TIMER_GENERATION,
                MessageConst::TIMER_ENGINE_TYPE,
                MessageConst::PROPERTY_TIMER_FORMAT_VERSION,
                MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT,
            ] {
                properties.remove(property);
            }
        }
        Some(inner)
    }

    /// Sets the properties every timer write carries, plus the round bookkeeping of a write
    /// back to the timer topic.
    fn stamp_timer_write(
        inner: &mut AppendMessage,
        store_timestamp: i64,
        next_round: bool,
    ) -> Result<(), PropertyError> {
        let properties = inner.message_mut().properties_mut();
        properties.set(MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "false")?;
        if next_round {
            if store_timestamp > 0 {
                properties.set(
                    MessageConst::PROPERTY_TIMER_ENQUEUE_MS,
                    itoa::Buffer::new().format(store_timestamp),
                )?;
            }
            properties.set(
                MessageConst::PROPERTY_TIMER_DEQUEUE_MS,
                itoa::Buffer::new().format(current_millis()),
            )?;
            let next_roll_times = properties
                .get(MessageConst::PROPERTY_TIMER_ROLL_TIMES)
                .and_then(|times| times.parse::<i32>().ok())
                .unwrap_or_default()
                .saturating_add(1);
            properties.set(
                MessageConst::PROPERTY_TIMER_ROLL_TIMES,
                itoa::Buffer::new().format(next_roll_times),
            )?;
        }
        Ok(())
    }

    fn ensure_dequeue_cursor(&self, fallback_time_ms: i64) -> i64 {
        self.ensure_read_cursor(&self.curr_read_time_ms, fallback_time_ms)
    }

    fn ensure_read_cursor(&self, read_time_ms: &AtomicI64, fallback_time_ms: i64) -> i64 {
        let current = read_time_ms.load(Ordering::Relaxed);
        let aligned = self.floor_time_ms(fallback_time_ms);
        let max_allowed_cursor = aligned.saturating_add(self.precision_ms() * MAX_FUTURE_CURSOR_SKEW_SLOTS);
        if current > max_allowed_cursor {
            warn!("rewind the timer read cursor because it exceeds the allowed clock skew");
            read_time_ms.store(aligned, Ordering::Relaxed);
            return aligned;
        }
        if current > 0 {
            return self.floor_time_ms(current);
        }

        match read_time_ms.compare_exchange(0, aligned, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => aligned,
            Err(existing) if existing > 0 => self.floor_time_ms(existing),
            Err(_) => aligned,
        }
    }

    fn plan_timer_slot(
        &self,
        deliver_time_ms: i64,
        reference_time_ms: i64,
        lower_bound_ms: i64,
        is_delete: bool,
    ) -> (i64, i32) {
        self.timer_policy().plan_slot(
            deliver_time_ms,
            reference_time_ms,
            lower_bound_ms,
            if is_delete { MAGIC_DELETE } else { MAGIC_DEFAULT },
            MAGIC_ROLL,
        )
    }

    fn floor_time_ms(&self, time_ms: i64) -> i64 {
        self.timer_policy().floor_time_ms(time_ms)
    }

    fn ceil_time_ms(&self, time_ms: i64) -> i64 {
        self.timer_policy().ceil_time_ms(time_ms)
    }

    fn precision_ms(&self) -> i64 {
        self.timer_policy().precision_ms()
    }

    fn timer_roll_window_ms(&self) -> i64 {
        self.timer_policy().roll_window_ms()
    }

    fn timer_policy(&self) -> TimerSchedulePolicy {
        TimerSchedulePolicy::new(
            self.message_store_config.timer_precision_ms,
            TIMER_WHEEL_TTL_DAY as usize * DAY_SECS as usize,
            TIMER_BLANK_SLOTS as usize,
            self.message_store_config.timer_roll_window_slot,
        )
    }

    fn timer_storage_fingerprint(&self) -> Option<TimerStorageFingerprint> {
        TimerStorageFingerprint {
            precision_ms: self.message_store_config.timer_precision_ms,
            wheel_slots: (TIMER_WHEEL_TTL_DAY as u64) * (DAY_SECS as u64) * 2,
            segment_size: self.message_store_config.mapped_file_size_timer_log as u64,
            page_size: 4_096,
            record_version: TIMER_LOG_RECORD_VERSION,
            delete_key_mode: u8::from(self.message_store_config.timer_delete_key_with_topic),
        }
        .validate(TIMER_LOG_V2_PHYSICAL_RECORD_SIZE)
    }

    fn should_running_enqueue(&self) -> bool {
        if !self.enqueue_suspended.load(Ordering::Relaxed) {
            return true;
        }

        self.timer_checkpoint
            .lock()
            .as_ref()
            .map(|timer_checkpoint| {
                self.curr_queue_offset.load(Ordering::Relaxed) < timer_checkpoint.master_timer_queue_offset()
            })
            .unwrap_or(false)
    }

    fn enqueue_batch_limit(&self) -> usize {
        self.message_store_config.timer_source_batch_messages.max(1)
    }

    fn dequeue_batch_limit(&self) -> usize {
        self.message_store_config.timer_due_batch_messages.max(1)
    }
}

/// The oldest position a pending timer of `track` can still be read from, or `None` when none
/// is pending. It covers the first record of each slot holding records from the read cursor on,
/// the oldest entry of each slot drain, and the chain of the read slot, whose processed entries
/// a restart walks again for their tombstones.
fn oldest_live_position(track: &DeliveryTrack<'_>) -> std::io::Result<Option<i64>> {
    let read_time_ms = track.read_time_ms.load(Ordering::Acquire);
    let layout = track.storage.layout();
    let mut oldest = i64::MAX;
    track.storage.visit_occupied_slots(|slot| {
        if slot.time_ms >= read_time_ms && layout.has_records(&slot) {
            oldest = oldest.min(slot.first_pos);
        }
    });
    for drain in track.slot_drains.lock().values() {
        if let Some(position) = drain.plan.first_position()? {
            oldest = oldest.min(position);
        }
    }
    if let Some(slot) = track.storage.slot_with_records(read_time_ms) {
        track.storage.walk_slot(slot, 0, |position, _, _| {
            oldest = oldest.min(position);
            Ok(())
        })?;
    }
    Ok((oldest != i64::MAX).then_some(oldest))
}

/// Whether a checkpoint can describe `slot_drains`: at most one, at the read slot.
fn slot_drains_fit(slot_drains: &Mutex<HashMap<i64, ActiveSlotDrain>>, read_slot_time_ms: i64) -> bool {
    let slot_drains = slot_drains.lock();
    match slot_drains.len() {
        0 => true,
        1 => slot_drains.contains_key(&read_slot_time_ms),
        _ => false,
    }
}

/// Whether the Rust V2 timer log holds records, or is migrating into V2. V2 creates its
/// directories on its first load, so only records show that V2 timers may still be pending.
fn rust_v2_timer_records_present(root_dir: &str) -> std::io::Result<bool> {
    let timer_log_dir = PathBuf::from(get_timer_log_path(root_dir));
    if timer_log_dir.join("v2.migrating").exists() {
        return Ok(true);
    }
    let entries = match std::fs::read_dir(timer_log_dir.join("v2").join("log")) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error),
    };
    for entry in entries {
        let entry = entry?;
        let is_segment = entry
            .file_name()
            .to_str()
            .is_some_and(|name| name.len() == 20 && name.bytes().all(|byte| byte.is_ascii_digit()));
        if is_segment && entry.file_type()?.is_file() && entry.metadata()?.len() > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

pub fn build_delete_key(real_topic: &str, unique_key: &str) -> CheetahString {
    CheetahString::from_string(format!("{}_{}", real_topic, unique_key))
}

/// Builds the canonical key written by new Recall records.
///
/// Java compatibility uses the unique key alone. The opt-in topic-aware form is length-prefixed,
/// avoiding the collisions inherent in the legacy `topic_uniqKey` concatenation.
pub fn build_canonical_delete_key(real_topic: &str, unique_key: &str, include_topic: bool) -> CheetahString {
    if include_topic {
        CheetahString::from_string(format!("T:{}:{real_topic}{unique_key}", real_topic.len()))
    } else {
        CheetahString::from_slice(unique_key)
    }
}

fn observe_backlog_message(backlog: &mut TimerBacklogMetrics, message: &StoredMessage, now_ms: i64) {
    let Some(deliver_time_ms) = parse_deliver_time_ms(message) else {
        return;
    };
    let topic = message
        .properties
        .get(MessageConst::PROPERTY_REAL_TOPIC)
        .map(|topic| topic.to_string())
        .unwrap_or_else(|| message.topic.to_string());
    backlog.observe(topic, deliver_time_ms, now_ms, is_delete_timer_message(message));
}

/// Whether a timer delivered to `topic` keeps `TIMER_DELIVER_MS`. The Broker reads the delivery
/// times of the POP revive records to tell how far a revive queue has advanced, and redelivers no
/// unacknowledged message without them.
pub(crate) fn keeps_deliver_time(topic: &str) -> bool {
    PopAckConstants::is_start_with_revive_prefix(topic)
}

fn real_write_target(message: &StoredMessage) -> Result<TimerWriteTarget, InvalidRealTarget> {
    let topic = message
        .properties
        .get(MessageConst::PROPERTY_REAL_TOPIC)
        .ok_or(InvalidRealTarget::MissingTopic)?;
    let queue_id = message
        .properties
        .get(MessageConst::PROPERTY_REAL_QUEUE_ID)
        .map(|queue_id| queue_id.parse::<i32>())
        .transpose()
        .map_err(|_error| InvalidRealTarget::InvalidQueue)?;
    Ok(TimerWriteTarget::Real {
        topic: CheetahString::from_slice(topic),
        queue_id,
    })
}

pub(crate) fn parse_deliver_time_ms(message: &StoredMessage) -> Option<i64> {
    message
        .properties
        .get(TIMER_OUT_MS)
        .and_then(|value| value.parse::<i64>().ok())
}

fn is_delete_timer_message(message: &StoredMessage) -> bool {
    extract_delete_timer_identity(message).is_some()
}

fn extract_delete_timer_identity(message: &StoredMessage) -> Option<TimerDeleteIdentity> {
    Some(TimerDeleteIdentity {
        key: CheetahString::from_slice(message.properties.get(TIMER_DELETE_UNIQUE_KEY)?),
        generation: timer_generation(message),
    })
}

/// The write of a due timer to its real topic, with its delivery token, or `None` when the
/// timer names no real topic or an invalid real queue. The `native` engine converts its timers
/// with this too, so a timer is delivered the same way whichever engine indexed it.
pub(crate) fn real_topic_write(message: StoredMessage, source_offset: i64) -> Option<AppendMessage> {
    let target = real_write_target(&message).ok()?;
    let generation = timer_generation(&message);
    let mut converted = TimerMessageStore::timer_write(&message, target)?;
    if let Err(error) = TimerMessageStore::ensure_delivery_token(&mut converted, source_offset, generation) {
        warn!(%error, "drop timer message because its properties cannot take a delivery token");
        return None;
    }
    Some(converted)
}

/// Whether the recall carrying `recall_key` for `generation` cancels the timer of `message`,
/// by the identities a slot's recalls are matched on.
pub(crate) fn recall_cancels(message: &StoredMessage, recall_key: &[u8], generation: u64) -> bool {
    delete_identities_for_message(message)
        .iter()
        .any(|identity| identity.generation == generation && identity.key.as_bytes() == recall_key)
}

fn delete_identities_for_message(message: &StoredMessage) -> Vec<TimerDeleteIdentity> {
    let Some(unique_key) = message
        .properties
        .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
    else {
        return Vec::new();
    };
    let real_topic = message
        .properties
        .get(MessageConst::PROPERTY_REAL_TOPIC)
        .unwrap_or(message.topic.as_str());
    let generation = timer_generation(message);
    [
        CheetahString::from_slice(unique_key),
        build_delete_key(real_topic, unique_key),
        build_canonical_delete_key(real_topic, unique_key, true),
    ]
    .into_iter()
    .map(|key| TimerDeleteIdentity { key, generation })
    .collect()
}

pub(crate) fn timer_generation(message: &StoredMessage) -> u64 {
    message
        .properties
        .get(MessageConst::PROPERTY_TIMER_GENERATION)
        .and_then(|generation| generation.parse::<u64>().ok())
        .unwrap_or_default()
}

fn validate_timer_source_route(message: &StoredMessage) -> Result<(), CorruptionReason> {
    let Some(engine_id) = message.properties.get(MessageConst::TIMER_ENGINE_TYPE) else {
        // V1 and Java-originated records predate the extended route envelope.
        return Ok(());
    };
    if TimerEngineId::parse(engine_id).ok() != Some(TimerEngineId::JavaCompat) {
        return Err(CorruptionReason::UnsupportedRecord);
    }
    let version = message
        .properties
        .get(MessageConst::PROPERTY_TIMER_FORMAT_VERSION)
        .and_then(|value| value.parse::<u16>().ok());
    if version != Some(JAVA_COMPAT_TIMER_FORMAT_VERSION) {
        return Err(CorruptionReason::UnsupportedRecord);
    }
    let fingerprint_valid = message
        .properties
        .get(MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT)
        .and_then(|value| value.parse::<u64>().ok())
        .is_some_and(|value| value != 0);
    let generation_valid = message
        .properties
        .get(MessageConst::PROPERTY_TIMER_GENERATION)
        .and_then(|value| value.parse::<u64>().ok())
        .is_some();
    let token_valid = message
        .properties
        .get(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN)
        .is_some_and(|value| !value.is_empty());
    if fingerprint_valid && generation_valid && token_valid {
        Ok(())
    } else {
        Err(CorruptionReason::UnsupportedRecord)
    }
}

/// The deadline a timer was admitted with. `TIMER_OUT_MS` holds the start of its precision slot,
/// so a timer admitted without the original deadline counts as due at the end of that slot.
pub(crate) fn original_deliver_time_ms(message: &StoredMessage, precision_ms: i64) -> Option<i64> {
    message
        .properties
        .get(MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS)
        .and_then(|deadline| deadline.parse::<i64>().ok())
        .or_else(|| parse_deliver_time_ms(message)?.checked_add(precision_ms))
}

fn stable_delivery_token(queue_offset: i64, generation: u64) -> CheetahString {
    CheetahString::from_string(format!("F:1:0:{queue_offset}:{generation}"))
}

fn need_roll(magic: i32) -> bool {
    (magic & MAGIC_ROLL) != 0
}

/// Checkpoint drain cursor of the read slot: the generation of its remaining wheel slot, then the
/// number of its entries processed in front of that slot, as page and record. A read slot with
/// nothing remaining has no cursor.
fn drain_cursor_of(read_slot: Option<Slot>, processed: usize) -> (u64, u32, u32) {
    read_slot.filter(|slot| slot.num > 0).map_or((0, 0, 0), |slot| {
        (
            slot_drain_generation(slot),
            (processed / DEFAULT_IN_MEMORY_DRAIN_ENTRIES) as u32,
            (processed % DEFAULT_IN_MEMORY_DRAIN_ENTRIES) as u32,
        )
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs::OpenOptions;
    use std::path::Path;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicI64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use crate::append::AppendMessage;
    use crate::config::store_runtime_config::StoreRuntimeConfig;
    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use dashmap::DashMap;
    use futures_util::FutureExt;
    use parking_lot::Mutex as ParkingMutex;
    use rocketmq_model::common::config::TopicConfig;
    use rocketmq_model::common::message::message_single::Message;
    use rocketmq_model::common::message::MessageConst;
    use rocketmq_model::common::pop_ack_constants::PopAckConstants;
    use rocketmq_model::message::StoredMessage;
    use rocketmq_protocol::protocol::data_version_facade::DataVersionExt;
    use tempfile::tempdir;

    use super::build_delete_key;
    use super::current_millis;
    use super::get_timer_check_path;
    use super::get_timer_log_path;
    use super::get_timer_wheel_path;
    use super::parse_deliver_time_ms;
    use super::read_timer_source_frames;
    use super::slot_drain_generation;
    use super::validate_timer_source_route;
    use super::CorruptionReason;
    use super::MessageStoreConfig;
    use super::PersistenceStage;
    use super::PutMessageStatus;
    use super::Slot;
    use super::SlotEntryDisposition;
    use super::TimerCheckpoint;
    use super::TimerCheckpointSnapshot;
    use super::TimerClock;
    use super::TimerLog;
    use super::TimerLogRecord;
    use super::TimerMessageStore;
    use super::TimerSourceRead;
    use super::TimerWheel;
    use super::DAY_SECS;
    use super::EMPTY_TIMER_LOG_POS;
    use super::MAGIC_DEFAULT;
    use super::MAGIC_ROLL;
    use super::TIMER_TOPIC;
    use super::TIMER_WHEEL_TTL_DAY;
    use crate::base::message_result::PutMessageResult;
    use crate::base::message_store_engine::MessageStoreEngine;
    use crate::base::message_store_reader::MessageStoreReader;
    use crate::hook::put_message_hook::PutMessageHook;
    use crate::message_store::local_file_message_store::LocalFileMessageStore;
    struct ManualTimerClock {
        wall_time_ms: AtomicI64,
    }

    fn test_append(topic: CheetahString) -> AppendMessage {
        let mut message = Message::default();
        message.set_topic(topic);
        AppendMessage::from_request(message, Default::default()).unwrap()
    }

    #[test]
    fn persisted_timer_route_fails_closed_for_unknown_or_partial_envelopes() {
        let mut legacy = stored_timer_message();
        assert_eq!(validate_timer_source_route(&legacy), Ok(()));

        legacy
            .properties
            .set(MessageConst::TIMER_ENGINE_TYPE, "unknown")
            .unwrap();
        assert_eq!(
            validate_timer_source_route(&legacy),
            Err(CorruptionReason::UnsupportedRecord)
        );

        let mut canonical = stored_timer_message();
        for (key, value) in [
            (MessageConst::TIMER_ENGINE_TYPE, "F"),
            (MessageConst::PROPERTY_TIMER_FORMAT_VERSION, "1"),
            (MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT, "7"),
            (MessageConst::PROPERTY_TIMER_GENERATION, "0"),
            (MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN, "token"),
        ] {
            canonical.properties.set(key, value).unwrap();
        }
        assert_eq!(validate_timer_source_route(&canonical), Ok(()));
    }

    impl ManualTimerClock {
        fn new(wall_time_ms: i64) -> Self {
            Self {
                wall_time_ms: AtomicI64::new(wall_time_ms),
            }
        }

        fn advance(&self, delta_ms: i64) {
            self.wall_time_ms.fetch_add(delta_ms, Ordering::AcqRel);
        }
    }

    impl TimerClock for ManualTimerClock {
        fn wall_time_ms(&self) -> i64 {
            self.wall_time_ms.load(Ordering::Acquire)
        }

        fn monotonic_elapsed_ms(&self) -> u64 {
            self.wall_time_ms().max(0) as u64
        }
    }

    fn config_with_root(root_dir: &str) -> Arc<MessageStoreConfig> {
        Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir.to_owned()),
            read_uncommitted: true,
            ..MessageStoreConfig::default()
        })
    }

    /// For tests that read or damage the Rust V2 TimerLog, wheel and checkpoint files directly.
    fn rust_v2_config_with_root(root_dir: &str) -> Arc<MessageStoreConfig> {
        in_rust_v2(config_with_root(root_dir))
    }

    fn in_rust_v2(config: Arc<MessageStoreConfig>) -> Arc<MessageStoreConfig> {
        Arc::new(MessageStoreConfig {
            timer_file_format: rocketmq_store_api::TimerFileFormat::RustV2,
            ..(*config).clone()
        })
    }

    fn standalone_timer_store(config: Arc<MessageStoreConfig>) -> TimerMessageStore {
        TimerMessageStore::new_with_message_store_config(
            config,
            crate::runtime::test_service_context("timer-message-store-test"),
        )
    }

    fn occupied_slots(timer_message_store: &TimerMessageStore) -> Vec<Slot> {
        let mut slots = Vec::new();
        if let Some(storage) = timer_message_store.timer_storage() {
            storage.visit_occupied_slots(|slot| slots.push(slot));
        }
        slots
    }

    fn config_with_root_and_limits(
        root_dir: &str,
        max_msgs_num_batch: usize,
        timer_get_message_thread_num: usize,
        timer_put_message_thread_num: usize,
    ) -> Arc<MessageStoreConfig> {
        Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir.to_owned()),
            read_uncommitted: true,
            max_msgs_num_batch,
            timer_get_message_thread_num,
            timer_put_message_thread_num,
            timer_source_batch_messages: max_msgs_num_batch,
            timer_due_batch_messages: max_msgs_num_batch,
            ..MessageStoreConfig::default()
        })
    }

    fn config_with_root_precision_and_roll_window(
        root_dir: &str,
        timer_precision_ms: u64,
        timer_roll_window_slot: usize,
    ) -> Arc<MessageStoreConfig> {
        Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir.to_owned()),
            read_uncommitted: true,
            timer_precision_ms,
            timer_roll_window_slot,
            ..MessageStoreConfig::default()
        })
    }

    fn config_with_metrics_check(root_dir: &str, timer_metric_small_threshold: usize) -> Arc<MessageStoreConfig> {
        Arc::new(MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root_dir.to_owned()),
            read_uncommitted: true,
            timer_enable_check_metrics: true,
            timer_metric_small_threshold,
            timer_check_metrics_when: "0;1;2;3;4;5;6;7;8;9;10;11;12;13;14;15;16;17;18;19;20;21;22;23".to_string(),
            ..MessageStoreConfig::default()
        })
    }

    #[test]
    fn canonical_config_constructor_preserves_standalone_state() {
        let root = tempfile::tempdir().expect("Timer constructor test root should be created");
        let config = config_with_root(root.path().to_string_lossy().as_ref());
        let canonical = standalone_timer_store(Arc::clone(&config));

        assert!(canonical.store_context.is_none());
        assert_eq!(
            canonical.message_store_config.store_path_root_dir,
            config.store_path_root_dir
        );
    }

    #[tokio::test]
    async fn standalone_config_constructor_fails_closed_without_store_context() {
        let root = tempfile::tempdir().expect("Timer fail-closed test root should be created");
        let config = config_with_root(root.path().to_string_lossy().as_ref());
        let standalone = standalone_timer_store(config);

        assert!(standalone
            .find_store_consume_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0)
            .is_none());
        assert!(standalone.look_store_message(0, 1).is_none());
        let result = standalone.put_store_message(test_append("test".into())).await;
        assert_eq!(result.put_message_status(), PutMessageStatus::ServiceNotAvailable);
    }

    fn build_store_with_timer(root_dir: &str) -> (LocalFileMessageStore, Arc<TimerMessageStore>, CheetahString) {
        build_store_with_timer_and_config(config_with_root(root_dir))
    }

    fn build_store_with_timer_and_config(
        config: Arc<MessageStoreConfig>,
    ) -> (LocalFileMessageStore, Arc<TimerMessageStore>, CheetahString) {
        let broker_config = Arc::new(StoreRuntimeConfig::default());
        let real_topic = CheetahString::from_static_str("phase3_topic");
        let topic_config_table = Arc::new(DashMap::new());
        topic_config_table.insert(real_topic.clone(), Arc::new(TopicConfig::default()));
        topic_config_table.insert(
            CheetahString::from_static_str(TIMER_TOPIC),
            Arc::new(TopicConfig::default()),
        );

        let mut store = LocalFileMessageStore::new(
            Arc::clone(&config),
            rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy::disabled(1)
                .expect("valid test policy"),
            broker_config,
            topic_config_table,
            None,
            false,
            crate::runtime::test_service_context("timer-local-file-store-test"),
        )
        .expect("create Timer test Store")
        .expect("test Timer Store configuration is valid");
        store
            .wire_owned_root_dependencies()
            .expect("Timer tests should wire owned Store capabilities");
        let timer_message_store = store
            .get_timer_message_store()
            .cloned()
            .expect("Timer should be enabled for Timer tests");
        (store, timer_message_store, real_topic)
    }

    async fn initialize_and_load(store: &mut LocalFileMessageStore) -> bool {
        if store.init().await.is_err() {
            return false;
        }
        store.load().await
    }

    fn build_timer_message(real_topic: &CheetahString, deliver_ms: u64) -> AppendMessage {
        build_timer_message_with_queue_id(real_topic, 0, deliver_ms)
    }

    fn build_timer_message_with_queue_id(
        real_topic: &CheetahString,
        real_queue_id: i32,
        deliver_ms: u64,
    ) -> AppendMessage {
        let mut msg = test_append(CheetahString::from_static_str(TIMER_TOPIC));
        msg.message_mut().set_body(Some(Bytes::from_static(b"phase3-body")));
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_REAL_TOPIC, real_topic.clone())
            .unwrap();
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_REAL_QUEUE_ID, real_queue_id.to_string())
            .unwrap();
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_OUT_MS, deliver_ms.to_string())
            .unwrap();
        msg
    }

    fn build_delete_timer_message(real_topic: &CheetahString, unique_key: &str, deliver_ms: u64) -> AppendMessage {
        let mut msg = build_timer_message_with_queue_id(real_topic, 0, deliver_ms);
        msg.message_mut().set_body(Some(Bytes::from_static(b"0")));
        msg.message_mut()
            .put_property(
                MessageConst::PROPERTY_TIMER_DEL_UNIQKEY,
                build_delete_key(real_topic.as_str(), unique_key),
            )
            .unwrap();
        msg.message_mut()
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, unique_key)
            .unwrap();
        msg
    }

    fn build_java_delete_timer_message(real_topic: &CheetahString, unique_key: &str, deliver_ms: u64) -> AppendMessage {
        let mut message = build_delete_timer_message(real_topic, unique_key, deliver_ms);
        message
            .message_mut()
            .put_property(MessageConst::PROPERTY_TIMER_DEL_UNIQKEY, unique_key)
            .unwrap();
        message
    }

    #[test]
    fn load_creates_durable_timer_artifacts_and_restores_checkpoint() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = rust_v2_config_with_root(root_dir.as_str());

        let timer_message_store = standalone_timer_store(config.clone());
        assert!(timer_message_store.load());
        assert!(Path::new(get_timer_check_path(root_dir.as_str()).as_str()).exists());
        assert!(Path::new(get_timer_log_path(root_dir.as_str()).as_str()).exists());
        assert!(Path::new(&format!("{}.v2", get_timer_wheel_path(root_dir.as_str()))).exists());

        let read_time_ms = timer_message_store.floor_time_ms(current_millis() as i64);
        timer_message_store
            .curr_read_time_ms
            .store(read_time_ms, Ordering::Relaxed);
        timer_message_store.curr_queue_offset.store(9, Ordering::Relaxed);
        timer_message_store.sync_last_read_time_ms();
        timer_message_store.shutdown();

        let reloaded_store = standalone_timer_store(config);
        assert!(reloaded_store.load());
        assert_eq!(reloaded_store.curr_read_time_ms.load(Ordering::Relaxed), read_time_ms);
        assert_eq!(reloaded_store.curr_queue_offset.load(Ordering::Relaxed), 9);
    }

    #[test]
    fn commit_durable_progress_orders_data_before_checkpoint_and_fails_closed() {
        let expected_order = [
            PersistenceStage::BeforeTimerLog,
            PersistenceStage::AfterTimerLog,
            PersistenceStage::AfterTimerWheel,
            PersistenceStage::AfterCheckpoint,
        ];

        let order_root = tempdir().unwrap();
        let order_store = standalone_timer_store(config_with_root(order_root.path().to_string_lossy().as_ref()));
        assert!(order_store.load());
        let observed = Arc::new(ParkingMutex::new(Vec::new()));
        let observed_for_hook = Arc::clone(&observed);
        *order_store.persistence_observer.lock() = Some(Arc::new(move |stage| {
            observed_for_hook.lock().push(stage);
            Ok(())
        }));
        order_store.commit_durable_progress().unwrap();
        assert_eq!(observed.lock().as_slice(), expected_order.as_slice());

        for (failed_stage, checkpoint_may_advance) in [
            (PersistenceStage::BeforeTimerLog, false),
            (PersistenceStage::AfterTimerLog, false),
            (PersistenceStage::AfterTimerWheel, false),
            (PersistenceStage::AfterCheckpoint, true),
        ] {
            let root = tempdir().unwrap();
            let root_path = root.path().to_string_lossy().to_string();
            let store = standalone_timer_store(config_with_root(root_path.as_str()));
            assert!(store.load());
            store.curr_queue_offset.store(7, Ordering::Release);
            let failure = failed_stage;
            *store.persistence_observer.lock() = Some(Arc::new(move |stage| {
                if stage == failure {
                    Err(std::io::Error::other(format!("fail at {stage:?}")))
                } else {
                    Ok(())
                }
            }));

            assert!(store.commit_durable_progress().is_err());

            let recovered = TimerCheckpoint::new(get_timer_check_path(root_path.as_str())).unwrap();
            assert_eq!(
                recovered.last_timer_queue_offset(),
                if checkpoint_may_advance { 7 } else { 0 },
                "unexpected checkpoint state after {failed_stage:?}"
            );
        }
    }

    #[tokio::test]
    async fn scheduler_shutdown_gracefully_waits_for_task() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root(root_dir.as_str());
        let timer_message_store = Arc::new(standalone_timer_store(config));

        assert!(timer_message_store.load());
        timer_message_store.start();
        assert!(timer_message_store.has_scheduler_handle());
        // Three Source and three Due workers, the checkpoint worker, the completion coordinator
        // and the scheduler tick.
        assert_eq!(timer_message_store.scheduler_task_count(), 9);

        let report = timer_message_store
            .shutdown_gracefully_with_report()
            .await
            .expect("timer scheduler shutdown should return report");

        assert!(report.is_healthy(), "{}", report.to_json());
        assert!(!timer_message_store.has_scheduler_handle());
        assert_eq!(timer_message_store.scheduler_task_count(), 0);
    }

    #[test]
    fn load_restores_timer_log_and_wheel_state() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = rust_v2_config_with_root(root_dir.as_str());
        let deliver_time_ms = 30_000;

        let timer_message_store = standalone_timer_store(config.clone());
        assert!(timer_message_store.load());

        let record = TimerLogRecord {
            deliver_time_ms,
            commit_log_offset: 11,
            size: 12,
            queue_offset: 13,
            prev_pos: EMPTY_TIMER_LOG_POS,
            magic: MAGIC_DEFAULT,
        };
        let log_offset = timer_message_store.append_timer_log(&record.encode()).unwrap();
        timer_message_store
            .put_timer_wheel_slot(deliver_time_ms, log_offset as i64, log_offset as i64, 1, MAGIC_DEFAULT)
            .unwrap();
        timer_message_store.shutdown();

        let reloaded_store = standalone_timer_store(config);
        assert!(reloaded_store.load());
        assert_eq!(
            reloaded_store.read_timer_log(log_offset, TimerLogRecord::SIZE).unwrap(),
            record.encode()
        );
        assert_eq!(reloaded_store.get_timer_wheel_slot(deliver_time_ms).unwrap().num, 1);
    }

    #[test]
    fn load_truncates_timer_log_tail_and_clears_invalid_wheel_slot() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = rust_v2_config_with_root(root_dir.as_str());
        let valid_time_ms = 10_000;
        let invalid_time_ms = 20_000;

        let timer_message_store = standalone_timer_store(config.clone());
        assert!(timer_message_store.load());
        let first_record = TimerLogRecord {
            deliver_time_ms: valid_time_ms,
            commit_log_offset: 1,
            size: 2,
            queue_offset: 3,
            prev_pos: EMPTY_TIMER_LOG_POS,
            magic: MAGIC_DEFAULT,
        };
        let second_record = TimerLogRecord {
            deliver_time_ms: valid_time_ms,
            commit_log_offset: 4,
            size: 5,
            queue_offset: 6,
            prev_pos: 0,
            magic: MAGIC_DEFAULT,
        };
        let first_offset = timer_message_store.append_timer_log(&first_record.encode()).unwrap();
        let second_offset = timer_message_store.append_timer_log(&second_record.encode()).unwrap();
        timer_message_store
            .put_timer_wheel_slot(
                valid_time_ms,
                first_offset as i64,
                second_offset as i64,
                2,
                MAGIC_DEFAULT,
            )
            .unwrap();
        timer_message_store.sync_last_read_time_ms();
        timer_message_store.shutdown();

        let timer_log = TimerLog::new(get_timer_log_path(root_dir.as_str()), config.mapped_file_size_timer_log);
        assert!(timer_log.load().unwrap());
        let tail_offset = timer_log.append(&first_record.encode()).unwrap();
        let timer_wheel = TimerWheel::new(
            get_timer_wheel_path(root_dir.as_str()),
            TIMER_WHEEL_TTL_DAY as usize * DAY_SECS as usize,
            config.timer_precision_ms,
        );
        timer_wheel.load().unwrap();
        timer_wheel
            .put_slot(
                invalid_time_ms,
                tail_offset as i64,
                tail_offset as i64,
                1,
                MAGIC_DEFAULT,
            )
            .unwrap();
        timer_wheel.flush().unwrap();

        let reloaded_store = standalone_timer_store(config);
        assert!(reloaded_store.load());
        assert_eq!(
            reloaded_store.timer_storage().unwrap().log_end().unwrap(),
            (TimerLogRecord::SIZE * 2) as u64
        );
        assert_eq!(reloaded_store.get_timer_wheel_slot(valid_time_ms).unwrap().num, 2);
        assert!(reloaded_store.get_timer_wheel_slot(invalid_time_ms).is_none());
    }

    #[test]
    fn sync_checkpoint_from_master_keeps_local_read_cursor_until_caught_up() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root(root_dir.as_str());
        let timer_message_store = standalone_timer_store(config);
        assert!(timer_message_store.load());
        let local_read_time = timer_message_store.curr_read_time_ms.load(Ordering::Relaxed);

        let mut data_version = rocketmq_protocol::protocol::data_version_facade::new_data_version();
        data_version.next_version_with(88);
        let snapshot = TimerCheckpointSnapshot::new(12_000, 34, 56, 78, data_version.clone());

        assert!(timer_message_store.sync_checkpoint_from_master(&snapshot).unwrap());
        assert_eq!(
            timer_message_store.curr_read_time_ms.load(Ordering::Relaxed),
            local_read_time
        );

        let checkpoint_guard = timer_message_store.timer_checkpoint.lock();
        let checkpoint = checkpoint_guard.as_ref().expect("checkpoint should exist");
        assert_eq!(checkpoint.last_read_time_ms(), local_read_time);
        assert_eq!(checkpoint.master_timer_queue_offset(), 78);
        assert_eq!(checkpoint.data_version(), data_version);

        drop(checkpoint_guard);
        let reloaded_checkpoint = TimerCheckpoint::new(get_timer_check_path(root_dir.as_str())).unwrap();
        assert_eq!(reloaded_checkpoint.last_read_time_ms(), local_read_time);
        assert_eq!(reloaded_checkpoint.master_timer_queue_offset(), 78);
        assert_eq!(reloaded_checkpoint.data_version(), data_version);
    }

    #[test]
    fn sync_checkpoint_from_master_waits_for_active_timer_mutations() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let timer_message_store = standalone_timer_store(config_with_root(root_dir.as_str()));
        assert!(timer_message_store.load());

        let snapshot = TimerCheckpointSnapshot::new(
            12_000,
            34,
            56,
            78,
            rocketmq_protocol::protocol::data_version_facade::new_data_version(),
        );
        timer_message_store.active_source_mutations.store(1, Ordering::Release);
        assert!(!timer_message_store.sync_checkpoint_from_master(&snapshot).unwrap());
        assert_ne!(
            timer_message_store
                .timer_checkpoint
                .lock()
                .as_ref()
                .expect("checkpoint")
                .master_timer_queue_offset(),
            78
        );
        timer_message_store.active_source_mutations.store(0, Ordering::Release);
        assert!(timer_message_store.sync_checkpoint_from_master(&snapshot).unwrap());
    }

    #[tokio::test]
    async fn sync_checkpoint_from_master_does_not_rebucket_pending_timer_messages() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        let local_read_time = timer_message_store.curr_read_time_ms.load(Ordering::Relaxed);
        let deliver_time_ms = (local_read_time as u64).saturating_add(60_000);
        let master_read_time_ms = local_read_time + 120_000;

        let mut data_version = rocketmq_protocol::protocol::data_version_facade::new_data_version();
        data_version.next_version_with(99);
        let snapshot = TimerCheckpointSnapshot::new(master_read_time_ms, 0, 0, 10, data_version);

        assert!(timer_message_store.sync_checkpoint_from_master(&snapshot).unwrap());
        assert!(store
            .put_message(build_timer_message(&real_topic, deliver_time_ms))
            .await
            .is_ok());
        store.reput_once().await;

        let indexed = timer_message_store.process_once().await;
        let expected_slot_time = timer_message_store.ceil_time_ms(deliver_time_ms as i64);

        assert_eq!(indexed, 1);
        assert_eq!(
            timer_message_store.curr_read_time_ms.load(Ordering::Relaxed),
            local_read_time
        );
        assert_eq!(
            timer_message_store
                .get_timer_wheel_slot(expected_slot_time)
                .unwrap()
                .num,
            1
        );
        assert!(timer_message_store.get_timer_wheel_slot(master_read_time_ms).is_none());
    }

    #[tokio::test]
    async fn process_once_indexes_timer_topic_messages_without_delivery_when_dequeue_disabled() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis() + 60_000;
        let put_result = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(put_result.is_ok());
        store.reput_once().await;

        let indexed = timer_message_store.process_once().await;
        let slot_time_ms = timer_message_store.ceil_time_ms(deliver_ms as i64);

        assert_eq!(indexed, 1);
        assert_eq!(timer_message_store.curr_queue_offset.load(Ordering::Relaxed), 1);
        assert_eq!(timer_message_store.get_timer_wheel_slot(slot_time_ms).unwrap().num, 1);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
    }

    #[tokio::test]
    async fn process_once_redelivers_due_timer_message_when_dequeue_enabled() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let put_result = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(put_result.is_ok());
        store.reput_once().await;

        let processed = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(processed, 2);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);
        let queue = store.find_consume_queue(&real_topic, 0).unwrap();
        let queue_unit = queue.read().get(0).unwrap();
        let delivered = store
            .look_stored_message_by_offset_with_size(queue_unit.pos, queue_unit.size)
            .unwrap();
        assert_eq!(delivered.topic(), &real_topic);
        assert_eq!(delivered.body.as_deref(), Some(&b"phase3-body"[..]));
        assert!(delivered.property(MessageConst::PROPERTY_TIMER_OUT_MS).is_none());
        assert!(delivered.property(MessageConst::PROPERTY_TIMER_ENQUEUE_MS).is_none());
        assert!(delivered.property(MessageConst::PROPERTY_TIMER_DEQUEUE_MS).is_none());
        assert!(delivered
            .property(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN)
            .is_some());
    }

    #[tokio::test]
    async fn process_once_does_not_redeliver_future_timer_message_before_due_time() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let deliver_ms = current_millis() + 60_000;
        let put_result = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(put_result.is_ok());
        store.reput_once().await;

        let processed = timer_message_store.process_once().await;
        let slot_time_ms = timer_message_store.ceil_time_ms(deliver_ms as i64);

        assert_eq!(processed, 1);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        assert_eq!(timer_message_store.get_timer_wheel_slot(slot_time_ms).unwrap().num, 1);
    }

    #[tokio::test]
    async fn process_once_restores_real_queue_and_removes_internal_routing_properties() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let put_result = store
            .put_message(build_timer_message_with_queue_id(&real_topic, 3, deliver_ms))
            .await;
        assert!(put_result.is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 2);
        store.reput_once().await;

        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 3), 1);
        let queue = store.find_consume_queue(&real_topic, 3).unwrap();
        let queue_unit = queue.read().get(0).unwrap();
        let delivered = store
            .look_stored_message_by_offset_with_size(queue_unit.pos, queue_unit.size)
            .unwrap();
        assert_eq!(delivered.topic(), &real_topic);
        assert_eq!(delivered.queue_id(), 3);
        assert!(delivered.property(MessageConst::PROPERTY_REAL_TOPIC).is_none());
        assert!(delivered.property(MessageConst::PROPERTY_REAL_QUEUE_ID).is_none());
        assert!(delivered.property(MessageConst::PROPERTY_TIMER_OUT_MS).is_none());
        assert!(delivered.property(MessageConst::PROPERTY_TIMER_ENQUEUE_MS).is_none());
        assert!(delivered.property(MessageConst::PROPERTY_TIMER_DEQUEUE_MS).is_none());
        assert!(delivered
            .property(MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN)
            .is_some());
    }

    #[tokio::test]
    async fn process_once_pauses_enqueue_after_role_change_when_master_progress_is_caught_up() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let first_deliver_ms = current_millis() + 60_000;
        assert!(store
            .put_message(build_timer_message(&real_topic, first_deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 1);
        timer_message_store.set_should_running_dequeue(false);

        let second_deliver_ms = current_millis() + 120_000;
        assert!(store
            .put_message(build_timer_message(&real_topic, second_deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;

        let paused = timer_message_store.process_once().await;

        assert_eq!(paused, 0);
        assert_eq!(timer_message_store.curr_queue_offset.load(Ordering::Relaxed), 1);
        let first_slot_time = timer_message_store.ceil_time_ms(first_deliver_ms as i64);
        let second_slot_time = timer_message_store.ceil_time_ms(second_deliver_ms as i64);
        assert_eq!(
            timer_message_store.get_timer_wheel_slot(first_slot_time).unwrap().num,
            1
        );
        assert!(timer_message_store.get_timer_wheel_slot(second_slot_time).is_none());
    }

    #[tokio::test]
    async fn process_once_resume_after_role_change_processes_pending_due_messages() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        let clock = Arc::new(ManualTimerClock::new(1_700_000_000_000));
        timer_message_store.set_clock(clock.clone());
        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let first_deliver_ms = clock.wall_time_ms() as u64 - 2_000;
        assert!(store
            .put_message(build_timer_message(&real_topic, first_deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 2);
        store.reput_once().await;
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);

        timer_message_store.set_should_running_dequeue(false);
        let second_deliver_ms = clock.wall_time_ms() as u64 - 1_000;
        assert!(store
            .put_message(build_timer_message(&real_topic, second_deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 0);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);

        timer_message_store.set_should_running_dequeue(true);
        let resumed_indexed = timer_message_store.process_once().await;
        clock.advance(timer_message_store.precision_ms());
        let resumed_delivered = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(resumed_indexed, 1);
        assert_eq!(resumed_delivered, 1);
        assert_eq!(timer_message_store.curr_queue_offset.load(Ordering::Relaxed), 2);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 2);
    }

    #[test]
    fn set_should_running_dequeue_clamps_future_read_cursor_on_resume() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let timer_message_store = standalone_timer_store(config_with_root(root_dir.as_str()));

        assert!(timer_message_store.load());
        let now_floor = timer_message_store.floor_time_ms(current_millis() as i64);
        let future_read_time = now_floor + timer_message_store.precision_ms() * 120;
        {
            let checkpoint_guard = timer_message_store.timer_checkpoint.lock();
            let checkpoint = checkpoint_guard.as_ref().unwrap();
            checkpoint.set_last_read_time_ms(future_read_time);
            checkpoint.flush().unwrap();
        }

        timer_message_store.set_should_running_dequeue(true);

        let restored_read_time = timer_message_store.curr_read_time_ms.load(Ordering::Relaxed);
        let now_after_resume = timer_message_store.floor_time_ms(current_millis() as i64);
        assert!(restored_read_time >= now_floor);
        assert!(restored_read_time <= now_after_resume);
        assert!(restored_read_time < future_read_time);
    }

    #[test]
    fn role_change_fences_a_stale_delivery_epoch() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let timer_store = standalone_timer_store(config_with_root(root_dir.as_str()));
        assert!(timer_store.load());

        timer_store.set_should_running_dequeue(true);
        let captured_epoch = timer_store
            .role_state
            .capture_delivery_epoch()
            .expect("active delivery epoch");
        timer_store.set_should_running_dequeue(false);

        assert!(!timer_store.role_state.is_current_delivery_epoch(captured_epoch));
        assert!(!timer_store.is_should_running_dequeue());
    }

    #[tokio::test]
    async fn process_once_delete_tombstone_skips_matching_timer_message_delivery() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let unique_key = "delete-me";
        let mut timer_message = build_timer_message(&real_topic, deliver_ms);
        timer_message
            .message_mut()
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, unique_key)
            .unwrap();
        assert!(store.put_message(timer_message).await.is_ok());
        assert!(store
            .put_message(build_delete_timer_message(&real_topic, unique_key, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;

        let processed = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(processed, 4);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        let slot_time = timer_message_store.curr_read_time_ms.load(Ordering::Relaxed);
        assert!(timer_message_store
            .get_timer_wheel_slot(slot_time)
            .is_none_or(|slot| slot.num == 0));
    }

    #[tokio::test]
    async fn process_once_delete_tombstone_only_cancels_matching_unique_key() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let mut deleted_message = build_timer_message(&real_topic, deliver_ms);
        deleted_message
            .message_mut()
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "deleted-key")
            .unwrap();
        assert!(store.put_message(deleted_message).await.is_ok());

        let mut survivor_message = build_timer_message(&real_topic, deliver_ms);
        survivor_message
            .message_mut()
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "survivor-key")
            .unwrap();
        assert!(store.put_message(survivor_message).await.is_ok());

        assert!(store
            .put_message(build_delete_timer_message(&real_topic, "deleted-key", deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;

        let processed = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(processed, 6);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);
    }

    #[tokio::test]
    async fn due_stage_keeps_delivering_while_timer_sources_stay_ahead_of_enqueue() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());
        let clock = Arc::new(ManualTimerClock::new(1_700_000_000_000));
        timer_message_store.set_clock(clock.clone());
        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let epoch = timer_message_store
            .capture_delivery_epoch()
            .expect("active delivery epoch");
        for _ in 0..2 {
            let deliver_ms = clock.wall_time_ms() as u64 - 2_000;
            assert!(store
                .put_message(build_timer_message(&real_topic, deliver_ms))
                .await
                .is_ok());
        }
        store.reput_once().await;

        // Each pass indexes one source while another one arrives, so the Timer CQ never stops
        // growing ahead of the enqueue cursor, as under steady production traffic.
        let mut delivered = 0usize;
        for _ in 0..3 {
            assert_eq!(timer_message_store.process_enqueue_stage(1), 1);
            clock.advance(timer_message_store.precision_ms());
            let deliver_ms = clock.wall_time_ms() as u64 - 2_000;
            assert!(store
                .put_message(build_timer_message(&real_topic, deliver_ms))
                .await
                .is_ok());
            store.reput_once().await;
            assert!(
                timer_message_store.curr_queue_offset.load(Ordering::Acquire)
                    < timer_message_store.timer_queue_high_watermark().expect("Timer CQ")
            );
            delivered += timer_message_store.process_due_stage(16, epoch).await;
        }
        store.reput_once().await;

        assert_eq!(delivered, 3);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 3);
    }

    #[tokio::test]
    async fn due_stage_keeps_a_slot_until_recalls_visible_before_it_ended_are_indexed() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());
        let clock = Arc::new(ManualTimerClock::new(1_700_000_000_000));
        timer_message_store.set_clock(clock.clone());
        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let epoch = timer_message_store
            .capture_delivery_epoch()
            .expect("active delivery epoch");
        let deliver_ms = clock.wall_time_ms() as u64 + 500;
        let unique_key = "recall-before-due";
        let mut target = build_timer_message(&real_topic, deliver_ms);
        target
            .message_mut()
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, unique_key)
            .unwrap();
        assert!(store.put_message(target).await.is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_enqueue_stage(16), 1);

        // The Recall is visible before the target slot ends, but is not indexed yet when the
        // slot becomes due.
        assert!(store
            .put_message(build_delete_timer_message(&real_topic, unique_key, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        clock.advance(2_500);
        assert_eq!(timer_message_store.process_due_stage(16, epoch).await, 0);

        assert_eq!(timer_message_store.process_enqueue_stage(16), 1);
        timer_message_store.process_due_stage(16, epoch).await;
        store.reput_once().await;

        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        let slot_time_ms = timer_message_store.ceil_time_ms(deliver_ms as i64);
        assert!(timer_message_store
            .get_timer_wheel_slot(slot_time_ms)
            .is_none_or(|slot| slot.num == 0));
    }

    #[tokio::test]
    async fn recall_cross_batch_scans_the_complete_slot_before_delivery() {
        for tombstone_position in [2usize, 10, 100] {
            let temp_dir = tempdir().unwrap();
            let root_dir = temp_dir.path().to_string_lossy().to_string();
            let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
            let (mut store, timer_store, real_topic) = build_store_with_timer_and_config(config);
            assert!(initialize_and_load(&mut store).await);
            let deliver_ms = current_millis().saturating_sub(2_000);

            let mut target = build_timer_message(&real_topic, deliver_ms);
            target
                .message_mut()
                .put_property(
                    MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                    "cross-batch-target",
                )
                .unwrap();
            assert!(store.put_message(target).await.is_ok());

            for filler_index in 1..tombstone_position - 1 {
                let mut filler = build_timer_message(&real_topic, deliver_ms);
                filler
                    .message_mut()
                    .put_property(
                        MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                        format!("filler-{filler_index}"),
                    )
                    .unwrap();
                assert!(store.put_message(filler).await.is_ok());
            }
            assert!(store
                .put_message(build_java_delete_timer_message(
                    &real_topic,
                    "cross-batch-target",
                    deliver_ms,
                ))
                .await
                .is_ok());
            store.reput_once().await;

            timer_store.set_should_running_dequeue(true);
            let _ = timer_store.process_once().await;
            store.reput_once().await;

            assert_eq!(
                store.get_max_offset_in_queue(&real_topic, 0),
                0,
                "target was delivered before tombstone at slot position {tombstone_position}"
            );
        }
    }

    #[tokio::test]
    async fn restart_in_the_middle_of_a_slot_keeps_the_tombstone_it_already_processed() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
        let (mut store, timer_store, real_topic) = build_store_with_timer_and_config(config.clone());
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);

        assert!(store
            .put_message(build_java_delete_timer_message(
                &real_topic,
                "restart-recall-target",
                deliver_ms,
            ))
            .await
            .is_ok());
        let mut target = build_timer_message(&real_topic, deliver_ms);
        target
            .message_mut()
            .put_property(
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                "restart-recall-target",
            )
            .unwrap();
        assert!(store.put_message(target).await.is_ok());
        store.reput_once().await;

        timer_store.set_should_running_dequeue(true);
        assert_eq!(timer_store.process_once().await, 3);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        drop(timer_store);
        store.shutdown().await;
        drop(store);

        let (mut reloaded, reloaded_timer, _) = build_store_with_timer_and_config(config);
        assert!(initialize_and_load(&mut reloaded).await);
        reloaded_timer.set_should_running_dequeue(true);
        // The tombstone was processed before the checkpoint that left the slot half drained.
        // Restart resumes after it, and the rebuilt plan still cancels its target.
        assert_eq!(reloaded_timer.process_once().await, 1);
        assert_eq!(reloaded_timer.process_once().await, 0);
        reloaded.reput_once().await;
        assert_eq!(reloaded.get_max_offset_in_queue(&real_topic, 0), 0);
    }

    #[tokio::test]
    async fn records_reaching_a_half_drained_slot_keep_its_processed_tombstones() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
        let (mut store, timer_store, real_topic) = build_store_with_timer_and_config(config);
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);
        assert!(store
            .put_message(build_java_delete_timer_message(
                &real_topic,
                "late-recall-target",
                deliver_ms,
            ))
            .await
            .is_ok());
        assert!(store
            .put_message(build_timer_message(&real_topic, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        timer_store.set_should_running_dequeue(true);
        // The tombstone is processed first and leaves the slot half drained.
        assert_eq!(timer_store.process_once().await, 3);

        // The recalled message reaches the Timer topic only now, as a rolled message does, and
        // joins the slot that is being drained.
        let mut target = build_timer_message(&real_topic, deliver_ms);
        target
            .message_mut()
            .put_property(
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                "late-recall-target",
            )
            .unwrap();
        assert!(store.put_message(target).await.is_ok());
        store.reput_once().await;
        assert_eq!(timer_store.process_once().await, 2);
        assert_eq!(timer_store.process_once().await, 1);
        store.reput_once().await;
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);
    }

    #[tokio::test]
    async fn checkpoint_commits_a_half_drained_slot_with_its_processed_count() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
        let (mut store, timer_store, real_topic) = build_store_with_timer_and_config(config);
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);
        for _ in 0..3 {
            assert!(store
                .put_message(build_timer_message(&real_topic, deliver_ms))
                .await
                .is_ok());
        }
        store.reput_once().await;
        timer_store.set_should_running_dequeue(true);
        assert_eq!(timer_store.process_once().await, 4);

        let read_slot_ms = timer_store.curr_read_time_ms.load(Ordering::Acquire);
        let remaining = timer_store.get_timer_wheel_slot(read_slot_ms).unwrap();
        assert_eq!(remaining.num, 2);
        assert!(timer_store.commit_durable_progress().unwrap());
        assert_eq!(
            timer_store.timer_checkpoint.lock().as_ref().unwrap().drain_cursor(),
            (slot_drain_generation(remaining), 0, 1)
        );
    }

    #[tokio::test]
    async fn restart_past_the_wheel_window_leaves_the_half_drained_slot_behind() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
        let (mut store, timer_store, real_topic) = build_store_with_timer_and_config(config.clone());
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);
        for _ in 0..3 {
            assert!(store
                .put_message(build_timer_message(&real_topic, deliver_ms))
                .await
                .is_ok());
        }
        store.reput_once().await;
        timer_store.set_should_running_dequeue(true);
        assert_eq!(timer_store.process_once().await, 4);
        let half_drained_slot_ms = timer_store.curr_read_time_ms.load(Ordering::Acquire);
        drop(timer_store);
        store.shutdown().await;
        drop(store);

        // Recovery moves the read cursor to the start of the wheel window, past the slot the
        // checkpoint left half drained.
        let restart_ms = half_drained_slot_ms + i64::from(TIMER_WHEEL_TTL_DAY + 1) * i64::from(DAY_SECS) * 1_000;
        let (mut reloaded, reloaded_timer, _) = build_store_with_timer_and_config(config.clone());
        reloaded_timer.set_clock(Arc::new(ManualTimerClock::new(restart_ms)));
        assert!(initialize_and_load(&mut reloaded).await);
        assert!(reloaded_timer.curr_read_time_ms.load(Ordering::Acquire) > half_drained_slot_ms);
        assert!(reloaded_timer.slot_drains.lock().is_empty());
        assert!(reloaded_timer.commit_durable_progress().unwrap());
        drop(reloaded_timer);
        reloaded.shutdown().await;
        drop(reloaded);

        let (mut restarted, restarted_timer, _) = build_store_with_timer_and_config(config);
        restarted_timer.set_clock(Arc::new(ManualTimerClock::new(restart_ms)));
        assert!(initialize_and_load(&mut restarted).await);
    }

    #[tokio::test]
    async fn pipeline_batches_stay_pending_until_the_pipeline_checkpoint() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_store, real_topic) = build_store_with_timer(root_dir.as_str());
        assert!(initialize_and_load(&mut store).await);
        for delay_ms in [60_000, 61_000, 62_000] {
            assert!(store
                .put_message(build_timer_message(&real_topic, current_millis() + delay_ms))
                .await
                .is_ok());
        }
        store.reput_once().await;
        let commits = Arc::new(AtomicUsize::new(0));
        let commits_for_hook = Arc::clone(&commits);
        *timer_store.persistence_observer.lock() = Some(Arc::new(move |stage| {
            if stage == PersistenceStage::AfterCheckpoint {
                commits_for_hook.fetch_add(1, Ordering::AcqRel);
            }
            Ok(())
        }));

        assert_eq!(
            timer_store.process_pipeline_enqueue_stage(16).await.unwrap(),
            (3, false)
        );
        assert_eq!(commits.load(Ordering::Acquire), 0);
        assert!(timer_store.process_pipeline_checkpoint().await.unwrap());
        assert_eq!(commits.load(Ordering::Acquire), 1);
        // Nothing changed since, so the next checkpoint has nothing to write.
        assert!(timer_store.process_pipeline_checkpoint().await.unwrap());
        assert_eq!(commits.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn hot_slot_with_fifty_percent_recall_delivers_only_survivors() {
        const MESSAGE_COUNT: usize = 100;

        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_store, real_topic) = build_store_with_timer(root_dir.as_str());
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);

        for index in 0..MESSAGE_COUNT {
            let unique_key = format!("recall-half-{index}");
            let mut message = build_timer_message(&real_topic, deliver_ms);
            message
                .message_mut()
                .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, unique_key)
                .unwrap();
            assert!(store.put_message(message).await.is_ok());
        }
        for index in 0..MESSAGE_COUNT / 2 {
            assert!(store
                .put_message(build_java_delete_timer_message(
                    &real_topic,
                    format!("recall-half-{index}").as_str(),
                    deliver_ms,
                ))
                .await
                .is_ok());
        }
        store.reput_once().await;

        timer_store.set_should_running_dequeue(true);
        let mut processed = 0usize;
        loop {
            let processed_now = timer_store.process_once().await;
            if processed_now == 0 {
                break;
            }
            processed += processed_now;
        }
        assert_eq!(processed, (MESSAGE_COUNT + MESSAGE_COUNT / 2) * 2);
        store.reput_once().await;

        assert_eq!(
            store.get_max_offset_in_queue(&real_topic, 0),
            (MESSAGE_COUNT / 2) as i64
        );
        assert_eq!(
            timer_store.storage_metrics_snapshot().hot_slot_scanned_records,
            (MESSAGE_COUNT + MESSAGE_COUNT / 2) as u64
        );
    }

    #[tokio::test]
    async fn restart_recovers_indexed_due_timer_message_from_persisted_wheel() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let put_result = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(put_result.is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 1);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        drop(timer_message_store);
        store.shutdown().await;
        drop(store);

        let (mut reloaded_store, reloaded_timer_message_store, reloaded_topic) =
            build_store_with_timer(root_dir.as_str());
        assert_eq!(reloaded_topic, real_topic);
        assert!(initialize_and_load(&mut reloaded_store).await);
        reloaded_timer_message_store.set_should_running_dequeue(true);

        let delivered = reloaded_timer_message_store.process_once().await;
        reloaded_store.reput_once().await;

        assert_eq!(delivered, 1);
        assert_eq!(
            reloaded_timer_message_store.curr_queue_offset.load(Ordering::Relaxed),
            1
        );
        assert_eq!(reloaded_store.get_max_offset_in_queue(&real_topic, 0), 1);
    }

    #[tokio::test]
    async fn restart_allows_duplicate_delivery_when_checkpoint_lags_after_delivery() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) =
            build_store_with_timer_and_config(rust_v2_config_with_root(root_dir.as_str()));

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let put_result = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(put_result.is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 2);
        store.reput_once().await;
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);
        drop(timer_message_store);
        store.shutdown().await;
        drop(store);

        let checkpoint = TimerCheckpoint::new(get_timer_check_path(root_dir.as_str())).unwrap();
        checkpoint.set_last_timer_queue_offset(0);
        checkpoint.set_master_timer_queue_offset(0);
        checkpoint.flush().unwrap();

        let (mut reloaded_store, reloaded_timer_message_store, reloaded_topic) =
            build_store_with_timer_and_config(rust_v2_config_with_root(root_dir.as_str()));
        assert_eq!(reloaded_topic, real_topic);
        assert!(initialize_and_load(&mut reloaded_store).await);
        reloaded_timer_message_store.set_should_running_dequeue(true);
        let restart_clock = Arc::new(ManualTimerClock::new(
            reloaded_timer_message_store.curr_read_time_ms.load(Ordering::Relaxed)
                + reloaded_timer_message_store.precision_ms() * 2,
        ));
        reloaded_timer_message_store.set_clock(restart_clock);

        let reprocessed = reloaded_timer_message_store.process_once().await;
        reloaded_store.reput_once().await;

        assert_eq!(reprocessed, 2);
        assert_eq!(reloaded_store.get_max_offset_in_queue(&real_topic, 0), 2);
    }

    #[tokio::test]
    async fn restart_rebuilds_committed_timer_wheel_from_segmented_log() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) =
            build_store_with_timer_and_config(rust_v2_config_with_root(root_dir.as_str()));

        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis() + 60_000;
        assert!(store
            .put_message(build_timer_message(&real_topic, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 1);
        timer_message_store.sync_last_read_time_ms();
        timer_message_store.sync_last_read_time_ms();
        drop(timer_message_store);
        store.shutdown().await;
        drop(store);

        let wheel_directory = PathBuf::from(format!("{}.v2", get_timer_wheel_path(root_dir.as_str())));
        for copy in ["pages.a", "pages.b"] {
            OpenOptions::new()
                .write(true)
                .open(wheel_directory.join(copy))
                .unwrap()
                .set_len(0)
                .unwrap();
        }

        let (mut reloaded_store, reloaded_timer_message_store, _) =
            build_store_with_timer_and_config(rust_v2_config_with_root(root_dir.as_str()));
        assert!(initialize_and_load(&mut reloaded_store).await);
        let metrics = reloaded_timer_message_store.storage_metrics_snapshot();
        let rebuilt_slot = reloaded_timer_message_store
            .get_timer_wheel_slot(reloaded_timer_message_store.ceil_time_ms(deliver_ms as i64))
            .unwrap_or_else(|| panic!("pending timer slot should be rebuilt; metrics={metrics:?}"));
        assert_eq!(rebuilt_slot.num, 1);
        assert!(metrics.recovery_replay_records >= 1);
        assert!(metrics.wheel_repair_pages >= 1);
    }

    #[tokio::test]
    async fn load_revises_checkpoint_queue_offset_to_timer_queue_max() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis() + 60_000;
        let put_result = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(put_result.is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 1);
        drop(timer_message_store);
        store.shutdown().await;
        drop(store);

        let checkpoint = TimerCheckpoint::new(get_timer_check_path(root_dir.as_str())).unwrap();
        checkpoint.set_last_timer_queue_offset(99);
        checkpoint.set_master_timer_queue_offset(99);
        checkpoint.flush().unwrap();

        let (mut reloaded_store, reloaded_timer_message_store, _) = build_store_with_timer(root_dir.as_str());
        assert!(initialize_and_load(&mut reloaded_store).await);
        assert_eq!(
            reloaded_timer_message_store.curr_queue_offset.load(Ordering::Relaxed),
            1
        );
    }

    #[tokio::test]
    async fn process_once_limits_enqueue_work_per_tick() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config);

        assert!(initialize_and_load(&mut store).await);
        let first_put = store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await;
        assert!(first_put.is_ok());
        let second_put = store
            .put_message(build_timer_message(&real_topic, current_millis() + 61_000))
            .await;
        assert!(second_put.is_ok());
        store.reput_once().await;

        let first_tick = timer_message_store.process_once().await;
        let second_tick = timer_message_store.process_once().await;

        assert_eq!(first_tick, 1);
        assert_eq!(timer_message_store.curr_queue_offset.load(Ordering::Relaxed), 2);
        assert_eq!(second_tick, 1);
    }

    #[tokio::test]
    async fn enqueue_batches_link_slot_chains_within_and_across_batches() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) =
            build_store_with_timer_and_config(rust_v2_config_with_root(root_dir.as_str()));

        assert!(initialize_and_load(&mut store).await);
        // Whole seconds, so the slot time (the deadline rounded up to the precision) is the
        // deadline itself.
        let hot_deliver_ms = (current_millis() / 1_000 + 60) * 1_000;
        let other_deliver_ms = hot_deliver_ms + 5_000;
        for deliver_ms in [hot_deliver_ms, other_deliver_ms, hot_deliver_ms, hot_deliver_ms] {
            assert!(store
                .put_message(build_timer_message(&real_topic, deliver_ms))
                .await
                .is_ok());
        }
        store.reput_once().await;

        // The second batch links its first record to the first batch through the wheel, and its
        // second record to its first through the plan.
        assert_eq!(timer_message_store.process_enqueue_stage(2), 2);
        assert_eq!(timer_message_store.process_enqueue_stage(16), 2);
        assert_eq!(timer_message_store.curr_queue_offset.load(Ordering::Relaxed), 4);

        let record_size = TimerLogRecord::SIZE as i64;
        let hot_slot = timer_message_store.get_timer_wheel_slot(hot_deliver_ms as i64).unwrap();
        assert_eq!(
            (hot_slot.num, hot_slot.first_pos, hot_slot.last_pos),
            (3, 0, 3 * record_size)
        );
        let other_slot = timer_message_store
            .get_timer_wheel_slot(other_deliver_ms as i64)
            .unwrap();
        assert_eq!(
            (other_slot.num, other_slot.first_pos, other_slot.last_pos),
            (1, record_size, record_size)
        );
        let hot_chain =
            TimerMessageStore::load_slot_entries(&timer_message_store.timer_storage().unwrap(), hot_slot).unwrap();
        assert_eq!(
            hot_chain.iter().map(|entry| entry.position).collect::<Vec<_>>(),
            vec![0, 2 * record_size, 3 * record_size]
        );
        assert_eq!(
            hot_chain
                .iter()
                .map(|entry| entry.record.queue_offset)
                .collect::<Vec<_>>(),
            vec![0, 2, 3]
        );
    }

    #[tokio::test]
    async fn process_once_limits_delivery_work_per_tick_for_hot_slot() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_and_limits(root_dir.as_str(), 1, 1, 1);
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config);

        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);
        let first_put = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(first_put.is_ok());
        let second_put = store.put_message(build_timer_message(&real_topic, deliver_ms)).await;
        assert!(second_put.is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 1);
        assert_eq!(timer_message_store.process_once().await, 1);
        let hot_slot_time = timer_message_store.curr_read_time_ms.load(Ordering::Relaxed);
        timer_message_store.set_should_running_dequeue(true);

        let first_delivery_tick = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(first_delivery_tick, 1);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);
        let remaining_timer_messages = occupied_slots(&timer_message_store)
            .into_iter()
            .map(|slot| slot.num.max(0))
            .sum::<i32>();
        assert_eq!(remaining_timer_messages, 1);

        let second_delivery_tick = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(second_delivery_tick, 1);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 2);
        assert!(timer_message_store
            .get_timer_wheel_slot(hot_slot_time)
            .is_none_or(|slot| slot.num == 0));
    }

    #[tokio::test]
    async fn process_once_rolls_far_future_timer_message_into_near_window_slot() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_precision_and_roll_window(root_dir.as_str(), 1_000, 4);
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config);

        assert!(initialize_and_load(&mut store).await);
        let now_floor = timer_message_store.floor_time_ms(current_millis() as i64);
        let deliver_ms = (now_floor + 20_000) as u64;
        assert!(store
            .put_message(build_timer_message(&real_topic, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 1);

        let original_slot_time = timer_message_store.ceil_time_ms(deliver_ms as i64);
        let active_slots = occupied_slots(&timer_message_store)
            .into_iter()
            .filter(|slot| slot.num > 0)
            .collect::<Vec<_>>();
        assert_eq!(active_slots.len(), 1);

        let slot = active_slots[0];
        let rolled_slot_time = slot.time_ms;
        let entries =
            TimerMessageStore::load_slot_entries(&timer_message_store.timer_storage().unwrap(), slot).unwrap();
        let now_after_process = timer_message_store.floor_time_ms(current_millis() as i64);

        assert!(timer_message_store.get_timer_wheel_slot(original_slot_time).is_none());
        assert_eq!(slot.num, 1);
        assert_eq!(entries.len(), 1);
        assert_ne!(entries[0].record.magic & MAGIC_ROLL, 0);
        assert!(rolled_slot_time >= now_floor + timer_message_store.timer_roll_window_ms());
        assert!(rolled_slot_time <= now_after_process + timer_message_store.timer_roll_window_ms());
        assert!(rolled_slot_time < original_slot_time);
        assert_eq!(entries[0].record.deliver_time_ms, rolled_slot_time);
    }

    #[tokio::test]
    async fn process_once_clamps_future_read_cursor_when_clock_moves_backward() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_root_precision_and_roll_window(root_dir.as_str(), 1_000, 60);
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config);

        assert!(initialize_and_load(&mut store).await);
        let now_floor = timer_message_store.floor_time_ms(current_millis() as i64);
        timer_message_store
            .curr_read_time_ms
            .store(now_floor + 10_000, Ordering::Relaxed);

        let deliver_ms = (now_floor + 2_000) as u64;
        assert!(store
            .put_message(build_timer_message(&real_topic, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 1);

        let slot = timer_message_store
            .get_timer_wheel_slot(timer_message_store.ceil_time_ms(deliver_ms as i64))
            .unwrap();
        let entries =
            TimerMessageStore::load_slot_entries(&timer_message_store.timer_storage().unwrap(), slot).unwrap();

        assert_eq!(
            entries[0].record.deliver_time_ms,
            timer_message_store.ceil_time_ms(deliver_ms as i64)
        );
    }

    #[tokio::test]
    async fn process_once_rolls_due_message_back_to_timer_topic_with_tracking_properties() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = in_rust_v2(config_with_root_precision_and_roll_window(root_dir.as_str(), 100, 4));
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config);

        let clock = Arc::new(ManualTimerClock::new(1_700_000_000_000));
        timer_message_store.set_clock(clock.clone());
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = clock.wall_time_ms() as u64 + 3_000;
        assert!(store
            .put_message(build_timer_message(&real_topic, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 1);

        timer_message_store.set_should_running_dequeue(true);
        clock.advance(500);

        let processed = timer_message_store.process_once().await;
        store.reput_once().await;

        assert_eq!(processed, 1);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 0);
        assert_eq!(
            timer_message_store.timer_storage().unwrap().log_end().unwrap(),
            TimerLogRecord::SIZE as u64
        );
        assert_eq!(
            store.get_max_offset_in_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0),
            2
        );
        let timer_queue = store
            .find_consume_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0)
            .unwrap();
        let rolled_queue_unit = timer_queue.read().get(1).unwrap();
        let rolled_message = store
            .look_stored_message_by_offset_with_size(rolled_queue_unit.pos, rolled_queue_unit.size)
            .unwrap();
        assert_eq!(rolled_message.topic().as_str(), TIMER_TOPIC);
        assert_eq!(
            rolled_message.property(MessageConst::PROPERTY_TIMER_ROLL_TIMES),
            Some("1")
        );
        assert!(rolled_message
            .property(MessageConst::PROPERTY_TIMER_ENQUEUE_MS)
            .is_some());
        assert!(rolled_message
            .property(MessageConst::PROPERTY_TIMER_DEQUEUE_MS)
            .is_some());
    }

    #[tokio::test]
    async fn process_once_reports_enqueue_tps_after_indexing_timer_messages() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        assert!(store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await
            .is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 1);
        assert!(timer_message_store.get_enqueue_tps() > 0.0);
    }

    #[tokio::test]
    async fn enqueue_behind_reports_how_long_the_last_source_waited() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 0);
        let put = store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await;
        let store_timestamp = put.append_message_result().unwrap().store_timestamp;
        store.reput_once().await;

        let clock = Arc::new(ManualTimerClock::new(store_timestamp + 5_500));
        timer_message_store.set_clock(clock.clone());
        assert_eq!(timer_message_store.process_once().await, 1);

        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 5_500);
        assert_eq!(timer_message_store.get_enqueue_behind(), 5);

        // The wait was measured at the read, so it does not grow while the read is still recent.
        clock.advance(1_200);
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 5_500);

        // A query clock behind the read time means the clock moved back.
        timer_message_store.set_clock(Arc::new(ManualTimerClock::new(store_timestamp + 1_000)));
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 0);
        timer_message_store.set_clock(clock.clone());

        clock.advance(800);
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 0);
        assert_eq!(timer_message_store.get_enqueue_behind(), 0);
    }

    #[tokio::test]
    async fn enqueue_behind_is_never_negative_when_the_clock_moves_back() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        let put = store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await;
        let store_timestamp = put.append_message_result().unwrap().store_timestamp;
        store.reput_once().await;

        // The clock is behind the store time of the source when the source is read.
        timer_message_store.set_clock(Arc::new(ManualTimerClock::new(store_timestamp - 1_000)));
        assert_eq!(timer_message_store.process_once().await, 1);
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 0);

        // The read time is now in the future.
        timer_message_store.set_clock(Arc::new(ManualTimerClock::new(store_timestamp - 5_000)));
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 0);
        assert_eq!(timer_message_store.get_enqueue_behind(), 0);
        // The negative wait seen at the read stays zero once the clock catches up.
        timer_message_store.set_clock(Arc::new(ManualTimerClock::new(store_timestamp + 500)));
        assert_eq!(timer_message_store.get_enqueue_behind_millis(), 0);
    }

    #[tokio::test]
    async fn process_once_reports_dequeue_tps_after_redelivery() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        assert!(store
            .put_message(build_timer_message(&real_topic, current_millis().saturating_sub(2_000)))
            .await
            .is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 2);
        assert!(timer_message_store.get_dequeue_tps() > 0.0);
    }

    #[tokio::test]
    async fn get_runtime_info_reports_timer_topic_backlog_distribution() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        assert!(store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await
            .is_ok());
        assert!(store
            .put_message(build_timer_message(&real_topic, current_millis() + 120_000))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 2);

        let runtime_info = store.get_runtime_info();
        let topic_distribution: HashMap<String, i64> =
            serde_json::from_str(runtime_info.get("timerTopicBacklogDistribution").unwrap()).unwrap();
        let timer_backlog_distribution: HashMap<String, i64> =
            serde_json::from_str(runtime_info.get("timerBacklogDistribution").unwrap()).unwrap();

        assert_eq!(topic_distribution.get(real_topic.as_str()).copied(), Some(2));
        assert_eq!(timer_backlog_distribution.values().sum::<i64>(), 2);
    }

    #[tokio::test]
    async fn load_with_metrics_check_enabled_revises_small_topic_metrics() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_metrics_check(root_dir.as_str(), 10);
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config.clone());

        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis() + 60_000;
        let unique_key = "revise-key";
        let mut timer_message = build_timer_message(&real_topic, deliver_ms);
        timer_message
            .message_mut()
            .put_property(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, unique_key)
            .unwrap();
        assert!(store.put_message(timer_message).await.is_ok());
        assert!(store
            .put_message(build_delete_timer_message(&real_topic, unique_key, deliver_ms))
            .await
            .is_ok());
        store.reput_once().await;
        assert_eq!(timer_message_store.process_once().await, 2);
        assert_eq!(timer_message_store.timer_metrics.get_timing_count(&real_topic), 1);
        drop(timer_message_store);
        store.shutdown().await;
        drop(store);

        let (mut reloaded_store, reloaded_timer_message_store, _) = build_store_with_timer_and_config(config);
        assert!(initialize_and_load(&mut reloaded_store).await);

        assert_eq!(
            reloaded_timer_message_store.timer_metrics.get_timing_count(&real_topic),
            0
        );
    }

    #[tokio::test]
    async fn metric_revision_leaves_unindexed_sources_to_indexing() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let config = config_with_metrics_check(root_dir.as_str(), 10);
        let (mut store, timer_message_store, real_topic) = build_store_with_timer_and_config(config.clone());
        assert!(initialize_and_load(&mut store).await);
        assert!(store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await
            .is_ok());
        // The message reaches the Timer CQ but is not indexed before the restart.
        store.reput_once().await;
        drop(timer_message_store);
        store.shutdown().await;
        drop(store);

        let (mut reloaded_store, reloaded_timer_message_store, _) = build_store_with_timer_and_config(config);
        assert!(initialize_and_load(&mut reloaded_store).await);
        assert_eq!(reloaded_timer_message_store.process_once().await, 1);
        assert_eq!(
            reloaded_timer_message_store.timer_metrics.get_timing_count(&real_topic),
            1
        );
    }

    #[tokio::test]
    async fn timer_processor_does_not_touch_non_timer_messages() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());

        assert!(initialize_and_load(&mut store).await);
        timer_message_store.set_should_running_dequeue(true);
        let mut msg = test_append(real_topic.clone());
        msg.message_mut().set_body(Some(Bytes::from_static(b"ordinary-body")));

        let put_result = store.put_message(msg).await;
        assert!(put_result.is_ok());
        store.reput_once().await;

        assert_eq!(timer_message_store.process_once().await, 0);
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 1);
    }

    /// Rejects the writes of messages whose body is `busy` while `busy` is set, as a full page
    /// cache would.
    struct RejectBusyBodies {
        busy: Arc<AtomicBool>,
    }

    impl PutMessageHook for RejectBusyBodies {
        fn hook_name(&self) -> &'static str {
            "reject-busy-bodies"
        }

        fn execute_before_put_message(&self, msg: &mut AppendMessage) -> Option<PutMessageResult> {
            (self.busy.load(Ordering::Acquire) && msg.message().get_body().is_some_and(|body| body.as_ref() == b"busy"))
                .then(|| PutMessageResult::new_default(PutMessageStatus::OsPageCacheBusy))
        }
    }

    #[tokio::test]
    async fn a_rejected_delivery_ends_the_slot_prefix_while_later_writes_land() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());
        assert!(initialize_and_load(&mut store).await);
        let deliver_ms = current_millis().saturating_sub(2_000);
        for body in [&b"first"[..], b"busy", b"last"] {
            let mut message = build_timer_message(&real_topic, deliver_ms);
            message.message_mut().set_body(Some(Bytes::copy_from_slice(body)));
            assert!(store.put_message(message).await.is_ok());
        }
        store.reput_once().await;
        let busy = Arc::new(AtomicBool::new(true));
        MessageStoreEngine::set_put_message_hook(
            &mut store,
            Arc::new(RejectBusyBodies {
                busy: Arc::clone(&busy),
            }),
        );
        timer_message_store.set_should_running_dequeue(true);

        // The three sources are indexed and their writes start together. Only the first one
        // counts: the slot stops at the rejected write, although the write behind it lands.
        assert_eq!(timer_message_store.process_once().await, 3 + 1);
        store.reput_once().await;
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 2);
        let read_slot_ms = timer_message_store.curr_read_time_ms.load(Ordering::Acquire);
        assert_eq!(timer_message_store.get_timer_wheel_slot(read_slot_ms).unwrap().num, 2);

        // The next pass resumes at the rejected entry and delivers the last one again.
        busy.store(false, Ordering::Release);
        assert_eq!(timer_message_store.process_once().await, 2);
        store.reput_once().await;
        assert_eq!(store.get_max_offset_in_queue(&real_topic, 0), 4);
        assert!(timer_message_store
            .get_timer_wheel_slot(read_slot_ms)
            .is_none_or(|slot| slot.num == 0));
    }

    #[tokio::test]
    async fn source_frames_are_read_together_and_decoded_without_body() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());
        assert!(initialize_and_load(&mut store).await);
        for delay_ms in [60_000, 61_000, 62_000] {
            assert!(store
                .put_message(build_timer_message(&real_topic, current_millis() + delay_ms))
                .await
                .is_ok());
        }
        store.reput_once().await;
        let queue = timer_message_store
            .find_store_consume_queue(&CheetahString::from_static_str(TIMER_TOPIC), 0)
            .unwrap();
        let units: Vec<_> = (0..3).map(|offset| queue.read().get(offset).unwrap()).collect();
        let mut locators: Vec<_> = units.iter().map(|unit| (unit.pos, unit.size)).collect();
        locators.push((-1, 64));
        let commit_log = &timer_message_store.store_context.as_ref().unwrap().commit_log;

        let reads = read_timer_source_frames(commit_log, &locators, usize::MAX);
        for (unit, read) in units.iter().zip(&reads) {
            let TimerSourceRead::Frame { bytes, message, .. } = read else {
                panic!("an indexed source frame is readable: {read:?}");
            };
            assert_eq!(bytes.len(), unit.size as usize);
            assert_eq!(
                &bytes[..],
                &commit_log
                    .get_message(unit.pos, unit.size)
                    .unwrap()
                    .get_bytes()
                    .unwrap()[..]
            );
            assert_eq!(message.topic.as_str(), TIMER_TOPIC);
            assert!(parse_deliver_time_ms(message).is_some());
            assert!(message.body.is_none());
        }
        assert!(matches!(reads[3], TimerSourceRead::InvalidLocator));

        // Frames past the byte budget are not read.
        let budgeted = read_timer_source_frames(commit_log, &locators[..3], units[0].size as usize);
        assert!(matches!(budgeted[0], TimerSourceRead::Frame { .. }));
        assert!(matches!(budgeted[1], TimerSourceRead::InvalidLocator));
        assert!(matches!(budgeted[2], TimerSourceRead::InvalidLocator));
    }

    #[tokio::test]
    async fn reput_wakes_the_source_stages_only_for_timer_topic_records() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let (mut store, timer_message_store, real_topic) = build_store_with_timer(root_dir.as_str());
        assert!(initialize_and_load(&mut store).await);
        let source_wake = timer_message_store
            .store_context
            .as_ref()
            .expect("store-owned timer")
            .source_wake
            .subscribe();

        let mut ordinary = test_append(real_topic.clone());
        ordinary
            .message_mut()
            .set_body(Some(Bytes::from_static(b"ordinary-body")));
        assert!(store.put_message(ordinary).await.is_ok());
        store.reput_once().await;
        assert!(source_wake.notified().now_or_never().is_none());

        assert!(store
            .put_message(build_timer_message(&real_topic, current_millis() + 60_000))
            .await
            .is_ok());
        store.reput_once().await;
        assert!(source_wake.notified().now_or_never().is_some());
        // Reput woke the stage after the record reached the Timer consume queue.
        assert_eq!(timer_message_store.process_once().await, 1);
    }

    fn stored_timer_message() -> StoredMessage {
        let mut message = StoredMessage {
            topic: TIMER_TOPIC.into(),
            body: Some(Bytes::from_static(b"converted-body")),
            meta: rocketmq_model::message::StoreMeta {
                queue_id: 3,
                store_timestamp: 1_234,
                ..Default::default()
            },
            ..Default::default()
        };
        for (key, value) in [
            (MessageConst::PROPERTY_REAL_TOPIC, "real_topic"),
            (MessageConst::PROPERTY_REAL_QUEUE_ID, "2"),
            (MessageConst::PROPERTY_TIMER_OUT_MS, "5000"),
            (MessageConst::PROPERTY_TIMER_ROLL_TIMES, "2"),
            (MessageConst::PROPERTY_TIMER_GENERATION, "7"),
            (MessageConst::PROPERTY_TAGS, "tag-a"),
            (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "unique-a"),
        ] {
            message.properties.set(key, value).unwrap();
        }
        message
    }

    fn assert_encoded_properties_match(message: &AppendMessage) {
        let properties = message.message().properties();
        let decoded = rocketmq_model::message::Properties::decode_map(&properties.to_wire_string(), 0);
        assert_eq!(decoded.len(), properties.iter().count());
        for (key, value) in properties.iter() {
            assert_eq!(decoded.get(key).map(CheetahString::as_str), Some(value));
        }
    }

    #[test]
    fn only_a_delivered_revive_record_keeps_its_deliver_time() {
        let revive_topic = PopAckConstants::build_cluster_revive_topic("test");
        for (real_topic, deliver_time) in [(revive_topic.as_str(), Some("4321")), ("real_topic", None)] {
            let mut stored = stored_timer_message();
            for (key, value) in [
                (MessageConst::PROPERTY_REAL_TOPIC, real_topic),
                (MessageConst::PROPERTY_TIMER_DELIVER_MS, "4321"),
            ] {
                stored.properties.set(key, value).unwrap();
            }

            let message = TimerMessageStore::convert_timer_message(stored, false).expect("convertible");

            assert_eq!(message.topic().as_str(), real_topic);
            assert_eq!(
                message.message().property(MessageConst::PROPERTY_TIMER_DELIVER_MS),
                deliver_time
            );
            assert!(message
                .message()
                .property(MessageConst::PROPERTY_TIMER_OUT_MS)
                .is_none());
            assert_encoded_properties_match(&message);
        }
    }

    #[test]
    fn converting_a_due_timer_message_routes_it_and_drops_the_timer_properties() {
        let message = TimerMessageStore::convert_timer_message(stored_timer_message(), false).expect("convertible");

        assert_eq!(message.topic().as_str(), "real_topic");
        assert_eq!(message.queue_id(), 2);
        assert_eq!(
            message.message().get_body().map(|body| body.as_ref()),
            Some(&b"converted-body"[..])
        );
        let mut keys = message
            .message()
            .properties()
            .iter()
            .map(|(key, _)| key.to_owned())
            .collect::<Vec<_>>();
        keys.sort();
        assert_eq!(
            keys,
            [
                MessageConst::PROPERTY_TAGS,
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
                MessageConst::PROPERTY_WAIT_STORE_MSG_OK,
            ]
        );
        assert_eq!(message.message().tags(), Some("tag-a"));
        assert!(!message.waits_for_store());
        assert_encoded_properties_match(&message);
    }

    #[test]
    fn converting_a_roll_keeps_the_timer_route_and_counts_the_round() {
        let message = TimerMessageStore::convert_timer_message(stored_timer_message(), true).expect("convertible");

        assert_eq!(message.topic().as_str(), TIMER_TOPIC);
        assert_eq!(message.queue_id(), 3);
        assert_eq!(
            message.message().property(MessageConst::PROPERTY_TIMER_ROLL_TIMES),
            Some("3")
        );
        assert_eq!(
            message.message().property(MessageConst::PROPERTY_TIMER_ENQUEUE_MS),
            Some("1234")
        );
        assert!(message
            .message()
            .property(MessageConst::PROPERTY_TIMER_DEQUEUE_MS)
            .is_some());
        assert_eq!(
            message.message().property(MessageConst::PROPERTY_REAL_TOPIC),
            Some("real_topic")
        );
        assert_encoded_properties_match(&message);
    }

    #[test]
    fn write_results_follow_the_skip_and_retry_switches() {
        let temp_dir = tempdir().unwrap();
        let root_dir = temp_dir.path().to_string_lossy().to_string();
        let store_with = |skip_unknown_error, retry_until_success| {
            standalone_timer_store(Arc::new(MessageStoreConfig {
                timer_skip_unknown_error: skip_unknown_error,
                timer_enable_retry_until_success: retry_until_success,
                ..(*config_with_root(root_dir.as_str())).clone()
            }))
        };
        let rejected = PutMessageResult::new_default(PutMessageStatus::MessageIllegal);
        let busy = PutMessageResult::new_default(PutMessageStatus::OsPageCacheBusy);
        let written = PutMessageResult::new(PutMessageStatus::PutOk, None, true);

        // The defaults keep every timer: a rejected write is quarantined, a busy Store retried.
        let fail_closed = store_with(false, true);
        assert!(matches!(
            fail_closed.accept_delivery_result(1, &rejected),
            SlotEntryDisposition::Stays
        ));
        for _ in 0..5 {
            assert!(matches!(
                fail_closed.accept_delivery_result(2, &busy),
                SlotEntryDisposition::Stays
            ));
        }
        assert_eq!(fail_closed.quarantine_count(), 1);

        let skipping = store_with(true, true);
        assert!(matches!(
            skipping.accept_delivery_result(1, &rejected),
            SlotEntryDisposition::Dropped
        ));

        // Java's default: the third failed write drops the timer.
        let bounded = store_with(false, false);
        for expected_drop in [false, false, true] {
            let outcome = bounded.accept_delivery_result(2, &busy);
            assert_eq!(matches!(outcome, SlotEntryDisposition::Dropped), expected_drop);
        }
        // A write that lands starts the count again.
        assert!(matches!(
            bounded.accept_delivery_result(3, &busy),
            SlotEntryDisposition::Stays
        ));
        assert!(matches!(
            bounded.accept_delivery_result(3, &written),
            SlotEntryDisposition::Written
        ));
        for _ in 0..2 {
            assert!(matches!(
                bounded.accept_delivery_result(3, &busy),
                SlotEntryDisposition::Stays
            ));
        }
    }

    #[test]
    fn converting_without_a_real_topic_refuses_the_message() {
        let mut stored = stored_timer_message();
        stored.properties.remove(MessageConst::PROPERTY_REAL_TOPIC);

        assert!(TimerMessageStore::convert_timer_message(stored, false).is_none());
    }
}
