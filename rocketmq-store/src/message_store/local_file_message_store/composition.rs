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

use super::*;
use crate::config::timer_store_config::ValidatedTimerStoreConfig;
#[cfg(feature = "tieredstore")]
use rocketmq_tieredstore::provider::BuiltinTieredStoreProviderFactory;
#[cfg(feature = "tieredstore")]
use rocketmq_tieredstore::TieredProviderOpenPlan;

#[cfg(feature = "tieredstore")]
type BuiltinTieredOpenPlan = TieredProviderOpenPlan<BuiltinTieredStoreProviderFactory>;

const EXTENDED_TIMER_OWNER_MARKER: &str = "config/timer-store-owner.meta";
const EXTENDED_TIMER_OWNER_PREFIX: &str = "extended_timeline:v1:";

fn store_config_error(operation: StoreOperation, detail: impl Into<String>) -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_REQUEST_INVALID, operation)
        .in_component(StoreComponent::Configuration)
        .with_detail(detail)
}

fn store_unsupported_error(operation: StoreOperation, detail: impl Into<String>) -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_OPERATION_UNSUPPORTED, operation)
        .in_component(StoreComponent::Configuration)
        .with_detail(detail)
}

fn store_internal_error(operation: StoreOperation, detail: impl Into<String>) -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, operation).with_detail(detail)
}

fn store_read_error(operation: StoreOperation, detail: impl Into<String>) -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_READ_FAILED, operation).with_detail(detail)
}

fn store_write_error(operation: StoreOperation, detail: impl Into<String>) -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_WRITE_FAILED, operation).with_detail(detail)
}

fn store_read_source_error(
    operation: StoreOperation,
    detail: impl Into<String>,
    source: impl std::error::Error + Send + Sync + 'static,
) -> StoreError {
    store_read_error(operation, detail).with_source(source)
}

fn store_config_source_error(
    operation: StoreOperation,
    detail: impl Into<String>,
    source: impl std::error::Error + Send + Sync + 'static,
) -> StoreError {
    store_config_error(operation, detail).with_source(source)
}

fn store_internal_source_error(
    operation: StoreOperation,
    detail: impl Into<String>,
    source: impl std::error::Error + Send + Sync + 'static,
) -> StoreError {
    store_internal_error(operation, detail).with_source(source)
}

#[cfg(feature = "extended_timeline")]
use crate::timer::timeline::TimelinePromotionObservation;

impl LocalFileMessageStore {
    fn read_extended_timer_owner(store_root: &str) -> Result<Option<u64>, StoreError> {
        let path = Path::new(store_root).join(EXTENDED_TIMER_OWNER_MARKER);
        let encoded = match fs::read_to_string(&path) {
            Ok(encoded) => encoded,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(error) => {
                return Err(store_read_error(
                    StoreOperation::Load,
                    "failed to read the Extended Timeline owner marker",
                )
                .with_source(error));
            }
        };
        let epoch = encoded
            .trim()
            .strip_prefix(EXTENDED_TIMER_OWNER_PREFIX)
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|epoch| *epoch > 0)
            .ok_or_else(|| {
                store_config_error(
                    StoreOperation::Load,
                    "the Extended Timeline owner marker is corrupt or incompatible",
                )
            })?;
        Ok(Some(epoch))
    }

    #[cfg(feature = "extended_timeline")]
    fn persist_extended_timer_owner(&self) -> Result<(), StoreError> {
        let epoch = self.message_store_config.timer_extended_activation_epoch;
        if let Some(persisted) =
            Self::read_extended_timer_owner(self.message_store_config.store_path_root_dir.as_str())?
        {
            if persisted == epoch {
                return Ok(());
            }
            return Err(store_config_error(
                StoreOperation::Load,
                format!("Extended Timeline activation epoch {epoch} does not match persisted owner epoch {persisted}"),
            ));
        }
        let path = Path::new(self.message_store_config.store_path_root_dir.as_str()).join(EXTENDED_TIMER_OWNER_MARKER);
        let parent = path
            .parent()
            .ok_or_else(|| store_config_error(StoreOperation::Load, "Extended Timeline owner marker has no parent"))?;
        fs::create_dir_all(parent).map_err(|error| {
            store_write_error(
                StoreOperation::Load,
                "failed to create the Extended Timeline owner marker directory",
            )
            .with_source(error)
        })?;
        let temporary = path.with_extension("meta.tmp");
        let persist = || -> std::io::Result<()> {
            let mut file = fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&temporary)?;
            use std::io::Write;
            file.write_all(format!("{EXTENDED_TIMER_OWNER_PREFIX}{epoch}\n").as_bytes())?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, &path)
        };
        persist().map_err(|error| {
            store_write_error(
                StoreOperation::Load,
                "failed to persist the Extended Timeline owner marker",
            )
            .with_source(error)
        })
    }

    pub(super) fn is_dledger_commit_log_enabled_config(message_store_config: &MessageStoreConfig) -> bool {
        message_store_config.enable_dledger_commit_log || message_store_config.enable_dleger_commit_log
    }

    /// Creates a local-file Store after validating caller-owned Timer and, when
    /// enabled, Tiered Store configuration.
    ///
    /// Returns `Ok(None)` before any Store-root I/O when either raw configuration
    /// capability cannot be formed.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] only when operational Store composition fails.
    pub fn new(
        message_store_config: Arc<MessageStoreConfig>,
        micro_batch_policy: rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy,
        broker_config: Arc<StoreRuntimeConfig>,
        topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
        broker_stats_manager: Option<Arc<BrokerStatsManager>>,
        notify_message_arrive_in_batch: bool,
        service_context: ChildServiceContext,
    ) -> Result<Option<Self>, StoreError> {
        Self::try_new(
            message_store_config,
            micro_batch_policy,
            broker_config,
            topic_config_table,
            broker_stats_manager,
            notify_message_arrive_in_batch,
            service_context,
        )
    }

    /// Creates a local-file Store after validating caller-owned Timer and, when
    /// enabled, Tiered Store configuration.
    ///
    /// Returns `Ok(None)` before any Store-root I/O when either raw configuration
    /// capability cannot be formed.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] only when operational Store composition fails.
    pub fn try_new(
        message_store_config: Arc<MessageStoreConfig>,
        micro_batch_policy: rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy,
        broker_config: Arc<StoreRuntimeConfig>,
        topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
        broker_stats_manager: Option<Arc<BrokerStatsManager>>,
        notify_message_arrive_in_batch: bool,
        service_context: ChildServiceContext,
    ) -> Result<Option<Self>, StoreError> {
        Self::try_new_with_telemetry(
            message_store_config,
            micro_batch_policy,
            broker_config,
            topic_config_table,
            broker_stats_manager,
            notify_message_arrive_in_batch,
            service_context,
            crate::telemetry::StoreTelemetry::noop(),
        )
    }

    /// Creates a local-file Store with telemetry after validating caller-owned
    /// Timer and, when enabled, Tiered Store configuration.
    ///
    /// Returns `Ok(None)` before any Store-root I/O when either raw configuration
    /// capability cannot be formed.
    ///
    /// # Errors
    ///
    /// Returns [`StoreError`] only when operational Store composition fails.
    pub fn try_new_with_telemetry(
        message_store_config: Arc<MessageStoreConfig>,
        micro_batch_policy: rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy,
        broker_config: Arc<StoreRuntimeConfig>,
        topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
        broker_stats_manager: Option<Arc<BrokerStatsManager>>,
        notify_message_arrive_in_batch: bool,
        service_context: ChildServiceContext,
        telemetry: crate::telemetry::StoreTelemetry,
    ) -> Result<Option<Self>, StoreError> {
        let Some(timer_store_config) = message_store_config.timer_store_config.validated() else {
            return Ok(None);
        };
        #[cfg(feature = "tieredstore")]
        let Some(tiered_store_open_plan) = Self::tiered_store_open_plan(message_store_config.as_ref()) else {
            return Ok(None);
        };
        Self::try_new_with_telemetry_validated(
            message_store_config,
            micro_batch_policy,
            timer_store_config,
            #[cfg(feature = "tieredstore")]
            tiered_store_open_plan,
            broker_config,
            topic_config_table,
            broker_stats_manager,
            notify_message_arrive_in_batch,
            service_context,
            telemetry,
        )
        .map(Some)
    }

    pub(crate) fn try_new_with_telemetry_validated(
        message_store_config: Arc<MessageStoreConfig>,
        micro_batch_policy: rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy,
        _timer_store_config: ValidatedTimerStoreConfig,
        #[cfg(feature = "tieredstore")] tiered_store_open_plan: Option<BuiltinTieredOpenPlan>,
        broker_config: Arc<StoreRuntimeConfig>,
        topic_config_table: Arc<DashMap<CheetahString, Arc<TopicConfig>>>,
        broker_stats_manager: Option<Arc<BrokerStatsManager>>,
        notify_message_arrive_in_batch: bool,
        service_context: ChildServiceContext,
        telemetry: crate::telemetry::StoreTelemetry,
    ) -> Result<Self, StoreError> {
        // The root lock must precede checkpoint construction, mapped-file queue construction,
        // and every later namespace scan. A Store that cannot establish this boundary must not
        // publish even a partial in-memory view of the root.
        let store_root = Path::new(message_store_config.store_path_root_dir.as_str());
        let store_root_lease = StoreRootLease::acquire_unclassified(store_root, StoreOperation::Load)?;
        let initial_outcome = store_root_lease.lifecycle_outcome(StoreOperation::Load)?;
        if message_store_config.enable_mapped_file_lifecycle_wave_b {
            validate_wave_b_configuration(&message_store_config)?;
        }
        if message_store_config.enable_mapped_file_lifecycle_wave_b
            && matches!(
                initial_outcome,
                rocketmq_store_local::mapped_file::ManagedLifecycleEvidenceStatus::LegacyAbsent
                    | rocketmq_store_local::mapped_file::ManagedLifecycleEvidenceStatus::RecoveryWriteRequired(
                        rocketmq_store_local::mapped_file::ManagedLifecycleRecoveryReason::BootstrapResume
                    )
            )
        {
            store_root_lease.bootstrap_managed_lifecycle(StoreOperation::Load)?;
        }
        let store_root_mode = store_root_lease.classify(StoreOperation::Load)?;
        let managed_lifecycle_activation = if store_root_mode == StoreRootMode::Managed {
            let disposition = inspect_and_reconcile_managed_root(&store_root_lease)?;
            if !message_store_config.enable_mapped_file_lifecycle_wave_b {
                return Err(wave_b_activation_fence(disposition));
            }
            Some(require_wave_b_ready(disposition)?)
        } else {
            None
        };
        let runtime_scope = StoreRuntimeScope::new(service_context.clone());
        let local_store_config = message_store_config.normalized_local_store_config();
        let cleanup_policy = LocalCleanupPolicy::new(local_store_config.cleanup);
        let (delay_level_table, max_delay_level) = parse_delay_level(message_store_config.message_delay_level.as_str());
        let delay_level_table = Arc::new(delay_level_table);
        let running_flags = Arc::new(RunningFlags::new());
        let store_health_recorder = StoreHealthRecorder::new(running_flags.clone());
        let alive_replica_num_in_group = Arc::new(AtomicI32::new(1));
        let store_stats_service = Arc::new(StoreStatsService::new(
            Some(broker_config.broker_identity.clone()),
            service_context.component("store-stats"),
        ));
        let store_checkpoint = Arc::new(
            StoreCheckpoint::new(get_store_checkpoint(message_store_config.store_path_root_dir.as_str())).map_err(
                |error| {
                    store_read_error(
                        StoreOperation::Load,
                        format!(
                            "failed to create store checkpoint under {}",
                            message_store_config.store_path_root_dir
                        ),
                    )
                    .with_source(error)
                },
            )?,
        );
        let index_service = IndexService::new(
            runtime_scope.clone(),
            message_store_config.clone(),
            store_checkpoint.clone(),
            running_flags.clone(),
        );
        let message_index_runtime = MessageIndexRuntimeHandle::new(message_store_config.message_index_enable);
        let build_index: Arc<dyn CommitLogDispatcher> = Arc::new(CommitLogDispatcherBuildIndex::new_with_runtime(
            index_service.clone(),
            message_index_runtime.clone(),
        ));
        let consume_queue_store = ConsumeQueueStore::new(
            runtime_scope.clone(),
            message_store_config.clone(),
            broker_config.clone(),
        );
        let build_consume_queue: Arc<dyn CommitLogDispatcher> =
            Arc::new(CommitLogDispatcherBuildConsumeQueue::new(consume_queue_store.clone()));

        let keep_local_derived_dispatchers =
            !message_store_config.is_enable_rocksdb_store() || message_store_config.rocksdb_cq_double_write_enable;
        let dispatcher_vec = if keep_local_derived_dispatchers {
            vec![build_consume_queue, build_index]
        } else {
            Vec::new()
        };
        #[cfg(feature = "extended_timeline")]
        let extended_timeline_completion_feed = Arc::new(TimelineCompletionFeed::default());
        #[cfg(feature = "extended_timeline")]
        let dispatcher_vec = {
            let mut dispatcher_vec = dispatcher_vec;
            if message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline {
                dispatcher_vec.push(extended_timeline_completion_feed.clone());
            }
            dispatcher_vec
        };
        // Reput hands the native engine its master's deliveries while this Broker is a slave.
        let native_delivery_feed = Arc::new(NativeDeliveryFeed::default());
        // A native engine in shadow compares itself with the active engine's deliveries.
        let native_shadow_feed = Arc::new(NativeDeliveryFeed::of_other_engines());
        let dispatcher_vec = {
            let mut dispatcher_vec = dispatcher_vec;
            if NativeServiceRole::of(message_store_config.as_ref()).is_some() {
                dispatcher_vec.push(native_delivery_feed.clone());
            }
            if NativeServiceRole::shadow_of(message_store_config.as_ref()).is_some() {
                dispatcher_vec.push(native_shadow_feed.clone());
            }
            dispatcher_vec
        };
        let mut dispatcher = CommitLogDispatcherDefault::with_dispatchers(dispatcher_vec);

        let memory_lock_budget_bytes = Self::effective_linux_memory_lock_budget_bytes(message_store_config.as_ref());
        #[cfg(feature = "observability")]
        let transient_store_pool = TransientStorePool::new_with_memory_lock_budget_and_store_metrics(
            message_store_config.transient_store_pool_size,
            message_store_config.mapped_file_size_commit_log,
            memory_lock_budget_bytes,
            telemetry.store().clone(),
        );
        #[cfg(not(feature = "observability"))]
        let transient_store_pool = TransientStorePool::new_with_memory_lock_budget(
            message_store_config.transient_store_pool_size,
            message_store_config.mapped_file_size_commit_log,
            memory_lock_budget_bytes,
        );
        let transient_store_pool_enable = message_store_config.transient_store_pool_enable
            && (broker_config.enable_controller_mode || message_store_config.broker_role != BrokerRole::Slave);
        let allocate_transient_store_pool = transient_store_pool_enable.then(|| Arc::new(transient_store_pool.clone()));
        let allocate_mapped_file_service = AllocateMappedFileService::new_with_message_store_config_and_storage_io(
            allocate_transient_store_pool,
            transient_store_pool_enable,
            message_store_config.fast_fail_if_no_buffer_in_store_pool,
            message_store_config.as_ref(),
            runtime_scope.mapped_file_allocation_budget(),
            runtime_scope.storage_io(),
        );
        #[cfg(feature = "observability")]
        let allocate_mapped_file_service = allocate_mapped_file_service.with_store_metrics(telemetry.store().clone());
        let allocate_mapped_file_service = Arc::new(allocate_mapped_file_service);

        let store_context = CommitLogStoreContext::new(
            running_flags.clone(),
            alive_replica_num_in_group.clone(),
            store_stats_service.clone(),
            max_delay_level,
            delay_level_table.clone(),
            broker_config.enable_controller_mode,
        );
        let store_runtime_state = Arc::new(StoreRuntimeState::new(message_store_config.as_ref()));
        let mut commit_log = CommitLog::try_new(
            runtime_scope.clone(),
            message_store_config.clone(),
            micro_batch_policy,
            Arc::clone(&store_runtime_state),
            broker_config.clone(),
            store_context,
            dispatcher.handle(),
            store_checkpoint.clone(),
            topic_config_table.clone(),
            consume_queue_store.clone(),
            (*allocate_mapped_file_service).clone(),
            telemetry.handle().clone(),
            telemetry.store().clone(),
        )?;
        commit_log.set_store_health_recorder(store_health_recorder.clone());
        let commit_log_read = commit_log.read_handle();
        let commit_log_cleanup = commit_log.cleanup_handle();
        let compaction_store = Arc::new(CompactionStore::with_root(
            PathBuf::from(message_store_config.store_path_root_dir.as_str()).join("compaction"),
            runtime_scope.clone(),
        ));
        if message_store_config.enable_compaction {
            dispatcher.add_dispatcher(Arc::new(CommitLogDispatcherCompaction::new(
                compaction_store.clone(),
                message_store_config.clone(),
                topic_config_table.clone(),
            )));
        }
        let compaction_commit_log = commit_log_read.clone();
        compaction_store.set_payload_resolver(move |physical_offset, size| {
            compaction_commit_log
                .get_message(physical_offset, size)
                .and_then(|result| result.get_bytes())
        });
        let controller_epoch_start_offset = Arc::new(AtomicI64::new(-1));
        #[cfg(feature = "tieredstore")]
        let tiered_store = Self::build_tiered_store(
            tiered_store_open_plan,
            &broker_config.broker_identity,
            commit_log_read,
            controller_epoch_start_offset.clone(),
            &mut dispatcher,
            telemetry.tiered_store().clone(),
            runtime_scope.clone(),
            |log| {
                let source = crate::tieredstore::local_queue_source::StoreLocalQueueSource::new(
                    &consume_queue_store,
                    log,
                    message_store_config.clone(),
                    max_delay_level,
                    delay_level_table.clone(),
                );
                (
                    Arc::new(source),
                    consume_queue_store.get_consume_queue_table(),
                    message_store_config.mapped_file_size_commit_log as u64,
                )
            },
        )?;
        #[cfg(feature = "tieredstore")]
        let minimum_pinned_wal_segment = tiered_store.as_ref().map(|tiered_store| {
            tiered_store.change_role(store_runtime_state.broker_role() != BrokerRole::Slave);
            let tiered_store = tiered_store.clone();
            Arc::new(move |forced| tiered_store.cleanup_pin(forced)) as Arc<CommitLogWalPin>
        });
        #[cfg(not(feature = "tieredstore"))]
        let minimum_pinned_wal_segment: Option<Arc<CommitLogWalPin>> = None;
        #[cfg(feature = "extended_timeline")]
        let extended_timeline_enabled = message_store_config.timer_extended_shadow_enable
            || message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline;
        #[cfg(feature = "extended_timeline")]
        let extended_timeline_cleanup_pin = Arc::new(AtomicI64::new(if extended_timeline_enabled { 0 } else { -1 }));
        #[cfg(feature = "extended_timeline")]
        let minimum_pinned_wal_segment = if extended_timeline_enabled {
            let existing_pin = minimum_pinned_wal_segment.clone();
            let timeline_pin = Arc::clone(&extended_timeline_cleanup_pin);
            Some(Arc::new(move |forced| {
                let timeline_offset = timeline_pin.load(Ordering::Acquire);
                let timeline_offset = u64::try_from(timeline_offset).ok();
                match (existing_pin.as_ref().and_then(|pin| pin(forced)), timeline_offset) {
                    (Some(existing), Some(timeline)) => Some(existing.min(timeline)),
                    (existing, timeline) => existing.or(timeline),
                }
            }) as Arc<CommitLogWalPin>)
        } else {
            minimum_pinned_wal_segment
        };

        let native_timer_enabled = NativeServiceRole::of(message_store_config.as_ref()).is_some();
        let native_timer_cleanup_pin = Arc::new(AtomicI64::new(if native_timer_enabled { 0 } else { -1 }));
        let minimum_pinned_wal_segment = if native_timer_enabled {
            let existing_pin = minimum_pinned_wal_segment.clone();
            let native_pin = Arc::clone(&native_timer_cleanup_pin);
            Some(Arc::new(move |forced| {
                let native_offset = u64::try_from(native_pin.load(Ordering::Acquire)).ok();
                match (existing_pin.as_ref().and_then(|pin| pin(forced)), native_offset) {
                    (Some(existing), Some(native)) => Some(existing.min(native)),
                    (existing, native) => existing.or(native),
                }
            }) as Arc<CommitLogWalPin>)
        } else {
            minimum_pinned_wal_segment
        };

        ensure_dir_ok(message_store_config.store_path_root_dir.as_str());
        ensure_dir_ok(Self::get_store_path_physic(&message_store_config).as_str());
        ensure_dir_ok(Self::get_store_path_logic(&message_store_config).as_str());

        let compaction_service = message_store_config.enable_compaction.then(|| {
            CompactionService::new(
                runtime_scope.clone(),
                compaction_store.clone(),
                message_store_config.compaction_schedule_internal,
            )
            .with_topic_config_table(topic_config_table.clone())
        });
        Ok(Self {
            store_progress: Arc::default(),
            runtime_scope: runtime_scope.clone(),
            telemetry,
            message_store_config: message_store_config.clone(),
            store_runtime_state,
            composition: LocalStoreComposition::new(local_store_config),
            broker_config,
            put_message_hook_list: HookRegistry::new(),
            topic_config_table,
            commit_log,
            compaction_service,
            store_checkpoint: Some(store_checkpoint.clone()),
            master_flushed_offset: Arc::new(AtomicI64::new(-1)),
            alive_replica_num_in_group,
            index_service: index_service.clone(),
            allocate_mapped_file_service,
            consume_queue_store: consume_queue_store.clone(),
            lmq_quota_controller: Arc::new(LmqQuotaController::default()),
            dispatcher,
            message_index_runtime,
            #[cfg(feature = "tieredstore")]
            tiered_store,
            broker_init_max_offset: Arc::new(AtomicI64::new(-1)),
            state_machine_version: Arc::new(AtomicI64::new(0)),
            controller_epoch_start_offset,
            shutdown: Arc::new(AtomicBool::new(false)),
            background_index_query_degradation_total: Arc::new(AtomicU64::new(0)),
            running_flags: running_flags.clone(),
            store_health_recorder,
            reput_message_service: ReputMessageService {
                shutdown_token: CancellationToken::new(),
                new_message_notify: Arc::new(Notify::new()),
                dispatch_progress_notify: Arc::new(Notify::new()),
                pending_messages: Arc::new(AtomicI64::new(0)),
                inflight_dispatch_batches: Arc::new(AtomicU64::new(0)),
                reput_from_offset: None,
                dispatch_tx: None,
                inner: None,
                started: Arc::new(parking_lot::Mutex::new(None)),
                position: Arc::new(parking_lot::Mutex::new(None)),
                task_group: None,
            },
            background_index_rebuild_service: BackgroundIndexRebuildService::new(),
            clean_commit_log_service: Arc::new(CleanCommitLogService::new(
                message_store_config.clone(),
                commit_log_cleanup.clone(),
                running_flags.clone(),
                cleanup_policy,
                minimum_pinned_wal_segment,
            )),
            correct_logic_offset_service: Arc::new(CorrectLogicOffsetService::new(
                commit_log_cleanup.clone(),
                consume_queue_store.clone(),
            )),
            clean_consume_queue_service: Arc::new(CleanConsumeQueueService::new(
                commit_log_cleanup,
                consume_queue_store.clone(),
                index_service.clone(),
            )),
            broker_stats_manager,
            message_arrival: MessageArrivalCapability::default(),
            notify_message_arrive_in_batch,
            store_stats_service,
            compaction_store,
            timer_message_store: None,
            timer_source_wake: Arc::new(TimerSourceWake::default()),
            native_timer: None,
            native_timer_cleanup_pin,
            native_delivery_feed,
            native_shadow: None,
            native_shadow_feed,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_cleanup_pin,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_materializer: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_engine: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_due_scanner: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_recall_service: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_completion_feed,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_completion_reconciler: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_delivery: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_snapshot: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_promotion_gate: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_admission: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_gc: None,
            #[cfg(feature = "extended_timeline")]
            extended_timeline_role: Arc::new(TimerRoleState::new(message_store_config.store_path_root_dir.as_str())),
            #[cfg(feature = "extended_timeline")]
            extended_timeline_clock: Arc::new(TimerClockSafety::new(
                Arc::new(SystemTimerClock::default()),
                message_store_config.timer_store_config.clock_backward_tolerance_ms,
            )),
            transient_store_pool,
            root_dependencies_wired: false,
            master_store_in_process: StdRwLock::new(None),
            pending_ha_service: None,
            ha_service: None,
            flush_consume_queue_service: FlushConsumeQueueService::new(
                runtime_scope.clone(),
                message_store_config.clone(),
                consume_queue_store.clone(),
                store_checkpoint,
            ),
            flush_index_service: FlushIndexService::new(runtime_scope.clone()),
            scheduled_task_shutdown: CancellationToken::new(),
            scheduled_task_group: None,
            scheduled_tasks: None,
            mapped_file_retirement_service: None,
            managed_lifecycle_activation,
            managed_lifecycle_runtime: None,
            ha_update_master_group: Arc::new(StdMutex::new(None)),
            delay_level_table,
            max_delay_level,
            last_recovery_report: None,
            last_recovery_error: None,
            #[cfg(test)]
            recovery_failure: None,
            store_root_lease_state: StoreRootLeaseState::Operational,
            store_root_mode,
            store_root_lease,
        })
    }

    pub(super) fn effective_linux_memory_lock_budget_bytes(message_store_config: &MessageStoreConfig) -> u64 {
        message_store_config.effective_linux_memory_lock_budget_bytes(
            crate::platform::current_store_platform_capability().memory_lock_limit_bytes,
        )
    }

    #[cfg(feature = "tieredstore")]
    pub(crate) fn tiered_store_open_plan(
        message_store_config: &MessageStoreConfig,
    ) -> Option<Option<BuiltinTieredOpenPlan>> {
        let Some(mut config) = message_store_config.tiered_store_config.clone() else {
            return Some(None);
        };
        if !config.storage_level.enabled() {
            return Some(None);
        }
        if config.store_path_root_dir == rocketmq_tieredstore::TieredStoreConfig::default().store_path_root_dir {
            config.store_path_root_dir = PathBuf::from(message_store_config.store_path_root_dir.as_str());
        }
        if let Err(reason) = config.validate_copy_lag(message_store_config.file_reserved_time) {
            tracing::error!(
                copy_lag_millis = config.copy_lag_millis,
                file_reserved_time = message_store_config.file_reserved_time,
                error = %reason,
                "copyLagMillis must be smaller than local CommitLog retention (fileReservedTime in hours)"
            );
            return None;
        }
        let factory = BuiltinTieredStoreProviderFactory::select(&config)?;
        TieredProviderOpenPlan::try_new(config, factory).map(Some)
    }

    #[cfg(feature = "tieredstore")]
    pub(super) fn build_tiered_store(
        tiered_store_open_plan: Option<BuiltinTieredOpenPlan>,
        broker: &rocketmq_model::common::broker::broker_identity::BrokerIdentity,
        commit_log: CommitLogReadHandle,
        epoch_start: Arc<AtomicI64>,
        dispatcher: &mut CommitLogDispatcherDefault,
        metrics: rocketmq_observability::metrics::tiered_store::TieredStoreMetricsRecorder,
        runtime_scope: StoreRuntimeScope,
        local_source: impl FnOnce(
            CommitLogReadHandle,
        ) -> (
            Arc<dyn rocketmq_tieredstore::dispatcher::local_source::LocalQueueSource>,
            Arc<crate::queue::ConsumeQueueTable>,
            u64,
        ),
    ) -> Result<Option<Arc<TieredStoreDecorator>>, StoreError> {
        use crate::tieredstore::{PullWalPin, TieredCommitLogDispatcher};
        let Some(tiered_store_open_plan) = tiered_store_open_plan else {
            return Ok(None);
        };

        let store = rocketmq_tieredstore::TieredStore::new_planned_with_identity(
            tiered_store_open_plan,
            rocketmq_tieredstore::store::TieredStoreIdentity {
                cluster_name: broker.broker_cluster_name.to_string(),
                broker_name: broker.broker_name.to_string(),
            },
            metrics,
            runtime_scope.task_group("rocketmq-store.tiered"),
        )?;
        let dispatchers = dispatcher.handle();
        let recovery_log = commit_log.clone();
        let completed = dispatcher.published_frontier_handle();
        let recovered = move || {
            // Recovery may have completed every local lane before reput starts.
            // Use the same lower bound as do_recheck_reput_offset_from_dispatchers.
            let min = recovery_log.get_min_offset().max(0);
            dispatchers
                .snapshot()
                .iter()
                .filter_map(|lane| lane.dispatch_progress_offset(min))
                .min()
                .unwrap_or(min)
                .max(min)
                .min(recovery_log.get_confirm_offset())
                .max(epoch_start.load(Ordering::Acquire).max(0))
        };

        let (source, queues, segment_size) = local_source(commit_log.clone());
        let store = store.with_local_source(Some(source.clone()))?;
        let pull = store
            .pull_dispatcher()
            .ok_or_else(|| store_internal_error(StoreOperation::Start, "missing tiered pull dispatcher"))?;
        let deletion_log = commit_log.clone();
        store
            .topic_deletions()
            .bind_source(move || deletion_log.get_max_offset());
        dispatcher.add_dispatcher(Arc::new(TieredCommitLogDispatcher(pull.clone())));
        let pin = PullWalPin::new(
            commit_log,
            segment_size,
            completed,
            recovered,
            queues,
            source,
            runtime_scope.task_group("rocketmq-store.tiered-wal-pin"),
        );
        let tiered_store = TieredStoreDecorator::from_store(store, Some(Arc::new(pin)));
        Ok(Some(Arc::new(tiered_store)))
    }

    #[cfg(feature = "tieredstore")]
    pub(super) fn should_try_tiered_offset_by_time(
        &self,
        topic: &CheetahString,
        queue_id: i32,
        timestamp: i64,
    ) -> bool {
        let Some(logic_queue) = self.get_consume_queue(topic, queue_id) else {
            return true;
        };
        let logic_queue = logic_queue.read();
        if logic_queue.get_message_total_in_queue() <= 0 {
            return true;
        }
        logic_queue
            .get_earliest_unit_and_store_time()
            .map(|(_, earliest_store_time)| timestamp < earliest_store_time)
            .unwrap_or(true)
    }

    pub fn get_store_path_physic(message_store_config: &Arc<MessageStoreConfig>) -> String {
        message_store_config.get_store_path_commit_log()
    }

    pub fn get_store_path_logic(message_store_config: &Arc<MessageStoreConfig>) -> String {
        get_store_path_consume_queue(message_store_config.store_path_root_dir.as_str())
    }

    pub fn message_store_config(&self) -> Arc<MessageStoreConfig> {
        self.message_store_config.clone()
    }

    pub(crate) fn message_index_runtime_handle(&self) -> MessageIndexRuntimeHandle {
        self.message_index_runtime.clone()
    }

    pub(crate) fn ha_replica_store_handle(&self) -> HAReplicaStoreHandle {
        HAReplicaStoreHandle {
            message_store_config: self.message_store_config.clone(),
            shutdown: self.shutdown.clone(),
            running_flags: self.running_flags.clone(),
            master_flushed_offset: self.master_flushed_offset.clone(),
            alive_replica_num_in_group: self.alive_replica_num_in_group.clone(),
            state_machine_version: self.state_machine_version.clone(),
            controller_epoch_start_offset: self.controller_epoch_start_offset.clone(),
            commit_log: self.commit_log.replica_handle(),
            consume_queue_store: self.consume_queue_store.clone(),
            reput_notify: self.reput_message_service.notify_handle(),
            dispatch_frontier: self.dispatcher.published_frontier_handle(),
            store_progress: self.store_progress.clone(),
            native_timer: self.native_timer.clone(),
            native_shadow: self.native_shadow.clone(),
            runtime_scope: self.runtime_scope.clone(),
        }
    }

    pub(crate) fn consume_queue_context(&self) -> ConsumeQueueStoreContext {
        ConsumeQueueStoreContext::new(
            Arc::clone(&self.message_store_config),
            Arc::clone(&self.topic_config_table),
            self.commit_log.read_handle(),
            Arc::clone(&self.running_flags),
            self.store_checkpoint
                .clone()
                .expect("store checkpoint is initialized with LocalFileMessageStore"),
            self.allocate_mapped_file_service.as_ref().clone(),
        )
    }

    pub(crate) fn consume_queue_lookup_handle(&self) -> ConsumeQueueLookupHandle {
        self.consume_queue_store.lookup_handle()
    }

    pub(super) fn timer_message_write_handle(&self) -> TimerMessageWriteHandle {
        TimerMessageWriteHandle {
            message_store_config: Arc::clone(&self.message_store_config),
            lifecycle: self.composition.lifecycle_handle(),
            shutdown: Arc::clone(&self.shutdown),
            running_flags: Arc::clone(&self.running_flags),
            put_message_hooks: self.put_message_hook_list.clone(),
            topic_config_table: Arc::clone(&self.topic_config_table),
            commit_log: self.commit_log.internal_message_write_handle(),
            consume_queue_store: self.consume_queue_store.clone(),
            store_stats_service: Arc::clone(&self.store_stats_service),
            reput_notify: self.reput_message_service.notify_handle(),
            lmq_quota_controller: Arc::clone(&self.lmq_quota_controller),
        }
    }

    pub(super) fn timer_store_context(&self) -> TimerStoreContext {
        TimerStoreContext::new(
            self.consume_queue_lookup_handle(),
            self.commit_log.read_handle(),
            self.timer_message_write_handle(),
            Arc::clone(&self.timer_source_wake),
        )
    }

    #[cfg(feature = "tieredstore")]
    pub fn tiered_store_metrics(
        &self,
    ) -> Option<Arc<rocketmq_observability::metrics::tiered_store::TieredStoreMetrics>> {
        self.tiered_store.as_ref().map(|tiered_store| tiered_store.metrics())
    }

    pub fn message_store_config_ref(&self) -> &MessageStoreConfig {
        self.message_store_config.as_ref()
    }

    pub fn is_transient_store_pool_enable(&self) -> bool {
        self.message_store_config.transient_store_pool_enable
            && (self.broker_config.enable_controller_mode
                || self.store_runtime_state.broker_role() != BrokerRole::Slave)
    }

    /// Completes root wiring when this store has exclusive ownership.
    ///
    /// ConsumeQueue, Timer, and HA use independently owned capability handles, so they do not
    /// require the full Store root to be shared.
    ///
    /// # Errors
    ///
    /// Returns an error when an enabled derived store cannot be opened or its durable owner epoch
    /// cannot be recovered.
    pub fn wire_owned_root_dependencies(&mut self) -> Result<(), StoreError> {
        self.consume_queue_store.set_context(self.consume_queue_context());
        #[cfg(feature = "extended_timeline")]
        if (self.message_store_config.timer_extended_shadow_enable
            || self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline)
            && self.extended_timeline_materializer.is_none()
        {
            let formal = self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline;
            self.extended_timeline_role.load().map_err(|error| {
                store_read_error(StoreOperation::Load, "failed to recover Extended Timeline owner epoch")
                    .with_source(error)
            })?;
            let admission_epoch = TimerEngineEpoch::new(self.message_store_config.timer_extended_activation_epoch);
            let open_result = if formal {
                ShadowTimelineMaterializer::open_formal(
                    self.message_store_config.store_path_root_dir.as_str(),
                    self.message_store_config.timer_store_config.clone(),
                    self.consume_queue_store.lookup_handle(),
                    self.commit_log.read_handle(),
                    Arc::clone(&self.extended_timeline_cleanup_pin),
                    admission_epoch,
                )
            } else {
                ShadowTimelineMaterializer::open(
                    self.message_store_config.store_path_root_dir.as_str(),
                    self.message_store_config.timer_store_config.clone(),
                    self.consume_queue_store.lookup_handle(),
                    self.commit_log.read_handle(),
                    Arc::clone(&self.extended_timeline_cleanup_pin),
                )
            };
            let materializer = Arc::new(open_result.map_err(|error| {
                store_read_source_error(StoreOperation::Load, "failed to open Extended Timeline storage", error)
            })?);
            let timeline = materializer.timeline();
            let due_scanner = Arc::new(if formal {
                TimelineDueScanner::new_with_clock(
                    self.message_store_config.timer_store_config.clone(),
                    Arc::clone(&timeline),
                    Arc::clone(&self.extended_timeline_clock),
                )
            } else {
                TimelineDueScanner::new_shadow(
                    self.message_store_config.timer_store_config.clone(),
                    Arc::clone(&timeline),
                    materializer.reconciler(),
                )
            });
            self.extended_timeline_engine = Some(ExtendedTimelineEngine::new(
                self.runtime_scope.clone(),
                Arc::clone(&materializer),
                Arc::clone(&due_scanner),
                Arc::clone(&self.extended_timeline_role),
                formal,
            ));
            self.extended_timeline_due_scanner = Some(due_scanner);
            self.extended_timeline_recall_service = Some(Arc::new(TimelineRecallService::new(Arc::clone(&timeline))));
            if formal {
                let completion = Arc::new(TimelineCompletionReconciler::new(
                    Arc::clone(&timeline),
                    self.commit_log.read_handle(),
                    Arc::clone(&self.extended_timeline_completion_feed),
                ));
                let timer_config = &self.message_store_config.timer_store_config;
                let delivery = TimelineDeliveryCoordinator::new(
                    timeline,
                    materializer.payload_store(),
                    self.timer_message_write_handle(),
                    Arc::clone(&self.extended_timeline_role),
                    Arc::clone(&self.extended_timeline_clock),
                    Arc::clone(&completion),
                    admission_epoch,
                    timer_config.lane_count,
                    timer_config.due_scan_messages,
                    timer_config.due_scan_bytes,
                    timer_config.delivery_lease_ms,
                )
                .map_err(|error| {
                    store_read_source_error(
                        StoreOperation::Load,
                        "failed to construct Extended Timeline delivery",
                        error,
                    )
                })?;
                let snapshot = Arc::new(TimelineSnapshotManager::new(
                    self.message_store_config.store_path_root_dir.as_str(),
                    materializer.timeline(),
                    materializer.payload_store(),
                    Arc::clone(&materializer),
                    Arc::clone(&completion),
                    Arc::clone(&self.extended_timeline_role),
                    Arc::clone(&self.extended_timeline_clock),
                    admission_epoch,
                ));
                let (_, _, format_fingerprint) = materializer.snapshot_source_cursors().map_err(|error| {
                    store_read_source_error(
                        StoreOperation::Load,
                        "failed to read Extended Timeline promotion identity",
                        error,
                    )
                })?;
                let promotion_gate = Arc::new(TimelinePromotionGate::new(
                    admission_epoch.get(),
                    format_fingerprint,
                    1,
                    Arc::clone(&self.extended_timeline_clock),
                ));
                if let Some(manifest) = snapshot.latest_published().map_err(|error| {
                    store_read_source_error(
                        StoreOperation::Load,
                        "failed to restore Extended Timeline snapshot identity",
                        error,
                    )
                })? {
                    let _ = promotion_gate.mark_snapshot_installed(manifest);
                }
                let admission = Arc::new(TimelineAdmissionController::new(
                    self.message_store_config.timer_store_config.clone(),
                    self.message_store_config.timer_extended_admission_horizon_days,
                    PathBuf::from(self.message_store_config.store_path_root_dir.as_str()),
                    materializer.timeline(),
                    Arc::clone(&materializer),
                    Arc::clone(&self.extended_timeline_role),
                ));
                let gc = Arc::new(TimelineGcService::new(
                    materializer.timeline(),
                    materializer.payload_store(),
                    timer_config.gc_retention_grace_ms,
                ));
                self.extended_timeline_completion_reconciler = Some(completion);
                self.extended_timeline_delivery = Some(Arc::new(delivery));
                self.extended_timeline_snapshot = Some(snapshot);
                self.extended_timeline_promotion_gate = Some(promotion_gate);
                self.extended_timeline_admission = Some(admission);
                self.extended_timeline_gc = Some(gc);
                self.persist_extended_timer_owner()?;
            }
            self.extended_timeline_materializer = Some(materializer);
        }
        if self.message_store_config.is_timer_wheel_enable() && self.timer_message_store.is_none() {
            let timer_message_store = Arc::new(TimerMessageStore::new_with_store_context(
                self.timer_store_context(),
                Arc::clone(&self.message_store_config),
                self.runtime_scope.clone(),
                self.telemetry.timer().clone(),
                self.telemetry.store().clone(),
            ));
            self.set_timer_message_store(timer_message_store);
        }
        let native_role = NativeServiceRole::of(self.message_store_config.as_ref());
        if let (true, Some(native_role), None) = (
            self.message_store_config.is_timer_wheel_enable(),
            native_role,
            self.native_timer.as_ref(),
        ) {
            let native_timer = NativeTimerService::open(
                self.message_store_config.as_ref(),
                self.timer_store_context(),
                self.runtime_scope.clone(),
                Arc::clone(&self.native_timer_cleanup_pin),
                native_role,
                Arc::clone(&self.native_delivery_feed),
                self.dispatcher.published_frontier_handle(),
                self.telemetry.timer().clone(),
            )
            .map_err(|error| {
                store_read_error(StoreOperation::Load, "failed to open the native timer engine").with_source(error)
            })?;
            self.native_timer = Some(Arc::new(native_timer));
        }
        if let (true, Some(shadow_role), None) = (
            self.message_store_config.is_timer_wheel_enable(),
            NativeServiceRole::shadow_of(self.message_store_config.as_ref()),
            self.native_shadow.as_ref(),
        ) {
            // Its own cleanup pin, which nothing reads: a shadow never holds the CommitLog back.
            let native_shadow = NativeTimerService::open(
                self.message_store_config.as_ref(),
                self.timer_store_context(),
                self.runtime_scope.clone(),
                Arc::new(AtomicI64::new(-1)),
                shadow_role,
                Arc::clone(&self.native_shadow_feed),
                self.dispatcher.published_frontier_handle(),
                self.telemetry.timer().clone(),
            )
            .map_err(|error| {
                store_read_error(StoreOperation::Load, "failed to open the native timer shadow").with_source(error)
            })?;
            self.native_shadow = Some(Arc::new(native_shadow));
        }
        if !Self::is_dledger_commit_log_enabled_config(self.message_store_config.as_ref())
            && !self.message_store_config.duplication_enable
        {
            let replica_store = self.ha_replica_store_handle();
            self.pending_ha_service = Some(if self.message_store_config.enable_controller_mode {
                PendingHAService::AutoSwitch(
                    crate::ha::auto_switch::auto_switch_ha_service::AutoSwitchHAService::new(
                        crate::ha::default_ha_service::DefaultHAService::new_with_store_metrics(
                            replica_store,
                            self.runtime_scope.clone(),
                            self.telemetry.store().clone(),
                        ),
                    ),
                )
            } else {
                PendingHAService::Default(Box::new(
                    crate::ha::default_ha_service::DefaultHAService::new_with_store_metrics(
                        replica_store,
                        self.runtime_scope.clone(),
                        self.telemetry.store().clone(),
                    ),
                ))
            });
        }
        self.root_dependencies_wired = true;
        Ok(())
    }

    #[inline]
    pub fn delay_level_table(&self) -> &Arc<BTreeMap<i32, i64>> {
        &self.delay_level_table
    }

    #[inline]
    pub fn delay_level_table_ref(&self) -> &BTreeMap<i32, i64> {
        self.delay_level_table.as_ref()
    }

    #[inline]
    pub fn max_delay_level(&self) -> i32 {
        self.max_delay_level
    }

    /// The native timer engine, run under `timerStoreMode = native`.
    #[inline]
    pub(crate) fn native_timer(&self) -> Option<&Arc<NativeTimerService>> {
        self.native_timer.as_ref()
    }

    /// The native timer engine running in shadow beside another mode.
    #[inline]
    pub(crate) fn native_shadow(&self) -> Option<&Arc<NativeTimerService>> {
        self.native_shadow.as_ref()
    }

    pub(super) fn enabled_rocksdb_specific_options(message_store_config: &MessageStoreConfig) -> Vec<&'static str> {
        let mut enabled = Vec::new();
        if message_store_config.clean_rocksdb_dirty_cq_interval_min > 0 {
            enabled.push("clean_rocksdb_dirty_cq_interval_min");
        }
        if message_store_config.stat_rocksdb_cq_interval_sec > 0 {
            enabled.push("stat_rocksdb_cq_interval_sec");
        }
        if message_store_config.real_time_persist_rocksdb_config {
            enabled.push("real_time_persist_rocksdb_config");
        }
        if message_store_config.enable_rocksdb_log {
            enabled.push("enable_rocksdb_log");
        }
        if message_store_config.rocksdb_cq_double_write_enable {
            enabled.push("rocksdb_cq_double_write_enable");
        }
        if message_store_config.trans_rocksdb_enable {
            enabled.push("trans_rocksdb_enable");
        }
        enabled
    }

    /// Warns about configuration that is still accepted but will be removed.
    pub(super) fn warn_deprecated_configuration(&self) {
        if self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline {
            warn!(
                "timerStoreMode = extended_timeline is deprecated and will be removed; stop the Broker and move its \
                 timers to the native engine with `rocketmq-cli-rust migrate-extended-timers`"
            );
        }
        if self.message_store_config.timer_extended_shadow_enable {
            warn!(
                "timerExtendedShadowEnable is deprecated with the Extended Timeline and will be removed; compare the \
                 native engine in shadow with timerNative.shadowEnable instead"
            );
        }
    }

    pub(super) fn validate_supported_configuration(&self) -> Result<(), StoreError> {
        if Self::is_dledger_commit_log_enabled_config(self.message_store_config.as_ref()) {
            return Err(
                StoreError::new(&rocketmq_error::STORAGE_OPERATION_UNSUPPORTED, StoreOperation::Load)
                    .in_component(StoreComponent::DLedger)
                    .with_detail(
                        "DLedger commit log is Java-specific and is intentionally unsupported in rocketmq-rust",
                    ),
            );
        }
        if let Some(persisted_epoch) =
            Self::read_extended_timer_owner(self.message_store_config.store_path_root_dir.as_str())?
        {
            if self.message_store_config.timer_store_mode != TimerStoreMode::ExtendedTimeline {
                return Err(store_unsupported_error(
                    StoreOperation::Load,
                    "JavaCompat rollback is unsafe after formal Extended Timeline ownership; quiesce and drain the store before an explicit offline conversion"
                        .to_string(),
                ));
            }
            if self.message_store_config.timer_extended_activation_epoch != persisted_epoch {
                return Err(store_config_error(
                    StoreOperation::Load,
                    format!(
                        "configured Extended Timeline activation epoch {} does not match persisted epoch {persisted_epoch}",
                        self.message_store_config.timer_extended_activation_epoch
                    ),
                ));
            }
        }
        if NativeServiceRole::shadow_of(self.message_store_config.as_ref()).is_some()
            && !self.message_store_config.is_timer_wheel_enable()
        {
            return Err(store_config_error(
                StoreOperation::Load,
                "the native timer shadow requires timer_wheel_enable=true".to_string(),
            ));
        }
        if self.message_store_config.timer_native.shadow_enable
            && self.message_store_config.timer_store_mode == TimerStoreMode::Native
        {
            warn!("timerNative.shadowEnable does nothing under timerStoreMode = native");
        }
        match NativeServiceRole::of(self.message_store_config.as_ref()) {
            Some(_) if !self.message_store_config.is_timer_wheel_enable() => {
                return Err(store_config_error(
                    StoreOperation::Load,
                    "the native timer engine requires timer_wheel_enable=true, also while it drains the timers it admitted"
                        .to_string(),
                ));
            }
            Some(NativeServiceRole::Draining)
                if self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline =>
            {
                return Err(store_unsupported_error(
                    StoreOperation::Load,
                    "the store holds native timers, which cannot drain beside the Extended Timeline; keep timer_store_mode=native or java_compat until they are delivered"
                        .to_string(),
                ));
            }
            _ => {}
        }
        if self.message_store_config.timer_rocksdb_enable && !self.message_store_config.is_enable_rocksdb_store() {
            return Err(store_unsupported_error(
                StoreOperation::Load,
                "Timer RocksDB backend is not implemented in rocketmq-rust; keep timer_rocksdb_enable=false"
                    .to_string(),
            ));
        }
        if self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline {
            if !cfg!(feature = "extended_timeline") {
                return Err(store_unsupported_error(
                    StoreOperation::Load,
                    "timer_store_mode=extended_timeline requires the rocketmq-store/extended_timeline feature"
                        .to_string(),
                ));
            }
            if self.message_store_config.timer_extended_shadow_enable
                || !self.message_store_config.timer_extended_admission_enable
                || self.message_store_config.timer_extended_activation_epoch == 0
                || !(3..=self.message_store_config.timer_store_config.horizon_days)
                    .contains(&self.message_store_config.timer_extended_admission_horizon_days)
                || self.message_store_config.timer_extended_admission_horizon_days > 400
            {
                return Err(store_config_error(
                    StoreOperation::Load,
                    "Extended mode requires formal admission, a non-zero activation epoch, a 3..=400 day admission horizon, and shadow=false"
                        .to_string(),
                ));
            }
        } else if self.message_store_config.timer_extended_admission_enable {
            return Err(store_config_error(
                StoreOperation::Load,
                "timer_extended_admission_enable requires timer_store_mode=extended_timeline".to_string(),
            ));
        }
        if self.message_store_config.timer_extended_shadow_enable && !cfg!(feature = "extended_timeline") {
            return Err(store_unsupported_error(
                StoreOperation::Load,
                "timer_extended_shadow_enable requires the rocketmq-store/extended_timeline feature".to_string(),
            ));
        }
        let enabled_rocksdb_options = Self::enabled_rocksdb_specific_options(self.message_store_config.as_ref());
        if !self.message_store_config.is_enable_rocksdb_store() && !enabled_rocksdb_options.is_empty() {
            return Err(store_config_error(
                StoreOperation::Load,
                format!(
                    "RocksDB-specific configuration requires store_type=RocksDB: {}",
                    enabled_rocksdb_options.join(", ")
                ),
            ));
        }
        if self.message_store_config.effective_linux_memory_lock_mode() == LinuxMemoryLockMode::ActiveFile
            && self.message_store_config.linux_memory_lock_budget_bytes == 0
            && !self.message_store_config.linux_memory_lock_warn_only
        {
            return Err(store_config_error(
                StoreOperation::Load,
                "linux_memory_lock_mode=active_file requires explicit linux_memory_lock_budget_bytes when \
                 linux_memory_lock_warn_only=false; set linux_memory_lock_budget_bytes or \
                 linux_memory_lock_warn_only=true"
                    .to_string(),
            ));
        }
        Ok(())
    }

    #[inline]
    pub(super) fn lifecycle_state(&self) -> LocalStoreState {
        self.composition.lifecycle().state()
    }

    #[inline]
    pub(super) fn set_lifecycle_state(&self, state: LocalStoreState) {
        self.composition.lifecycle().transition_to(state);
    }

    #[inline]
    pub(super) fn is_store_available_for_io(&self) -> bool {
        self.composition
            .lifecycle()
            .is_available_for_io(self.shutdown.load(Ordering::Acquire))
    }

    pub(super) fn ensure_root_dependencies_wired(&self, operation: &str) -> Result<(), StoreError> {
        if self.root_dependencies_wired {
            return Ok(());
        }
        Err(store_internal_error(
            StoreOperation::Start,
            format!(
                "message store root dependencies are not wired; call wire_owned_root_dependencies before {operation}"
            ),
        ))
    }

    pub(super) fn ensure_operational_root_lease(&self, operation: StoreOperation) -> Result<(), StoreError> {
        match self.store_root_lease_state {
            StoreRootLeaseState::Operational => self.validate_current_root_mode(operation),
            StoreRootLeaseState::DestroyRetryPending => Err(store_internal_error(
                operation,
                "message store destruction is pending; load, initialize, and start are fenced",
            )),
            StoreRootLeaseState::Destroyed => Err(store_internal_error(
                operation,
                "message store was destroyed and cannot be reopened by the same owner",
            )),
        }
    }

    #[inline]
    pub(super) fn validate_current_root_mode(&self, operation: StoreOperation) -> Result<(), StoreError> {
        self.store_root_lease.validate_mode(self.store_root_mode, operation)
    }

    pub(super) fn should_run_timer_dequeue(&self) -> bool {
        // Under `native`, the Java-compatible engine still delivers the timers it admitted before.
        self.message_store_config.is_timer_wheel_enable()
            && matches!(
                self.message_store_config.timer_store_mode,
                TimerStoreMode::JavaCompat | TimerStoreMode::Native
            )
            && self.store_runtime_state.broker_role() != BrokerRole::Slave
    }

    pub(super) fn sync_timer_message_store_role(&self) {
        if let Some(timer_message_store) = self.timer_message_store.as_ref() {
            timer_message_store.set_should_running_dequeue(self.should_run_timer_dequeue());
        }
        self.sync_native_timer_role();
    }

    pub(super) fn sync_native_timer_role(&self) {
        if let Some(native_timer) = self.native_timer.as_ref() {
            native_timer.set_delivering(self.store_runtime_state.broker_role() != BrokerRole::Slave);
        }
    }

    #[cfg(feature = "extended_timeline")]
    pub(super) fn sync_extended_timeline_role(&self) {
        let active = self.message_store_config.timer_store_mode == TimerStoreMode::ExtendedTimeline
            && self.store_runtime_state.broker_role() != BrokerRole::Slave;
        if let Err(error) = self.extended_timeline_role.transition(active) {
            error!(
                "Extended Timeline role transition failed closed; delivery remains fenced: {}",
                error
            );
        }
    }

    #[cfg(feature = "extended_timeline")]
    pub(super) fn sync_extended_timeline_controller_role(
        &self,
        previous_role: BrokerRole,
        target_role: BrokerRole,
        external_term: u64,
    ) -> Result<bool, StoreError> {
        if self.message_store_config.timer_store_mode != TimerStoreMode::ExtendedTimeline {
            return Ok(true);
        }
        if target_role == BrokerRole::Slave {
            self.extended_timeline_role
                .transition_with_term(false, external_term)
                .map_err(|error| {
                    store_write_error(StoreOperation::Admin, "failed to persist Extended demotion fence")
                        .with_source(error)
                })?;
            return Ok(true);
        }
        if previous_role == BrokerRole::Slave && !self.validate_extended_timeline_promotion(external_term)? {
            return Ok(false);
        }
        self.extended_timeline_role
            .transition_with_term(true, external_term)
            .map_err(|error| {
                store_write_error(StoreOperation::Admin, "failed to persist Extended promotion epoch")
                    .with_source(error)
            })?;
        Ok(true)
    }

    #[cfg(feature = "extended_timeline")]
    fn validate_extended_timeline_promotion(&self, external_term: u64) -> Result<bool, StoreError> {
        let Some(gate) = self.extended_timeline_promotion_gate.as_ref() else {
            return Ok(false);
        };
        let Some(materializer) = self.extended_timeline_materializer.as_ref() else {
            return Ok(false);
        };
        let Some(completion) = self.extended_timeline_completion_reconciler.as_ref() else {
            return Ok(false);
        };
        let (source_cq_cursor, source_physical_cursor, format_fingerprint) =
            materializer.snapshot_source_cursors().map_err(|error| {
                store_read_error(StoreOperation::Read, "failed to read Extended Timeline source cursors")
                    .with_source(error)
            })?;
        let metrics = materializer.metrics();
        let completion_cursor = completion.completion_physical_cursor().map_err(|error| {
            store_read_error(
                StoreOperation::Read,
                "failed to read Extended Timeline completion cursor",
            )
            .with_source(error)
        })?;
        let replicated_final_end = self
            .commit_log
            .get_flushed_where()
            .max(self.commit_log.get_confirm_offset())
            .min(self.commit_log.get_max_offset())
            .max(0);
        let prospective_epoch = self.extended_timeline_role.epoch().saturating_add(1).max(external_term);
        let promotion_decision = gate.evaluate(TimelinePromotionObservation {
            source_retention_start: self.commit_log.get_min_offset().max(0),
            source_replay_cursor: source_physical_cursor,
            replicated_source_end: source_physical_cursor,
            final_retention_start: self.commit_log.get_min_offset().max(0),
            completion_replay_cursor: completion_cursor,
            replicated_final_end,
            materialization_backlog: metrics.materialization_lag,
            due_backlog: 0,
            completion_backlog: u64::try_from(replicated_final_end.saturating_sub(completion_cursor))
                .unwrap_or(u64::MAX),
            role_epoch: prospective_epoch,
            activation_epoch: self.message_store_config.timer_extended_activation_epoch,
            format_fingerprint,
            capability_version: 1,
        });
        let _ = source_cq_cursor;
        Ok(matches!(
            promotion_decision,
            crate::timer::timeline::TimelinePromotionDecision::Promotable
        ))
    }

    /// Creates one consistent Extended Timeline snapshot and publishes it to the promotion gate.
    ///
    /// Returns `Ok(None)` when snapshot support is not loaded or the resulting manifest is not
    /// promotable.
    ///
    /// # Errors
    ///
    /// Returns a storage error when snapshot creation fails operationally.
    #[cfg(feature = "extended_timeline")]
    pub fn create_extended_timer_snapshot(
        &self,
    ) -> Result<Option<rocketmq_store_api::TimerSnapshotManifest>, StoreError> {
        let Some(snapshot) = self.extended_timeline_snapshot.as_ref() else {
            return Ok(None);
        };
        let manifest = snapshot.create().map_err(|error| {
            store_write_error(StoreOperation::Admin, "failed to create Extended Timeline snapshot").with_source(error)
        })?;
        let Some(promotion_gate) = self.extended_timeline_promotion_gate.as_ref() else {
            return Ok(None);
        };
        let promotion_decision = promotion_gate.mark_snapshot_installed(manifest.clone());
        Ok(matches!(
            promotion_decision,
            crate::timer::timeline::TimelinePromotionDecision::Promotable
        )
        .then_some(manifest))
    }

    /// Releases snapshot GC pins after the artifact has been durably installed elsewhere.
    #[cfg(feature = "extended_timeline")]
    pub fn release_extended_timer_snapshot(
        &self,
        manifest: &rocketmq_store_api::TimerSnapshotManifest,
    ) -> Result<(), StoreError> {
        self.extended_timeline_snapshot
            .as_ref()
            .ok_or_else(|| store_unsupported_error(StoreOperation::Admin, "Extended Timeline snapshot is not enabled"))?
            .release(manifest)
            .map_err(|error| {
                store_write_error(StoreOperation::Admin, "failed to release Extended Timeline snapshot")
                    .with_source(error)
            })
    }

    #[cfg(all(test, feature = "extended_timeline"))]
    pub(crate) fn extended_timeline_engine_for_test(&self) -> Option<ExtendedTimelineEngine> {
        self.extended_timeline_engine.clone()
    }

    #[cfg(all(test, feature = "extended_timeline"))]
    pub(crate) fn extended_timeline_completion_for_test(&self) -> Option<Arc<TimelineCompletionReconciler>> {
        self.extended_timeline_completion_reconciler.clone()
    }

    /// The internal write path timer delivery uses, which accepts reserved timer properties.
    #[cfg(all(test, feature = "extended_timeline"))]
    pub(crate) fn timer_message_write_handle_for_test(&self) -> TimerMessageWriteHandle {
        self.timer_message_write_handle()
    }

    pub(super) fn refresh_controller_confirm_offset_after_role_change(&self) {
        if !self.broker_config.enable_controller_mode {
            return;
        }

        let min_phy_offset = self.get_min_phy_offset();
        let max_phy_offset = self.get_max_phy_offset().max(min_phy_offset);
        let next_confirm_offset = match self.store_runtime_state.broker_role() {
            BrokerRole::Slave => self.commit_log.get_confirm_offset_directly(),
            _ => self.commit_log.get_confirm_offset(),
        };
        self.publish_confirm_offset(next_confirm_offset.clamp(min_phy_offset, max_phy_offset));
    }
}

pub fn parse_delay_level(level_string: &str) -> (BTreeMap<i32, i64>, i32) {
    let mut delay_level_table = BTreeMap::new();

    let mut max_delay_level = 0;

    for (i, value) in level_string.split_whitespace().enumerate() {
        let Some(ch) = value.chars().last() else {
            continue;
        };
        let tu = match ch {
            's' => 1000,
            'm' => 1000 * 60,
            'h' => 1000 * 60 * 60,
            'd' => 1000 * 60 * 60 * 24,
            _ => continue,
        };

        let level = i as i32 + 1;
        if level > max_delay_level {
            max_delay_level = level;
        }

        let num_str = &value[0..value.len() - 1];
        let Ok(num) = num_str.parse::<i64>() else {
            continue;
        };
        let Some(delay_time_millis) = num.checked_mul(tu) else {
            continue;
        };
        delay_level_table.insert(level, delay_time_millis);
    }

    (delay_level_table, max_delay_level)
}

#[cfg(test)]
mod source_promotion_tests {
    use super::*;

    #[derive(Debug, thiserror::Error)]
    #[error("typed timeline source")]
    struct TimelineSource;

    fn assert_typed_source(error: &StoreError) {
        assert!(std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<TimelineSource>())
            .is_some());
        assert!(!error.to_string().contains("typed timeline source"));
    }

    #[test]
    fn timeline_promotions_keep_typed_sources_out_of_private_detail() {
        let read = store_read_source_error(StoreOperation::Load, "open timeline", TimelineSource);
        assert_eq!(read.descriptor(), &rocketmq_error::STORAGE_READ_FAILED);
        assert_typed_source(&read);

        let config = store_config_source_error(StoreOperation::Load, "validate snapshot", TimelineSource);
        assert_eq!(config.descriptor(), &rocketmq_error::STORAGE_REQUEST_INVALID);
        assert_eq!(config.component(), StoreComponent::Configuration);
        assert_typed_source(&config);

        let internal = store_internal_source_error(StoreOperation::Admin, "promote timeline", TimelineSource);
        assert_eq!(internal.descriptor(), &rocketmq_error::STORAGE_INTERNAL_FAILURE);
        assert_typed_source(&internal);
    }
}

#[cfg(all(test, feature = "tieredstore"))]
mod tiered_reader_tests {
    use rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy;
    use rocketmq_tieredstore::FileSegmentType;
    use rocketmq_tieredstore::TieredFileSegment;
    use rocketmq_tieredstore::TieredLifecycle;
    use rocketmq_tieredstore::TieredMessageFetcher;
    use rocketmq_tieredstore::TieredStorageLevel;
    use rocketmq_tieredstore::TieredStore;
    use rocketmq_tieredstore::TieredStoreConfig;
    use rocketmq_tieredstore::TieredStoreProvider;
    use tempfile::TempDir;

    use super::*;

    const FILE_SIZE: u64 = 64 * 1024;
    const DEADLINE: Duration = Duration::from_secs(10);

    async fn open(root: &TempDir) -> LocalFileMessageStore {
        open_with(root, None).await
    }

    async fn open_with(root: &TempDir, pull_limit: Option<usize>) -> LocalFileMessageStore {
        let mut store = load_with(root, Some(tiered_config(root, pull_limit))).await;
        store.start().await.unwrap();
        store
    }

    fn tiered_config(root: &TempDir, pull_limit: Option<usize>) -> TieredStoreConfig {
        let mut tiered = TieredStoreConfig {
            storage_level: TieredStorageLevel::Force,
            store_path_root_dir: root.path().join("tiered"),
            delete_file_enable: false,
            group_commit_timeout: Duration::from_millis(50),
            retry_backoff_initial: Duration::from_millis(10),
            retry_backoff_max: Duration::from_millis(40),
            ..TieredStoreConfig::default()
        };
        if let Some(limit) = pull_limit {
            tiered.storage_level = TieredStorageLevel::NotInDisk;
            tiered.max_buffered_bytes = limit;
            tiered.message_index_enable = false;
        }
        tiered
    }

    async fn load_with(root: &TempDir, tiered_store_config: Option<TieredStoreConfig>) -> LocalFileMessageStore {
        load_with_retention(root, tiered_store_config, 0).await
    }

    async fn load_with_retention(
        root: &TempDir,
        tiered_store_config: Option<TieredStoreConfig>,
        file_reserved_time: usize,
    ) -> LocalFileMessageStore {
        load_with_policy(root, tiered_store_config, file_reserved_time, None).await
    }

    async fn load_with_policy(
        root: &TempDir,
        tiered_store_config: Option<TieredStoreConfig>,
        file_reserved_time: usize,
        disabled: Option<&str>,
    ) -> LocalFileMessageStore {
        load_with_role(
            root,
            tiered_store_config,
            file_reserved_time,
            disabled,
            BrokerRole::AsyncMaster,
        )
        .await
    }

    async fn load_with_role(
        root: &TempDir,
        tiered_store_config: Option<TieredStoreConfig>,
        file_reserved_time: usize,
        disabled: Option<&str>,
        broker_role: BrokerRole,
    ) -> LocalFileMessageStore {
        let config = MessageStoreConfig {
            broker_role,
            store_path_root_dir: root.path().to_string_lossy().to_string().into(),
            mapped_file_size_commit_log: FILE_SIZE as _,
            ha_listen_port: 0,
            flush_disk_type: FlushDiskType::AsyncFlush,
            timer_wheel_enable: false,
            file_reserved_time,
            delete_when: "99".into(),
            delete_commit_log_files_interval: 0,
            destroy_mapped_file_interval_forcibly: 0,
            tiered_store_config,
            ..MessageStoreConfig::default()
        };
        let mut store = LocalFileMessageStore::try_new(
            Arc::new(config),
            MicroBatchPolicy::disabled(1).unwrap(),
            Arc::new(StoreRuntimeConfig {
                broker_identity: rocketmq_model::common::broker::broker_identity::BrokerIdentity {
                    broker_cluster_name: "tiered-test-cluster".into(),
                    broker_name: "tiered-test-broker".into(),
                    ..Default::default()
                },
                ..Default::default()
            }),
            Arc::new(DashMap::new()),
            None,
            false,
            crate::runtime::test_service_context("tiered-reader"),
        )
        .unwrap()
        .unwrap();
        store.wire_owned_root_dependencies().unwrap();
        store.init().await.unwrap();
        if let Some(topic) = disabled {
            let mut config = rocketmq_model::common::config::TopicConfig::with_queues(topic, 1, 1);
            config.attributes.insert("tiered.enable".into(), "false".into());
            store.topic_config_table.insert(topic.into(), Arc::new(config));
        }
        assert!(store.load().await);
        store
            .clean_commit_log_service
            .set_disk_clean_decision_override(Some(DiskCleanDecision::default()));
        store
    }

    async fn send(store: &mut LocalFileMessageStore, topic: &'static str, count: usize) {
        let first = store
            .get_max_offset_in_queue(&CheetahString::from_static_str(topic), 0)
            .max(0) as usize;
        for i in first..first + count {
            let mut msg = crate::append::test_message();
            msg.message_mut().set_topic(CheetahString::from_static_str(topic));
            msg.metadata_mut().queue_id = 0;
            msg.message_mut().set_body(Some(Bytes::from(vec![i as u8; 3_000])));
            let result = store.put_message(msg).await;
            assert_eq!(result.put_message_status(), PutMessageStatus::PutOk);
        }
        let end = store.commit_log.get_max_offset();
        while store.try_flush().unwrap().durable < end {
            tokio::task::yield_now().await;
        }
    }

    async fn local(store: &LocalFileMessageStore, topic: &'static str, count: i64) {
        let drained = store
            .reput_message_service
            .notify_handle()
            .wait_until_dispatched(DEADLINE)
            .await;
        let actual = store.get_max_offset_in_queue(&CheetahString::from_static_str(topic), 0);
        assert_eq!(actual, count, "local consume queue for {topic}");
        assert!(drained, "reput must not wait for the tiered worker");
    }

    async fn until(condition: impl Fn() -> bool) {
        tokio::time::timeout(DEADLINE, async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("tiered dispatcher did not make progress");
    }

    async fn uploaded(store: &LocalFileMessageStore, topic: &str, count: i64) {
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        if count > 0 {
            pull_tail(tiered, topic, count).await;
        } else {
            assert_eq!(tiered.pull_dispatcher().unwrap().watermarks().state(topic, 0), None);
        }
        for offset in 0..count {
            let result = tiered
                .fetcher()
                .get_message(topic.to_owned(), 0, offset, 1)
                .await
                .unwrap();
            assert_eq!(
                result.messages.len(),
                1,
                "{topic} offset {offset}, status {:?}, max {}",
                result.status,
                result.max_offset
            );
            assert!(result.messages[0]
                .bytes
                .windows(3_000)
                .any(|body| body == [offset as u8; 3_000]));
        }
    }

    #[tokio::test]
    async fn tiered_role_slave_starts_read_only_and_resumes_from_its_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let config = tiered_config(&root, Some(1 << 20));
        let mut store = load_with_role(&root, Some(config.clone()), 0, None, BrokerRole::Slave).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        let metadata = tiered
            .inner()
            .tiered_state_root()
            .join("config/tieredStoreMetadata.json");
        assert!(!metadata.exists(), "an empty replica must not initialize a layout");
        assert_eq!(tiered.minimum_pinned_wal_segment(), None);
        store.sync_broker_role(BrokerRole::AsyncMaster);
        send(&mut store, "role", 2).await;
        local(&store, "role", 2).await;
        uploaded(&store, "role", 2).await;
        store.shutdown().await;
        drop(tiered);
        drop(store);

        let mut store = load_with_role(&root, Some(config), 0, None, BrokerRole::Slave).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        assert_eq!(tiered.minimum_pinned_wal_segment(), None);
        uploaded(&store, "role", 2).await;
        assert!(store.sync_broker_role_with_term(BrokerRole::AsyncMaster, 3).unwrap());
        send(&mut store, "role", 1).await;
        local(&store, "role", 3).await;
        uploaded(&store, "role", 3).await;
        // The CQ becomes readable inside the commit, before the worker
        // publishes its count. Join it before asserting the final total.
        store.shutdown().await;
        assert!(!tiered.inner().pull_dispatcher().unwrap().shutdown_report().deferred);
        assert_eq!(tiered.inner().metrics().messages_dispatch_total(), 1);
    }

    #[tokio::test]
    async fn tiered_role_demotion_drains_the_batch_before_releasing_the_wal() {
        let root = tempfile::tempdir().unwrap();
        let mut config = tiered_config(&root, Some(1 << 20));
        config.group_commit_timeout = Duration::from_secs(120);
        let mut store = load_with(&root, Some(config)).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        let pull = tiered.inner().pull_dispatcher().unwrap();
        send(&mut store, "drain", 2).await;
        local(&store, "drain", 2).await;
        // Both payloads must already belong to the partial group.
        until(|| pull.buffered_bytes() >= 2 * 3_000).await;
        assert!(store.sync_broker_role_with_term(BrokerRole::Slave, 2).unwrap());
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        assert_eq!(pull.buffered_bytes(), 0);
        assert_eq!(pull.checkpointed_queues().await.unwrap()[0].max_offset, 2);
        uploaded(&store, "drain", 2).await;
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_topic_filter_advances_without_creating_a_queue() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        let topic = "SELF_TEST_TOPIC";
        send(&mut store, topic, 1).await;
        local(&store, topic, 1).await;
        uploaded(&store, topic, 0).await;
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        let result = tiered.fetcher().get_message(topic.to_owned(), 0, 0, 1).await.unwrap();
        assert_eq!(
            result.status,
            rocketmq_tieredstore::fetcher::TieredGetMessageStatus::NoMatchedLogicQueue
        );
        assert!(!tiered.tiered_data_root().unwrap().join(topic).exists());
        let path = tiered.tiered_state_root().join("config/tieredStoreMetadata.json");
        store.shutdown().await;
        if path.exists() {
            assert!(!std::fs::read_to_string(path).unwrap().contains(topic));
        }
    }

    #[tokio::test]
    async fn tiered_topic_filter_keeps_interleaved_uploads_healthy() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        let filtered = [
            "tiered-test-cluster",
            "tiered-test-broker",
            "rmq_sys_REVIVE_LOG_test",
            "%LMQ%orders",
            "rmq_sys_internal",
            "SELF_TEST_TOPIC",
        ];
        for (offset, topic) in filtered.into_iter().enumerate() {
            send(&mut store, topic, 1).await;
            send(&mut store, "orders", 1).await;
            // The next send uses the published local CQ offset as its payload marker.
            local(&store, "orders", offset as i64 + 1).await;
        }
        uploaded(&store, "orders", filtered.len() as i64).await;
        let tiered = store.tiered_store.as_ref().unwrap().inner();
        assert_eq!(tiered.pull_dispatcher().unwrap().watermarks().summary().blocked, 0);
        for topic in filtered {
            assert_eq!(tiered.consume_queue_min_offset(topic, 0), None, "{topic}");
            assert!(!tiered.tiered_data_root().unwrap().join(topic).exists());
        }
        let path = tiered.tiered_state_root().join("config/tieredStoreMetadata.json");
        store.shutdown().await;
        let metadata = std::fs::read_to_string(path).unwrap();
        assert!(metadata.contains("orders"));
        for topic in filtered {
            assert!(!metadata.contains(topic), "{topic}");
        }
    }

    #[tokio::test]
    async fn tiered_crc_failure_returns_the_intact_local_frame() {
        let root = tempfile::tempdir().unwrap();
        let mut config = tiered_config(&root, None);
        config.crc_check_enable = true;
        config.read_ahead_cache_enable = false;
        let mut store = load_with(&root, Some(config)).await;
        store.start().await.unwrap();
        send(&mut store, "Orders", 1).await;
        local(&store, "Orders", 1).await;
        uploaded(&store, "Orders", 1).await;

        let path = store
            .tiered_store
            .as_ref()
            .unwrap()
            .inner()
            .tiered_data_root()
            .unwrap()
            .join("Orders/0/COMMIT_LOG/cfcd208400000000000000000000");
        let original = Bytes::from(std::fs::read(&path).unwrap());
        let body = rocketmq_protocol::message::frame::FrameView::parse(&original)
            .unwrap()
            .layout()
            .body
            .clone();
        let mut damaged = original.to_vec();
        damaged[body.start] ^= 1;
        std::fs::write(path, damaged).unwrap();

        let result = store
            .get_message(&"group".into(), &"Orders".into(), 0, 0, 1, None)
            .await
            .unwrap();
        assert_eq!(result.message_count(), 1);
        assert_eq!(result.message_mapped_list()[0].get_buffer(), original.as_ref());
        assert!(store.tiered_store.as_ref().unwrap().inner().fetcher().crc_failures() > 0);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn file_rolls_do_not_stop_local_or_tiered_dispatch() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        send(&mut store, "A", 60).await;
        send(&mut store, "B", 40).await;
        assert!(store.commit_log.get_max_offset() >= 3 * FILE_SIZE as i64);
        local(&store, "B", 40).await;
        local(&store, "A", 60).await;
        uploaded(&store, "A", 60).await;
        uploaded(&store, "B", 40).await;
        store.shutdown().await;
        drop(store);

        let mut restarted = open(&root).await;
        send(&mut restarted, "B", 40).await;
        local(&restarted, "B", 80).await;
        uploaded(&restarted, "A", 60).await;
        uploaded(&restarted, "B", 80).await;
        restarted.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_wal_pin_reads_durable_cursors_without_forcing_a_checkpoint() {
        let root = tempfile::tempdir().unwrap();
        let mut config = tiered_config(&root, Some(1 << 20));
        config.metadata_flush_interval = Duration::from_secs(3600);
        let mut store = load_with(&root, Some(config)).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        let path = tiered
            .inner()
            .tiered_state_root()
            .join("config/tieredStoreMetadata.json");
        let before = std::fs::read(&path).unwrap_or_default();
        send(&mut store, "A", 4).await;
        local(&store, "A", 4).await;
        uploaded(&store, "A", 4).await;
        // Uploaded, but a crash would forget the cursor: keep the local log.
        assert_eq!(tiered.sample_pin(), 0);
        assert_eq!(std::fs::read(&path).unwrap_or_default(), before);

        let pull = tiered.inner().pull_dispatcher().unwrap();
        pull.checkpointed_queues().await.unwrap();
        assert_ne!(std::fs::read(&path).unwrap(), before);
        assert!(tiered.sample_pin() > 0);
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_metadata_write_failure_keeps_local_data_pinned_and_consumers_running() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        let blocker = tiered
            .inner()
            .tiered_state_root()
            .join("config/tieredStoreMetadata.json.tmp");
        std::fs::create_dir_all(&blocker).unwrap();
        send(&mut store, "A", 1).await;
        uploaded(&store, "A", 1).await;
        let pull = tiered.inner().pull_dispatcher().unwrap();
        for _ in 0..3 {
            assert!(pull.checkpointed_queues().await.is_err());
        }
        send(&mut store, "B", 40).await;
        local(&store, "B", 40).await;
        assert_eq!(tiered.minimum_pinned_wal_segment(), Some(0));
        std::fs::remove_dir(blocker).unwrap();
        uploaded(&store, "B", 40).await;
        assert!(pull.checkpointed_queues().await.is_ok());
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        assert!(tiered.is_dispatch_ready());
        store.shutdown().await;
    }

    #[tokio::test]
    async fn stopped_worker_keeps_unuploaded_files_pinned() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        tiered.shutdown().await.unwrap();
        send(&mut store, "A", 60).await;
        local(&store, "A", 60).await;
        for file in std::fs::read_dir(root.path().join("commitlog")).unwrap() {
            let file = std::fs::OpenOptions::new()
                .write(true)
                .open(file.unwrap().path())
                .unwrap();
            file.sync_all().unwrap();
            file.set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1))
                .unwrap();
        }
        store.clean_commit_log_service.execute_delete_files_manually();
        store.clean_commit_log_service.run();
        assert_eq!(
            store.get_min_phy_offset(),
            0,
            "cleanup removed unuploaded CommitLog files"
        );
        assert_eq!(tiered.minimum_pinned_wal_segment(), Some(0));
        store.shutdown().await;
    }
    #[tokio::test]
    async fn restart_does_not_put_a_large_upload_backlog_in_front_of_new_consumers() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        send(&mut store, "backlog", 1).await;
        local(&store, "backlog", 1).await;
        uploaded(&store, "backlog", 1).await;
        store.tiered_store.as_ref().unwrap().shutdown().await.unwrap();
        send(&mut store, "backlog", 399).await;
        local(&store, "backlog", 400).await;
        store.shutdown().await;
        drop(store);
        let mut restarted = open(&root).await;
        send(&mut restarted, "live", 1).await;
        local(&restarted, "live", 1).await;
        uploaded(&restarted, "live", 1).await;
        uploaded(&restarted, "backlog", 400).await;
        restarted.shutdown().await;
    }

    #[tokio::test]
    async fn forced_expiry_seals_the_old_extent_and_keeps_the_first_surviving_message() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open(&root).await;
        send(&mut store, "A", 1).await;
        local(&store, "A", 1).await;
        uploaded(&store, "A", 1).await;
        store.tiered_store.as_ref().unwrap().shutdown().await.unwrap();
        send(&mut store, "A", 60).await;
        local(&store, "A", 61).await;
        store
            .clean_commit_log_service
            .set_disk_clean_decision_override(Some(DiskCleanDecision {
                should_delete: true,
                clean_immediately: true,
            }));
        store.clean_commit_log_service.run();
        let minimum = store.get_min_phy_offset();
        assert!(minimum > 0);
        let mut first = None;
        store.commit_log.read_handle().walk_records(
            minimum,
            store.commit_log.get_max_offset(),
            FILE_SIZE as usize,
            |request| {
                first.get_or_insert(request.consume_queue_offset);
            },
        );
        let first = first.unwrap();
        assert!(first > 1);
        store.shutdown().await;
        drop(store);

        let mut restarted = open(&root).await;
        let tiered = restarted.tiered_store.as_ref().unwrap().inner();
        pull_tail(tiered, "A", 61).await;
        let fetcher = tiered.fetcher();
        let gap = fetcher.get_message("A".into(), 0, 1, 1).await.unwrap();
        assert!(gap.messages.is_empty());
        assert_eq!(gap.next_begin_offset, first);
        for offset in [0, first, 60] {
            let message = fetcher.get_message("A".into(), 0, offset, 1).await.unwrap();
            assert_eq!(message.messages.len(), 1);
            assert!(message.messages[0]
                .bytes
                .windows(3_000)
                .any(|body| body == [offset as u8; 3_000]));
        }
        restarted.shutdown().await;
    }

    async fn pull_tail<P: TieredStoreProvider>(store: &TieredStore<P>, topic: &str, count: i64) {
        tokio::time::timeout(DEADLINE, async {
            loop {
                let result = store
                    .fetcher()
                    .get_message(topic.to_owned(), 0, count - 1, 1)
                    .await
                    .unwrap();
                if let Some(last) = result.messages.first() {
                    assert_eq!(last.queue_offset, count - 1);
                    assert_eq!(result.max_offset, count);
                    assert!(last.bytes.windows(3_000).any(|body| body == [(count - 1) as u8; 3_000]));
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("idle queue never caught up");
    }

    #[test]
    fn tiered_copy_lag_must_be_less_than_local_retention_before_open() {
        let root = tempfile::tempdir().unwrap();
        for (hours, millis, valid) in [
            (0, 0, true),
            (0, 1, false),
            (1, 3_599_999, true),
            (1, 3_600_000, false),
            (1, 3_600_001, false),
        ] {
            let mut tiered = serde_json::to_value(tiered_config(&root, None)).unwrap();
            tiered["copyLagMillis"] = serde_json::json!(millis);
            let config = MessageStoreConfig {
                file_reserved_time: hours,
                tiered_store_config: Some(serde_json::from_value(tiered).unwrap()),
                ..Default::default()
            };
            assert_eq!(
                LocalFileMessageStore::tiered_store_open_plan(&config).is_some(),
                valid,
                "{hours}h / {millis}ms"
            );
        }
        assert!(!root.path().join("tiered").exists());
    }

    #[tokio::test]
    async fn tiered_lineage_live_truncation_fences_cached_reads_and_survives_restart() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open_with(&root, Some(1 << 20)).await;
        let topic = CheetahString::from_static_str("history");
        send(&mut store, "history", 4).await;
        local(&store, "history", 4).await;
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        let pull = tiered.inner().pull_dispatcher().unwrap();
        pull_tail(tiered.inner(), "history", 4).await;
        let cut = store.get_commit_log_offset_in_queue(&topic, 0, 2);
        assert!(cut > 0);
        assert!(store.truncate_files(cut).unwrap());
        let old = tiered
            .inner()
            .fetcher()
            .get_message("history".into(), 0, 3, 1)
            .await
            .unwrap();
        assert!(old.messages.is_empty());
        until(|| pull.lineage_repairs() == 1).await;
        pull_tail(tiered.inner(), "history", 2).await;
        assert_eq!(store.get_max_offset_in_queue(&topic, 0), 2);
        store.shutdown().await;
        drop(tiered);
        drop(store);
        let mut reopened = open_with(&root, Some(1 << 20)).await;
        let tiered = reopened.tiered_store.as_ref().unwrap().clone();
        pull_tail(tiered.inner(), "history", 2).await;
        assert_eq!(tiered.inner().pull_dispatcher().unwrap().lineage_repairs(), 0);
        assert_eq!(tiered.metrics().messages_dispatch_total(), 0);
        reopened.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_topic_switch_releases_wal_and_skips_the_disabled_interval_after_restart() {
        use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy;
        let root = tempfile::tempdir().unwrap();
        let mut store = open_with(&root, Some(1 << 20)).await;
        send(&mut store, "switch", 2).await;
        local(&store, "switch", 2).await;
        uploaded(&store, "switch", 2).await;
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        tiered
            .inner()
            .pull_dispatcher()
            .unwrap()
            .set_topic_policy("switch", TieredTopicPolicy::Retain);
        send(&mut store, "switch", 60).await;
        local(&store, "switch", 62).await;
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        assert_eq!(tiered.inner().metrics().messages_dispatch_total(), 2);
        assert!(store.commit_log.get_max_offset() > (2 * FILE_SIZE) as i64);
        let deleted =
            store
                .commit_log
                .delete_expired_files_by_time_before(0, 0, 0, false, 10, tiered.cleanup_pin(false));
        assert!(deleted >= 1);
        assert!(store.get_min_phy_offset() >= FILE_SIZE as i64);
        uploaded(&store, "switch", 2).await;
        store.shutdown().await;
        drop(tiered);
        drop(store);

        let mut store = load_with_policy(&root, Some(tiered_config(&root, Some(1 << 20))), 0, Some("switch")).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        let pull = tiered.inner().pull_dispatcher().unwrap();
        assert!(pull.watermarks().state("switch", 0).is_none());
        send(&mut store, "switch", 2).await;
        local(&store, "switch", 64).await;
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        assert_eq!(tiered.inner().metrics().messages_dispatch_total(), 0);
        pull.set_topic_policy("switch", TieredTopicPolicy::Enabled);
        send(&mut store, "switch", 1).await;
        local(&store, "switch", 65).await;
        pull_tail(tiered.inner(), "switch", 65).await;
        assert_eq!(tiered.inner().metrics().messages_dispatch_total(), 1);
        let fetcher = tiered.inner().fetcher();
        for (offset, expected) in [(0, 1), (1, 1), (2, 0), (63, 0), (64, 1)] {
            let read = fetcher.get_message("switch".into(), 0, offset, 1).await.unwrap();
            assert_eq!(read.messages.len(), expected, "offset {offset}");
        }
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_copy_lag_pins_unuploaded_files_and_recovers_the_waiting_queue() {
        let root = tempfile::tempdir().unwrap();
        let mut config = tiered_config(&root, Some(1 << 20));
        config.copy_lag_millis = 60_000;
        config.copy_lag_bytes = 90_000;
        let mut store = load_with_retention(&root, Some(config), 1).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        send(&mut store, "lag", 60).await;
        local(&store, "lag", 60).await;
        assert!(store.commit_log.get_max_offset() > (2 * FILE_SIZE) as i64);

        // Wait for the sampler to move past the first file, up to the
        // unuploaded suffix. Expiry must leave that entire suffix readable.
        until(|| tiered.minimum_pinned_wal_segment() == Some(FILE_SIZE)).await;
        let pull = tiered.inner().pull_dispatcher().unwrap();
        let queues = pull.checkpointed_queues().await.unwrap();
        let cursor = queues
            .iter()
            .find(|q| q.topic == "lag" && q.queue_id == 0)
            .unwrap()
            .max_offset;
        assert!((1..60).contains(&cursor));
        assert_eq!(pull.buffered_bytes(), 0);
        let topic = CheetahString::from_static_str("lag");
        let position = store.get_commit_log_offset_in_queue(&topic, 0, cursor);
        assert_eq!(position as u64 / FILE_SIZE, 1);
        let deleted =
            store
                .commit_log
                .delete_expired_files_by_time_before(0, 0, 0, false, 10, tiered.cleanup_pin(false));
        assert_eq!(deleted, 1);
        assert_eq!(store.get_min_phy_offset(), FILE_SIZE as i64);
        for offset in cursor..60 {
            let result = store
                .get_message(&"group".into(), &topic, 0, offset, 1, None)
                .await
                .unwrap();
            assert_eq!(result.message_queue_offset(), &[offset as u64]);
        }
        store.shutdown().await;
        assert_eq!(tiered.inner().metrics().messages_dispatch_total(), cursor as u64);
        drop(tiered);
        drop(store);

        // Removing the delay on restart must release the pin without a new send.
        let mut restarted = open_with(&root, Some(1 << 20)).await;
        let tiered = restarted.tiered_store.as_ref().unwrap();
        pull_tail(tiered.inner(), "lag", 60).await;
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        restarted.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_pull_restarts_a_known_idle_queue_without_a_new_notification() {
        let root = tempfile::tempdir().unwrap();
        let mut store = open_with(&root, Some(1 << 20)).await;
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        assert!(
            tiered.inner().pull_dispatcher().is_some(),
            "pull mode did not install the local source"
        );
        send(&mut store, "idle", 1).await;
        local(&store, "idle", 1).await;
        pull_tail(tiered.inner(), "idle", 1).await;
        tiered.shutdown().await.unwrap();
        send(&mut store, "idle", 60).await;
        send(&mut store, "local-only", 1).await;
        local(&store, "idle", 61).await;
        local(&store, "local-only", 1).await;
        store.shutdown().await;
        drop(tiered);
        drop(store);

        let mut restarted = open_with(&root, Some(1 << 20)).await;
        let tiered = restarted.tiered_store.as_ref().unwrap();
        pull_tail(tiered.inner(), "idle", 61).await;
        assert_eq!(tiered.inner().consume_queue_min_offset("local-only", 0), None);
        assert!(!root.path().join("tiered/config/tieredDispatchProgress.bin").exists());
        assert!(!tiered
            .inner()
            .tiered_state_root()
            .join("config/tieredDispatchProgress.bin")
            .exists());
        restarted.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_pull_blocked_queue_pins_data_and_does_not_stop_another_queue() {
        let root = tempfile::tempdir().unwrap();
        let mut config = tiered_config(&root, Some(1 << 20));
        // A message that no tiered segment can hold.
        config.commit_log_segment_size = 1024;
        let mut store = load_with(&root, Some(config)).await;
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        assert!(tiered.inner().pull_dispatcher().is_some());
        send(&mut store, "oversize", 1).await;
        local(&store, "oversize", 1).await;
        until(|| !tiered.is_dispatch_ready()).await;

        let mut msg = crate::append::test_message();
        msg.message_mut().set_topic(CheetahString::from_static_str("small"));
        msg.metadata_mut().queue_id = 0;
        msg.message_mut().set_body(Some(Bytes::from_static(b"ok")));
        assert_eq!(
            store.put_message(msg).await.put_message_status(),
            PutMessageStatus::PutOk
        );
        local(&store, "small", 1).await;
        until(|| tiered.inner().consume_queue_min_offset("small", 0) == Some(0)).await;
        let info = store.get_runtime_info();
        assert_eq!(info["tieredDispatchReady"], "false");
        assert_eq!(info["tieredBlockedQueues"], "1");
        for key in [
            "tieredBackoffQueues",
            "tieredDegradedQueues",
            "tieredCommitFailures",
            "tieredQueueGaps",
            "tieredReadGapSkips",
            "tieredLineageRepairs",
            "tieredUploadCrcFailures",
            "tieredReadCrcFailures",
            "tieredCleanupFailures",
        ] {
            assert_eq!(info.get(key).map(String::as_str), Some("0"), "{key}");
        }
        assert_eq!(tiered.minimum_pinned_wal_segment(), Some(0));
        assert_eq!(tiered.cleanup_pin(true), None);
        store.shutdown().await;
    }

    #[derive(Default, Clone)]
    struct PausedProvider {
        inner: rocketmq_tieredstore::MemoryProvider,
        entered: Arc<Notify>,
        release: Arc<Notify>,
        paused: Arc<AtomicBool>,
    }

    impl TieredStoreProvider for PausedProvider {
        async fn create_segment(
            &self,
            _: StoreOperation,
            path: String,
            ty: FileSegmentType,
            base: u64,
            size: u64,
        ) -> Result<TieredFileSegment<Self>, StoreError> {
            let metadata = rocketmq_tieredstore::FileSegmentMetadata::new(path.clone(), ty, base);
            Ok(TieredFileSegment::new(path, ty, base, size, metadata, self.clone()))
        }

        async fn segment_size(&self, op: StoreOperation, path: String) -> Result<u64, StoreError> {
            self.inner.segment_size(op, path).await
        }

        async fn read(&self, op: StoreOperation, path: String, pos: u64, len: usize) -> Result<Bytes, StoreError> {
            self.inner.read(op, path, pos, len).await
        }

        async fn write(&self, op: StoreOperation, path: String, pos: u64, data: Bytes) -> Result<usize, StoreError> {
            if self.paused.load(Ordering::Acquire) {
                self.entered.notify_one();
                self.release.notified().await;
            }
            self.inner.write(op, path, pos, data).await
        }

        async fn delete(&self, op: StoreOperation, path: String) -> Result<(), StoreError> {
            self.inner.delete(op, path).await
        }
    }

    #[tokio::test]
    async fn tiered_pull_pins_every_file_before_the_first_calculation() {
        let root = tempfile::tempdir().unwrap();
        let mut store = load_with(&root, None).await;
        store.start().await.unwrap();
        send(&mut store, "preexisting", 100).await;
        local(&store, "preexisting", 100).await;
        store.shutdown().await;
        drop(store);

        let mut store = load_with(&root, Some(tiered_config(&root, Some(1 << 20)))).await;
        assert!(store.commit_log.get_max_offset() > 3 * FILE_SIZE as i64);
        assert_eq!(
            store.tiered_store.as_ref().unwrap().minimum_pinned_wal_segment(),
            Some(0)
        );
        for file in std::fs::read_dir(root.path().join("commitlog")).unwrap() {
            std::fs::File::options()
                .write(true)
                .open(file.unwrap().path())
                .unwrap()
                .set_modified(std::time::UNIX_EPOCH + Duration::from_secs(1))
                .unwrap();
        }
        store.clean_commit_log_service.execute_delete_files_manually();
        store.clean_commit_log_service.run();
        assert_eq!(store.get_min_phy_offset(), 0);
        store.start().await.unwrap();
        let tiered = store.tiered_store.as_ref().unwrap().clone();
        until(|| tiered.minimum_pinned_wal_segment().is_none()).await;
        assert_eq!(tiered.inner().consume_queue_min_offset("preexisting", 0), None);
        send(&mut store, "preexisting", 1).await;
        pull_tail(tiered.inner(), "preexisting", 101).await;
        store.shutdown().await;
    }

    #[tokio::test]
    async fn tiered_pull_hanging_provider_keeps_two_thousand_local_messages_readable() {
        use crate::tieredstore::local_queue_source::StoreLocalQueueSource;
        use crate::tieredstore::{PullWalPin, TieredCommitLogDispatcher};

        let root = tempfile::tempdir().unwrap();
        let mut store = load_with(&root, None).await;
        let log = store.commit_log.read_handle();
        let source = Arc::new(StoreLocalQueueSource::new(
            &store.consume_queue_store,
            log.clone(),
            store.message_store_config.clone(),
            store.max_delay_level,
            store.delay_level_table.clone(),
        ));
        let mut config = tiered_config(&root, Some(1 << 20));
        config.group_commit_count = 128;
        let provider = PausedProvider::default();
        let paused =
            TieredStore::with_provider(config, provider.clone(), store.runtime_scope.task_group("tiered-stall"))
                .unwrap()
                .unwrap()
                .with_local_source(Some(source.clone()))
                .unwrap();
        let pull = paused.pull_dispatcher().unwrap().clone();
        let lane = Arc::new(TieredCommitLogDispatcher(pull.clone()));
        assert!(lane.supports_parallel_dispatch());
        assert_eq!(lane.dispatch_progress_offset(0), None);
        store.add_dispatcher(lane);
        let pin = Arc::new(PullWalPin::new(
            log,
            FILE_SIZE,
            store.dispatcher.published_frontier_handle(),
            || 0,
            store.consume_queue_store.get_consume_queue_table(),
            source,
            store.runtime_scope.task_group("tiered-stall-pin"),
        ));
        paused.load().await.unwrap();
        paused.start().await.unwrap();
        pin.start(pull).await.unwrap();
        store.start().await.unwrap();
        until(|| pin.minimum_pinned_wal_segment().is_none()).await;

        provider.paused.store(true, Ordering::Release);
        send(&mut store, "stalled", 128).await;
        tokio::time::timeout(DEADLINE, provider.entered.notified())
            .await
            .unwrap();
        // send numbers bodies from the local CQ. It must be able to
        // publish the entire first group even while tiered I/O is stalled.
        local(&store, "stalled", 128).await;
        send(&mut store, "stalled", 1872).await;
        local(&store, "stalled", 2000).await;
        let group = CheetahString::from_static_str("local-reader");
        let topic = CheetahString::from_static_str("stalled");
        let mut offset = 0;
        while offset < 2000 {
            let result = store.get_message(&group, &topic, 0, offset, 32, None).await.unwrap();
            assert!(!result.message_mapped_list().is_empty());
            for (index, message) in result.message_mapped_list().iter().enumerate() {
                assert_eq!(result.message_queue_offset()[index], offset as u64);
                assert!(message
                    .get_bytes()
                    .unwrap()
                    .windows(3000)
                    .any(|body| body == [offset as u8; 3000]));
                offset += 1;
            }
            assert_eq!(result.next_begin_offset(), offset);
        }
        assert_eq!(offset, 2000);
        assert_eq!(pin.minimum_pinned_wal_segment(), Some(0));
        assert_eq!(paused.consume_queue_min_offset("stalled", 0), None);
        provider.paused.store(false, Ordering::Release);
        provider.release.notify_one();
        pull_tail(&paused, "stalled", 2000).await;
        until(|| pin.minimum_pinned_wal_segment().is_none()).await;
        assert_eq!(paused.consume_queue_min_offset("stalled", 0), Some(0));
        let mut next = 0_i64;
        let fetcher = paused.fetcher();
        while next < 2000 {
            let result = fetcher.get_message(topic.to_string(), 0, next, 32).await.unwrap();
            assert!(!result.messages.is_empty());
            for message in result.messages {
                assert_eq!(message.queue_offset, next);
                assert!(message.bytes.windows(3000).any(|body| body == [next as u8; 3000]));
                next += 1;
            }
        }
        assert_eq!(next, 2000);

        // A later stall must protect the first *outstanding* file even when
        // earlier segments are eligible for retention cleanup.
        provider.paused.store(true, Ordering::Release);
        send(&mut store, "stalled", 128).await;
        local(&store, "stalled", 2128).await;
        tokio::time::timeout(DEADLINE, provider.entered.notified())
            .await
            .unwrap();
        let position = store.get_commit_log_offset_in_queue(&topic, 0, 2000);
        let segment = position as u64 / FILE_SIZE * FILE_SIZE;
        assert!(segment > 0);
        until(|| pin.minimum_pinned_wal_segment() == Some(segment)).await;
        provider.paused.store(false, Ordering::Release);
        provider.release.notify_one();
        pull_tail(&paused, "stalled", 2128).await;
        pin.shutdown().await.unwrap();
        paused.shutdown().await.unwrap();
        store.shutdown().await;
    }
}
