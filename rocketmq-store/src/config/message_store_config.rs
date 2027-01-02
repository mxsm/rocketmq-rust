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

use std::collections::HashMap;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::path::PathBuf;

use cheetah_string::CheetahString;
use rocketmq_model::common::broker::broker_role::BrokerRole;
use rocketmq_model::common::mix_all;
use rocketmq_store_api::TimerAdmissionRoute;
use rocketmq_store_api::TimerFileFormat;
use rocketmq_store_api::TimerStoreMode;
use rocketmq_store_local::config::local_store::LocalCleanupConfig;
use rocketmq_store_local::config::local_store::LocalQueryConfig;
use rocketmq_store_local::config::local_store::LocalRecoveryConfig;
use rocketmq_store_local::config::local_store::LocalReputConfig;
use rocketmq_store_local::config::local_store::LocalStoreConfig;
use serde::Deserialize;

use super::timer_native_config::TimerNativeConfig;
use super::timer_store_config::TimerStoreConfig;

use crate::base::store_enum::StoreType;
use crate::config::flush_disk_type::FlushDiskType;
use crate::queue::single_consume_queue::CQ_STORE_UNIT_SIZE;

pub const LOCAL_FILE_CONSUME_QUEUE_RECOVERY_PARALLELISM_SAFETY_CAP: usize = 8;

/// Default value functions for Serde deserialization
mod defaults {
    use super::*;

    pub fn store_path_root_dir() -> CheetahString {
        store_path_root_dir_in(dirs::home_dir())
    }

    /// Empty without a home directory. The Broker then asks for `storePathRootDir`.
    pub(super) fn store_path_root_dir_in(home: Option<PathBuf>) -> CheetahString {
        home.map(|home| home.join("store").to_string_lossy().into_owned().into())
            .unwrap_or_default()
    }

    pub fn mapped_file_size_commit_log() -> usize {
        // Every unit test opens a store of its own. On Linux each mapped file takes all its disk
        // space up front, and it keeps it until the process ends if the store is never dropped,
        // even after the test deleted the file. At the production sizes they fill a CI runner.
        if cfg!(test) {
            16 * 1024 * 1024
        } else {
            1024 * 1024 * 1024 // 1GB
        }
    }

    pub fn compaction_mapped_file_size() -> usize {
        100 * 1024 * 1024 // 100MB
    }

    pub fn compaction_cq_mapped_file_size() -> usize {
        10 * 1024 * 1024 // 10MB
    }

    pub fn compaction_schedule_internal() -> usize {
        15 * 60 * 1000 // 15 minutes
    }

    pub fn max_offset_map_size() -> usize {
        100 * 1024 * 1024 // 100MB
    }

    pub fn compaction_thread_num() -> usize {
        6
    }

    pub fn mapped_file_size_timer_log() -> usize {
        100 * 1024 * 1024 // 100MB
    }

    pub fn timer_precision_ms() -> u64 {
        1000 // 1 second
    }

    pub fn timer_roll_window_slot() -> usize {
        3600 * 24 * 2 // 2 days
    }

    pub fn timer_flush_interval_ms() -> usize {
        1000 // 1 second
    }

    pub const fn timer_enable_retry_until_success() -> bool {
        true
    }

    pub fn timer_get_message_thread_num() -> usize {
        3
    }

    pub fn timer_put_message_thread_num() -> usize {
        3
    }

    pub fn timer_store_mode() -> TimerStoreMode {
        TimerStoreMode::JavaCompat
    }

    pub fn timer_extended_admission_horizon_days() -> u16 {
        3
    }

    pub fn timer_pipeline_queue_messages() -> usize {
        4_096
    }

    pub fn timer_pipeline_queue_bytes() -> usize {
        64 * 1024 * 1024
    }

    pub fn timer_source_batch_messages() -> usize {
        64
    }

    pub fn timer_due_batch_messages() -> usize {
        64
    }

    pub fn timer_completion_gap_limit() -> usize {
        16_384
    }

    pub fn timer_retry_max_attempts() -> u32 {
        8
    }

    pub fn timer_retry_initial_backoff_ms() -> u64 {
        50
    }

    pub fn timer_retry_max_backoff_ms() -> u64 {
        30_000
    }

    pub fn timer_rocksdb_precision_ms() -> u64 {
        1000
    }

    pub fn timer_rocksdb_roll_max_tps() -> f64 {
        8000.0
    }

    pub fn timer_rocksdb_time_expired_max_tps() -> f64 {
        200000.0
    }

    pub fn timer_rocksdb_roll_interval_hours() -> usize {
        1
    }

    pub fn timer_rocksdb_roll_range_hours() -> usize {
        2
    }

    pub fn max_rocksdb_index_query_days() -> usize {
        7
    }

    pub fn max_lmq_consume_queue_num() -> usize {
        20_000
    }

    pub fn pop_rocksdb_block_cache_size() -> usize {
        256 * 1024 * 1024
    }

    pub fn pop_rocksdb_write_buffer_size() -> usize {
        32 * 1024 * 1024
    }

    pub fn rocksdb_block_cache_budget_bytes() -> usize {
        1024 * 1024 * 1024
    }

    pub fn rocksdb_write_buffer_budget_bytes() -> usize {
        512 * 1024 * 1024
    }

    pub fn timer_recall_to_time_wheel_enable() -> bool {
        true
    }

    pub fn timer_recall_to_timeline_enable() -> bool {
        true
    }

    pub fn timer_max_delay_sec() -> u64 {
        3600 * 24 * 3
    }

    pub fn timer_wheel_enable() -> bool {
        true
    }

    pub fn disappear_time_after_start() -> i64 {
        -1
    }

    pub fn timer_check_metrics_when() -> String {
        "".to_string()
    }

    pub fn store_type() -> StoreType {
        StoreType::default()
    }

    pub fn use_separate_store_path_for_rocksdb_cq() -> bool {
        true
    }

    pub fn mapped_file_size_consume_queue() -> usize {
        // See `mapped_file_size_commit_log`.
        if cfg!(test) {
            30000 * 20
        } else {
            300000 * 20
        }
    }

    pub fn mapped_file_size_consume_queue_ext() -> usize {
        48 * 1024 * 1024 // 48MB
    }

    pub fn mapper_file_size_batch_consume_queue() -> usize {
        300000 * 46
    }

    pub fn bit_map_length_consume_queue_ext() -> usize {
        64
    }

    pub fn flush_interval_commit_log() -> i32 {
        500
    }

    pub fn commit_interval_commit_log() -> u64 {
        200
    }

    pub fn max_recovery_commit_log_files() -> usize {
        30
    }

    pub fn recovery_mode() -> RecoveryMode {
        RecoveryMode::default()
    }

    pub fn disk_space_warning_level_ratio() -> usize {
        90
    }

    pub fn disk_space_clean_forcibly_ratio() -> usize {
        85
    }

    pub fn flush_commit_log_timed() -> bool {
        true
    }

    pub fn store_io_hint_enable() -> bool {
        false
    }

    pub fn flush_interval_consume_queue() -> usize {
        1000
    }

    pub fn flush_interval_index() -> usize {
        10_000
    }

    pub fn clean_resource_interval() -> usize {
        10000
    }

    pub fn delete_commit_log_files_interval() -> usize {
        100
    }

    pub fn delete_consume_queue_files_interval() -> usize {
        100
    }

    pub fn destroy_mapped_file_interval_forcibly() -> usize {
        1000 * 120 // 2 minutes
    }

    pub fn redelete_hanged_file_interval() -> usize {
        1000 * 120 // 2 minutes
    }

    pub fn delete_when() -> String {
        "04".to_string()
    }

    pub fn disk_max_used_space_ratio() -> usize {
        75
    }

    pub fn delete_file_batch_max() -> usize {
        10
    }

    pub fn put_msg_index_hight_water() -> usize {
        600_000
    }

    pub fn file_reserved_time() -> usize {
        72
    }

    pub fn max_message_size() -> i32 {
        1024 * 1024 * 4 // 4MB
    }

    pub fn commit_commit_log_least_pages() -> i32 {
        4
    }

    pub fn flush_commit_log_least_pages() -> i32 {
        4
    }

    pub fn flush_consume_queue_least_pages() -> usize {
        2
    }

    pub fn flush_consume_queue_thorough_interval() -> usize {
        60_000
    }

    pub fn flush_commit_log_thorough_interval() -> i32 {
        1000 * 10 // 10 seconds
    }

    pub fn commit_commit_log_thorough_interval() -> u64 {
        200
    }

    pub fn max_transfer_bytes_on_message_in_memory() -> u64 {
        1024 * 256 // 256KB
    }

    pub fn max_transfer_count_on_message_in_memory() -> u64 {
        32
    }

    pub fn max_transfer_bytes_on_message_in_disk() -> u64 {
        1024 * 64 // 64KB
    }

    pub fn max_transfer_count_on_message_in_disk() -> u64 {
        8
    }

    pub fn access_message_in_memory_max_ratio() -> usize {
        40
    }

    pub fn message_index_enable() -> bool {
        true
    }

    pub fn max_hash_slot_num() -> u32 {
        // One index file takes 400 MB at the production size. See `mapped_file_size_commit_log`.
        if cfg!(test) {
            5000
        } else {
            5000000
        }
    }

    pub fn max_index_num() -> u32 {
        max_hash_slot_num() * 4
    }

    pub fn max_msgs_num_batch() -> usize {
        64
    }

    pub fn broker_role() -> BrokerRole {
        BrokerRole::default()
    }

    pub fn flush_disk_type() -> FlushDiskType {
        FlushDiskType::AsyncFlush
    }

    pub fn slave_timeout() -> usize {
        3_000
    }

    pub fn transient_store_pool_size() -> usize {
        5
    }

    pub fn sync_flush_timeout() -> u64 {
        1000 * 5 // 5 seconds
    }

    pub fn message_delay_level() -> String {
        "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h".to_string()
    }

    pub fn flush_delay_offset_interval() -> u64 {
        10_000 // 10 seconds
    }

    pub fn clean_file_forcibly_enable() -> bool {
        true
    }

    pub fn linux_file_preallocate_enable() -> bool {
        true
    }

    pub fn linux_memory_lock_warn_only() -> bool {
        true
    }

    pub fn os_page_cache_busy_timeout_mills() -> u64 {
        1000 // 1 second
    }

    pub fn auto_message_version_on_topic_len() -> bool {
        true
    }

    pub fn travel_cq_file_num_when_get_message() -> usize {
        1
    }

    pub fn total_replicas() -> usize {
        1
    }

    pub fn in_sync_replicas() -> i32 {
        1
    }

    pub fn min_in_sync_replicas() -> usize {
        1
    }

    pub fn ha_max_time_slave_not_catchup() -> usize {
        15_000
    }

    pub fn topic_queue_lock_num() -> usize {
        32
    }

    pub const fn commit_log_append_queue_capacity() -> usize {
        1024
    }

    pub const fn commit_log_append_queue_bytes() -> usize {
        64 * 1024 * 1024
    }

    pub const fn commit_log_micro_batch_enabled() -> bool {
        true
    }

    pub const fn commit_log_micro_batch_max_items() -> usize {
        32
    }

    pub const fn commit_log_micro_batch_max_bytes() -> usize {
        1024 * 1024
    }

    pub const fn commit_log_micro_batch_max_wait_micros() -> u64 {
        0
    }

    pub const fn max_ha_transfer_byte_in_second() -> usize {
        100 * 1024 * 1024
    }

    pub fn max_filter_message_size() -> i32 {
        16000
    }
    pub fn background_index_rebuild_batch_size() -> usize {
        64
    }
    pub fn background_index_rebuild_bytes_per_second() -> usize {
        32 * 1024 * 1024
    }
    pub fn background_index_rebuild_max_retries() -> usize {
        3
    }
    pub fn ha_housekeeping_interval() -> u64 {
        1000 * 20
    }
    pub fn ha_send_heartbeat_interval() -> u64 {
        1000 * 5
    }
    pub fn ha_listen_port() -> usize {
        10912
    }
    pub fn ha_listen_address() -> IpAddr {
        IpAddr::V4(Ipv4Addr::UNSPECIFIED)
    }
    pub fn default_query_max_num() -> usize {
        32
    }

    pub fn enable_async_reput() -> bool {
        true
    }

    pub const fn max_checksum_range() -> usize {
        1024 * 1024 * 1024
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LinuxStorageProfile {
    #[default]
    Balanced,
    LowLatency,
    HighThroughputReplication,
    SafeCompat,
}

impl LinuxStorageProfile {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Balanced => "balanced",
            Self::LowLatency => "low_latency",
            Self::HighThroughputReplication => "high_throughput_replication",
            Self::SafeCompat => "safe_compat",
        }
    }

    pub const fn settings(self) -> LinuxStorageProfileSettings {
        match self {
            Self::Balanced => LinuxStorageProfileSettings {
                transfer_engine: LinuxTransferEngine::Vectored,
                file_preallocate_enable: true,
                mapped_file_warm_mode: LinuxMappedFileWarmMode::Madvise,
                memory_lock_mode: LinuxMemoryLockMode::Off,
                memory_lock_warn_only: true,
                recovery_fadvise: LinuxRecoveryFadviseMode::Sequential,
                ha_sendfile_enable: false,
                io_uring_enable: false,
            },
            Self::LowLatency => LinuxStorageProfileSettings {
                transfer_engine: LinuxTransferEngine::Vectored,
                file_preallocate_enable: true,
                mapped_file_warm_mode: LinuxMappedFileWarmMode::MadviseTouch,
                memory_lock_mode: LinuxMemoryLockMode::ActiveWindow,
                memory_lock_warn_only: true,
                recovery_fadvise: LinuxRecoveryFadviseMode::Sequential,
                ha_sendfile_enable: false,
                io_uring_enable: false,
            },
            Self::HighThroughputReplication => LinuxStorageProfileSettings {
                transfer_engine: LinuxTransferEngine::Sendfile,
                file_preallocate_enable: true,
                mapped_file_warm_mode: LinuxMappedFileWarmMode::Madvise,
                memory_lock_mode: LinuxMemoryLockMode::Off,
                memory_lock_warn_only: true,
                recovery_fadvise: LinuxRecoveryFadviseMode::Sequential,
                ha_sendfile_enable: true,
                io_uring_enable: false,
            },
            Self::SafeCompat => LinuxStorageProfileSettings {
                transfer_engine: LinuxTransferEngine::Bytes,
                file_preallocate_enable: false,
                mapped_file_warm_mode: LinuxMappedFileWarmMode::Disabled,
                memory_lock_mode: LinuxMemoryLockMode::Off,
                memory_lock_warn_only: true,
                recovery_fadvise: LinuxRecoveryFadviseMode::Disabled,
                ha_sendfile_enable: false,
                io_uring_enable: false,
            },
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryMode {
    #[default]
    Strict,
    Balanced,
    Fast,
}

impl RecoveryMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Strict => "strict",
            Self::Balanced => "balanced",
            Self::Fast => "fast",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LinuxTransferEngine {
    #[default]
    Auto,
    Bytes,
    Vectored,
    Sendfile,
    IoUring,
}

impl LinuxTransferEngine {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Bytes => "bytes",
            Self::Vectored => "vectored",
            Self::Sendfile => "sendfile",
            Self::IoUring => "io_uring",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LinuxMappedFileWarmMode {
    Disabled,
    #[default]
    Madvise,
    Touch,
    MadviseTouch,
}

impl LinuxMappedFileWarmMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Madvise => "madvise",
            Self::Touch => "touch",
            Self::MadviseTouch => "madvise_touch",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LinuxMemoryLockMode {
    #[default]
    Off,
    ActiveWindow,
    ActiveFile,
}

impl LinuxMemoryLockMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Off => "off",
            Self::ActiveWindow => "active_window",
            Self::ActiveFile => "active_file",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum LinuxRecoveryFadviseMode {
    Disabled,
    #[default]
    Sequential,
}

impl LinuxRecoveryFadviseMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Sequential => "sequential",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LinuxStorageProfileSettings {
    pub transfer_engine: LinuxTransferEngine,
    pub file_preallocate_enable: bool,
    pub mapped_file_warm_mode: LinuxMappedFileWarmMode,
    pub memory_lock_mode: LinuxMemoryLockMode,
    pub memory_lock_warn_only: bool,
    pub recovery_fadvise: LinuxRecoveryFadviseMode,
    pub ha_sendfile_enable: bool,
    pub io_uring_enable: bool,
}

pub fn bounded_local_file_consume_queue_recovery_parallelism(
    configured_parallelism: usize,
    available_parallelism: usize,
) -> usize {
    let available_parallelism = available_parallelism.max(1);
    let upper_bound = available_parallelism.min(LOCAL_FILE_CONSUME_QUEUE_RECOVERY_PARALLELISM_SAFETY_CAP);
    let requested_parallelism = if configured_parallelism == 0 {
        upper_bound
    } else {
        configured_parallelism
    };
    requested_parallelism.clamp(1, upper_bound)
}

#[derive(Clone, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MessageStoreConfig {
    #[serde(default = "defaults::store_path_root_dir")]
    pub store_path_root_dir: CheetahString,

    #[serde(default)]
    pub store_path_commit_log: Option<CheetahString>,

    #[serde(default)]
    pub store_path_dledger_commit_log: Option<CheetahString>,

    #[serde(default)]
    pub store_path_epoch_file: Option<CheetahString>,

    #[serde(default)]
    pub store_path_broker_identity: Option<CheetahString>,

    #[serde(default)]
    pub read_only_commit_log_store_paths: Option<CheetahString>,

    #[serde(default = "defaults::mapped_file_size_commit_log")]
    pub mapped_file_size_commit_log: usize,

    #[serde(default = "defaults::compaction_mapped_file_size")]
    pub compaction_mapped_file_size: usize,

    #[serde(default = "defaults::compaction_cq_mapped_file_size")]
    pub compaction_cq_mapped_file_size: usize,

    #[serde(default = "defaults::compaction_schedule_internal")]
    pub compaction_schedule_internal: usize,

    #[serde(default = "defaults::max_offset_map_size")]
    pub max_offset_map_size: usize,

    #[serde(default = "defaults::compaction_thread_num")]
    pub compaction_thread_num: usize,

    #[serde(default)]
    pub enable_compaction: bool,

    #[serde(default = "defaults::mapped_file_size_timer_log")]
    pub mapped_file_size_timer_log: usize,

    #[serde(default = "defaults::timer_precision_ms")]
    pub timer_precision_ms: u64,

    #[serde(default = "defaults::timer_roll_window_slot")]
    pub timer_roll_window_slot: usize,

    #[serde(default = "defaults::timer_flush_interval_ms")]
    pub timer_flush_interval_ms: usize,

    #[serde(default = "defaults::timer_get_message_thread_num")]
    pub timer_get_message_thread_num: usize,

    #[serde(default = "defaults::timer_put_message_thread_num")]
    pub timer_put_message_thread_num: usize,

    #[serde(default = "defaults::timer_store_mode")]
    pub timer_store_mode: TimerStoreMode,

    /// On-disk format of the Java-compatible timer store. `java`, the default, reads and writes
    /// the files of an Apache RocketMQ 5.x Broker; `rust_v2` keeps the segmented Rust files.
    /// After a change, timers still held in the other format are delivered from it first.
    #[serde(default)]
    pub timer_file_format: TimerFileFormat,

    /// Enables the non-delivering Extended Timeline shadow pipeline.
    ///
    /// Deprecated with the Extended Timeline; `timer_native.shadow_enable` compares the native
    /// engine instead.
    #[serde(default)]
    pub timer_extended_shadow_enable: bool,

    /// Enables new Extended-owned admissions. Existing pending records continue to drain.
    #[serde(default)]
    pub timer_extended_admission_enable: bool,

    /// Persisted activation boundary separating old shadow records from formal ownership.
    #[serde(default)]
    pub timer_extended_activation_epoch: u64,

    /// Current canary horizon for new Extended admissions, independently capped at 400 days.
    #[serde(default = "defaults::timer_extended_admission_horizon_days")]
    pub timer_extended_admission_horizon_days: u16,

    /// Bounded resource limits for the independent Extended Timeline store.
    #[serde(default)]
    pub timer_store_config: TimerStoreConfig,

    /// Settings of the native timer engine, used under `timerStoreMode = native`.
    #[serde(default)]
    pub timer_native: TimerNativeConfig,

    #[serde(default = "defaults::timer_pipeline_queue_messages")]
    pub timer_pipeline_queue_messages: usize,

    #[serde(default = "defaults::timer_pipeline_queue_bytes")]
    pub timer_pipeline_queue_bytes: usize,

    #[serde(default = "defaults::timer_source_batch_messages")]
    pub timer_source_batch_messages: usize,

    #[serde(default = "defaults::timer_due_batch_messages")]
    pub timer_due_batch_messages: usize,

    #[serde(default = "defaults::timer_completion_gap_limit")]
    pub timer_completion_gap_limit: usize,

    #[serde(default = "defaults::timer_retry_max_attempts")]
    pub timer_retry_max_attempts: u32,

    #[serde(default = "defaults::timer_retry_initial_backoff_ms")]
    pub timer_retry_initial_backoff_ms: u64,

    #[serde(default = "defaults::timer_retry_max_backoff_ms")]
    pub timer_retry_max_backoff_ms: u64,

    #[serde(default)]
    pub timer_enable_disruptor: bool,

    #[serde(default)]
    pub timer_rocksdb_enable: bool,

    #[serde(default)]
    pub timer_rocksdb_stop_scan: bool,

    #[serde(default = "defaults::timer_rocksdb_precision_ms")]
    pub timer_rocksdb_precision_ms: u64,

    #[serde(default = "defaults::timer_rocksdb_roll_max_tps")]
    pub timer_rocksdb_roll_max_tps: f64,

    #[serde(default = "defaults::timer_rocksdb_time_expired_max_tps")]
    pub timer_rocksdb_time_expired_max_tps: f64,

    #[serde(default = "defaults::timer_rocksdb_roll_interval_hours")]
    pub timer_rocksdb_roll_interval_hours: usize,

    #[serde(default = "defaults::timer_rocksdb_roll_range_hours")]
    pub timer_rocksdb_roll_range_hours: usize,

    #[serde(default)]
    pub trans_rocksdb_enable: bool,

    #[serde(default = "defaults::max_rocksdb_index_query_days")]
    pub max_rocksdb_index_query_days: usize,

    #[serde(default = "defaults::pop_rocksdb_block_cache_size")]
    pub pop_rocksdb_block_cache_size: usize,

    #[serde(default = "defaults::pop_rocksdb_write_buffer_size")]
    pub pop_rocksdb_write_buffer_size: usize,

    #[serde(default = "defaults::timer_recall_to_time_wheel_enable")]
    pub timer_recall_to_time_wheel_enable: bool,

    #[serde(default = "defaults::timer_recall_to_timeline_enable")]
    pub timer_recall_to_timeline_enable: bool,

    #[serde(default)]
    pub timer_enable_check_metrics: bool,

    #[serde(default)]
    pub timer_intercept_delay_level: bool,

    #[serde(default = "defaults::timer_max_delay_sec")]
    pub timer_max_delay_sec: u64,

    /// Include the topic in newly written Recall keys using an unambiguous length-prefixed form.
    /// The Java-compatible default uses only the globally unique message key.
    #[serde(default)]
    pub timer_delete_key_with_topic: bool,

    #[serde(default = "defaults::timer_wheel_enable")]
    pub timer_wheel_enable: bool,

    #[serde(default = "defaults::disappear_time_after_start")]
    pub disappear_time_after_start: i64,

    #[serde(default)]
    pub timer_stop_enqueue: bool,

    #[serde(default = "defaults::timer_check_metrics_when")]
    pub timer_check_metrics_when: String,

    /// Whether a JavaCompat timer that cannot be handled is skipped instead of stopping the
    /// timers behind it, as Apache RocketMQ's switch of the same name does. That covers an
    /// unreadable or misrouted Timer-topic record, a payload no longer in the CommitLog, a
    /// message that cannot be converted for delivery, and a write the store rejects as invalid.
    /// A skipped timer is recorded in the timer quarantine manifest and is not delivered.
    ///
    /// Defaults to `false`: such a timer is quarantined and its slot waits for an operator. Java
    /// also defaults to `false`, but it still drops a missing payload or a rejected message.
    #[serde(default)]
    pub timer_skip_unknown_error: bool,

    /// Whether a JavaCompat delivery whose write keeps failing for a transient reason is retried
    /// until it succeeds. With `false`, a timer whose write has failed three times is dropped and
    /// logged, as Apache RocketMQ does by default.
    ///
    /// Defaults to `true`, unlike Java's `false`, so that no timer is lost without an operator
    /// choosing it.
    #[serde(default = "defaults::timer_enable_retry_until_success")]
    pub timer_enable_retry_until_success: bool,

    #[serde(default)]
    pub timer_warm_enable: bool,

    #[serde(default)]
    pub timer_stop_dequeue: bool,

    #[serde(default)]
    pub timer_congest_num_each_slot: usize,

    #[serde(default)]
    pub timer_metric_small_threshold: usize,

    #[serde(default)]
    pub timer_progress_log_interval_ms: usize,

    #[serde(default = "defaults::store_type")]
    pub store_type: StoreType,

    #[serde(default = "defaults::mapped_file_size_consume_queue")]
    pub mapped_file_size_consume_queue: usize,

    #[serde(default)]
    pub enable_consume_queue_ext: bool,

    #[serde(default = "defaults::mapped_file_size_consume_queue_ext")]
    pub mapped_file_size_consume_queue_ext: usize,

    #[serde(default = "defaults::mapper_file_size_batch_consume_queue")]
    pub mapper_file_size_batch_consume_queue: usize,

    #[serde(default = "defaults::bit_map_length_consume_queue_ext")]
    pub bit_map_length_consume_queue_ext: usize,

    #[serde(default = "defaults::flush_interval_commit_log")]
    pub flush_interval_commit_log: i32,

    #[serde(default = "defaults::commit_interval_commit_log")]
    pub commit_interval_commit_log: u64,

    /// Most CommitLog files that recovery after a clean exit reads, where `0` means 3. It starts at
    /// the file with the last offset that the consume queues and indexes cover, so it usually reads
    /// fewer. After a crash, `0` makes recovery start at the checkpoint even when the dispatch
    /// progress or the confirm offset is behind it.
    #[serde(default = "defaults::max_recovery_commit_log_files")]
    pub max_recovery_commit_log_files: usize,

    #[serde(default = "defaults::recovery_mode")]
    pub recovery_mode: RecoveryMode,

    #[serde(default = "defaults::disk_space_warning_level_ratio")]
    pub disk_space_warning_level_ratio: usize,

    #[serde(default = "defaults::disk_space_clean_forcibly_ratio")]
    pub disk_space_clean_forcibly_ratio: usize,

    #[serde(default)]
    pub use_reentrant_lock_when_put_message: bool,

    #[serde(default = "defaults::flush_commit_log_timed")]
    pub flush_commit_log_timed: bool,

    #[serde(default = "defaults::flush_interval_consume_queue")]
    pub flush_interval_consume_queue: usize,

    /// Milliseconds between flushes of the newest index file. Each flush records in the store
    /// checkpoint how far the file is on disk, so that recovery after an unclean exit keeps that
    /// part instead of rebuilding the whole file from the CommitLog. 0 turns periodic flushing off:
    /// an index file is then flushed when it is full and at shutdown.
    #[serde(default = "defaults::flush_interval_index")]
    pub flush_interval_index: usize,

    #[serde(default = "defaults::clean_resource_interval")]
    pub clean_resource_interval: usize,

    #[serde(default = "defaults::delete_commit_log_files_interval")]
    pub delete_commit_log_files_interval: usize,

    #[serde(default = "defaults::delete_consume_queue_files_interval")]
    pub delete_consume_queue_files_interval: usize,

    #[serde(default = "defaults::destroy_mapped_file_interval_forcibly")]
    pub destroy_mapped_file_interval_forcibly: usize,

    #[serde(default = "defaults::redelete_hanged_file_interval")]
    pub redelete_hanged_file_interval: usize,

    #[serde(default = "defaults::delete_when")]
    pub delete_when: String,

    #[serde(default = "defaults::disk_max_used_space_ratio")]
    pub disk_max_used_space_ratio: usize,

    #[serde(default = "defaults::file_reserved_time")]
    pub file_reserved_time: usize,

    #[serde(default = "defaults::delete_file_batch_max")]
    pub delete_file_batch_max: usize,

    #[serde(default = "defaults::put_msg_index_hight_water")]
    pub put_msg_index_hight_water: usize,

    #[serde(default = "defaults::max_message_size")]
    pub max_message_size: i32,

    #[serde(default)]
    pub check_crc_on_recover: bool,

    #[serde(default = "defaults::flush_commit_log_least_pages")]
    pub flush_commit_log_least_pages: i32,

    #[serde(default = "defaults::commit_commit_log_least_pages")]
    pub commit_commit_log_least_pages: i32,

    #[serde(default)]
    pub flush_least_pages_when_warm_mapped_file: usize,

    #[serde(default = "defaults::flush_consume_queue_least_pages")]
    pub flush_consume_queue_least_pages: usize,

    #[serde(default = "defaults::flush_commit_log_thorough_interval")]
    pub flush_commit_log_thorough_interval: i32,

    #[serde(default = "defaults::commit_commit_log_thorough_interval")]
    pub commit_commit_log_thorough_interval: u64,

    #[serde(default = "defaults::flush_consume_queue_thorough_interval")]
    pub flush_consume_queue_thorough_interval: usize,

    #[serde(default = "defaults::max_transfer_bytes_on_message_in_memory")]
    pub max_transfer_bytes_on_message_in_memory: u64,

    #[serde(default = "defaults::max_transfer_count_on_message_in_memory")]
    pub max_transfer_count_on_message_in_memory: u64,

    #[serde(default = "defaults::max_transfer_bytes_on_message_in_disk")]
    pub max_transfer_bytes_on_message_in_disk: u64,

    #[serde(default = "defaults::max_transfer_count_on_message_in_disk")]
    pub max_transfer_count_on_message_in_disk: u64,

    #[serde(default = "defaults::access_message_in_memory_max_ratio")]
    pub access_message_in_memory_max_ratio: usize,

    #[serde(default = "defaults::message_index_enable")]
    pub message_index_enable: bool,

    #[serde(default = "defaults::max_hash_slot_num")]
    pub max_hash_slot_num: u32,

    #[serde(default = "defaults::max_index_num")]
    pub max_index_num: u32,

    #[serde(default = "defaults::max_msgs_num_batch")]
    pub max_msgs_num_batch: usize,

    #[serde(default)]
    pub message_index_safe: bool,

    #[serde(default = "defaults::ha_listen_address")]
    pub ha_listen_address: IpAddr,

    #[serde(default = "defaults::ha_listen_port")]
    pub ha_listen_port: usize,

    #[serde(default = "defaults::ha_send_heartbeat_interval")]
    pub ha_send_heartbeat_interval: u64,

    #[serde(default = "defaults::ha_housekeeping_interval")]
    pub ha_housekeeping_interval: u64,

    #[serde(default)]
    pub ha_transfer_batch_size: usize,

    #[serde(default)]
    pub ha_master_address: Option<String>,

    #[serde(default)]
    pub ha_max_gap_not_in_sync: usize,

    #[serde(default = "defaults::broker_role")]
    pub broker_role: BrokerRole,

    #[serde(default = "defaults::flush_disk_type")]
    pub flush_disk_type: FlushDiskType,

    #[serde(default = "defaults::sync_flush_timeout")]
    pub sync_flush_timeout: u64,

    #[serde(default)]
    pub put_message_timeout: usize,

    #[serde(default = "defaults::slave_timeout")]
    pub slave_timeout: usize,

    #[serde(default = "defaults::message_delay_level")]
    pub message_delay_level: String,

    #[serde(default = "defaults::flush_delay_offset_interval")]
    pub flush_delay_offset_interval: u64,

    #[serde(default = "defaults::clean_file_forcibly_enable")]
    pub clean_file_forcibly_enable: bool,

    #[serde(default)]
    pub warm_mapped_file_enable: bool,

    #[serde(default = "defaults::store_io_hint_enable", alias = "store_io_hint_enable")]
    pub store_io_hint_enable: bool,

    #[serde(default, alias = "store_lazy_mmap_enable")]
    pub store_lazy_mmap_enable: bool,

    #[serde(default, alias = "linux_storage_optimization_enable")]
    pub linux_storage_optimization_enable: bool,

    #[serde(default, alias = "linux_storage_profile")]
    pub linux_storage_profile: LinuxStorageProfile,

    #[serde(default, alias = "linux_transfer_engine")]
    pub linux_transfer_engine: LinuxTransferEngine,

    #[serde(
        default = "defaults::linux_file_preallocate_enable",
        alias = "linux_file_preallocate_enable"
    )]
    pub linux_file_preallocate_enable: bool,

    #[serde(default, alias = "linux_mapped_file_warm_mode")]
    pub linux_mapped_file_warm_mode: LinuxMappedFileWarmMode,

    #[serde(default, alias = "linux_memory_lock_mode")]
    pub linux_memory_lock_mode: LinuxMemoryLockMode,

    #[serde(default, alias = "linux_memory_lock_budget_bytes")]
    pub linux_memory_lock_budget_bytes: usize,

    #[serde(default, alias = "linux_memory_lock_active_window_bytes")]
    pub linux_memory_lock_active_window_bytes: usize,

    #[serde(
        default = "defaults::linux_memory_lock_warn_only",
        alias = "linux_memory_lock_warn_only"
    )]
    pub linux_memory_lock_warn_only: bool,

    #[serde(default, alias = "linux_recovery_fadvise")]
    pub linux_recovery_fadvise: LinuxRecoveryFadviseMode,

    #[serde(default, alias = "linux_ha_sendfile_enable")]
    pub linux_ha_sendfile_enable: bool,

    #[serde(default, alias = "linux_io_uring_enable")]
    pub linux_io_uring_enable: bool,

    #[serde(default)]
    pub offset_check_in_slave: bool,

    #[serde(default)]
    pub debug_lock_enable: bool,

    #[serde(default)]
    pub duplication_enable: bool,

    #[serde(default)]
    pub disk_fall_recorded: bool,

    #[serde(default = "defaults::os_page_cache_busy_timeout_mills")]
    pub os_page_cache_busy_timeout_mills: u64,

    #[serde(default = "defaults::default_query_max_num")]
    pub default_query_max_num: usize,

    #[serde(default)]
    pub transient_store_pool_enable: bool,

    #[serde(default = "defaults::transient_store_pool_size")]
    pub transient_store_pool_size: usize,

    #[serde(default)]
    pub fast_fail_if_no_buffer_in_store_pool: bool,

    #[serde(default)]
    pub enable_dledger_commit_log: bool,

    #[serde(default)]
    pub dledger_group: Option<String>,

    #[serde(default)]
    pub dledger_peers: Option<String>,

    #[serde(default)]
    pub dledger_self_id: Option<String>,

    #[serde(default)]
    pub preferred_leader_id: Option<String>,

    #[serde(default)]
    pub enable_batch_push: bool,

    #[serde(default)]
    pub enable_schedule_message_stats: bool,

    #[serde(default)]
    pub enable_lmq: bool,

    #[serde(default)]
    pub enable_multi_dispatch: bool,

    #[serde(default, alias = "enable_lmq_quota")]
    pub enable_lmq_quota: bool,

    #[serde(default = "defaults::max_lmq_consume_queue_num", alias = "max_lmq_consume_queue_num")]
    pub max_lmq_consume_queue_num: usize,

    #[serde(default)]
    pub enable_schedule_async_deliver: bool,

    #[serde(default)]
    pub schedule_async_deliver_max_pending_limit: usize,

    #[serde(default)]
    pub schedule_async_deliver_max_resend_num2_blocked: usize,

    #[serde(default)]
    pub max_batch_delete_files_num: usize,

    #[serde(default)]
    pub dispatch_cq_threads: usize,

    #[serde(default)]
    pub dispatch_cq_cache_num: usize,

    /// Enables required ordered-lane execution for Reput derived state. Set to `false` for the
    /// serial operational rollback path.
    #[serde(default = "defaults::enable_async_reput")]
    pub enable_async_reput: bool,

    #[serde(default)]
    pub recheck_reput_offset_from_cq: bool,

    #[serde(default)]
    pub max_topic_length: usize,

    #[serde(default = "defaults::auto_message_version_on_topic_len")]
    pub auto_message_version_on_topic_len: bool,

    #[serde(default)]
    pub enabled_append_prop_crc: bool,

    #[serde(default)]
    pub force_verify_prop_crc: bool,

    #[serde(default = "defaults::travel_cq_file_num_when_get_message")]
    pub travel_cq_file_num_when_get_message: usize,

    #[serde(default)]
    pub correct_logic_min_offset_sleep_interval: usize,

    #[serde(default)]
    pub correct_logic_min_offset_force_interval: usize,

    #[serde(default)]
    pub mapped_file_swap_enable: bool,

    /// Enables the crash-durable mapped-file lifecycle writer after Wave-A readers are deployed.
    ///
    /// This remains disabled by default. Enabling it does not bypass replay, reconciliation,
    /// retained-root validation, or platform writer qualification.
    #[serde(default)]
    pub enable_mapped_file_lifecycle_wave_b: bool,

    #[serde(default)]
    pub commit_log_force_swap_map_interval: usize,

    #[serde(default)]
    pub commit_log_swap_map_interval: usize,

    #[serde(default)]
    pub commit_log_swap_map_reserve_file_num: usize,

    #[serde(default)]
    pub logic_queue_force_swap_map_interval: usize,

    #[serde(default)]
    pub logic_queue_swap_map_interval: usize,

    #[serde(default)]
    pub clean_swapped_map_interval: usize,

    #[serde(default)]
    pub logic_queue_swap_map_reserve_file_num: usize,

    #[serde(default)]
    pub search_bcq_by_cache_enable: bool,

    #[serde(default)]
    pub dispatch_from_sender_thread: bool,

    #[serde(default)]
    pub wake_commit_when_put_message: bool,

    #[serde(default)]
    pub wake_flush_when_put_message: bool,

    #[serde(default)]
    pub enable_clean_expired_offset: bool,

    #[serde(default)]
    pub max_async_put_message_requests: usize,

    #[serde(default)]
    pub pull_batch_max_message_count: usize,

    #[serde(default = "defaults::total_replicas")]
    pub total_replicas: usize,

    #[serde(default = "defaults::in_sync_replicas")]
    pub in_sync_replicas: i32,

    #[serde(default = "defaults::min_in_sync_replicas")]
    pub min_in_sync_replicas: usize,

    #[serde(default)]
    pub all_ack_in_sync_state_set: bool,

    #[serde(default)]
    pub enable_auto_in_sync_replicas: bool,

    #[serde(default)]
    pub ha_flow_control_enable: bool,

    #[serde(default = "defaults::max_ha_transfer_byte_in_second")]
    pub max_ha_transfer_byte_in_second: usize,

    #[serde(default = "defaults::ha_max_time_slave_not_catchup")]
    pub ha_max_time_slave_not_catchup: usize,

    #[serde(default)]
    pub sync_master_flush_offset_when_startup: bool,

    #[serde(default = "defaults::max_checksum_range")]
    pub max_checksum_range: usize,

    #[serde(default)]
    pub replicas_per_disk_partition: usize,

    #[serde(default)]
    pub logical_disk_space_clean_forcibly_threshold: f64,

    #[serde(default)]
    pub max_slave_resend_length: usize,

    #[serde(default)]
    pub sync_from_last_file: bool,

    #[serde(default)]
    pub async_learner: bool,

    #[serde(default)]
    pub max_consume_queue_scan: usize,

    #[serde(default)]
    pub sample_count_threshold: usize,

    #[serde(default)]
    pub cold_data_flow_control_enable: bool,

    #[serde(default)]
    pub cold_data_scan_enable: bool,

    #[serde(default)]
    pub data_read_ahead_enable: bool,

    #[serde(default)]
    pub timer_cold_data_check_interval_ms: usize,

    #[serde(default)]
    pub sample_steps: usize,

    #[serde(default)]
    pub access_message_in_memory_hot_ratio: usize,

    #[serde(default)]
    pub enable_build_consume_queue_concurrently: bool,

    #[serde(default)]
    pub enable_local_file_consume_queue_recovery_concurrently: bool,

    #[serde(default)]
    pub local_file_consume_queue_recovery_parallelism: usize,

    #[serde(default)]
    pub enable_background_index_rebuild: bool,

    #[serde(default = "defaults::background_index_rebuild_batch_size")]
    pub background_index_rebuild_batch_size: usize,

    #[serde(default = "defaults::background_index_rebuild_bytes_per_second")]
    pub background_index_rebuild_bytes_per_second: usize,

    #[serde(default = "defaults::background_index_rebuild_max_retries")]
    pub background_index_rebuild_max_retries: usize,

    #[serde(default)]
    pub batch_dispatch_request_thread_pool_nums: usize,

    #[serde(default)]
    pub clean_rocksdb_dirty_cq_interval_min: usize,

    #[serde(default)]
    pub stat_rocksdb_cq_interval_sec: usize,

    #[serde(default)]
    pub mem_table_flush_interval_ms: usize,

    #[serde(default)]
    pub rocksdb_checkpoint_interval_ms: usize,

    #[serde(default)]
    pub rocksdb_backup_interval_ms: usize,

    #[serde(default)]
    pub rocksdb_backup_dir: Option<CheetahString>,

    #[serde(default = "defaults::rocksdb_block_cache_budget_bytes")]
    pub rocksdb_block_cache_budget_bytes: usize,

    #[serde(default = "defaults::rocksdb_write_buffer_budget_bytes")]
    pub rocksdb_write_buffer_budget_bytes: usize,

    #[serde(default)]
    pub real_time_persist_rocksdb_config: bool,

    #[serde(default)]
    pub enable_rocksdb_log: bool,

    #[serde(default = "defaults::topic_queue_lock_num")]
    pub topic_queue_lock_num: usize,

    #[serde(default = "defaults::commit_log_append_queue_capacity")]
    pub commit_log_append_queue_capacity: usize,

    #[serde(default = "defaults::commit_log_append_queue_bytes")]
    pub commit_log_append_queue_bytes: usize,

    #[serde(default = "defaults::commit_log_micro_batch_enabled")]
    pub commit_log_micro_batch_enabled: bool,

    #[serde(default = "defaults::commit_log_micro_batch_max_items")]
    pub commit_log_micro_batch_max_items: usize,

    #[serde(default = "defaults::commit_log_micro_batch_max_bytes")]
    pub commit_log_micro_batch_max_bytes: usize,

    /// How long the CommitLog append worker waits for more requests before writing a partial
    /// micro-batch. The default, 0, writes whatever is already queued: requests that arrive while
    /// a batch is being written form the next batch, so load still batches without delaying
    /// every send.
    #[serde(default = "defaults::commit_log_micro_batch_max_wait_micros")]
    pub commit_log_micro_batch_max_wait_micros: u64,

    #[serde(default = "defaults::max_filter_message_size")]
    pub max_filter_message_size: i32,

    #[serde(default)]
    pub enable_dleger_commit_log: bool,

    #[serde(default)]
    pub rocksdb_cq_double_write_enable: bool,

    #[serde(
        default = "defaults::use_separate_store_path_for_rocksdb_cq",
        alias = "useSeparateStorePathForRocksdbCQ",
        alias = "useSeparateStorePathForRocksDBCQ"
    )]
    pub use_separate_store_path_for_rocksdb_cq: bool,

    #[serde(default)]
    pub read_uncommitted: bool,

    #[serde(default)]
    pub enable_controller_mode: bool,

    #[cfg(feature = "tieredstore")]
    #[serde(default)]
    pub tiered_store_config: Option<rocketmq_tieredstore::TieredStoreConfig>,
}

impl Default for MessageStoreConfig {
    fn default() -> Self {
        Self {
            store_path_root_dir: defaults::store_path_root_dir(),
            store_path_commit_log: None,
            store_path_dledger_commit_log: None,
            store_path_epoch_file: None,
            store_path_broker_identity: None,
            read_only_commit_log_store_paths: None,
            mapped_file_size_commit_log: defaults::mapped_file_size_commit_log(), //CommitLog file size,default is 1G
            compaction_mapped_file_size: 100 * 1024 * 1024,
            /* CompactinLog file size, default
             * is 100M */
            compaction_cq_mapped_file_size: 10 * 1024 * 1024,
            /* CompactionLog consumeQueue file
             * size, default is 10M */
            compaction_schedule_internal: 15 * 60 * 1000,
            max_offset_map_size: 100 * 1024 * 1024,
            compaction_thread_num: 6,
            enable_compaction: false,
            mapped_file_size_timer_log: 100 * 1024 * 1024, // TimerLog file size, default is 100M
            timer_precision_ms: 1000,
            timer_roll_window_slot: 3600 * 24 * 2,
            timer_flush_interval_ms: 1000,
            timer_get_message_thread_num: 3,
            timer_put_message_thread_num: 3,
            timer_store_mode: TimerStoreMode::JavaCompat,
            timer_file_format: TimerFileFormat::default(),
            timer_extended_shadow_enable: false,
            timer_extended_admission_enable: false,
            timer_extended_activation_epoch: 0,
            timer_extended_admission_horizon_days: defaults::timer_extended_admission_horizon_days(),
            timer_store_config: TimerStoreConfig::default(),
            timer_native: TimerNativeConfig::default(),
            timer_pipeline_queue_messages: defaults::timer_pipeline_queue_messages(),
            timer_pipeline_queue_bytes: defaults::timer_pipeline_queue_bytes(),
            timer_source_batch_messages: defaults::timer_source_batch_messages(),
            timer_due_batch_messages: defaults::timer_due_batch_messages(),
            timer_completion_gap_limit: defaults::timer_completion_gap_limit(),
            timer_retry_max_attempts: defaults::timer_retry_max_attempts(),
            timer_retry_initial_backoff_ms: defaults::timer_retry_initial_backoff_ms(),
            timer_retry_max_backoff_ms: defaults::timer_retry_max_backoff_ms(),
            timer_enable_disruptor: false,
            timer_rocksdb_enable: false,
            timer_rocksdb_stop_scan: false,
            timer_rocksdb_precision_ms: 1000,
            timer_rocksdb_roll_max_tps: 8000.0,
            timer_rocksdb_time_expired_max_tps: 200000.0,
            timer_rocksdb_roll_interval_hours: 1,
            timer_rocksdb_roll_range_hours: 2,
            trans_rocksdb_enable: false,
            max_rocksdb_index_query_days: 7,
            pop_rocksdb_block_cache_size: defaults::pop_rocksdb_block_cache_size(),
            pop_rocksdb_write_buffer_size: defaults::pop_rocksdb_write_buffer_size(),
            timer_recall_to_time_wheel_enable: true,
            timer_recall_to_timeline_enable: true,
            timer_enable_check_metrics: false,
            timer_intercept_delay_level: false,
            timer_max_delay_sec: 3600 * 24 * 3,
            timer_delete_key_with_topic: false,
            timer_wheel_enable: true,
            disappear_time_after_start: -1,
            timer_stop_enqueue: false,
            timer_check_metrics_when: "".to_string(),
            timer_skip_unknown_error: false,
            timer_enable_retry_until_success: defaults::timer_enable_retry_until_success(),
            timer_warm_enable: false,
            timer_stop_dequeue: false,
            timer_congest_num_each_slot: 0,
            timer_metric_small_threshold: 0,
            timer_progress_log_interval_ms: 0,
            store_type: Default::default(),
            mapped_file_size_consume_queue: defaults::mapped_file_size_consume_queue(),
            enable_consume_queue_ext: false,
            mapped_file_size_consume_queue_ext: 48 * 1024 * 1024,
            mapper_file_size_batch_consume_queue: 300000 * 46,
            bit_map_length_consume_queue_ext: 64,
            flush_interval_commit_log: 500,
            commit_interval_commit_log: 200,
            max_recovery_commit_log_files: 30,
            recovery_mode: RecoveryMode::default(),
            disk_space_warning_level_ratio: 90,
            disk_space_clean_forcibly_ratio: 85,
            use_reentrant_lock_when_put_message: false,
            flush_commit_log_timed: true,
            flush_interval_consume_queue: 1000,
            flush_interval_index: defaults::flush_interval_index(),
            clean_resource_interval: 10000,
            delete_commit_log_files_interval: 100,
            delete_consume_queue_files_interval: 100,
            destroy_mapped_file_interval_forcibly: 1000 * 120,
            redelete_hanged_file_interval: 1000 * 120,
            delete_when: "04".to_string(),
            disk_max_used_space_ratio: 75,
            file_reserved_time: 72,
            delete_file_batch_max: defaults::delete_file_batch_max(),
            put_msg_index_hight_water: defaults::put_msg_index_hight_water(),
            max_message_size: 1024 * 1024 * 4,
            check_crc_on_recover: false,
            flush_commit_log_least_pages: 4,
            commit_commit_log_least_pages: 4,
            flush_least_pages_when_warm_mapped_file: 0,
            flush_consume_queue_least_pages: 2,
            flush_commit_log_thorough_interval: 1000 * 10,
            commit_commit_log_thorough_interval: 200,
            flush_consume_queue_thorough_interval: 60_000,
            max_transfer_bytes_on_message_in_memory: 1024 * 256,
            max_transfer_count_on_message_in_memory: 32,
            max_transfer_bytes_on_message_in_disk: 1024 * 64,
            max_transfer_count_on_message_in_disk: 8,
            access_message_in_memory_max_ratio: 40,
            message_index_enable: true,
            max_hash_slot_num: defaults::max_hash_slot_num(),
            max_index_num: defaults::max_index_num(),
            max_msgs_num_batch: 64,
            message_index_safe: false,
            ha_listen_address: defaults::ha_listen_address(),
            ha_listen_port: 10912,
            ha_send_heartbeat_interval: 1000 * 5,
            ha_housekeeping_interval: 1000 * 20,
            ha_transfer_batch_size: 0,
            ha_master_address: None,
            ha_max_gap_not_in_sync: 0,
            broker_role: Default::default(),
            flush_disk_type: FlushDiskType::AsyncFlush,
            sync_flush_timeout: 1000 * 5,
            put_message_timeout: 0,
            slave_timeout: 3_000,
            message_delay_level: "1s 5s 10s 30s 1m 2m 3m 4m 5m 6m 7m 8m 9m 10m 20m 30m 1h 2h".to_string(),
            flush_delay_offset_interval: 10_000,
            clean_file_forcibly_enable: true,
            warm_mapped_file_enable: false,
            store_io_hint_enable: false,
            store_lazy_mmap_enable: false,
            linux_storage_optimization_enable: false,
            linux_storage_profile: LinuxStorageProfile::default(),
            linux_transfer_engine: LinuxTransferEngine::default(),
            linux_file_preallocate_enable: true,
            linux_mapped_file_warm_mode: LinuxMappedFileWarmMode::default(),
            linux_memory_lock_mode: LinuxMemoryLockMode::default(),
            linux_memory_lock_budget_bytes: 0,
            linux_memory_lock_active_window_bytes: 0,
            linux_memory_lock_warn_only: true,
            linux_recovery_fadvise: LinuxRecoveryFadviseMode::default(),
            linux_ha_sendfile_enable: false,
            linux_io_uring_enable: false,
            offset_check_in_slave: false,
            debug_lock_enable: false,
            duplication_enable: false,
            disk_fall_recorded: false,
            os_page_cache_busy_timeout_mills: 1000,
            default_query_max_num: 32,
            transient_store_pool_enable: false,
            transient_store_pool_size: 5,
            fast_fail_if_no_buffer_in_store_pool: false,
            enable_dledger_commit_log: false,
            dledger_group: None,
            dledger_peers: None,
            dledger_self_id: None,
            preferred_leader_id: None,
            enable_batch_push: false,
            enable_schedule_message_stats: false,
            enable_lmq: false,
            enable_multi_dispatch: false,
            enable_lmq_quota: false,
            max_lmq_consume_queue_num: defaults::max_lmq_consume_queue_num(),
            enable_schedule_async_deliver: false,
            schedule_async_deliver_max_pending_limit: 0,
            schedule_async_deliver_max_resend_num2_blocked: 0,
            max_batch_delete_files_num: 0,
            dispatch_cq_threads: 0,
            dispatch_cq_cache_num: 0,
            enable_async_reput: true,
            recheck_reput_offset_from_cq: false,
            max_topic_length: 0,
            auto_message_version_on_topic_len: true,
            enabled_append_prop_crc: false,
            force_verify_prop_crc: false,
            travel_cq_file_num_when_get_message: 1,
            correct_logic_min_offset_sleep_interval: 0,
            correct_logic_min_offset_force_interval: 0,
            mapped_file_swap_enable: false,
            enable_mapped_file_lifecycle_wave_b: false,
            commit_log_force_swap_map_interval: 0,
            commit_log_swap_map_interval: 0,
            commit_log_swap_map_reserve_file_num: 0,
            logic_queue_force_swap_map_interval: 0,
            logic_queue_swap_map_interval: 0,
            clean_swapped_map_interval: 0,
            logic_queue_swap_map_reserve_file_num: 0,
            search_bcq_by_cache_enable: false,
            dispatch_from_sender_thread: false,
            wake_commit_when_put_message: false,
            wake_flush_when_put_message: false,
            enable_clean_expired_offset: false,
            max_async_put_message_requests: 0,
            pull_batch_max_message_count: 0,
            total_replicas: 1,
            in_sync_replicas: 1,
            min_in_sync_replicas: 1,
            all_ack_in_sync_state_set: false,
            enable_auto_in_sync_replicas: false,
            ha_flow_control_enable: false,
            max_ha_transfer_byte_in_second: 100 * 1024 * 1024,
            ha_max_time_slave_not_catchup: 15_000,
            sync_master_flush_offset_when_startup: false,
            max_checksum_range: defaults::max_checksum_range(),
            replicas_per_disk_partition: 0,
            logical_disk_space_clean_forcibly_threshold: 0.0,
            max_slave_resend_length: 0,
            sync_from_last_file: false,
            async_learner: false,
            max_consume_queue_scan: 0,
            sample_count_threshold: 0,
            cold_data_flow_control_enable: false,
            cold_data_scan_enable: false,
            data_read_ahead_enable: false,
            timer_cold_data_check_interval_ms: 0,
            sample_steps: 0,
            access_message_in_memory_hot_ratio: 0,
            enable_build_consume_queue_concurrently: false,
            enable_local_file_consume_queue_recovery_concurrently: false,
            local_file_consume_queue_recovery_parallelism: 0,
            enable_background_index_rebuild: false,
            background_index_rebuild_batch_size: defaults::background_index_rebuild_batch_size(),
            background_index_rebuild_bytes_per_second: defaults::background_index_rebuild_bytes_per_second(),
            background_index_rebuild_max_retries: defaults::background_index_rebuild_max_retries(),
            batch_dispatch_request_thread_pool_nums: 0,
            clean_rocksdb_dirty_cq_interval_min: 0,
            stat_rocksdb_cq_interval_sec: 0,
            mem_table_flush_interval_ms: 0,
            rocksdb_checkpoint_interval_ms: 0,
            rocksdb_backup_interval_ms: 0,
            rocksdb_backup_dir: None,
            rocksdb_block_cache_budget_bytes: defaults::rocksdb_block_cache_budget_bytes(),
            rocksdb_write_buffer_budget_bytes: defaults::rocksdb_write_buffer_budget_bytes(),
            real_time_persist_rocksdb_config: false,
            enable_rocksdb_log: false,
            topic_queue_lock_num: 32,
            commit_log_append_queue_capacity: defaults::commit_log_append_queue_capacity(),
            commit_log_append_queue_bytes: defaults::commit_log_append_queue_bytes(),
            commit_log_micro_batch_enabled: defaults::commit_log_micro_batch_enabled(),
            commit_log_micro_batch_max_items: defaults::commit_log_micro_batch_max_items(),
            commit_log_micro_batch_max_bytes: defaults::commit_log_micro_batch_max_bytes(),
            commit_log_micro_batch_max_wait_micros: defaults::commit_log_micro_batch_max_wait_micros(),
            max_filter_message_size: 16000,
            enable_dleger_commit_log: false,
            rocksdb_cq_double_write_enable: false,
            use_separate_store_path_for_rocksdb_cq: true,
            read_uncommitted: false,
            enable_controller_mode: false,
            #[cfg(feature = "tieredstore")]
            tiered_store_config: None,
        }
    }
}

impl MessageStoreConfig {
    /// Returns the validated Java-compatible timer admission policy.
    ///
    /// # Errors
    ///
    /// Returns an error when `timerPrecisionMs` is unsupported or `timerMaxDelaySec` cannot be
    /// represented in milliseconds.
    pub fn timer_policy_snapshot(
        &self,
    ) -> Result<
        rocketmq_model::common::message::timer_request::TimerPolicySnapshot,
        rocketmq_model::ModelContractViolation,
    > {
        use rocketmq_model::common::message::timer_request::TimerPolicySnapshot;
        use rocketmq_model::ModelContractViolation;

        let max_delay_ms = self
            .timer_max_delay_sec
            .checked_mul(1_000)
            .ok_or(ModelContractViolation::TimerDeliveryArithmeticOverflow)?;
        TimerPolicySnapshot::try_new(self.timer_precision_ms, max_delay_ms)
    }

    /// Returns the stable admission-policy fingerprint persisted on timer source records.
    ///
    /// # Errors
    ///
    /// Returns the same validation errors as [`Self::timer_policy_snapshot`].
    pub fn timer_policy_fingerprint(&self) -> Result<u64, rocketmq_model::ModelContractViolation> {
        self.timer_policy_snapshot().map(|policy| policy.fingerprint())
    }

    /// Route of new timer messages under the configured `timerStoreMode`.
    pub fn timer_admission_route(&self) -> TimerAdmissionRoute {
        TimerAdmissionRoute::for_mode(
            self.timer_store_mode,
            self.timer_max_delay_sec,
            self.timer_extended_admission_horizon_days,
            self.timer_extended_admission_enable,
            self.timer_native.max_delay_days,
        )
    }

    /// Projects the legacy Serde-compatible envelope into normalized local-store configuration.
    pub fn normalized_local_store_config(&self) -> LocalStoreConfig {
        let commit_log_paths = self
            .get_store_path_commit_log()
            .split(mix_all::MULTI_PATH_SPLITTER.as_str())
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .collect();

        LocalStoreConfig {
            store_path_root_dir: PathBuf::from(self.store_path_root_dir.as_str()),
            commit_log_paths,
            store_io_hint_enabled: self.store_io_hint_enable,
            recovery: LocalRecoveryConfig {
                consume_queue_parallelism: self.effective_local_file_consume_queue_recovery_parallelism(),
                background_index_rebuild_enabled: self.effective_background_index_rebuild_enable(),
            },
            query: LocalQueryConfig {
                message_index_enabled: self.message_index_enable,
            },
            reput: LocalReputConfig {
                read_uncommitted: self.read_uncommitted,
            },
            cleanup: LocalCleanupConfig {
                disk_warning_ratio: (self.disk_space_warning_level_ratio as f64 / 100.0).clamp(0.35, 0.90),
                disk_clean_forcibly_ratio: (self.disk_space_clean_forcibly_ratio as f64 / 100.0).clamp(0.30, 0.85),
                disk_max_used_ratio: self.disk_max_used_space_ratio.clamp(10, 95) as f64 / 100.0,
                clean_file_forcibly_enabled: self.clean_file_forcibly_enable,
            },
        }
    }

    pub fn effective_background_index_rebuild_enable(&self) -> bool {
        self.enable_background_index_rebuild
            && self.message_index_enable
            && matches!(self.recovery_mode, RecoveryMode::Balanced | RecoveryMode::Fast)
    }

    pub fn background_index_rebuild_gray_mode(&self) -> &'static str {
        if !self.message_index_enable {
            return "index_disabled";
        }
        if !self.enable_background_index_rebuild {
            return "disabled";
        }

        match self.recovery_mode {
            RecoveryMode::Strict => "strict_blocked",
            RecoveryMode::Balanced => "balanced_gray",
            RecoveryMode::Fast => "fast_gray",
        }
    }

    pub const fn background_index_rebuild_rollback_hint() -> &'static str {
        "set enableBackgroundIndexRebuild=false or recoveryMode=strict and restart broker"
    }

    pub fn effective_local_file_consume_queue_recovery_parallelism(&self) -> usize {
        let available_parallelism = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(1);
        bounded_local_file_consume_queue_recovery_parallelism(
            self.local_file_consume_queue_recovery_parallelism,
            available_parallelism,
        )
    }

    pub fn effective_linux_storage_profile_settings(&self) -> LinuxStorageProfileSettings {
        self.linux_storage_profile.settings()
    }

    pub fn effective_linux_transfer_engine(&self) -> LinuxTransferEngine {
        if self.linux_transfer_engine != LinuxTransferEngine::Auto {
            return self.linux_transfer_engine;
        }

        if self.linux_storage_optimization_enable {
            return self.effective_linux_storage_profile_settings().transfer_engine;
        }

        LinuxTransferEngine::Vectored
    }

    pub fn effective_linux_ha_sendfile_enable(&self) -> bool {
        if self.linux_ha_sendfile_enable {
            return true;
        }

        if self.linux_transfer_engine == LinuxTransferEngine::Sendfile {
            return true;
        }

        self.effective_linux_transfer_engine() == LinuxTransferEngine::Sendfile
            && self.linux_storage_optimization_enable
            && self.effective_linux_storage_profile_settings().ha_sendfile_enable
    }

    pub fn effective_linux_memory_lock_mode(&self) -> LinuxMemoryLockMode {
        if self.linux_memory_lock_mode != LinuxMemoryLockMode::Off {
            return self.linux_memory_lock_mode;
        }

        if self.linux_storage_optimization_enable {
            return self.effective_linux_storage_profile_settings().memory_lock_mode;
        }

        LinuxMemoryLockMode::Off
    }

    pub fn effective_linux_recovery_fadvise(&self) -> LinuxRecoveryFadviseMode {
        if !self.store_io_hint_enable {
            return LinuxRecoveryFadviseMode::Disabled;
        }

        if self.linux_storage_optimization_enable {
            return self.effective_linux_storage_profile_settings().recovery_fadvise;
        }

        self.linux_recovery_fadvise
    }

    pub fn effective_linux_memory_lock_budget_bytes(&self, memory_lock_limit_bytes: Option<u64>) -> u64 {
        if self.linux_memory_lock_budget_bytes > 0 {
            return self.linux_memory_lock_budget_bytes as u64;
        }

        match memory_lock_limit_bytes {
            Some(limit) if limit > 0 && limit != u64::MAX => limit.saturating_sub(limit / 5),
            _ => 0,
        }
    }

    pub fn get_store_path_commit_log(&self) -> String {
        if self.store_path_commit_log.is_none() {
            return PathBuf::from(self.store_path_root_dir.to_string())
                .join("commitlog")
                .to_string_lossy()
                .to_string();
        }
        self.store_path_commit_log.clone().unwrap().to_string()
    }

    pub(crate) fn commit_log_writable_paths(&self) -> Vec<PathBuf> {
        self.get_store_path_commit_log()
            .split(mix_all::MULTI_PATH_SPLITTER.as_str())
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .collect()
    }

    pub(crate) fn commit_log_readonly_paths(&self) -> Vec<PathBuf> {
        self.read_only_commit_log_store_paths
            .as_ref()
            .map(CheetahString::as_str)
            .unwrap_or_default()
            .split(mix_all::MULTI_PATH_SPLITTER.as_str())
            .map(str::trim)
            .filter(|path| !path.is_empty())
            .map(PathBuf::from)
            .collect()
    }

    pub fn is_enable_rocksdb_store(&self) -> bool {
        self.store_type == StoreType::RocksDB
    }

    pub fn get_mapped_file_size_consume_queue(&self) -> i32 {
        let factor = (self.mapped_file_size_consume_queue as f64 / (CQ_STORE_UNIT_SIZE as f64)).ceil() as i32;
        factor * CQ_STORE_UNIT_SIZE
    }
    pub fn is_timer_wheel_enable(&self) -> bool {
        self.timer_wheel_enable
    }

    pub fn get_properties(&self) -> HashMap<CheetahString, CheetahString> {
        let mut properties: HashMap<String, String> = HashMap::new();
        properties.insert(
            "storePathRootDir".to_string(),
            self.store_path_root_dir.clone().to_string(),
        );
        properties.insert(
            "storePathCommitLog".to_string(),
            self.store_path_commit_log.clone().unwrap_or_default().to_string(),
        );
        properties.insert(
            "storePathDledgerCommitLog".to_string(),
            self.store_path_dledger_commit_log
                .clone()
                .unwrap_or_default()
                .to_string(),
        );
        properties.insert(
            "storePathEpochFile".to_string(),
            self.store_path_epoch_file.clone().unwrap_or_default().to_string(),
        );
        properties.insert(
            "storePathBrokerIdentity".to_string(),
            self.store_path_broker_identity.clone().unwrap_or_default().to_string(),
        );
        properties.insert(
            "readOnlyCommitLogStorePaths".to_string(),
            self.read_only_commit_log_store_paths
                .clone()
                .unwrap_or_default()
                .to_string(),
        );
        properties.insert(
            "mappedFileSizeCommitLog".to_string(),
            self.mapped_file_size_commit_log.to_string(),
        );
        properties.insert(
            "compactionMappedFileSize".to_string(),
            self.compaction_mapped_file_size.to_string(),
        );
        properties.insert(
            "compactionCqMappedFileSize".to_string(),
            self.compaction_cq_mapped_file_size.to_string(),
        );
        properties.insert(
            "compactionScheduleInternal".to_string(),
            self.compaction_schedule_internal.to_string(),
        );
        properties.insert("maxOffsetMapSize".to_string(), self.max_offset_map_size.to_string());
        properties.insert(
            "compactionThreadNum".to_string(),
            self.compaction_thread_num.to_string(),
        );
        properties.insert("enableCompaction".to_string(), self.enable_compaction.to_string());
        properties.insert(
            "mappedFileSizeTimerLog".to_string(),
            self.mapped_file_size_timer_log.to_string(),
        );
        properties.insert("timerPrecisionMs".to_string(), self.timer_precision_ms.to_string());
        properties.insert(
            "timerRollWindowSlot".to_string(),
            self.timer_roll_window_slot.to_string(),
        );
        properties.insert(
            "timerFlushIntervalMs".to_string(),
            self.timer_flush_interval_ms.to_string(),
        );
        properties.insert(
            "timerGetMessageThreadNum".to_string(),
            self.timer_get_message_thread_num.to_string(),
        );
        properties.insert(
            "timerPutMessageThreadNum".to_string(),
            self.timer_put_message_thread_num.to_string(),
        );
        properties.insert("timerStoreMode".to_string(), self.timer_store_mode.as_str().to_owned());
        properties.insert(
            "timerFileFormat".to_string(),
            self.timer_file_format.as_str().to_owned(),
        );
        properties.insert(
            "timerExtendedShadowEnable".to_string(),
            self.timer_extended_shadow_enable.to_string(),
        );
        properties.insert(
            "timerExtendedAdmissionEnable".to_string(),
            self.timer_extended_admission_enable.to_string(),
        );
        properties.insert(
            "timerExtendedActivationEpoch".to_string(),
            self.timer_extended_activation_epoch.to_string(),
        );
        properties.insert(
            "timerExtendedAdmissionHorizonDays".to_string(),
            self.timer_extended_admission_horizon_days.to_string(),
        );
        properties.insert(
            "timerPipelineQueueMessages".to_string(),
            self.timer_pipeline_queue_messages.to_string(),
        );
        properties.insert(
            "timerPipelineQueueBytes".to_string(),
            self.timer_pipeline_queue_bytes.to_string(),
        );
        properties.insert(
            "timerSourceBatchMessages".to_string(),
            self.timer_source_batch_messages.to_string(),
        );
        properties.insert(
            "timerDueBatchMessages".to_string(),
            self.timer_due_batch_messages.to_string(),
        );
        properties.insert(
            "timerCompletionGapLimit".to_string(),
            self.timer_completion_gap_limit.to_string(),
        );
        properties.insert(
            "timerRetryMaxAttempts".to_string(),
            self.timer_retry_max_attempts.to_string(),
        );
        properties.insert(
            "timerRetryInitialBackoffMs".to_string(),
            self.timer_retry_initial_backoff_ms.to_string(),
        );
        properties.insert(
            "timerRetryMaxBackoffMs".to_string(),
            self.timer_retry_max_backoff_ms.to_string(),
        );
        properties.insert(
            "timerEnableDisruptor".to_string(),
            self.timer_enable_disruptor.to_string(),
        );
        properties.insert("timerRocksDBEnable".to_string(), self.timer_rocksdb_enable.to_string());
        properties.insert(
            "timerRocksDBStopScan".to_string(),
            self.timer_rocksdb_stop_scan.to_string(),
        );
        properties.insert(
            "timerRocksDBPrecisionMs".to_string(),
            self.timer_rocksdb_precision_ms.to_string(),
        );
        properties.insert(
            "timerRocksDBRollMaxTps".to_string(),
            self.timer_rocksdb_roll_max_tps.to_string(),
        );
        properties.insert(
            "timerRocksDBTimeExpiredMaxTps".to_string(),
            self.timer_rocksdb_time_expired_max_tps.to_string(),
        );
        properties.insert(
            "timerRocksDBRollIntervalHours".to_string(),
            self.timer_rocksdb_roll_interval_hours.to_string(),
        );
        properties.insert(
            "timerRocksDBRollRangeHours".to_string(),
            self.timer_rocksdb_roll_range_hours.to_string(),
        );
        properties.insert("transRocksDBEnable".to_string(), self.trans_rocksdb_enable.to_string());
        properties.insert(
            "maxRocksDBIndexQueryDays".to_string(),
            self.max_rocksdb_index_query_days.to_string(),
        );
        properties.insert(
            "popRocksdbBlockCacheSize".to_string(),
            self.pop_rocksdb_block_cache_size.to_string(),
        );
        properties.insert(
            "popRocksdbWriteBufferSize".to_string(),
            self.pop_rocksdb_write_buffer_size.to_string(),
        );
        properties.insert(
            "timerRecallToTimeWheelEnable".to_string(),
            self.timer_recall_to_time_wheel_enable.to_string(),
        );
        properties.insert(
            "timerRecallToTimelineEnable".to_string(),
            self.timer_recall_to_timeline_enable.to_string(),
        );
        properties.insert(
            "timerEnableCheckMetrics".to_string(),
            self.timer_enable_check_metrics.to_string(),
        );
        properties.insert(
            "timerInterceptDelayLevel".to_string(),
            self.timer_intercept_delay_level.to_string(),
        );
        properties.insert("timerMaxDelaySec".to_string(), self.timer_max_delay_sec.to_string());
        properties.insert(
            "timerDeleteKeyWithTopic".to_string(),
            self.timer_delete_key_with_topic.to_string(),
        );
        properties.insert("timerWheelEnable".to_string(), self.timer_wheel_enable.to_string());
        properties.insert(
            "disappearTimeAfterStart".to_string(),
            self.disappear_time_after_start.to_string(),
        );
        properties.insert("timerStopEnqueue".to_string(), self.timer_stop_enqueue.to_string());
        properties.insert(
            "timerCheckMetricsWhen".to_string(),
            self.timer_check_metrics_when.clone(),
        );
        properties.insert(
            "timerSkipUnknownError".to_string(),
            self.timer_skip_unknown_error.to_string(),
        );
        properties.insert(
            "timerEnableRetryUntilSuccess".to_string(),
            self.timer_enable_retry_until_success.to_string(),
        );
        properties.insert("timerWarmEnable".to_string(), self.timer_warm_enable.to_string());
        properties.insert("timerStopDequeue".to_string(), self.timer_stop_dequeue.to_string());
        properties.insert(
            "timerCongestNumEachSlot".to_string(),
            self.timer_congest_num_each_slot.to_string(),
        );
        properties.insert(
            "timerMetricSmallThreshold".to_string(),
            self.timer_metric_small_threshold.to_string(),
        );
        properties.insert(
            "timerProgressLogIntervalMs".to_string(),
            self.timer_progress_log_interval_ms.to_string(),
        );
        properties.insert("storeType".to_string(), self.store_type.get_store_type().to_string());
        properties.insert(
            "mappedFileSizeConsumeQueue".to_string(),
            self.mapped_file_size_consume_queue.to_string(),
        );
        properties.insert(
            "enableConsumeQueueExt".to_string(),
            self.enable_consume_queue_ext.to_string(),
        );
        properties.insert(
            "mappedFileSizeConsumeQueueExt".to_string(),
            self.mapped_file_size_consume_queue_ext.to_string(),
        );
        properties.insert(
            "mapperFileSizeBatchConsumeQueue".to_string(),
            self.mapper_file_size_batch_consume_queue.to_string(),
        );
        properties.insert(
            "bitMapLengthConsumeQueueExt".to_string(),
            self.bit_map_length_consume_queue_ext.to_string(),
        );
        properties.insert(
            "flushIntervalCommitLog".to_string(),
            self.flush_interval_commit_log.to_string(),
        );
        properties.insert(
            "commitIntervalCommitLog".to_string(),
            self.commit_interval_commit_log.to_string(),
        );
        properties.insert(
            "maxRecoveryCommitLogFiles".to_string(),
            self.max_recovery_commit_log_files.to_string(),
        );
        properties.insert("recoveryMode".to_string(), self.recovery_mode.as_str().to_string());
        properties.insert(
            "diskSpaceWarningLevelRatio".to_string(),
            self.disk_space_warning_level_ratio.to_string(),
        );
        properties.insert(
            "diskSpaceCleanForciblyRatio".to_string(),
            self.disk_space_clean_forcibly_ratio.to_string(),
        );
        properties.insert(
            "useReentrantLockWhenPutMessage".to_string(),
            self.use_reentrant_lock_when_put_message.to_string(),
        );
        properties.insert(
            "flushCommitLogTimed".to_string(),
            self.flush_commit_log_timed.to_string(),
        );
        properties.insert(
            "flushIntervalConsumeQueue".to_string(),
            self.flush_interval_consume_queue.to_string(),
        );
        properties.insert("flushIntervalIndex".to_string(), self.flush_interval_index.to_string());
        properties.insert(
            "cleanResourceInterval".to_string(),
            self.clean_resource_interval.to_string(),
        );
        properties.insert(
            "deleteCommitLogFilesInterval".to_string(),
            self.delete_commit_log_files_interval.to_string(),
        );
        properties.insert(
            "deleteConsumeQueueFilesInterval".to_string(),
            self.delete_consume_queue_files_interval.to_string(),
        );
        properties.insert(
            "destroyMappedFileIntervalForcibly".to_string(),
            self.destroy_mapped_file_interval_forcibly.to_string(),
        );
        properties.insert(
            "redeleteHangedFileInterval".to_string(),
            self.redelete_hanged_file_interval.to_string(),
        );
        properties.insert("deleteWhen".to_string(), self.delete_when.clone());
        properties.insert(
            "diskMaxUsedSpaceRatio".to_string(),
            self.disk_max_used_space_ratio.to_string(),
        );
        properties.insert("fileReservedTime".to_string(), self.file_reserved_time.to_string());
        properties.insert("deleteFileBatchMax".to_string(), self.delete_file_batch_max.to_string());
        properties.insert(
            "putMsgIndexHightWater".to_string(),
            self.put_msg_index_hight_water.to_string(),
        );
        properties.insert("maxMessageSize".to_string(), self.max_message_size.to_string());
        properties.insert("checkCrcOnRecover".to_string(), self.check_crc_on_recover.to_string());
        properties.insert(
            "flushCommitLogLeastPages".to_string(),
            self.flush_commit_log_least_pages.to_string(),
        );
        properties.insert(
            "commitCommitLogLeastPages".to_string(),
            self.commit_commit_log_least_pages.to_string(),
        );
        properties.insert(
            "flushLeastPagesWhenWarmMappedFile".to_string(),
            self.flush_least_pages_when_warm_mapped_file.to_string(),
        );
        properties.insert(
            "flushConsumeQueueLeastPages".to_string(),
            self.flush_consume_queue_least_pages.to_string(),
        );
        properties.insert(
            "flushCommitLogThoroughInterval".to_string(),
            self.flush_commit_log_thorough_interval.to_string(),
        );
        properties.insert(
            "commitCommitLogThoroughInterval".to_string(),
            self.commit_commit_log_thorough_interval.to_string(),
        );
        properties.insert(
            "flushConsumeQueueThoroughInterval".to_string(),
            self.flush_consume_queue_thorough_interval.to_string(),
        );
        properties.insert(
            "maxTransferBytesOnMessageInMemory".to_string(),
            self.max_transfer_bytes_on_message_in_memory.to_string(),
        );
        properties.insert(
            "maxTransferCountOnMessageInMemory".to_string(),
            self.max_transfer_count_on_message_in_memory.to_string(),
        );
        properties.insert(
            "maxTransferBytesOnMessageInDisk".to_string(),
            self.max_transfer_bytes_on_message_in_disk.to_string(),
        );
        properties.insert(
            "maxTransferCountOnMessageInDisk".to_string(),
            self.max_transfer_count_on_message_in_disk.to_string(),
        );
        properties.insert(
            "accessMessageInMemoryMaxRatio".to_string(),
            self.access_message_in_memory_max_ratio.to_string(),
        );
        properties.insert("messageIndexEnable".to_string(), self.message_index_enable.to_string());
        properties.insert("maxHashSlotNum".to_string(), self.max_hash_slot_num.to_string());
        properties.insert("maxIndexNum".to_string(), self.max_index_num.to_string());
        properties.insert("maxMsgsNumBatch".to_string(), self.max_msgs_num_batch.to_string());
        properties.insert("messageIndexSafe".to_string(), self.message_index_safe.to_string());
        properties.insert("haListenAddress".to_string(), self.ha_listen_address.to_string());
        properties.insert("haListenPort".to_string(), self.ha_listen_port.to_string());
        properties.insert(
            "haSendHeartbeatInterval".to_string(),
            self.ha_send_heartbeat_interval.to_string(),
        );
        properties.insert(
            "haHousekeepingInterval".to_string(),
            self.ha_housekeeping_interval.to_string(),
        );
        properties.insert(
            "haTransferBatchSize".to_string(),
            self.ha_transfer_batch_size.to_string(),
        );
        properties.insert(
            "haMasterAddress".to_string(),
            self.ha_master_address.clone().unwrap_or_default(),
        );
        properties.insert("haMaxGapNotInSync".to_string(), self.ha_max_gap_not_in_sync.to_string());
        properties.insert("brokerRole".to_string(), self.broker_role.get_broker_role().to_string());
        properties.insert(
            "flushDiskType".to_string(),
            self.flush_disk_type.get_flush_disk_type().to_string(),
        );
        properties.insert("syncFlushTimeout".to_string(), self.sync_flush_timeout.to_string());
        properties.insert("putMessageTimeout".to_string(), self.put_message_timeout.to_string());
        properties.insert("slaveTimeout".to_string(), self.slave_timeout.to_string());
        properties.insert("messageDelayLevel".to_string(), self.message_delay_level.clone());
        properties.insert(
            "flushDelayOffsetInterval".to_string(),
            self.flush_delay_offset_interval.to_string(),
        );
        properties.insert(
            "cleanFileForciblyEnable".to_string(),
            self.clean_file_forcibly_enable.to_string(),
        );
        properties.insert(
            "warmMappedFileEnable".to_string(),
            self.warm_mapped_file_enable.to_string(),
        );
        properties.insert("storeIoHintEnable".to_string(), self.store_io_hint_enable.to_string());
        properties.insert(
            "storeLazyMmapEnable".to_string(),
            self.store_lazy_mmap_enable.to_string(),
        );
        properties.insert("offsetCheckInSlave".to_string(), self.offset_check_in_slave.to_string());
        properties.insert("debugLockEnable".to_string(), self.debug_lock_enable.to_string());
        properties.insert("duplicationEnable".to_string(), self.duplication_enable.to_string());
        properties.insert("diskFallRecorded".to_string(), self.disk_fall_recorded.to_string());
        properties.insert(
            "osPageCacheBusyTimeoutMills".to_string(),
            self.os_page_cache_busy_timeout_mills.to_string(),
        );
        properties.insert("defaultQueryMaxNum".to_string(), self.default_query_max_num.to_string());
        properties.insert(
            "transientStorePoolEnable".to_string(),
            self.transient_store_pool_enable.to_string(),
        );
        properties.insert(
            "transientStorePoolSize".to_string(),
            self.transient_store_pool_size.to_string(),
        );
        properties.insert(
            "fastFailIfNoBufferInStorePool".to_string(),
            self.fast_fail_if_no_buffer_in_store_pool.to_string(),
        );
        properties.insert(
            "enableDledgerCommitLog".to_string(),
            self.enable_dledger_commit_log.to_string(),
        );
        properties.insert(
            "dledgerGroup".to_string(),
            self.dledger_group.clone().unwrap_or_default(),
        );
        properties.insert(
            "dledgerPeers".to_string(),
            self.dledger_peers.clone().unwrap_or_default(),
        );
        properties.insert(
            "dledgerSelfId".to_string(),
            self.dledger_self_id.clone().unwrap_or_default(),
        );
        properties.insert(
            "preferredLeaderId".to_string(),
            self.preferred_leader_id.clone().unwrap_or_default(),
        );
        properties.insert("enableBatchPush".to_string(), self.enable_batch_push.to_string());
        properties.insert(
            "enableScheduleMessageStats".to_string(),
            self.enable_schedule_message_stats.to_string(),
        );
        properties.insert("enableLmq".to_string(), self.enable_lmq.to_string());
        properties.insert(
            "enableMultiDispatch".to_string(),
            self.enable_multi_dispatch.to_string(),
        );
        properties.insert("enableLmqQuota".to_string(), self.enable_lmq_quota.to_string());
        properties.insert(
            "maxLmqConsumeQueueNum".to_string(),
            self.max_lmq_consume_queue_num.to_string(),
        );
        properties.insert(
            "enableScheduleAsyncDeliver".to_string(),
            self.enable_schedule_async_deliver.to_string(),
        );
        properties.insert(
            "scheduleAsyncDeliverMaxPendingLimit".to_string(),
            self.schedule_async_deliver_max_pending_limit.to_string(),
        );
        properties.insert(
            "scheduleAsyncDeliverMaxResendNum2Blocked".to_string(),
            self.schedule_async_deliver_max_resend_num2_blocked.to_string(),
        );
        properties.insert(
            "maxBatchDeleteFilesNum".to_string(),
            self.max_batch_delete_files_num.to_string(),
        );
        properties.insert("dispatchCqThreads".to_string(), self.dispatch_cq_threads.to_string());
        properties.insert("dispatchCqCacheNum".to_string(), self.dispatch_cq_cache_num.to_string());
        properties.insert("enableAsyncReput".to_string(), self.enable_async_reput.to_string());
        properties.insert(
            "recheckReputOffsetFromCq".to_string(),
            self.recheck_reput_offset_from_cq.to_string(),
        );
        properties.insert("maxTopicLength".to_string(), self.max_topic_length.to_string());
        properties.insert(
            "autoMessageVersionOnTopicLen".to_string(),
            self.auto_message_version_on_topic_len.to_string(),
        );
        properties.insert(
            "enabledAppendPropCrc".to_string(),
            self.enabled_append_prop_crc.to_string(),
        );
        properties.insert("forceVerifyPropCrc".to_string(), self.force_verify_prop_crc.to_string());
        properties.insert(
            "travelCqFileNumWhenGetMessage".to_string(),
            self.travel_cq_file_num_when_get_message.to_string(),
        );
        properties.insert(
            "correctLogicMinOffsetSleepInterval".to_string(),
            self.correct_logic_min_offset_sleep_interval.to_string(),
        );
        properties.insert(
            "correctLogicMinOffsetForceInterval".to_string(),
            self.correct_logic_min_offset_force_interval.to_string(),
        );
        properties.insert(
            "mappedFileSwapEnable".to_string(),
            self.mapped_file_swap_enable.to_string(),
        );
        properties.insert(
            "enableMappedFileLifecycleWaveB".to_string(),
            self.enable_mapped_file_lifecycle_wave_b.to_string(),
        );
        properties.insert(
            "commitLogForceSwapMapInterval".to_string(),
            self.commit_log_force_swap_map_interval.to_string(),
        );
        properties.insert(
            "commitLogSwapMapInterval".to_string(),
            self.commit_log_swap_map_interval.to_string(),
        );
        properties.insert(
            "commitLogSwapMapReserveFileNum".to_string(),
            self.commit_log_swap_map_reserve_file_num.to_string(),
        );
        properties.insert(
            "logicQueueForceSwapMapInterval".to_string(),
            self.logic_queue_force_swap_map_interval.to_string(),
        );
        properties.insert(
            "logicQueueSwapMapInterval".to_string(),
            self.logic_queue_swap_map_interval.to_string(),
        );
        properties.insert(
            "cleanSwappedMapInterval".to_string(),
            self.clean_swapped_map_interval.to_string(),
        );
        properties.insert(
            "logicQueueSwapMapReserveFileNum".to_string(),
            self.logic_queue_swap_map_reserve_file_num.to_string(),
        );
        properties.insert(
            "searchBcqByCacheEnable".to_string(),
            self.search_bcq_by_cache_enable.to_string(),
        );
        properties.insert(
            "dispatchFromSenderThread".to_string(),
            self.dispatch_from_sender_thread.to_string(),
        );
        properties.insert(
            "wakeCommitWhenPutMessage".to_string(),
            self.wake_commit_when_put_message.to_string(),
        );
        properties.insert(
            "wakeFlushWhenPutMessage".to_string(),
            self.wake_flush_when_put_message.to_string(),
        );
        properties.insert(
            "enableCleanExpiredOffset".to_string(),
            self.enable_clean_expired_offset.to_string(),
        );
        properties.insert(
            "maxAsyncPutMessageRequests".to_string(),
            self.max_async_put_message_requests.to_string(),
        );
        properties.insert(
            "pullBatchMaxMessageCount".to_string(),
            self.pull_batch_max_message_count.to_string(),
        );
        properties.insert("totalReplicas".to_string(), self.total_replicas.to_string());
        properties.insert("inSyncReplicas".to_string(), self.in_sync_replicas.to_string());
        properties.insert("minInSyncReplicas".to_string(), self.min_in_sync_replicas.to_string());
        properties.insert(
            "allAckInSyncStateSet".to_string(),
            self.all_ack_in_sync_state_set.to_string(),
        );
        properties.insert(
            "enableAutoInSyncReplicas".to_string(),
            self.enable_auto_in_sync_replicas.to_string(),
        );
        properties.insert(
            "haFlowControlEnable".to_string(),
            self.ha_flow_control_enable.to_string(),
        );
        properties.insert(
            "maxHaTransferByteInSecond".to_string(),
            self.max_ha_transfer_byte_in_second.to_string(),
        );
        properties.insert(
            "haMaxTimeSlaveNotCatchup".to_string(),
            self.ha_max_time_slave_not_catchup.to_string(),
        );
        properties.insert(
            "syncMasterFlushOffsetWhenStartup".to_string(),
            self.sync_master_flush_offset_when_startup.to_string(),
        );
        properties.insert("maxChecksumRange".to_string(), self.max_checksum_range.to_string());
        properties.insert(
            "replicasPerDiskPartition".to_string(),
            self.replicas_per_disk_partition.to_string(),
        );
        properties.insert(
            "logicalDiskSpaceCleanForciblyThreshold".to_string(),
            self.logical_disk_space_clean_forcibly_threshold.to_string(),
        );
        properties.insert(
            "maxSlaveResendLength".to_string(),
            self.max_slave_resend_length.to_string(),
        );
        properties.insert("syncFromLastFile".to_string(), self.sync_from_last_file.to_string());
        properties.insert(
            "commitLogAppendQueueCapacity".to_string(),
            self.commit_log_append_queue_capacity.to_string(),
        );
        properties.insert(
            "commitLogAppendQueueBytes".to_string(),
            self.commit_log_append_queue_bytes.to_string(),
        );
        properties.insert(
            "commitLogMicroBatchEnabled".to_string(),
            self.commit_log_micro_batch_enabled.to_string(),
        );
        properties.insert(
            "commitLogMicroBatchMaxItems".to_string(),
            self.commit_log_micro_batch_max_items.to_string(),
        );
        properties.insert(
            "commitLogMicroBatchMaxBytes".to_string(),
            self.commit_log_micro_batch_max_bytes.to_string(),
        );
        properties.insert(
            "commitLogMicroBatchMaxWaitMicros".to_string(),
            self.commit_log_micro_batch_max_wait_micros.to_string(),
        );
        properties.insert("asyncLearner".to_string(), self.async_learner.to_string());
        properties.insert(
            "maxConsumeQueueScan".to_string(),
            self.max_consume_queue_scan.to_string(),
        );
        properties.insert(
            "sampleCountThreshold".to_string(),
            self.sample_count_threshold.to_string(),
        );
        properties.insert(
            "coldDataFlowControlEenable".to_string(),
            self.cold_data_flow_control_enable.to_string(),
        );
        properties.insert("coldDataScanEnable".to_string(), self.cold_data_scan_enable.to_string());
        properties.insert(
            "dataReadAheadEnable".to_string(),
            self.data_read_ahead_enable.to_string(),
        );
        properties.insert(
            "timerColdDataCheckIntervalMs".to_string(),
            self.timer_cold_data_check_interval_ms.to_string(),
        );
        properties.insert("sampleSteps".to_string(), self.sample_steps.to_string());
        properties.insert(
            "accessMessageInMemoryHotRatio".to_string(),
            self.access_message_in_memory_hot_ratio.to_string(),
        );
        properties.insert(
            "enableBuildConsumeQueueConcurrently".to_string(),
            self.enable_build_consume_queue_concurrently.to_string(),
        );
        properties.insert(
            "enableLocalFileConsumeQueueRecoveryConcurrently".to_string(),
            self.enable_local_file_consume_queue_recovery_concurrently.to_string(),
        );
        properties.insert(
            "localFileConsumeQueueRecoveryParallelism".to_string(),
            self.local_file_consume_queue_recovery_parallelism.to_string(),
        );
        properties.insert(
            "effectiveLocalFileConsumeQueueRecoveryParallelism".to_string(),
            self.effective_local_file_consume_queue_recovery_parallelism()
                .to_string(),
        );
        properties.insert(
            "enableBackgroundIndexRebuild".to_string(),
            self.enable_background_index_rebuild.to_string(),
        );
        properties.insert(
            "effectiveBackgroundIndexRebuildEnable".to_string(),
            self.effective_background_index_rebuild_enable().to_string(),
        );
        properties.insert(
            "backgroundIndexRebuildGrayMode".to_string(),
            self.background_index_rebuild_gray_mode().to_string(),
        );
        properties.insert(
            "backgroundIndexRebuildBatchSize".to_string(),
            self.background_index_rebuild_batch_size.to_string(),
        );
        properties.insert(
            "backgroundIndexRebuildBytesPerSecond".to_string(),
            self.background_index_rebuild_bytes_per_second.to_string(),
        );
        properties.insert(
            "backgroundIndexRebuildMaxRetries".to_string(),
            self.background_index_rebuild_max_retries.to_string(),
        );
        properties.insert(
            "batchDispatchRequestThreadPoolNums".to_string(),
            self.batch_dispatch_request_thread_pool_nums.to_string(),
        );
        properties.insert(
            "cleanRocksdbDirtyCqIntervalMin".to_string(),
            self.clean_rocksdb_dirty_cq_interval_min.to_string(),
        );
        properties.insert(
            "statRocksdbCqIntervalSec".to_string(),
            self.stat_rocksdb_cq_interval_sec.to_string(),
        );
        properties.insert(
            "memTableFlushIntervalMs".into(),
            self.mem_table_flush_interval_ms.to_string(),
        );
        properties.insert(
            "rocksdbCheckpointIntervalMs".into(),
            self.rocksdb_checkpoint_interval_ms.to_string(),
        );
        properties.insert(
            "rocksdbBackupIntervalMs".into(),
            self.rocksdb_backup_interval_ms.to_string(),
        );
        properties.insert(
            "rocksdbBackupDir".into(),
            self.rocksdb_backup_dir
                .as_ref()
                .map_or_else(String::new, ToString::to_string),
        );
        properties.insert(
            "rocksdbBlockCacheBudgetBytes".into(),
            self.rocksdb_block_cache_budget_bytes.to_string(),
        );
        properties.insert(
            "rocksdbWriteBufferBudgetBytes".into(),
            self.rocksdb_write_buffer_budget_bytes.to_string(),
        );
        properties.insert(
            "realTimePersistRocksdbConfig".into(),
            self.real_time_persist_rocksdb_config.to_string(),
        );
        properties.insert("enableRocksdbLog".into(), self.enable_rocksdb_log.to_string());
        properties.insert("topicQueueLockNum".into(), self.topic_queue_lock_num.to_string());
        properties.insert("maxFilterMessageSize".into(), self.max_filter_message_size.to_string());
        properties.insert(
            "useSeparateStorePathForRocksdbCQ".into(),
            self.use_separate_store_path_for_rocksdb_cq.to_string(),
        );
        properties
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect::<HashMap<CheetahString, CheetahString>>()
    }
}

#[cfg(test)]
mod tests {
    use super::bounded_local_file_consume_queue_recovery_parallelism;
    use super::FlushDiskType;
    use super::LinuxMappedFileWarmMode;
    use super::LinuxMemoryLockMode;
    use super::LinuxRecoveryFadviseMode;
    use super::LinuxStorageProfile;
    use super::LinuxTransferEngine;
    use super::MessageStoreConfig;
    use super::RecoveryMode;
    use super::LOCAL_FILE_CONSUME_QUEUE_RECOVERY_PARALLELISM_SAFETY_CAP;

    #[test]
    fn store_root_has_a_default_only_with_a_home_directory() {
        let home = std::path::PathBuf::from("home");
        assert_eq!(
            super::defaults::store_path_root_dir_in(Some(home.clone())).as_str(),
            home.join("store").to_string_lossy()
        );
        assert!(super::defaults::store_path_root_dir_in(None).is_empty());
    }

    #[test]
    fn default_max_checksum_range_matches_java_default() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.max_checksum_range, 1024 * 1024 * 1024);
        assert!(!config.enable_mapped_file_lifecycle_wave_b);
        assert_eq!(config.get_properties()["enableMappedFileLifecycleWaveB"], "false");
    }

    #[test]
    fn production_defaults_match_the_store_contract() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.max_recovery_commit_log_files, 30);
        assert_eq!(config.flush_commit_log_least_pages, 4);
        assert_eq!(config.commit_commit_log_least_pages, 4);
        assert_eq!(config.flush_consume_queue_least_pages, 2);
        assert_eq!(config.flush_consume_queue_thorough_interval, 60_000);
        assert_eq!(config.flush_disk_type, FlushDiskType::AsyncFlush);
        assert_eq!(config.slave_timeout, 3_000);
        assert_eq!(config.transient_store_pool_size, 5);
        assert_eq!(config.min_in_sync_replicas, 1);
        assert_eq!(config.ha_max_time_slave_not_catchup, 15_000);
        assert!(!config.all_ack_in_sync_state_set);
        assert!(config.enable_async_reput);
        assert_eq!(config.get_properties()["enableAsyncReput"], "true");
    }

    #[test]
    fn settings_left_out_of_a_config_file_keep_their_defaults() -> Result<(), serde_json::Error> {
        // Zero for deleteFileBatchMax would keep every expired CommitLog file.
        let config: MessageStoreConfig = serde_json::from_str("{}")?;

        assert_eq!(config, MessageStoreConfig::default());
        Ok(())
    }

    #[test]
    fn serde_requires_an_explicit_wave_b_opt_in() -> Result<(), serde_json::Error> {
        let legacy: MessageStoreConfig = serde_json::from_str("{}")?;
        let enabled: MessageStoreConfig = serde_json::from_str(r#"{"enableMappedFileLifecycleWaveB":true}"#)?;
        let serial_reput: MessageStoreConfig = serde_json::from_str(r#"{"enableAsyncReput":false}"#)?;

        assert!(!legacy.enable_mapped_file_lifecycle_wave_b);
        assert!(legacy.enable_async_reput);
        assert!(enabled.enable_mapped_file_lifecycle_wave_b);
        assert_eq!(enabled.get_properties()["enableMappedFileLifecycleWaveB"], "true");
        assert!(!serial_reput.enable_async_reput);
        Ok(())
    }

    #[test]
    fn commit_log_append_sequencer_has_bounded_production_defaults() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.commit_log_append_queue_capacity, 1024);
        assert_eq!(config.commit_log_append_queue_bytes, 64 * 1024 * 1024);
        assert!(config.commit_log_micro_batch_enabled);
        assert_eq!(config.commit_log_micro_batch_max_items, 32);
        assert_eq!(config.commit_log_micro_batch_max_bytes, 1024 * 1024);
        assert_eq!(config.commit_log_micro_batch_max_wait_micros, 0);

        let properties = config.get_properties();
        assert_eq!(properties["commitLogAppendQueueCapacity"], "1024");
        assert_eq!(properties["commitLogAppendQueueBytes"], (64 * 1024 * 1024).to_string());
        assert_eq!(properties["commitLogMicroBatchEnabled"], "true");
        assert_eq!(properties["commitLogMicroBatchMaxItems"], "32");
        assert_eq!(properties["commitLogMicroBatchMaxBytes"], (1024 * 1024).to_string());
        assert_eq!(properties["commitLogMicroBatchMaxWaitMicros"], "0");
    }

    #[test]
    fn serde_defaults_the_ha_transfer_limit_to_the_production_value() -> Result<(), serde_json::Error> {
        let legacy: MessageStoreConfig = serde_json::from_str("{}")?;

        assert_eq!(legacy.max_ha_transfer_byte_in_second, 100 * 1024 * 1024);
        Ok(())
    }

    #[test]
    fn serde_loads_commit_log_append_sequencer_settings() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "commitLogAppendQueueCapacity": 64,
                "commitLogAppendQueueBytes": 8388608,
                "commitLogMicroBatchEnabled": false,
                "commitLogMicroBatchMaxItems": 8,
                "commitLogMicroBatchMaxBytes": 524288,
                "commitLogMicroBatchMaxWaitMicros": 125
            }"#,
        )?;

        assert_eq!(config.commit_log_append_queue_capacity, 64);
        assert_eq!(config.commit_log_append_queue_bytes, 8 * 1024 * 1024);
        assert!(!config.commit_log_micro_batch_enabled);
        assert_eq!(config.commit_log_micro_batch_max_items, 8);
        assert_eq!(config.commit_log_micro_batch_max_bytes, 512 * 1024);
        assert_eq!(config.commit_log_micro_batch_max_wait_micros, 125);
        Ok(())
    }

    #[test]
    fn ha_listener_address_is_configurable_and_exported() {
        let config: MessageStoreConfig = serde_json::from_value(serde_json::json!({ "haListenAddress": "127.0.0.1" }))
            .expect("HA listener address should deserialize");

        assert_eq!(config.ha_listen_address, std::net::IpAddr::from([127, 0, 0, 1]));
        assert_eq!(config.get_properties()["haListenAddress"], "127.0.0.1");
    }

    #[test]
    fn index_flush_interval_defaults_to_ten_seconds_and_is_configurable() -> Result<(), serde_json::Error> {
        let legacy: MessageStoreConfig = serde_json::from_str("{}")?;
        assert_eq!(legacy.flush_interval_index, 10_000);
        assert_eq!(MessageStoreConfig::default().flush_interval_index, 10_000);

        let off: MessageStoreConfig = serde_json::from_value(serde_json::json!({ "flushIntervalIndex": 0 }))?;
        assert_eq!(off.flush_interval_index, 0);
        assert_eq!(off.get_properties()["flushIntervalIndex"], "0");
        Ok(())
    }

    #[test]
    fn default_disk_cleanup_config_matches_java_defaults() {
        let config = MessageStoreConfig::default();
        assert_eq!(config.disk_space_warning_level_ratio, 90);
        assert_eq!(config.disk_space_clean_forcibly_ratio, 85);
        assert_eq!(config.file_reserved_time, 72);
        assert!(config.clean_file_forcibly_enable);
    }

    #[test]
    fn normalized_local_store_config_preserves_legacy_defaults() {
        let config = MessageStoreConfig::default();
        let local_store_config = config.normalized_local_store_config();

        assert_eq!(
            local_store_config.store_path_root_dir,
            std::path::PathBuf::from(config.store_path_root_dir.as_str())
        );
        assert_eq!(
            local_store_config.commit_log_paths,
            vec![std::path::PathBuf::from(config.get_store_path_commit_log())]
        );
        assert_eq!(
            local_store_config.recovery.consume_queue_parallelism,
            config.effective_local_file_consume_queue_recovery_parallelism()
        );
        assert!(!local_store_config.recovery.background_index_rebuild_enabled);
        assert!(local_store_config.query.message_index_enabled);
        assert!(!local_store_config.reput.read_uncommitted);
        assert_eq!(local_store_config.cleanup.disk_warning_ratio, 0.90);
        assert_eq!(local_store_config.cleanup.disk_clean_forcibly_ratio, 0.85);
        assert_eq!(local_store_config.cleanup.disk_max_used_ratio, 0.75);
        assert!(local_store_config.cleanup.clean_file_forcibly_enabled);
    }

    #[test]
    fn normalized_local_store_config_uses_deserialized_alias_values() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "store_io_hint_enable": false,
                "storePathCommitLog": "one,two",
                "diskSpaceWarningLevelRatio": 1,
                "diskSpaceCleanForciblyRatio": 100,
                "diskMaxUsedSpaceRatio": 1,
                "readUncommitted": true
            }"#,
        )?;

        let local_store_config = config.normalized_local_store_config();

        assert_eq!(local_store_config.commit_log_paths.len(), 2);
        assert!(!local_store_config.store_io_hint_enabled);
        assert_eq!(local_store_config.cleanup.disk_warning_ratio, 0.35);
        assert_eq!(local_store_config.cleanup.disk_clean_forcibly_ratio, 0.85);
        assert_eq!(local_store_config.cleanup.disk_max_used_ratio, 0.10);
        assert!(local_store_config.reput.read_uncommitted);
        Ok(())
    }

    #[test]
    fn commit_log_paths_preserve_java_multipath_and_readonly_fields() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "storePathCommitLog": "one, two,one",
                "readOnlyCommitLogStorePaths": "archive"
            }"#,
        )?;

        assert_eq!(
            config.commit_log_writable_paths(),
            vec![
                std::path::PathBuf::from("one"),
                std::path::PathBuf::from("two"),
                std::path::PathBuf::from("one")
            ]
        );
        assert_eq!(
            config.commit_log_readonly_paths(),
            vec![std::path::PathBuf::from("archive")]
        );
        Ok(())
    }

    #[test]
    fn normalized_local_store_config_keeps_camel_case_and_alias_inputs_equivalent() -> Result<(), serde_json::Error> {
        let camel_case: MessageStoreConfig = serde_json::from_str(r#"{"storeIoHintEnable":false}"#)?;
        let alias: MessageStoreConfig = serde_json::from_str(r#"{"store_io_hint_enable":false}"#)?;

        assert_eq!(
            camel_case.normalized_local_store_config(),
            alias.normalized_local_store_config()
        );
        Ok(())
    }

    #[test]
    fn serde_defaults_keep_file_reserved_time_java_default() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str("{}")?;
        assert_eq!(config.file_reserved_time, 72);
        Ok(())
    }

    #[test]
    fn default_recovery_mode_is_strict_for_behavior_compatibility() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.recovery_mode, RecoveryMode::Strict);
        assert_eq!(config.get_properties()["recoveryMode"], "strict");
    }

    #[test]
    fn local_file_consume_queue_recovery_concurrency_is_disabled_by_default() {
        let config = MessageStoreConfig::default();

        assert!(!config.enable_local_file_consume_queue_recovery_concurrently);
        assert_eq!(config.local_file_consume_queue_recovery_parallelism, 0);
        assert_eq!(
            config.get_properties()["enableLocalFileConsumeQueueRecoveryConcurrently"],
            "false"
        );
        assert_eq!(config.get_properties()["localFileConsumeQueueRecoveryParallelism"], "0");
    }

    #[test]
    fn serde_loads_local_file_consume_queue_recovery_concurrency() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "enableLocalFileConsumeQueueRecoveryConcurrently": true,
                "localFileConsumeQueueRecoveryParallelism": 4
            }"#,
        )?;

        assert!(config.enable_local_file_consume_queue_recovery_concurrently);
        assert_eq!(config.local_file_consume_queue_recovery_parallelism, 4);
        Ok(())
    }

    #[test]
    fn background_index_rebuild_is_disabled_by_default() {
        let config = MessageStoreConfig::default();

        assert!(!config.enable_background_index_rebuild);
        assert_eq!(config.background_index_rebuild_batch_size, 64);
        assert_eq!(config.background_index_rebuild_bytes_per_second, 32 * 1024 * 1024);
        assert_eq!(config.background_index_rebuild_max_retries, 3);
        assert_eq!(config.get_properties()["enableBackgroundIndexRebuild"], "false");
        assert_eq!(
            config.get_properties()["effectiveBackgroundIndexRebuildEnable"],
            "false"
        );
        assert_eq!(config.get_properties()["backgroundIndexRebuildGrayMode"], "disabled");
        assert_eq!(config.get_properties()["backgroundIndexRebuildBatchSize"], "64");
    }

    #[test]
    fn strict_mode_blocks_background_index_rebuild_gray_enablement() {
        let config = MessageStoreConfig {
            enable_background_index_rebuild: true,
            recovery_mode: RecoveryMode::Strict,
            ..MessageStoreConfig::default()
        };

        assert!(!config.effective_background_index_rebuild_enable());
        assert_eq!(config.background_index_rebuild_gray_mode(), "strict_blocked");
        assert_eq!(
            config.get_properties()["effectiveBackgroundIndexRebuildEnable"],
            "false"
        );
        assert_eq!(
            config.get_properties()["backgroundIndexRebuildGrayMode"],
            "strict_blocked"
        );
    }

    #[test]
    fn serde_loads_background_index_rebuild_config() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "recoveryMode": "balanced",
                "enableBackgroundIndexRebuild": true,
                "backgroundIndexRebuildBatchSize": 16,
                "backgroundIndexRebuildBytesPerSecond": 1048576,
                "backgroundIndexRebuildMaxRetries": 5
            }"#,
        )?;

        assert!(config.enable_background_index_rebuild);
        assert!(config.effective_background_index_rebuild_enable());
        assert_eq!(config.background_index_rebuild_gray_mode(), "balanced_gray");
        assert_eq!(config.background_index_rebuild_batch_size, 16);
        assert_eq!(config.background_index_rebuild_bytes_per_second, 1_048_576);
        assert_eq!(config.background_index_rebuild_max_retries, 5);
        Ok(())
    }

    #[test]
    fn local_file_consume_queue_recovery_parallelism_defaults_to_bounded_cpu_count() {
        assert_eq!(bounded_local_file_consume_queue_recovery_parallelism(0, 1), 1);
        assert_eq!(bounded_local_file_consume_queue_recovery_parallelism(0, 4), 4);
        assert_eq!(
            bounded_local_file_consume_queue_recovery_parallelism(0, 64),
            LOCAL_FILE_CONSUME_QUEUE_RECOVERY_PARALLELISM_SAFETY_CAP
        );
    }

    #[test]
    fn local_file_consume_queue_recovery_parallelism_clamps_explicit_values() {
        assert_eq!(bounded_local_file_consume_queue_recovery_parallelism(1, 4), 1);
        assert_eq!(bounded_local_file_consume_queue_recovery_parallelism(6, 4), 4);
        assert_eq!(
            bounded_local_file_consume_queue_recovery_parallelism(64, 64),
            LOCAL_FILE_CONSUME_QUEUE_RECOVERY_PARALLELISM_SAFETY_CAP
        );
    }

    #[test]
    fn serde_loads_snake_case_recovery_mode() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "recoveryMode": "balanced"
            }"#,
        )?;

        assert_eq!(config.recovery_mode, RecoveryMode::Balanced);
        Ok(())
    }

    #[test]
    fn default_timer_rocksdb_config_matches_java_defaults() {
        let config = MessageStoreConfig::default();
        assert!(!config.timer_rocksdb_enable);
        assert!(!config.timer_rocksdb_stop_scan);
        assert_eq!(config.timer_rocksdb_precision_ms, 1000);
        assert_eq!(config.timer_rocksdb_roll_max_tps, 8000.0);
        assert_eq!(config.timer_rocksdb_time_expired_max_tps, 200000.0);
        assert_eq!(config.timer_rocksdb_roll_interval_hours, 1);
        assert_eq!(config.timer_rocksdb_roll_range_hours, 2);
        assert!(config.timer_recall_to_time_wheel_enable);
        assert!(config.timer_recall_to_timeline_enable);

        let properties = config.get_properties();
        assert_eq!(properties["timerRocksDBEnable"], "false");
        assert_eq!(properties["timerRocksDBStopScan"], "false");
        assert_eq!(properties["timerRocksDBPrecisionMs"], "1000");
        assert_eq!(properties["timerRocksDBRollMaxTps"], "8000");
        assert_eq!(properties["timerRocksDBTimeExpiredMaxTps"], "200000");
        assert_eq!(properties["timerRocksDBRollIntervalHours"], "1");
        assert_eq!(properties["timerRocksDBRollRangeHours"], "2");
        assert_eq!(properties["timerRecallToTimeWheelEnable"], "true");
        assert_eq!(properties["timerRecallToTimelineEnable"], "true");
    }

    #[test]
    fn default_message_rocksdb_config_matches_java_defaults() {
        let config = MessageStoreConfig::default();

        assert!(!config.trans_rocksdb_enable);
        assert_eq!(config.max_rocksdb_index_query_days, 7);
        assert_eq!(config.pop_rocksdb_block_cache_size, 256 * 1024 * 1024);
        assert_eq!(config.pop_rocksdb_write_buffer_size, 32 * 1024 * 1024);
        assert_eq!(config.rocksdb_block_cache_budget_bytes, 1024 * 1024 * 1024);
        assert_eq!(config.rocksdb_write_buffer_budget_bytes, 512 * 1024 * 1024);
        assert!(config.use_separate_store_path_for_rocksdb_cq);

        let properties = config.get_properties();
        assert_eq!(properties["transRocksDBEnable"], "false");
        assert_eq!(properties["maxRocksDBIndexQueryDays"], "7");
        assert_eq!(properties["popRocksdbBlockCacheSize"], (256 * 1024 * 1024).to_string());
        assert_eq!(properties["popRocksdbWriteBufferSize"], (32 * 1024 * 1024).to_string());
        assert_eq!(properties["useSeparateStorePathForRocksdbCQ"], "true");
    }

    #[test]
    fn serde_defaults_keep_message_rocksdb_java_defaults() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str("{}")?;

        assert!(!config.trans_rocksdb_enable);
        assert_eq!(config.max_rocksdb_index_query_days, 7);
        assert_eq!(config.pop_rocksdb_block_cache_size, 256 * 1024 * 1024);
        assert_eq!(config.pop_rocksdb_write_buffer_size, 32 * 1024 * 1024);
        assert!(config.use_separate_store_path_for_rocksdb_cq);
        Ok(())
    }

    #[test]
    fn lmq_quota_defaults_and_java_alias_preserve_explicit_zero() -> Result<(), serde_json::Error> {
        let defaults: MessageStoreConfig = serde_json::from_str("{}")?;
        assert!(!defaults.enable_lmq_quota);
        assert_eq!(defaults.max_lmq_consume_queue_num, 20_000);

        let enabled: MessageStoreConfig = serde_json::from_str(r#"{"enableLmqQuota":true,"maxLmqConsumeQueueNum":0}"#)?;
        assert!(enabled.enable_lmq_quota);
        assert_eq!(enabled.max_lmq_consume_queue_num, 0);
        assert_eq!(enabled.get_properties()["enableLmqQuota"], "true");
        assert_eq!(enabled.get_properties()["maxLmqConsumeQueueNum"], "0");
        Ok(())
    }

    #[test]
    fn serde_loads_java_rocksdb_cq_separate_path_alias() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "useSeparateStorePathForRocksdbCQ": false
            }"#,
        )?;

        assert!(!config.use_separate_store_path_for_rocksdb_cq);
        Ok(())
    }

    #[test]
    fn default_rocksdb_operational_config_is_disabled_until_explicitly_set() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.rocksdb_checkpoint_interval_ms, 0);
        assert_eq!(config.rocksdb_backup_interval_ms, 0);
        assert!(config.rocksdb_backup_dir.is_none());

        let properties = config.get_properties();
        assert_eq!(properties["rocksdbCheckpointIntervalMs"], "0");
        assert_eq!(properties["rocksdbBackupIntervalMs"], "0");
        assert_eq!(properties["rocksdbBackupDir"], "");
        assert_eq!(
            properties["rocksdbBlockCacheBudgetBytes"],
            (1024 * 1024 * 1024).to_string()
        );
        assert_eq!(
            properties["rocksdbWriteBufferBudgetBytes"],
            (512 * 1024 * 1024).to_string()
        );
    }

    #[test]
    fn serde_loads_rocksdb_operational_config() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "rocksdbCheckpointIntervalMs": 60000,
                "rocksdbBackupIntervalMs": 3600000,
                "rocksdbBackupDir": "store/backup",
                "rocksdbBlockCacheBudgetBytes": 268435456,
                "rocksdbWriteBufferBudgetBytes": 134217728
            }"#,
        )?;

        assert_eq!(config.rocksdb_checkpoint_interval_ms, 60_000);
        assert_eq!(config.rocksdb_backup_interval_ms, 3_600_000);
        assert_eq!(
            config.rocksdb_backup_dir.as_ref().map(|path| path.as_str()),
            Some("store/backup")
        );
        assert_eq!(config.rocksdb_block_cache_budget_bytes, 256 * 1024 * 1024);
        assert_eq!(config.rocksdb_write_buffer_budget_bytes, 128 * 1024 * 1024);
        Ok(())
    }

    #[test]
    fn serde_defaults_keep_timer_max_delay_sec_java_default() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str("{}")?;
        assert_eq!(config.timer_max_delay_sec, 3600 * 24 * 3);
        Ok(())
    }

    #[test]
    fn linux_storage_profiles_have_expected_mappings() {
        let balanced = LinuxStorageProfile::Balanced.settings();
        assert_eq!(balanced.transfer_engine, LinuxTransferEngine::Vectored);
        assert!(balanced.file_preallocate_enable);
        assert_eq!(balanced.mapped_file_warm_mode, LinuxMappedFileWarmMode::Madvise);
        assert_eq!(balanced.memory_lock_mode, LinuxMemoryLockMode::Off);
        assert!(!balanced.ha_sendfile_enable);

        let low_latency = LinuxStorageProfile::LowLatency.settings();
        assert_eq!(low_latency.transfer_engine, LinuxTransferEngine::Vectored);
        assert_eq!(low_latency.mapped_file_warm_mode, LinuxMappedFileWarmMode::MadviseTouch);
        assert_eq!(low_latency.memory_lock_mode, LinuxMemoryLockMode::ActiveWindow);
        assert!(low_latency.memory_lock_warn_only);

        let high_throughput = LinuxStorageProfile::HighThroughputReplication.settings();
        assert_eq!(high_throughput.transfer_engine, LinuxTransferEngine::Sendfile);
        assert!(high_throughput.ha_sendfile_enable);

        let safe_compat = LinuxStorageProfile::SafeCompat.settings();
        assert_eq!(safe_compat.transfer_engine, LinuxTransferEngine::Bytes);
        assert!(!safe_compat.file_preallocate_enable);
        assert_eq!(safe_compat.mapped_file_warm_mode, LinuxMappedFileWarmMode::Disabled);
    }

    #[test]
    fn platform_optimization_switches_keep_compatible_defaults() {
        let config = MessageStoreConfig::default();

        assert!(!config.store_io_hint_enable);
        assert!(!config.store_lazy_mmap_enable);

        let properties = config.get_properties();
        assert_eq!(properties["storeIoHintEnable"], "false");
        assert_eq!(properties["storeLazyMmapEnable"], "false");
    }

    #[test]
    fn serde_loads_platform_optimization_switches() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "storeIoHintEnable": false,
                "storeLazyMmapEnable": true
            }"#,
        )?;

        assert!(!config.store_io_hint_enable);
        assert!(config.store_lazy_mmap_enable);
        Ok(())
    }

    #[test]
    fn serde_loads_snake_case_linux_storage_profile_config() -> Result<(), serde_json::Error> {
        let config: MessageStoreConfig = serde_json::from_str(
            r#"{
                "linux_storage_optimization_enable": true,
                "linux_storage_profile": "high_throughput_replication",
                "linux_memory_lock_budget_bytes": 268435456,
                "linux_memory_lock_active_window_bytes": 134217728
            }"#,
        )?;

        assert!(config.linux_storage_optimization_enable);
        assert_eq!(
            config.linux_storage_profile,
            LinuxStorageProfile::HighThroughputReplication
        );
        assert_eq!(config.linux_memory_lock_budget_bytes, 268435456);
        assert_eq!(config.linux_memory_lock_active_window_bytes, 134217728);

        let settings = config.effective_linux_storage_profile_settings();
        assert_eq!(settings.transfer_engine, LinuxTransferEngine::Sendfile);
        assert!(settings.ha_sendfile_enable);
        Ok(())
    }

    #[test]
    fn effective_linux_transfer_engine_uses_high_throughput_profile_when_optimization_is_enabled() {
        let config = MessageStoreConfig {
            linux_storage_optimization_enable: true,
            linux_storage_profile: LinuxStorageProfile::HighThroughputReplication,
            ..Default::default()
        };

        assert_eq!(config.effective_linux_transfer_engine(), LinuxTransferEngine::Sendfile);
        assert!(config.effective_linux_ha_sendfile_enable());
    }

    #[test]
    fn effective_linux_transfer_engine_preserves_direct_engine_and_disabled_optimization() {
        let explicit_engine = MessageStoreConfig {
            linux_storage_optimization_enable: true,
            linux_storage_profile: LinuxStorageProfile::HighThroughputReplication,
            linux_transfer_engine: LinuxTransferEngine::Bytes,
            linux_ha_sendfile_enable: false,
            ..Default::default()
        };
        let disabled_profile = MessageStoreConfig {
            linux_storage_optimization_enable: false,
            linux_storage_profile: LinuxStorageProfile::HighThroughputReplication,
            ..Default::default()
        };

        assert_eq!(
            explicit_engine.effective_linux_transfer_engine(),
            LinuxTransferEngine::Bytes
        );
        assert!(!explicit_engine.effective_linux_ha_sendfile_enable());
        assert_eq!(
            disabled_profile.effective_linux_transfer_engine(),
            LinuxTransferEngine::Vectored
        );
        assert!(!disabled_profile.effective_linux_ha_sendfile_enable());
    }

    #[test]
    fn explicit_linux_memory_lock_budget_wins_over_platform_limit() {
        let config = MessageStoreConfig {
            linux_memory_lock_budget_bytes: 4096,
            ..Default::default()
        };

        assert_eq!(config.effective_linux_memory_lock_budget_bytes(Some(8192)), 4096);
    }

    #[test]
    fn zero_linux_memory_lock_budget_derives_conservative_finite_platform_limit() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.effective_linux_memory_lock_budget_bytes(Some(10_000)), 8_000);
    }

    #[test]
    fn zero_linux_memory_lock_budget_keeps_unbounded_when_limit_is_unknown_zero_or_unlimited() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.effective_linux_memory_lock_budget_bytes(None), 0);
        assert_eq!(config.effective_linux_memory_lock_budget_bytes(Some(0)), 0);
        assert_eq!(config.effective_linux_memory_lock_budget_bytes(Some(u64::MAX)), 0);
    }

    #[test]
    fn effective_linux_memory_lock_mode_uses_low_latency_profile_when_optimization_is_enabled() {
        let config = MessageStoreConfig {
            linux_storage_optimization_enable: true,
            linux_storage_profile: LinuxStorageProfile::LowLatency,
            ..Default::default()
        };

        assert_eq!(
            config.effective_linux_memory_lock_mode(),
            LinuxMemoryLockMode::ActiveWindow
        );
    }

    #[test]
    fn effective_linux_recovery_fadvise_respects_io_hint_switch_and_profile() {
        let disabled = MessageStoreConfig {
            store_io_hint_enable: false,
            linux_recovery_fadvise: LinuxRecoveryFadviseMode::Sequential,
            ..Default::default()
        };
        let safe_profile = MessageStoreConfig {
            linux_storage_optimization_enable: true,
            linux_storage_profile: LinuxStorageProfile::SafeCompat,
            linux_recovery_fadvise: LinuxRecoveryFadviseMode::Sequential,
            ..Default::default()
        };

        assert_eq!(
            disabled.effective_linux_recovery_fadvise(),
            LinuxRecoveryFadviseMode::Disabled
        );
        assert_eq!(
            safe_profile.effective_linux_recovery_fadvise(),
            LinuxRecoveryFadviseMode::Disabled
        );
        assert_eq!(
            MessageStoreConfig::default().effective_linux_recovery_fadvise(),
            LinuxRecoveryFadviseMode::Disabled
        );
    }

    #[test]
    fn effective_linux_memory_lock_mode_preserves_direct_mode_and_disabled_optimization() {
        let disabled_profile = MessageStoreConfig {
            linux_storage_optimization_enable: false,
            linux_storage_profile: LinuxStorageProfile::LowLatency,
            ..Default::default()
        };
        let explicit_mode = MessageStoreConfig {
            linux_storage_optimization_enable: true,
            linux_storage_profile: LinuxStorageProfile::SafeCompat,
            linux_memory_lock_mode: LinuxMemoryLockMode::ActiveFile,
            ..Default::default()
        };

        assert_eq!(
            disabled_profile.effective_linux_memory_lock_mode(),
            LinuxMemoryLockMode::Off
        );
        assert_eq!(
            explicit_mode.effective_linux_memory_lock_mode(),
            LinuxMemoryLockMode::ActiveFile
        );
    }

    #[cfg(not(feature = "tieredstore"))]
    #[test]
    fn tieredstore_feature_is_disabled_by_default() {
        let config = MessageStoreConfig::default();

        assert_eq!(config.store_type, crate::base::store_enum::StoreType::LocalFile);
    }

    #[cfg(feature = "tieredstore")]
    #[test]
    fn tieredstore_feature_defaults_to_no_tiered_store_config() {
        let config = MessageStoreConfig::default();

        assert!(
            config.tiered_store_config.is_none(),
            "enabling the Cargo feature must not enable tieredstore without explicit config"
        );
    }
}
