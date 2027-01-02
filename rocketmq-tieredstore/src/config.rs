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

use std::path::PathBuf;
use std::time::Duration;

use rocketmq_store_api::{StoreError, StoreOperation};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
pub enum TieredStorageLevel {
    Disable = 0,
    NotInDisk = 1,
    NotInMem = 2,
    Force = 3,
}

impl TieredStorageLevel {
    #[inline]
    pub fn enabled(self) -> bool {
        !matches!(self, Self::Disable)
    }

    #[inline]
    pub fn check(self, target: Self) -> bool {
        self as u8 >= target as u8
    }
}

/// Physical paths for broker-owned POSIX storage.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "camelCase"))]
pub enum TieredLayout {
    #[default]
    V2,
    /// Keep the original unscoped storePathRootDir and skip migration.
    Legacy,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "serde", serde(default, rename_all = "camelCase"))]
pub struct TieredStoreConfig {
    pub storage_level: TieredStorageLevel,
    pub store_path_root_dir: PathBuf,
    /// Shared POSIX base. New broker deployments default to storePathRootDir/tiered.
    pub tiered_store_file_path: Option<PathBuf>,
    pub tiered_layout: TieredLayout,
    pub commit_log_segment_size: u64,
    pub consume_queue_segment_size: u64,
    pub index_file_max_hash_slot_num: u32,
    pub index_file_max_index_num: u32,
    /// Age at which an active local index becomes eligible for sealing.
    /// Reaching the item limit or filling the hash slots can trigger earlier
    /// sealing. Publication can finish later, after the sealed file is uploaded.
    pub index_seal_interval: Duration,
    pub message_index_enable: bool,
    /// Optional independent object copy. Local WAL retention waits for both owners.
    #[cfg_attr(feature = "serde", serde(skip_serializing_if = "Option::is_none"))]
    pub object_storage: Option<crate::object_store::mirror::ObjectStorageConfig>,
    pub storage_provider_id: String,
    pub metadata_provider: String,
    /// Period between durable metadata and dispatch checkpoints.
    pub metadata_flush_interval: Duration,
    pub delete_file_enable: bool,
    pub file_reserved_time: Duration,
    pub delete_file_interval: Duration,
    /// Minimum idle time before a flat-file handle is eligible for eviction.
    /// Pending uploads, staged writes or a reader holding the file can delay
    /// eviction until a later scan. Zero disables idle eviction.
    pub flat_file_idle_evict: Duration,
    pub commit_log_rolling_interval: Duration,
    pub commit_log_rolling_min_size: u64,
    /// Minimum message age before upload. Zero disables the delay.
    pub copy_lag_millis: u64,
    /// Upload whole records early until at most this many bytes remain in
    /// the local queue. Zero disables the backlog override.
    pub copy_lag_bytes: u64,
    pub dispatch_worker_count: usize,
    pub max_buffered_bytes: usize,
    pub shutdown_drain_timeout: Duration,
    pub group_commit: bool,
    pub group_commit_timeout: Duration,
    pub group_commit_count: usize,
    pub group_commit_size: usize,
    pub max_group_commit_count: usize,
    /// Initial per-partition retry delay.
    pub retry_backoff_initial: Duration,
    /// Maximum per-partition retry delay.
    pub retry_backoff_max: Duration,
    pub read_ahead_cache_enable: bool,
    /// Global byte budget for Tiered ConsumeQueue and CommitLog read-ahead blocks.
    pub read_ahead_cache_max_bytes: usize,
    pub read_ahead_message_count: usize,
    pub read_ahead_message_size: usize,
    pub read_ahead_cache_expire: Duration,
    pub read_ahead_cache_create_expire: Duration,
    pub read_ahead_cache_after_read_expire: Duration,
    pub remote_read_concurrency: usize,
    pub remote_read_timeout: Duration,
    /// Shared upload budget in bytes per second. Zero is unlimited.
    pub upload_rate_limit_bytes_per_second: u64,
    /// Shared download budget in bytes per second. Zero is unlimited.
    pub download_rate_limit_bytes_per_second: u64,
    pub crc_check_enable: bool,
}

impl TieredStoreConfig {
    /// The broker owns local retention. The tiered retention period is independent.
    ///
    /// # Errors
    ///
    /// Returns an invalid startup request when a positive delay reaches or
    /// exceeds the local CommitLog retention period.
    pub fn validate_copy_lag(&self, local_retention_hours: usize) -> Result<(), StoreError> {
        if self.copy_lag_millis != 0 && u128::from(self.copy_lag_millis) >= local_retention_hours as u128 * 3_600_000 {
            return Err(crate::error::request_invalid(StoreOperation::Start).with_boxed_source(
                "copyLagMillis must be smaller than local CommitLog retention (fileReservedTime in hours)".into(),
            ));
        }
        Ok(())
    }
}

impl Default for TieredStoreConfig {
    fn default() -> Self {
        Self {
            storage_level: TieredStorageLevel::NotInDisk,
            store_path_root_dir: default_store_root(),
            tiered_store_file_path: None,
            tiered_layout: TieredLayout::default(),
            commit_log_segment_size: 1024 * 1024 * 1024,
            consume_queue_segment_size: 100 * 1024 * 1024,
            index_file_max_hash_slot_num: 5_000_000,
            index_file_max_index_num: 20_000_000,
            index_seal_interval: Duration::from_secs(3600),
            message_index_enable: true,
            object_storage: None,
            storage_provider_id: "posix".to_owned(),
            metadata_provider: "json".to_owned(),
            metadata_flush_interval: Duration::from_secs(1),
            delete_file_enable: true,
            file_reserved_time: Duration::from_secs(72 * 60 * 60),
            delete_file_interval: Duration::from_secs(60 * 60),
            flat_file_idle_evict: Duration::from_secs(30 * 60),
            commit_log_rolling_interval: Duration::from_secs(24 * 60 * 60),
            commit_log_rolling_min_size: 16 * 1024 * 1024,
            copy_lag_millis: 0,
            copy_lag_bytes: 0,
            dispatch_worker_count: 4,
            max_buffered_bytes: 64 * 1024 * 1024,
            shutdown_drain_timeout: Duration::from_secs(10),
            group_commit: true,
            group_commit_timeout: Duration::from_secs(30),
            group_commit_count: 4096,
            group_commit_size: 4 * 1024 * 1024,
            max_group_commit_count: 10_000,
            retry_backoff_initial: Duration::from_millis(100),
            retry_backoff_max: Duration::from_secs(30),
            read_ahead_cache_enable: true,
            read_ahead_cache_max_bytes: 64 * 1024 * 1024,
            read_ahead_message_count: 4096,
            read_ahead_message_size: 16 * 1024 * 1024,
            read_ahead_cache_expire: Duration::from_secs(15),
            read_ahead_cache_create_expire: Duration::from_secs(180),
            read_ahead_cache_after_read_expire: Duration::from_secs(10),
            remote_read_concurrency: 16,
            remote_read_timeout: Duration::from_secs(5),
            upload_rate_limit_bytes_per_second: 0,
            download_rate_limit_bytes_per_second: 0,
            crc_check_enable: false,
        }
    }
}

fn default_store_root() -> PathBuf {
    std::env::var_os("HOME")
        .or_else(|| std::env::var_os("USERPROFILE"))
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."))
        .join("store")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "serde")]
    #[test]
    fn object_storage_example_loads_with_safe_cleanup_defaults() {
        use crate::object_store::backend::MemoryObjectBackend;
        use crate::object_store::backfill::Backfill;
        use crate::object_store::mirror::ObjectMirror;
        use crate::object_store::s3_config::S3Encryption;
        use crate::object_store::upload::ChunkConfig;
        use crate::object_store::DataScope;

        let cfg: TieredStoreConfig = serde_json::from_str(include_str!("../object-storage.example.json")).unwrap();
        assert_eq!(cfg.storage_level, TieredStorageLevel::NotInDisk);
        assert_eq!(cfg.storage_provider_id, "posix");
        let storage = cfg.object_storage.unwrap();
        assert_eq!(storage.data_scope, DataScope::JavaCompatible);
        assert_eq!(storage.backfill, Backfill::LocalRetained);
        assert_eq!(storage.topics["Orders"].topic_id, 9);
        assert!(storage.cleanup.orphan.dry_run);
        assert!(storage.cleanup.retention_ms.is_none());
        assert!(!storage.cleanup.delete_retired);
        let s3 = storage.s3.as_ref().unwrap();
        assert_eq!(s3.endpoint.as_deref(), Some("http://127.0.0.1:9000"));
        assert!(s3.path_style);
        assert_eq!(s3.encryption, S3Encryption::BucketDefault);
        let mirror = ObjectMirror::new(
            MemoryObjectBackend::default(),
            "east",
            "broker-a",
            storage,
            ChunkConfig::default(),
        )
        .unwrap();
        assert_eq!(mirror.queue_count(), 4);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn storage_provider_id_round_trips_with_canonical_key() {
        let config: TieredStoreConfig = serde_json::from_value(serde_json::json!({
            "storageProviderId": "memory"
        }))
        .unwrap();
        assert_eq!(config.storage_provider_id, "memory");

        let value = serde_json::to_value(&config).unwrap();
        assert_eq!(value["storageProviderId"], "memory");
        assert!(value.get("backendProvider").is_none());
        assert_eq!(serde_json::from_value::<TieredStoreConfig>(value).unwrap(), config);
    }

    #[cfg(feature = "serde")]
    #[test]
    fn storage_provider_id_defaults_without_canonical_key() {
        for value in [
            serde_json::json!({}),
            serde_json::json!({ "backendProvider": "memory" }),
        ] {
            let config: TieredStoreConfig = serde_json::from_value(value).unwrap();
            assert_eq!(config.storage_provider_id, "posix");
        }
    }

    #[cfg(feature = "serde")]
    #[test]
    fn legacy_dispatch_keys_are_ignored_on_upgrade() {
        let old = serde_json::json!({
            "storageProviderId":"posix", "dispatchMode":"legacy",
            "maxPendingTasks":0, "maxPendingBytes":0,
            "sourceEpoch":42, "sourceWalSegmentSize":0,
            "retryLedgerMaxEntries":0, "retryLedgerMaxBytes":0,
            "retryLedgerMaxAge":{"secs":0,"nanos":0}
        });
        let config: TieredStoreConfig = serde_json::from_value(old.clone()).unwrap();
        assert_eq!(config, TieredStoreConfig::default());
        let serialized = serde_json::to_value(config).unwrap();
        for key in old.as_object().unwrap().keys().filter(|k| *k != "storageProviderId") {
            assert!(serialized.get(key).is_none(), "{key}");
        }
    }

    #[test]
    fn copy_lag_defaults_and_retention_units() {
        let mut config = TieredStoreConfig::default();
        assert_eq!((config.copy_lag_millis, config.copy_lag_bytes), (0, 0));
        config.validate_copy_lag(0).unwrap();
        config.copy_lag_millis = 3_600_000;
        let error = config.validate_copy_lag(1).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_REQUEST_INVALID);
        assert_eq!(error.operation(), StoreOperation::Start);
        let reason = std::error::Error::source(&error).unwrap().to_string();
        assert!(reason.contains("copyLagMillis") && reason.contains("fileReservedTime"));
        config.validate_copy_lag(2).unwrap();
        config.copy_lag_millis = u64::MAX;
        assert!(config.validate_copy_lag(72).is_err());
    }

    #[test]
    fn default_config_matches_java_tieredstore_defaults() {
        let config = TieredStoreConfig::default();

        assert_eq!(config.storage_level, TieredStorageLevel::NotInDisk);
        assert_eq!(config.commit_log_segment_size, 1024 * 1024 * 1024);
        assert_eq!(config.consume_queue_segment_size, 100 * 1024 * 1024);
        assert_eq!(config.index_file_max_hash_slot_num, 5_000_000);
        assert_eq!(config.index_file_max_index_num, 20_000_000);
        assert!(config.message_index_enable);
        assert!(config.delete_file_enable);
        assert_eq!(config.metadata_flush_interval, Duration::from_secs(1));
        assert_eq!(config.file_reserved_time, Duration::from_secs(72 * 60 * 60));
        assert_eq!(config.delete_file_interval, Duration::from_secs(60 * 60));
        assert_eq!(config.commit_log_rolling_interval, Duration::from_secs(24 * 60 * 60));
        assert_eq!(config.commit_log_rolling_min_size, 16 * 1024 * 1024);
        assert!(config.group_commit);
        assert_eq!(config.group_commit_timeout, Duration::from_secs(30));
        assert_eq!(config.group_commit_count, 4096);
        assert_eq!(config.group_commit_size, 4 * 1024 * 1024);
        assert_eq!(config.max_group_commit_count, 10_000);
        assert_eq!(config.retry_backoff_initial, Duration::from_millis(100));
        assert_eq!(config.retry_backoff_max, Duration::from_secs(30));
        assert!(config.read_ahead_cache_enable);
        assert_eq!(config.read_ahead_cache_max_bytes, 64 * 1024 * 1024);
        assert_eq!(config.read_ahead_message_count, 4096);
        assert_eq!(config.read_ahead_message_size, 16 * 1024 * 1024);
        assert_eq!(config.read_ahead_cache_expire, Duration::from_secs(15));
        assert!(!config.crc_check_enable);
    }
}
