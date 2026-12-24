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

use std::sync::Arc;
use std::time::Duration;

use rocketmq_runtime::ScheduledExecutionPolicy;
use rocketmq_runtime::ScheduledTaskConfig;
use rocketmq_runtime::ScheduledTaskGroup;
use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

use crate::config::TieredStoreConfig;
use crate::file::TieredFlatFileStore;
use crate::provider::TieredStoreProvider;

pub(super) type CleanupErrorSlot = Arc<Mutex<Option<StoreError>>>;

pub struct CleanupService<P>
where
    P: TieredStoreProvider,
{
    config: Arc<TieredStoreConfig>,
    flat_file_store: Arc<TieredFlatFileStore<P>>,
    shutdown: CancellationToken,
}

impl<P> CleanupService<P>
where
    P: TieredStoreProvider,
{
    pub fn new(
        config: Arc<TieredStoreConfig>,
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            config,
            flat_file_store,
            shutdown,
        }
    }

    pub fn shutdown_token(&self) -> CancellationToken {
        self.shutdown.clone()
    }

    pub(crate) fn schedule(
        &self,
        owner: &crate::runtime::TaskOperationOwner,
        cleanup_error: CleanupErrorSlot,
    ) -> Result<ScheduledTaskGroup, StoreError> {
        let scheduled_tasks = ScheduledTaskGroup::new(owner.task_group().clone());
        let flat_file_store = self.flat_file_store.clone();

        scheduled_tasks
            .schedule_operation(
                owner.operation(),
                ScheduledTaskConfig::fixed_rate_no_overlap(
                    "tieredstore.cleanup.expired-files",
                    self.config.delete_file_interval,
                ),
                ScheduledExecutionPolicy::default(),
                move || {
                    let flat_file_store = flat_file_store.clone();
                    let cleanup_error = cleanup_error.clone();
                    async move {
                        let result = flat_file_store.cleanup_expired(current_time_millis()).await;
                        // Shutdown reports only an unresolved failure. A retry runs on the
                        // next normal tick and never cancels the owner or sibling services.
                        *cleanup_error.lock().await = result.err();
                    }
                },
            )
            .map_err(|error| cleanup_startup_failed("schedule cleanup expired files", error))?;

        let shutdown = self.shutdown.clone();
        let operation_on_shutdown = owner.operation().clone();
        let operation_token = owner.operation().cancellation_token();
        owner
            .task_group()
            .spawn_operation(owner.operation(), "cleanup-shutdown-watcher", async move {
                tokio::select! {
                    _ = shutdown.cancelled() => {
                        operation_on_shutdown.cancel();
                    }
                    _ = operation_token.cancelled() => {}
                }
            })
            .map_err(|error| {
                owner.cancel();
                cleanup_startup_failed("spawn cleanup shutdown watcher", error)
            })?;

        Ok(scheduled_tasks)
    }

    pub async fn cleanup_once(&self) -> Result<(), StoreError> {
        self.flat_file_store.cleanup_expired(current_time_millis()).await
    }

    pub async fn run(self, parent_task_group: TaskGroup) -> Result<(), StoreError> {
        let owner = crate::runtime::TaskOperationOwner::new(parent_task_group, rocketmq_runtime::TaskKind::Service);
        let cleanup_error = Arc::new(Mutex::new(None));
        self.schedule(&owner, cleanup_error.clone())?;

        self.shutdown.cancelled().await;
        let report = owner
            .shutdown_report("rocketmq-tieredstore.cleanup.run", Duration::from_secs(5))
            .await?;
        crate::runtime::shutdown_report_result("tieredstore cleanup run", report)?;
        let cleanup_error = cleanup_error.lock().await.take();
        cleanup_worker_result(cleanup_error)
    }
}

pub(super) fn cleanup_worker_result(error: Option<StoreError>) -> Result<(), StoreError> {
    match error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn cleanup_startup_failed(_operation: &'static str, source: rocketmq_runtime::RuntimeError) -> StoreError {
    crate::error::runtime_error(StoreOperation::Start, source)
}

fn current_time_millis() -> i64 {
    match std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i64,
        Err(_) => 0,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use rocketmq_store_api::StoreError;
    use tokio::time::sleep;

    use super::*;
    use crate::file::ConsumeQueueUnit;
    use crate::file::CONSUME_QUEUE_UNIT_SIZE;
    use crate::metadata::JsonMetadataStore;
    use crate::provider::MemoryProvider;

    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use tokio::sync::Notify;

    use crate::file::FileSegmentType;
    use crate::file::TieredFileSegment;
    use crate::file::TieredFlatFile;
    use crate::metadata::FileSegmentMetadata;
    use crate::metadata::TieredMetadataStore;

    #[derive(Clone, Default)]
    struct DeleteFaults {
        memory: MemoryProvider,
        failures: Arc<AtomicUsize>,
        attempts: Arc<AtomicUsize>,
        gate: Option<Arc<(Notify, Notify)>>,
        deleted: Arc<Notify>,
    }

    const FAULT_PATH: &str = "Fault/0/consumequeue/00000000000000000000";

    impl TieredStoreProvider for DeleteFaults {
        async fn create_segment(
            &self,
            _: StoreOperation,
            path: String,
            kind: FileSegmentType,
            base: u64,
            size: u64,
        ) -> Result<TieredFileSegment<Self>, StoreError> {
            let metadata = FileSegmentMetadata::new(path.clone(), kind, base);
            Ok(TieredFileSegment::new(path, kind, base, size, metadata, self.clone()))
        }

        async fn segment_size(&self, op: StoreOperation, path: String) -> Result<u64, StoreError> {
            self.memory.segment_size(op, path).await
        }

        async fn read(
            &self,
            op: StoreOperation,
            path: String,
            position: u64,
            length: usize,
        ) -> Result<Bytes, StoreError> {
            self.memory.read(op, path, position, length).await
        }

        async fn write(
            &self,
            op: StoreOperation,
            path: String,
            position: u64,
            data: Bytes,
        ) -> Result<usize, StoreError> {
            self.memory.write(op, path, position, data).await
        }

        async fn delete(&self, op: StoreOperation, path: String) -> Result<(), StoreError> {
            if path == FAULT_PATH || path.starts_with("index/") {
                let previous = self.attempts.fetch_add(1, Ordering::SeqCst);
                if previous < self.failures.load(Ordering::SeqCst) {
                    return Err(crate::error::unavailable(op));
                }
                if let Some(gate) = self.gate.as_ref() {
                    gate.0.notify_one();
                    gate.1.notified().await;
                }
                self.memory.delete(op, path).await?;
                self.deleted.notify_one();
                return Ok(());
            }
            self.memory.delete(op, path).await
        }
    }

    fn cleanup_config(root: &tempfile::TempDir) -> Arc<TieredStoreConfig> {
        Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().into(),
            storage_provider_id: "memory".to_owned(),
            commit_log_segment_size: 4,
            consume_queue_segment_size: CONSUME_QUEUE_UNIT_SIZE as u64,
            file_reserved_time: Duration::from_millis(10),
            delete_file_interval: Duration::from_millis(5),
            ..TieredStoreConfig::default()
        })
    }

    async fn append<P: TieredStoreProvider>(
        file: &TieredFlatFile<P>,
        offset: i64,
        timestamp: i64,
    ) -> Result<u64, StoreError> {
        let cl = file
            .append_commit_log(Bytes::from(vec![offset as u8; 4]), timestamp)
            .await?;
        file.append_consume_queue(
            offset,
            ConsumeQueueUnit {
                commit_log_offset: cl as i64,
                size: 4,
                tags_code: 0,
            },
            timestamp,
        )
        .await?;
        file.commit().await?;
        Ok(cl)
    }

    #[tokio::test]
    async fn object_expiry_keeps_failed_deletions_in_the_catalog_until_retry() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            index_file_max_index_num: 1,
            index_file_max_hash_slot_num: 4,
            ..(*cleanup_config(&root)).clone()
        });
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = DeleteFaults::default();
        provider.failures.store(1, Ordering::SeqCst);
        let store = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            metadata.clone(),
            provider.clone(),
        ));
        for n in 1..=2 {
            store
                .append_index_fixture(&[crate::TieredIndexEntry {
                    topic: "Fault".into(),
                    key: "key".into(),
                    queue_id: 0,
                    queue_offset: n,
                    commit_log_offset: 4 * n as u64,
                    message_size: 4,
                    store_timestamp: n * 1000,
                }])
                .await?;
        }
        let objects = metadata.index_objects();
        let service = CleanupService::new(config, store.clone(), CancellationToken::new());
        assert!(service.cleanup_once().await.is_err());
        assert_eq!(provider.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(metadata.index_objects(), objects[..1]);
        assert!(
            provider
                .segment_size(StoreOperation::Read, objects[0].path.clone())
                .await?
                > 0
        );
        assert_eq!(
            provider
                .segment_size(StoreOperation::Read, objects[1].path.clone())
                .await?,
            0
        );
        service.cleanup_once().await?;
        assert_eq!(provider.attempts.load(Ordering::SeqCst), 3);
        assert_eq!(store.cleanup_metrics().consecutive_failures, 0);
        assert!(metadata.index_objects().is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_retries_failed_deletes_without_stopping_the_schedule() -> Result<(), StoreError> {
        for failures in [1, 3] {
            let root = tempfile::tempdir().unwrap();
            let config = cleanup_config(&root);
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            let provider = DeleteFaults::default();
            provider.failures.store(failures, Ordering::SeqCst);
            let store = Arc::new(TieredFlatFileStore::new(config.clone(), metadata, provider.clone()));
            let file = store.get_or_create("Fault".into(), 0)?;
            append(&file, 0, 10).await?;
            append(&file, 1, 20).await?;
            let token = CancellationToken::new();
            let service = CleanupService::new(config, store.clone(), token.clone());
            let context = rocketmq_runtime::RuntimeContext::from_current("cleanup-retry");
            let group = context.service_context("retry").task_group().clone();
            let stop_after_retry = async {
                tokio::select! {
                    _ = provider.deleted.notified() => {
                        // Object deletion precedes durable metadata and completion of the pass.
                        while store.cleanup_metrics().consecutive_failures != 0 {
                            tokio::task::yield_now().await;
                        }
                        token.cancel();
                    },
                    _ = token.cancelled() => {}
                }
            };
            let (result, ()) = tokio::time::timeout(Duration::from_secs(10), async {
                tokio::join!(service.run(group), stop_after_retry)
            })
            .await
            .unwrap();
            assert_eq!(provider.attempts.load(Ordering::SeqCst), failures + 1);
            result?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_isolates_failed_segments_and_queues() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = cleanup_config(&root);
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = DeleteFaults::default();
        provider.failures.store(3, Ordering::SeqCst);
        let store = TieredFlatFileStore::new(config, metadata.clone(), provider.clone());
        for topic in ["Fault", "Other"] {
            let file = store.get_or_create(topic.into(), 0)?;
            for offset in 0..3 {
                append(&file, offset, 10).await?;
            }
        }
        for attempt in 1..=3 {
            assert!(store.cleanup_expired(100).await.is_err());
            assert_eq!(provider.attempts.load(Ordering::SeqCst), attempt);
            assert_eq!(store.cleanup_metrics().consecutive_failures, attempt as u64);
            assert_eq!(store.cleanup_metrics().last_error, Some("storage.unavailable"));
            assert_eq!(metadata.list_file_segments("Fault", 0).await?.len(), 2);
            assert!(metadata.list_file_segments("Other", 0).await?.is_empty());
            assert_eq!(
                provider.segment_size(StoreOperation::Read, FAULT_PATH.into()).await?,
                20
            );
            assert_eq!(
                provider
                    .segment_size(StoreOperation::Read, "Fault/0/consumequeue/00000000000000000020".into())
                    .await?,
                0
            );
            let file = store.get("Fault", 0).unwrap();
            assert_eq!(
                file.read_message_by_queue_offset(0).await?,
                Some(Bytes::from_static(&[0; 4]))
            );
            assert_eq!(file.consume_queue_commit_offset(), 3);
        }
        store.cleanup_expired(100).await?;
        assert_eq!(provider.attempts.load(Ordering::SeqCst), 4);
        assert_eq!(store.cleanup_metrics().consecutive_failures, 0);
        // The total survives the recovery, the consecutive count does not.
        let event = rocketmq_observability::metrics::tiered_store::TieredStoreEvent::CleanupFailure;
        assert_eq!(store.metrics.event_total(event), 3);
        assert_eq!(store.cleanup_metrics().last_error, Some("storage.unavailable"));
        assert!(metadata.list_all_file_segments().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_does_not_let_a_concurrent_commit_republish_deleted_segments() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = cleanup_config(&root);
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let gate = Arc::new((Notify::new(), Notify::new()));
        let provider = DeleteFaults {
            gate: Some(gate.clone()),
            ..DeleteFaults::default()
        };
        let store = TieredFlatFileStore::new(config.clone(), metadata.clone(), provider);
        let file = store.get_or_create("Fault".into(), 0)?;
        append(&file, 0, 10).await?;
        append(&file, 1, 100).await?;
        let overlap = async {
            gate.0.notified().await;
            // A blocked provider delete must never park the single dispatch
            // worker. A clean commit has no work and an append is retryable.
            tokio::select! {
                biased;
                result = file.commit() => result?,
                _ = std::future::ready(()) => panic!("commit waited for a provider delete"),
            }
            tokio::select! {
                biased;
                result = file.append_commit_log(Bytes::from_static(b"next"), 100) => {
                    assert_eq!(result.unwrap_err().descriptor().code().as_str(), "storage.unavailable");
                }
                _ = std::future::ready(()) => panic!("append waited for a provider delete"),
            }
            gate.1.notify_one();
            Ok::<(), StoreError>(())
        };
        tokio::time::timeout(Duration::from_secs(10), async {
            tokio::try_join!(store.cleanup_expired(100), overlap)
        })
        .await
        .unwrap()?;
        let disk = JsonMetadataStore::new(config);
        disk.load().await?;
        let live = metadata.list_all_file_segments().await?;
        assert_eq!(live, disk.list_all_file_segments().await?);
        assert_eq!(live.len(), 2);
        assert!(live.iter().all(|s| s.base_offset > 0));
        assert_eq!(
            file.read_message_by_queue_offset(1).await?,
            Some(Bytes::from_static(&[1; 4]))
        );
        assert_eq!(append(&file, 2, 100).await?, 8);
        assert_eq!(
            file.read_message_by_queue_offset(2).await?,
            Some(Bytes::from_static(&[2; 4]))
        );
        Ok(())
    }

    #[tokio::test]
    async fn cleanup_preserves_both_ends_and_never_reuses_old_index_positions() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = cleanup_config(&root);
        let provider = MemoryProvider::default();
        let mut old_offsets = Vec::new();
        for offset in 0..3 {
            let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
            metadata.load().await?;
            let store = TieredFlatFileStore::new(config.clone(), metadata.clone(), provider.clone());
            store.load().await?;
            let file = store.get_or_create("Idle".into(), 0)?;
            assert_eq!(file.consume_queue_min_offset(), offset);
            assert_eq!(file.consume_queue_commit_offset(), offset);
            assert_eq!(file.commit_log_append_offset(), offset as u64 * 4);
            let start = append(&file, offset, 10).await?;
            assert_eq!(start, offset as u64 * 4);
            for old in &old_offsets {
                assert!(file.read_commit_log(*old, 4).await?.is_none());
            }
            old_offsets.push(start);
            store.cleanup_expired(20).await?;
            assert_eq!(
                file.read_message_by_queue_offset(offset).await?,
                Some(Bytes::from(vec![offset as u8; 4]))
            );
            store.cleanup_expired(21).await?;
            assert!(metadata.list_all_file_segments().await?.is_empty());
            assert_eq!(file.consume_queue_min_offset(), offset + 1);
            assert_eq!(file.consume_queue_commit_offset(), offset + 1);
            assert_eq!(file.commit_log_append_offset(), start + 4);
            assert!(file.read_message_by_queue_offset(offset).await?.is_none());
        }
        Ok(())
    }

    #[test]
    fn cleanup_worker_result_preserves_original_error_kind() {
        let original = crate::error::request_invalid(StoreOperation::AppendDerived);
        let error = cleanup_worker_result(Some(original)).expect_err("cleanup worker error should be propagated");

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_REQUEST_INVALID);
        assert_eq!(error.operation(), StoreOperation::AppendDerived);
    }

    #[test]
    fn cleanup_startup_failed_uses_service_error_kind() {
        let error = cleanup_startup_failed(
            "schedule test",
            rocketmq_runtime::RuntimeError::internal_failure(rocketmq_runtime::RuntimeOperation::external(
                "cleanup-task-group",
            )),
        );

        assert_eq!(error.descriptor(), &rocketmq_error::STORAGE_INTERNAL_FAILURE);
        assert!(std::error::Error::source(&error)
            .and_then(|source| source.downcast_ref::<rocketmq_runtime::RuntimeError>())
            .is_some());
    }

    #[tokio::test]
    async fn cleanup_service_runs_periodically_and_stops_on_shutdown() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            commit_log_segment_size: 8,
            consume_queue_segment_size: CONSUME_QUEUE_UNIT_SIZE as u64,
            file_reserved_time: Duration::from_millis(1),
            delete_file_interval: Duration::from_millis(10),
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            metadata_store,
            provider.clone(),
        ));
        let flat_file = flat_file_store.get_or_create("CleanupTopic".to_owned(), 0)?;

        for (queue_offset, body, timestamp) in [
            (0, Bytes::from_static(b"old-a"), 10),
            (1, Bytes::from_static(b"old-b"), 11),
            (2, Bytes::from_static(b"new-c"), current_time_millis()),
        ] {
            let commit_log_offset = flat_file.append_commit_log(body.clone(), timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 0,
                    },
                    timestamp,
                )
                .await?;
        }
        flat_file.commit().await?;

        let first_commit_log_path = "CleanupTopic/0/commitlog/00000000000000000000".to_owned();
        assert_eq!(
            provider
                .segment_size(StoreOperation::Read, first_commit_log_path.clone())
                .await?,
            5
        );

        let shutdown = CancellationToken::new();
        let service = CleanupService::new(config, flat_file_store, shutdown.clone());
        let context = rocketmq_runtime::RuntimeContext::from_current("rocketmq-tieredstore.cleanup-test");
        let task_group = context.service_context("cleanup-worker").task_group().clone();
        let task_error = Arc::new(tokio::sync::Mutex::new(None));
        let task_error_clone = task_error.clone();
        let service_parent = task_group.clone();
        task_group
            .spawn_service("cleanup-service-test", async move {
                if let Err(error) = service.run(service_parent).await {
                    *task_error_clone.lock().await = Some(error);
                }
            })
            .map_err(|error| cleanup_startup_failed("spawn cleanup service test", error))?;

        for _ in 0..50 {
            if provider
                .segment_size(StoreOperation::Read, first_commit_log_path.clone())
                .await?
                == 0
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }

        shutdown.cancel();
        let report = task_group.shutdown(Duration::from_secs(2)).await;
        crate::runtime::shutdown_report_result("cleanup service test", report)?;
        if let Some(error) = task_error.lock().await.take() {
            return Err(error);
        }

        assert_eq!(
            provider
                .segment_size(StoreOperation::Read, first_commit_log_path)
                .await?,
            0
        );
        Ok(())
    }
}
