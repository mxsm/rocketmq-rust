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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use rocketmq_runtime::RuntimeContext;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use rocketmq_tieredstore::FileSegmentType;
use rocketmq_tieredstore::PosixProvider;
use rocketmq_tieredstore::TieredFileSegment;
use rocketmq_tieredstore::TieredLifecycle;
use rocketmq_tieredstore::TieredMessageFetcher;
use rocketmq_tieredstore::TieredStore;
use rocketmq_tieredstore::TieredStoreConfig;
use rocketmq_tieredstore::TieredStoreProvider;

#[path = "support/local_source.rs"]
mod local_source;
use local_source::{until, Records};
use rocketmq_tieredstore::dispatcher::pull::QueueState;

#[derive(Clone, Default)]
struct FailureControl {
    fail_writes: Arc<AtomicUsize>,
    partial_writes: Arc<AtomicUsize>,
}

impl FailureControl {
    fn fail_next(&self, count: usize) {
        self.fail_writes.store(count, Ordering::Release);
    }

    fn partial_next(&self, count: usize) {
        self.partial_writes.store(count, Ordering::Release);
    }

    fn clear(&self) {
        self.fail_writes.store(0, Ordering::Release);
        self.partial_writes.store(0, Ordering::Release);
    }

    fn take(counter: &AtomicUsize) -> bool {
        counter
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                (current > 0).then(|| current - 1)
            })
            .is_ok()
    }
}

#[derive(Clone)]
struct ControlledPosixProvider {
    inner: PosixProvider,
    control: FailureControl,
}

impl ControlledPosixProvider {
    fn new(root: std::path::PathBuf, control: FailureControl) -> Self {
        Self {
            inner: PosixProvider::new(root),
            control,
        }
    }
}

impl TieredStoreProvider for ControlledPosixProvider {
    async fn create_segment(
        &self,
        _operation: StoreOperation,
        path: String,
        segment_type: FileSegmentType,
        base_offset: u64,
        max_size: u64,
    ) -> Result<TieredFileSegment<Self>, StoreError> {
        let metadata = rocketmq_tieredstore::FileSegmentMetadata::new(path.clone(), segment_type, base_offset);
        Ok(TieredFileSegment::new(
            path,
            segment_type,
            base_offset,
            max_size,
            metadata,
            self.clone(),
        ))
    }

    async fn segment_size(&self, operation: StoreOperation, path: String) -> Result<u64, StoreError> {
        self.inner.segment_size(operation, path).await
    }

    async fn read(
        &self,
        operation: StoreOperation,
        path: String,
        position: u64,
        length: usize,
    ) -> Result<Bytes, StoreError> {
        self.inner.read(operation, path, position, length).await
    }

    async fn write(
        &self,
        operation: StoreOperation,
        path: String,
        position: u64,
        data: Bytes,
    ) -> Result<usize, StoreError> {
        if path.starts_with("RetryTopic/0/") && FailureControl::take(&self.control.fail_writes) {
            return Err(StoreError::new(&rocketmq_error::STORAGE_OPERATION_TIMED_OUT, operation)
                .in_component(rocketmq_store_api::StoreComponent::TieredStore)
                .with_source(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "injected provider timeout",
                )));
        }
        if FailureControl::take(&self.control.partial_writes) {
            let partial = (data.len() / 2).max(1).min(data.len());
            return self.inner.write(operation, path, position, data.slice(..partial)).await;
        }
        self.inner.write(operation, path, position, data).await
    }

    async fn delete(&self, operation: StoreOperation, path: String) -> Result<(), StoreError> {
        self.inner.delete(operation, path).await
    }

    async fn sync(&self, operation: StoreOperation, path: String) -> Result<(), StoreError> {
        self.inner.sync(operation, path).await
    }

    async fn rename(&self, operation: StoreOperation, source: String, destination: String) -> Result<(), StoreError> {
        self.inner.rename(operation, source, destination).await
    }

    async fn list(&self, operation: StoreOperation, prefix: String) -> Result<Vec<String>, StoreError> {
        self.inner.list(operation, prefix).await
    }

    async fn delete_prefix(&self, operation: StoreOperation, prefix: String) -> Result<(), StoreError> {
        self.inner.delete_prefix(operation, prefix).await
    }

    async fn atomic_write(&self, operation: StoreOperation, path: String, data: Bytes) -> Result<(), StoreError> {
        self.inner.atomic_write(operation, path, data).await
    }
}

fn config(root: &tempfile::TempDir) -> TieredStoreConfig {
    TieredStoreConfig {
        store_path_root_dir: root.path().to_path_buf(),
        group_commit_count: 1,
        message_index_enable: false,
        delete_file_enable: false,
        retry_backoff_initial: Duration::from_millis(20),
        retry_backoff_max: Duration::from_millis(50),
        shutdown_drain_timeout: Duration::from_millis(100),
        ..Default::default()
    }
}

async fn open(
    root: &tempfile::TempDir,
    control: FailureControl,
    context: &RuntimeContext,
) -> Result<TieredStore<ControlledPosixProvider>, StoreError> {
    let store = TieredStore::with_provider(
        config(root),
        ControlledPosixProvider::new(root.path().to_owned(), control),
        context.root_group().clone(),
    )?
    .unwrap()
    .with_local_source(Some(Arc::new(Records(vec![
        Bytes::from_static(b"retry"),
        Bytes::from_static(b"next"),
    ]))))?;
    store.load().await?;
    store.start().await?;
    Ok(store)
}

#[tokio::test]
async fn timeout_isolates_the_queue_and_replays_from_local_storage_after_restart() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let context = RuntimeContext::from_current("pull-retry");
    let control = FailureControl::default();
    control.fail_next(usize::MAX);
    let store = open(&root, control.clone(), &context).await?;
    let pull = store.pull_dispatcher().unwrap();
    let marks = pull.watermarks();
    marks.notify("RetryTopic", 0, 2);
    until(|| matches!(marks.state("RetryTopic", 0), Some(QueueState::Backoff { .. }))).await;
    marks.notify("RetryTopic", 1, 2);
    until(|| store.metrics().messages_dispatch_total() == 2).await;
    assert_eq!(store.consume_queue_min_offset("RetryTopic", 0), None);
    assert_eq!(store.consume_queue_min_offset("RetryTopic", 1), Some(0));
    assert_eq!(pull.buffered_bytes(), 5);
    store.shutdown().await?;
    drop(store);
    assert!(!root.path().join("config/tieredDispatchProgress.bin").exists());
    control.clear();
    let store = open(&root, control, &context).await?;
    let pull = store.pull_dispatcher().unwrap();
    let recovered = pull.checkpointed_queues().await?;
    assert_eq!(recovered.len(), 2);
    for queue in recovered {
        assert_eq!(queue.max_offset, if queue.queue_id == 0 { 0 } else { 2 });
        pull.watermarks().notify(&queue.topic, queue.queue_id, 2);
    }
    until(|| store.metrics().messages_dispatch_total() == 2).await;
    for id in [0, 1] {
        let records = store.fetcher().get_message("RetryTopic".into(), id, 0, 3).await?;
        assert_eq!(records.max_offset, 2);
        assert_eq!(records.messages.len(), 2);
        assert_eq!(records.messages[0].bytes, Bytes::from_static(b"retry"));
        assert_eq!(records.messages[1].bytes, Bytes::from_static(b"next"));
    }
    store.shutdown().await
}

#[tokio::test]
async fn partial_provider_object_is_completed_without_exposing_a_truncated_record() -> Result<(), StoreError> {
    let root = tempfile::tempdir().unwrap();
    let context = RuntimeContext::from_current("pull-partial");
    let control = FailureControl::default();
    control.partial_next(1);
    let store = open(&root, control.clone(), &context).await?;
    let pull = store.pull_dispatcher().unwrap();
    let marks = pull.watermarks();
    marks.notify("RetryTopic", 0, 1);
    until(|| matches!(marks.state("RetryTopic", 0), Some(QueueState::Backoff { .. }))).await;
    assert_eq!(control.partial_writes.load(Ordering::Acquire), 0);
    assert!(store
        .fetcher()
        .get_message("RetryTopic".into(), 0, 0, 2)
        .await?
        .messages
        .is_empty());
    until(|| store.metrics().messages_dispatch_total() == 1).await;
    assert_eq!(pull.buffered_bytes(), 0);
    let records = store.fetcher().get_message("RetryTopic".into(), 0, 0, 2).await?;
    assert_eq!(records.messages.len(), 1);
    assert_eq!(records.messages[0].bytes, Bytes::from_static(b"retry"));
    store.shutdown().await
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn legacy_progress_is_retired_only_after_recovery_and_duplicate_notifications_are_idempotent(
) -> Result<(), StoreError> {
    use rocketmq_tieredstore::file::ConsumeQueueUnit;
    use rocketmq_tieredstore::{JsonMetadataStore, TieredFlatFileStore};
    let root = tempfile::tempdir().unwrap();
    let context = RuntimeContext::from_current("pull-upgrade");
    let config = Arc::new(config(&root));
    // The pre-upgrade writer committed CL, then a single CQ unit, then metadata.
    let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
    let files = TieredFlatFileStore::new(
        config.clone(),
        metadata.clone(),
        PosixProvider::new(root.path().to_owned()),
    );
    let file = files.get_or_create("RetryTopic".into(), 0)?;
    file.append_commit_log(Bytes::from_static(b"retry"), 1_700_000).await?;
    file.append_consume_queue(
        0,
        ConsumeQueueUnit {
            commit_log_offset: 0,
            size: 5,
            tags_code: 0,
        },
        1_700_000,
    )
    .await?;
    file.commit().await?;
    metadata.flush().await?;
    files.shutdown().await?;
    drop(files);
    let legacy = root.path().join("config/tieredDispatchProgress.bin");
    let snapshot = root.path().join("config/tieredStoreMetadata.json");
    let good = std::fs::read(&snapshot).unwrap();
    std::fs::write(&legacy, b"corrupt legacy cursor").unwrap();
    std::fs::write(&snapshot, b"{").unwrap();
    assert!(open(&root, FailureControl::default(), &context).await.is_err());
    assert!(legacy.exists());
    std::fs::write(&snapshot, good).unwrap();
    let store = open(&root, FailureControl::default(), &context).await?;
    assert!(!legacy.exists());
    let pull = store.pull_dispatcher().unwrap();
    assert_eq!(pull.checkpointed_queues().await?[0].max_offset, 1);
    pull.watermarks().notify("RetryTopic", 0, 2);
    until(|| store.metrics().messages_dispatch_total() == 1).await;
    pull.watermarks().notify("RetryTopic", 0, 2);
    store.shutdown().await?;
    drop(store);
    let store = open(&root, FailureControl::default(), &context).await?;
    let result = store.fetcher().get_message("RetryTopic".into(), 0, 0, 3).await?;
    assert_eq!(result.max_offset, 2);
    assert_eq!(result.messages.len(), 2);
    assert_eq!(result.messages[0].bytes, Bytes::from_static(b"retry"));
    assert_eq!(result.messages[1].bytes, Bytes::from_static(b"next"));
    assert!(!legacy.exists());
    store.shutdown().await
}
