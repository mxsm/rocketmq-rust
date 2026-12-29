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

use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::OnceLock;
use std::time::Duration;

use dashmap::DashMap;
use parking_lot::Mutex;
use rocketmq_runtime::TaskGroup;
use rocketmq_runtime::TaskKind;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::file::TieredFlatFileStore;
use crate::provider::TieredStoreProvider;
use crate::runtime::TaskOperationOwner;

#[derive(Default)]
struct Deletion {
    end: i64,
    pending: Option<CancellationToken>,
}

/// Both the source reader and the queued writer must reject the old generation.
#[derive(Default)]
pub struct TopicDeletions {
    topics: DashMap<String, Deletion>,
    queue: Mutex<VecDeque<String>>,
    wake: Notify,
    source_end: OnceLock<Box<dyn Fn() -> i64 + Send + Sync>>,
}

impl TopicDeletions {
    /// Bind the CommitLog's exclusive maximum before starting the reader.
    pub fn bind_source(&self, end: impl Fn() -> i64 + Send + Sync + 'static) {
        self.source_end.get_or_init(|| Box::new(end));
    }

    pub(crate) fn local_end(&self) -> i64 {
        self.source_end.get().map_or(0, |end| end()).max(0)
    }

    pub fn skips(&self, topic: &str, offset: i64) -> bool {
        offset < self.end(topic)
    }

    /// Records below this CommitLog offset belong to a deleted generation of the topic.
    pub(crate) fn end(&self, topic: &str) -> i64 {
        self.topics.get(topic).map_or(i64::MIN, |state| state.end)
    }

    pub(crate) fn pending(&self, topic: &str) -> bool {
        self.topics.get(topic).is_some_and(|state| state.pending.is_some())
    }

    pub(crate) fn request(&self, topic: &str) {
        // A topic must name one directory. Never admit the provider root.
        if topic.trim().is_empty() || matches!(topic, "." | "..") || topic.contains(['/', '\\', '\0', ':']) {
            return;
        }
        let end = self.local_end();
        let mut state = self.topics.entry(topic.to_owned()).or_default();
        state.end = state.end.max(end);
        if state.pending.is_none() {
            state.pending = Some(CancellationToken::new());
            self.queue.lock().push_back(topic.to_owned());
            self.wake.notify_one();
        }
    }

    async fn next(&self) -> String {
        loop {
            if let Some(topic) = self.queue.lock().pop_front() {
                return topic;
            }
            self.wake.notified().await;
        }
    }
}

pub(super) struct TopicDeletionService {
    pub(super) owner: TaskOperationOwner,
}

impl TopicDeletionService {
    pub(super) fn start<P: TieredStoreProvider>(
        group: TaskGroup,
        files: Arc<TieredFlatFileStore<P>>,
        shutdown: CancellationToken,
    ) -> Result<Self, StoreError> {
        let owner = TaskOperationOwner::new(group, TaskKind::Service);
        owner
            .task_group()
            .spawn_operation(owner.operation(), "tiered-topic-deletion", async move {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {}
                    _ = Self::run(files) => {}
                }
            })
            .map_err(|source| crate::error::runtime_error(StoreOperation::Start, source))?;
        Ok(Self { owner })
    }

    async fn run<P: TieredStoreProvider>(files: Arc<TieredFlatFileStore<P>>) {
        let deletions = &files.deletions;
        loop {
            let topic = deletions.next().await;
            files.wait_for_master().await;
            match files.delete_topic(&topic).await {
                Ok(()) => {
                    // The whole interval was closed to writers, so one purge
                    // also covers duplicate requests received during the I/O.
                    if let Some(done) = deletions
                        .topics
                        .get_mut(&topic)
                        .and_then(|mut state| state.pending.take())
                    {
                        done.cancel();
                    }
                }
                Err(error) => {
                    tracing::warn!(code = ?error.descriptor().code(), "tiered topic deletion will be retried");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    deletions.queue.lock().push_back(topic);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;
    use rocketmq_runtime::RuntimeContext;

    use super::*;
    use crate::metadata::JsonMetadataStore;
    use crate::provider::MemoryProvider;
    use crate::service::TieredServiceSet;
    use crate::TieredLifecycle;
    use crate::TieredMessageFetcher;
    use crate::TieredStore;
    use crate::TieredStoreConfig;

    fn config(root: &tempfile::TempDir) -> TieredStoreConfig {
        TieredStoreConfig {
            storage_provider_id: "memory".into(),
            store_path_root_dir: root.path().into(),
            group_commit_count: 1,
            delete_file_enable: false,
            ..TieredStoreConfig::default()
        }
    }

    async fn until(condition: impl Fn() -> bool) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
    }

    use crate::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueRange, LocalQueueSource};
    use std::sync::atomic::{AtomicI64, Ordering};

    struct Source(AtomicI64);
    impl LocalQueueSource for Source {
        fn queue_range(&self, _: &str, _: i32) -> Option<LocalQueueRange> {
            Some(LocalQueueRange {
                min_offset: 0,
                max_offset: 1,
            })
        }
        fn offset_by_time(&self, _: &str, _: i32, _: i64) -> i64 {
            0
        }
        fn read_units(&self, topic: &str, _: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
            let offset = if topic == "B" {
                4
            } else {
                self.0.load(Ordering::Acquire)
            };
            Ok((from..1)
                .take(count)
                .map(|queue_offset| LocalCqUnit {
                    queue_offset,
                    commit_log_offset: offset,
                    size: 4,
                    tags_code: 0,
                })
                .collect())
        }
        fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
            Ok(Some(LocalMessage {
                unit: *unit,
                store_timestamp: 100,
                keys: None,
                uniq_key: None,
                bytes: Bytes::from_static(match unit.commit_log_offset {
                    0 => b"past",
                    4 => b"live",
                    _ => b"next",
                }),
            }))
        }
    }

    #[tokio::test]
    async fn queued_old_generation_cannot_recreate_purged_files() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let context = RuntimeContext::from_current("tiered-queued-delete");
        let source = Arc::new(Source(AtomicI64::new(0)));
        let store = TieredStore::new(config(&root), context.root_group().clone())?
            .unwrap()
            .with_local_source(Some(source.clone()))?;
        store.load().await?;
        store.topic_deletions().bind_source(|| 4);
        let marks = store.pull_dispatcher().unwrap().watermarks();
        marks.notify("A", 0, 1);
        store.request_topic_deletion("A");
        store.request_topic_deletion("A");
        marks.notify("B", 0, 1);
        store.start().await?;
        until(|| store.consume_queue_min_offset("B", 0) == Some(0) && !store.topic_deletions().pending("A")).await;
        assert_eq!(marks.summary().blocked, 0);
        assert_eq!(store.consume_queue_min_offset("A", 0), None);
        assert!(!store.topic_names().contains("A"));
        assert!(store.topic_deletions().skips("A", 3));
        assert!(!store.topic_deletions().skips("A", 4));
        source.0.store(8, Ordering::Release);
        marks.notify("A", 0, 1);
        until(|| store.consume_queue_min_offset("A", 0) == Some(0)).await;
        let fetched = store.fetcher().get_message("A".into(), 0, 0, 2).await?;
        assert_eq!(fetched.messages.len(), 1);
        assert_eq!(&fetched.messages[0].bytes[..], b"next");
        store.shutdown().await
    }

    #[tokio::test]
    async fn recreation_at_the_watermark_can_be_queued_before_the_purge_runs() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let context = RuntimeContext::from_current("tiered-fast-recreation");
        let store = TieredStore::new(config(&root), context.root_group().clone())?
            .unwrap()
            .with_local_source(Some(Arc::new(Source(AtomicI64::new(20)))))?;
        store.load().await?;
        store.topic_deletions().bind_source(|| 20);
        store.request_topic_deletion("A");
        store.pull_dispatcher().unwrap().watermarks().notify("A", 0, 1);
        store.start().await?;
        until(|| store.consume_queue_min_offset("A", 0) == Some(0)).await;
        assert_eq!(store.consume_queue_min_offset("A", 0), Some(0));
        store.shutdown().await
    }

    #[tokio::test]
    async fn shutdown_cancels_and_joins_a_deletion_waiting_for_an_active_writer() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let context = RuntimeContext::from_current("tiered-cancel-delete");
        let config = Arc::new(config(&root));
        let files = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            Arc::new(JsonMetadataStore::new(config.clone())),
            MemoryProvider::default(),
        ));
        let file = files.get_or_create("A".into(), 0)?;
        let active = file.active().unwrap();
        let services = TieredServiceSet::new(context.root_group().clone());
        let shutdown = CancellationToken::new();
        services
            .start_cleanup(config, files.clone(), shutdown.child_token())
            .await?;
        files.deletions.request("A");
        until(|| files.flat_file_count() == 0).await;
        assert!(files.deletions.pending("A"));
        assert!(services.task_count().await > 0);
        shutdown.cancel();
        services.shutdown().await?;
        assert_eq!(services.task_count().await, 0);
        drop(active);
        let report = context.root_group().shutdown(Duration::from_secs(1)).await;
        assert!(report.is_healthy(), "{}", report.to_json());
        Ok(())
    }
}
