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
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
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
    pub(crate) stopped: CancellationToken,
    source_end: OnceLock<Box<dyn Fn() -> i64 + Send + Sync>>,
    observed_end: AtomicI64,
}

impl TopicDeletions {
    /// Bind the CommitLog's exclusive maximum before starting the reader.
    pub fn bind_source(&self, end: impl Fn() -> i64 + Send + Sync + 'static) {
        self.source_end.get_or_init(|| Box::new(end));
    }

    pub(crate) fn observe(&self, end: i64) {
        if self.source_end.get().is_none() {
            self.observed_end.fetch_max(end, Ordering::Relaxed);
        }
    }

    pub fn skips(&self, topic: &str, offset: i64) -> bool {
        self.topics.get(topic).is_some_and(|state| offset < state.end)
    }

    pub(crate) fn pending(&self, topic: &str) -> bool {
        self.topics.get(topic).is_some_and(|state| state.pending.is_some())
    }

    pub(crate) fn completion(&self, topic: &str) -> Option<CancellationToken> {
        self.topics.get(topic).and_then(|state| state.pending.clone())
    }

    pub(crate) fn request(&self, topic: &str) {
        // A topic must name one directory. Never admit the provider root.
        if topic.trim().is_empty() || matches!(topic, "." | "..") || topic.contains(['/', '\\', '\0', ':']) {
            return;
        }
        let end = self
            .source_end
            .get()
            .map_or_else(|| self.observed_end.load(Ordering::Relaxed), |end| end());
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
        let stopped = files.deletions.stopped.clone().drop_guard();
        owner
            .task_group()
            .spawn_operation(owner.operation(), "tiered-topic-deletion", async move {
                let _stopped = stopped;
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
    use rocketmq_store_api::DerivedRecordId;

    use super::*;
    use crate::metadata::JsonMetadataStore;
    use crate::provider::MemoryProvider;
    use crate::service::TieredServiceSet;
    use crate::TieredDispatchReadiness;
    use crate::TieredDispatchRequest;
    use crate::TieredLifecycle;
    use crate::TieredMessageFetcher;
    use crate::TieredStore;
    use crate::TieredStoreConfig;

    fn config(root: &tempfile::TempDir) -> TieredStoreConfig {
        TieredStoreConfig {
            storage_provider_id: "memory".into(),
            store_path_root_dir: root.path().into(),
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

    #[tokio::test]
    async fn queued_old_generation_only_advances_progress() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let context = RuntimeContext::from_current("tiered-queued-delete");
        let store = TieredStore::new(config(&root), context.root_group().clone())?.unwrap();
        store.load().await?;
        let dispatcher = store.dispatcher();
        let enqueue = |topic: &str, offset: u64, body: &'static [u8]| {
            dispatcher.try_dispatch_derived(
                DerivedRecordId::try_new(store.config().source_epoch, offset, 4).unwrap(),
                TieredDispatchRequest {
                    topic: topic.into(),
                    queue_id: 0,
                    queue_offset: 0,
                    commit_log_offset: offset as i64,
                    message_size: 4,
                    tags_code: 0,
                    store_timestamp: 100,
                    keys: None,
                    uniq_key: None,
                    offset_id: None,
                    sys_flag: 0,
                    body: Some(Bytes::from_static(body)),
                },
            )
        };
        // Queue before starting the worker so deletion deterministically wins.
        enqueue("A", 0, b"past")?;
        store.request_topic_deletion("A");
        store.request_topic_deletion("A");
        enqueue("B", 4, b"live")?;
        store.start().await?;
        let caught_up = |end| dispatcher.health().cursor().is_some_and(|c| c.next_offset() == end);
        until(|| caught_up(8) && !store.topic_deletions().pending("A")).await;
        assert_eq!(dispatcher.health().readiness(), TieredDispatchReadiness::Healthy);
        assert_eq!(store.consume_queue_min_offset("A", 0), None);
        assert_eq!(store.consume_queue_min_offset("B", 0), Some(0));
        assert!(!store.topic_names().contains("A"));
        assert!(store.topic_deletions().skips("A", 3));
        assert!(!store.topic_deletions().skips("A", 4));
        enqueue("A", 8, b"next")?;
        until(|| caught_up(12)).await;
        let fetched = store.fetcher().get_message("A".into(), 0, 0, 2).await?;
        assert_eq!(fetched.messages.len(), 1);
        assert_eq!(&fetched.messages[0].bytes[..], b"next");
        store.shutdown().await
    }

    #[tokio::test]
    async fn recreation_at_the_watermark_can_be_queued_before_the_purge_runs() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let context = RuntimeContext::from_current("tiered-fast-recreation");
        let store = TieredStore::new(config(&root), context.root_group().clone())?.unwrap();
        store.load().await?;
        let dispatcher = store.dispatcher();
        store.topic_deletions().bind_source(|| 20);
        store.request_topic_deletion("A");
        dispatcher.try_dispatch(TieredDispatchRequest {
            topic: "A".into(),
            queue_id: 0,
            queue_offset: 0,
            commit_log_offset: 20,
            message_size: 4,
            tags_code: 0,
            store_timestamp: 20,
            keys: None,
            uniq_key: None,
            offset_id: None,
            sys_flag: 0,
            body: Some(Bytes::from_static(b"next")),
        })?;
        store.start().await?;
        until(|| store.consume_queue_min_offset("A", 0).is_some() || !dispatcher.health().is_ready()).await;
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
