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

//! Benchmark probes for the Store append, reput and read paths.
//!
//! Each probe reaches the same component a running store uses, so a benchmark measures the
//! production code of that step and nothing else.

use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_single::tags_string2tags_code;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::Properties;

use dashmap::DashMap;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_store_local::commit_log::append::micro_batch::MicroBatchPolicy;

use super::LocalFileMessageStore;
use crate::append::AppendMessage;
use crate::base::commit_log_dispatcher::CommitLogDispatcher;
use crate::base::dispatch_request::DispatchRequest;
use crate::base::message_store_engine::MessageStoreEngine;
use crate::base::store_stats_service::StoreStatsService;
use crate::config::message_store_config::MessageStoreConfig;
use crate::config::store_runtime_config::StoreRuntimeConfig;
use crate::index::index_dispatch::CommitLogDispatcherBuildIndex;
use crate::log_file::commit_log::record_put_message_stats;
use crate::queue::build_consume_queue::CommitLogDispatcherBuildConsumeQueue;
use crate::queue::local_file_consume_queue_store::ConsumeQueueStore;
use crate::queue::QueueOffsetHandle;

/// A local file store in its own temporary directory, initialized but not started, so no
/// background service competes with the measured step.
#[doc(hidden)]
pub struct BenchLocalStore {
    store: LocalFileMessageStore,
    _root: tempfile::TempDir,
}

impl BenchLocalStore {
    /// Creates and initializes the store with `commit_log_file_size`-byte CommitLog files. One read
    /// may return up to 1,024 messages or 4 MiB; other settings are the defaults.
    ///
    /// # Panics
    ///
    /// Panics if the temporary directory or the store cannot be created.
    pub async fn new(service_context: ChildServiceContext, commit_log_file_size: usize) -> Self {
        let root = tempfile::tempdir().expect("benchmark store root should be created");
        let mut config = MessageStoreConfig {
            store_path_root_dir: CheetahString::from_string(root.path().to_string_lossy().into_owned()),
            ha_listen_port: 0,
            max_transfer_count_on_message_in_memory: 1024,
            max_transfer_bytes_on_message_in_memory: 4 * 1024 * 1024,
            max_transfer_count_on_message_in_disk: 1024,
            max_transfer_bytes_on_message_in_disk: 4 * 1024 * 1024,
            ..MessageStoreConfig::default()
        };
        config.mapped_file_size_commit_log = commit_log_file_size;
        let mut store = LocalFileMessageStore::new(
            Arc::new(config),
            MicroBatchPolicy::disabled(1).expect("valid benchmark policy"),
            Arc::new(StoreRuntimeConfig::default()),
            Arc::new(DashMap::<CheetahString, Arc<TopicConfig>>::new()),
            None,
            false,
            service_context,
        )
        .expect("benchmark store should be created")
        .expect("benchmark Timer Store configuration is valid");
        store
            .wire_owned_root_dependencies()
            .expect("benchmark store should wire its dependencies");
        MessageStoreEngine::init(&mut store)
            .await
            .expect("benchmark store should initialize");
        Self { store, _root: root }
    }

    /// The store.
    pub fn store(&self) -> &LocalFileMessageStore {
        &self.store
    }

    /// The store, mutably, for Reput.
    pub fn store_mut(&mut self) -> &mut LocalFileMessageStore {
        &mut self.store
    }

    /// Appends `message` to the CommitLog, as a send does before Reput dispatches it.
    ///
    /// # Errors
    ///
    /// Returns the put status when the append fails.
    pub async fn append(&self, message: AppendMessage) -> Result<(), String> {
        let result = self.store.get_commit_log().put_message(message).await;
        if result.is_ok() {
            Ok(())
        } else {
            Err(format!("{:?}", result.put_message_status()))
        }
    }
}

/// Resolves queue offset slots as the CommitLog append sequencer does for each message before it
/// takes the writer lock.
#[doc(hidden)]
pub struct QueueOffsetResolver {
    consume_queues: ConsumeQueueStore,
}

impl QueueOffsetResolver {
    /// Uses the consume queues of `store`.
    pub fn new(store: &LocalFileMessageStore) -> Self {
        Self {
            consume_queues: store.consume_queue_store.clone(),
        }
    }

    /// Resolves the slot of `topic`/`queue_id`, creating the consume queue on first use, and drops
    /// it as the sequencer does after the append.
    pub fn resolve(&self, topic: &CheetahString, queue_id: i32) {
        drop(std::hint::black_box(
            self.consume_queues.resolve_queue_offset(topic, queue_id),
        ));
    }
}

/// Records per-topic put statistics as the append sequencer does after each append.
#[doc(hidden)]
pub struct PutTopicStatsRecorder {
    stats: Arc<StoreStatsService>,
    queues: Vec<(CheetahString, QueueOffsetHandle)>,
}

impl PutTopicStatsRecorder {
    /// Uses the statistics service of `store`, with queue 0 of each topic resolved as an append
    /// resolves it before it records.
    pub fn new(store: &LocalFileMessageStore, topics: &[CheetahString]) -> Self {
        Self {
            stats: Arc::clone(&store.store_stats_service),
            queues: topics
                .iter()
                .map(|topic| {
                    let handle = store.consume_queue_store.resolve_queue_offset(topic, 0);
                    (topic.clone(), handle)
                })
                .collect(),
        }
    }

    /// Counts one append of `msg_num` messages and `wrote_bytes` bytes to the topic at `index`.
    pub fn record(&self, index: usize, msg_num: i32, wrote_bytes: i32) {
        let (topic, handle) = &self.queues[index];
        record_put_message_stats(&self.stats, topic, Some(handle), msg_num, wrote_bytes);
    }

    /// Total messages counted over all topics.
    pub fn put_message_times_total(&self) -> u64 {
        self.stats.get_put_message_times_total()
    }
}

/// The consume queue dispatcher Reput runs, writing into the consume queues of `store`.
#[doc(hidden)]
pub fn consume_queue_dispatcher(store: &LocalFileMessageStore) -> Arc<dyn CommitLogDispatcher> {
    Arc::new(CommitLogDispatcherBuildConsumeQueue::new(
        store.consume_queue_store.clone(),
    ))
}

/// The index dispatcher Reput runs, writing into the index files of `store`.
#[doc(hidden)]
pub fn index_dispatcher(store: &LocalFileMessageStore) -> Arc<dyn CommitLogDispatcher> {
    Arc::new(CommitLogDispatcherBuildIndex::new_with_runtime(
        store.index_service.clone(),
        store.message_index_runtime.clone(),
    ))
}

/// Produces Reput dispatch requests for one topic over `queue_count` queues, continuing CommitLog
/// and queue offsets across batches as Reput would.
#[doc(hidden)]
pub struct DispatchRequestSource {
    topic: CheetahString,
    queue_offsets: Vec<i64>,
    next_queue: usize,
    commit_log_offset: i64,
    message_size: i32,
    tags: CheetahString,
    tags_code: i64,
    sequence: u64,
}

impl DispatchRequestSource {
    /// Messages of `message_size` CommitLog bytes, tagged `TagA`, spread round-robin over
    /// `queue_count` queues of `topic`.
    ///
    /// # Panics
    ///
    /// Panics if `queue_count` is zero.
    pub fn new(topic: &str, queue_count: usize, message_size: i32) -> Self {
        assert!(queue_count > 0, "a dispatch source needs at least one queue");
        let tags = CheetahString::from_static_str("TagA");
        let tags_code = tags_string2tags_code(Some(&tags));
        Self {
            topic: CheetahString::from_string(topic.to_string()),
            queue_offsets: vec![0; queue_count],
            next_queue: 0,
            commit_log_offset: 0,
            message_size,
            tags,
            tags_code,
            sequence: 0,
        }
    }

    /// The next `count` requests, each with a unique key, a `KEYS` value and tags.
    pub fn next_batch(&mut self, count: usize) -> Vec<DispatchRequest> {
        (0..count).map(|_| self.next_request()).collect()
    }

    fn next_request(&mut self) -> DispatchRequest {
        let queue_id = self.next_queue;
        self.next_queue = (self.next_queue + 1) % self.queue_offsets.len();
        let consume_queue_offset = self.queue_offsets[queue_id];
        self.queue_offsets[queue_id] += 1;
        let commit_log_offset = self.commit_log_offset;
        self.commit_log_offset += i64::from(self.message_size);
        self.sequence += 1;

        let uniq_key = CheetahString::from_string(format!("7F00000100002A9F0000{:012X}", self.sequence));
        let keys = CheetahString::from_string(format!("order-{}", self.sequence));
        let mut properties = Properties::default();
        for (key, value) in [
            (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, uniq_key.as_str()),
            (MessageConst::PROPERTY_KEYS, keys.as_str()),
            (MessageConst::PROPERTY_TAGS, self.tags.as_str()),
        ] {
            properties
                .set(key, value)
                .expect("benchmark property names and values are valid");
        }
        DispatchRequest {
            topic: self.topic.clone(),
            queue_id: queue_id as i32,
            commit_log_offset,
            msg_size: self.message_size,
            tags_code: self.tags_code,
            store_timestamp: 1_700_000_000_000 + self.sequence as i64,
            consume_queue_offset,
            keys,
            success: true,
            uniq_key: Some(uniq_key),
            properties_map: Some(properties),
            ..DispatchRequest::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_model::common::message::message_single::Message;

    use super::*;
    use crate::append::AppendMetadata;
    use crate::capability::BrokerReadStore;

    async fn bench_store(name: &'static str) -> BenchLocalStore {
        BenchLocalStore::new(crate::runtime::test_service_context(name), 16 * 1024 * 1024).await
    }

    #[tokio::test]
    async fn resolver_and_stats_reach_the_store_components() {
        let store = bench_store("bench-support-append").await;
        let resolver = QueueOffsetResolver::new(store.store());
        let topic = CheetahString::from_static_str("BenchTopic");
        for queue_id in 0..8 {
            resolver.resolve(&topic, queue_id);
        }
        let stats = PutTopicStatsRecorder::new(store.store(), &[topic]);
        let before = stats.put_message_times_total();
        stats.record(0, 1, 1024);
        stats.record(0, 0, 0);
        assert_eq!(stats.put_message_times_total(), before + 1);
    }

    #[tokio::test]
    async fn dispatchers_write_consume_queues_and_index() {
        let store = bench_store("bench-support-dispatch").await;
        let mut source = DispatchRequestSource::new("BenchDispatchTopic", 4, 256);
        let consume_queue = consume_queue_dispatcher(store.store());
        let index = index_dispatcher(store.store());
        for _ in 0..3 {
            let mut batch = source.next_batch(32);
            consume_queue.dispatch_batch(&mut batch);
            index.dispatch_batch(&mut batch);
        }
        let topic = CheetahString::from_static_str("BenchDispatchTopic");
        for queue_id in 0..4 {
            assert_eq!(
                crate::base::message_store_reader::MessageStoreReader::get_max_offset_in_queue(
                    store.store(),
                    &topic,
                    queue_id
                ),
                24
            );
        }
        let found = store
            .store()
            .index_service
            .query_offset("BenchDispatchTopic", "order-7", 8, 0, i64::MAX);
        assert_eq!(found.get_phy_offsets(), &vec![6 * 256]);
    }

    #[tokio::test]
    async fn appended_messages_are_read_back_after_reput() {
        let mut store = bench_store("bench-support-read").await;
        let topic = CheetahString::from_static_str("BenchReadTopic");
        for _ in 0..256 {
            let mut message = Message::default();
            message.set_topic(topic.clone());
            message.set_body(Some(bytes::Bytes::from_static(&[b'x'; 1024])));
            let message = AppendMessage::from_request(message, AppendMetadata::default()).unwrap();
            store.append(message).await.expect("append succeeds");
        }
        store.store_mut().reput_once().await;
        let result = store
            .store()
            .get_message(&CheetahString::from_static_str("BenchGroup"), &topic, 0, 0, 256, None)
            .await
            .expect("the queue exists");
        assert_eq!(
            result.message_count(),
            256,
            "the largest benchmarked batch fits one read"
        );
    }
}
