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

use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering::SeqCst};
use std::sync::Arc;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_observability::metrics::tiered_store::TieredStoreEvent;
use rocketmq_runtime::RuntimeContext;
use rocketmq_store_api::{StoreError, StoreOperation};
use tempfile::TempDir;
use tokio::sync::Notify;
use tokio::time::{advance, Instant};

use super::{PullDispatcher, QueueState, QueueSummary};
use crate::dispatcher::local_source::{
    LocalCqUnit, LocalMessage, LocalQueueRange, LocalQueueSource, LocalRecordReader,
};
use crate::fetcher::TieredGetMessageStatus;
use crate::{
    FileSegmentMetadata, FileSegmentType, MemoryProvider, TieredFileSegment, TieredLifecycle, TieredMessageFetcher,
    TieredStore, TieredStoreConfig, TieredStoreProvider,
};

const TOPIC: &str = "Orders";

#[derive(Default)]
struct Source {
    min: AtomicI64,
    max: AtomicI64,
    start: AtomicI64,
    ranges: AtomicUsize,
    units: AtomicUsize,
    reads: AtomicUsize,
    skip: std::ops::Range<i64>,
    frames: Vec<Bytes>,
    stamps: Vec<i64>,
    limit: Option<AtomicI64>,
    invalid: AtomicBool,
    missing: AtomicBool,
    decodes: AtomicBool,
}
struct Reader<'a> {
    source: &'a Source,
    end: i64,
}
impl LocalRecordReader for Reader<'_> {
    fn append(&mut self, unit: &LocalCqUnit, log: &mut BytesMut) -> Result<Option<LocalMessage>, StoreError> {
        // Zero stands for a caller that uses the source between two records.
        assert!(self.end == 0 || unit.commit_log_offset + i64::from(unit.size) <= self.end);
        let message = self.source.read_message(unit)?;
        // A source may fail after a partial copy. The dispatcher has to drop it.
        log.extend_from_slice(message.as_ref().map_or(b"partial copy", |message| &message.bytes));
        Ok(message.map(|message| LocalMessage {
            bytes: Bytes::new(),
            ..message
        }))
    }
}
impl LocalQueueSource for Source {
    fn queue_range(&self, _: &str, _: i32) -> Option<LocalQueueRange> {
        self.ranges.fetch_add(1, SeqCst);
        (!self.missing.load(SeqCst)).then(|| LocalQueueRange {
            min_offset: self.min.load(SeqCst),
            max_offset: self.max.load(SeqCst),
        })
    }
    fn read_units(&self, _: &str, id: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        self.units.fetch_add(count, SeqCst);
        let base = from + i64::from(self.invalid.load(SeqCst));
        Ok((base..base + count as i64)
            .map(|offset| LocalCqUnit {
                queue_offset: offset,
                // Deliberately non-contiguous across physical file rolls.
                commit_log_offset: offset * 4096 + i64::from(id) * 4,
                size: self.frames.get(offset as usize).map_or(4, |frame| frame.len() as i32),
                tags_code: offset + 42,
            })
            .collect())
    }
    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        self.reads.fetch_add(1, SeqCst);
        let offset = unit.queue_offset;
        if self.skip.contains(&offset) {
            return Ok(None);
        }
        Ok(Some(LocalMessage {
            unit: *unit,
            store_timestamp: self.stamps.get(offset as usize).copied().unwrap_or(1000 * (1 + offset)),
            keys: Some(format!("key-{offset}")),
            uniq_key: Some(format!("uniq-{offset}")),
            bytes: self
                .frames
                .get(offset as usize)
                .cloned()
                .unwrap_or_else(|| Bytes::from(vec![offset as u8; 4])),
        }))
    }
    fn open_reader(&self, end: i64) -> Box<dyn LocalRecordReader + '_> {
        Box::new(Reader { source: self, end })
    }
    fn decode_index_message(&self, unit: &LocalCqUnit, _: Bytes) -> Result<Option<LocalMessage>, StoreError> {
        if !self.decodes.load(SeqCst) {
            return Ok(None);
        }
        self.read_message(unit)
    }
    fn upload_limit(&self) -> i64 {
        self.limit.as_ref().map_or(i64::MAX, |limit| limit.load(SeqCst))
    }

    fn offset_by_time(&self, _: &str, _: i32, timestamp: i64) -> i64 {
        let now = rocketmq_runtime::common::time_utils::current_millis() as i64;
        assert!((120_000..125_000).contains(&(now - timestamp)));
        self.start.load(SeqCst)
    }
}

#[derive(Clone, Copy, Default)]
enum Fault {
    #[default]
    None,
    Fail,
    TimeoutBefore,
    TimeoutAfter,
    Partial,
    Extended,
    Stall,
}
#[derive(Clone, Default)]
struct Provider {
    inner: MemoryProvider,
    writes: Arc<AtomicUsize>,
    sizes: Arc<AtomicUsize>,
    fail_size: Arc<AtomicBool>,
    fail_delete: Arc<AtomicBool>,
    fault: Fault,
    at: usize,
    resume: Arc<Notify>,
    reject_index: Arc<AtomicBool>,
}
impl TieredStoreProvider for Provider {
    async fn create_segment(
        &self,
        _: StoreOperation,
        path: String,
        kind: FileSegmentType,
        base: u64,
        max_size: u64,
    ) -> Result<TieredFileSegment<Self>, StoreError> {
        Ok(TieredFileSegment::new(
            path.clone(),
            kind,
            base,
            max_size,
            FileSegmentMetadata::new(path, kind, base),
            self.clone(),
        ))
    }
    async fn segment_size(&self, op: StoreOperation, path: String) -> Result<u64, StoreError> {
        self.sizes.fetch_add(1, SeqCst);
        if self.fail_size.swap(false, SeqCst) {
            return Err(crate::error::unavailable(op));
        }
        self.inner.segment_size(op, path).await
    }
    async fn read(&self, op: StoreOperation, path: String, pos: u64, len: usize) -> Result<Bytes, StoreError> {
        self.inner.read(op, path, pos, len).await
    }
    async fn write(&self, op: StoreOperation, path: String, pos: u64, data: Bytes) -> Result<usize, StoreError> {
        if self.reject_index.load(SeqCst) && !path.contains(TOPIC) {
            return Err(crate::error::unavailable(op));
        }
        let n = self.writes.fetch_add(1, SeqCst) + 1;
        if self.at == n {
            let timeout = || crate::error::contract_error(&rocketmq_error::STORAGE_OPERATION_TIMED_OUT, op);
            match self.fault {
                Fault::None => {}
                Fault::Fail => return Err(crate::error::unavailable(op)),
                Fault::TimeoutBefore => return Err(timeout()),
                Fault::TimeoutAfter => {
                    self.inner.write(op, path, pos, data).await?;
                    return Err(timeout());
                }
                Fault::Partial => {
                    self.inner.write(op, path, pos, data.slice(..1)).await?;
                    return Err(timeout());
                }
                Fault::Extended => {
                    let other = Bytes::from(vec![0; data.len() + 1]);
                    self.inner.write(op, path, pos, other).await?;
                    return Err(timeout());
                }
                Fault::Stall => self.resume.notified().await,
            }
        }
        self.inner.write(op, path, pos, data).await
    }
    async fn delete(&self, op: StoreOperation, path: String) -> Result<(), StoreError> {
        if self.fail_delete.swap(false, SeqCst) {
            return Err(crate::error::unavailable(op));
        }
        self.inner.delete(op, path).await
    }
    async fn list(&self, op: StoreOperation, prefix: String) -> Result<Vec<String>, StoreError> {
        self.inner.list(op, prefix).await
    }
}

struct Fixture {
    dir: TempDir,
    runtime: RuntimeContext,
    source: Arc<Source>,
    provider: Provider,
    config: TieredStoreConfig,
}
impl Fixture {
    fn new(count: usize) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let config = TieredStoreConfig {
            store_path_root_dir: dir.path().into(),
            storage_provider_id: "memory".into(),
            group_commit_count: count,
            message_index_enable: false,
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 128,
            delete_file_enable: false,
            metadata_flush_interval: Duration::from_secs(3600),
            ..Default::default()
        };
        let source = Arc::new(Source {
            max: AtomicI64::new(100),
            ..Default::default()
        });
        Self {
            dir,
            runtime: RuntimeContext::from_current("pull"),
            source,
            provider: Provider::default(),
            config,
        }
    }
    fn build(&self) -> TieredStore<Provider> {
        TieredStore::with_provider(
            self.config.clone(),
            self.provider.clone(),
            self.runtime.root_group().clone(),
        )
        .unwrap()
        .unwrap()
    }
    async fn open(&self) -> TieredStore<Provider> {
        let store = self.build().with_local_source(Some(self.source.clone())).unwrap();
        store.load().await.unwrap();
        store.start().await.unwrap();
        store
    }
    fn writes(&self) -> usize {
        self.provider.writes.load(SeqCst)
    }
    fn reads(&self) -> usize {
        self.source.reads.load(SeqCst)
    }
    fn snapshot(&self) -> serde_json::Value {
        let data = std::fs::read(self.dir.path().join("config/tieredStoreMetadata.json")).unwrap();
        serde_json::from_slice(&data).unwrap()
    }
}
async fn until(condition: impl Fn() -> bool) {
    // Metadata syncs take real time even when a test pauses Tokio's clock.
    let started = std::time::Instant::now();
    let timeout = Duration::from_secs(5);
    while !condition() {
        assert!(
            started.elapsed() < timeout,
            "worker did not reach expected state within {timeout:?}"
        );
        tokio::task::yield_now().await;
    }
}
fn pull(store: &TieredStore<Provider>) -> &PullDispatcher<Provider> {
    store.pull_dispatcher().unwrap()
}
fn notify(store: &TieredStore<Provider>, high: i64) {
    pull(store).watermarks().notify(TOPIC, 0, high);
}
async fn dispatched(store: &TieredStore<Provider>, n: u64) {
    let metrics = store.metrics();
    until(|| metrics.messages_dispatch_total() == n).await;
}
async fn ordered(store: &TieredStore<Provider>, from: i64, to: i64) {
    let result = store.fetcher().get_message(TOPIC.into(), 0, from, 64).await.unwrap();
    assert_eq!(result.messages.len(), (to - from) as usize);
    assert_eq!(result.next_begin_offset, to);
    for (offset, msg) in (from..to).zip(result.messages) {
        assert_eq!(msg.queue_offset, offset);
        assert_eq!(msg.tags_code, offset + 42);
        assert_eq!(msg.bytes.as_ref(), &[offset as u8; 4]);
    }
}

#[tokio::test]
async fn pull_starts_with_a_source_and_requires_valid_limits() {
    let mut f = Fixture::new(2);
    assert!(f.build().with_local_source(None).unwrap().pull_dispatcher().is_none());
    let defaults = TieredStoreConfig::default();
    assert_eq!(defaults.group_commit_timeout, Duration::from_secs(30));
    assert_eq!(defaults.dispatch_worker_count, 4);
    assert_eq!(defaults.max_buffered_bytes, 64 * 1024 * 1024);
    assert_eq!(defaults.shutdown_drain_timeout, Duration::from_secs(10));
    #[cfg(feature = "serde")]
    {
        let json = serde_json::to_value(&f.config).unwrap();
        assert!(json.get("dispatchMode").is_none());
        assert_eq!(serde_json::from_value::<TieredStoreConfig>(json).unwrap(), f.config);
    }
    assert!(f
        .build()
        .with_local_source(Some(f.source.clone()))
        .unwrap()
        .pull_dispatcher()
        .is_some());
    f.config.dispatch_worker_count = 0;
    assert!(f.build().with_local_source(Some(f.source.clone())).is_err());
}

#[tokio::test]
async fn count_threshold_and_segment_rolls_preserve_logical_order() {
    let mut f = Fixture::new(3);
    f.config.commit_log_segment_size = 16;
    f.config.consume_queue_segment_size = 100;
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 2);
    until(|| f.reads() == 2).await;
    assert_eq!(f.writes(), 0);
    notify(&store, 9);
    notify(&store, 3);
    dispatched(&store, 9).await;
    tokio::time::resume();
    assert_eq!(f.writes(), 6);
    ordered(&store, 0, 9).await;
    assert_eq!(pull(&store).buffered_bytes(), 0);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn size_threshold_and_oversize_singletons() {
    for (size, writes) in [(8, 4), (3, 8)] {
        let mut f = Fixture::new(100);
        f.config.group_commit_size = size;
        let store = f.open().await;
        tokio::time::pause();
        notify(&store, 4);
        dispatched(&store, 4).await;
        tokio::time::resume();
        assert_eq!(f.writes(), writes);
        ordered(&store, 0, 4).await;
        store.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn deadline_runs_from_oldest_record_even_after_new_notifications() {
    let mut f = Fixture::new(100);
    // Keep virtual advances below the runtime's wall-clock service shutdown deadline.
    f.config.group_commit_timeout = Duration::from_secs(2);
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 1);
    until(|| f.reads() == 1).await;
    advance(Duration::from_secs(1)).await;
    notify(&store, 2);
    until(|| f.reads() == 2).await;
    assert_eq!(f.writes(), 0);
    // Tokio timers round to a millisecond tick.
    advance(Duration::from_millis(1001)).await;
    dispatched(&store, 2).await;
    assert_eq!(f.writes(), 2);
    tokio::time::resume();
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn notification_ahead_of_cq_survives_until_last_record_is_visible() {
    let f = Fixture::new(2);
    f.source.max.store(0, SeqCst);
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 2);
    until(|| f.source.ranges.load(SeqCst) > 0).await;
    f.source.max.store(1, SeqCst);
    advance(Duration::from_millis(20)).await;
    until(|| f.reads() == 1).await;
    f.source.max.store(2, SeqCst);
    advance(Duration::from_millis(20)).await;
    dispatched(&store, 2).await;
    tokio::time::resume();
    ordered(&store, 0, 2).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn distinct_shards_make_progress_independently_with_a_shared_byte_budget() {
    for limit in [4, 8] {
        let mut f = Fixture::new(1);
        f.config.max_buffered_bytes = limit;
        f.provider.at = 1;
        f.provider.fault = Fault::Stall;
        let store = f.open().await;
        tokio::time::pause();
        let marks = pull(&store).watermarks();
        let other = (1..100)
            .find(|&id| marks.shard(TOPIC, id) != marks.shard(TOPIC, 0))
            .unwrap();
        notify(&store, 1);
        until(|| f.writes() == 1).await;
        marks.notify(TOPIC, other, 1);
        until(|| f.source.ranges.load(SeqCst) >= 2).await;
        if limit == 4 {
            assert_eq!(f.reads(), 1);
            assert_eq!(f.writes(), 1);
        } else {
            dispatched(&store, 1).await;
            assert_eq!(f.reads(), 2);
            assert_eq!(f.writes(), 3);
        }
        assert_eq!(pull(&store).buffered_bytes(), 4);
        f.provider.resume.notify_one();
        until(|| pull(&store).buffered_bytes() == 0).await;
        advance(Duration::from_millis(20)).await;
        dispatched(&store, 2).await;
        tokio::time::resume();
        assert_eq!(marks.summary().healthy, 2);
        store.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn a_message_above_the_byte_budget_is_uploaded_alone() {
    let mut f = Fixture::new(64);
    f.config.max_buffered_bytes = 16;
    f.config.group_commit_timeout = Duration::from_secs(3600);
    f.provider.at = 3;
    f.provider.fault = Fault::Stall;
    f.source.max.store(4, SeqCst);
    Arc::get_mut(&mut f.source).unwrap().frames = [4, 40, 8, 8]
        .map(|size: usize| Bytes::from(vec![size as u8; size]))
        .into();
    let store = f.open().await;
    let marks = pull(&store).watermarks();
    let other = (1..100)
        .find(|&id| marks.shard(TOPIC, id) != marks.shard(TOPIC, 0))
        .unwrap();
    notify(&store, 4);
    // The first group ends before the large message, which waits for it.
    until(|| f.writes() == 3).await;
    assert_eq!(pull(&store).buffered_bytes(), 40);
    // Nobody else can add to a budget that is already exceeded.
    let reads = f.reads();
    marks.notify(TOPIC, other, 1);
    let ranges = f.source.ranges.load(SeqCst);
    until(|| f.source.ranges.load(SeqCst) > ranges + 1).await;
    assert_eq!((f.reads(), pull(&store).buffered_bytes()), (reads, 40));

    f.provider.resume.notify_one();
    until(|| store.metrics().messages_dispatch_total() >= 4).await;
    let result = store.fetcher().get_message(TOPIC.into(), 0, 0, 64).await.unwrap();
    let sizes: Vec<_> = result.messages.iter().map(|m| m.bytes.len()).collect();
    assert_eq!(sizes, [4, 40, 8, 8]);
    assert_eq!(marks.summary().blocked, 0);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_signal_visits_its_queue_and_leaves_idle_queues_alone() {
    use super::scheduler::DRIVES;

    const IDLE: i32 = 1_000;
    let mut f = Fixture::new(1);
    f.config.dispatch_worker_count = 1;
    let store = f.open().await;
    let marks = pull(&store).watermarks();
    for id in 0..IDLE {
        marks.notify(TOPIC, id, 1);
    }
    dispatched(&store, IDLE as u64).await;
    until(|| marks.summary().healthy == IDLE as usize).await;

    DRIVES.set(0);
    for high in 2..=11 {
        marks.notify(TOPIC, 7, high);
        dispatched(&store, IDLE as u64 + high as u64 - 1).await;
    }
    // A queue can take a few turns per record, but never one per idle queue.
    let visits = DRIVES.get();
    assert!((10..200).contains(&visits), "{visits} visits for 10 records");
    // A single idle queue still wakes up on its own signal.
    marks.notify(TOPIC, IDLE - 1, 2);
    dispatched(&store, IDLE as u64 + 11).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn queues_that_share_a_cache_slot_keep_their_own_watermarks() {
    let f = Fixture::new(1);
    let store = f.open().await;
    let marks = pull(&store).watermarks();
    // Equal length, last byte and queue ID: both topics map to one slot.
    let topics = ["collision-a-x", "collision-b-x"];
    for high in 1..=3 {
        marks.notify(topics[0], 0, high);
        marks.notify(topics[0], 0, high);
        marks.notify(topics[1], 0, high + 10);
        marks.notify(topics[0], 64, high + 20);
    }
    let high = |topic, id| marks.known(topic, id).unwrap().high.load(SeqCst);
    assert_eq!(topics.map(|topic| high(topic, 0)), [3, 13]);
    assert_eq!(high(topics[0], 64), 23);
    assert_eq!(marks.queues().len(), 3);

    // A cached queue follows policy changes like any other.
    marks.notify(topics[1], 0, 14);
    pull(&store).set_topic_policy(
        topics[1],
        rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy::Retain,
    );
    let requests = store.metrics().dispatch_requests();
    marks.notify(topics[1], 0, 15);
    assert_eq!(high(topics[1], 0), 15);
    assert_eq!(store.metrics().dispatch_requests(), requests);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_queue_without_local_data_waits_for_its_first_signal() {
    let f = Fixture::new(1);
    f.source.missing.store(true, SeqCst);
    let store = f.open().await;
    tokio::time::pause();
    // Startup announces every recovered queue, here without a local range.
    notify(&store, 0);
    until(|| f.source.ranges.load(SeqCst) == 1).await;
    advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert_eq!(f.source.ranges.load(SeqCst), 1);
    // A real signal can still arrive before the local queue is visible.
    notify(&store, 1);
    until(|| f.source.ranges.load(SeqCst) >= 2).await;
    f.source.missing.store(false, SeqCst);
    tokio::time::resume();
    dispatched(&store, 1).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn backoff_reconciles_both_tails_without_resending_acknowledged_data() {
    for at in [1, 2] {
        for (fault, writes) in [(Fault::Fail, 3), (Fault::TimeoutBefore, 3), (Fault::TimeoutAfter, 2)] {
            let mut f = Fixture::new(2);
            f.provider.at = at;
            f.provider.fault = fault;
            let store = f.open().await;
            tokio::time::pause();
            let marks = pull(&store).watermarks();
            notify(&store, 2);
            until(|| matches!(marks.state(TOPIC, 0), Some(QueueState::Backoff { attempts: 1, .. }))).await;
            let file = pull(&store).context.files.get(TOPIC, 0).unwrap();
            assert_eq!(file.consume_queue_commit_offset(), 0);
            assert_eq!(pull(&store).buffered_bytes(), 8);
            assert_eq!(marks.summary().backoff, 1);
            let sizes = f.provider.sizes.load(SeqCst);
            f.provider.fail_size.store(true, SeqCst);
            notify(&store, 4);
            advance(Duration::from_millis(99)).await;
            tokio::task::yield_now().await;
            assert_eq!(f.writes(), at);
            assert_eq!(f.provider.sizes.load(SeqCst), sizes);
            let Some(QueueState::Backoff { until: retry, .. }) = marks.state(TOPIC, 0) else {
                panic!("early retry")
            };
            assert_eq!(retry - Instant::now(), Duration::from_millis(1));
            tokio::time::sleep_until(retry).await;
            until(|| matches!(marks.state(TOPIC, 0), Some(QueueState::Backoff { attempts: 2, .. }))).await;
            assert_eq!(f.writes(), at);
            assert_eq!(file.consume_queue_commit_offset(), 0);
            assert_eq!(f.reads(), 2);
            let Some(QueueState::Backoff { until: retry, .. }) = marks.state(TOPIC, 0) else {
                panic!("missing retry")
            };
            assert_eq!(retry - Instant::now(), Duration::from_millis(200));
            tokio::time::sleep_until(retry).await;
            dispatched(&store, 4).await;
            tokio::time::resume();
            assert_eq!(marks.summary().healthy, 1);
            assert_eq!(f.writes(), writes + 2);
            assert_eq!(file.consume_queue_commit_offset(), 4);
            assert_eq!(file.commit_log_append_offset(), 16);
            ordered(&store, 0, 4).await;
            store.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn noncontiguous_units_block_until_intervention() {
    let f = Fixture::new(1);
    f.source.invalid.store(true, SeqCst);
    let store = f.open().await;
    tokio::time::pause();
    let marks = pull(&store).watermarks();
    notify(&store, 1);
    until(|| matches!(marks.state(TOPIC, 0), Some(QueueState::Blocked { .. }))).await;
    f.source.invalid.store(false, SeqCst);
    notify(&store, 2);
    let before = f.source.ranges.load(SeqCst);
    advance(Duration::from_secs(1)).await;
    assert_eq!(f.source.ranges.load(SeqCst), before);
    tokio::task::yield_now().await;
    tokio::time::resume();
    assert_eq!(marks.summary().blocked, 1);
    assert_eq!(f.writes(), 0);
    assert_eq!(pull(&store).buffered_bytes(), 0);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn interrupted_write_is_replaced_after_backoff() {
    // The first write covers the log, the second one the queue units.
    for at in [1, 2] {
        let mut f = Fixture::new(2);
        f.config.retry_backoff_initial = Duration::from_millis(1);
        f.provider.fault = Fault::Partial;
        f.provider.at = at;
        let store = f.open().await;
        notify(&store, 4);
        dispatched(&store, 4).await;
        assert_eq!(pull(&store).watermarks().summary().healthy, 1);
        assert_eq!(f.writes(), 5);
        ordered(&store, 0, 4).await;
        store.shutdown().await.unwrap();
    }
}

/// Recovery keeps uncommitted bytes behind the durable end and expects the next
/// append to replace them. A failed append must neither trust nor reject them.
#[tokio::test]
async fn failed_append_over_a_recovered_tail_retries_with_the_new_bytes() {
    // Two records of four bytes follow the first group. Cover a shorter,
    // an equally long and a longer remainder.
    for tail in [3, 8, 40] {
        for fault in [Fault::Fail, Fault::Partial, Fault::TimeoutAfter] {
            let mut f = Fixture::new(2);
            f.config.retry_backoff_initial = Duration::from_millis(1);
            let store = f.open().await;
            notify(&store, 2);
            dispatched(&store, 2).await;
            store.shutdown().await.unwrap();
            drop(store);
            let log = "Orders/0/commitlog/00000000000000000000".to_owned();
            let op = StoreOperation::AppendDerived;
            assert_eq!(f.provider.inner.segment_size(op, log.clone()).await.unwrap(), 8);
            f.provider
                .inner
                .write(op, log, 8, Bytes::from(vec![0xEE; tail]))
                .await
                .unwrap();

            f.provider.at = f.writes() + 1;
            f.provider.fault = fault;
            let reopened = f.open().await;
            notify(&reopened, 6);
            dispatched(&reopened, 4).await;
            assert_eq!(pull(&reopened).watermarks().summary().healthy, 1);
            ordered(&reopened, 0, 6).await;
            reopened.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn failed_first_append_does_not_trust_an_abandoned_object() {
    let mut f = Fixture::new(2);
    f.config.retry_backoff_initial = Duration::from_millis(1);
    // The object has the length of the first group but not its content.
    let log = "Orders/0/commitlog/00000000000000000000".to_owned();
    let old = Bytes::from(vec![0xEE; 8]);
    f.provider
        .inner
        .write(StoreOperation::AppendDerived, log, 0, old)
        .await
        .unwrap();
    f.provider.at = 1;
    f.provider.fault = Fault::Fail;
    let store = f.open().await;
    notify(&store, 2);
    dispatched(&store, 2).await;
    ordered(&store, 0, 2).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn object_extended_by_another_writer_blocks_the_queue() {
    let mut f = Fixture::new(1);
    f.config.retry_backoff_initial = Duration::from_millis(1);
    f.provider.fault = Fault::Extended;
    f.provider.at = 1;
    let store = f.open().await;
    notify(&store, 1);
    let marks = pull(&store).watermarks();
    until(|| matches!(marks.state(TOPIC, 0), Some(QueueState::Blocked { .. }))).await;
    assert_eq!(f.writes(), 1);
    assert_eq!(pull(&store).buffered_bytes(), 0);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn time_boundary_is_only_used_before_the_first_durable_commit() {
    let f = Fixture::new(2);
    f.source.min.store(3, SeqCst);
    f.source.start.store(6, SeqCst);
    let store = f.open().await;
    notify(&store, 10);
    dispatched(&store, 4).await;
    ordered(&store, 6, 10).await;
    store.shutdown().await.unwrap();
    drop(store);
    f.source.start.store(25, SeqCst);
    let reopened = f.open().await;
    notify(&reopened, 14);
    dispatched(&reopened, 4).await;
    assert_eq!(f.reads(), 8);
    ordered(&reopened, 6, 14).await;
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn retention_and_missing_records_create_persistent_gaps_without_erasing_old_extents() {
    let mut f = Fixture::new(2);
    Arc::get_mut(&mut f.source).unwrap().skip = 8..10;
    let store = f.open().await;
    notify(&store, 2);
    dispatched(&store, 2).await;
    f.source.min.store(6, SeqCst);
    notify(&store, 12);
    dispatched(&store, 6).await;
    assert_eq!(
        pull(&store).watermarks().summary(),
        QueueSummary {
            degraded: 1,
            gaps: 2,
            ..Default::default()
        }
    );
    ordered(&store, 0, 2).await;
    ordered(&store, 6, 8).await;
    ordered(&store, 10, 12).await;
    assert_eq!(store.metrics().event_total(TieredStoreEvent::QueueGap), 2);
    store.shutdown().await.unwrap();
    assert_eq!(
        f.snapshot()["queues"]["Orders@0"]["gaps"],
        serde_json::json!([[2, 6], [8, 10]])
    );
    drop(store);
    let reopened = f.open().await;
    notify(&reopened, 14);
    dispatched(&reopened, 2).await;
    assert_eq!(
        pull(&reopened).watermarks().state(TOPIC, 0),
        Some(QueueState::Degraded { gaps: 2 })
    );
    ordered(&reopened, 0, 2).await;
    for (from, next) in [(2, 6), (5, 6), (8, 10), (9, 10)] {
        let gap = reopened.fetcher().get_message(TOPIC.into(), 0, from, 1).await.unwrap();
        assert_eq!(gap.status, TieredGetMessageStatus::OffsetFoundNull);
        assert_eq!(gap.next_begin_offset, next);
    }
    ordered(&reopened, 10, 14).await;
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn gt2_burst_shares_one_cq_read_without_moving_the_oldest_deadline() {
    let mut f = Fixture::new(64);
    f.config.group_commit_timeout = Duration::from_millis(30);
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 1);
    until(|| f.reads() == 1).await;
    for high in 2..=32 {
        notify(&store, high);
        tokio::task::yield_now().await;
    }
    assert_eq!(f.reads(), 1);
    advance(Duration::from_millis(12)).await;
    until(|| f.reads() == 32).await;
    assert_eq!(f.source.ranges.load(SeqCst), 2);
    advance(Duration::from_millis(20)).await;
    dispatched(&store, 32).await;
    tokio::time::resume();
    ordered(&store, 0, 32).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn gt2_index_acknowledgement_retries_do_not_lose_keys_or_duplicate_records() {
    for at in [3, 4] {
        let mut f = Fixture::new(4);
        f.config.message_index_enable = true;
        // The third and fourth writes now publish whole objects. Make the
        // second scenario split one group, then lose the second acknowledgment.
        f.config.index_file_max_index_num = if at == 3 { 8 } else { 4 };
        f.config.index_file_max_hash_slot_num = 32;
        f.provider.at = at;
        f.provider.fault = Fault::TimeoutAfter;
        let store = f.open().await;
        notify(&store, 4);
        dispatched(&store, 4).await;
        // The publisher retries on its own and never holds up the queue.
        until(|| f.writes() == at + 1).await;
        let files = &pull(&store).context.files;
        until(|| files.metadata_store.index_objects().len() == at - 2).await;
        assert_eq!(pull(&store).watermarks().summary().healthy, 1);
        ordered(&store, 0, 4).await;
        let hits = store
            .fetcher()
            .query_message(TOPIC.into(), "key-1".into(), 10, 0, 10000)
            .await
            .unwrap();
        assert_eq!(hits.values, [Bytes::from_static(&[1; 4])]);
        store.shutdown().await.unwrap();
        assert_eq!(
            (f.writes(), files.index_segment_count().await.unwrap()),
            (at + 1, at - 2)
        );
    }
}

#[tokio::test]
async fn a_stalled_index_upload_does_not_hold_up_other_queues_or_queries() {
    let mut f = Fixture::new(4);
    f.config.message_index_enable = true;
    // Each group has four messages with two keys and fills one file.
    f.config.index_file_max_index_num = 8;
    f.config.index_file_max_hash_slot_num = 32;
    f.provider.at = 3;
    f.provider.fault = Fault::Stall;
    let store = f.open().await;
    notify(&store, 4);
    until(|| f.writes() == 3).await;
    // The first index object is still on its way to the provider.
    notify(&store, 8);
    pull(&store).watermarks().notify(TOPIC, 1, 4);
    dispatched(&store, 12).await;
    let fetcher = store.fetcher();
    let query = || fetcher.query_message(TOPIC.into(), "key-5".into(), 10, 0, 10000);
    assert_eq!(query().await.unwrap().values, [Bytes::from_static(&[5; 4])]);
    let files = &pull(&store).context.files;
    assert!(files.metadata_store.index_objects().is_empty());

    f.provider.resume.notify_one();
    until(|| files.metadata_store.index_objects().len() == 3).await;
    assert_eq!(query().await.unwrap().values, [Bytes::from_static(&[5; 4])]);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn a_damaged_waiting_index_file_is_rebuilt_with_the_files_after_it() {
    let mut f = Fixture::new(4);
    f.config.message_index_enable = true;
    f.config.index_file_max_index_num = 8;
    f.config.index_file_max_hash_slot_num = 32;
    f.config.group_commit_timeout = Duration::from_millis(1);
    f.provider.reject_index.store(true, SeqCst);
    let store = f.open().await;
    notify(&store, 14);
    // Three full files and an active one.
    dispatched(&store, 14).await;
    let root = f.dir.path().join("config/tiered-index");
    store.shutdown().await.unwrap();
    let second = root.join(format!("SEALED-{:020}", 2));
    let content = std::fs::read(&second).unwrap();
    std::fs::write(&second, &content[..content.len() - 1]).unwrap();
    assert!(root.join(format!("SEALED-{:020}", 3)).exists() && root.join("UNSEALED").exists());

    f.provider.reject_index.store(false, SeqCst);
    f.source.decodes.store(true, SeqCst);
    let reopened = f.open().await;
    let files = &pull(&reopened).context.files;
    until(|| files.metadata_store.index_objects().len() == 3).await;
    for offset in 0..14u8 {
        for key in [format!("key-{offset}"), format!("uniq-{offset}")] {
            let hits = files.query_index_entries(TOPIC, &key, 8, 0, i64::MAX).await.unwrap();
            assert_eq!(hits.len(), 1, "{key}");
            assert_eq!(hits[0].queue_offset, i64::from(offset));
        }
    }
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn gt2_indexed_group_does_not_issue_per_record_writes() {
    let mut f = Fixture::new(64);
    f.config.message_index_enable = true;
    f.config.index_file_max_hash_slot_num = 256;
    let store = f.open().await;
    notify(&store, 64);
    dispatched(&store, 64).await;
    until(|| f.writes() == 3).await;
    store.shutdown().await.unwrap();
    let writes = f.writes();
    let reopened = f.open().await;
    for i in [0, 17, 63] {
        for key in [format!("key-{i}"), format!("uniq-{i}")] {
            let hits = reopened
                .fetcher()
                .query_message(TOPIC.to_owned(), key, 10, 0, i64::MAX)
                .await
                .unwrap();
            assert_eq!(hits.values, vec![Bytes::from(vec![i as u8; 4])]);
        }
    }
    reopened.shutdown().await.unwrap();
    assert_eq!(writes, 3, "two data tails and one full index object");
}

#[tokio::test]
async fn gt2_restart_recovers_a_queue_waiting_behind_a_stalled_first_group() {
    recover_stalled_queue(false).await;
    recover_stalled_queue(true).await;
}

async fn recover_stalled_queue(checkpoint_before_stop: bool) {
    let mut f = Fixture::new(2);
    f.config.dispatch_worker_count = 1;
    f.config.shutdown_drain_timeout = Duration::from_millis(50);
    f.provider.at = 1;
    f.provider.fault = Fault::Stall;
    f.source.max.store(2, SeqCst);
    let store = f.open().await;
    notify(&store, 2);
    until(|| f.writes() == 1).await;
    pull(&store).watermarks().notify(TOPIC, 1, 2);
    // Neither queue has an uploaded CQ entry. Only the first worker has run.
    assert_eq!(f.reads(), 2);
    if checkpoint_before_stop {
        assert_eq!(pull(&store).checkpointed_queues().await.unwrap().len(), 2);
    }
    store.shutdown().await.unwrap();
    assert!(pull(&store).shutdown_report().deferred);
    drop(store);
    f.source.start.store(2, SeqCst);
    let reopened = f.open().await;
    let dispatcher = pull(&reopened);
    let recovered = dispatcher.checkpointed_queues().await.unwrap();
    let mut ids: Vec<_> = recovered.iter().map(|q| q.queue_id).collect();
    ids.sort_unstable();
    assert_eq!(ids, [0, 1], "a notified queue disappeared on restart");
    for queue in recovered {
        dispatcher.watermarks().notify(&queue.topic, queue.queue_id, 2);
    }
    dispatched(&reopened, 4).await;
    for id in [0, 1] {
        let records = reopened.fetcher().get_message(TOPIC.into(), id, 0, 2).await.unwrap();
        assert_eq!(records.messages.len(), 2);
        for (i, msg) in records.messages.iter().enumerate() {
            assert_eq!(msg.queue_offset, i as i64);
            assert_eq!(msg.bytes.as_ref(), &[i as u8; 4]);
        }
    }
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn keys_and_unique_keys_point_to_tiered_log_positions() {
    let mut f = Fixture::new(2);
    f.config.message_index_enable = true;
    let store = f.open().await;
    notify(&store, 4);
    dispatched(&store, 4).await;
    for key in ["key-3", "uniq-3"] {
        let hits = store
            .fetcher()
            .query_message(TOPIC.to_owned(), key.into(), 10, 4000, 4000)
            .await
            .unwrap();
        assert_eq!(hits.values, vec![Bytes::from_static(&[3; 4])]);
    }
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn system_and_lmq_topics_never_create_state() {
    let f = Fixture::new(1);
    let store = f.open().await;
    let marks = pull(&store).watermarks();
    for topic in ["SELF_TEST_TOPIC", "%LMQ%orders", "RMQ_SYS_TRANS_HALF_TOPIC"] {
        marks.notify(topic, 0, 10);
        assert_eq!(marks.state(topic, 0), None);
    }
    assert_eq!(marks.summary(), QueueSummary::default());
    assert_eq!(f.reads(), 0);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn shutdown_commits_partial_group_and_checkpoints_it() {
    let f = Fixture::new(10);
    let store = f.open().await;
    notify(&store, 2);
    until(|| f.reads() == 2).await;
    assert_eq!(f.writes(), 0);
    store.shutdown().await.unwrap();
    assert_eq!(f.writes(), 2);
    assert!(!pull(&store).shutdown_report().deferred);
    assert_eq!(f.snapshot()["queues"]["Orders@0"]["consume_queue_end"], 2);
}

#[tokio::test]
async fn shutdown_deadline_defers_stalled_upload_and_restart_replays_it() {
    let mut f = Fixture::new(2);
    f.provider.at = 1;
    f.provider.fault = Fault::Stall;
    f.config.shutdown_drain_timeout = Duration::from_millis(50);
    let store = f.open().await;
    notify(&store, 2);
    until(|| f.writes() == 1).await;
    let start = Instant::now();
    tokio::time::timeout(Duration::from_secs(2), store.shutdown())
        .await
        .unwrap()
        .unwrap();
    assert!(start.elapsed() >= f.config.shutdown_drain_timeout);
    assert!(pull(&store).shutdown_report().deferred);
    assert_eq!(pull(&store).buffered_bytes(), 0);
    drop(store);
    let reopened = f.open().await;
    notify(&reopened, 2);
    dispatched(&reopened, 2).await;
    assert_eq!(f.reads(), 4);
    ordered(&reopened, 0, 2).await;
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn recreated_topic_does_not_inherit_a_retired_buffer() {
    let f = Fixture::new(2);
    let store = f.open().await;
    notify(&store, 1);
    until(|| f.reads() == 1).await;
    let deletions = store.topic_deletions();
    store.request_topic_deletion(TOPIC);
    until(|| !deletions.pending(TOPIC)).await;
    notify(&store, 2);
    dispatched(&store, 2).await;
    assert_eq!(f.reads(), 3, "read both units of the new generation");
    ordered(&store, 0, 2).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn restart_in_a_gap_without_a_new_message_continues_at_the_recorded_end() {
    let f = Fixture::new(2);
    let store = f.open().await;
    notify(&store, 2);
    dispatched(&store, 2).await;
    f.source.min.store(6, SeqCst);
    f.source.max.store(6, SeqCst);
    notify(&store, 6);
    until(|| {
        matches!(
            pull(&store).watermarks().state(TOPIC, 0),
            Some(QueueState::Degraded { gaps: 1 })
        )
    })
    .await;
    store.shutdown().await.unwrap();
    drop(store);
    f.source.max.store(8, SeqCst);
    let reopened = f.open().await;
    notify(&reopened, 8);
    dispatched(&reopened, 2).await;
    ordered(&reopened, 6, 8).await;
    assert_eq!(f.reads(), 4);
    reopened.shutdown().await.unwrap();
}

#[test]
fn time_roll_includes_the_exact_boundary_and_rejects_empty_and_future_logs() {
    use super::group_commit::time_roll_due;
    let config = TieredStoreConfig {
        commit_log_rolling_min_size: 8,
        commit_log_rolling_interval: Duration::from_millis(10),
        ..Default::default()
    };
    assert!(time_roll_due(&config, 30, 20, 8));
    assert!(!time_roll_due(&config, 29, 20, 8));
    assert!(!time_roll_due(&config, 30, 20, 7));
    assert!(!time_roll_due(&config, 30, 31, 8));
    assert!(!time_roll_due(&config, i64::MAX, i64::MAX, 8));
}

async fn segments(f: &Fixture, name: &str) -> Vec<String> {
    let mut paths = f
        .provider
        .list(StoreOperation::Read, format!("{TOPIC}/0/{name}/"))
        .await
        .unwrap();
    paths.sort();
    paths
}

#[tokio::test]
async fn time_roll_requires_both_size_and_age() {
    for (size, age) in [(9, Duration::ZERO), (8, Duration::MAX)] {
        let mut f = Fixture::new(2);
        f.config.commit_log_rolling_min_size = size;
        f.config.commit_log_rolling_interval = age;
        let store = f.open().await;
        notify(&store, 4);
        dispatched(&store, 4).await;
        assert_eq!(segments(&f, "commitlog").await.len(), 1);
        ordered(&store, 0, 4).await;
        store.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn time_roll_seals_only_the_log_and_expires_the_prefix_after_restart() {
    let mut f = Fixture::new(2);
    f.source.max.store(4, SeqCst);
    f.config.file_reserved_time = Duration::from_millis(100);
    f.config.commit_log_rolling_min_size = 8;
    let store = f.open().await;
    notify(&store, 4);
    dispatched(&store, 4).await;
    let logs = segments(&f, "commitlog").await;
    assert_eq!(logs.len(), 2);
    assert!(logs[1].ends_with("00000000000000000008"));
    assert_eq!(segments(&f, "consumequeue").await.len(), 1);
    let snapshot = f.snapshot();
    assert!(snapshot["segments"]
        .as_object()
        .unwrap()
        .values()
        .any(|row| row["path"] == logs[0] && row["status"] == "Sealed" && row["size"] == 8));
    ordered(&store, 0, 4).await;
    let file = pull(&store).context.files.get(TOPIC, 0).unwrap();
    file.cleanup_expired(2101).await.unwrap();
    assert_eq!(segments(&f, "commitlog").await, logs[1..]);
    assert_eq!(file.consume_queue_min_offset(), 2);
    assert!(file.read_consume_queue_unit(1).await.unwrap().is_none());
    ordered(&store, 2, 4).await;
    store.shutdown().await.unwrap();

    let reopened = f.open().await;
    let file = pull(&reopened).context.files.get(TOPIC, 0).unwrap();
    assert_eq!(file.consume_queue_min_offset(), 2);
    assert_eq!(
        pull(&reopened).context.files.earliest_message_timestamp(TOPIC, 0),
        Some(3000)
    );
    assert!(file.read_message_by_queue_offset(0).await.unwrap().is_none());
    ordered(&reopened, 2, 4).await;
    file.cleanup_expired(4101).await.unwrap();
    assert!(segments(&f, "commitlog").await.is_empty());
    assert!(segments(&f, "consumequeue").await.is_empty());
    assert_eq!(file.consume_queue_min_offset(), 4);
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn time_roll_retries_failed_log_deletion_across_a_restart() {
    let mut f = Fixture::new(2);
    f.source.max.store(4, SeqCst);
    f.config.file_reserved_time = Duration::from_millis(100);
    f.config.commit_log_rolling_min_size = 8;
    let store = f.open().await;
    notify(&store, 4);
    dispatched(&store, 4).await;
    let file = pull(&store).context.files.get(TOPIC, 0).unwrap();
    f.provider.fail_delete.store(true, SeqCst);
    assert!(file.cleanup_expired(2101).await.is_err());
    assert_eq!(segments(&f, "commitlog").await.len(), 2);
    assert_eq!(f.snapshot()["queues"]["Orders@0"]["min_offset"], 2);
    ordered(&store, 2, 4).await;
    store.shutdown().await.unwrap();

    let reopened = f.open().await;
    let file = pull(&reopened).context.files.get(TOPIC, 0).unwrap();
    assert_eq!(
        pull(&reopened).context.files.earliest_message_timestamp(TOPIC, 0),
        Some(3000)
    );
    file.cleanup_expired(2101).await.unwrap();
    assert_eq!(segments(&f, "commitlog").await.len(), 1);
    assert_eq!(file.next_queue_extent(-1), Some(2));
    ordered(&reopened, 2, 4).await;
    reopened.shutdown().await.unwrap();
}

fn frame(body: &[u8], flags: i32) -> Bytes {
    use bytes::BufMut;
    let mut frame = BytesMut::zeroed(88);
    frame[4..8].copy_from_slice(&rocketmq_model::common::message::MESSAGE_MAGIC_CODE_V1.to_be_bytes());
    frame[8..12].copy_from_slice(&rocketmq_model::utils::crc32_utils::crc32(body).to_be_bytes());
    frame[36..40].copy_from_slice(&flags.to_be_bytes());
    frame[84..88].copy_from_slice(&(body.len() as i32).to_be_bytes());
    frame.put_slice(body);
    frame.put_u8(TOPIC.len() as u8);
    frame.put_slice(TOPIC.as_bytes());
    frame.put_u16(0);
    let len = frame.len();
    frame[..4].copy_from_slice(&(len as i32).to_be_bytes());
    frame.freeze()
}

fn crc_fixture(frames: Vec<Bytes>) -> Fixture {
    let mut f = Fixture::new(frames.len());
    f.config.crc_check_enable = true;
    f.source.max.store(frames.len() as i64, SeqCst);
    Arc::get_mut(&mut f.source).unwrap().frames = frames;
    f
}

#[tokio::test]
async fn crc_corrupt_local_body_blocks_the_whole_group_before_upload() {
    let mut damaged = frame(b"second", 0).to_vec();
    damaged[88] ^= 1;
    let f = crc_fixture(vec![frame(b"first", 0), damaged.into()]);
    let store = f.open().await;
    let marks = pull(&store).watermarks();
    notify(&store, 2);
    until(|| marks.summary().blocked == 1 || f.writes() > 0).await;
    assert_eq!(f.writes(), 0);
    assert_eq!(
        marks.state(TOPIC, 0),
        Some(QueueState::Blocked {
            reason: "CorruptLocalMessage"
        })
    );
    assert_eq!(pull(&store).buffered_bytes(), 0);
    assert_eq!(store.metrics().commit_failures(), 1);
    assert_eq!(store.metrics().event_total(TieredStoreEvent::UploadCrcFailure), 1);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn crc_corrupt_provider_body_falls_back_before_cache_or_query_delivery() {
    use crate::read_policy::{TieredReadErrorDisposition, TieredReadPolicy};
    let mut f = crc_fixture(vec![frame(b"local", 0)]);
    f.config.message_index_enable = true;
    let store = f.open().await;
    notify(&store, 1);
    dispatched(&store, 1).await;
    let path = segments(&f, "commitlog").await.remove(0);
    f.provider
        .inner
        .write(StoreOperation::AppendDerived, path, 88, Bytes::from_static(b"L"))
        .await
        .unwrap();
    for _ in 0..2 {
        let error = store.fetcher().get_message(TOPIC.into(), 0, 0, 1).await.unwrap_err();
        assert_eq!(
            TieredReadPolicy::classify_error(&error, true),
            TieredReadErrorDisposition::FallbackToLocal
        );
        assert_eq!(
            TieredReadPolicy::classify_error(&error, false),
            TieredReadErrorDisposition::Fatal
        );
    }
    let error = store
        .fetcher()
        .query_message(TOPIC.into(), "key-0".into(), 1, 0, i64::MAX)
        .await
        .unwrap_err();
    assert_eq!(
        TieredReadPolicy::classify_error(&error, true),
        TieredReadErrorDisposition::FallbackToLocal
    );
    assert_eq!(store.fetcher().crc_failures(), 3);
    assert_eq!(store.metrics().event_total(TieredStoreEvent::ReadCrcFailure), 3);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn crc_accepts_plain_compressed_and_inner_batch_wire_bodies() {
    use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
    // Zlib stream for "stored message" and two encoded single-byte inner messages.
    let compressed = b"x\x9c+.\xc9/JMQ\xc8M-.NLO\x05\x00*\x86\x05\x97";
    let mut batch = Vec::new();
    for value in [1, 2] {
        batch.extend_from_slice(&23_i32.to_be_bytes());
        batch.extend_from_slice(&[0; 12]);
        batch.extend_from_slice(&1_i32.to_be_bytes());
        batch.extend_from_slice(&[value, 0, 0]);
    }
    let f = crc_fixture(vec![
        frame(b"plain", 0),
        frame(compressed, MessageSysFlag::COMPRESSED_FLAG),
        frame(&batch, MessageSysFlag::INNER_BATCH_FLAG),
    ]);
    let store = f.open().await;
    notify(&store, 3);
    dispatched(&store, 3).await;
    let result = store.fetcher().get_message(TOPIC.into(), 0, 0, 3).await.unwrap();
    assert_eq!(result.messages.len(), 3);
    for (found, expected) in result.messages.into_iter().zip(&f.source.frames) {
        assert_eq!(found.bytes, *expected);
    }
    store.shutdown().await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn crc_default_avoids_the_verifier_on_upload_and_read() {
    let mut f = Fixture::new(1);
    assert!(!f.config.crc_check_enable);
    Arc::get_mut(&mut f.source).unwrap().frames = vec![frame(b"wire", 0)];
    let store = f.open().await;
    crate::crc::CHECKS.set(0);
    notify(&store, 1);
    dispatched(&store, 1).await;
    assert_eq!(
        store
            .fetcher()
            .get_message(TOPIC.into(), 0, 0, 1)
            .await
            .unwrap()
            .messages
            .len(),
        1
    );
    assert_eq!(crate::crc::CHECKS.get(), 0);
    crate::crc::verify(&f.source.frames[0]).unwrap();
    assert_eq!(crate::crc::CHECKS.get(), 1);
    store.shutdown().await.unwrap();
}

#[test]
fn crc_skips_empty_bodies_like_local_recovery_and_rejects_short_frames() {
    let mut empty = frame(b"", 0).to_vec();
    empty[8] ^= 1;
    crate::crc::verify(&Bytes::from(empty)).unwrap();
    assert!(crate::crc::verify(&Bytes::from_static(b"short")).is_err());
}

#[tokio::test]
async fn tiered_idle_lag_observes_local_queues_without_counting_notifications() {
    let f = Fixture::new(2);
    f.source.max.store(7, SeqCst);
    let store = f.open().await;
    let marks = pull(&store).watermarks();
    for _ in 0..3 {
        marks.notify(TOPIC, 0, 2);
        marks.notify(TOPIC, 1, 4);
    }
    dispatched(&store, 6).await;
    let mut values = store.metrics().observable_values().dispatch_behind;
    values.sort_by_key(|value| value.queue_id);
    assert_eq!(values.len(), 2);
    for (value, expected) in values.iter().zip([(0, 5), (1, 3)]) {
        assert_eq!(value.topic, TOPIC);
        assert_eq!(value.file_type, "consume_queue");
        assert_eq!((value.queue_id, value.count), expected);
    }
    f.source.max.store(1, SeqCst);
    assert!(store
        .metrics()
        .observable_values()
        .dispatch_behind
        .iter()
        .all(|v| v.count == 0));
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn tiered_idle_releases_cache_and_reloads_on_first_read_then_appends() {
    let mut f = Fixture::new(2);
    f.source.max.store(4, SeqCst);
    f.config.read_ahead_cache_expire = Duration::from_secs(7200);
    let store = f.open().await;
    let files = &pull(&store).context.files;
    notify(&store, 4);
    dispatched(&store, 4).await;
    ordered(&store, 0, 4).await;
    assert!(files.read_ahead_cache.retained_bytes() > 0);
    let old = Arc::downgrade(&files.get(TOPIC, 0).unwrap());
    assert_eq!(f.config.flat_file_idle_evict, Duration::from_secs(1800));
    let now = Instant::now();
    files.evict_idle_at(now + Duration::from_secs(1799)).await;
    assert_eq!(files.flat_file_count(), 1);
    files.evict_idle_at(now + Duration::from_secs(1801)).await;
    assert_eq!(files.flat_file_count(), 0);
    assert!(old.upgrade().is_none());
    assert_eq!(files.read_ahead_cache.retained_bytes(), 0);
    let values = store.metrics().observable_values();
    assert_eq!(values.dispatch_behind[0].count, 0);
    assert_eq!(files.flat_file_count(), 0);
    ordered(&store, 0, 4).await;
    assert_eq!(files.flat_file_count(), 1);
    f.source.max.store(6, SeqCst);
    notify(&store, 6);
    dispatched(&store, 6).await;
    ordered(&store, 0, 6).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn tiered_idle_keeps_pending_uploads_and_releases_only_after_the_last_reader() {
    let mut f = Fixture::new(2);
    f.source.max.store(3, SeqCst);
    f.config.flat_file_idle_evict = Duration::from_millis(100);
    let store = f.open().await;
    let files = &pull(&store).context.files;
    notify(&store, 3);
    until(|| pull(&store).buffered_bytes() == 4 && store.metrics().messages_dispatch_total() == 2).await;
    tokio::time::pause();
    advance(Duration::from_millis(120)).await;
    files.evict_idle_at(Instant::now()).await;
    assert_eq!(files.flat_file_count(), 1);
    assert_eq!(pull(&store).buffered_bytes(), 4);
    f.source.max.store(4, SeqCst);
    notify(&store, 4);
    dispatched(&store, 4).await;
    let file = files.get(TOPIC, 0).unwrap();
    let (release, wait) = tokio::sync::oneshot::channel();
    let reader = tokio::spawn(async move {
        wait.await.unwrap();
        file.read_message_by_queue_offset(3).await.unwrap()
    });
    advance(Duration::from_millis(120)).await;
    files.evict_idle_at(Instant::now()).await;
    assert_eq!(files.flat_file_count(), 1);
    release.send(()).unwrap();
    assert_eq!(reader.await.unwrap(), Some(Bytes::from_static(&[3; 4])));
    advance(Duration::from_millis(120)).await;
    until(|| files.flat_file_count() == 0).await;
    tokio::time::resume();
    ordered(&store, 0, 4).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn tiered_idle_retention_trims_a_cold_queue_and_keeps_append_positions() {
    let mut f = Fixture::new(2);
    f.config.flat_file_idle_evict = Duration::from_millis(100);
    f.config.file_reserved_time = Duration::from_millis(100);
    f.config.commit_log_rolling_min_size = 8;
    f.source.max.store(4, SeqCst);
    let store = f.open().await;
    let files = &pull(&store).context.files;
    notify(&store, 4);
    dispatched(&store, 4).await;
    for cutoff in [2101, 4101] {
        tokio::time::pause();
        advance(Duration::from_millis(120)).await;
        until(|| files.flat_file_count() == 0).await;
        tokio::time::resume();
        files.cleanup_expired(cutoff).await.unwrap();
        tokio::time::pause();
        advance(Duration::from_millis(120)).await;
        until(|| files.flat_file_count() == 0).await;
        tokio::time::resume();
        if cutoff == 2101 {
            assert_eq!(store.consume_queue_min_offset(TOPIC, 0), Some(2));
            assert_eq!(store.earliest_message_timestamp(TOPIC, 0), Some(3000));
            ordered(&store, 2, 4).await;
        }
    }
    f.source.max.store(6, SeqCst);
    notify(&store, 6);
    dispatched(&store, 6).await;
    ordered(&store, 4, 6).await;
    assert_eq!(files.get(TOPIC, 0).unwrap().commit_log_append_offset(), 24);
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn tiered_idle_latency_uses_first_timestamp_once_per_successful_group_after_retry() {
    let mut f = Fixture::new(2);
    f.provider.at = 2;
    f.provider.fault = Fault::Fail;
    f.config.retry_backoff_initial = Duration::from_millis(10);
    let store = f.open().await;
    let files = &pull(&store).context.files;
    let before = rocketmq_runtime::common::time_utils::current_millis();
    tokio::time::pause();
    notify(&store, 4);
    until(|| pull(&store).watermarks().summary().backoff == 1).await;
    assert!(files.latency_samples.lock().is_empty());
    advance(Duration::from_millis(20)).await;
    dispatched(&store, 4).await;
    tokio::time::resume();
    let after = rocketmq_runtime::common::time_utils::current_millis();
    let samples = files.latency_samples.lock().clone();
    assert_eq!(samples.len(), 2);
    for ((stamp, latency), first) in samples.into_iter().zip([1000, 3000]) {
        assert_eq!(stamp, first);
        assert!((before..=after).contains(&(latency + first as u64)));
    }
    store.shutdown().await.unwrap();
}

#[cfg(feature = "serde")]
fn copy_lag_fixture(count: usize, delay: u64, bytes: u64, stamps: Vec<i64>) -> Fixture {
    let mut f = Fixture::new(count);
    let mut config = serde_json::to_value(&f.config).unwrap();
    config["copyLagMillis"] = delay.into();
    config["copyLagBytes"] = bytes.into();
    f.config = serde_json::from_value(config).unwrap();
    f.source.max.store(stamps.len() as i64, SeqCst);
    Arc::get_mut(&mut f.source).unwrap().stamps = stamps;
    f
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn copy_lag_wakes_without_another_notification_and_holds_no_buffers() {
    let now = rocketmq_runtime::common::time_utils::current_millis() as i64;
    let f = copy_lag_fixture(2, 1500, 0, vec![now; 2]);
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 2);
    until(|| f.reads() > 0).await;
    advance(Duration::from_secs(1)).await;
    assert_eq!(f.writes(), 0);
    assert_eq!(pull(&store).buffered_bytes(), 0);
    advance(Duration::from_millis(501)).await;
    dispatched(&store, 2).await;
    tokio::time::resume();
    ordered(&store, 0, 2).await;
    store.shutdown().await.unwrap();
}

#[cfg(feature = "serde")]
#[tokio::test]
async fn copy_lag_uploads_only_excess_queue_bytes_even_across_group_boundaries() {
    let now = rocketmq_runtime::common::time_utils::current_millis() as i64;
    // Each record is four bytes, separated by 4096 physical bytes. The
    // physical span includes other queues and is not this queue's backlog.
    let f = copy_lag_fixture(2, 60_000, 8, vec![now; 8]);
    f.source.max.store(6, SeqCst);
    let store = f.open().await;
    notify(&store, 6);
    until(|| f.reads() >= 5).await;
    assert_eq!(store.metrics().messages_dispatch_total(), 4);
    ordered(&store, 0, 4).await;
    f.source.max.store(8, SeqCst);
    notify(&store, 8);
    until(|| f.reads() >= 8).await;
    assert_eq!(store.metrics().messages_dispatch_total(), 6);
    ordered(&store, 0, 6).await;
    store.shutdown().await.unwrap();
    assert_eq!(store.metrics().messages_dispatch_total(), 6);
}

#[tokio::test]
async fn copy_lag_never_skips_a_young_head_and_flushes_the_eligible_prefix() {
    let now = rocketmq_runtime::common::time_utils::current_millis() as i64;
    let mut f = Fixture::new(16);
    f.config.copy_lag_millis = 1500;
    Arc::get_mut(&mut f.source).unwrap().stamps = vec![now - 2000, now, now - 3000];
    f.source.max.store(3, SeqCst);
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 3);
    dispatched(&store, 1).await;
    assert_eq!(f.reads(), 2);
    assert_eq!(pull(&store).buffered_bytes(), 0);
    advance(Duration::from_millis(1501)).await;
    dispatched(&store, 3).await;
    tokio::time::resume();
    ordered(&store, 0, 3).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn copy_lag_byte_override_counts_partial_pages_and_rechecks_early_notifications() {
    let now = rocketmq_runtime::common::time_utils::current_millis() as i64;
    let mut f = Fixture::new(8);
    f.config.copy_lag_millis = 60_000;
    f.config.copy_lag_bytes = 4099;
    Arc::get_mut(&mut f.source).unwrap().stamps = vec![now; 1026];
    f.source.max.store(1024, SeqCst);
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 1026);
    until(|| f.reads() > 0).await;
    assert_eq!(f.writes(), 0);
    // The CQ catches up after the notification. Five excess bytes release
    // exactly two four-byte frames, including the last partial record.
    f.source.max.store(1026, SeqCst);
    advance(Duration::from_millis(11)).await;
    dispatched(&store, 2).await;
    assert_eq!(pull(&store).buffered_bytes(), 0);
    tokio::time::resume();
    ordered(&store, 0, 2).await;
    store.shutdown().await.unwrap();
    assert_eq!(store.metrics().messages_dispatch_total(), 2);
}

#[tokio::test]
async fn copy_lag_zero_delay_keeps_normal_batching_even_for_future_timestamps() {
    for bytes in [0, 64] {
        let mut f = Fixture::new(2);
        f.config.copy_lag_bytes = bytes;
        Arc::get_mut(&mut f.source).unwrap().stamps = vec![i64::MAX; 2];
        let store = f.open().await;
        tokio::time::pause();
        notify(&store, 1);
        until(|| f.reads() == 1).await;
        assert_eq!(f.writes(), 0);
        assert_eq!(pull(&store).buffered_bytes(), 4);
        notify(&store, 2);
        dispatched(&store, 2).await;
        tokio::time::resume();
        assert_eq!(f.reads(), 2);
        assert_eq!(f.writes(), 2);
        ordered(&store, 0, 2).await;
        store.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn copy_lag_age_only_notifications_do_not_reread_the_waiting_head() {
    let now = rocketmq_runtime::common::time_utils::current_millis() as i64;
    let mut f = Fixture::new(8);
    f.config.copy_lag_millis = 1500;
    Arc::get_mut(&mut f.source).unwrap().stamps = vec![now; 8];
    let store = f.open().await;
    tokio::time::pause();
    for high in 1..=8 {
        let before = f.source.ranges.load(SeqCst);
        f.source.max.store(high, SeqCst);
        notify(&store, high);
        until(|| f.source.ranges.load(SeqCst) > before).await;
        assert_eq!(f.reads(), 1);
        assert_eq!(pull(&store).buffered_bytes(), 0);
    }
    assert_eq!(f.writes(), 0);
    advance(Duration::from_millis(1501)).await;
    dispatched(&store, 8).await;
    tokio::time::resume();
    ordered(&store, 0, 8).await;
    store.shutdown().await.unwrap();
}

fn history(bodies: &[&[u8]], stamps: Vec<i64>) -> Arc<Source> {
    let frames = bodies
        .iter()
        .enumerate()
        .map(|(i, body)| {
            let mut bytes = frame(body, 0).to_vec();
            bytes[20..28].copy_from_slice(&(i as i64).to_be_bytes());
            bytes[28..36].copy_from_slice(&(4096 * i as i64).to_be_bytes());
            bytes[56..64].copy_from_slice(&stamps[i].to_be_bytes());
            Bytes::from(bytes)
        })
        .collect();
    Arc::new(Source {
        frames,
        stamps,
        max: AtomicI64::new(bodies.len() as i64),
        ..Default::default()
    })
}

async fn check_lineage(replacements: &[&[u8]], stamps: Vec<i64>, common: i64) {
    let mut f = Fixture::new(1);
    f.source = history(&[b"old0", b"old1", b"old2"], vec![100, 200, 300]);
    let original = f.open().await;
    notify(&original, 3);
    dispatched(&original, 3).await;
    original.shutdown().await.unwrap();
    drop(original);
    let before = f.writes();
    f.source = history(replacements, stamps);
    let end = replacements.len() as i64;
    let reopened = f.build().with_local_source(Some(f.source.clone())).unwrap();
    reopened.load().await.unwrap();
    let file = pull(&reopened).context.files.get(TOPIC, 0).unwrap();
    assert_eq!(
        file.consume_queue_commit_offset(),
        common,
        "stale tail visible after recovery"
    );
    assert!(file.read_message_by_queue_offset(common).await.unwrap().is_none());
    reopened.start().await.unwrap();
    notify(&reopened, end);
    dispatched(&reopened, (end - common) as u64).await;
    let read = reopened.fetcher().get_message(TOPIC.into(), 0, 0, 10).await.unwrap();
    assert_eq!(read.max_offset, end);
    assert_eq!(read.messages.len(), replacements.len());
    for (msg, expected) in read.messages.iter().zip(&f.source.frames) {
        assert_eq!(msg.bytes, *expected);
    }
    reopened.shutdown().await.unwrap();
    if common == 3 {
        assert_eq!(before, f.writes(), "unchanged queue uploaded on restart");
    }
    drop(file);
    drop(reopened);
    let again = f.open().await;
    let file = pull(&again).context.files.get(TOPIC, 0).unwrap();
    assert_eq!(file.consume_queue_commit_offset(), end);
    for (offset, expected) in f.source.frames.iter().enumerate() {
        assert_eq!(
            file.read_message_by_queue_offset(offset as i64).await.unwrap().as_ref(),
            Some(expected)
        );
    }
    again.shutdown().await.unwrap();
}

#[tokio::test]
async fn lineage_replays_equal_size_replacements() {
    check_lineage(&[b"old0", b"new1", b"new2"], vec![100, 400, 500], 1).await;
}

#[tokio::test]
async fn lineage_replays_different_size_replacements() {
    check_lineage(&[b"old0", b"longer1", b"new"], vec![100, 200, 300], 1).await;
}

#[tokio::test]
async fn lineage_replaces_the_entire_queue_with_matching_offsets_sizes_and_timestamps() {
    check_lineage(&[b"new0", b"new1", b"new2"], vec![100, 200, 300], 0).await;
}

#[tokio::test]
async fn lineage_hides_truncated_tail_without_further_writes() {
    check_lineage(&[b"old0"], vec![100], 1).await;
}

#[tokio::test]
async fn lineage_does_not_upload_matching_queue_on_restart() {
    check_lineage(&[b"old0", b"old1", b"old2"], vec![100, 200, 300], 3).await;
}

#[tokio::test]
async fn lineage_role_change_rechecks_cached_history_and_preserves_displaced_objects_until_expiry() {
    let mut f = Fixture::new(1);
    f.config.consume_queue_segment_size = 20;
    f.source = history(&[b"old0", b"old1", b"old2"], vec![100, 200, 300]);
    let store = f.open().await;
    notify(&store, 3);
    dispatched(&store, 3).await;
    let dispatcher = pull(&store);
    let file = dispatcher.context.files.get(TOPIC, 0).unwrap();
    let old = file.read_consume_queue_unit(1).await.unwrap().unwrap();
    let cached = store.fetcher().get_message(TOPIC.into(), 0, 1, 1).await.unwrap();
    assert_eq!(cached.messages[0].bytes, f.source.frames[1]);
    let before = f
        .provider
        .list(StoreOperation::Read, format!("{TOPIC}/0/"))
        .await
        .unwrap();
    f.source.max.store(1, SeqCst);
    dispatcher.local_history_changed(None);
    let stale = store.fetcher().get_message(TOPIC.into(), 0, 1, 1).await.unwrap();
    assert!(stale.messages.is_empty());
    until(|| dispatcher.lineage_repairs() == 1).await;
    assert_eq!(store.metrics().event_total(TieredStoreEvent::LineageRepair), 1);
    assert!(file
        .read_commit_log(old.commit_log_offset as u64, old.size as usize)
        .await
        .unwrap()
        .is_none());
    f.source.max.store(3, SeqCst);
    notify(&store, 3);
    dispatched(&store, 5).await;
    let paths = f
        .provider
        .list(StoreOperation::Read, format!("{TOPIC}/0/"))
        .await
        .unwrap();
    assert!(paths.len() > before.len());
    assert!(before.iter().all(|p| paths.contains(p)));
    assert!(
        file.read_consume_queue_unit(1)
            .await
            .unwrap()
            .unwrap()
            .commit_log_offset
            > old.commit_log_offset
    );
    store.shutdown().await.unwrap();
    drop(file);
    drop(store);
    let reopened = f.open().await;
    let file = pull(&reopened).context.files.get(TOPIC, 0).unwrap();
    assert_eq!(pull(&reopened).lineage_repairs(), 0);
    assert_eq!(
        file.read_message_by_queue_offset(1).await.unwrap().unwrap(),
        f.source.frames[1]
    );
    assert!(file
        .read_commit_log(old.commit_log_offset as u64, old.size as usize)
        .await
        .unwrap()
        .is_none());
    file.cleanup_expired(i64::MAX).await.unwrap();
    assert!(f
        .provider
        .list(StoreOperation::Read, format!("{TOPIC}/0/"))
        .await
        .unwrap()
        .is_empty());
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn lineage_waits_for_durable_confirmed_end_without_a_second_notification() {
    let mut f = Fixture::new(2);
    f.config.group_commit_timeout = Duration::from_millis(20);
    Arc::get_mut(&mut f.source).unwrap().limit = Some(AtomicI64::new(3));
    let limit = f.source.limit.as_ref().unwrap();
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 2);
    until(|| f.source.ranges.load(SeqCst) != 0).await;
    assert_eq!(f.reads(), 0);
    limit.store(4, SeqCst);
    advance(Duration::from_millis(11)).await;
    until(|| f.reads() == 1).await;
    assert_eq!(f.writes(), 0);
    advance(Duration::from_millis(21)).await;
    dispatched(&store, 1).await;
    assert_eq!(f.reads(), 1);
    limit.store(4099, SeqCst);
    advance(Duration::from_millis(81)).await;
    assert_eq!(store.metrics().messages_dispatch_total(), 1);
    limit.store(4100, SeqCst);
    advance(Duration::from_millis(81)).await;
    until(|| f.reads() == 2).await;
    tokio::time::resume();
    store.shutdown().await.unwrap();
    assert_eq!(store.metrics().messages_dispatch_total(), 2);
}

#[tokio::test]
async fn topic_switch_retain_preserves_prior_reads_and_skips_disabled_interval_after_restart() {
    use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy::*;
    let f = Fixture::new(1);
    let store = f.open().await;
    let dispatcher = pull(&store);
    notify(&store, 2);
    dispatched(&store, 2).await;
    let writes = f.writes();
    dispatcher.set_topic_policy(TOPIC, Retain);
    notify(&store, 5);
    assert!(dispatcher.watermarks().state(TOPIC, 0).is_none());
    ordered(&store, 0, 2).await;
    dispatcher.watermarks().notify("another", 0, 1);
    dispatched(&store, 3).await;
    assert_eq!(f.writes(), writes + 2);
    dispatcher.set_topic_policy(TOPIC, Enabled);
    notify(&store, 6);
    dispatched(&store, 4).await;
    let file = dispatcher.context.files.get(TOPIC, 0).unwrap();
    for i in 2..5 {
        assert!(file.read_message_by_queue_offset(i).await.unwrap().is_none());
    }
    ordered(&store, 5, 6).await;
    assert_eq!(
        dispatcher.context.files.metadata_store.queue_gap_summary(TOPIC, 0),
        (1, 5)
    );
    store.shutdown().await.unwrap();
    drop(store);
    let reopened = f.open().await;
    notify(&reopened, 7);
    dispatched(&reopened, 1).await;
    ordered(&reopened, 0, 2).await;
    ordered(&reopened, 5, 7).await;
    reopened.shutdown().await.unwrap();
}

#[tokio::test]
async fn topic_switch_delete_uses_the_existing_purge_and_resumes_beyond_old_local_head() {
    use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy::*;
    let f = Fixture::new(1);
    let store = f.open().await;
    store.topic_deletions().bind_source(|| 8192);
    notify(&store, 2);
    dispatched(&store, 2).await;
    let dispatcher = pull(&store);
    dispatcher.set_topic_policy(TOPIC, Delete);
    notify(&store, 5);
    until(|| !store.topic_deletions().pending(TOPIC)).await;
    assert!(store.consume_queue_min_offset(TOPIC, 0).is_none());
    assert!(f
        .provider
        .list(StoreOperation::Read, format!("{TOPIC}/"))
        .await
        .unwrap()
        .is_empty());
    dispatcher.set_topic_policy(TOPIC, Enabled);
    notify(&store, 6);
    dispatched(&store, 3).await;
    assert_eq!(store.consume_queue_min_offset(TOPIC, 0), Some(5));
    ordered(&store, 5, 6).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn topic_switch_disabled_never_flushes_a_partial_group_even_during_shutdown() {
    use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy::*;
    let f = Fixture::new(8);
    let store = f.open().await;
    notify(&store, 2);
    until(|| pull(&store).buffered_bytes() == 8).await;
    pull(&store).set_topic_policy(TOPIC, Retain);
    until(|| pull(&store).buffered_bytes() == 0).await;
    notify(&store, 35);
    pull(&store).set_topic_policy("off", Retain);
    pull(&store).watermarks().notify("off", 0, 35);
    assert!(pull(&store)
        .checkpointed_queues()
        .await
        .unwrap()
        .iter()
        .all(|q| q.topic != "off"));
    store.shutdown().await.unwrap();
    assert_eq!(f.writes(), 0);
    assert_eq!(f.reads(), 2);
}

#[tokio::test]
async fn topic_switch_late_cq_publication_does_not_replay_disabled_writes() {
    use rocketmq_model::common::attribute::topic_attributes::TieredTopicPolicy::*;
    let f = Fixture::new(1);
    let store = f.open().await;
    let dispatcher = pull(&store);
    store.topic_deletions().bind_source(|| 2 * 4096);
    dispatcher.set_topic_policy(TOPIC, Retain);
    dispatcher.set_topic_policy(TOPIC, Enabled);
    // The CQ publishes the two old records and one new record together.
    notify(&store, 3);
    until(|| f.reads() != 0).await;
    until(|| store.metrics().messages_dispatch_total() >= 1).await;
    let file = dispatcher.context.files.get(TOPIC, 0).unwrap();
    assert!(file.read_message_by_queue_offset(0).await.unwrap().is_none());
    assert!(file.read_message_by_queue_offset(1).await.unwrap().is_none());
    ordered(&store, 2, 3).await;
    store.shutdown().await.unwrap();
    assert_eq!(f.reads(), 1);
}

async fn start_replica(f: &Fixture) -> TieredStore<Provider> {
    let store = f.build().with_local_source(Some(f.source.clone())).unwrap();
    pull(&store).set_master(false);
    store.load().await.unwrap();
    store.start().await.unwrap();
    store
}

#[tokio::test]
async fn role_replica_does_not_adopt_or_delete_the_masters_files() {
    let primary = Fixture::new(2);
    primary.source.max.store(2, SeqCst);
    let master = primary.open().await;
    notify(&master, 2);
    dispatched(&master, 2).await;
    let mut standby = Fixture::new(2);
    standby.provider.inner = primary.provider.inner.clone();
    standby.source.max.store(2, SeqCst);
    let replica = start_replica(&standby).await;
    notify(&replica, 2);
    assert_eq!(replica.consume_queue_min_offset(TOPIC, 0), None);
    let page = replica.fetcher().get_message(TOPIC.into(), 0, 0, 2).await.unwrap();
    assert!(page.messages.is_empty());
    replica.topic_deletions().bind_source(|| 8192);
    replica.request_topic_deletion(TOPIC);
    tokio::time::pause();
    advance(Duration::from_secs(1)).await;
    tokio::time::resume();
    assert!(replica.topic_deletions().pending(TOPIC));
    assert_eq!(standby.reads(), 0);
    assert_eq!(standby.writes(), 0);
    assert!(!pull(&replica).holds_wal_pin());
    ordered(&master, 0, 2).await;

    // Hand off a fresh queue on the same provider to the other broker.
    pull(&master).set_master(false);
    until(|| !pull(&master).holds_wal_pin()).await;
    let previous = primary.writes();
    pull(&replica).set_master(true);
    for store in [&master, &replica] {
        pull(store).watermarks().notify("Returns", 0, 2);
    }
    dispatched(&replica, 2).await;
    until(|| !replica.topic_deletions().pending(TOPIC)).await;
    assert_eq!(standby.writes(), 2);
    assert_eq!(primary.writes(), previous);
    assert_eq!(master.metrics().messages_dispatch_total(), 2);
    replica.shutdown().await.unwrap();
    master.shutdown().await.unwrap();
}

#[tokio::test]
async fn role_first_promotion_uses_the_two_minute_offset_and_keeps_replica_notifications() {
    let f = Fixture::new(2);
    f.source.max.store(7, SeqCst);
    f.source.start.store(5, SeqCst);
    let store = start_replica(&f).await;
    notify(&store, 7);
    let dispatcher = pull(&store);
    assert!(dispatcher.checkpointed_queues().await.unwrap().is_empty());
    assert!(!f.dir.path().join("config/tieredStoreMetadata.json").exists());
    dispatcher.set_master(true);
    dispatched(&store, 2).await;
    dispatcher.set_master(false);
    until(|| !dispatcher.holds_wal_pin()).await;
    assert_eq!(f.snapshot()["queues"]["Orders@0"]["consume_queue_end"], 7);
    ordered(&store, 5, 7).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn role_repeated_handoffs_wait_for_inflight_commit_and_never_duplicate_a_group() {
    let mut f = Fixture::new(2);
    f.provider.at = 1;
    f.provider.fault = Fault::Stall;
    f.source.max.store(2, SeqCst);
    let store = f.open().await;
    notify(&store, 2);
    until(|| f.writes() == 1).await;
    let dispatcher = pull(&store);
    dispatcher.set_master(false);
    assert!(dispatcher.holds_wal_pin());
    f.source.max.store(4, SeqCst);
    notify(&store, 4);
    for _ in 0..10 {
        dispatcher.set_master(true);
        dispatcher.set_master(false);
        tokio::task::yield_now().await;
    }
    assert_eq!((f.reads(), f.writes()), (2, 1));
    f.provider.resume.notify_one();
    until(|| !dispatcher.holds_wal_pin()).await;
    assert_eq!((f.reads(), f.writes()), (2, 2));
    assert_eq!(f.snapshot()["queues"]["Orders@0"]["consume_queue_end"], 2);
    for end in (4..=12).step_by(2) {
        f.source.max.store(end, SeqCst);
        notify(&store, end);
        dispatcher.set_master(true);
        dispatcher.set_master(true);
        dispatched(&store, end as u64).await;
        dispatcher.set_master(false);
        dispatcher.set_master(false);
        until(|| !dispatcher.holds_wal_pin()).await;
        assert_eq!(f.writes(), end as usize);
    }
    ordered(&store, 0, 12).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn role_demotion_deadline_releases_the_pin_and_promotion_replays_a_stalled_group() {
    let mut f = Fixture::new(2);
    f.config.shutdown_drain_timeout = Duration::from_millis(50);
    f.provider.at = 1;
    f.provider.fault = Fault::Stall;
    f.source.max.store(2, SeqCst);
    let store = f.open().await;
    notify(&store, 2);
    until(|| f.writes() == 1).await;
    let dispatcher = pull(&store);
    let start = Instant::now();
    dispatcher.set_master(false);
    until(|| !dispatcher.holds_wal_pin()).await;
    assert!(start.elapsed() >= f.config.shutdown_drain_timeout);
    assert!(dispatcher.shutdown_report().deferred);
    assert_eq!(dispatcher.buffered_bytes(), 0);
    dispatcher.set_master(true);
    dispatched(&store, 2).await;
    ordered(&store, 0, 2).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn gt2_confirmation_wait_does_not_rescan_an_ineligible_page() {
    let mut f = Fixture::new(64);
    f.source.max.store(64, SeqCst);
    Arc::get_mut(&mut f.source).unwrap().limit = Some(AtomicI64::new(3));
    let limit = f.source.limit.as_ref().unwrap();
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 32);
    until(|| f.source.units.load(SeqCst) >= 32).await;
    for end in 33..=64 {
        notify(&store, end);
        tokio::task::yield_now().await;
    }
    for _ in 0..4 {
        advance(Duration::from_millis(11)).await;
        tokio::task::yield_now().await;
    }
    assert_eq!((f.reads(), f.writes()), (0, 0));
    assert_eq!(f.source.units.load(SeqCst), 32, "only the initial CQ page is needed");
    limit.store(i64::MAX, SeqCst);
    advance(Duration::from_millis(81)).await;
    tokio::time::resume();
    dispatched(&store, 64).await;
    ordered(&store, 0, 64).await;
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn gt2_confirmation_wait_preserves_the_deadline_and_rechecks_local_retention() {
    let mut f = Fixture::new(4);
    f.source.max.store(4, SeqCst);
    f.config.group_commit_timeout = Duration::from_millis(30);
    Arc::get_mut(&mut f.source).unwrap().limit = Some(AtomicI64::new(4));
    let limit = f.source.limit.as_ref().unwrap();
    let store = f.open().await;
    tokio::time::pause();
    notify(&store, 4);
    until(|| f.reads() == 1).await;
    for _ in 0..4 {
        advance(Duration::from_millis(11)).await;
        tokio::task::yield_now().await;
    }
    dispatched(&store, 1).await;
    assert_eq!(f.source.units.load(SeqCst), 4, "do not reread the unconfirmed tail");
    f.source.min.store(2, SeqCst);
    limit.store(i64::MAX, SeqCst);
    // The pause grows to 80 ms while the same unconfirmed head keeps failing.
    advance(Duration::from_millis(81)).await;
    tokio::time::resume();
    dispatched(&store, 3).await;
    let gap = store.fetcher().get_message(TOPIC.into(), 0, 1, 1).await.unwrap();
    assert!(gap.messages.is_empty());
    assert_eq!(gap.next_begin_offset, 2);
    ordered(&store, 2, 4).await;
    store.shutdown().await.unwrap();
}
