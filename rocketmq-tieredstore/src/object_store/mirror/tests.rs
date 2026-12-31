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

use bytes::Bytes;
use rocketmq_store_api::StoreError;
use std::time::Duration;
use tokio::time::Instant;

use super::*;
use crate::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueRange};
use crate::object_store::backend::{Fault, MemoryObjectBackend, Operation};
use crate::object_store::policy::ScopeAction;

struct Local(u64);

impl LocalQueueSource for Local {
    fn queue_range(&self, _: &str, id: i32) -> Option<LocalQueueRange> {
        (id == 2).then_some(LocalQueueRange {
            min_offset: 800,
            max_offset: 801,
        })
    }
    fn read_units(&self, _: &str, _: i32, from: i64, _: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        Ok(if from == 800 {
            vec![LocalCqUnit {
                queue_offset: 800,
                commit_log_offset: 7_000_000,
                size: 128,
                tags_code: 112785,
            }]
        } else {
            vec![]
        })
    }
    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        let frame = include_bytes!("../../../tests/fixtures/java_v1/data/local.bin");
        Ok(Some(LocalMessage {
            unit: *unit,
            store_timestamp: 1_700_000_000_000,
            keys: None,
            uniq_key: None,
            bytes: Bytes::from_static(&frame[..128]),
        }))
    }
    fn upload_limit(&self) -> i64 {
        self.0 as i64
    }
    fn offset_by_time(&self, _: &str, _: i32, _: i64) -> i64 {
        800
    }
}

fn config(epoch: u64) -> ObjectStorageConfig {
    ObjectStorageConfig {
        cleanup: Default::default(),
        s3: None,
        backfill: Default::default(),
        topics: BTreeMap::from([("Orders".to_owned(), TopicBinding { topic_id: 9, queues: 3 })]),
        writer_epoch: epoch,
        source_epoch: 1,
        policy_epoch: 1,
        data_scope: DataScope::JavaCompatible,
        rules: ScopeRules::new(),
    }
}

fn mirror(backend: MemoryObjectBackend, epoch: u64) -> ObjectMirror<MemoryObjectBackend> {
    ObjectMirror::new(
        backend,
        "east",
        "broker-a",
        config(epoch),
        ChunkConfig {
            target_size: 1,
            index_enabled: false,
            ..Default::default()
        },
    )
    .unwrap()
}

fn request(epoch: u64) -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(5), 1, epoch)
}

#[tokio::test(start_paused = true)]
async fn ten_minutes_of_failed_swaps_do_not_release_the_local_record() {
    let backend = MemoryObjectBackend::default();
    let mut mirror = mirror(backend.clone(), 1);
    let status = mirror.status();
    let local = Local(7_000_128);
    for i in 0..3 {
        mirror.pump(&request(1), &Local(7_000_127), i, 0).await.unwrap();
    }
    assert!(status.ready());
    assert_eq!(status.protected_offset(&local, "Orders", 2), Some(7_000_000));
    for minute in 0..10 {
        backend.inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
        assert!(mirror.pump(&request(1), &local, 2, minute * 60_000).await.is_err());
        assert_eq!(status.progress("Orders", 2).unwrap().next, 800);
        assert_eq!(status.protected_offset(&local, "Orders", 2), Some(7_000_000));
        assert!(!status.ready());
        tokio::time::advance(Duration::from_secs(60)).await;
    }
    mirror.pump(&request(1), &local, 2, 600_000).await.unwrap();
    assert!(status.ready());
    assert_eq!(status.progress("Orders", 2).unwrap().next, 801);
    assert_eq!(status.protected_offset(&local, "Orders", 2), None);
}

#[tokio::test]
async fn restart_reconciles_from_remote_and_rejects_the_superseded_term() {
    let backend = MemoryObjectBackend::default();
    let mut first = mirror(backend.clone(), 1);
    let mut second = mirror(backend, 2);
    let local = Local(7_000_128);
    first.pump(&request(1), &local, 2, 0).await.unwrap();
    second.pump(&request(2), &local, 2, 1).await.unwrap();
    assert_eq!(second.status().progress("Orders", 2).unwrap().source_end, 7_000_128);
    first.discard_buffers();
    assert_eq!(first.pump(&request(1), &local, 2, 2).await, Err(MirrorError::Fenced));
    assert_eq!(first.status().protected_offset(&local, "Orders", 2), Some(0));
    second.status().retire("Orders");
    assert!(!second.status().permits_read("Orders"));
    assert_eq!(second.pump(&request(2), &local, 2, 3).await, Err(MirrorError::Fenced));
}

#[tokio::test]
async fn a_restart_with_the_same_epoch_continues_the_copy_and_releases_the_log() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("writers.json");
    let backend = MemoryObjectBackend::default();
    for start in 0..3 {
        let writer = WriterIdentity::open(&file).await.unwrap();
        let mut mirror = mirror(backend.clone(), 1).with_writer(writer);
        // The record becomes durable, and thus uploadable, after the first start.
        let local = Local(if start == 0 { 7_000_127 } else { 7_000_128 });
        for slot in 0..3 {
            mirror.pump(&request(1), &local, slot, 0).await.unwrap();
        }
        let status = mirror.status();
        assert!(status.ready());
        assert_eq!(status.progress("Orders", 2).unwrap().next, 800 + u64::from(start > 0));
        assert_eq!(status.protected_offset(&local, "Orders", 2).is_some(), start == 0);
    }
}

#[tokio::test]
async fn queues_without_a_binding_are_reported_and_do_not_keep_the_log() {
    let mut mirror = mirror(MemoryObjectBackend::default(), 1);
    let status = mirror.status();
    let local = Local(7_000_128);
    assert_eq!(status.protected_offset(&local, "Orders", 2), Some(0));
    for slot in 0..3 {
        mirror.pump(&request(1), &local, slot, 0).await.unwrap();
    }
    // The last queue was added to the topic after the binding.
    let unbound = [("Other", 0), ("%RETRY%group", 0), ("%DLQ%group", 0), ("Orders", 3)];
    let all = [("Orders", 2), ("SCHEDULE_TOPIC_XXXX", 0)].into_iter().chain(unbound);
    status.observe_inventory(all);
    for (topic, id) in unbound {
        assert_eq!(status.protected_offset(&local, topic, id), None, "{topic}");
    }
    assert_eq!(status.unbound_queues(), 4);
    assert_ne!(status.coverage(&local).missing, 0);
    assert!(status.ready());
    status.observe_inventory([("Orders", 2)].into_iter());
    assert_eq!(status.unbound_queues(), 0);
}

#[test]
fn archive_rules_and_source_identity_fail_closed() {
    let mut c = config(1);
    c.data_scope = DataScope::RuleBased;
    c.rules.insert("Orders".to_owned(), ScopeAction::ArchiveOnly);
    let status = ObjectMirror::new(
        MemoryObjectBackend::default(),
        "east",
        "broker-a",
        c.clone(),
        ChunkConfig::default(),
    )
    .unwrap()
    .status();
    assert!(!status.permits_read("Orders"));
    assert!(!status.permits_read("Other"));
    assert_eq!(status.protected_offset(&Local(0), "Orders", 2), Some(0));
    c.topics
        .insert("Other".to_owned(), TopicBinding { topic_id: 9, queues: 1 });
    assert!(ObjectMirror::new(
        MemoryObjectBackend::default(),
        "east",
        "broker-a",
        c,
        ChunkConfig::default()
    )
    .is_err());
}

#[tokio::test(start_paused = true)]
async fn retire_cancels_an_inflight_acquisition_before_any_source_copy() {
    let backend = MemoryObjectBackend::default();
    backend.inject(Operation::Head, Fault::Stall);
    let mut mirror = mirror(backend, 1);
    let status = mirror.status();
    let context = request(1);
    let local = Local(7_000_128);
    let pending = mirror.pump(&context, &local, 2, 0);
    tokio::pin!(pending);
    tokio::select! {
        biased;
        _=&mut pending=>panic!("injected HEAD should still be waiting"),
        ()=tokio::task::yield_now()=>{}
    }
    status.retire("Orders");
    assert_eq!(pending.await, Err(MirrorError::Fenced));
    assert!(status.progress("Orders", 2).is_none());
    // A topic that is created again under this name needs a new ID first.
    assert_eq!(status.protected_offset(&local, "Orders", 2), None);
}

#[tokio::test(start_paused = true)]
async fn maintenance_uses_the_owner_lane_and_does_not_resurrect_expired_history() {
    let backend = MemoryObjectBackend::default();
    let mut mirror = mirror(backend, 1);
    mirror.config.cleanup.retention_ms = Some(1);
    mirror.config.cleanup.interval_ms = 10;
    let local = Local(7_000_128);
    let now = 1_700_000_001_000;
    mirror.pump(&request(1), &local, 2, now).await.unwrap();
    assert_eq!(mirror.status().progress("Orders", 2).unwrap().next, 801);
    tokio::time::advance(Duration::from_secs(1)).await;
    mirror.pump(&request(1), &local, 2, now).await.unwrap();
    assert_eq!(mirror.status().progress("Orders", 2).unwrap().first, 801);
    tokio::time::advance(super::super::reader::MAX_READER_LIFETIME).await;
    mirror.pump(&request(1), &local, 2, now).await.unwrap();
    let progress = mirror.status().progress("Orders", 2).unwrap();
    assert_eq!((progress.first, progress.next), (801, 801));
    assert_eq!(progress.target.unwrap().retention_floor, Some(801));
    assert_eq!(mirror.status().protected_offset(&local, "Orders", 2), None);
}

#[tokio::test(start_paused = true)]
async fn retired_incarnation_cleanup_requires_explicit_opt_in() {
    let backend = MemoryObjectBackend::default();
    let mut mirror = mirror(backend, 1);
    let local = Local(7_000_128);
    mirror.pump(&request(1), &local, 2, 100).await.unwrap();
    mirror.status().retire("Orders");
    assert_eq!(mirror.pump(&request(1), &local, 2, 100).await, Err(MirrorError::Fenced));
    mirror.config.cleanup.delete_retired = true;
    mirror.pump(&request(1), &local, 2, 100).await.unwrap();
    tokio::time::advance(super::super::reader::MAX_READER_LIFETIME).await;
    mirror.pump(&request(1), &local, 2, 100).await.unwrap();
    let queue = QueueId::new("east", "broker-a", 9, 2).unwrap();
    let cache = mirror.store.rebuild(&request(1), &[queue]).await.unwrap();
    let view = cache.get(queue).unwrap();
    assert!(view.deletion().is_none());
    assert!(view.checkpoint().manifests.is_empty());
}

#[tokio::test(start_paused = true)]
async fn takeover_resumes_an_interrupted_sweep_before_upgrading_policy() {
    use super::super::cleanup::{CleanupWorker, GcConfig};
    use super::super::reader::MAX_READER_LIFETIME;
    use super::super::{ObjectKind, ObjectRef};

    let backend = MemoryObjectBackend::default();
    let mut old = mirror(backend.clone(), 1);
    let local = Local(7_000_128);
    let queue = QueueId::new("east", "broker-a", 9, 2).unwrap();
    let lane = ("Orders".to_owned(), 2);
    let mut owner = old
        .acquire(&request(1), &lane, queue, &local, 0)
        .await
        .unwrap()
        .into_session();
    let unused = Bytes::from_static(b"orphan");
    let key = ObjectRef::new(ObjectKind::CommitLog, 0, 6, &unused)
        .unwrap()
        .key(queue, 1);
    backend.put_if_absent(&request(1), &key, unused).await.unwrap();
    let mut worker = CleanupWorker::default();
    let gc = GcConfig {
        dry_run: false,
        grace_ms: MAX_READER_LIFETIME.as_millis() as u64,
        ..GcConfig::default()
    };
    worker.sweep(&request(1), &mut owner, &gc, &[]).await.unwrap();
    tokio::time::advance(MAX_READER_LIFETIME).await;
    backend.inject(Operation::DeleteBatch, Fault::TimeoutBefore);
    assert!(worker.sweep(&request(1), &mut owner, &gc, &[]).await.is_err());
    assert!(owner.publication().deletion().is_some());

    let mut takeover = mirror(backend, 2);
    takeover.config.policy_epoch = 2;
    assert_eq!(
        takeover.pump(&request(2), &local, 2, 1).await,
        Err(MirrorError::Unavailable)
    );
    tokio::time::advance(MAX_READER_LIFETIME).await;
    takeover.pump(&request(2), &local, 2, 2).await.unwrap();
    let cache = takeover.store.rebuild(&request(2), &[queue]).await.unwrap();
    let current = cache.get(queue).unwrap();
    assert!(current.deletion().is_none());
    assert_eq!(current.checkpoint().policy_epoch, 2);
    assert_eq!(current.checkpoint().visible_queue_offset, 801);
}

/// Queues that receive records while the mirror runs. All are durable.
struct Growing(Vec<std::sync::atomic::AtomicU64>);

impl Growing {
    fn new(queues: usize) -> Self {
        Self((0..queues).map(|_| Default::default()).collect())
    }

    fn append(&self, id: usize, count: u64) {
        self.0[id].fetch_add(count, std::sync::atomic::Ordering::Relaxed);
    }

    fn end(&self, id: i32) -> i64 {
        self.0[id as usize].load(std::sync::atomic::Ordering::Relaxed) as i64
    }
}

impl LocalQueueSource for Growing {
    fn queue_range(&self, _: &str, id: i32) -> Option<LocalQueueRange> {
        Some(LocalQueueRange {
            min_offset: 0,
            max_offset: self.end(id),
        })
    }
    fn read_units(&self, _: &str, id: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        let stride = 128 * self.0.len() as i64;
        Ok((from..self.end(id))
            .take(count)
            .map(|n| LocalCqUnit {
                queue_offset: n,
                commit_log_offset: n * stride + 128 * i64::from(id),
                size: 128,
                tags_code: 112785,
            })
            .collect())
    }
    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        let id = (unit.commit_log_offset / 128 % self.0.len() as i64) as i32;
        let mut frame = include_bytes!("../../../tests/fixtures/java_v1/data/local.bin")[..128].to_vec();
        frame[12..16].copy_from_slice(&id.to_be_bytes());
        frame[20..28].copy_from_slice(&unit.queue_offset.to_be_bytes());
        frame[28..36].copy_from_slice(&unit.commit_log_offset.to_be_bytes());
        Ok(Some(LocalMessage {
            unit: *unit,
            store_timestamp: 1_700_000_000_000,
            keys: None,
            uniq_key: None,
            bytes: Bytes::from(frame),
        }))
    }
    fn upload_limit(&self) -> i64 {
        i64::MAX
    }
    fn offset_by_time(&self, _: &str, _: i32, _: i64) -> i64 {
        0
    }
}

fn growing_mirror(backend: MemoryObjectBackend, queues: u32, chunk: ChunkConfig) -> ObjectMirror<MemoryObjectBackend> {
    let mut config = config(1);
    config.topics.get_mut("Orders").unwrap().queues = queues;
    ObjectMirror::new(backend, "east", "broker-a", config, chunk).unwrap()
}

/// One round over every queue, as the Broker task drives it.
async fn round(mirror: &mut ObjectMirror<MemoryObjectBackend>, source: &Growing, now: u64) {
    for slot in 0..mirror.queue_count() {
        mirror.pump(&request(1), source, slot, now).await.unwrap();
    }
}

async fn chunk_count(mirror: &ObjectMirror<MemoryObjectBackend>, id: i32) -> usize {
    let queue = QueueId::new("east", "broker-a", 9, id).unwrap();
    let cache = mirror.store.rebuild(&request(1), &[queue]).await.unwrap();
    let publication = cache.get(queue).unwrap();
    mirror.store.manifests(&request(1), publication).await.unwrap().len()
}

#[tokio::test(start_paused = true)]
async fn every_queue_fills_its_chunk_until_the_delay_even_with_many_queues() {
    let source = Growing::new(8);
    let chunk = ChunkConfig {
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut mirror = growing_mirror(MemoryObjectBackend::default(), 8, chunk);
    round(&mut mirror, &source, 0).await;
    // 25 seconds of steady writes stay below both the size and the delay limit.
    for _ in 0..100 {
        for id in 0..8 {
            source.append(id, 1);
        }
        round(&mut mirror, &source, 0).await;
        tokio::time::advance(Duration::from_millis(250)).await;
    }
    for id in 0..8 {
        assert_eq!(chunk_count(&mirror, id).await, 0, "queue {id}");
    }
    tokio::time::advance(Duration::from_secs(5)).await;
    round(&mut mirror, &source, 0).await;
    for id in 0..8 {
        assert_eq!(chunk_count(&mirror, id).await, 1, "queue {id}");
        assert_eq!(mirror.status().progress("Orders", id).unwrap().next, 100);
    }
}

#[tokio::test(start_paused = true)]
async fn partial_chunks_of_all_queues_share_one_memory_limit() {
    let source = Growing::new(64);
    let chunk = ChunkConfig {
        target_size: 10 * 128,
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut mirror = growing_mirror(MemoryObjectBackend::default(), 64, chunk);
    round(&mut mirror, &source, 0).await;
    for id in 0..64 {
        source.append(id, 5);
    }
    round(&mut mirror, &source, 0).await;
    let held: usize = mirror.active.values().map(ChunkUploader::buffered_bytes).sum();
    assert!(held > 0 && held <= 4 * chunk.target_size, "{held} bytes");
    assert_eq!(held, mirror.buffered);
    mirror.discard_buffers();
    assert_eq!(mirror.buffered, 0);
}

#[tokio::test(start_paused = true)]
async fn retention_also_runs_on_a_queue_that_never_stops_receiving() {
    let source = Growing::new(1);
    // No round ends with a full chunk by accident for a long time.
    let chunk = ChunkConfig {
        target_size: 1001 * 128,
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut mirror = growing_mirror(MemoryObjectBackend::default(), 1, chunk);
    mirror.config.cleanup.retention_ms = Some(1);
    mirror.config.cleanup.interval_ms = 1000;
    let now = 1_800_000_000_000;
    round(&mut mirror, &source, now).await;
    for _ in 0..200 {
        source.append(0, 250);
        round(&mut mirror, &source, now).await;
        tokio::time::advance(Duration::from_millis(250)).await;
    }
    let progress = mirror.status().progress("Orders", 0).unwrap();
    assert!(progress.next > 40_000, "{progress:?}");
    assert!(progress.first > 0, "{progress:?}");
    assert!(mirror.active.values().any(|lane| lane.deadline().is_some()));
}

#[tokio::test(start_paused = true)]
async fn a_backlog_is_limited_by_bytes_instead_of_a_record_count() {
    // 6.4 MB, less than the credit of a single round for live records.
    const RECORDS: u64 = 50_000;
    let chunk = ChunkConfig {
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let lane = ("Orders".to_owned(), 0);
    let live = Growing::new(1);
    let mut mirror = growing_mirror(MemoryObjectBackend::default(), 1, chunk);
    round(&mut mirror, &live, 0).await;
    live.append(0, RECORDS);
    round(&mut mirror, &live, 0).await;
    assert_eq!(mirror.active[&lane].next_queue_offset(), RECORDS);

    // History has the smaller share, so it needs a second round.
    let history = Growing::new(1);
    history.append(0, RECORDS);
    let mut mirror = growing_mirror(MemoryObjectBackend::default(), 1, chunk);
    round(&mut mirror, &history, 0).await;
    round(&mut mirror, &history, 0).await;
    let progress = mirror.status().progress("Orders", 0).unwrap();
    assert_eq!((progress.first, progress.next), (0, RECORDS));
    assert_eq!(chunk_count(&mirror, 0).await, 2);
}

#[tokio::test(start_paused = true)]
async fn a_long_backlog_leaves_credit_for_the_other_queues() {
    let source = Growing::new(4);
    let chunk = ChunkConfig {
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut mirror = growing_mirror(MemoryObjectBackend::default(), 4, chunk);
    round(&mut mirror, &source, 0).await;
    // Several rounds of live credit. The first lane changes in every round.
    source.append(0, 400_000);
    let quiet = ("Orders".to_owned(), 1);
    for turn in 1..=4 {
        source.append(1, 1);
        round(&mut mirror, &source, 0).await;
        assert_eq!(mirror.active[&quiet].next_queue_offset(), turn);
    }
    assert!(mirror.status().progress("Orders", 0).unwrap().next > 0);
}

#[tokio::test(start_paused = true)]
async fn the_default_orphan_scan_never_blocks_uploads_or_readiness() {
    let backend = MemoryObjectBackend::default();
    let source = Growing::new(2);
    let chunk = ChunkConfig {
        target_size: 1,
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut mirror = growing_mirror(backend.clone(), 2, chunk);
    round(&mut mirror, &source, 0).await;
    source.append(0, 300);
    while mirror.status().progress("Orders", 0).unwrap().next < 300 {
        round(&mut mirror, &source, 0).await;
    }
    backend.set_latency(Duration::from_millis(20));
    tokio::time::advance(Duration::from_secs(3_600)).await;
    let mut sent = 0;
    while mirror.cleanup_report("Orders", 0).is_none() {
        source.append(1, 1);
        sent += 1;
        let started = Instant::now();
        round(&mut mirror, &source, 0).await;
        assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
        assert!(mirror.status().ready());
        assert_eq!(mirror.status().progress("Orders", 1).unwrap().next, sent);
        tokio::time::advance(Duration::from_millis(250)).await;
        assert!(sent < 1_000, "the scan never finished");
    }
    assert!(sent > 10);
}

#[tokio::test(start_paused = true)]
async fn enabling_the_message_index_later_covers_the_chunks_without_one() {
    let backend = MemoryObjectBackend::default();
    let source = Growing::new(1);
    let queue = QueueId::new("east", "broker-a", 9, 0).unwrap();
    let mut watermarks = Vec::new();
    // Off, on, then off again while older local records are still missing.
    for (epoch, index_enabled) in [(1, false), (2, true), (3, false), (4, true)] {
        let mut config = config(epoch);
        config.policy_epoch = epoch;
        config.topics.get_mut("Orders").unwrap().queues = 1;
        // The first two terms skip the oldest records, the third requests them.
        config.backfill = if epoch < 3 {
            Backfill::None
        } else {
            Backfill::LocalRetained
        };
        let chunk = ChunkConfig {
            target_size: 1,
            index_enabled,
            ..ChunkConfig::default()
        };
        if epoch == 1 {
            source.append(0, 5);
        }
        let mut mirror = ObjectMirror::new(backend.clone(), "east", "broker-a", config, chunk).unwrap();
        mirror.pump(&request(epoch), &source, 0, 0).await.unwrap();
        for _ in 0..40 {
            // The queue publishes in every round, and once every index fails.
            source.append(0, 1);
            mirror.pump(&request(epoch), &source, 0, 0).await.unwrap();
            assert!(mirror.status().ready());
            tokio::time::advance(Duration::from_secs(1)).await;
        }
        let first = mirror.status().progress("Orders", 0).unwrap().first;
        assert_eq!(first, if epoch < 3 { 5 } else { 0 });
        let cache = mirror.store.rebuild(&request(epoch), &[queue]).await.unwrap();
        let cp = cache.get(queue).unwrap().checkpoint();
        watermarks.push(cp.visible_queue_offset - cp.index_visible_queue_offset);
    }
    assert_eq!(watermarks[1], 0);
    assert_eq!(watermarks[3], 0);
    assert!(watermarks[0] > 0 && watermarks[2] > 0);
}

#[tokio::test(start_paused = true)]
async fn a_failed_index_never_delays_the_records() {
    let backend = MemoryObjectBackend::default();
    let source = Growing::new(1);
    let mut chunk = ChunkConfig {
        target_size: 1,
        index_enabled: false,
        ..ChunkConfig::default()
    };
    let mut mirror = growing_mirror(backend.clone(), 1, chunk);
    round(&mut mirror, &source, 0).await;
    source.append(0, 1);
    round(&mut mirror, &source, 0).await;
    // The next term starts with the message index.
    chunk.index_enabled = true;
    let mut config = config(2);
    config.topics.get_mut("Orders").unwrap().queues = 1;
    let mut mirror = ObjectMirror::new(backend.clone(), "east", "broker-a", config, chunk).unwrap();
    let queue = QueueId::new("east", "broker-a", 9, 0).unwrap();
    for sent in 2..=10 {
        source.append(0, 1);
        // Reading back the published chunk fails.
        let cache = mirror.store.rebuild(&request(2), &[queue]).await.unwrap();
        let manifests = mirror
            .store
            .manifests(&request(2), cache.get(queue).unwrap())
            .await
            .unwrap();
        let key = manifests[0].chunks[0].commit_log.key(queue, 1);
        backend.inject_for_key(Operation::GetRange, &key, Fault::TimeoutBefore);
        mirror.pump(&request(2), &source, 0, 0).await.unwrap();
        assert!(mirror.status().ready());
        assert_eq!(mirror.status().progress("Orders", 0).unwrap().next, sent);
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    tokio::time::advance(INDEX_RETRY).await;
    // The remaining faults are used up by later attempts.
    for _ in 0..12 {
        mirror.pump(&request(2), &source, 0, 0).await.unwrap();
        tokio::time::advance(INDEX_RETRY).await;
    }
    let cache = mirror.store.rebuild(&request(2), &[queue]).await.unwrap();
    assert_eq!(cache.get(queue).unwrap().checkpoint().index_visible_queue_offset, 10);
}

#[cfg(feature = "tiered-s3")]
#[tokio::test]
async fn inventory_gauge_tracks_unpublished_local_messages_and_expiry_without_network_io() {
    use crate::object_store::backend::s3::{S3Backend, S3Config};
    let mut client = S3Config::new("test".to_owned(), "us-east-1".to_owned());
    client.endpoint = Some("http://127.0.0.1:9".to_owned());
    let backend = S3Backend::new(client).unwrap();
    let mirror = ObjectMirror::new(backend.clone(), "east", "broker-a", config(1), ChunkConfig::default()).unwrap();
    let local = Local(7_000_128);
    let backlog = || {
        mirror.sample_metrics(&local);
        let metrics = backend.metrics().snapshot();
        assert!(metrics.requests.iter().all(|op| op.attempts == 0));
        metrics.backlog_messages
    };
    assert_eq!(backlog(), 1);
    let lane = ("Orders".to_owned(), 2);
    let mut progress = RemoteProgress {
        target: Some(CoverageTarget {
            requested: 800,
            barrier: 801,
            can_complete: true,
            retention_floor: None,
        }),
        first: 801,
        next: 801,
        source_end: local.0,
        error: None,
    };
    mirror.status.state.write().published.insert(lane.clone(), progress);
    assert_eq!(backlog(), 1);
    progress.target.as_mut().unwrap().retention_floor = Some(801);
    mirror.status.state.write().published.insert(lane, progress);
    assert_eq!(backlog(), 0);
    mirror.status.state.write().published.clear();
    mirror.status.retire("Orders");
    assert_eq!(backlog(), 0);
}
