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
    assert_eq!(status.protected_offset(&local, "Orders", 2), Some(0));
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
