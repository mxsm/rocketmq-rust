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

use std::sync::atomic::AtomicUsize;

use std::task::Poll;

use tokio::sync::Notify;

use super::*;
use crate::object_store::backend::{Fault, MemoryObjectBackend, Operation};
use crate::object_store::fencing::{WriterId, WriterSession};
use crate::object_store::upload::{ChunkConfig, ChunkUploader};
use crate::object_store::{DataScope, Profile, QueueCheckpointV1};

type Reader = ObjectReader<MemoryObjectBackend>;

fn ctx() -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(10), 7, 1)
}

fn queue() -> QueueId {
    QueueId::new("east", "broker-a", 9, 2).unwrap()
}

fn policy() -> TieredDataScopePolicy {
    TieredDataScopePolicy::new("east", "broker-a")
}

fn frame(offset: u64) -> Vec<u8> {
    let mut frame = include_bytes!("../../../tests/fixtures/java_v1/data/local.bin")[..128].to_vec();
    frame[20..28].copy_from_slice(&offset.to_be_bytes());
    frame[28..36].copy_from_slice(&(offset * 256).to_be_bytes());
    frame[56..64].copy_from_slice(&(10_000 + offset).to_be_bytes());
    // "Aa" and "BB" collide in Java. Verify keys after candidate lookup.
    frame[125..127].copy_from_slice(if offset.is_multiple_of(2) { b"Aa" } else { b"BB" });
    frame
}

async fn seeded(count: u64, group: u64) -> Reader {
    seeded_with(count, group, frame).await
}

async fn seeded_with(count: u64, group: u64, make_frame: fn(u64) -> Vec<u8>) -> Reader {
    let store = ObjectMetadataStore::new(MemoryObjectBackend::default()).unwrap();
    let ctx = ctx();
    let cp = QueueCheckpointV1 {
        queue: queue(),
        profile: Profile::default(),
        coverage: None,
        policy_epoch: 1,
        policy_sha256: policy().descriptor().policy_sha256,
        writer_id: Digest::of(b"initial"),
        writer_epoch: 0,
        source_epoch: 1,
        previous: None,
        min_queue_offset: 0,
        visible_queue_offset: 0,
        source_commit_log_offset: 0,
        manifests: Vec::new(),
        index_generation: None,
        index_visible_queue_offset: 0,
        created_at_ms: 1,
    };
    let owner = WriterSession::acquire(&store, &ctx, WriterId::fresh(), &cp)
        .await
        .unwrap();
    let mut uploader = ChunkUploader::open(&ctx, owner, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    for i in 0..count {
        uploader.append(&ctx, &make_frame(i), i as i64 * 3).await.unwrap();
        if (i + 1).is_multiple_of(group) {
            uploader.flush(&ctx).await.unwrap();
        }
    }
    uploader.flush(&ctx).await.unwrap();
    drop(uploader);
    Reader::new(store, policy(), ReadCacheLimits::default())
}

#[tokio::test(start_paused = true)]
async fn sequential_pulls_use_two_verified_ranges_and_reuse_prefetched_messages() {
    let reader = seeded(2048, 2048).await;
    let ctx = ctx();
    reader
        .store
        .backend()
        .inject(Operation::ListPage, Fault::Fail(CloudStoreErrorKind::PermissionDenied));
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    // Open a fresh view for each pull, just as the Broker does. Every hot
    // open revalidates CURRENT with HEAD, without a CURRENT or checkpoint GET.
    reader
        .store
        .backend()
        .inject_for_key(Operation::GetRange, &queue().current_key(), Fault::TimeoutBefore);
    for start in (0..2048).step_by(32) {
        let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
        let messages = reader.read(&ctx, &view, start, 32).await.unwrap();
        assert_eq!(messages.len(), 32);
        for (i, msg) in messages.iter().enumerate() {
            let offset = start + i as u64;
            assert_eq!(msg.queue_offset, offset as i64);
            assert_eq!(msg.tags_code, offset as i64 * 3);
            assert_eq!(
                msg.bytes,
                JavaV1Codec
                    .encode_commit_log(&frame(offset), (offset * 128) as i64)
                    .unwrap()
            );
        }
        assert_eq!(reader.stats().range_requests, 2);
    }
    assert!(reader.stats().message_hits * 10 >= 2048 * 9);
    assert!(reader.read(&ctx, &view, 2048, 32).await.unwrap().is_empty());
    assert!(reader
        .store
        .backend()
        .list_page(&ctx, "prefix/", None, 1)
        .await
        .is_err());
}

#[tokio::test(start_paused = true)]
async fn one_hundred_consumers_share_one_range_even_without_retention() {
    let cache = Cache::new(0);
    let calls = AtomicUsize::new(0);
    let gate = Notify::new();
    let backend = MemoryObjectBackend::default();
    let ctx = ctx();
    let key = "shared/range";
    let content = Bytes::from_static(b"12345678901234567890");
    backend.put_if_absent(&ctx, key, content.clone()).await.unwrap();
    let mut workers = Vec::new();
    // Poll each reader up to its first wait, so the single request remains
    // in flight until all 100 readers have subscribed to it.
    for _ in 0..100 {
        let mut read = Box::pin(cache.get(&ctx, Digest::of(key.as_bytes()), 0..20, async {
            calls.fetch_add(1, Ordering::Relaxed);
            gate.notified().await;
            let bytes = backend.get_range(&ctx, key, 0..20).await?;
            Ok((0..20, bytes.len(), bytes))
        }));
        std::future::poll_fn(|cx| {
            assert!(read.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        workers.push(read);
    }
    gate.notify_one();
    for result in workers {
        assert_eq!(*result.await.unwrap(), content);
    }
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[tokio::test(start_paused = true)]
async fn reads_cross_manifests_and_queries_check_exact_keys_and_milliseconds() {
    let reader = seeded(10, 4).await;
    let ctx = ctx();
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    let batch = reader.read(&ctx, &view, 2, 7).await.unwrap();
    assert_eq!(
        batch.iter().map(|m| m.queue_offset).collect::<Vec<_>>(),
        (2..9).collect::<Vec<_>>()
    );
    let hits = reader.query(&ctx, &view, "Aa", 10002..=10007, 10).await.unwrap();
    assert_eq!(hits.iter().map(|m| m.queue_offset).collect::<Vec<_>>(), [6, 4, 2]);
    let stats = reader.stats();
    assert_eq!(reader.query(&ctx, &view, "Aa", 10002..=10007, 10).await.unwrap(), hits);
    assert_eq!(reader.stats().range_requests, stats.range_requests);
    assert_eq!(reader.offset_by_time(&ctx, &view, 10003).await.unwrap(), Some(3));
    assert_eq!(reader.offset_by_time(&ctx, &view, 10010).await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn absent_or_damaged_payload_is_corruption_and_transient_errors_are_retryable() {
    let reader = seeded(3, 3).await;
    let ctx = ctx();
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    let log = reader.manifest(&ctx, &view, 0).await.unwrap().chunks[0].commit_log;
    let key = log.key(queue(), 1);
    let backend = reader.store.backend();
    backend.inject_for_key(
        Operation::GetRange,
        &key,
        Fault::Throttle {
            retry_after: Duration::from_millis(50),
        },
    );
    assert!(
        matches!(reader.read(&ctx, &view, 0, 1).await, Err(ReadError::Backend(error)) if error.kind == CloudStoreErrorKind::Throttled)
    );
    backend.inject_for_key(Operation::GetRange, &key, Fault::TimeoutBefore);
    assert_eq!(reader.read(&ctx, &view, 0, 1).await, Err(ReadError::Timeout));
    backend.inject_for_key(Operation::GetRange, &key, Fault::CorruptRead);
    assert_eq!(reader.read(&ctx, &view, 0, 1).await, Err(ReadError::Corrupt));
    backend.delete_batch(&ctx, &[key]).await.unwrap();
    assert_eq!(reader.read(&ctx, &view, 0, 1).await, Err(ReadError::Corrupt));
    ctx.cancellation.cancel();
    assert_eq!(reader.read(&ctx, &view, 1, 1).await, Err(ReadError::Cancelled));
}

#[tokio::test(start_paused = true)]
async fn disabled_or_archive_only_policy_and_foreign_views_are_never_read() {
    let reader = seeded(1, 1).await;
    let ctx = ctx();
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    assert!(matches!(
        reader.open(&ctx, queue(), "rmq_sys_hidden").await,
        Err(ReadError::Restricted)
    ));
    let archive = policy().with_scope(DataScope::AllMessages, Default::default()).unwrap();
    let restricted = Reader::new(reader.store.clone(), archive, ReadCacheLimits::default());
    assert!(matches!(
        restricted.open(&ctx, queue(), "rmq_sys_hidden").await,
        Err(ReadError::Restricted)
    ));
    assert!(matches!(
        restricted.open(&ctx, queue(), "Orders").await,
        Err(ReadError::Restricted)
    ));
    assert_eq!(restricted.read(&ctx, &view, 0, 1).await, Err(ReadError::Restricted));
    assert_eq!(restricted.stats().range_requests, 0);
}

#[tokio::test(start_paused = true)]
async fn large_chunks_use_only_the_covering_pages_and_verify_their_digests() {
    let reader = seeded(8256, 8256).await;
    let ctx = ctx();
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    let manifest = reader.manifest(&ctx, &view, 0).await.unwrap();
    let log = manifest.chunks[0].commit_log;
    assert!(log.size > COMMIT_LOG_PAGE_BYTES as u64);
    assert_eq!(reader.read(&ctx, &view, 0, 32).await.unwrap().len(), 32);
    assert_eq!(
        reader.stats().range_bytes,
        (COMMIT_LOG_PAGE_BYTES + CONSUME_QUEUE_PAGE_BYTES) as u64
    );
    reader
        .store
        .backend()
        .inject_for_key(Operation::GetRange, &log.key(queue(), 1), Fault::CorruptRead);
    assert_eq!(reader.read(&ctx, &view, 8192, 32).await, Err(ReadError::Corrupt));
    assert_eq!(reader.read(&ctx, &view, 8192, 32).await.unwrap().len(), 32);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_leader_does_not_kill_a_live_follower() {
    let cache = Cache::new(1);
    let first = ctx();
    let second = ctx();
    let key = Digest::of(b"cancel");
    let mut leader = Box::pin(cache.get(&first, key, 0..1, std::future::pending::<Result<(_, _, u8), _>>()));
    let mut follower = Box::pin(cache.get(&second, key, 0..1, async { Ok((0..1, 1, 3u8)) }));
    std::future::poll_fn(|cx| {
        assert!(leader.as_mut().poll(cx).is_pending());
        assert!(follower.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    first.cancellation.cancel();
    assert_eq!(leader.await, Err(ReadError::Cancelled));
    assert_eq!(*follower.await.unwrap(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_lease_cannot_be_extended_by_a_fresh_request() {
    let reader = seeded(1, 1).await;
    let view = reader.open(&ctx(), queue(), "Orders").await.unwrap().unwrap();
    assert_eq!(view.first_timestamp_ms(), Some(10_000));
    tokio::time::advance(MAX_READER_LIFETIME).await;
    assert!(matches!(
        reader.read(&ctx(), &view, 0, 1).await,
        Err(ReadError::Timeout)
    ));
    let new = reader.open(&ctx(), queue(), "Orders").await.unwrap().unwrap();
    assert_eq!(reader.read(&ctx(), &new, 0, 1).await.unwrap().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_warm_reader_follows_new_versions_and_fails_closed_on_corrupt_current() {
    let reader = seeded(2, 1).await;
    let mut ctx = ctx();
    let old = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    let old_digest = old.publication().digest();
    assert_eq!(reader.read(&ctx, &old, 0, 1).await.unwrap().len(), 1);
    ctx.writer_epoch = 2;
    let mut owner = WriterSession::acquire(&reader.store, &ctx, WriterId::fresh(), old.publication().checkpoint())
        .await
        .unwrap();
    let mut next = owner.publication().successor();
    next.min_queue_offset = 1;
    next.manifests.remove(0);
    owner.publish(&ctx, &next).await.unwrap();
    reader
        .store
        .backend()
        .inject_for_key(Operation::GetRange, &queue().current_key(), Fault::CorruptRead);
    assert!(matches!(
        reader.open(&ctx, queue(), "Orders").await,
        Err(ReadError::Corrupt)
    ));
    let current = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    assert_ne!(current.publication().digest(), old_digest);
    assert!(reader.read(&ctx, &current, 0, 1).await.unwrap().is_empty());
    assert_eq!(reader.read(&ctx, &old, 0, 1).await.unwrap().len(), 1);
    reader
        .store
        .backend()
        .inject_for_key(Operation::Head, &queue().current_key(), Fault::TimeoutBefore);
    assert!(matches!(
        reader.open(&ctx, queue(), "Orders").await,
        Err(ReadError::Timeout)
    ));
}

#[tokio::test(start_paused = true)]
async fn time_bounds_survive_a_clock_rollback_across_manifests() {
    let reader = seeded_with(4, 2, |offset| {
        let mut data = frame(offset);
        let time = [100_u64, 900, 200, 700][offset as usize];
        data[56..64].copy_from_slice(&time.to_be_bytes());
        data
    })
    .await;
    let ctx = ctx();
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    assert_eq!(reader.offset_by_time(&ctx, &view, 500).await.unwrap(), Some(1));
    assert_eq!(reader.last_offset_by_time(&ctx, &view, 500).await.unwrap(), Some(2));
    assert_eq!(reader.last_offset_by_time(&ctx, &view, 200).await.unwrap(), Some(2));
    assert_eq!(reader.last_offset_by_time(&ctx, &view, 99).await.unwrap(), None);
    assert_eq!(
        reader.last_offset_by_time(&ctx, &view, i64::MAX).await.unwrap(),
        Some(3)
    );
}

#[tokio::test(start_paused = true)]
async fn time_lookups_read_only_the_chunk_with_the_answer() {
    // 64 chunks need two directory pages.
    let reader = seeded(640, 10).await;
    let ctx = ctx();
    let view = reader.open(&ctx, queue(), "Orders").await.unwrap().unwrap();
    let requests = || reader.stats().range_requests;
    // The clock of the writer starts at 10,000 and advances once per record.
    assert_eq!(reader.offset_by_time(&ctx, &view, 20_000).await.unwrap(), None);
    assert_eq!(
        reader.last_offset_by_time(&ctx, &view, 20_000).await.unwrap(),
        Some(639)
    );
    assert_eq!(requests(), 0);
    assert_eq!(reader.offset_by_time(&ctx, &view, 10_635).await.unwrap(), Some(635));
    // One range for the consume queue and one for the commit log.
    assert_eq!(requests(), 2);
    assert_eq!(reader.offset_by_time(&ctx, &view, 10_320).await.unwrap(), Some(320));
    assert_eq!(requests(), 4);
    assert_eq!(
        reader.last_offset_by_time(&ctx, &view, 10_629).await.unwrap(),
        Some(629)
    );
    assert_eq!(requests(), 4);
}

#[tokio::test(start_paused = true)]
async fn opening_a_view_survives_a_publication_at_any_point_of_the_load() {
    let reader = seeded(1, 1).await;
    let second = RequestContext::new(Instant::now() + Duration::from_secs(120), 8, 2);
    let current = reader.store.load(&second, queue()).await.unwrap().unwrap();
    let owner = WriterSession::acquire(&reader.store, &second, WriterId::fresh(), current.checkpoint())
        .await
        .unwrap();
    let mut uploader = ChunkUploader::open(&second, owner, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    reader.store.backend().set_latency(Duration::from_millis(20));
    // Move the publication over the whole load in steps of half a request.
    for step in 1..=40_u64 {
        uploader.append(&second, &frame(step), 0).await.unwrap();
        let ctx = ctx();
        let (view, published) = tokio::join!(
            async {
                tokio::time::sleep(Duration::from_millis(10 * step)).await;
                reader.open(&ctx, queue(), "Orders").await
            },
            uploader.flush(&second),
        );
        published.unwrap();
        let visible = view.unwrap().unwrap().publication().checkpoint().visible_queue_offset;
        assert!((step..=step + 1).contains(&visible));
    }
}
