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

use super::*;
use crate::object_store::backend::{CloudStoreErrorKind as Kind, Fault, MemoryObjectBackend, Operation};
use crate::object_store::fencing::WriterId;
use crate::object_store::metadata::{ObjectMetadataStore, TieredRemoteMetadataStore};
use crate::object_store::{Profile, QueueId};

type Store = ObjectMetadataStore<MemoryObjectBackend>;
type Uploader = ChunkUploader<MemoryObjectBackend>;
const LOCAL: &[u8] = include_bytes!("../../../tests/fixtures/java_v1/data/local.bin");
const TAGS: i64 = 112785;

fn context() -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(600), 1, 1)
}

fn initial() -> QueueCheckpointV1 {
    QueueCheckpointV1 {
        queue: QueueId::new("east", "broker", 9, 2).unwrap(),
        profile: Profile::default(),
        coverage: None,
        policy_epoch: 1,
        policy_sha256: Digest::of(b"default"),
        writer_id: Digest::of(b"unassigned"),
        writer_epoch: 0,
        source_epoch: 1,
        previous: None,
        min_queue_offset: 0,
        visible_queue_offset: 0,
        source_commit_log_offset: 0,
        manifests: Vec::new(),
        index_generation: None,
        index_visible_queue_offset: 0,
        created_at_ms: 100,
    }
}

fn frame(n: u64) -> Vec<u8> {
    let mut local = LOCAL[..128].to_vec();
    local[20..28].copy_from_slice(&n.to_be_bytes());
    local[28..36].copy_from_slice(&(7_000_000 + n * 4096).to_be_bytes());
    local
}

async fn open(store: &Store, id: WriterId, config: ChunkConfig) -> Uploader {
    let owner = WriterSession::acquire(store, &context(), id, &initial()).await.unwrap();
    Uploader::open(&context(), owner, "Orders", config).await.unwrap()
}

async fn payload(store: &Store, reference: ObjectRef) -> Bytes {
    let key = reference.key(initial().queue, 1);
    let bytes = store
        .backend()
        .get_range(&context(), &key, 0..reference.size)
        .await
        .unwrap();
    reference.verify(&bytes).unwrap();
    bytes
}

#[tokio::test(start_paused = true)]
async fn delay_flushes_a_quiet_queue_and_preserves_the_local_source_position() {
    let store = Store::new(MemoryObjectBackend::default()).unwrap();
    let ctx = context();
    let config = ChunkConfig::default();
    assert_eq!(config.target_size, 16 * 1024 * 1024);
    let mut uploader = open(&store, WriterId::fresh(), config).await;
    assert!(matches!(
        uploader.append(&ctx, &frame(1), TAGS).await,
        Err(UploadError::Position)
    ));
    assert!(uploader.append(&ctx, &frame(0)[..127], TAGS).await.is_err());
    assert!(uploader.deadline().is_none());
    uploader.append(&ctx, &frame(0), TAGS).await.unwrap();
    tokio::time::advance(Duration::from_secs(29)).await;
    uploader.append(&ctx, &frame(1), TAGS).await.unwrap();
    assert_eq!(uploader.next_queue_offset(), 2);
    assert_eq!(uploader.publication().checkpoint().source_commit_log_offset, 0);
    assert_eq!(uploader.publication().checkpoint().visible_queue_offset, 0);
    tokio::time::advance(Duration::from_secs(1)).await;
    uploader.flush_due(&ctx).await.unwrap();
    assert!(uploader.deadline().is_none());
    let cp = uploader.publication().checkpoint();
    assert_eq!(cp.source_commit_log_offset, 7_000_000 + 4096 + 128);
    assert_eq!((cp.visible_queue_offset, cp.index_visible_queue_offset), (2, 2));
    let manifest = store
        .manifest_at(&ctx, uploader.publication(), 1)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(manifest.index, cp.index_generation);
    let index = payload(&store, manifest.index.unwrap()).await;
    let parsed = JavaIndex::decode_compact(&index, INDEX_SLOTS, BTreeMap::from([("Orders".to_owned(), 9)])).unwrap();
    let hits = parsed.query("Orders", "k0", 0, i64::MAX);
    assert_eq!(hits.len(), 2);
    assert_eq!((hits[0].offset, hits[1].offset), (128, 0));
    let cq = payload(&store, manifest.chunks[0].consume_queue).await;
    let log = payload(&store, manifest.chunks[0].commit_log).await;
    for (i, bytes) in cq.chunks_exact(20).enumerate() {
        let unit = JavaV1Codec.decode_consume_queue(bytes).unwrap();
        assert_eq!(unit.tags_code, TAGS);
        let msg = JavaV1Codec
            .validate_reference(&unit, &log[i * 128..i * 128 + 128])
            .unwrap();
        assert_eq!(msg.meta.queue_offset, i as i64);
        assert_eq!(msg.meta.commit_log_offset, i as i64 * 128);
    }
}

#[tokio::test]
async fn cq_failure_and_lost_checkpoint_ack_never_expose_a_partial_batch() {
    let store = Store::new(MemoryObjectBackend::default()).unwrap();
    let ctx = context();
    let mut uploader = open(&store, WriterId::fresh(), ChunkConfig::default()).await;
    let old = uploader.publication().clone();
    let queue = old.checkpoint().queue;
    uploader.append(&ctx, &frame(0), TAGS).await.unwrap();
    let reference = ObjectRef::new(ObjectKind::ConsumeQueue, 0, 1, &uploader.batch.cq).unwrap();
    store.backend().inject_for_key(
        Operation::PutIfAbsent,
        &reference.key(queue, 1),
        Fault::Fail(Kind::PermissionDenied),
    );
    assert!(uploader.flush(&ctx).await.is_err());
    assert_eq!(store.load(&ctx, queue).await.unwrap().as_ref(), Some(&old));
    let pending = uploader.pending.as_ref().unwrap();
    assert_eq!(
        payload(&store, pending.manifest.chunks[0].commit_log).await,
        pending.log
    );
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
    assert!(uploader.flush(&ctx).await.is_err());
    assert_eq!(store.load(&ctx, queue).await.unwrap().as_ref(), Some(&old));
    let before = store
        .backend()
        .list_page(&ctx, &queue.prefix(), None, 100)
        .await
        .unwrap();
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutAfter);
    uploader.flush(&ctx).await.unwrap();
    let after = store
        .backend()
        .list_page(&ctx, &queue.prefix(), None, 100)
        .await
        .unwrap();
    assert_eq!(before.keys, after.keys);
    assert_eq!(uploader.publication().checkpoint().visible_queue_offset, 1);
    assert_eq!(
        store.rebuild(&ctx, &[queue]).await.unwrap().get(queue),
        Some(uploader.publication())
    );
}

#[tokio::test]
async fn a_failed_multipart_upload_leaves_no_open_session() {
    let backend = MemoryObjectBackend::default();
    let store = Store::new(backend.clone()).unwrap();
    let writer = WriterId::fresh();
    let config = ChunkConfig {
        index_enabled: false,
        part_size: 64,
        ..ChunkConfig::default()
    };
    let failures = [
        Operation::PutIfAbsent,
        Operation::UploadPart,
        Operation::CompleteMultipart,
    ];
    for (records, operation) in (1..).zip(failures) {
        // Every retry has another boundary, so it uploads another object.
        let mut uploader = open(&store, writer, config).await;
        for offset in 0..records {
            uploader.append(&context(), &frame(offset), TAGS).await.unwrap();
        }
        backend.inject(operation, Fault::TimeoutBefore);
        assert!(uploader.flush(&context()).await.is_err());
        assert_eq!(backend.open_uploads().await, 0, "{operation:?}");
    }
}

#[tokio::test]
async fn multipart_retry_aborts_the_saved_session_then_confirms_a_lost_completion() {
    let backend = MemoryObjectBackend::default();
    let store = Store::new(backend.clone()).unwrap();
    let ctx = context();
    let writer = WriterId::fresh();
    let config = ChunkConfig {
        index_enabled: false,
        part_size: 64,
        ..ChunkConfig::default()
    };
    let mut first = open(&store, writer, config).await;
    first.append(&ctx, &frame(0), TAGS).await.unwrap();
    backend.inject(Operation::UploadPart, Fault::TimeoutAfter);
    assert!(first.flush(&ctx).await.is_err());
    drop(first);
    let prefix = format!("{}uploads/", initial().queue.prefix());
    assert_eq!(backend.list_page(&ctx, &prefix, None, 10).await.unwrap().keys.len(), 1);
    let mut replay = open(&Store::new(backend.clone()).unwrap(), writer, config).await;
    assert_eq!(replay.next_queue_offset(), 0);
    replay.append(&ctx, &frame(0), TAGS).await.unwrap();
    backend.inject(Operation::AbortMultipart, Fault::TimeoutBefore);
    assert!(replay.flush(&ctx).await.is_err());
    backend.inject(Operation::CompleteMultipart, Fault::TimeoutAfter);
    backend.inject(Operation::DeleteBatch, Fault::FailDelete(vec![0]));
    assert!(replay.flush(&ctx).await.is_err());
    replay.flush(&ctx).await.unwrap();
    assert!(backend
        .list_page(&ctx, &prefix, None, 10)
        .await
        .unwrap()
        .keys
        .is_empty());
    assert_eq!(replay.publication().checkpoint().visible_queue_offset, 1);
}

#[tokio::test]
async fn random_restarts_replay_byte_exactly_across_manifest_boundaries_and_support_index_backfill() {
    let backend = MemoryObjectBackend::default();
    let store = Store::new(backend.clone()).unwrap();
    let writer = WriterId::fresh();
    let mut ctx = context();
    let queue = initial().queue;
    let mut seed = 0x7634_1234_u32;
    let config = ChunkConfig {
        index_enabled: false,
        target_size: 128,
        ..ChunkConfig::default()
    };
    let mut uploader = open(&store, writer, config).await;
    for offset in 0..65 {
        seed = seed.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        match seed >> 29 {
            0 => backend.inject(Operation::PutIfAbsent, Fault::TimeoutBefore),
            1 => backend.inject(Operation::CompareAndSwap, Fault::TimeoutBefore),
            2 => backend.inject(Operation::CompareAndSwap, Fault::TimeoutAfter),
            3 => backend.inject(Operation::PutIfAbsent, Fault::TimeoutAfter),
            4 => backend.inject(Operation::Head, Fault::TimeoutBefore),
            _ => (),
        }
        if uploader.append(&ctx, &frame(offset), TAGS).await.is_err() || seed.is_multiple_of(5) {
            drop(uploader);
            ctx = context();
            uploader = open(&Store::new(backend.clone()).unwrap(), writer, config).await;
            if uploader.next_queue_offset() == offset {
                uploader.append(&ctx, &frame(offset), TAGS).await.unwrap();
            }
        }
        assert_eq!(uploader.publication().checkpoint().visible_queue_offset, offset + 1);
    }
    let published = store.load(&ctx, queue).await.unwrap().unwrap();
    assert_eq!(published.checkpoint().manifests.len(), 3);
    assert_eq!(store.manifest_tree(&ctx, &published).await.unwrap().len(), 67);
    let manifests = store.manifests(&ctx, &published).await.unwrap();
    assert_eq!(manifests.len(), 65);
    let mut total = 0;
    for (i, manifest) in manifests.iter().enumerate() {
        let chunk = &manifest.chunks[0];
        total += chunk.consume_queue.size + chunk.commit_log.size;
        let log = payload(&store, chunk.commit_log).await;
        let mut expected = frame(i as u64);
        expected[28..36].copy_from_slice(&(128 * i as u64).to_be_bytes());
        assert_eq!(log.as_ref(), expected);
        let cq = payload(&store, chunk.consume_queue).await;
        let unit = JavaV1Codec.decode_consume_queue(&cq).unwrap();
        JavaV1Codec.validate_reference(&unit, &log).unwrap();
        assert_eq!(unit.commit_log_offset, i as i64 * 128);
    }
    assert_eq!(total, 65 * (128 + 20));
    assert_eq!(published.checkpoint().index_visible_queue_offset, 0);
    assert!(uploader.index_next(&ctx).await.unwrap());
    assert_eq!(uploader.publication().checkpoint().index_visible_queue_offset, 1);
    let updated = store
        .manifest_at(&ctx, uploader.publication(), 0)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.chunks, manifests[0].chunks);
    assert!(updated.index.is_some());
    assert!(store
        .manifest_at(&ctx, &published, 0)
        .await
        .unwrap()
        .unwrap()
        .index
        .is_none());
    for i in [1, 31, 32, 64] {
        let unchanged = store
            .manifest_at(&ctx, uploader.publication(), i)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(unchanged, manifests[i as usize]);
    }
    assert_eq!(
        store.rebuild(&ctx, &[queue]).await.unwrap().get(queue),
        Some(uploader.publication())
    );
}

#[tokio::test]
async fn two_levels_of_immutable_pages_need_only_one_root_and_linear_page_writes() {
    let backend = MemoryObjectBackend::default();
    let store = Store::new(backend.clone()).unwrap();
    let uploader = open(&store, WriterId::fresh(), ChunkConfig::default()).await;
    let mut next = uploader.publication().successor();
    let ctx = context();
    for start in 0..1024 {
        next.visible_queue_offset += 1;
        next.manifests
            .push(ObjectRef::new(ObjectKind::Manifest, start, start + 1, b"leaf").unwrap());
        compact(uploader.session(), &ctx, &mut next).await.unwrap();
        assert!(next.manifests.len() <= 62);
    }
    assert!(next.encode().unwrap().len() < 2048);
    assert_eq!(next.manifests.len(), 1);
    assert_eq!(next.manifests[0].kind, ObjectKind::ManifestPage(2));
    let keys = backend
        .list_page(&ctx, &next.queue.prefix(), None, 100)
        .await
        .unwrap()
        .keys;
    assert_eq!(keys.iter().filter(|k| k.contains("/pages/")).count(), 33);
}

#[tokio::test]
async fn quiet_queues_object_count_and_average_size() {
    let backend = MemoryObjectBackend::default();
    let store = Store::new(backend.clone()).unwrap();
    let ctx = context();
    let id = WriterId::fresh();
    for topic_id in 1..=32 {
        let mut cp = initial();
        cp.queue = QueueId::new("east", "broker", topic_id, 2).unwrap();
        let owner = WriterSession::acquire(&store, &ctx, id, &cp).await.unwrap();
        let mut uploader = Uploader::open(&ctx, owner, "Orders", ChunkConfig::default())
            .await
            .unwrap();
        uploader.append(&ctx, &frame(0), TAGS).await.unwrap();
        uploader.flush(&ctx).await.unwrap();
    }
    let inventory = backend.list_page(&ctx, "", None, 1000).await.unwrap();
    assert!(inventory.next.is_none());
    let count = inventory.keys.len();
    let mut size = 0;
    for key in inventory.keys {
        size += backend.head(&ctx, &key).await.unwrap().size;
    }
    assert_eq!(count, 32 * 7);
    println!(
        "32 quiet queues with one 128-byte frame each, {count} objects, {size} bytes, mean {:.1} bytes",
        size as f64 / count as f64
    );
}

#[test]
fn page_digests_cover_the_short_final_range() {
    for size in [COMMIT_LOG_PAGE_BYTES, CONSUME_QUEUE_PAGE_BYTES] {
        let bytes = vec![7; size + 1];
        assert_eq!(pages(&bytes, size), [Digest::of(&bytes[..size]), Digest::of(&[7])]);
        assert!(pages(&bytes[..size], size).is_empty());
    }
}
