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
use crate::file::FileSegmentType;
use crate::object_store::backend::{Fault, MemoryObjectBackend, Operation};
use crate::store::TieredStoreIdentity;
use std::path::Path;
use tempfile::TempDir;

const A: &[u8] = include_bytes!("../../../../tests/fixtures/java_v1/data/commit-log-a.bin");
const B: &[u8] = include_bytes!("../../../../tests/fixtures/java_v1/data/commit-log-b.bin");
const CQ: &[u8] = include_bytes!("../../../../tests/fixtures/java_v1/data/consume-queue.bin");
const BASE: u64 = 4_294_967_313;
type Store = ObjectMetadataStore<MemoryObjectBackend>;

fn context(term: u64) -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(60), term, term)
}
fn policy() -> TieredDataScopePolicy {
    TieredDataScopePolicy::new("east", "broker-a")
}
fn queue() -> QueueId {
    QueueId::new("east", "broker-a", 9, 2).unwrap()
}
fn segment(root: &Path, kind: FileSegmentType, base_offset: u64, data: &[u8]) -> JavaSegment {
    let identity = TieredStoreIdentity {
        cluster_name: "east".into(),
        broker_name: "broker-a".into(),
    };
    let name = JavaV1Codec
        .segment_path(&identity, "Orders", 2, kind, base_offset as i64)
        .unwrap();
    let path = root.join(name);
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, [data, b"uncommitted bytes"].concat()).unwrap();
    JavaSegment {
        base_offset,
        committed_bytes: data.len() as u64,
        sha256: Digest::of(data),
    }
}
fn fixture() -> (TempDir, Store, FrozenQueue) {
    let root = tempfile::tempdir().unwrap();
    let export = FrozenQueue {
        cluster: "east".into(),
        broker: "broker-a".into(),
        topic: "Orders".into(),
        topic_id: 9,
        queue_id: 2,
        source_epoch: 7,
        source_commit_log_offset: 9_000_000,
        commit_log: vec![
            segment(root.path(), FileSegmentType::CommitLog, BASE, A),
            segment(root.path(), FileSegmentType::CommitLog, BASE + A.len() as u64, B),
        ],
        consume_queue: vec![
            segment(root.path(), FileSegmentType::ConsumeQueue, 16_000, &CQ[..40]),
            segment(root.path(), FileSegmentType::ConsumeQueue, 16_040, &CQ[40..160]),
        ],
    };
    (
        root,
        ObjectMetadataStore::new(MemoryObjectBackend::default()).unwrap(),
        export,
    )
}

fn local(offset: u64) -> Vec<u8> {
    let mut frame = A[..128].to_vec();
    frame[20..28].copy_from_slice(&offset.to_be_bytes());
    frame[28..36].copy_from_slice(&(9_000_000 + 256 * (offset - 808)).to_be_bytes());
    frame[56..64].copy_from_slice(&(1_700_000_000_000 + 1_250 * (offset - 800)).to_be_bytes());
    frame
}

#[tokio::test]
async fn imported_chunk_keeps_the_highest_store_time_after_a_clock_rollback() {
    let (root, store, mut export) = fixture();
    let mut data = A.to_vec();
    let newest = 1_700_001_000_000_u64;
    data[56..64].copy_from_slice(&newest.to_be_bytes());
    export.commit_log[0] = segment(root.path(), FileSegmentType::CommitLog, BASE, &data);
    export
        .import(root.path(), &store, &context(1), &policy())
        .await
        .unwrap();
    let current = store.load(&context(1), queue()).await.unwrap().unwrap();
    assert_eq!(current.checkpoint().created_at_ms, newest);
}

#[tokio::test]
async fn import_real_java_files_transfer_to_rust_and_return_to_fenced_java() {
    let (root, store, export) = fixture();
    let receipt = export
        .import(root.path(), &store, &context(1), &policy())
        .await
        .unwrap();
    let receipt: HandoffBarrier = serde_json::from_slice(&serde_json::to_vec(&receipt).unwrap()).unwrap();
    assert_eq!(receipt.next_queue_offset, 808);
    assert_eq!(receipt.index_queue_offset, 808);
    assert_eq!(receipt.next_tiered_log_offset, BASE + (A.len() + B.len()) as u64);
    let initial = store.load(&context(1), queue()).await.unwrap().unwrap();
    let cp = initial.checkpoint();
    assert_eq!(cp.source_commit_log_offset, 9_000_000);
    let coverage = cp.coverage.unwrap();
    assert_eq!(
        (coverage.requested, coverage.barrier, coverage.can_complete),
        (800, 808, true)
    );
    assert!(matches!(
        export.import(root.path(), &store, &context(2), &policy()).await,
        Err(HandoffError::Metadata(MetadataError::Conflict))
    ));
    root.close().unwrap();
    let reader = ObjectReader::new(store.clone(), policy(), ReadCacheLimits::default());
    let view = reader.open(&context(1), queue(), "Orders").await.unwrap().unwrap();
    let historical = reader.read(&context(1), &view, 800, 8).await.unwrap();
    assert_eq!(
        historical.iter().flat_map(|m| m.bytes.to_vec()).collect::<Vec<_>>(),
        [A, B].concat()
    );
    let cq = historical
        .iter()
        .flat_map(|m| {
            let meta = JavaV1Codec.decode_commit_log(&m.bytes).unwrap().meta;
            JavaV1Codec
                .encode_consume_queue(&ConsumeQueueUnit {
                    commit_log_offset: meta.commit_log_offset,
                    size: meta.store_size,
                    tags_code: m.tags_code,
                })
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(cq, &CQ[..160]);
    let hits = reader.query(&context(1), &view, "k0", 0..=i64::MAX, 10).await.unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].queue_offset, 800);
    drop(view);
    let rust = receipt
        .accept(&store, &context(2), BrokerProtocol::Rust, &policy())
        .await
        .unwrap();
    assert_eq!(rust.publication().checkpoint().writer_epoch, 2);
    assert_ne!(
        rust.publication().checkpoint().previous,
        Some(receipt.current.checkpoint)
    );
    let mut uploader = ChunkUploader::open(&context(2), rust, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    uploader.append(&context(2), &local(808), 100).await.unwrap();
    let back = HandoffBarrier::release(&context(2), uploader).await.unwrap();
    assert_eq!(back.next_queue_offset, 809);
    assert!(matches!(
        back.accept(&store, &context(2), BrokerProtocol::Rust, &policy()).await,
        Err(HandoffError::Metadata(MetadataError::Fenced))
    ));
    assert!(matches!(
        back.accept(&store, &context(3), BrokerProtocol::JavaReadOnly, &policy())
            .await,
        Err(HandoffError::ReadOnly)
    ));
    let java = back
        .accept(&store, &context(3), BrokerProtocol::JavaCheckpointV1, &policy())
        .await
        .unwrap();
    let mut uploader = ChunkUploader::open(&context(3), java, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    uploader.append(&context(3), &local(809), 101).await.unwrap();
    uploader.flush(&context(3)).await.unwrap();
    let view = reader.open(&context(3), queue(), "Orders").await.unwrap().unwrap();
    let all = reader.read(&context(3), &view, 800, 32).await.unwrap();
    assert_eq!(
        all.iter().map(|m| m.queue_offset).collect::<Vec<_>>(),
        (800..810).collect::<Vec<_>>()
    );
    assert_eq!(
        all[8].bytes,
        JavaV1Codec
            .encode_commit_log(&local(808), receipt.next_tiered_log_offset as i64)
            .unwrap()
    );
    assert_eq!(
        all[9].bytes,
        JavaV1Codec
            .encode_commit_log(&local(809), back.next_tiered_log_offset as i64)
            .unwrap()
    );
    let cp = view.publication().checkpoint();
    assert_eq!(
        (cp.writer_epoch, cp.visible_queue_offset, cp.index_visible_queue_offset),
        (3, 810, 810)
    );
}

#[tokio::test]
async fn invalid_export_or_shadow_never_selects_a_partial_generation() {
    let (root, store, mut export) = fixture();
    let ctx = context(1);
    let digest = export.commit_log[0].sha256;
    export.commit_log[0].sha256 = Digest::of(b"bad export");
    assert!(matches!(
        export.import(root.path(), &store, &ctx, &policy()).await,
        Err(HandoffError::Mismatch)
    ));
    export.commit_log[0].sha256 = digest;
    export.commit_log[1].base_offset += 1;
    assert!(matches!(
        export.import(root.path(), &store, &ctx, &policy()).await,
        Err(HandoffError::Inventory)
    ));
    export.commit_log[1].base_offset -= 1;
    store.backend().inject(Operation::GetRange, Fault::CorruptRead);
    assert!(export.import(root.path(), &store, &ctx, &policy()).await.is_err());
    assert!(store.load(&ctx, queue()).await.unwrap().is_none());
    let receipt = export.import(root.path(), &store, &ctx, &policy()).await.unwrap();
    assert_eq!(receipt.next_queue_offset, 808);
}

#[tokio::test]
async fn a_failed_tail_check_never_returns_a_writer_or_advances_offsets() {
    let (root, store, export) = fixture();
    let receipt = export
        .import(root.path(), &store, &context(1), &policy())
        .await
        .unwrap();
    let previous = store.load(&context(1), queue()).await.unwrap().unwrap();
    let index = previous.checkpoint().index_generation.unwrap();
    store
        .backend()
        .inject_for_key(Operation::GetRange, &index.key(queue(), 7), Fault::CorruptRead);
    assert!(receipt
        .accept(&store, &context(2), BrokerProtocol::Rust, &policy())
        .await
        .is_err());
    let frozen = store.load(&context(2), queue()).await.unwrap().unwrap();
    assert_eq!(frozen.checkpoint().previous, Some(previous.digest()));
    assert_eq!(frozen.checkpoint().writer_epoch, 2);
    assert_eq!(frozen.checkpoint().visible_queue_offset, 808);
    assert!(
        WriterSession::acquire(&store, &context(2), WriterId::fresh(), frozen.checkpoint())
            .await
            .is_err()
    );
    let recovered = receipt.recover_claim(&store, &context(3)).await.unwrap();
    let owner = recovered
        .accept(&store, &context(3), BrokerProtocol::Rust, &policy())
        .await
        .unwrap();
    assert_eq!(owner.publication().checkpoint().visible_queue_offset, 808);
    assert!(receipt.recover_claim(&store, &context(4)).await.is_err());
}

#[tokio::test]
async fn only_one_concurrent_target_can_claim_the_receipt() {
    let (root, store, export) = fixture();
    let receipt = export
        .import(root.path(), &store, &context(1), &policy())
        .await
        .unwrap();
    let ctx = context(2);
    let policy = policy();
    let (a, b) = tokio::join!(
        receipt.accept(&store, &ctx, BrokerProtocol::Rust, &policy),
        receipt.accept(&store, &ctx, BrokerProtocol::JavaCheckpointV1, &policy)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    assert!(receipt
        .accept(&store, &context(3), BrokerProtocol::Rust, &policy)
        .await
        .is_err());
    let mut winner = a.or(b).unwrap();
    let next = winner.publication().successor();
    winner.publish(&ctx, &next).await.unwrap();
}

// Feed only the exact objects reached through CURRENT to a separate JVM.
// The Java probe verifies all metadata and decodes CL, CQ and compact indexes
// using the pinned release. It emits one message for the fenced adapter.
async fn java_probe(store: &Store, barrier: &HandoffBarrier) -> Option<Vec<u8>> {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path();
    std::fs::write(dir.join("barrier.json"), serde_json::to_vec(barrier).unwrap()).unwrap();
    let backend = store.backend();
    let ctx = context(barrier.current.writer_epoch);
    let mut files = vec![
        (queue().current_key(), "CURRENT".to_owned()),
        (barrier.current.checkpoint_key(), barrier.current.checkpoint.to_string()),
    ];
    let publication = store.load(&ctx, queue()).await.unwrap().unwrap();
    let cp = publication.checkpoint();
    for manifest in store.manifests(&ctx, &publication).await.unwrap() {
        let mut objects = vec![manifest.reference().unwrap(), manifest.index.unwrap()];
        for chunk in manifest.chunks {
            objects.extend([chunk.commit_log, chunk.consume_queue]);
        }
        files.extend(
            objects
                .into_iter()
                .map(|object| (object.key(cp.queue, cp.source_epoch), object.sha256.to_string())),
        );
    }
    for (key, name) in files {
        let size = backend.head(&ctx, &key).await.unwrap().size;
        let bytes = backend.get_range(&ctx, &key, 0..size).await.unwrap();
        std::fs::write(dir.join(name), &bytes).unwrap();
    }
    let probe = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/java_v1/HandoffProbe.java");
    let classpath = std::env::var_os("ROCKETMQ_HANDOFF_CLASSPATH").expect("use verify_handoff.py");
    let status = tokio::process::Command::new("java")
        .kill_on_drop(true)
        .current_dir(dir)
        .arg("--add-opens=java.base/java.nio=ALL-UNNAMED")
        .arg("--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED")
        .arg("-Djava.io.tmpdir=.")
        .arg("-Duser.home=.")
        .arg("--class-path")
        .arg(classpath)
        .arg(probe)
        .arg(dir)
        .status()
        .await
        .unwrap();
    assert!(status.success());
    std::fs::read(dir.join("append.bin")).ok()
}

#[tokio::test]
#[ignore = "requires Java 21 and verified Apache RocketMQ jars, run tests/fixtures/java_v1/verify_handoff.py"]
async fn java_adapter_reads_barrier_and_returns_a_new_frame() {
    let (root, store, export) = fixture();
    let receipt = export
        .import(root.path(), &store, &context(1), &policy())
        .await
        .unwrap();
    root.close().unwrap();
    let rust = receipt
        .accept(&store, &context(2), BrokerProtocol::Rust, &policy())
        .await
        .unwrap();
    let mut uploader = ChunkUploader::open(&context(2), rust, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    uploader.append(&context(2), &local(808), 100).await.unwrap();
    let back = HandoffBarrier::release(&context(2), uploader).await.unwrap();
    let frame = java_probe(&store, &back).await.unwrap();
    let adapter = back
        .accept(&store, &context(3), BrokerProtocol::JavaCheckpointV1, &policy())
        .await
        .unwrap();
    let mut uploader = ChunkUploader::open(&context(3), adapter, "Orders", ChunkConfig::default())
        .await
        .unwrap();
    uploader.append(&context(3), &frame, 101).await.unwrap();
    let done = HandoffBarrier::release(&context(3), uploader).await.unwrap();
    assert!(java_probe(&store, &done).await.is_none());
    let rust = done
        .accept(&store, &context(4), BrokerProtocol::Rust, &policy())
        .await
        .unwrap();
    let cp = rust.publication().checkpoint();
    assert_eq!(
        (cp.writer_epoch, cp.visible_queue_offset, cp.index_visible_queue_offset),
        (4, 810, 810)
    );
    let reader = ObjectReader::new(store, policy(), ReadCacheLimits::default());
    let view = reader.open(&context(4), queue(), "Orders").await.unwrap().unwrap();
    let hits = reader
        .query(&context(4), &view, "from-java", 0..=i64::MAX, 10)
        .await
        .unwrap();
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].queue_offset, 809);
    assert_eq!(
        JavaV1Codec.decode_commit_log(&hits[0].bytes).unwrap().body,
        b"back in Java"
    );
}
