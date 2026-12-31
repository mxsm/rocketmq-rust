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

use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;

use super::super::backend::{Fault, MemoryObjectBackend, Operation};
use super::super::{ChunkManifestV1, ChunkV1, ObjectKind, ObjectRef, Profile, QueueId};
use super::*;

type Store = ObjectMetadataStore<MemoryObjectBackend>;
type Session = WriterSession<MemoryObjectBackend>;

fn context(epoch: u64) -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(5), epoch, epoch)
}

fn initial() -> QueueCheckpointV1 {
    QueueCheckpointV1 {
        queue: QueueId::new("east", "broker", 1, 0).unwrap(),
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

async fn active() -> (Store, Session) {
    let store = Store::new(MemoryObjectBackend::default()).unwrap();
    let session = Session::acquire(&store, &context(1), WriterId::fresh(), &initial())
        .await
        .unwrap();
    (store, session)
}

async fn append(session: &mut Session, value: u8) {
    let mut next = session.publication().successor();
    let ctx = context(next.writer_epoch);
    let offset = next.visible_queue_offset;
    let log = Bytes::from(vec![value]);
    let cq = Bytes::from(vec![value; 20]);
    let chunk = ChunkV1 {
        commit_log_pages: Vec::new(),
        consume_queue_pages: Vec::new(),
        commit_log: ObjectRef::new(ObjectKind::CommitLog, offset, offset + 1, &log).unwrap(),
        consume_queue: ObjectRef::new(ObjectKind::ConsumeQueue, offset, offset + 1, &cq).unwrap(),
        first_timestamp_ms: 100,
        last_timestamp_ms: 100,
    };
    let manifest = ChunkManifestV1 {
        index: None,
        queue: next.queue,
        source_epoch: next.source_epoch,
        chunks: vec![chunk.clone()],
    };
    let reference = manifest.reference().unwrap();
    for (object, bytes) in [
        (chunk.commit_log, log),
        (chunk.consume_queue, cq),
        (reference, Bytes::from(manifest.encode().unwrap())),
    ] {
        let key = object.key(next.queue, next.source_epoch);
        session
            .store()
            .backend()
            .put_if_absent(&ctx, &key, bytes)
            .await
            .unwrap();
    }
    next.visible_queue_offset += 1;
    next.source_commit_log_offset += 1;
    next.manifests.push(reference);
    session.publish(&ctx, &next).await.unwrap();
}

#[tokio::test]
async fn one_writer_per_term_and_no_takeover_based_on_time() {
    let store = Store::new(MemoryObjectBackend::default()).unwrap();
    let seed = initial();
    let ctx = context(77);
    let first = WriterId::fresh();
    let second = WriterId::fresh();
    assert_ne!(first, second);
    let (a, b) = tokio::join!(
        Session::acquire(&store, &ctx, first, &seed),
        Session::acquire(&store, &ctx, second, &seed)
    );
    let (winner, owner, other) = match (a, b) {
        (Ok(winner), Err(MetadataError::Fenced)) => (winner, first, second),
        (Err(MetadataError::Fenced), Ok(winner)) => (winner, second, first),
        _ => panic!("exactly one master must acquire the remote term"),
    };
    assert_eq!(winner.publication().checkpoint().writer_id, owner.digest());
    let repeat = Session::acquire(&store, &ctx, owner, &seed).await.unwrap();
    assert_eq!(repeat.publication(), winner.publication());
    let late = QueueCheckpointV1 {
        created_at_ms: u64::MAX,
        ..seed
    };
    for epoch in [76, 77] {
        assert!(matches!(
            Session::acquire(&store, &context(epoch), other, &late).await,
            Err(MetadataError::Fenced)
        ));
    }
    let mut forged = winner.publication().successor();
    forged.writer_id = other.digest();
    assert_eq!(
        store.publish(&ctx, Some(winner.publication()), &forged).await,
        Err(MetadataError::Fenced)
    );
}

#[tokio::test]
async fn two_brokers_keep_one_copy_of_each_position_across_takeover() {
    let (store, mut old) = active().await;
    append(&mut old, b'a').await;
    let stale = old.publication().successor();
    let ctx = context(2);
    let mut current = Session::acquire(&store, &ctx, WriterId::fresh(), &initial())
        .await
        .unwrap();
    assert_eq!(current.publication().checkpoint().visible_queue_offset, 1);
    assert_eq!(old.publish(&context(1), &stale).await, Err(MetadataError::Fenced));
    assert_eq!(old.state(), WriterState::Fenced);
    assert_eq!(old.refresh(&ctx).await, Err(MetadataError::Fenced));
    append(&mut current, b'b').await;
    let queue = stale.queue;
    let cache = store.rebuild(&ctx, &[queue]).await.unwrap();
    let recovered = cache.get(queue).unwrap().checkpoint();
    assert_eq!(recovered.visible_queue_offset, 2);
    let mut bodies = Vec::new();
    for reference in &recovered.manifests {
        let chunk = &cache.manifest(queue, reference.sha256).unwrap().chunks[0];
        let key = chunk.commit_log.key(queue, recovered.source_epoch);
        bodies.extend_from_slice(&store.backend().get_range(&ctx, &key, 0..1).await.unwrap());
    }
    assert_eq!(bodies, b"ab");
    current.fence();
    let next = current.publication().successor();
    assert_eq!(current.publish(&ctx, &next).await, Err(MetadataError::Fenced));
}

async fn stage(store: &Store) -> (MultipartUpload, UploadedPart) {
    let ctx = context(1);
    let object = ObjectRef::new(ObjectKind::CommitLog, 0, 3, b"abc").unwrap();
    let key = object.key(initial().queue, 1);
    let upload = store
        .backend()
        .begin_multipart(&ctx, &key, 3, object.sha256)
        .await
        .unwrap();
    let part = store
        .backend()
        .upload_part(&ctx, &upload, 1, Bytes::from_static(b"abc"))
        .await
        .unwrap();
    (upload, part)
}

#[tokio::test]
async fn a_former_owner_can_only_abort_its_pending_upload_after_takeover() {
    let (store, mut old) = active().await;
    let (upload, part) = stage(&store).await;
    let ctx = context(2);
    let mut owner = Session::acquire(&store, &ctx, WriterId::fresh(), &initial())
        .await
        .unwrap();
    let parts = [part];
    assert_eq!(
        old.complete_multipart(&context(1), &upload, &parts).await,
        Err(MetadataError::Fenced)
    );
    assert_eq!(old.state(), WriterState::Fenced);
    assert_eq!(
        owner.complete_multipart(&ctx, &upload, &parts).await,
        Err(MetadataError::Fenced)
    );
    assert_eq!(owner.state(), WriterState::Active);
    assert_eq!(
        store.backend().head(&ctx, &upload.key).await.unwrap_err().kind,
        Kind::NotFound
    );
    store.backend().abort_multipart(&ctx, &upload).await.unwrap();
}

#[tokio::test]
async fn lost_multipart_response_does_not_advance_the_checkpoint() {
    let (store, mut session) = active().await;
    let (upload, part) = stage(&store).await;
    store
        .backend()
        .inject(Operation::CompleteMultipart, Fault::TimeoutAfter);
    let ctx = context(1);
    let version = session.complete_multipart(&ctx, &upload, &[part]).await.unwrap();
    assert_eq!(store.backend().head(&ctx, &upload.key).await.unwrap().version, version);
    assert_eq!(session.publication().checkpoint().visible_queue_offset, 0);
}

#[tokio::test]
async fn a_source_change_publishes_an_empty_namespace_and_rejects_old_uploads() {
    let (store, mut session) = active().await;
    append(&mut session, b'x').await;
    let old = session.publication().checkpoint().clone();
    let (upload, part) = stage(&store).await;
    let ctx = context(1);
    let mut mixed = session.publication().successor();
    mixed.source_epoch = 2;
    assert_eq!(
        store.publish(&ctx, Some(session.publication()), &mixed).await,
        Err(MetadataError::Invalid(FormatError::WrongObject))
    );
    let boundary = session.start_source(&ctx, 2, 0, 0).await.unwrap().checkpoint();
    assert!(boundary.manifests.is_empty());
    assert_eq!(boundary.source_commit_log_offset, 0);
    assert_eq!(
        session.complete_multipart(&ctx, &upload, &[part]).await,
        Err(MetadataError::Fenced)
    );
    assert!(session.start_source(&ctx, 1, 0, 0).await.is_err());
    append(&mut session, b'x').await;
    let new = session.publication().checkpoint();
    assert_eq!(old.visible_queue_offset, new.visible_queue_offset);
    assert_ne!(old.manifests[0].key(old.queue, 1), new.manifests[0].key(new.queue, 2));
    assert_ne!(
        upload.key,
        ObjectRef::new(ObjectKind::CommitLog, 0, 3, b"abc")
            .unwrap()
            .key(new.queue, 2)
    );
}

#[test]
fn every_copy_and_deletion_transition_is_explicit() {
    use CopyState::*;
    let states = [
        CopyStarted,
        Uploading,
        Verifying,
        CopyFinished,
        Aborted,
        DeleteStarted,
        DeleteFinished,
    ];
    let allowed = [
        (CopyStarted, Uploading),
        (CopyStarted, Aborted),
        (Uploading, Verifying),
        (Uploading, CopyStarted),
        (Verifying, CopyFinished),
        (Verifying, CopyStarted),
        (CopyFinished, DeleteStarted),
        (DeleteStarted, DeleteStarted),
        (DeleteStarted, DeleteFinished),
    ];
    for from in states {
        for to in states {
            let mut state = from;
            let result = state.transition(to);
            if allowed.contains(&(from, to)) {
                assert_eq!(result, Ok(()));
                assert_eq!(state, to);
            } else {
                assert_eq!(result, Err(InvalidTransition { from, to }));
                assert_eq!(state, from);
            }
        }
    }
}

#[tokio::test]
async fn incompatible_candidate_does_not_displace_the_healthy_writer() {
    let (store, mut first) = active().await;
    let before = first.publication().digest();
    let initial = initial();
    let rejected = Session::acquire_checked(&store, &context(2), &WriterId::fresh().into(), &initial, |cp| {
        cp.source_epoch == 99
    })
    .await;
    assert!(matches!(rejected, Err(MetadataError::Invalid(FormatError::Conflict))));
    assert_eq!(first.refresh(&context(1)).await.unwrap().digest(), before);
    append(&mut first, 42).await;
}

#[tokio::test]
async fn a_restarted_store_continues_its_term_and_ends_the_former_writer() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("config").join("writers.json");
    let copy = root.path().join("copy.json");
    let store = Store::new(MemoryObjectBackend::default()).unwrap();
    let (ctx, seed) = (context(1), initial());
    let acquire = |writer: WriterIdentity| {
        let (store, ctx, seed) = (&store, &ctx, &seed);
        async move { Session::acquire_checked(store, ctx, &writer, seed, |_| true).await }
    };
    let first = WriterIdentity::open(&file).await.unwrap();
    let mut old = acquire(first.clone()).await.unwrap();
    append(&mut old, b'a').await;
    std::fs::copy(&file, &copy).unwrap();
    assert!(matches!(
        acquire(WriterId::fresh().into()).await,
        Err(MetadataError::Fenced)
    ));

    // The deletion of a crashed process stays pending in the next one.
    let next = old.publication().successor();
    let sweep = Some(DeletionV1::Sweep(Digest::of(b"page")));
    old.commit_deletion(&ctx, &next, sweep).await.unwrap();
    let second = WriterIdentity::open(&file).await.unwrap();
    assert_ne!(first.id(), second.id());
    // A takeover that did not reach the bucket is tried again.
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
    let lost = acquire(second.clone()).await.map(|_| ()).unwrap_err();
    assert!(matches!(lost, MetadataError::Backend(_)), "{lost:?}");
    let mut current = acquire(second).await.unwrap();
    assert_eq!(current.publication().deletion(), sweep);
    let next = current.publication().successor();
    current.commit_deletion(&ctx, &next, None).await.unwrap();
    append(&mut current, b'b').await;

    let stale = old.publication().successor();
    let late = old.commit_deletion(&ctx, &stale, None).await;
    assert_eq!(late, Err(MetadataError::Fenced));
    assert!(matches!(acquire(first).await, Err(MetadataError::Fenced)));
    // The copy was made before the second start, so it cannot prove anything.
    let copied = WriterIdentity::open(&copy).await.unwrap();
    assert!(matches!(acquire(copied).await, Err(MetadataError::Fenced)));

    let third = acquire(WriterIdentity::open(&file).await.unwrap()).await.unwrap();
    let queue = seed.queue;
    let cache = store.rebuild(&ctx, &[queue]).await.unwrap();
    assert_eq!(cache.get(queue), Some(third.publication()));
    assert_eq!(third.publication().checkpoint().visible_queue_offset, 2);
}

#[tokio::test]
async fn writer_ids_are_kept_in_a_bounded_file_and_damage_is_reported() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("writers.json");
    let old: Vec<_> = (0_u32..1000).map(|n| Digest::of(&n.to_be_bytes())).collect();
    std::fs::write(&file, serde_json::to_vec(&old).unwrap()).unwrap();
    let writer = WriterIdentity::open(&file).await.unwrap();
    assert!(writer.was(old[0]) && writer.was(old[999]));
    let kept: Vec<Digest> = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    assert_eq!((kept.len(), kept[0], kept[999]), (1000, old[1], writer.id().digest()));
    std::fs::write(&file, b"[\"").unwrap();
    assert!(WriterIdentity::open(&file).await.is_err());
    assert_eq!(std::fs::read(&file).unwrap(), b"[\"");
}
