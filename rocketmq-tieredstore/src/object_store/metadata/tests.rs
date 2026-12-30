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

use tokio::time::Instant;

use super::super::backend::{Fault, MemoryObjectBackend, Operation};
use super::super::{ChunkManifestV1, ChunkV1, ObjectKind, ObjectRef, Profile, StorageFormat};
use super::*;

fn context() -> RequestContext {
    RequestContext::new(Instant::now() + Duration::from_secs(10), 10, 1)
}

fn initial() -> QueueCheckpointV1 {
    QueueCheckpointV1 {
        queue: QueueId::new("east", "broker-a", 17, 2).unwrap(),
        profile: Profile::default(),
        coverage: None,
        policy_epoch: 1,
        policy_sha256: Digest::of(b"java"),
        writer_id: Digest::of(b"first"),
        writer_epoch: 1,
        source_epoch: 1,
        previous: None,
        min_queue_offset: 0,
        visible_queue_offset: 0,
        source_commit_log_offset: 0,
        manifests: vec![],
        index_generation: None,
        index_visible_queue_offset: 0,
        created_at_ms: 100,
    }
}

async fn seeded() -> (ObjectMetadataStore<MemoryObjectBackend>, Publication) {
    let store = ObjectMetadataStore::new(MemoryObjectBackend::default()).unwrap();
    let published = store.publish(&context(), None, &initial()).await.unwrap();
    (store, published)
}

#[tokio::test]
async fn crash_after_the_checkpoint_write_keeps_the_previous_queue_visible() {
    let (store, published) = seeded().await;
    let next = published.successor();
    let ctx = context();
    store.backend().inject(Operation::CompareAndSwap, Fault::TimeoutBefore);
    let result = store.publish(&ctx, Some(&published), &next).await;
    assert!(matches!(result, Err(MetadataError::Backend(error)) if error.kind == Kind::Timeout));
    let orphan = CurrentV1::for_checkpoint(&next).unwrap().checkpoint_key();
    assert!(store.backend().head(&ctx, &orphan).await.is_ok());
    let actual = store.load(&ctx, next.queue).await.unwrap().unwrap();
    assert_eq!(actual, published);
    // An explicit retry reuses the orphan, then conditionally advances CURRENT.
    let retried = store.publish(&ctx, Some(&actual), &next).await.unwrap();
    assert_eq!(retried.checkpoint(), &next);
}

#[tokio::test]
async fn lost_create_and_cas_responses_are_confirmed_without_a_second_swap() {
    let backend = MemoryObjectBackend::default();
    let store = ObjectMetadataStore::new(backend.clone()).unwrap();
    let ctx = context();
    let first = initial();
    backend.inject(Operation::PutIfAbsent, Fault::TimeoutAfter);
    backend.inject_for_key(Operation::PutIfAbsent, &first.queue.current_key(), Fault::TimeoutAfter);
    let published = store.publish(&ctx, None, &first).await.unwrap();
    assert_eq!(published.checkpoint(), &first);
    let next = published.successor();
    backend.inject(Operation::CompareAndSwap, Fault::TimeoutAfter);
    backend.inject(Operation::CompareAndSwap, Fault::Fail(Kind::PermissionDenied));
    let committed = store.publish(&ctx, Some(&published), &next).await.unwrap();
    assert_eq!(committed.checkpoint(), &next);
    assert_eq!(Some(committed.clone()), store.load(&ctx, first.queue).await.unwrap());
    let third = committed.successor();
    assert!(matches!(
        store.publish(&ctx, Some(&committed), &third).await,
        Err(MetadataError::Backend(error)) if error.kind == Kind::PermissionDenied
    ));
}

#[tokio::test]
async fn competing_proposals_cannot_rebase_themselves_onto_the_winner() {
    let (store, published) = seeded().await;
    let left = published.successor();
    let right = QueueCheckpointV1 {
        created_at_ms: 234,
        ..left.clone()
    };
    let ctx = context();
    let (a, b) = tokio::join!(
        store.publish(&ctx, Some(&published), &left),
        store.publish(&ctx, Some(&published), &right)
    );
    let winner = match (a, b) {
        (Ok(winner), Err(MetadataError::Conflict)) | (Err(MetadataError::Conflict), Ok(winner)) => winner,
        pair => panic!("expected a single distinct publication, got {pair:?}"),
    };
    assert_eq!(store.load(&ctx, left.queue).await.unwrap().as_ref(), Some(&winner));
    // Retrying the winner's exact proposal is idempotent even with the old token.
    assert_eq!(
        store
            .publish(&ctx, Some(&published), winner.checkpoint())
            .await
            .unwrap(),
        winner
    );
    assert_eq!(
        store.publish(&ctx, Some(&winner), &left).await,
        Err(MetadataError::Conflict)
    );
}

#[tokio::test]
async fn corrupt_or_missing_targets_never_turn_into_an_empty_queue() {
    let (store, published) = seeded().await;
    let ctx = context();
    let id = published.checkpoint().queue;
    let key = CurrentV1::for_checkpoint(published.checkpoint())
        .unwrap()
        .checkpoint_key();
    for object in [&key, &id.current_key()] {
        store
            .backend()
            .inject_for_key(Operation::GetRange, object, Fault::CorruptRead);
        assert_eq!(
            store.load(&ctx, id).await,
            Err(MetadataError::Corrupt(FormatError::DigestMismatch))
        );
    }
    let next = published.successor();
    store.publish(&ctx, Some(&published), &next).await.unwrap();
    store.backend().delete_batch(&ctx, &[key]).await.unwrap();
    assert!(matches!(
        store.rebuild(&ctx, &[id]).await,
        Err(MetadataError::MissingObject)
    ));
    let current = CurrentV1::for_checkpoint(&next).unwrap().checkpoint_key();
    store.backend().delete_batch(&ctx, &[current]).await.unwrap();
    assert_eq!(store.load(&ctx, id).await, Err(MetadataError::MissingObject));
}

#[tokio::test]
async fn fresh_cache_restores_the_chain_and_message_bytes_without_listing() {
    let (store, published) = seeded().await;
    let ctx = context();
    let mut next = published.successor();
    let id = next.queue;
    let backend = store.backend().clone();
    let log = Bytes::from_static(b"message");
    let cq = Bytes::from_static(&[0; 20]);
    let chunk = ChunkV1 {
        commit_log_pages: Vec::new(),
        consume_queue_pages: Vec::new(),
        commit_log: ObjectRef::new(ObjectKind::CommitLog, 0, 7, &log).unwrap(),
        consume_queue: ObjectRef::new(ObjectKind::ConsumeQueue, 0, 1, &cq).unwrap(),
        first_timestamp_ms: 10,
        last_timestamp_ms: 10,
    };
    let manifest = ChunkManifestV1 {
        index: None,
        queue: id,
        source_epoch: 1,
        chunks: vec![chunk.clone()],
    };
    let reference = manifest.reference().unwrap();
    next.manifests.push(reference);
    next.visible_queue_offset = 1;
    next.source_commit_log_offset = 7;
    for (object, bytes) in [
        (reference, Bytes::from(manifest.encode().unwrap())),
        (chunk.commit_log, log.clone()),
        (chunk.consume_queue, cq),
    ] {
        assert_eq!(
            store.publish(&ctx, Some(&published), &next).await,
            Err(MetadataError::MissingObject)
        );
        backend.put_if_absent(&ctx, &object.key(id, 1), bytes).await.unwrap();
    }
    store.publish(&ctx, Some(&published), &next).await.unwrap();
    drop(store);
    drop(published);

    backend.inject(Operation::ListPage, Fault::Fail(Kind::PermissionDenied));
    let reopened = ObjectMetadataStore::new(backend.clone()).unwrap();
    let empty = QueueId {
        topic_id: id.topic_id + 1,
        ..id
    };
    let cache = reopened.rebuild(&ctx, &[id, id, empty]).await.unwrap();
    assert_eq!(cache.get(id).unwrap().checkpoint(), &next);
    assert!(cache.get(empty).is_none());
    let restored = &cache.manifest(id, reference.sha256).unwrap().chunks[0];
    let key = restored.commit_log.key(id, next.source_epoch);
    let bytes = backend
        .get_range(&ctx, &key, 0..restored.commit_log.size)
        .await
        .unwrap();
    restored.commit_log.verify(&bytes).unwrap();
    assert_eq!(bytes, log);
    assert_eq!(
        backend.list_page(&ctx, "", None, 1).await.unwrap_err().kind,
        Kind::PermissionDenied
    );
}

#[tokio::test]
async fn profile_and_policy_updates_must_follow_their_published_generation() {
    let (store, first) = seeded().await;
    let mut next = first.successor();
    next.profile.storage_format = StorageFormat::NativeV1;
    let ctx = context();
    assert_eq!(
        store.publish(&ctx, Some(&first), &next).await,
        Err(MetadataError::Invalid(FormatError::Conflict))
    );
    next.profile = Profile::default();
    next.policy_sha256 = Digest::of(b"different rules");
    assert_eq!(
        store.publish(&ctx, Some(&first), &next).await,
        Err(MetadataError::Invalid(FormatError::Conflict))
    );
    next.policy_epoch += 1;
    assert_eq!(
        store.publish(&ctx, Some(&first), &next).await.unwrap().checkpoint(),
        &next
    );
}

#[tokio::test(start_paused = true)]
async fn expired_publication_budget_requires_a_fresh_read_before_retrying() {
    let (store, first) = seeded().await;
    store.backend().inject(Operation::CompareAndSwap, Fault::Stall);
    let next = first.successor();
    let result = store.publish(&context(), Some(&first), &next).await;
    assert!(matches!(result, Err(MetadataError::Backend(error)) if error.kind == Kind::Timeout));
    assert_eq!(store.load(&context(), next.queue).await.unwrap(), Some(first));
}
