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

use super::contract::{request, CloudObjectBackendContract};
use super::CloudStoreErrorKind as Kind;
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_passes_the_object_backend_contract() {
    CloudObjectBackendContract::run(MemoryObjectBackend::default(), "contract".to_owned()).await;
}

#[tokio::test]
async fn unknown_put_and_cas_outcomes_are_reconciled_from_the_object() {
    let backend = MemoryObjectBackend::default();
    let body = Bytes::from_static(b"v1");
    let key = "q/CURRENT";
    for fault in [Fault::TimeoutBefore, Fault::TimeoutAfter] {
        backend.inject(Operation::PutIfAbsent, fault.clone());
        assert_eq!(
            backend
                .put_if_absent(&request(), key, body.clone())
                .await
                .unwrap_err()
                .kind,
            Kind::Timeout
        );
        if fault == Fault::TimeoutBefore {
            assert_eq!(backend.head(&request(), key).await.unwrap_err().kind, Kind::NotFound);
        }
    }
    let version = backend.head(&request(), key).await.unwrap().version;
    assert_eq!(backend.put_if_absent(&request(), key, body).await.unwrap(), version);
    backend.inject(Operation::CompareAndSwap, Fault::TimeoutAfter);
    let next = Bytes::from_static(b"v2");
    assert_eq!(
        backend
            .compare_and_swap(&request(), key, &version, next.clone())
            .await
            .unwrap_err()
            .kind,
        Kind::Timeout
    );
    assert_ne!(backend.head(&request(), key).await.unwrap().version, version);
    assert_eq!(backend.get_range(&request(), key, 0..2).await.unwrap(), next);
    assert_eq!(
        backend
            .compare_and_swap(&request(), key, &version, next)
            .await
            .unwrap_err()
            .kind,
        Kind::PreconditionFailed
    );
}

#[tokio::test]
async fn multipart_retries_are_idempotent_and_lost_completion_is_recognized() {
    let backend = MemoryObjectBackend::default();
    let data = Bytes::from_static(b"payload");
    let upload = backend
        .begin_multipart(&request(), "chunk", 7, Digest::of(&data))
        .await
        .unwrap();
    for fault in [Fault::TimeoutBefore, Fault::TimeoutAfter] {
        backend.inject(Operation::UploadPart, fault);
        assert_eq!(
            backend
                .upload_part(&request(), &upload, 1, data.clone())
                .await
                .unwrap_err()
                .kind,
            Kind::Timeout
        );
    }
    assert_eq!(
        backend
            .upload_part(&request(), &upload, 1, Bytes::from_static(b"other"))
            .await
            .unwrap_err()
            .kind,
        Kind::Conflict
    );
    let parts = [backend.upload_part(&request(), &upload, 1, data.clone()).await.unwrap()];
    let mut wrong_epoch = request();
    wrong_epoch.writer_epoch += 1;
    assert_eq!(
        backend
            .complete_multipart(&wrong_epoch, &upload, &parts)
            .await
            .unwrap_err()
            .kind,
        Kind::Fenced
    );
    backend.inject(Operation::CompleteMultipart, Fault::TimeoutBefore);
    assert_eq!(
        backend
            .complete_multipart(&request(), &upload, &parts)
            .await
            .unwrap_err()
            .kind,
        Kind::Timeout
    );
    assert_eq!(confirm_multipart(&backend, &request(), &upload).await.unwrap(), None);

    backend.inject(Operation::CompleteMultipart, Fault::TimeoutAfter);
    assert_eq!(
        backend
            .complete_multipart(&request(), &upload, &parts)
            .await
            .unwrap_err()
            .kind,
        Kind::Timeout
    );
    let version = confirm_multipart(&backend, &request(), &upload).await.unwrap().unwrap();
    assert_eq!(backend.head(&request(), "chunk").await.unwrap().version, version);
    assert_eq!(backend.get_range(&request(), "chunk", 0..7).await.unwrap(), data);
    let wrong = MultipartUpload {
        checksum: Digest::of(b"xxxxxxx"),
        ..upload
    };
    assert_eq!(
        confirm_multipart(&backend, &request(), &wrong).await.unwrap_err().kind,
        Kind::Conflict
    );
}

#[tokio::test]
async fn multipart_never_publishes_bad_or_conflicting_payloads() {
    let b = MemoryObjectBackend::default();
    let key = "immutable";
    let data = Bytes::from_static(b"abc");
    let digest = Digest::of(&data);
    let upload = b.begin_multipart(&request(), key, 3, Digest::of(b"xyz")).await.unwrap();
    let part = b.upload_part(&request(), &upload, 1, data.clone()).await.unwrap();
    assert_eq!(
        b.complete_multipart(&request(), &upload, &[part])
            .await
            .unwrap_err()
            .kind,
        Kind::ChecksumMismatch
    );
    assert_eq!(b.head(&request(), key).await.unwrap_err().kind, Kind::NotFound);
    b.abort_multipart(&request(), &upload).await.unwrap();

    let upload = b.begin_multipart(&request(), key, 3, digest).await.unwrap();
    let part = b.upload_part(&request(), &upload, 1, data).await.unwrap();
    let mut forged = part.clone();
    forged.token.push('x');
    assert_eq!(
        b.complete_multipart(&request(), &upload, &[forged])
            .await
            .unwrap_err()
            .kind,
        Kind::PreconditionFailed
    );
    let original = b
        .put_if_absent(&request(), key, Bytes::from_static(b"xyz"))
        .await
        .unwrap();
    assert_eq!(
        b.complete_multipart(&request(), &upload, &[part])
            .await
            .unwrap_err()
            .kind,
        Kind::Conflict
    );
    assert_eq!(b.head(&request(), key).await.unwrap().version, original);
    b.abort_multipart(&request(), &upload).await.unwrap();
}

#[tokio::test]
async fn partial_deletes_report_individual_failures_and_validate_before_deleting() {
    let b = MemoryObjectBackend::default();
    let keys: Vec<String> = (0..5).map(|n| n.to_string()).collect();
    for key in &keys {
        b.put_if_absent(&request(), key, Bytes::new()).await.unwrap();
    }
    assert_eq!(
        b.delete_batch(&request(), &["0".into(), "../bad".into()])
            .await
            .unwrap_err()
            .kind,
        Kind::InvalidRequest
    );
    assert!(b.head(&request(), "0").await.is_ok());
    b.inject(Operation::DeleteBatch, Fault::FailDelete(vec![1, 3]));
    let batch = b.delete_batch(&request(), &keys).await.unwrap();
    assert_eq!(batch.outcomes.len(), keys.len());
    for (i, result) in batch.outcomes.iter().enumerate() {
        assert_eq!(result.is_err(), i == 1 || i == 3);
        assert_eq!(b.head(&request(), &keys[i]).await.is_ok(), result.is_err());
    }
    assert_eq!(
        b.delete_batch(&request(), &keys).await.unwrap().outcomes,
        vec![Ok(()); 5]
    );
}

#[tokio::test(start_paused = true)]
async fn cancellation_and_deadline_interrupt_a_stalled_request() {
    let b = MemoryObjectBackend::default();
    let key = "stalled";
    b.inject(Operation::PutIfAbsent, Fault::Stall);
    let ctx = request();
    let blocked = b.put_if_absent(&ctx, key, Bytes::new());
    tokio::pin!(blocked);
    tokio::select! {
        biased;
        result = &mut blocked => panic!("unexpected completion: {result:?}"),
        _ = std::future::ready(()) => (),
    }
    ctx.cancellation.cancel();
    assert_eq!(blocked.await.unwrap_err().kind, Kind::Cancelled);
    b.inject(Operation::PutIfAbsent, Fault::Stall);
    let ctx = request();
    assert_eq!(
        b.put_if_absent(&ctx, key, Bytes::new()).await.unwrap_err().kind,
        Kind::Timeout
    );
    assert!(Instant::now() >= ctx.deadline);
    assert_eq!(b.head(&request(), key).await.unwrap_err().kind, Kind::NotFound);
}

#[tokio::test]
async fn damage_and_throttling_are_typed_and_diagnostics_redact_the_key() {
    let b = MemoryObjectBackend::default();
    let key = "private/secret-key";
    let data = Bytes::from_static(b"private message");
    b.put_if_absent(&request(), key, data.clone()).await.unwrap();
    let retry_after = Duration::from_millis(500);
    b.inject(Operation::Head, Fault::Throttle { retry_after });
    let error = b.head(&request(), key).await.unwrap_err();
    assert_eq!(error.kind, Kind::Throttled);
    assert_eq!((error.status, error.retry_after), (Some(429), Some(retry_after)));
    assert_eq!(error.key_hash, Digest::of(key.as_bytes()));
    assert!(!format!("{error:?} {error}").contains("secret-key"));
    b.inject_for_key(Operation::GetRange, key, Fault::CorruptRead);
    assert_eq!(
        b.get_range(&request(), "other", 0..1).await.unwrap_err().kind,
        Kind::NotFound
    );
    assert_ne!(b.get_range(&request(), key, 0..15).await.unwrap(), data);
    let checked = request().with_checksum(Digest::of(&data));
    b.inject(Operation::GetRange, Fault::CorruptRead);
    let error = b.get_range(&checked, key, 0..15).await.unwrap_err();
    assert_eq!(error.kind, Kind::ChecksumMismatch);
    assert_eq!(b.get_range(&checked, key, 0..15).await.unwrap(), data);
}
