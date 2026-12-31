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

use super::super::contract::CloudObjectBackendContract;
use super::*;

#[test]
fn rejects_insecure_endpoints_and_incomplete_credentials() {
    for endpoint in [
        "http://example.org",
        "http://127.0.0.1/?signed=secret",
        "https://user:password@host",
    ] {
        let mut config = S3Config::new("bucket".to_owned(), "us-east-1".to_owned());
        config.endpoint = Some(endpoint.to_owned());
        assert!(matches!(S3Backend::new(config), Err(S3ConfigError::InvalidEndpoint)));
    }
    let config = S3Config::new("bucket".to_owned(), "us-east-1".to_owned()).with_credentials(
        "id".to_owned(),
        String::new(),
        None,
    );
    assert!(matches!(
        S3Backend::new(config),
        Err(S3ConfigError::IncompleteCredentials)
    ));
}

#[test]
fn provider_messages_never_leak_into_public_errors() {
    let ctx = super::super::contract::request();
    let call = Call::new(&ctx, BACKEND, Operation::CompareAndSwap, "sensitive-key");
    for (source, kind) in [
        (ErrorKind::RateLimited, Kind::Throttled),
        (ErrorKind::PermissionDenied, Kind::PermissionDenied),
        (ErrorKind::ChecksumMismatch, Kind::ChecksumMismatch),
        (ErrorKind::ConditionNotMatch, Kind::PreconditionFailed),
    ] {
        let error = translate(call, opendal::Error::new(source, "signed-url-with-secret"));
        assert_eq!(error.kind, kind);
        let message = format!("{error:?} {error}");
        assert!(!message.contains("sensitive-key") && !message.contains("secret"));
    }
}

#[tokio::test]
async fn abandoned_uploads_do_not_use_up_the_session_limit() {
    // Nothing listens on this port, so every request fails at once.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut config = S3Config::new("bucket".to_owned(), "us-east-1".to_owned()).with_credentials(
        "id".to_owned(),
        "secret".to_owned(),
        None,
    );
    config.endpoint = Some(format!("http://127.0.0.1:{port}"));
    let backend = S3Backend::new(config).unwrap();
    let ctx = super::super::contract::request();
    let data = Bytes::from(vec![0; PART_SIZE + 1]);
    let hash = Digest::of(&data);
    let begin = async |key: &str| backend.begin_multipart(&ctx, key, data.len() as u64, hash).await;
    // One session fails in a request. The owner of the other one goes away.
    let failed = begin("failed").await.unwrap();
    let mut receipts = Vec::new();
    for (number, part) in [(1, data.slice(..PART_SIZE)), (2, data.slice(PART_SIZE..))] {
        receipts.push(backend.upload_part(&ctx, &failed, number, part).await.unwrap());
    }
    assert!(backend.complete_multipart(&ctx, &failed, &receipts).await.is_err());
    let mut short = ctx.clone();
    short.deadline = tokio::time::Instant::now() + std::time::Duration::from_millis(500);
    backend
        .begin_multipart(&short, "expired", data.len() as u64, hash)
        .await
        .unwrap();
    begin("first").await.unwrap();
    tokio::time::sleep_until(short.deadline).await;
    begin("second").await.unwrap();
    // Sessions in use still count.
    assert_eq!(begin("third").await.unwrap_err().kind, Kind::QuotaExceeded);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated writable S3 or MinIO test bucket"]
async fn s3_backend_contract() {
    let required = |name: &str| std::env::var(name).unwrap_or_else(|_| panic!("missing {name}"));
    let mut config = S3Config::new(
        required("TIERED_S3_BUCKET"),
        std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into()),
    )
    .with_credentials(
        required("AWS_ACCESS_KEY_ID"),
        required("AWS_SECRET_ACCESS_KEY"),
        std::env::var("AWS_SESSION_TOKEN").ok(),
    );
    config.endpoint = Some(required("TIERED_S3_ENDPOINT"));
    let backend = S3Backend::new(config).unwrap();
    let prefix = format!("rocketmq-contract/{:032x}", rand::random::<u128>());
    backend
        .check_startup(&super::super::contract::request(), &prefix)
        .await
        .unwrap();
    CloudObjectBackendContract::run(backend.clone(), prefix.clone()).await;
    // Some S3-compatible services enforce If-None-Match for PutObject only.
    // Check CompleteMultipartUpload separately, with an intervening winner.
    let ctx = super::super::contract::request();
    let key = format!("{prefix}/multipart-conflict");
    let bytes = Bytes::from(vec![9; PART_SIZE + 1]);
    let upload = backend
        .begin_multipart(&ctx, &key, bytes.len() as u64, Digest::of(&bytes))
        .await
        .unwrap();
    let first = backend
        .upload_part(&ctx, &upload, 1, bytes.slice(..PART_SIZE))
        .await
        .unwrap();
    let last = backend
        .upload_part(&ctx, &upload, 2, bytes.slice(PART_SIZE..))
        .await
        .unwrap();
    let winner = backend
        .put_if_absent(&ctx, &key, Bytes::from_static(b"winner"))
        .await
        .unwrap();
    assert_eq!(
        backend
            .complete_multipart(&ctx, &upload, &[first, last])
            .await
            .unwrap_err()
            .kind,
        Kind::Conflict
    );
    backend.abort_multipart(&ctx, &upload).await.unwrap();
    assert_eq!(backend.head(&ctx, &key).await.unwrap().version, winner);
    assert_eq!(backend.delete_batch(&ctx, &[key]).await.unwrap().outcomes, vec![Ok(())]);
}
