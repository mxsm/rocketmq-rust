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

//! All implementations run this same suite against a fresh, isolated namespace.
//! Remote services can invoke it from their own ignored, opt-in test.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use tokio::sync::Barrier;
use tokio::task::JoinSet;

use super::CloudStoreErrorKind as Kind;
use super::*;

pub(super) fn request() -> RequestContext {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    RequestContext::new(
        Instant::now() + Duration::from_secs(60),
        NEXT.fetch_add(1, Ordering::Relaxed),
        5,
    )
}

pub(crate) struct CloudObjectBackendContract<B> {
    backend: B,
    prefix: String,
}

impl<B: CloudObjectBackend> CloudObjectBackendContract<B> {
    pub(crate) async fn run(backend: B, prefix: String) {
        assert!(!prefix.is_empty() && !prefix.ends_with('/'));
        assert!(backend.capabilities().supports_conditional_publication());
        let suite = Self { backend, prefix };
        suite.create_and_range().await;
        suite.compare_and_swap().await;
        suite.multipart().await;
        suite.paging_and_deletes().await;
        suite.budgets().await;
    }

    async fn delete(&self, keys: &[String]) {
        let result = self.backend.delete_batch(&request(), keys).await.unwrap();
        assert_eq!(result.outcomes, vec![Ok(()); keys.len()]);
    }

    async fn create_and_range(&self) {
        let key = format!("{}/测试/α +%#?", self.prefix);
        let empty = format!("{}/empty", self.prefix);
        let b = &self.backend;
        let data = Bytes::from_static(b"abcdef");
        let checked = request().with_checksum(Digest::of(&data));
        assert_eq!(b.head(&request(), &key).await.unwrap_err().kind, Kind::NotFound);
        assert_eq!(
            b.put_if_absent(&checked, &key, Bytes::new()).await.unwrap_err().kind,
            Kind::ChecksumMismatch
        );
        let version = b.put_if_absent(&checked, &key, data.clone()).await.unwrap();
        assert_eq!(b.put_if_absent(&request(), &key, data.clone()).await.unwrap(), version);
        assert_eq!(
            b.put_if_absent(&request(), &key, Bytes::new()).await.unwrap_err().kind,
            Kind::Conflict
        );
        let head = b.head(&request(), &key).await.unwrap();
        assert_eq!(head.size, 6);
        assert_eq!(head.version, version);
        if let Some(checksum) = head.checksum {
            assert_eq!(checksum, Digest::of(&data));
        }
        assert_eq!(b.get_range(&checked, &key, 0..6).await.unwrap(), data);
        assert_eq!(&b.get_range(&request(), &key, 2..6).await.unwrap()[..], b"cdef");
        assert!(b.get_range(&request(), &key, 6..6).await.unwrap().is_empty());
        assert_eq!(
            b.get_range(&checked, &key, 1..4).await.unwrap_err().kind,
            Kind::ChecksumMismatch
        );
        for range in [0..7, 7..7, 1..u64::MAX, Range { start: 2, end: 1 }] {
            assert_eq!(
                b.get_range(&request(), &key, range).await.unwrap_err().kind,
                Kind::InvalidRange
            );
        }
        b.put_if_absent(&request(), &empty, Bytes::new()).await.unwrap();
        assert_eq!(b.head(&request(), &empty).await.unwrap().size, 0);
        assert!(b.get_range(&request(), &empty, 0..0).await.unwrap().is_empty());
        assert_eq!(
            b.get_range(&request(), &empty, 0..1).await.unwrap_err().kind,
            Kind::InvalidRange
        );
        self.delete(&[key, empty]).await;
    }

    async fn compare_and_swap(&self) {
        let key = format!("{}/CURRENT", self.prefix);
        let b = &self.backend;
        let version = b
            .put_if_absent(&request(), &key, Bytes::from_static(b"first"))
            .await
            .unwrap();
        let mut writers = JoinSet::new();
        let barrier = Arc::new(Barrier::new(100));
        for n in 0u8..100 {
            let b = b.clone();
            let key = key.clone();
            let expected = version.clone();
            let barrier = barrier.clone();
            writers.spawn(async move {
                barrier.wait().await;
                let bytes = Bytes::copy_from_slice(&[n]);
                (n, b.compare_and_swap(&request(), &key, &expected, bytes).await)
            });
        }
        let mut winners = Vec::new();
        while let Some(writer) = writers.join_next().await {
            let (n, result) = writer.unwrap();
            match result {
                Ok(version) => winners.push((n, version)),
                Err(error) => assert_eq!(error.kind, Kind::PreconditionFailed),
            }
        }
        assert_eq!(winners.len(), 1);
        assert_eq!(b.head(&request(), &key).await.unwrap().version, winners[0].1);
        assert_eq!(b.get_range(&request(), &key, 0..1).await.unwrap()[0], winners[0].0);
        assert_eq!(
            b.compare_and_swap(&request(), &key, &version, Bytes::new())
                .await
                .unwrap_err()
                .kind,
            Kind::PreconditionFailed
        );
        self.delete(&[key]).await;
    }

    async fn multipart(&self) {
        let key = format!("{}/multipart", self.prefix);
        let b = &self.backend;
        let part_size = b.capabilities().min_part_size.unwrap().max(3);
        let data = Bytes::from(vec![7; part_size + 2]);
        let checksum = Digest::of(&data);
        let upload = b
            .begin_multipart(&request(), &key, data.len() as u64, checksum)
            .await
            .unwrap();
        let first = b
            .upload_part(&request(), &upload, 1, data.slice(..part_size))
            .await
            .unwrap();
        assert_eq!(
            b.upload_part(&request(), &upload, 1, data.slice(..part_size))
                .await
                .unwrap(),
            first
        );
        let last = b
            .upload_part(&request(), &upload, 2, data.slice(part_size..))
            .await
            .unwrap();
        assert_eq!(b.head(&request(), &key).await.unwrap_err().kind, Kind::NotFound);
        let unordered = [last.clone(), first.clone()];
        assert_eq!(
            b.complete_multipart(&request(), &upload, &unordered)
                .await
                .unwrap_err()
                .kind,
            Kind::InvalidRequest
        );
        let version = b.complete_multipart(&request(), &upload, &[first, last]).await.unwrap();
        assert_eq!(confirm_multipart(b, &request(), &upload).await.unwrap(), Some(version));
        let checked = request().with_checksum(checksum);
        assert_eq!(b.get_range(&checked, &key, 0..data.len() as u64).await.unwrap(), data);
        self.delete(std::slice::from_ref(&key)).await;

        let abandoned = b
            .begin_multipart(&request(), &key, data.len() as u64, checksum)
            .await
            .unwrap();
        b.upload_part(&request(), &abandoned, 1, data.slice(..part_size))
            .await
            .unwrap();
        b.abort_multipart(&request(), &abandoned).await.unwrap();
        b.abort_multipart(&request(), &abandoned).await.unwrap();
        assert_eq!(b.head(&request(), &key).await.unwrap_err().kind, Kind::NotFound);
    }

    async fn paging_and_deletes(&self) {
        let prefix = format!("{}/pages/", self.prefix);
        let keys: Vec<_> = (0..5).map(|i| format!("{prefix}object-{i}")).collect();
        let other = format!("{}/pages-extra/one", self.prefix);
        let b = &self.backend;
        for key in keys.iter().chain([&other]) {
            b.put_if_absent(&request(), key, Bytes::new()).await.unwrap();
        }
        let mut seen = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let page = b.list_page(&request(), &prefix, token.as_deref(), 2).await.unwrap();
            assert!((1..=2).contains(&page.keys.len()));
            seen.extend(page.keys);
            assert!(seen.len() <= keys.len());
            if page.next.is_none() {
                break;
            }
            assert_ne!(token, page.next);
            token = page.next;
        }
        seen.sort();
        assert_eq!(seen, keys);
        for limit in [0, 1001] {
            assert_eq!(
                b.list_page(&request(), &prefix, None, limit).await.unwrap_err().kind,
                Kind::InvalidRequest
            );
        }
        self.delete(&keys).await;
        self.delete(&keys).await;
        assert_eq!(b.head(&request(), &keys[1]).await.unwrap_err().kind, Kind::NotFound);
        assert!(b.list_page(&request(), &prefix, None, 2).await.unwrap().keys.is_empty());
        assert!(b.head(&request(), &other).await.is_ok());
        self.delete(&[other]).await;
    }

    async fn budgets(&self) {
        let key = format!("{}/cancel", self.prefix);
        let b = &self.backend;
        let mut expired = request();
        expired.deadline = Instant::now();
        assert_eq!(
            b.put_if_absent(&expired, &key, Bytes::new()).await.unwrap_err().kind,
            Kind::Timeout
        );
        let cancelled = request();
        cancelled.cancellation.cancel();
        assert_eq!(
            b.put_if_absent(&cancelled, &key, Bytes::new()).await.unwrap_err().kind,
            Kind::Cancelled
        );
        assert_eq!(b.head(&request(), &key).await.unwrap_err().kind, Kind::NotFound);
    }
}
