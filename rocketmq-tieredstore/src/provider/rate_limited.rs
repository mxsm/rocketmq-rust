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

//! Shared per-provider byte budgets. The two directions progress independently.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::sync::Notify;
use tokio::time::Instant;

use super::TieredStoreProvider;
use crate::file::{FileSegment, FileSegmentType, TieredFileSegment};

const NANOS: u128 = 1_000_000_000;

struct Balance {
    updated: Instant,
    // Fractional bytes in billionths, so repeated small reads never round up
    // to a whole token. Only the head waiter may accrue a larger burst.
    credit: u128,
    waiters: VecDeque<Arc<Notify>>,
}

impl Balance {
    fn refill(&mut self, rate: u128, capacity: u128) {
        let now = Instant::now();
        let earned = now.duration_since(self.updated).as_nanos().saturating_mul(rate);
        self.credit = self.credit.saturating_add(earned).min(capacity);
        self.updated = now;
    }
}

struct Bucket {
    rate: u128,
    balance: Mutex<Balance>,
}

impl Bucket {
    fn new(rate: u64) -> Self {
        Self {
            rate: rate.into(),
            balance: Mutex::new(Balance {
                updated: Instant::now(),
                credit: 0,
                waiters: VecDeque::new(),
            }),
        }
    }

    async fn acquire(&self, bytes: usize) {
        if self.rate == 0 || bytes == 0 {
            return;
        }
        let cost = bytes as u128 * NANOS;
        let burst = self.rate * NANOS;
        let ticket = {
            let mut state = self.balance.lock();
            if state.waiters.is_empty() {
                state.refill(self.rate, burst);
                if state.credit >= cost {
                    state.credit -= cost;
                    return;
                }
            }
            let wake = Arc::new(Notify::new());
            state.waiters.push_back(wake.clone());
            Ticket { bucket: self, wake }
        };

        loop {
            let delay = {
                let mut state = self.balance.lock();
                if state
                    .waiters
                    .front()
                    .is_some_and(|head| Arc::ptr_eq(head, &ticket.wake))
                {
                    // Debit only on admission. A cancelled wait cannot spend
                    // credit or leave a reservation ahead of its successor.
                    state.refill(self.rate, burst.max(cost));
                    if state.credit >= cost {
                        state.credit -= cost;
                        return;
                    }
                    let nanos = (cost - state.credit).div_ceil(self.rate);
                    Some(Duration::from_nanos(nanos.min(60 * NANOS) as u64))
                } else {
                    None
                }
            };
            match delay {
                Some(delay) => tokio::time::sleep(delay).await,
                None => ticket.wake.notified().await,
            }
        }
    }
}

struct Ticket<'a> {
    bucket: &'a Bucket,
    wake: Arc<Notify>,
}

impl Drop for Ticket<'_> {
    fn drop(&mut self) {
        let mut state = self.bucket.balance.lock();
        if let Some(index) = state.waiters.iter().position(|w| Arc::ptr_eq(w, &self.wake)) {
            state.waiters.remove(index);
            if index == 0 {
                state.refill(self.bucket.rate, self.bucket.rate * NANOS);
                if let Some(next) = state.waiters.front() {
                    next.notify_one();
                }
            }
        }
    }
}

struct Limits {
    upload: Bucket,
    download: Bucket,
}

/// Limit a custom backend or one of the built-in providers. Clones and
/// segments share a FIFO per direction. Zero leaves that direction unlimited.
/// An idle bucket saves at most one second of credit and starts empty.
#[derive(Clone)]
pub struct RateLimitedProvider<P> {
    inner: P,
    limits: Arc<Limits>,
}

impl<P> RateLimitedProvider<P> {
    pub fn new(inner: P, upload_bytes_per_second: u64, download_bytes_per_second: u64) -> Self {
        Self {
            inner,
            limits: Arc::new(Limits {
                upload: Bucket::new(upload_bytes_per_second),
                download: Bucket::new(download_bytes_per_second),
            }),
        }
    }
}

impl<P: TieredStoreProvider> TieredStoreProvider for RateLimitedProvider<P> {
    fn bind_task_group(&mut self, owner: &TaskGroup) -> Result<(), StoreError> {
        self.inner.bind_task_group(owner)
    }

    async fn create_segment(
        &self,
        operation: StoreOperation,
        path: String,
        kind: FileSegmentType,
        base: u64,
        max_size: u64,
    ) -> Result<TieredFileSegment<Self>, StoreError> {
        let segment = self.inner.create_segment(operation, path, kind, base, max_size).await?;
        Ok(TieredFileSegment::new(
            segment.path().to_owned(),
            segment.segment_type(),
            segment.base_offset(),
            segment.max_size(),
            segment.metadata(),
            self.clone(),
        ))
    }

    async fn segment_size(&self, op: StoreOperation, path: String) -> Result<u64, StoreError> {
        self.inner.segment_size(op, path).await
    }

    async fn read(&self, op: StoreOperation, path: String, position: u64, length: usize) -> Result<Bytes, StoreError> {
        self.limits.download.acquire(length).await;
        self.inner.read(op, path, position, length).await
    }

    async fn write(&self, op: StoreOperation, path: String, position: u64, data: Bytes) -> Result<usize, StoreError> {
        self.limits.upload.acquire(data.len()).await;
        self.inner.write(op, path, position, data).await
    }

    async fn atomic_write(&self, op: StoreOperation, path: String, data: Bytes) -> Result<(), StoreError> {
        self.limits.upload.acquire(data.len()).await;
        self.inner.atomic_write(op, path, data).await
    }

    async fn delete(&self, op: StoreOperation, path: String) -> Result<(), StoreError> {
        self.inner.delete(op, path).await
    }

    async fn sync(&self, op: StoreOperation, path: String) -> Result<(), StoreError> {
        self.inner.sync(op, path).await
    }

    async fn rename(&self, op: StoreOperation, src: String, dest: String) -> Result<(), StoreError> {
        self.inner.rename(op, src, dest).await
    }

    async fn list(&self, op: StoreOperation, prefix: String) -> Result<Vec<String>, StoreError> {
        self.inner.list(op, prefix).await
    }

    async fn delete_prefix(&self, op: StoreOperation, prefix: String) -> Result<(), StoreError> {
        self.inner.delete_prefix(op, prefix).await
    }
}

#[cfg(test)]
mod rate_limit_tests {
    use super::*;
    use crate::provider::MemoryProvider;

    const PUT: StoreOperation = StoreOperation::AppendDerived;

    #[tokio::test(start_paused = true)]
    async fn cancellation_wakes_next_writer_and_preserves_earned_credit() {
        let backend = MemoryProvider::default();
        let provider = RateLimitedProvider::new(backend.clone(), 1000, 0);
        let start = Instant::now();
        let writer = provider.clone();
        let head = tokio::spawn(async move {
            writer
                .write(PUT, "cancelled".into(), 0, Bytes::from(vec![1; 5000]))
                .await
        });
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(400)).await;
        let writer = provider.clone();
        let next = tokio::spawn(async move { writer.write(PUT, "keep".into(), 0, Bytes::from(vec![2; 1000])).await });
        tokio::task::yield_now().await;
        assert_eq!(provider.limits.upload.balance.try_lock().unwrap().waiters.len(), 2);
        head.abort();
        assert!(head.await.unwrap_err().is_cancelled());
        assert_eq!(next.await.unwrap().unwrap(), 1000);
        assert!((Duration::from_millis(1000)..=Duration::from_millis(1005)).contains(&start.elapsed()));
        assert_eq!(backend.segment_size(PUT, "cancelled".into()).await.unwrap(), 0);
        assert!(provider.limits.upload.balance.lock().waiters.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn independent_buckets_share_quota_across_clones_and_atomic_publications() {
        let backend = MemoryProvider::default();
        let data = Bytes::from(vec![3; 1000]);
        backend.write(PUT, "existing".into(), 0, data.clone()).await.unwrap();
        let provider = RateLimitedProvider::new(backend, 1000, 500);
        let publisher = provider.clone();
        let start = Instant::now();
        let (first, second, read) = tokio::join!(
            provider.write(PUT, "a".into(), 0, data.clone()),
            publisher.atomic_write(PUT, "b".into(), data.clone()),
            provider.read(StoreOperation::Read, "existing".into(), 0, 1000),
        );
        assert_eq!(first.unwrap(), 1000);
        second.unwrap();
        assert_eq!(read.unwrap(), data);
        assert!((Duration::from_millis(2000)..=Duration::from_millis(2010)).contains(&start.elapsed()));
        assert_eq!(provider.segment_size(PUT, "b".into()).await.unwrap(), 1000);
        provider.sync(PUT, "a".into()).await.unwrap();
        provider.rename(PUT, "a".into(), "log/0".into()).await.unwrap();
        assert_eq!(
            provider.list(StoreOperation::Load, "log/".into()).await.unwrap(),
            ["log/0"]
        );
        provider.delete_prefix(PUT, "log/".into()).await.unwrap();
        provider.delete(PUT, "b".into()).await.unwrap();
        assert_eq!(provider.segment_size(PUT, "log/0".into()).await.unwrap(), 0);
        assert_eq!(provider.segment_size(PUT, "b".into()).await.unwrap(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn created_segments_share_the_limit_and_idle_credit_is_bounded() {
        let provider = RateLimitedProvider::new(MemoryProvider::default(), 1000, 1000);
        let segment = provider
            .create_segment(PUT, "log".into(), FileSegmentType::CommitLog, 0, 4096)
            .await
            .unwrap();
        tokio::time::advance(Duration::from_secs(10)).await;
        let data = Bytes::from(vec![6; 2000]);
        segment.append(data.clone(), 1000).await.unwrap();
        let start = Instant::now();
        segment.commit().await.unwrap();
        assert!((Duration::from_millis(1000)..=Duration::from_millis(1005)).contains(&start.elapsed()));
        assert_eq!(segment.read(0..2000).await.unwrap(), data);
        assert!((Duration::from_millis(2000)..=Duration::from_millis(2010)).contains(&start.elapsed()));
    }

    #[tokio::test(start_paused = true)]
    async fn fractional_tokens_survive_small_transfers_and_an_interior_waiter_can_leave() {
        let bucket = Arc::new(Bucket::new(128));
        let start = Instant::now();
        let mut tasks = Vec::new();
        for _ in 0..129 {
            let bucket = bucket.clone();
            tasks.push(tokio::spawn(async move { bucket.acquire(1).await }));
        }
        tokio::task::yield_now().await;
        let cancelled = tasks.remove(64);
        cancelled.abort();
        assert!(cancelled.await.unwrap_err().is_cancelled());
        for task in tasks {
            task.await.unwrap();
        }
        assert!((Duration::from_millis(1000)..=Duration::from_millis(1010)).contains(&start.elapsed()));
        assert!(bucket.balance.lock().waiters.is_empty());
    }
}
