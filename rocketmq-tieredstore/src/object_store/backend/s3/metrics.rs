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

//! One recorder per backend, shared across its clones. Counters describe backend
//! operations and attempts, not billable HTTP requests made inside the provider SDK.
//! No queue IDs, object names, user strings or provider responses are labels.

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;

use serde::Serialize;

use super::{Kind, Operation};

const OPERATIONS: [(Operation, &str); 10] = [
    (Operation::Head, "head"),
    (Operation::GetRange, "get_range"),
    (Operation::PutIfAbsent, "put_if_absent"),
    (Operation::CompareAndSwap, "compare_and_swap"),
    (Operation::BeginMultipart, "begin_multipart"),
    (Operation::UploadPart, "upload_part"),
    (Operation::CompleteMultipart, "complete_multipart"),
    (Operation::AbortMultipart, "abort_multipart"),
    (Operation::DeleteBatch, "delete_batch"),
    (Operation::ListPage, "list_page"),
];

#[derive(Clone, Default)]
pub struct ObjectStorageMetrics(Arc<Counters>);

#[derive(Default)]
struct Counters {
    attempts: [AtomicU64; OPERATIONS.len()],
    failures: [AtomicU64; OPERATIONS.len()],
    retries: AtomicU64,
    throttled: AtomicU64,
    upload_bytes: AtomicU64,
    download_bytes: AtomicU64,
    inflight_bytes: AtomicU64,
    publications: AtomicU64,
    fenced: AtomicU64,
    cache_hits: AtomicU64,
    backlog: AtomicU64,
    orphans: AtomicU64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct OperationCounts {
    pub operation: &'static str,
    pub attempts: u64,
    pub failures: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct ObjectStorageSnapshot {
    pub requests: [OperationCounts; OPERATIONS.len()],
    pub retries: u64,
    pub throttled: u64,
    /// Accepted payload bytes, including multipart parts and metadata writes.
    pub upload_bytes: u64,
    pub download_bytes: u64,
    pub inflight_bytes: u64,
    pub publications: u64,
    pub fenced: u64,
    pub cache_hits: u64,
    pub backlog_messages: u64,
    pub orphan_objects: u64,
}

pub(super) struct Attempt<'a> {
    metrics: &'a Counters,
    op: Operation,
    bytes: u64,
    succeeded: bool,
}

impl Attempt<'_> {
    pub(super) fn finish(&mut self, error: Option<Kind>) {
        match error {
            Some(Kind::Throttled) => {
                self.metrics.throttled.fetch_add(1, Relaxed);
            }
            Some(_) => (),
            None => {
                self.succeeded = true;
                match self.op {
                    Operation::UploadPart | Operation::CompareAndSwap | Operation::PutIfAbsent => {
                        self.metrics.upload_bytes.fetch_add(self.bytes, Relaxed);
                    }
                    Operation::GetRange => {
                        self.metrics.download_bytes.fetch_add(self.bytes, Relaxed);
                    }
                    Operation::Head
                    | Operation::ListPage
                    | Operation::DeleteBatch
                    | Operation::BeginMultipart
                    | Operation::AbortMultipart
                    | Operation::CompleteMultipart => (),
                }
            }
        }
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        self.metrics.inflight_bytes.fetch_sub(self.bytes, Relaxed);
        if !self.succeeded {
            // A deadline or cancellation may drop the provider future before it returns.
            self.metrics.failures[self.op as usize].fetch_add(1, Relaxed);
        }
    }
}

impl ObjectStorageMetrics {
    pub(super) fn begin(&self, op: Operation, bytes: usize) -> Attempt<'_> {
        self.0.attempts[op as usize].fetch_add(1, Relaxed);
        let bytes = bytes as u64;
        self.0.inflight_bytes.fetch_add(bytes, Relaxed);
        Attempt {
            metrics: &self.0,
            op,
            bytes,
            succeeded: false,
        }
    }

    pub(super) fn retry(&self) {
        self.0.retries.fetch_add(1, Relaxed);
    }

    /// Count one verified checkpoint publication, including a reconciled completion.
    pub fn record_publication(&self) {
        self.0.publications.fetch_add(1, Relaxed);
    }

    pub fn record_fenced(&self) {
        self.0.fenced.fetch_add(1, Relaxed);
    }

    pub fn record_cache_hit(&self) {
        self.0.cache_hits.fetch_add(1, Relaxed);
    }

    /// Set the aggregate pending message count across all queues of this backend.
    pub fn set_backlog(&self, messages: u64) {
        self.0.backlog.store(messages, Relaxed);
    }

    pub fn set_orphans(&self, objects: u64) {
        self.0.orphans.store(objects, Relaxed);
    }

    /// A nonblocking diagnostic sample. Independent counters may advance during this call.
    pub fn snapshot(&self) -> ObjectStorageSnapshot {
        let c = &self.0;
        ObjectStorageSnapshot {
            requests: OPERATIONS.map(|(op, operation)| OperationCounts {
                operation,
                attempts: c.attempts[op as usize].load(Relaxed),
                failures: c.failures[op as usize].load(Relaxed),
            }),
            retries: c.retries.load(Relaxed),
            throttled: c.throttled.load(Relaxed),
            upload_bytes: c.upload_bytes.load(Relaxed),
            download_bytes: c.download_bytes.load(Relaxed),
            inflight_bytes: c.inflight_bytes.load(Relaxed),
            publications: c.publications.load(Relaxed),
            fenced: c.fenced.load(Relaxed),
            cache_hits: c.cache_hits.load(Relaxed),
            backlog_messages: c.backlog.load(Relaxed),
            orphan_objects: c.orphans.load(Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshots_share_counters_and_only_expose_the_fixed_operation_set() {
        let metrics = ObjectStorageMetrics::default();
        let other = metrics.clone();
        other.begin(Operation::UploadPart, 123).finish(None);
        drop(other.begin(Operation::GetRange, 345));
        other.record_publication();
        other.record_fenced();
        other.record_cache_hit();
        other.set_backlog(45);
        other.set_orphans(3);
        let sample = metrics.snapshot();
        assert_eq!(sample.requests.len(), 10);
        assert_eq!(sample.requests[Operation::UploadPart as usize].attempts, 1);
        assert_eq!(sample.requests[Operation::GetRange as usize].failures, 1);
        assert_eq!(
            (sample.inflight_bytes, sample.upload_bytes, sample.download_bytes),
            (0, 123, 0)
        );
        assert_eq!((sample.publications, sample.fenced, sample.cache_hits), (1, 1, 1));
        assert_eq!((sample.backlog_messages, sample.orphan_objects), (45, 3));
    }
}
