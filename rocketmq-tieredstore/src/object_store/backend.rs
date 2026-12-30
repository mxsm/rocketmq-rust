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

//! Immutable payloads and conditional metadata writes for tiered object storage.
//!
//! Every request has one absolute deadline, including time spent queued and any retries.
//! A timeout or cancellation can race a successful write. Reconcile immutable writes by
//! checking their length and digest. After an uncertain CAS, re-read the pointer and
//! check ownership before deciding whether another publication is legal.

#[cfg(test)]
pub(crate) mod contract;
mod memory;
mod request;
#[cfg(feature = "tiered-s3")]
pub mod s3;
#[cfg(test)]
mod tests;

use std::fmt;
use std::ops::Range;
use std::time::Duration;

use bytes::Bytes;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::Digest;
pub use memory::{Fault, MemoryObjectBackend};
use request::Call;

/// One attempt may be shorter than this budget but must never extend it.
#[derive(Clone, Debug)]
pub struct RequestContext {
    pub deadline: Instant,
    pub operation_id: u64,
    pub writer_epoch: u64,
    pub cancellation: CancellationToken,
    /// Digest of the request body, returned range, or (for HEAD) the full object.
    pub expected_checksum: Option<Digest>,
}

impl RequestContext {
    pub fn new(deadline: Instant, operation_id: u64, writer_epoch: u64) -> Self {
        Self {
            deadline,
            operation_id,
            writer_epoch,
            cancellation: CancellationToken::new(),
            expected_checksum: None,
        }
    }

    #[must_use]
    pub fn with_checksum(mut self, checksum: Digest) -> Self {
        self.expected_checksum = Some(checksum);
        self
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Operation {
    Head,
    GetRange,
    PutIfAbsent,
    CompareAndSwap,
    BeginMultipart,
    UploadPart,
    CompleteMultipart,
    AbortMultipart,
    DeleteBatch,
    ListPage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CloudStoreErrorKind {
    NotFound,
    Conflict,
    PreconditionFailed,
    Authentication,
    PermissionDenied,
    Throttled,
    Timeout,
    Cancelled,
    Network,
    ServiceUnavailable,
    InvalidRequest,
    InvalidRange,
    ChecksumMismatch,
    Corruption,
    QuotaExceeded,
    Fenced,
    Unsupported,
}

/// Diagnostics exclude raw object names, provider response bodies and signed URLs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CloudStoreError {
    pub kind: CloudStoreErrorKind,
    pub operation: Operation,
    pub provider: &'static str,
    pub operation_id: u64,
    pub key_hash: Digest,
    pub status: Option<u16>,
    pub request_id: Option<String>,
    pub retry_after: Option<Duration>,
}

impl fmt::Display for CloudStoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} {:?} (operation {}, key digest {}) failed with {:?}",
            self.provider, self.operation, self.operation_id, self.key_hash, self.kind
        )
    }
}

impl std::error::Error for CloudStoreError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct ObjectBackendCapabilities {
    pub put_if_absent: bool,
    pub compare_and_swap: bool,
    /// Minimum size of each non-final part. None means multipart is unavailable.
    pub min_part_size: Option<usize>,
}

impl ObjectBackendCapabilities {
    pub fn supports_conditional_publication(self) -> bool {
        self.put_if_absent && self.compare_and_swap
    }
}

/// Opaque precondition token. An ETag need not be a content digest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectVersion(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectMetadata {
    pub size: u64,
    /// Some providers omit object checksums. Callers must never infer one from the version.
    pub checksum: Option<Digest>,
    pub version: ObjectVersion,
}

/// Stable handle for an in-progress upload. Only its writer may add parts or complete it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultipartUpload {
    pub key: String,
    pub upload_id: String,
    pub writer_epoch: u64,
    pub size: u64,
    pub checksum: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedPart {
    pub number: u32,
    pub token: String,
    pub size: u64,
    pub checksum: Digest,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteBatchResult {
    /// One result per request key in input order. An already absent key counts as success.
    pub outcomes: Vec<Result<(), CloudStoreError>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListPage {
    pub keys: Vec<String>,
    /// Opaque, valid only for the same backend and prefix.
    pub next: Option<String>,
}

/// Protocol events carry only aggregate counts. Backends may opt into recording them.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ObjectStoreEvent {
    Published,
    Fenced,
    CacheHit,
    Inventory { backlog: u64, orphans: u64 },
}

/// Bounded object operations. Implementations must reject unsupported conditional writes
/// and advertise their absence. An unconditional overwrite is never a valid fallback.
///
/// # Errors
///
/// Requests return typed provider failures, including `Timeout` and `Cancelled`. A digest
/// mismatch is fatal to the operation. Listings are for inventory and garbage collection
/// only. Visibility and recovery depend exclusively on the published pointer.
#[trait_variant::make(Send)]
pub trait CloudObjectBackend: Sync + Clone + 'static {
    /// A nonblocking diagnostic hook. It must never perform I/O.
    fn record_event(&self, _event: ObjectStoreEvent) {}

    fn capabilities(&self) -> ObjectBackendCapabilities;

    async fn head(&self, ctx: &RequestContext, key: &str) -> Result<ObjectMetadata, CloudStoreError>;

    /// Exact half-open range. Empty ranges at or before EOF are valid. Out-of-bounds
    /// ranges fail with `InvalidRange`, including a short tail.
    async fn get_range(&self, ctx: &RequestContext, key: &str, range: Range<u64>) -> Result<Bytes, CloudStoreError>;

    /// Identical content returns its existing version. Different content is a conflict.
    async fn put_if_absent(
        &self,
        ctx: &RequestContext,
        key: &str,
        data: Bytes,
    ) -> Result<ObjectVersion, CloudStoreError>;

    /// Replace only the specified version. A missing key or stale token fails the precondition.
    async fn compare_and_swap(
        &self,
        ctx: &RequestContext,
        key: &str,
        expected: &ObjectVersion,
        data: Bytes,
    ) -> Result<ObjectVersion, CloudStoreError>;

    async fn begin_multipart(
        &self,
        ctx: &RequestContext,
        key: &str,
        size: u64,
        checksum: Digest,
    ) -> Result<MultipartUpload, CloudStoreError>;

    /// Parts are numbered from one. Repeating a part with the same bytes is safe.
    async fn upload_part(
        &self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        number: u32,
        data: Bytes,
    ) -> Result<UploadedPart, CloudStoreError>;

    /// Publish only after validating the ordered, contiguous receipts for the whole object.
    async fn complete_multipart(
        &self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        parts: &[UploadedPart],
    ) -> Result<ObjectVersion, CloudStoreError>;

    /// Abort may be retried, including by a janitor after an epoch change.
    async fn abort_multipart(&self, ctx: &RequestContext, upload: &MultipartUpload) -> Result<(), CloudStoreError>;

    async fn delete_batch(&self, ctx: &RequestContext, keys: &[String]) -> Result<DeleteBatchResult, CloudStoreError>;

    /// Returns at most `limit` keys. Page and batch sizes are bounded to 1..=1000.
    async fn list_page(
        &self,
        ctx: &RequestContext,
        prefix: &str,
        continuation: Option<&str>,
        limit: usize,
    ) -> Result<ListPage, CloudStoreError>;
}

/// Reconcile a lost completion response without issuing another write.
/// Use a fresh request budget if the original one has expired.
///
/// # Errors
///
/// Returns `Conflict` for a different object and `Unsupported` if the backend has no
/// trusted checksum. A missing object returns `Ok(None)`. Other HEAD errors propagate.
pub async fn confirm_multipart<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    upload: &MultipartUpload,
) -> Result<Option<ObjectVersion>, CloudStoreError> {
    let mut head = ctx.clone();
    head.expected_checksum = None;
    let metadata = match backend.head(&head, &upload.key).await {
        Err(error) if error.kind == CloudStoreErrorKind::NotFound => return Ok(None),
        result => result?,
    };
    let call = Call::new(ctx, "reconciliation", Operation::Head, &upload.key);
    if metadata.size != upload.size || metadata.checksum.is_some_and(|digest| digest != upload.checksum) {
        return Err(call.error(CloudStoreErrorKind::Conflict));
    }
    if metadata.checksum.is_none() {
        return Err(call.error(CloudStoreErrorKind::Unsupported));
    }
    Ok(Some(metadata.version))
}
