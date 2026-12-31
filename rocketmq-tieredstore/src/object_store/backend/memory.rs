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

//! Linearizable in-process backend with deterministic, one-shot request failures.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use tokio::sync::Mutex as AsyncMutex;

use super::request::{Call, MAX_PARTS};
use super::CloudStoreErrorKind as Kind;
use super::{
    CloudObjectBackend, CloudStoreError, DeleteBatchResult, Digest, ListPage, MultipartUpload,
    ObjectBackendCapabilities, ObjectMetadata, ObjectVersion, Operation, RequestContext, UploadedPart,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fault {
    TimeoutBefore,
    /// Run the operation and discard its successful response.
    TimeoutAfter,
    /// Wait until the request deadline or cancellation token fires.
    Stall,
    Throttle {
        retry_after: Duration,
    },
    /// Flip one bit in a nonempty range response, leaving the stored object unchanged.
    CorruptRead,
    /// Zero-based positions of failed keys in this delete request.
    FailDelete(Vec<usize>),
    Fail(Kind),
}

#[derive(Clone, Default)]
pub struct MemoryObjectBackend {
    state: Arc<AsyncMutex<State>>,
    faults: Arc<Mutex<VecDeque<Injection>>>,
    latency: Arc<Mutex<Duration>>,
}

struct Injection {
    operation: Operation,
    key: Option<String>,
    fault: Fault,
}

struct Object {
    bytes: Bytes,
    metadata: ObjectMetadata,
}

struct Pending {
    upload: MultipartUpload,
    parts: BTreeMap<u32, (UploadedPart, Bytes)>,
    size: u64,
}

#[derive(Default)]
struct State {
    sequence: u64,
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<String, Pending>,
}

impl State {
    fn next_id(&mut self, call: Call<'_>) -> Result<String, CloudStoreError> {
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| call.error(Kind::QuotaExceeded))?;
        Ok(self.sequence.to_string())
    }

    fn create(&mut self, call: Call<'_>, data: Bytes, checksum: Digest) -> Result<ObjectVersion, CloudStoreError> {
        if let Some(object) = self.objects.get(call.key) {
            if object.metadata.checksum != Some(checksum) || object.bytes.len() != data.len() {
                return Err(call.error(Kind::Conflict));
            }
            return Ok(object.metadata.version.clone());
        }
        self.store(call, data, checksum)
    }

    fn store(&mut self, call: Call<'_>, bytes: Bytes, checksum: Digest) -> Result<ObjectVersion, CloudStoreError> {
        let version = ObjectVersion(self.next_id(call)?);
        let metadata = ObjectMetadata {
            version: version.clone(),
            size: bytes.len() as u64,
            checksum: Some(checksum),
        };
        self.objects.insert(call.key.to_owned(), Object { bytes, metadata });
        Ok(version)
    }

    fn pending(&mut self, call: Call<'_>, upload: &MultipartUpload) -> Result<&mut Pending, CloudStoreError> {
        let pending = self
            .uploads
            .get_mut(&upload.upload_id)
            .ok_or_else(|| call.error(Kind::NotFound))?;
        if &pending.upload != upload {
            return Err(call.error(Kind::PreconditionFailed));
        }
        Ok(pending)
    }
}

impl MemoryObjectBackend {
    /// Consume one queued fault per matching operation, in insertion order.
    /// Clones share the same objects, open uploads and fault queue.
    pub fn inject(&self, operation: Operation, fault: Fault) {
        self.faults.lock().push_back(Injection {
            operation,
            key: None,
            fault,
        });
    }

    #[cfg(test)]
    pub(crate) async fn open_uploads(&self) -> usize {
        self.state.lock().await.uploads.len()
    }

    /// Delay every following request. Clones share the setting.
    pub fn set_latency(&self, latency: Duration) {
        *self.latency.lock() = latency;
    }

    /// Match only the given object key, or the given prefix for a listing.
    pub fn inject_for_key(&self, operation: Operation, key: &str, fault: Fault) {
        self.faults.lock().push_back(Injection {
            operation,
            key: Some(key.to_owned()),
            fault,
        });
    }

    async fn submit<T>(
        &self,
        ctx: &RequestContext,
        operation: Operation,
        key: &str,
        apply: impl FnOnce(Call<'_>, &mut State, Option<&Fault>) -> Result<T, CloudStoreError>,
    ) -> Result<T, CloudStoreError> {
        let call = Call::new(ctx, "memory", operation, key);
        call.run(async {
            let latency = *self.latency.lock();
            if !latency.is_zero() {
                tokio::time::sleep(latency).await;
            }
            let fault = {
                let mut faults = self.faults.lock();
                let index = faults.iter().position(|item| {
                    item.operation == operation && item.key.as_deref().is_none_or(|target| target == key)
                });
                index.and_then(|index| faults.remove(index)).map(|item| item.fault)
            };
            match &fault {
                Some(Fault::TimeoutBefore) => return Err(call.error(Kind::Timeout)),
                Some(Fault::Stall) => return std::future::pending().await,
                Some(Fault::Fail(kind)) => return Err(call.error(*kind)),
                Some(Fault::Throttle { retry_after }) => {
                    let mut error = call.error(Kind::Throttled);
                    error.status = Some(429);
                    error.retry_after = Some(*retry_after);
                    return Err(error);
                }
                _ => (),
            }
            let mut state = self.state.lock().await;
            call.check_budget()?;
            let result = apply(call, &mut state, fault.as_ref())?;
            if matches!(fault, Some(Fault::TimeoutAfter)) {
                return Err(call.error(Kind::Timeout));
            }
            Ok(result)
        })
        .await
    }
}

impl CloudObjectBackend for MemoryObjectBackend {
    fn capabilities(&self) -> ObjectBackendCapabilities {
        ObjectBackendCapabilities {
            put_if_absent: true,
            compare_and_swap: true,
            min_part_size: Some(1),
        }
    }

    async fn head(&self, ctx: &RequestContext, key: &str) -> Result<ObjectMetadata, CloudStoreError> {
        self.submit(ctx, Operation::Head, key, |call, state, _| {
            let object = state.objects.get(key).ok_or_else(|| call.error(Kind::NotFound))?;
            call.check_checksum(object.metadata.checksum)?;
            Ok(object.metadata.clone())
        })
        .await
    }

    async fn get_range(&self, ctx: &RequestContext, key: &str, range: Range<u64>) -> Result<Bytes, CloudStoreError> {
        self.submit(ctx, Operation::GetRange, key, |call, state, fault| {
            let object = state.objects.get(key).ok_or_else(|| call.error(Kind::NotFound))?;
            call.check_range(&range, object.metadata.size)?;
            let mut bytes = object.bytes.slice(range.start as usize..range.end as usize);
            if matches!(fault, Some(Fault::CorruptRead)) && !bytes.is_empty() {
                let mut damaged = bytes.to_vec();
                damaged[0] ^= 1;
                bytes = Bytes::from(damaged);
            }
            if ctx.expected_checksum.is_some() {
                call.body_checksum(&bytes)?;
            }
            Ok(bytes)
        })
        .await
    }

    async fn put_if_absent(
        &self,
        ctx: &RequestContext,
        key: &str,
        data: Bytes,
    ) -> Result<ObjectVersion, CloudStoreError> {
        self.submit(ctx, Operation::PutIfAbsent, key, |call, state, _| {
            let digest = call.body_checksum(&data)?;
            state.create(call, data, digest)
        })
        .await
    }

    async fn compare_and_swap(
        &self,
        ctx: &RequestContext,
        key: &str,
        expected: &ObjectVersion,
        data: Bytes,
    ) -> Result<ObjectVersion, CloudStoreError> {
        self.submit(ctx, Operation::CompareAndSwap, key, |call, state, _| {
            if state
                .objects
                .get(key)
                .is_none_or(|object| &object.metadata.version != expected)
            {
                return Err(call.error(Kind::PreconditionFailed));
            }
            let digest = call.body_checksum(&data)?;
            state.store(call, data, digest)
        })
        .await
    }

    async fn begin_multipart(
        &self,
        ctx: &RequestContext,
        key: &str,
        size: u64,
        checksum: Digest,
    ) -> Result<MultipartUpload, CloudStoreError> {
        self.submit(ctx, Operation::BeginMultipart, key, |call, state, _| {
            if size == 0 {
                return Err(call.error(Kind::InvalidRequest));
            }
            call.check_checksum(Some(checksum))?;
            let upload = MultipartUpload {
                key: key.to_owned(),
                upload_id: state.next_id(call)?,
                writer_epoch: ctx.writer_epoch,
                size,
                checksum,
            };
            state.uploads.insert(
                upload.upload_id.clone(),
                Pending {
                    upload: upload.clone(),
                    parts: BTreeMap::new(),
                    size: 0,
                },
            );
            Ok(upload)
        })
        .await
    }

    async fn upload_part(
        &self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        number: u32,
        data: Bytes,
    ) -> Result<UploadedPart, CloudStoreError> {
        self.submit(ctx, Operation::UploadPart, &upload.key, |call, state, _| {
            call.check_owner(upload)?;
            if !(1..=MAX_PARTS).contains(&number) || data.is_empty() {
                return Err(call.error(Kind::InvalidRequest));
            }
            let pending = state.pending(call, upload)?;
            let digest = call.body_checksum(&data)?;
            if let Some((receipt, _)) = pending.parts.get(&number) {
                if digest != receipt.checksum || data.len() as u64 != receipt.size {
                    return Err(call.error(Kind::Conflict));
                }
                return Ok(receipt.clone());
            }
            let size = data.len() as u64;
            if size > upload.size.saturating_sub(pending.size) {
                return Err(call.error(Kind::InvalidRequest));
            }
            let part = UploadedPart {
                number,
                token: format!("{}-{number}", upload.upload_id),
                size,
                checksum: digest,
            };
            pending.size += size;
            pending.parts.insert(number, (part.clone(), data));
            Ok(part)
        })
        .await
    }

    async fn complete_multipart(
        &self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        parts: &[UploadedPart],
    ) -> Result<ObjectVersion, CloudStoreError> {
        self.submit(ctx, Operation::CompleteMultipart, &upload.key, |call, state, _| {
            call.check_parts(upload, parts, 1)?;
            let pending = state.pending(call, upload)?;
            if pending.parts.len() != parts.len() || pending.size != upload.size {
                return Err(call.error(Kind::InvalidRequest));
            }
            let mut bytes = Vec::new();
            let size = usize::try_from(pending.size).map_err(|_| call.error(Kind::QuotaExceeded))?;
            bytes
                .try_reserve_exact(size)
                .map_err(|_| call.error(Kind::QuotaExceeded))?;
            for (receipt, (stored, data)) in parts.iter().zip(pending.parts.values()) {
                if stored != receipt {
                    return Err(call.error(Kind::PreconditionFailed));
                }
                bytes.extend_from_slice(data);
            }
            if Digest::of(&bytes) != upload.checksum {
                return Err(call.error(Kind::ChecksumMismatch));
            }
            let version = state.create(call, Bytes::from(bytes), upload.checksum)?;
            state.uploads.remove(&upload.upload_id);
            Ok(version)
        })
        .await
    }

    async fn abort_multipart(&self, ctx: &RequestContext, upload: &MultipartUpload) -> Result<(), CloudStoreError> {
        self.submit(ctx, Operation::AbortMultipart, &upload.key, |call, state, _| {
            if state.uploads.contains_key(&upload.upload_id) {
                state.pending(call, upload)?;
                state.uploads.remove(&upload.upload_id);
            }
            Ok(())
        })
        .await
    }

    async fn delete_batch(&self, ctx: &RequestContext, keys: &[String]) -> Result<DeleteBatchResult, CloudStoreError> {
        self.submit(ctx, Operation::DeleteBatch, "", |call, state, fault| {
            call.check_batch(keys)?;
            let outcomes = keys
                .iter()
                .enumerate()
                .map(|(index, key)| {
                    if matches!(fault, Some(Fault::FailDelete(indices)) if indices.contains(&index)) {
                        return Err(
                            Call::new(ctx, "memory", Operation::DeleteBatch, key).error(Kind::ServiceUnavailable)
                        );
                    }
                    state.objects.remove(key);
                    Ok(())
                })
                .collect();
            Ok(DeleteBatchResult { outcomes })
        })
        .await
    }

    async fn list_page(
        &self,
        ctx: &RequestContext,
        prefix: &str,
        continuation: Option<&str>,
        limit: usize,
    ) -> Result<ListPage, CloudStoreError> {
        self.submit(ctx, Operation::ListPage, prefix, |call, state, _| {
            call.check_page(limit, continuation)?;
            let start = match continuation {
                Some(last) if last.starts_with(prefix) => Excluded(last),
                Some(_) => return Err(call.error(Kind::InvalidRequest)),
                None => Included(prefix),
            };
            let mut matching = state
                .objects
                .range::<str, _>((start, Unbounded))
                .take_while(|(key, _)| key.starts_with(prefix))
                .map(|(key, _)| key);
            let keys: Vec<_> = matching.by_ref().take(limit).cloned().collect();
            let next = matching.next().and_then(|_| keys.last().cloned());
            Ok(ListPage { keys, next })
        })
        .await
    }
}
