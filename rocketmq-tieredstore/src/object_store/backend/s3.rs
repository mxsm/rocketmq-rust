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

//! S3 and MinIO backend using OpenDAL's native conditional object writes.
//!
//! Writes attach a SHA-256 user metadata field. ETags remain opaque CAS tokens. An
//! S3-compatible endpoint must pass the backend contract before production use.
//! Multipart upload handles refer to bounded, process-local OpenDAL writers. After a
//! restart reconcile the final key by HEAD and restart incomplete uploads. Configure
//! the bucket to expire abandoned multipart uploads.

mod limits;
mod metrics;
mod multipart;
#[cfg(test)]
mod rotation;
mod startup;
pub use metrics::{ObjectStorageMetrics, ObjectStorageSnapshot, OperationCounts};
pub use startup::{S3StartupError, StartupCheck};
#[cfg(test)]
mod tests;

use std::fmt;
use std::future::Future;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::StreamExt;
use opendal::{services::S3, ErrorKind, Metadata, Operator};
use url::Url;

use self::limits::Limits;
use self::multipart::Uploads;
use super::super::s3_config::S3Encryption;
use super::CloudStoreErrorKind as Kind;
use super::{
    Call, CloudObjectBackend, CloudStoreError, DeleteBatchResult, Digest, ListPage, MultipartUpload,
    ObjectBackendCapabilities, ObjectMetadata, ObjectVersion, Operation, RequestContext, UploadedPart,
};

pub const PART_SIZE: usize = 16 * 1024 * 1024;
const SHA256: &str = "rocketmq-sha256";
const BACKEND: &str = "opendal-s3";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AddressingStyle {
    Path,
    VirtualHost,
}

/// Supply only trusted deployment endpoints. The default credential chain is used
/// unless temporary or explicit credentials are supplied with `with_credentials`.
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub addressing: AddressingStyle,
    pub max_requests: usize,
    /// Combined data budget for in-flight requests and buffered multipart writers.
    /// Half is reserved for each, with at least two 16 MiB parts in each half.
    pub max_inflight_bytes: usize,
    pub role_arn: Option<String>,
    pub encryption: S3Encryption,
    pub kms_key_id: Option<String>,
    credentials: Option<Credentials>,
}

struct Credentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: Option<String>,
}

impl S3Config {
    pub fn new(bucket: String, region: String) -> Self {
        Self {
            bucket,
            region,
            endpoint: None,
            addressing: AddressingStyle::Path,
            max_requests: 16,
            max_inflight_bytes: 128 * 1024 * 1024,
            role_arn: None,
            encryption: S3Encryption::BucketDefault,
            kms_key_id: None,
            credentials: None,
        }
    }

    #[must_use]
    pub fn with_credentials(
        mut self,
        access_key_id: String,
        secret_access_key: String,
        session_token: Option<String>,
    ) -> Self {
        self.credentials = Some(Credentials {
            access_key_id,
            secret_access_key,
            session_token,
        });
        self
    }

    fn builder(self) -> Result<S3, S3ConfigError> {
        if self.bucket.trim().is_empty() || self.region.trim().is_empty() {
            return Err(S3ConfigError::MissingBucketOrRegion);
        }
        let mut builder = S3::default().bucket(&self.bucket).region(&self.region);
        if let Some(endpoint) = self.endpoint {
            let url = Url::parse(&endpoint).map_err(|_| S3ConfigError::InvalidEndpoint)?;
            let loopback = match url.host() {
                Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
                Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
                Some(url::Host::Domain("localhost")) => true,
                _ => false,
            };
            if !url.has_host()
                || !url.username().is_empty()
                || url.password().is_some()
                || url.query().is_some()
                || url.fragment().is_some()
                || url.path() != "/"
                || !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
            {
                return Err(S3ConfigError::InvalidEndpoint);
            }
            builder = builder.endpoint(url.as_str().trim_end_matches('/'));
        }
        if self.addressing == AddressingStyle::VirtualHost {
            builder = builder.enable_virtual_host_style();
        }
        if let Some(role) = self.role_arn.as_deref() {
            if !role.starts_with("arn:") || !role.contains(":role/") || !role.bytes().all(|b| b.is_ascii_graphic()) {
                return Err(S3ConfigError::InvalidRole);
            }
            builder = builder.role_arn(role);
        }
        builder = match (self.encryption, self.kms_key_id.as_deref()) {
            (S3Encryption::BucketDefault, None) => builder,
            (S3Encryption::SseS3, None) => builder.server_side_encryption_with_s3_key(),
            (S3Encryption::SseKms, None) => builder.server_side_encryption_with_aws_managed_kms_key(),
            (S3Encryption::SseKms, Some(key)) if !key.is_empty() && key.bytes().all(|b| b.is_ascii_graphic()) => {
                builder.server_side_encryption_with_customer_managed_kms_key(key)
            }
            _ => return Err(S3ConfigError::InvalidEncryption),
        };
        if let Some(credentials) = self.credentials {
            if credentials.access_key_id.trim().is_empty() || credentials.secret_access_key.trim().is_empty() {
                return Err(S3ConfigError::IncompleteCredentials);
            }
            builder = builder
                .disable_config_load()
                .disable_ec2_metadata()
                .access_key_id(&credentials.access_key_id)
                .secret_access_key(&credentials.secret_access_key);
            if let Some(token) = credentials.session_token {
                builder = builder.session_token(&token);
            }
        }
        Ok(builder)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3ConfigError {
    InvalidEndpoint,
    InvalidLimits,
    InvalidRole,
    InvalidEncryption,
    MissingBucketOrRegion,
    IncompleteCredentials,
    OperatorConstruction,
    UnsupportedCapabilities,
}

impl fmt::Display for S3ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid tiered S3 configuration ({self:?})")
    }
}

impl std::error::Error for S3ConfigError {}

#[derive(Clone)]
pub struct S3Backend {
    operator: Operator,
    limits: Arc<Limits>,
    uploads: Arc<Uploads>,
}

fn version(call: Call<'_>, metadata: &Metadata) -> Result<ObjectVersion, CloudStoreError> {
    metadata
        .etag()
        .filter(|etag| !etag.is_empty())
        .map(|etag| ObjectVersion(etag.to_owned()))
        .ok_or_else(|| call.error(Kind::Corruption))
}

// Nested checkpoint verification and upload futures would otherwise retain the
// entire OpenDAL request state in every caller, overflowing small worker stacks.
fn bounded<'a, T: 'a>(
    call: Call<'a>,
    request: impl Future<Output = Result<T, CloudStoreError>> + 'a,
) -> impl Future<Output = Result<T, CloudStoreError>> + 'a {
    Box::pin(call.run(request))
}

fn translate(call: Call<'_>, error: opendal::Error) -> CloudStoreError {
    // OpenDAL errors can contain full request paths, headers and arbitrary XML bodies.
    // Export their typed category only.
    let kind = match error.kind() {
        ErrorKind::NotFound if call.operation == Operation::CompareAndSwap => Kind::PreconditionFailed,
        ErrorKind::NotFound => Kind::NotFound,
        ErrorKind::ConditionNotMatch => Kind::PreconditionFailed,
        ErrorKind::AlreadyExists | ErrorKind::Conflict => Kind::Conflict,
        ErrorKind::RangeNotSatisfied => Kind::InvalidRange,
        ErrorKind::PermissionDenied => Kind::PermissionDenied,
        ErrorKind::RateLimited => Kind::Throttled,
        ErrorKind::ChecksumMismatch => Kind::ChecksumMismatch,
        ErrorKind::Unsupported => Kind::Unsupported,
        ErrorKind::ConfigInvalid | ErrorKind::IsADirectory | ErrorKind::NotADirectory | ErrorKind::IsSameFile => {
            Kind::InvalidRequest
        }
        _ if error.is_temporary() => Kind::ServiceUnavailable,
        _ => Kind::Corruption,
    };
    call.error(kind)
}

impl S3Backend {
    pub fn metrics(&self) -> &ObjectStorageMetrics {
        &self.limits.metrics
    }

    /// Build an operator without issuing a request. OpenDAL 0.60 forwards both
    /// preconditions to PutObject and CompleteMultipartUpload.
    ///
    /// # Errors
    ///
    /// Rejects invalid limits, unsafe endpoints, incomplete explicit credentials or
    /// a transport that cannot perform native conditional writes and multipart I/O.
    pub fn new(config: S3Config) -> Result<Self, S3ConfigError> {
        let requests = config.max_requests;
        let half = config.max_inflight_bytes / 2;
        if requests == 0 || half < PART_SIZE * 2 {
            return Err(S3ConfigError::InvalidLimits);
        }
        let builder = config.builder()?;
        opendal::install_default();
        let operator = Operator::new(builder).map_err(|_| S3ConfigError::OperatorConstruction)?;
        let cap = operator.info().capability();
        if !(cap.write_with_if_not_exists()
            && cap.write_with_if_match()
            && cap.write_with_user_metadata()
            && cap.write_can_multi()
            && cap.read()
            && cap.stat()
            && cap.list_with_start_after()
            && cap.delete())
        {
            return Err(S3ConfigError::UnsupportedCapabilities);
        }
        Ok(Self {
            operator,
            limits: Arc::new(Limits::new(requests, half)),
            uploads: Arc::new(Uploads::new(half / (2 * PART_SIZE))),
        })
    }

    async fn stat(&self, call: Call<'_>) -> Result<ObjectMetadata, CloudStoreError> {
        let metadata = self.operator.stat(call.key).await.map_err(|e| translate(call, e))?;
        let checksum = metadata
            .user_metadata()
            .and_then(|m| m.get(SHA256))
            .map(str::parse)
            .transpose()
            .map_err(|_| call.error(Kind::Corruption))?;
        Ok(ObjectMetadata {
            size: metadata.content_length(),
            checksum,
            version: version(call, &metadata)?,
        })
    }

    async fn reconcile(
        &self,
        call: Call<'_>,
        size: u64,
        checksum: Digest,
        original: CloudStoreError,
    ) -> Result<ObjectVersion, CloudStoreError> {
        let head = match self.stat(call).await {
            Err(error) if error.kind == Kind::NotFound => return Err(original),
            result => result?,
        };
        if head.size != size || head.checksum != Some(checksum) {
            return Err(call.error(Kind::Conflict));
        }
        Ok(head.version)
    }

    async fn list(&self, call: Call<'_>, after: Option<&str>, limit: usize) -> Result<ListPage, CloudStoreError> {
        let mut request = self
            .operator
            .lister_with(call.key)
            .recursive(true)
            .limit((limit + 1).min(1000));
        if let Some(after) = after {
            if !after.starts_with(call.key) {
                return Err(call.error(Kind::InvalidRequest));
            }
            request = request.start_after(after);
        }
        let mut lister = request.await.map_err(|e| translate(call, e))?;
        let mut keys = Vec::with_capacity(limit);
        let mut next = None;
        while let Some(item) = lister.next().await {
            let item = item.map_err(|e| translate(call, e))?;
            if !item.metadata().is_file() {
                continue;
            }
            if !item.path().starts_with(call.key) || after.is_some_and(|last| last >= item.path()) {
                return Err(call.error(Kind::Corruption));
            }
            if keys.len() == limit {
                next = keys.last().cloned();
                break;
            }
            keys.push(item.path().to_owned());
        }
        Ok(ListPage { keys, next })
    }
}

impl CloudObjectBackend for S3Backend {
    fn record_event(&self, event: super::ObjectStoreEvent) {
        use super::ObjectStoreEvent;
        let metrics = self.metrics();
        match event {
            ObjectStoreEvent::Published => metrics.record_publication(),
            ObjectStoreEvent::Fenced => metrics.record_fenced(),
            ObjectStoreEvent::CacheHit => metrics.record_cache_hit(),
            ObjectStoreEvent::Inventory { backlog, orphans } => {
                metrics.set_backlog(backlog);
                metrics.set_orphans(orphans);
            }
        }
    }

    fn capabilities(&self) -> ObjectBackendCapabilities {
        ObjectBackendCapabilities {
            put_if_absent: true,
            compare_and_swap: true,
            min_part_size: Some(PART_SIZE),
        }
    }

    async fn head(&self, ctx: &RequestContext, key: &str) -> Result<ObjectMetadata, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::Head, key);
        bounded(
            call,
            self.limits.retry(call, 0, || async {
                let metadata = self.stat(call).await?;
                call.check_checksum(metadata.checksum)?;
                Ok(metadata)
            }),
        )
        .await
    }

    async fn get_range(&self, ctx: &RequestContext, key: &str, range: Range<u64>) -> Result<Bytes, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::GetRange, key);
        bounded(call, async {
            let len = range
                .end
                .checked_sub(range.start)
                .ok_or_else(|| call.error(Kind::InvalidRange))?;
            // S3 can return a shorter tail, and an empty GET does not establish existence.
            // A normal nonempty read must cost only one range request.
            if len == 0 || len > self.limits.byte_limit() as u64 {
                let head = self.limits.retry(call, 0, || self.stat(call)).await?;
                call.check_range(&range, head.size)?;
                if len != 0 {
                    return Err(call.error(Kind::QuotaExceeded));
                }
                call.check_checksum(Some(Digest::of(&[])))?;
                return Ok(Bytes::new());
            }
            self.limits
                .retry(call, len as usize, || async {
                    let bytes = self
                        .operator
                        .read_with(key)
                        .range(range.clone())
                        .limit(len)
                        .await
                        .map_err(|e| translate(call, e))?
                        .to_bytes();
                    if bytes.len() as u64 != len {
                        return Err(call.error(Kind::InvalidRange));
                    }
                    if ctx.expected_checksum.is_some() {
                        call.body_checksum(&bytes)?;
                    }
                    Ok(bytes)
                })
                .await
        })
        .await
    }

    async fn put_if_absent(
        &self,
        ctx: &RequestContext,
        key: &str,
        data: Bytes,
    ) -> Result<ObjectVersion, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::PutIfAbsent, key);
        bounded(call, async {
            let checksum = call.body_checksum(&data)?;
            self.limits
                .retry(call, data.len(), || async {
                    let result = self
                        .operator
                        .write_with(key, data.clone())
                        .if_not_exists(true)
                        .user_metadata([(SHA256.to_owned(), checksum.to_string())])
                        .await;
                    match result {
                        Ok(metadata) => version(call, &metadata),
                        Err(error) => {
                            let error = translate(call, error);
                            match error.kind {
                                Kind::Conflict
                                | Kind::PreconditionFailed
                                | Kind::Network
                                | Kind::ServiceUnavailable
                                | Kind::Timeout => self.reconcile(call, data.len() as u64, checksum, error).await,
                                _ => Err(error),
                            }
                        }
                    }
                })
                .await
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
        let call = Call::new(ctx, BACKEND, Operation::CompareAndSwap, key);
        bounded(
            call,
            self.limits.once(call, data.len(), async {
                // Reject wildcards and ETag lists. A CAS must refer to exactly one version.
                if expected.0.is_empty()
                    || expected.0.contains(['*', ','])
                    || !expected.0.bytes().all(|b| b.is_ascii_graphic())
                {
                    return Err(call.error(Kind::InvalidRequest));
                }
                let checksum = call.body_checksum(&data)?;
                let metadata = self
                    .operator
                    .write_with(key, data)
                    .if_match(&expected.0)
                    .user_metadata([(SHA256.to_owned(), checksum.to_string())])
                    .await
                    .map_err(|e| translate(call, e))?;
                version(call, &metadata)
            }),
        )
        .await
    }

    async fn begin_multipart(
        &self,
        ctx: &RequestContext,
        key: &str,
        size: u64,
        checksum: Digest,
    ) -> Result<MultipartUpload, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::BeginMultipart, key);
        bounded(call, self.limits.once(call, 0, self.begin(call, size, checksum))).await
    }

    async fn upload_part(
        &self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        number: u32,
        data: Bytes,
    ) -> Result<UploadedPart, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::UploadPart, &upload.key);
        bounded(
            call,
            self.limits
                .once(call, data.len(), self.part(call, upload, number, data)),
        )
        .await
    }

    async fn complete_multipart(
        &self,
        ctx: &RequestContext,
        upload: &MultipartUpload,
        parts: &[UploadedPart],
    ) -> Result<ObjectVersion, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::CompleteMultipart, &upload.key);
        bounded(call, self.limits.once(call, 0, self.complete(call, upload, parts))).await
    }

    async fn abort_multipart(&self, ctx: &RequestContext, upload: &MultipartUpload) -> Result<(), CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::AbortMultipart, &upload.key);
        bounded(call, self.limits.once(call, 0, self.abort(call, upload))).await
    }

    async fn delete_batch(&self, ctx: &RequestContext, keys: &[String]) -> Result<DeleteBatchResult, CloudStoreError> {
        let call = Call::new(ctx, BACKEND, Operation::DeleteBatch, "");
        bounded(call, async {
            call.check_batch(keys)?;
            // OpenDAL's bulk delete exposes only an aggregate error. Preserve a per-key
            // outcome so cleanup can persist progress and retry just the failures.
            let mut outcomes = Vec::with_capacity(keys.len());
            for key in keys {
                let single = Call::new(ctx, BACKEND, Operation::DeleteBatch, key);
                let outcome = self
                    .limits
                    .retry(single, 0, || async {
                        match self.operator.delete(key).await {
                            Ok(()) => Ok(()),
                            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
                            Err(e) => Err(translate(single, e)),
                        }
                    })
                    .await;
                outcomes.push(outcome);
            }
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
        let call = Call::new(ctx, BACKEND, Operation::ListPage, prefix);
        bounded(call, async {
            call.check_page(limit, continuation)?;
            self.limits
                .retry(call, 0, || self.list(call, continuation, limit))
                .await
        })
        .await
    }
}
