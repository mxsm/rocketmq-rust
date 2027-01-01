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

//! Exercise the actual storage policy at the deployment endpoint before enabling uploads.

use super::{Bytes, CloudObjectBackend, CloudStoreError, Digest, Kind, ObjectVersion, RequestContext, S3Backend};

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub enum StartupCheck {
    Prefix,
    BucketList,
    Create,
    RejectOverwrite,
    CompareAndSwap,
    RejectStale,
    Head,
    Read,
    Delete,
}

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct S3StartupError {
    pub check: StartupCheck,
    pub cause: Kind,
}

impl std::fmt::Display for S3StartupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "S3 startup check {:?} failed ({:?})", self.check, self.cause)
    }
}

impl std::error::Error for S3StartupError {}

impl StartupCheck {
    fn failed(self, cause: Kind) -> S3StartupError {
        S3StartupError { check: self, cause }
    }

    fn provider(self, error: CloudStoreError) -> S3StartupError {
        self.failed(error.kind)
    }
}

impl S3Backend {
    /// Check the configured role, bucket, encryption and conditional writes using a
    /// random health key. Never run this probe for a read-only diagnostic operation.
    ///
    /// # Errors
    /// Identify the failing operation and error category without retaining response bodies.
    pub async fn check_startup(&self, ctx: &RequestContext, prefix: &str) -> Result<(), S3StartupError> {
        probe(self, ctx, prefix).await
    }
}

async fn probe<B: CloudObjectBackend>(
    backend: &B,
    parent: &RequestContext,
    prefix: &str,
) -> Result<(), S3StartupError> {
    let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
    if prefix.is_empty() || prefix.trim() != prefix || prefix.split('/').any(|part| matches!(part, "" | "." | "..")) {
        return Err(StartupCheck::Prefix.failed(Kind::InvalidRequest));
    }
    let ctx = &RequestContext {
        expected_checksum: None,
        ..parent.clone()
    };
    let health = format!("{prefix}/health/");
    let key = format!("{health}{:032x}", rand::random::<u128>());
    backend
        .list_page(ctx, &health, None, 1)
        .await
        .map_err(|e| StartupCheck::BucketList.provider(e))?;
    let first = backend
        .put_if_absent(ctx, &key, Bytes::from_static(b"first"))
        .await
        .map_err(|e| StartupCheck::Create.provider(e))?;
    let result = verify(backend, ctx, &key, first).await;
    // Always attempt cleanup after successfully creating our own probe. A deadline or
    // network failure may leave a health key, which is safe to expire independently.
    let cleanup = match backend.delete_batch(ctx, &[key]).await {
        Err(error) => Err(StartupCheck::Delete.provider(error)),
        Ok(batch) => match batch.outcomes.as_slice() {
            [Ok(())] => Ok(()),
            [Err(error)] => Err(StartupCheck::Delete.failed(error.kind)),
            _ => Err(StartupCheck::Delete.failed(Kind::Corruption)),
        },
    };
    result.and(cleanup)
}

async fn verify<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    key: &str,
    first: ObjectVersion,
) -> Result<(), S3StartupError> {
    use StartupCheck::*;
    let next = Bytes::from_static(b"second");
    match backend.put_if_absent(ctx, key, next.clone()).await {
        Err(e) if e.kind == Kind::Conflict => (),
        Err(e) => return Err(RejectOverwrite.provider(e)),
        Ok(_) => return Err(RejectOverwrite.failed(Kind::Unsupported)),
    }
    let version = backend
        .compare_and_swap(ctx, key, &first, next.clone())
        .await
        .map_err(|e| CompareAndSwap.provider(e))?;
    match backend
        .compare_and_swap(ctx, key, &first, Bytes::from_static(b"stale"))
        .await
    {
        Err(e) if e.kind == Kind::PreconditionFailed => (),
        Err(e) => return Err(RejectStale.provider(e)),
        Ok(_) => return Err(RejectStale.failed(Kind::Unsupported)),
    }
    let checked = &ctx.clone().with_checksum(Digest::of(&next));
    let head = backend.head(checked, key).await.map_err(|e| Head.provider(e))?;
    if head.size != next.len() as u64 || head.version != version {
        return Err(Head.failed(Kind::Corruption));
    }
    let bytes = backend
        .get_range(checked, key, 0..head.size)
        .await
        .map_err(|e| Read.provider(e))?;
    if bytes != next {
        return Err(Read.failed(Kind::Corruption));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::backend::{contract::request, Fault, MemoryObjectBackend, Operation};

    #[tokio::test]
    async fn startup_reports_each_failure_and_cleans_up_its_own_key() {
        let b = MemoryObjectBackend::default();
        let ctx = request();
        let prefix = "test/cluster/";
        let key = format!("{prefix}CURRENT");
        let version = b
            .put_if_absent(&ctx, &key, Bytes::from_static(b"existing"))
            .await
            .unwrap();
        assert_eq!(probe(&b, &ctx, "/").await.unwrap_err().check, StartupCheck::Prefix);
        probe(&b, &ctx, prefix).await.unwrap();
        for (op, check) in [
            (Operation::ListPage, StartupCheck::BucketList),
            (Operation::PutIfAbsent, StartupCheck::Create),
            (Operation::CompareAndSwap, StartupCheck::CompareAndSwap),
            (Operation::Head, StartupCheck::Head),
            (Operation::GetRange, StartupCheck::Read),
            (Operation::DeleteBatch, StartupCheck::Delete),
        ] {
            b.inject(op, Fault::Fail(Kind::PermissionDenied));
            let error = probe(&b, &ctx, prefix).await.unwrap_err();
            assert_eq!(error.check, check);
            assert_eq!(error.cause, Kind::PermissionDenied);
            let diagnostic = error.to_string();
            assert!(!diagnostic.contains(prefix));
            if op != Operation::DeleteBatch {
                assert_eq!(
                    b.list_page(&ctx, prefix, None, 2).await.unwrap().keys,
                    vec![key.clone()]
                );
            }
            assert_eq!(b.head(&ctx, &key).await.unwrap().version, version);
        }
    }
}
