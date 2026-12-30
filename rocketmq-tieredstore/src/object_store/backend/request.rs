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

//! Validation and budgets shared by object backends.

use std::future::Future;
use std::ops::Range;

use bytes::Bytes;
use tokio::time::Instant;

use super::CloudStoreErrorKind as Kind;
use super::{CloudStoreError, Digest, MultipartUpload, Operation, RequestContext, UploadedPart};

pub(super) const MAX_PARTS: u32 = 10_000;
pub(super) const MAX_BATCH: usize = 1_000;

#[derive(Clone, Copy)]
pub(super) struct Call<'a> {
    pub ctx: &'a RequestContext,
    provider: &'static str,
    pub operation: Operation,
    pub key: &'a str,
}

impl<'a> Call<'a> {
    pub fn new(ctx: &'a RequestContext, provider: &'static str, operation: Operation, key: &'a str) -> Self {
        Self {
            ctx,
            provider,
            operation,
            key,
        }
    }

    pub fn error(self, kind: Kind) -> CloudStoreError {
        CloudStoreError {
            kind,
            operation: self.operation,
            provider: self.provider,
            operation_id: self.ctx.operation_id,
            key_hash: Digest::of(self.key.as_bytes()),
            status: None,
            request_id: None,
            retry_after: None,
        }
    }

    pub fn check_budget(self) -> Result<(), CloudStoreError> {
        if self.ctx.cancellation.is_cancelled() {
            Err(self.error(Kind::Cancelled))
        } else if Instant::now() >= self.ctx.deadline {
            Err(self.error(Kind::Timeout))
        } else {
            Ok(())
        }
    }

    /// Check the budget before polling even operations that are immediately ready.
    pub async fn run<T>(self, request: impl Future<Output = Result<T, CloudStoreError>>) -> Result<T, CloudStoreError> {
        self.check_budget()?;
        match self.operation {
            Operation::DeleteBatch => (),
            Operation::ListPage if self.key.is_empty() => (),
            Operation::ListPage => self.check_key(self.key.strip_suffix('/').unwrap_or(self.key))?,
            _ => self.check_key(self.key)?,
        }
        tokio::select! {
            biased;
            _ = self.ctx.cancellation.cancelled() => Err(self.error(Kind::Cancelled)),
            _ = tokio::time::sleep_until(self.ctx.deadline) => Err(self.error(Kind::Timeout)),
            result = request => {
                self.check_budget()?;
                result
            }
        }
    }

    /// Keys must survive adapters that normalize path components unchanged.
    fn check_key(self, key: &str) -> Result<(), CloudStoreError> {
        if key.len() > 1024
            || key.trim() != key
            || key.chars().any(char::is_control)
            || key.contains('\\')
            || key.split('/').any(|component| matches!(component, "" | "." | ".."))
        {
            return Err(self.error(Kind::InvalidRequest));
        }
        Ok(())
    }

    pub fn check_batch(self, keys: &[String]) -> Result<(), CloudStoreError> {
        if !(1..=MAX_BATCH).contains(&keys.len()) {
            return Err(self.error(Kind::InvalidRequest));
        }
        for key in keys {
            self.check_key(key)?;
        }
        Ok(())
    }

    pub fn check_page(self, limit: usize, continuation: Option<&str>) -> Result<(), CloudStoreError> {
        if !(1..=MAX_BATCH).contains(&limit) || continuation.is_some_and(str::is_empty) {
            return Err(self.error(Kind::InvalidRequest));
        }
        Ok(())
    }

    pub fn check_range(self, range: &Range<u64>, size: u64) -> Result<(), CloudStoreError> {
        if range.start > range.end || range.end > size {
            return Err(self.error(Kind::InvalidRange));
        }
        Ok(())
    }

    pub fn check_checksum(self, checksum: Option<Digest>) -> Result<(), CloudStoreError> {
        if let Some(expected) = self.ctx.expected_checksum {
            match checksum {
                None => return Err(self.error(Kind::Unsupported)),
                Some(actual) if actual != expected => return Err(self.error(Kind::ChecksumMismatch)),
                Some(_) => (),
            }
        }
        Ok(())
    }

    pub fn body_checksum(self, data: &Bytes) -> Result<Digest, CloudStoreError> {
        let digest = Digest::of(data);
        self.check_checksum(Some(digest))?;
        Ok(digest)
    }

    pub fn check_owner(self, upload: &MultipartUpload) -> Result<(), CloudStoreError> {
        if upload.writer_epoch != self.ctx.writer_epoch {
            return Err(self.error(Kind::Fenced));
        }
        Ok(())
    }

    pub fn check_parts(
        self,
        upload: &MultipartUpload,
        parts: &[UploadedPart],
        min_part_size: usize,
    ) -> Result<(), CloudStoreError> {
        self.check_owner(upload)?;
        self.check_checksum(Some(upload.checksum))?;
        if parts.is_empty() || parts.len() > MAX_PARTS as usize {
            return Err(self.error(Kind::InvalidRequest));
        }
        let mut total = 0u64;
        for (index, part) in parts.iter().enumerate() {
            if part.number as usize != index + 1
                || part.size == 0
                || (index + 1 < parts.len() && part.size < min_part_size as u64)
            {
                return Err(self.error(Kind::InvalidRequest));
            }
            total = total
                .checked_add(part.size)
                .ok_or_else(|| self.error(Kind::InvalidRequest))?;
        }
        if total != upload.size {
            return Err(self.error(Kind::InvalidRequest));
        }
        Ok(())
    }
}
