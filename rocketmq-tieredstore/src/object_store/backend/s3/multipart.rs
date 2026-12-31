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

//! Stream ordered parts through a bounded set of OpenDAL writers. The writer owns
//! provider-specific part tokens. Returned receipts are valid only for this session.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use opendal::Writer;
use parking_lot::Mutex;
use sha2::{Digest as _, Sha256};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;

use super::super::request::MAX_PARTS;
use super::{
    translate, Call, CloudStoreError, Digest, Kind, MultipartUpload, ObjectVersion, S3Backend, UploadedPart, PART_SIZE,
    SHA256,
};

/// Time to abort one abandoned session at the provider.
const RECLAIM_TIME: Duration = Duration::from_secs(1);

pub(super) struct Uploads {
    maximum: usize,
    sessions: Mutex<HashMap<String, Arc<AsyncMutex<Session>>>>,
}

struct Session {
    upload: MultipartUpload,
    writer: Writer,
    digest: Sha256,
    receipts: Vec<UploadedPart>,
    phase: Phase,
    /// The latest deadline of its requests. The owner is gone after it.
    deadline: Instant,
}

#[derive(PartialEq, Eq)]
enum Phase {
    Open,
    /// Cancelling a writer operation can leave remote state ambiguous. Never
    /// append more bytes through that writer. Reconcile its key and abort it.
    Uncertain,
    Closed,
}

impl Uploads {
    pub(super) fn new(maximum: usize) -> Self {
        Self {
            maximum,
            sessions: Mutex::default(),
        }
    }

    fn lookup(&self, upload: &MultipartUpload) -> Option<Arc<AsyncMutex<Session>>> {
        self.sessions.lock().get(&upload.upload_id).cloned()
    }

    fn remove(&self, session: &mut Session) {
        session.phase = Phase::Closed;
        self.sessions.lock().remove(&session.upload.upload_id);
    }
}

impl Session {
    fn validate(&self, call: Call<'_>, upload: &MultipartUpload) -> Result<(), CloudStoreError> {
        if &self.upload != upload {
            return Err(call.error(Kind::PreconditionFailed));
        }
        if self.phase != Phase::Open {
            return Err(call.error(Kind::Conflict));
        }
        Ok(())
    }

    fn abandoned(&self) -> bool {
        match self.phase {
            Phase::Open => self.deadline <= Instant::now(),
            Phase::Uncertain => true,
            Phase::Closed => false,
        }
    }
}

impl S3Backend {
    /// Close abandoned sessions when none is left for a new upload. An uncertain
    /// session accepts nothing but an abort, and its owner may never send that.
    async fn reclaim(&self) {
        let sessions: Vec<_> = {
            let sessions = self.uploads.sessions.lock();
            if sessions.len() < self.uploads.maximum {
                return;
            }
            sessions.values().cloned().collect()
        };
        for session in sessions {
            // A request is in progress in a locked session.
            let Ok(mut session) = session.try_lock() else {
                continue;
            };
            if session.abandoned() {
                // The lifecycle rule of the bucket removes the parts that a
                // failed abort leaves behind.
                self.uploads.remove(&mut session);
                let _ = tokio::time::timeout(RECLAIM_TIME, session.writer.abort()).await;
            }
        }
    }

    pub(super) async fn begin(
        &self,
        call: Call<'_>,
        size: u64,
        checksum: Digest,
    ) -> Result<MultipartUpload, CloudStoreError> {
        if size == 0 || size.div_ceil(PART_SIZE as u64) > u64::from(MAX_PARTS) {
            return Err(call.error(Kind::InvalidRequest));
        }
        call.check_checksum(Some(checksum))?;
        self.reclaim().await;
        // OpenDAL creates its remote session lazily when the writer needs multipart.
        let writer = self
            .operator
            .writer_with(call.key)
            .if_not_exists(true)
            .user_metadata([(SHA256.to_owned(), checksum.to_string())])
            .chunk(PART_SIZE)
            .concurrent(1)
            .await
            .map_err(|e| translate(call, e))?;
        let upload = MultipartUpload {
            key: call.key.to_owned(),
            upload_id: format!("{:032x}", rand::random::<u128>()),
            writer_epoch: call.ctx.writer_epoch,
            size,
            checksum,
        };
        let mut sessions = self.uploads.sessions.lock();
        if sessions.len() >= self.uploads.maximum || sessions.contains_key(&upload.upload_id) {
            return Err(call.error(Kind::QuotaExceeded));
        }
        let session = Session {
            upload: upload.clone(),
            writer,
            digest: Sha256::new(),
            receipts: Vec::new(),
            phase: Phase::Open,
            deadline: call.ctx.deadline,
        };
        sessions.insert(upload.upload_id.clone(), Arc::new(AsyncMutex::new(session)));
        Ok(upload)
    }

    pub(super) async fn part(
        &self,
        call: Call<'_>,
        upload: &MultipartUpload,
        number: u32,
        data: Bytes,
    ) -> Result<UploadedPart, CloudStoreError> {
        call.check_owner(upload)?;
        if !(1..=MAX_PARTS).contains(&number) || data.is_empty() {
            return Err(call.error(Kind::InvalidRequest));
        }
        let start = u64::from(number - 1) * PART_SIZE as u64;
        let size = data.len() as u64;
        if size != upload.size.saturating_sub(start).min(PART_SIZE as u64) {
            return Err(call.error(Kind::InvalidRequest));
        }
        let session = self.uploads.lookup(upload).ok_or_else(|| call.error(Kind::NotFound))?;
        let mut session = session.lock().await;
        session.validate(call, upload)?;
        session.deadline = session.deadline.max(call.ctx.deadline);
        let index = number as usize - 1;
        let checksum = call.body_checksum(&data)?;
        if let Some(receipt) = session.receipts.get(index) {
            return if receipt.checksum == checksum {
                Ok(receipt.clone())
            } else {
                Err(call.error(Kind::Conflict))
            };
        }
        if index != session.receipts.len() {
            return Err(call.error(Kind::InvalidRequest));
        }
        call.check_budget()?;
        session.phase = Phase::Uncertain;
        session
            .writer
            .write(data.clone())
            .await
            .map_err(|e| translate(call, e))?;
        session.digest.update(&data);
        let receipt = UploadedPart {
            number,
            token: format!("{}-{number}", upload.upload_id),
            size,
            checksum,
        };
        session.receipts.push(receipt.clone());
        session.phase = Phase::Open;
        Ok(receipt)
    }

    pub(super) async fn complete(
        &self,
        call: Call<'_>,
        upload: &MultipartUpload,
        parts: &[UploadedPart],
    ) -> Result<ObjectVersion, CloudStoreError> {
        call.check_parts(upload, parts, PART_SIZE)?;
        let session = self.uploads.lookup(upload).ok_or_else(|| call.error(Kind::NotFound))?;
        let mut session = session.lock().await;
        session.validate(call, upload)?;
        if session.receipts != parts {
            return Err(call.error(Kind::PreconditionFailed));
        }
        let digest: [u8; 32] = session.digest.clone().finalize().into();
        if upload.checksum.as_bytes() != &digest {
            return Err(call.error(Kind::ChecksumMismatch));
        }
        call.check_budget()?;
        session.phase = Phase::Uncertain;
        let result = session.writer.close().await;
        let error = match result {
            Ok(_) => {
                self.uploads.remove(&mut session);
                call.error(Kind::Corruption)
            }
            Err(e) => {
                let error = translate(call, e);
                match error.kind {
                    Kind::Conflict
                    | Kind::PreconditionFailed
                    | Kind::Timeout
                    | Kind::Network
                    | Kind::ServiceUnavailable => error,
                    _ => return Err(error),
                }
            }
        };
        // Verify HEAD even when close reported success. A failed close can mean another
        // writer already completed this exact deterministic key.
        let version = self.reconcile(call, upload.size, upload.checksum, error).await?;
        if session.phase == Phase::Uncertain {
            session.writer.abort().await.map_err(|e| translate(call, e))?;
            self.uploads.remove(&mut session);
        }
        Ok(version)
    }

    pub(super) async fn abort(&self, call: Call<'_>, upload: &MultipartUpload) -> Result<(), CloudStoreError> {
        let Some(session) = self.uploads.lookup(upload) else {
            return Ok(());
        };
        let mut session = session.lock().await;
        if &session.upload != upload {
            return Err(call.error(Kind::PreconditionFailed));
        }
        if session.phase != Phase::Closed {
            session.phase = Phase::Uncertain;
            session.writer.abort().await.map_err(|e| translate(call, e))?;
            self.uploads.remove(&mut session);
        }
        Ok(())
    }
}
