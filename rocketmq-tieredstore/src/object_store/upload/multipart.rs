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

//! Keep an upload handle outside the Broker's local disk. On an uncertain
//! completion first check the immutable key. A transport-bound session may
//! not survive process loss, so abort it and replay from the pinned WAL.

use serde::{Deserialize, Serialize};

use super::*;
use crate::object_store::backend::{CloudStoreErrorKind as Kind, MultipartUpload};

#[derive(Serialize, Deserialize)]
struct Journal {
    key: String,
    upload_id: String,
    writer_epoch: u64,
    size: u64,
    checksum: Digest,
}

impl Journal {
    fn from_upload(upload: &MultipartUpload) -> Self {
        Self {
            key: upload.key.clone(),
            upload_id: upload.upload_id.clone(),
            writer_epoch: upload.writer_epoch,
            size: upload.size,
            checksum: upload.checksum,
        }
    }

    fn into_upload(self) -> MultipartUpload {
        MultipartUpload {
            key: self.key,
            upload_id: self.upload_id,
            writer_epoch: self.writer_epoch,
            size: self.size,
            checksum: self.checksum,
        }
    }
}

const MAX_JOURNAL: u64 = 16 * 1024;
/// Time to close a failed session, also after the deadline of its request.
const ABORT_TIME: Duration = Duration::from_secs(1);

async fn existing<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    key: &str,
    object: ObjectRef,
) -> Result<bool, UploadError> {
    let head = match backend.head(ctx, key).await {
        Err(error) if error.kind == Kind::NotFound => return Ok(false),
        result => result?,
    };
    if head.size != object.size || head.checksum.is_some_and(|hash| hash != object.sha256) {
        return Err(MetadataError::Corrupt(FormatError::DigestMismatch).into());
    }
    if head.checksum.is_none() {
        let bytes = backend.get_range(ctx, key, 0..head.size).await?;
        object.verify(&bytes).map_err(MetadataError::Corrupt)?;
    }
    Ok(true)
}

async fn clear<B: CloudObjectBackend>(backend: &B, ctx: &RequestContext, key: &str) -> Result<(), UploadError> {
    let result = backend.delete_batch(ctx, &[key.to_owned()]).await?;
    result
        .outcomes
        .into_iter()
        .next()
        .ok_or(MetadataError::MissingObject)??;
    Ok(())
}

async fn abort_previous<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    journal: &str,
    key: &str,
    object: ObjectRef,
) -> Result<(), UploadError> {
    let Some(old) = read_journal(backend, ctx, journal).await? else {
        return Ok(());
    };
    if old.key != key
        || old.checksum != object.sha256
        || old.size != object.size
        || old.writer_epoch != ctx.writer_epoch
    {
        return Err(MetadataError::Corrupt(FormatError::WrongObject).into());
    }
    backend.abort_multipart(ctx, &old).await?;
    clear(backend, ctx, journal).await
}

/// A backend keeps few sessions open. The next attempt can have another chunk
/// boundary and thus another key, so nobody else would close this session.
async fn discard<B: CloudObjectBackend>(backend: &B, parent: &RequestContext, upload: &MultipartUpload) {
    let ctx = RequestContext {
        deadline: parent.deadline.max(Instant::now() + ABORT_TIME),
        expected_checksum: None,
        ..parent.clone()
    };
    if let Err(error) = backend.abort_multipart(&ctx, upload).await {
        tracing::warn!(%error, "failed tiered upload session could not be aborted");
    }
}

pub(super) async fn put<B: CloudObjectBackend>(
    owner: &mut WriterSession<B>,
    ctx: &RequestContext,
    key: &str,
    object: ObjectRef,
    bytes: Bytes,
    part_size: usize,
) -> Result<(), UploadError> {
    let backend = owner.store().backend().clone();
    let chunk = backend
        .capabilities()
        .min_part_size
        .map(|min| if min > 1 { min } else { part_size });
    let request = ctx.clone().with_checksum(object.sha256);
    let Some(chunk) = chunk.filter(|part| *part > 0 && bytes.len() > *part) else {
        return match backend.put_if_absent(&request, key, bytes).await {
            Ok(_) => Ok(()),
            Err(error) if matches!(error.kind, Kind::Timeout | Kind::Network | Kind::ServiceUnavailable) => {
                if existing(&backend, ctx, key, object).await? {
                    Ok(())
                } else {
                    Err(error.into())
                }
            }
            Err(error) => Err(error.into()),
        };
    };
    if bytes.len().div_ceil(chunk) > 10_000 {
        return Err(UploadError::InvalidConfig);
    }
    let cp = owner.publication().checkpoint();
    let journal = format!(
        "{}uploads/{:020}/{}",
        cp.queue.prefix(),
        cp.writer_epoch,
        Digest::of(key.as_bytes())
    );
    let complete = existing(&backend, ctx, key, object).await?;
    abort_previous(&backend, ctx, &journal, key, object).await?;
    if complete {
        return Ok(());
    }
    let upload = backend
        .begin_multipart(&request, key, object.size, object.sha256)
        .await?;
    let record = serde_json::to_vec(&Journal::from_upload(&upload)).map_err(|_| FormatError::InvalidEncoding)?;
    if record.len() as u64 > MAX_JOURNAL {
        backend.abort_multipart(ctx, &upload).await?;
        return Err(FormatError::TooLarge.into());
    }
    if let Err(error) = backend.put_if_absent(ctx, &journal, record.into()).await {
        // No part was sent yet. A timed out create can also leave a journal
        // whose handle is safe for the next replay to abort again.
        discard(&backend, ctx, &upload).await;
        return Err(error.into());
    }
    let sent: Result<(), UploadError> = async {
        let mut receipts = Vec::new();
        for (part, offset) in (0..bytes.len()).step_by(chunk).enumerate() {
            let data = bytes.slice(offset..bytes.len().min(offset.saturating_add(chunk)));
            let receipt = backend.upload_part(ctx, &upload, part as u32 + 1, data).await?;
            receipts.push(receipt);
        }
        owner.complete_multipart(ctx, &upload, &receipts).await?;
        Ok(())
    }
    .await;
    if let Err(error) = sent {
        // Keep the journal. An abort without a result is tried again from it.
        discard(&backend, ctx, &upload).await;
        return Err(error);
    }
    if !existing(&backend, ctx, key, object).await? {
        return Err(MetadataError::MissingObject.into());
    }
    clear(&backend, ctx, &journal).await
}

pub(in crate::object_store) async fn read_journal<B: CloudObjectBackend>(
    backend: &B,
    ctx: &RequestContext,
    journal: &str,
) -> Result<Option<MultipartUpload>, MetadataError> {
    let head = match backend.head(ctx, journal).await {
        Err(error) if error.kind == Kind::NotFound => return Ok(None),
        result => result?,
    };
    if head.size > MAX_JOURNAL {
        return Err(MetadataError::Corrupt(FormatError::TooLarge));
    }
    let bytes = backend.get_range(ctx, journal, 0..head.size).await?;
    if head.checksum.is_some_and(|hash| hash != Digest::of(&bytes)) {
        return Err(MetadataError::Corrupt(FormatError::DigestMismatch));
    }
    let old: Journal =
        serde_json::from_slice(&bytes).map_err(|_| MetadataError::Corrupt(FormatError::InvalidEncoding))?;
    Ok(Some(old.into_upload()))
}
