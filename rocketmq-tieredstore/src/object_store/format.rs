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

use serde::{de::DeserializeOwned, Deserialize, Serialize};

use super::{Digest, FormatError, Profile, QueueId};

const HEADER: usize = 4 + 32;

fn encode<T: Serialize>(value: &T, magic: &[u8; 4], limit: usize) -> Result<Vec<u8>, FormatError> {
    let mut bytes = vec![0; HEADER];
    bytes[..4].copy_from_slice(magic);
    serde_json::to_writer(&mut bytes, value).map_err(|_| FormatError::InvalidEncoding)?;
    if bytes.len() > limit {
        return Err(FormatError::TooLarge);
    }
    let hash = Digest::of(&bytes[HEADER..]);
    bytes[4..HEADER].copy_from_slice(hash.as_bytes());
    Ok(bytes)
}

fn decode<T: DeserializeOwned>(bytes: &[u8], magic: &[u8; 4], limit: usize) -> Result<T, FormatError> {
    if bytes.len() > limit {
        return Err(FormatError::TooLarge);
    }
    let (header, body) = bytes.split_at_checked(HEADER).ok_or(FormatError::InvalidEncoding)?;
    if &header[..4] != magic {
        return Err(FormatError::WrongVersion);
    }
    if &header[4..] != Digest::of(body).as_bytes() {
        return Err(FormatError::DigestMismatch);
    }
    serde_json::from_slice(body).map_err(|_| FormatError::InvalidEncoding)
}

macro_rules! record {
    ($ty:ident, $magic:literal, $max:expr) => {
        impl $ty {
            pub const MAX_BYTES: usize = $max;

            /// Encodes a bounded V1 record in declaration order.
            ///
            /// # Errors
            /// Rejects invalid fields or records exceeding the format limit.
            pub fn encode(&self) -> Result<Vec<u8>, FormatError> {
                self.validate()?;
                encode(self, $magic, Self::MAX_BYTES)
            }

            /// # Errors
            /// Rejects an oversized, corrupt, unsupported or inconsistent record.
            pub fn decode(bytes: &[u8]) -> Result<Self, FormatError> {
                let value: Self = decode(bytes, $magic, Self::MAX_BYTES)?;
                value.validate()?;
                Ok(value)
            }
        }
    };
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ObjectKind {
    CommitLog,
    ConsumeQueue,
    Index,
    Manifest,
}

impl ObjectKind {
    fn path(self) -> &'static str {
        match self {
            Self::CommitLog => "commitlog",
            Self::ConsumeQueue => "consumequeue",
            Self::Index => "index",
            Self::Manifest => "manifests",
        }
    }
}

/// The half-open range counts logical bytes for a CommitLog and messages for other objects.
/// The path is derived from typed fields, never taken from untrusted manifest text.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ObjectRef {
    pub kind: ObjectKind,
    pub start: u64,
    pub end: u64,
    pub size: u64,
    pub sha256: Digest,
}

impl ObjectRef {
    /// # Errors
    /// Rejects empty, reversed or size-inconsistent extents.
    pub fn new(kind: ObjectKind, start: u64, end: u64, bytes: &[u8]) -> Result<Self, FormatError> {
        let object = Self {
            kind,
            start,
            end,
            size: bytes.len() as u64,
            sha256: Digest::of(bytes),
        };
        object.validate()?;
        Ok(object)
    }

    fn validate(&self) -> Result<(), FormatError> {
        if self.start >= self.end || self.size == 0 {
            return Err(FormatError::InvalidRange);
        }
        let len = self.end - self.start;
        let valid = match self.kind {
            ObjectKind::CommitLog => len == self.size,
            ObjectKind::ConsumeQueue => len.checked_mul(20) == Some(self.size),
            ObjectKind::Manifest => self.size <= ChunkManifestV1::MAX_BYTES as u64,
            ObjectKind::Index => true,
        };
        if !valid {
            return Err(FormatError::InvalidRange);
        }
        Ok(())
    }

    pub fn key(&self, queue: QueueId, source_epoch: u64) -> String {
        format!(
            "{}sources/{source_epoch:020}/{}/{:020}-{:020}-{}",
            queue.prefix(),
            self.kind.path(),
            self.start,
            self.end,
            self.sha256
        )
    }

    /// Checks bytes on read or after an ambiguous create-only write.
    ///
    /// # Errors
    /// An existing immutable object with different bytes is a conflict.
    pub fn verify(&self, bytes: &[u8]) -> Result<(), FormatError> {
        self.validate()?;
        if self.size != bytes.len() as u64 || self.sha256 != Digest::of(bytes) {
            return Err(FormatError::Conflict);
        }
        Ok(())
    }
}

record!(ObjectRef, b"TOR1", 1024);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ChunkV1 {
    pub commit_log: ObjectRef,
    pub consume_queue: ObjectRef,
    pub first_timestamp_ms: u64,
    pub last_timestamp_ms: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ChunkManifestV1 {
    pub queue: QueueId,
    pub source_epoch: u64,
    pub chunks: Vec<ChunkV1>,
}

impl ChunkManifestV1 {
    fn validate(&self) -> Result<(), FormatError> {
        self.queue.validate()?;
        if self.source_epoch == 0 || self.chunks.is_empty() {
            return Err(FormatError::InvalidIdentity);
        }
        let mut expected = None;
        for chunk in &self.chunks {
            let cl = chunk.commit_log;
            let cq = chunk.consume_queue;
            cl.validate()?;
            cq.validate()?;
            if cl.kind != ObjectKind::CommitLog || cq.kind != ObjectKind::ConsumeQueue {
                return Err(FormatError::WrongObject);
            }
            if expected.is_some_and(|ends| ends != (cl.start, cq.start)) {
                return Err(FormatError::InvalidRange);
            }
            expected = Some((cl.end, cq.end));
        }
        Ok(())
    }

    /// # Errors
    /// Requires at least one valid, contiguous CL/CQ pair.
    pub fn reference(&self) -> Result<ObjectRef, FormatError> {
        let bytes = self.encode()?;
        let first = self.chunks.first().ok_or(FormatError::InvalidRange)?;
        let last = self.chunks.last().ok_or(FormatError::InvalidRange)?;
        ObjectRef::new(
            ObjectKind::Manifest,
            first.consume_queue.start,
            last.consume_queue.end,
            &bytes,
        )
    }
}

record!(ChunkManifestV1, b"TMF1", 4 * 1024 * 1024);

/// An immutable, per-queue snapshot. All progress values are exclusive upper bounds.
/// The source position is a physical offset in the local CommitLog.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct QueueCheckpointV1 {
    pub queue: QueueId,
    pub profile: Profile,
    pub policy_epoch: u64,
    pub policy_sha256: Digest,
    pub writer_id: Digest,
    pub writer_epoch: u64,
    pub source_epoch: u64,
    pub previous: Option<Digest>,
    pub min_queue_offset: u64,
    pub visible_queue_offset: u64,
    pub source_commit_log_offset: u64,
    pub manifests: Vec<ObjectRef>,
    pub index_generation: Option<ObjectRef>,
    pub index_visible_queue_offset: u64,
    pub created_at_ms: u64,
}

impl QueueCheckpointV1 {
    fn validate(&self) -> Result<(), FormatError> {
        self.queue.validate()?;
        if self.writer_epoch == 0 || self.source_epoch == 0 || self.policy_epoch == 0 {
            return Err(FormatError::InvalidIdentity);
        }
        let mut cursor = self.min_queue_offset;
        for entry in &self.manifests {
            entry.validate()?;
            if entry.kind != ObjectKind::Manifest || entry.start != cursor {
                return Err(FormatError::InvalidRange);
            }
            cursor = entry.end;
        }
        if self.visible_queue_offset != cursor || self.index_visible_queue_offset > cursor {
            return Err(FormatError::InvalidRange);
        }
        match self.index_generation {
            Some(index) => {
                index.validate()?;
                if index.kind != ObjectKind::Index || index.end != self.index_visible_queue_offset {
                    return Err(FormatError::InvalidRange);
                }
            }
            None if self.index_visible_queue_offset != 0 => return Err(FormatError::InvalidRange),
            None => {}
        }
        Ok(())
    }

    /// Resolves only a manifest referenced by this snapshot, without a listing.
    ///
    /// # Errors
    /// Rejects foreign queues, stale epochs, corrupted bytes and incorrect ranges.
    pub fn resolve_manifest(&self, reference: &ObjectRef, bytes: &[u8]) -> Result<ChunkManifestV1, FormatError> {
        self.validate()?;
        if !self.manifests.contains(reference) {
            return Err(FormatError::WrongObject);
        }
        reference.verify(bytes)?;
        let manifest = ChunkManifestV1::decode(bytes)?;
        if manifest.queue != self.queue
            || manifest.source_epoch != self.source_epoch
            || manifest.chunks.first().map(|ch| ch.consume_queue.start) != Some(reference.start)
            || manifest.chunks.last().map(|ch| ch.consume_queue.end) != Some(reference.end)
        {
            return Err(FormatError::WrongObject);
        }
        Ok(manifest)
    }
}

record!(QueueCheckpointV1, b"TCP1", 1024 * 1024);

/// The sole mutable record. Only a conditional write may select a checkpoint.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct CurrentV1 {
    pub queue: QueueId,
    pub writer_epoch: u64,
    pub checkpoint: Digest,
}

impl CurrentV1 {
    fn validate(&self) -> Result<(), FormatError> {
        self.queue.validate()?;
        if self.writer_epoch == 0 {
            return Err(FormatError::InvalidIdentity);
        }
        Ok(())
    }

    /// # Errors
    /// Rejects an invalid checkpoint before deriving its content-addressed key.
    pub fn for_checkpoint(snapshot: &QueueCheckpointV1) -> Result<Self, FormatError> {
        Ok(Self {
            queue: snapshot.queue,
            writer_epoch: snapshot.writer_epoch,
            checkpoint: Digest::of(&snapshot.encode()?),
        })
    }

    pub fn checkpoint_key(&self) -> String {
        format!("{}checkpoints/{}", self.queue.prefix(), self.checkpoint)
    }

    /// # Errors
    /// Rejects a checkpoint that does not match this pointer exactly.
    pub fn resolve(&self, queue: QueueId, bytes: &[u8]) -> Result<QueueCheckpointV1, FormatError> {
        if bytes.len() > QueueCheckpointV1::MAX_BYTES {
            return Err(FormatError::TooLarge);
        }
        if self.queue != queue || self.checkpoint != Digest::of(bytes) {
            return Err(FormatError::WrongObject);
        }
        let checkpoint = QueueCheckpointV1::decode(bytes)?;
        if checkpoint.queue != queue || checkpoint.writer_epoch != self.writer_epoch {
            return Err(FormatError::WrongObject);
        }
        Ok(checkpoint)
    }
}

record!(CurrentV1, b"TCU1", 4096);
