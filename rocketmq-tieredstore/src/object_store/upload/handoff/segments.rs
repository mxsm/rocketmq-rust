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

//! Read the exported committed prefix of regular files only. Both the
//! preflight pass and the import pass verify the same digest. No file is
//! modified, even when a segment contains an uncommitted suffix.

use super::*;
use crate::file::FileSegmentType;
use crate::store::TieredStoreIdentity;
use sha2::{Digest as _, Sha256};
use std::path::Path;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, BufReader, Take};

/// Base and committed length are byte positions for both Java segment types.
/// For ConsumeQueue the first queue offset is `base_offset / 20`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JavaSegment {
    pub base_offset: u64,
    pub committed_bytes: u64,
    pub sha256: Digest,
}

struct Input {
    bytes: BufReader<Take<File>>,
    remaining: u64,
    hash: Sha256,
}

pub(super) struct SegmentStream<'a> {
    export: &'a FrozenQueue,
    root: &'a Path,
    kind: FileSegmentType,
    segments: &'a [JavaSegment],
    input: Option<Input>,
    pub(super) cursor: u64,
    pub(super) end: u64,
}

impl<'a> SegmentStream<'a> {
    pub(super) fn new(export: &'a FrozenQueue, root: &'a Path, kind: FileSegmentType) -> Result<Self, HandoffError> {
        let (segments, unit) = match kind {
            FileSegmentType::CommitLog => (&export.commit_log, 1),
            FileSegmentType::ConsumeQueue => (&export.consume_queue, CONSUME_QUEUE_UNIT_SIZE as u64),
            FileSegmentType::Index => return Err(HandoffError::Inventory),
        };
        let cursor = segments.first().ok_or(HandoffError::Inventory)?.base_offset;
        let mut end = cursor;
        for segment in segments {
            if segment.base_offset != end
                || segment.committed_bytes == 0
                || !end.is_multiple_of(unit)
                || !segment.committed_bytes.is_multiple_of(unit)
            {
                return Err(HandoffError::Inventory);
            }
            end = end
                .checked_add(segment.committed_bytes)
                .filter(|end| *end <= i64::MAX as u64)
                .ok_or(HandoffError::Inventory)?;
        }
        Ok(Self {
            export,
            root,
            kind,
            segments,
            input: None,
            cursor,
            end,
        })
    }

    async fn open(&self, segment: &JavaSegment) -> Result<Input, HandoffError> {
        let identity = TieredStoreIdentity {
            cluster_name: self.export.cluster.clone(),
            broker_name: self.export.broker.clone(),
        };
        let name = JavaV1Codec.segment_path(
            &identity,
            &self.export.topic,
            self.export.queue_id,
            self.kind,
            segment.base_offset as i64,
        )?;
        let path = self.root.join(name);
        if tokio::fs::canonicalize(&path).await? != path || !tokio::fs::symlink_metadata(&path).await?.is_file() {
            return Err(HandoffError::Inventory);
        }
        let file = File::open(path).await?;
        if file.metadata().await?.len() < segment.committed_bytes {
            return Err(HandoffError::Inventory);
        }
        Ok(Input {
            bytes: BufReader::with_capacity(128 * 1024, file.take(segment.committed_bytes)),
            remaining: segment.committed_bytes,
            hash: Sha256::new(),
        })
    }

    pub(super) async fn preflight(&self) -> Result<(), HandoffError> {
        let mut buf = vec![0; 128 * 1024];
        for segment in self.segments {
            let mut input = self.open(segment).await?;
            loop {
                let read = input.bytes.read(&mut buf).await?;
                if read == 0 {
                    break;
                }
                input.hash.update(&buf[..read]);
                input.remaining -= read as u64;
            }
            input.verify(segment)?;
        }
        Ok(())
    }

    /// Java never splits a frame or queue unit across segment boundaries.
    pub(super) async fn read(&mut self, out: &mut [u8]) -> Result<(), HandoffError> {
        let (segment, rest) = self.segments.split_first().ok_or(HandoffError::Inventory)?;
        if self.input.is_none() {
            self.input = Some(self.open(segment).await?);
        }
        let input = self.input.as_mut().ok_or(HandoffError::Inventory)?;
        input.remaining = input
            .remaining
            .checked_sub(out.len() as u64)
            .ok_or(HandoffError::Inventory)?;
        input.bytes.read_exact(out).await?;
        input.hash.update(&*out);
        self.cursor += out.len() as u64;
        if input.remaining == 0 {
            self.input.take().ok_or(HandoffError::Inventory)?.verify(segment)?;
            self.segments = rest;
        }
        Ok(())
    }
}

impl Input {
    fn verify(self, segment: &JavaSegment) -> Result<(), HandoffError> {
        let hash: [u8; 32] = self.hash.finalize().into();
        if self.remaining != 0 || &hash != segment.sha256.as_bytes() {
            return Err(HandoffError::Mismatch);
        }
        Ok(())
    }
}
