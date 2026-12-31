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

//! Side-effect-free codecs for Apache RocketMQ tiered payloads.
//!
//! File identity, checksums, the index topic ID map and publication state belong
//! to the checkpoint. Java payloads do not contain a Rust-specific envelope.

mod index;

use std::fmt;

use bytes::Bytes;
pub use index::{IndexItem, IndexRecord, JavaIndex};
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::StoreMeta;
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::message::frame::{parse_frame, FrameError, FrameLayout};
use rocketmq_store_api::StoreOperation;

use crate::file::{path_codec, ConsumeQueueUnit, FileSegmentType, CONSUME_QUEUE_UNIT_SIZE};
use crate::object_store::StorageFormat;
use crate::store::TieredStoreIdentity;

/// A malformed record or reference. Diagnostics never include message contents.
#[derive(Debug)]
pub enum RecordCodecError {
    Frame(FrameError),
    InvalidOffset,
    InvalidQueueUnit,
    InvalidPath,
    InvalidIndex,
    MissingTopicId,
    Capacity,
}

impl fmt::Display for RecordCodecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Frame(_) => "invalid tiered CommitLog frame",
            Self::InvalidOffset => "invalid tiered message position",
            Self::InvalidQueueUnit => "invalid tiered consume queue reference",
            Self::InvalidPath => "invalid Java segment path",
            Self::InvalidIndex => "invalid Java tiered index",
            Self::MissingTopicId => "topic absent from the index generation",
            Self::Capacity => "tiered record exceeds capacity",
        })
    }
}

impl std::error::Error for RecordCodecError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Frame(error) => Some(error),
            _ => None,
        }
    }
}

impl From<FrameError> for RecordCodecError {
    fn from(error: FrameError) -> Self {
        Self::Frame(error)
    }
}

/// One validated frame. Body and property bytes retain their original encoding.
#[derive(Debug)]
pub struct DecodedMessage<'a> {
    pub meta: StoreMeta,
    pub layout: FrameLayout,
    pub topic: &'a str,
    pub body: &'a [u8],
    pub properties: &'a str,
    source: &'a [u8],
}

impl DecodedMessage<'_> {
    /// Append the already validated frame directly to an upload batch.
    ///
    /// # Errors
    /// An unrepresentable position or allocation failure leaves the output unchanged.
    pub fn append_to(&self, output: &mut Vec<u8>, tiered_offset: i64) -> Result<(), RecordCodecError> {
        check_range(tiered_offset, self.source.len() as i32)?;
        output
            .try_reserve(self.source.len())
            .map_err(|_| RecordCodecError::Capacity)?;
        // CommitLogInputStream patches only PHYSICALOFFSET. Even the optional
        // original property CRC, which covers the old offset, is left untouched.
        output.extend_from_slice(&self.source[..28]);
        output.extend_from_slice(&tiered_offset.to_be_bytes());
        output.extend_from_slice(&self.source[36..]);
        Ok(())
    }
}

pub trait TieredRecordCodec: Send + Sync {
    fn format(&self) -> StorageFormat;

    /// # Errors
    /// Returns a validation error before copying a malformed source frame.
    fn encode_commit_log(&self, source: &[u8], tiered_offset: i64) -> Result<Bytes, RecordCodecError>;

    /// # Errors
    /// Rejects malformed frames, invalid positions and incorrect body CRCs.
    fn decode_commit_log<'a>(&self, frame: &'a [u8]) -> Result<DecodedMessage<'a>, RecordCodecError>;

    /// # Errors
    /// Rejects negative offsets, empty units and end-offset overflow.
    fn encode_consume_queue(&self, unit: &ConsumeQueueUnit) -> Result<[u8; CONSUME_QUEUE_UNIT_SIZE], RecordCodecError>;

    /// # Errors
    /// Rejects malformed units and invalid CommitLog ranges.
    fn decode_consume_queue(&self, bytes: &[u8]) -> Result<ConsumeQueueUnit, RecordCodecError>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct JavaV1Codec;

fn check_range(offset: i64, size: i32) -> Result<(), RecordCodecError> {
    if offset < 0 || size <= 0 || offset.checked_add(i64::from(size)).is_none() {
        return Err(RecordCodecError::InvalidOffset);
    }
    Ok(())
}

impl JavaV1Codec {
    /// Check the complete source envelope without allocating an upload buffer.
    ///
    /// # Errors
    /// Reports the same validation failures as [Self::decode_commit_log].
    pub fn validate_frame_without_copy(&self, frame: &[u8]) -> Result<(), RecordCodecError> {
        self.decode_commit_log(frame).map(|_| ())
    }

    /// A CQ record is meaningful only if the referenced bytes contain that frame.
    ///
    /// # Errors
    /// Rejects a dangling offset, partial frame, size mismatch or damaged message.
    pub fn validate_reference<'a>(
        &self,
        unit: &ConsumeQueueUnit,
        frame: &'a [u8],
    ) -> Result<DecodedMessage<'a>, RecordCodecError> {
        let message = self.decode_commit_log(frame)?;
        if message.meta.commit_log_offset != unit.commit_log_offset || message.meta.store_size != unit.size {
            return Err(RecordCodecError::InvalidQueueUnit);
        }
        Ok(message)
    }

    /// Java POSIX segment path, relative to the tiered root. Shared indexes use
    /// the reserved Java index queue independently of the data queue.
    ///
    /// # Errors
    /// Rejects unsafe path components, negative offsets and negative queue IDs.
    pub fn segment_path(
        &self,
        identity: &TieredStoreIdentity,
        topic: &str,
        queue: i32,
        kind: FileSegmentType,
        offset: i64,
    ) -> Result<String, RecordCodecError> {
        let prefix = path_codec::namespace(identity).map_err(|_| RecordCodecError::InvalidPath)?;
        if !path_codec::component(topic) || queue < 0 || offset < 0 {
            return Err(RecordCodecError::InvalidPath);
        }
        let segment = match kind {
            FileSegmentType::CommitLog => "commitlog",
            FileSegmentType::ConsumeQueue => "consumequeue",
            FileSegmentType::Index => {
                return Ok(format!(
                    "{prefix}/{}/{}",
                    path_codec::INDEX,
                    path_codec::offset_name(offset as u64)
                ));
            }
        };
        Ok(path_codec::encode(
            &prefix,
            &format!("{topic}/{queue}/{segment}/{offset:020}"),
        ))
    }
}

impl TieredRecordCodec for JavaV1Codec {
    fn format(&self) -> StorageFormat {
        StorageFormat::JavaV1
    }

    fn encode_commit_log(&self, source: &[u8], tiered_offset: i64) -> Result<Bytes, RecordCodecError> {
        let message = self.decode_commit_log(source)?;
        let mut bytes = Vec::new();
        message.append_to(&mut bytes, tiered_offset)?;
        Ok(bytes.into())
    }

    fn decode_commit_log<'a>(&self, frame: &'a [u8]) -> Result<DecodedMessage<'a>, RecordCodecError> {
        let (layout, meta) = parse_frame(frame)?;
        check_range(meta.commit_log_offset, meta.store_size)?;
        if meta.queue_id < 0 || meta.queue_offset < 0 {
            return Err(RecordCodecError::InvalidOffset);
        }
        // MessageVersion.V1 reads a signed byte in Java.
        if layout.topic.is_empty() || (layout.version == MessageVersion::V1 && layout.topic.len() > i8::MAX as usize) {
            return Err(FrameError::InvalidLength("topic").into());
        }
        let topic = std::str::from_utf8(&frame[layout.topic.clone()]).map_err(|_| FrameError::InvalidUtf8("topic"))?;
        let properties = std::str::from_utf8(&frame[layout.properties.clone()])
            .map_err(|_| FrameError::InvalidUtf8("properties"))?;
        let body = &frame[layout.body.clone()];
        if !body.is_empty() && crc32(body) != meta.body_crc {
            return Err(FrameError::CrcMismatch.into());
        }
        Ok(DecodedMessage {
            source: frame,
            meta,
            layout,
            topic,
            body,
            properties,
        })
    }

    fn encode_consume_queue(&self, unit: &ConsumeQueueUnit) -> Result<[u8; CONSUME_QUEUE_UNIT_SIZE], RecordCodecError> {
        check_range(unit.commit_log_offset, unit.size)?;
        let mut encoded = [0; CONSUME_QUEUE_UNIT_SIZE];
        encoded[..8].copy_from_slice(&unit.commit_log_offset.to_be_bytes());
        encoded[8..12].copy_from_slice(&unit.size.to_be_bytes());
        encoded[12..].copy_from_slice(&unit.tags_code.to_be_bytes());
        Ok(encoded)
    }

    fn decode_consume_queue(&self, bytes: &[u8]) -> Result<ConsumeQueueUnit, RecordCodecError> {
        let unit = ConsumeQueueUnit::decode_slice(StoreOperation::Load, bytes)
            .map_err(|_| RecordCodecError::InvalidQueueUnit)?;
        check_range(unit.commit_log_offset, unit.size)?;
        Ok(unit)
    }
}
