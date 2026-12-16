// Copyright 2026 The RocketMQ Rust Authors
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

use bytes::BytesMut;
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::utils::crc32_utils::crc32;

use super::{FrameError, FrameHeader};

/// Appends a complete V1 or V2 CommitLog frame using the current body and properties.
/// Compressed body bytes are emitted verbatim when marked compressed. An already
/// decompressed message is emitted with its current system flags and a new body CRC.
/// Topics over Java's signed-byte boundary use V2. Both host bits are derived from the addresses.
///
/// # Errors
///
/// Returns an error for an unread body, a field exceeding its signed wire length,
/// or an unknown compression type when `COMPRESSED_FLAG` is set. With the flag
/// clear, the encoder skips codec validation. The destination is unchanged on error.
pub fn encode_frame(message: &StoredMessage, output: &mut BytesMut) -> Result<(), FrameError> {
    let body = message.body.as_ref().ok_or(FrameError::InvalidLength("unread body"))?;
    let topic = message.topic.as_bytes();
    let topic_len = i16::try_from(topic.len()).map_err(|_| FrameError::InvalidLength("topic"))?;
    let version = if topic_len <= i16::from(i8::MAX) {
        MessageVersion::V1
    } else {
        MessageVersion::V2
    };
    let meta = &message.meta;
    meta.sys_flag.compression().map_err(FrameError::Compression)?;
    let mut header = FrameHeader::new(version, topic, meta)?;
    header.write(output, body, crc32(body), meta.flag, message.properties.encoded_len())?;
    message.properties.encode_into(output);
    Ok(())
}
