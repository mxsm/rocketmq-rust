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

use bytes::{BufMut, BytesMut};
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::utils::crc32_utils::crc32;

use super::FrameError;

/// Appends a complete V1 or V2 CommitLog frame using the current body and properties.
/// Compressed body bytes are emitted verbatim when marked compressed. An already
/// decompressed message is emitted with its current system flags and a new body CRC.
/// Topics over Java's signed-byte boundary use V2. Both host bits are derived from the addresses.
///
/// # Errors
///
/// Returns an error for an unread body, an unknown compression type or a field that exceeds
/// its signed wire length. The destination is unchanged in these cases.
pub fn encode_frame(message: &StoredMessage, output: &mut BytesMut) -> Result<(), FrameError> {
    let body = message.body.as_ref().ok_or(FrameError::InvalidLength("unread body"))?;
    let body_len = i32::try_from(body.len()).map_err(|_| FrameError::InvalidLength("body"))?;
    let topic = message.topic.as_bytes();
    let topic_len = i16::try_from(topic.len()).map_err(|_| FrameError::InvalidLength("topic"))?;
    let version = if topic_len <= i16::from(i8::MAX) {
        MessageVersion::V1
    } else {
        MessageVersion::V2
    };
    let properties_len =
        i16::try_from(message.properties.encoded_len()).map_err(|_| FrameError::InvalidLength("properties"))?;
    let meta = message.meta;
    let flags = meta.sys_flag.with_hosts(meta.born_host, meta.store_host);
    flags.compression().map_err(FrameError::Compression)?;
    // 88 fixed bytes through the body length for two IPv4 hosts. Each IPv6 host adds 12.
    let header_len = 88 + 12 * (usize::from(meta.born_host.is_ipv6()) + usize::from(meta.store_host.is_ipv6()));
    let size = header_len + body.len() + version.get_topic_length_size() + topic.len() + 2 + properties_len as usize;
    let total = i32::try_from(size).map_err(|_| FrameError::InvalidSize)?;

    output.reserve(size);
    output.put_i32(total);
    output.put_i32(version.get_magic_code());
    output.put_u32(crc32(body));
    output.put_i32(meta.queue_id);
    output.put_i32(meta.flag);
    output.put_i64(meta.queue_offset);
    output.put_i64(meta.commit_log_offset);
    output.put_i32(flags.bits());
    output.put_i64(meta.born_timestamp);
    meta.born_host.encode_into(output);
    output.put_i64(meta.store_timestamp);
    meta.store_host.encode_into(output);
    output.put_i32(meta.reconsume_times);
    output.put_i64(meta.prepared_transaction_offset);
    output.put_i32(body_len);
    output.put_slice(body);
    match version {
        MessageVersion::V1 => output.put_u8(topic_len as u8),
        MessageVersion::V2 => output.put_i16(topic_len),
    }
    output.put_slice(topic);
    output.put_i16(properties_len);
    message.properties.encode_into(output);
    Ok(())
}
