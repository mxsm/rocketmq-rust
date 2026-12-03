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

use std::str;

use bytes::{BufMut, BytesMut};
use rocketmq_model::common::message::MessageVersion;

use super::{FrameError, FrameLayout};

/// Appends one record's historical delta-checksum representation and returns its physical size.
/// The Store advances by that size even for an empty body or an oversized lossy property block,
/// which previous Brokers omitted from the checksum. Compressed bodies stay on-wire.
///
/// # Errors
///
/// Invalid record framing or an invalid UTF-8 topic stops the current range and leaves the
/// destination unchanged. A complete prefix already appended by the caller remains valid.
pub fn append_checksum_frame(input: &[u8], output: &mut BytesMut) -> Result<usize, FrameError> {
    let (layout, meta) = FrameLayout::parse(input)?;
    let size = meta.store_size as usize;
    let topic = str::from_utf8(&input[layout.topic]).map_err(|_| FrameError::InvalidUtf8("topic"))?;
    if layout.body.is_empty() {
        return Ok(size);
    }
    let properties = String::from_utf8_lossy(&input[layout.properties]);
    let Ok(property_len) = i16::try_from(properties.len()) else {
        return Ok(size);
    };

    // The checksum header keeps the physical size and original CRC, but always writes V1 magic.
    // It omits the store timestamp and store host and encodes even a V1 topic with an i16 length.
    let after_born_host = 48 + if meta.born_host.is_ipv6() { 20 } else { 8 };
    let reconsume_times = layout.body.start - 16;
    output.put_i32(meta.store_size);
    output.put_i32(MessageVersion::V1.get_magic_code());
    output.put_slice(&input[8..after_born_host]);
    output.put_slice(&input[reconsume_times..layout.body.end]);
    output.put_i16(topic.len() as i16);
    output.put_slice(topic.as_bytes());
    output.put_i16(property_len);
    output.put_slice(properties.as_bytes());
    Ok(size)
}
