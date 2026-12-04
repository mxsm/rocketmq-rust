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

use bytes::{BufMut, BytesMut};
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::StoreMeta;

use super::FrameError;

const MAX_HEADER_LEN: usize = 112;

/// CommitLog header template. Consecutive batch records reuse the route, hosts and topic.
pub struct FrameHeader<'a> {
    bytes: [u8; MAX_HEADER_LEN],
    len: usize,
    version: MessageVersion,
    topic: &'a [u8],
}

impl<'a> FrameHeader<'a> {
    /// Builds the fixed fields and normalizes the host-family flags to the actual addresses.
    ///
    /// # Errors
    ///
    /// Returns an error if the topic cannot be represented by the selected version.
    #[inline]
    pub fn new(version: MessageVersion, topic: &'a [u8], meta: &StoreMeta) -> Result<Self, FrameError> {
        if topic.len()
            > match version {
                MessageVersion::V1 => usize::from(u8::MAX),
                MessageVersion::V2 => i16::MAX as usize,
            }
        {
            return Err(FrameError::InvalidLength("topic"));
        }
        let flags = meta.sys_flag.with_hosts(meta.born_host, meta.store_host);
        let mut bytes = [0; MAX_HEADER_LEN];
        bytes[4..8].copy_from_slice(&version.get_magic_code().to_be_bytes());
        bytes[12..16].copy_from_slice(&meta.queue_id.to_be_bytes());
        bytes[20..28].copy_from_slice(&meta.queue_offset.to_be_bytes());
        bytes[28..36].copy_from_slice(&meta.commit_log_offset.to_be_bytes());
        bytes[36..40].copy_from_slice(&flags.bits().to_be_bytes());
        bytes[40..48].copy_from_slice(&meta.born_timestamp.to_be_bytes());
        let mut tail = &mut bytes[48..];
        meta.born_host.encode_into(&mut tail);
        tail.put_i64(meta.store_timestamp);
        meta.store_host.encode_into(&mut tail);
        tail.put_i32(meta.reconsume_times);
        tail.put_i64(meta.prepared_transaction_offset);
        let len = MAX_HEADER_LEN - tail.len() + 4;
        Ok(Self {
            bytes,
            len,
            version,
            topic,
        })
    }

    /// Computes the exact total including the topic and both length prefixes.
    ///
    /// # Errors
    ///
    /// Returns an error when the properties or the total exceed their signed wire limits.
    #[inline]
    pub fn total_size(&self, body_len: usize, properties_len: usize) -> Result<i32, FrameError> {
        i16::try_from(properties_len).map_err(|_| FrameError::InvalidLength("properties"))?;
        let fixed = self.len + self.version.get_topic_length_size() + self.topic.len() + 2 + properties_len;
        fixed
            .checked_add(body_len)
            .and_then(|n| i32::try_from(n).ok())
            .ok_or(FrameError::InvalidSize)
    }

    /// Writes the fixed prefix, body, topic and property length. The caller appends exactly
    /// the advertised property bytes, including any Store CRC reservation.
    ///
    /// # Errors
    ///
    /// Returns an error without changing the destination if the total or properties length is too large.
    #[inline]
    pub fn write(
        &mut self,
        output: &mut BytesMut,
        body: &[u8],
        body_crc: u32,
        flag: i32,
        properties_len: usize,
    ) -> Result<(), FrameError> {
        let size = self.total_size(body.len(), properties_len)?;
        self.bytes[0..4].copy_from_slice(&size.to_be_bytes());
        self.bytes[8..12].copy_from_slice(&body_crc.to_be_bytes());
        self.bytes[16..20].copy_from_slice(&flag.to_be_bytes());
        self.bytes[self.len - 4..self.len].copy_from_slice(&(body.len() as i32).to_be_bytes());
        output.reserve(size as usize);
        output.put_slice(&self.bytes[..self.len]);
        output.put_slice(body);
        match self.version {
            MessageVersion::V1 => output.put_u8(self.topic.len() as u8),
            MessageVersion::V2 => output.put_i16(self.topic.len() as i16),
        }
        output.put_slice(self.topic);
        output.put_i16(properties_len as i16);
        Ok(())
    }
}
