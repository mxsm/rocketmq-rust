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

use bytes::Bytes;
use bytes::BytesMut;

use super::extension_fields::ExtensionFields;
use super::RemotingCommand;
use super::SerializeType;
use crate::protocol::command_custom_header::CommandCustomHeader;
use crate::protocol::command_custom_header::HeaderMap;
use crate::rocketmq_serializable::RocketMQSerializable;

mod json;
mod rocketmq;

impl RemotingCommand {
    /// Returns the extension fields that can follow a directly encoded `header`.
    ///
    /// `Some(None)` means there are none. `Some(Some(fields))` is a plain field map whose keys all
    /// lie outside the header's schema: such a key never collides with a typed field, so writing
    /// the typed fields and then these produces the same field set that materializing would.
    /// `None` means the command must take the materializing encoder (the header is already
    /// materialized, the fields came from the wire, or a key belongs to the header).
    pub(super) fn direct_header_extra_fields(&self, header: &dyn CommandCustomHeader) -> Option<Option<&HeaderMap>> {
        if self.custom_header_to_net {
            return None;
        }
        match &self.ext_fields {
            ExtensionFields::Absent => Some(None),
            ExtensionFields::Materialized(fields)
                if fields.keys().all(|key| header.resolve_wire_key(key.as_str()).is_none()) =>
            {
                Some((!fields.is_empty()).then_some(fields))
            }
            _ => None,
        }
    }

    /// Moves a command whose code does not fit the ROCKETMQ header to the JSON header.
    ///
    /// The binary header has 16 bits for the code, in Java as well, while POP and Lite Topic
    /// requests start at 200050: the peer would read another code and reject the request. Every
    /// receiver takes the encoding from the frame itself, so this frame alone can be JSON.
    #[inline]
    fn select_header_for_code(&mut self) {
        if self.serialize_type == SerializeType::ROCKETMQ && i16::try_from(self.code).is_err() {
            self.serialize_type = SerializeType::JSON;
        }
    }

    #[inline]
    pub(super) fn try_header_encode(&mut self) -> rocketmq_error::Result<Bytes> {
        self.select_header_for_code();
        match self.serialize_type {
            SerializeType::ROCKETMQ => {
                let mut encoded = BytesMut::new();
                RocketMQSerializable::try_rocketmq_protocol_encode(self, &mut encoded)
                    .map_err(crate::protocol::header_codec::into_error)?;
                Ok(encoded.freeze())
            }
            SerializeType::JSON => {
                self.try_make_custom_header_to_net()
                    .map_err(crate::protocol::header_codec::into_error)?;
                #[cfg(feature = "simd")]
                {
                    simd_json::to_vec(self)
                        .map(Bytes::from)
                        .map_err(|source| crate::error::serialization_source("encode", "remoting-command", source))
                }
                #[cfg(not(feature = "simd"))]
                {
                    serde_json::to_vec(self)
                        .map(Bytes::from)
                        .map_err(|source| crate::error::serialization_source("encode", "remoting-command", source))
                }
            }
        }
    }

    /// Encodes the frame header and rolls the destination back on failure.
    ///
    /// # Errors
    ///
    /// Returns an error if custom-header validation fails, if JSON or ROCKETMQ
    /// encoding fails, or if frame length arithmetic overflows. The encoded header
    /// must fit in 24 bits and the payload length must fit in a signed 32-bit integer.
    #[inline]
    pub fn try_fast_header_encode(&mut self, dst: &mut BytesMut) -> rocketmq_error::Result<()> {
        let body_length = self.body.as_ref().map_or(0, Bytes::len);
        self.try_fast_header_encode_with_body_length(dst, body_length)
    }

    #[inline]
    pub(crate) fn try_fast_header_encode_with_body_length(
        &mut self,
        dst: &mut BytesMut,
        body_length: usize,
    ) -> rocketmq_error::Result<()> {
        let checkpoint = dst.len();
        let result = match self.body.as_ref() {
            Some(body) if body.len() != body_length => Err(crate::error::serialization_encode_failed(
                "remoting-command",
                "explicit body length does not match the in-memory body",
            )),
            _ => self.try_fast_header_encode_inner(dst, body_length),
        };
        if result.is_err() {
            dst.truncate(checkpoint);
        }
        result
    }

    #[inline]
    fn try_fast_header_encode_inner(&mut self, dst: &mut BytesMut, body_length: usize) -> rocketmq_error::Result<()> {
        self.select_header_for_code();
        match self.serialize_type {
            SerializeType::JSON => self.fast_encode_json(dst, body_length),
            SerializeType::ROCKETMQ => self.fast_encode_rocketmq(dst, body_length),
        }
    }
}
