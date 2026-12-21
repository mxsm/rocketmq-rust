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

//! Length-prefixed UTF-8 JSON objects for local sessions. The length excludes the four-byte header.

use std::borrow::Cow;
use std::collections::HashSet;
use std::{fmt, io};

use serde::de::{DeserializeOwned, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::limits::MAX_FRAME_BYTES;

const HEADER_BYTES: usize = 4;

/// Errors deliberately omit input, field names and underlying Serde diagnostics.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FrameError {
    InvalidLength,
    LengthMismatch,
    InvalidJson,
    InvalidMessage,
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InvalidLength => "payload length outside the permitted range",
            Self::LengthMismatch => "incomplete frame or trailing bytes",
            Self::InvalidJson => "expected a UTF-8 JSON object with unique field names and string tags",
            Self::InvalidMessage => "invalid protocol message",
        })
    }
}

impl std::error::Error for FrameError {}

/// Check the big-endian payload length before allocating or reading the body.
///
/// # Errors
/// Returns [`FrameError::InvalidLength`] for an empty or oversized payload.
pub fn payload_len(header: [u8; 4]) -> Result<usize, FrameError> {
    checked_len(usize::try_from(u32::from_be_bytes(header)).map_err(|_| FrameError::InvalidLength)?)
}

fn checked_len(len: usize) -> Result<usize, FrameError> {
    if (1..=MAX_FRAME_BYTES).contains(&len) {
        Ok(len)
    } else {
        Err(FrameError::InvalidLength)
    }
}

/// Encode one JSON object with a four-byte big-endian length prefix.
///
/// # Errors
/// Rejects serialization failures, oversized payloads, non-object roots and duplicate fields.
pub fn encode<T: Serialize>(message: &T) -> Result<Vec<u8>, FrameError> {
    let mut frame = FrameBuffer(vec![0; HEADER_BYTES]);
    serde_json::to_writer(&mut frame, message).map_err(|error| match error.io_error_kind() {
        Some(io::ErrorKind::FileTooLarge) => FrameError::InvalidLength,
        _ => FrameError::InvalidMessage,
    })?;
    let mut bytes = frame.0;
    let payload = validate_object(&bytes[HEADER_BYTES..])?;
    let len = u32::try_from(payload.len()).map_err(|_| FrameError::InvalidLength)?;
    bytes[..HEADER_BYTES].copy_from_slice(&len.to_be_bytes());
    Ok(bytes)
}

// Bound the in-memory serializer as it writes, including expansion from JSON escaping.
struct FrameBuffer(Vec<u8>);

impl io::Write for FrameBuffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        const LIMIT: usize = HEADER_BYTES + MAX_FRAME_BYTES;
        if bytes.len() > LIMIT - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        let needed = self.0.len() + bytes.len();
        if needed > self.0.capacity() {
            let target = needed.max(self.0.capacity() * 2).min(LIMIT);
            self.0.reserve_exact(target - self.0.len());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Decode exactly one frame into its wire type.
///
/// # Errors
/// Rejects truncated or oversized frames, trailing bytes and all [`decode_payload`] errors.
pub fn decode<T: DeserializeOwned>(frame: &[u8]) -> Result<T, FrameError> {
    let (header, payload) = frame
        .split_first_chunk::<HEADER_BYTES>()
        .ok_or(FrameError::LengthMismatch)?;
    if payload_len(*header)? != payload.len() {
        return Err(FrameError::LengthMismatch);
    }
    decode_payload(payload)
}

/// Decode a bare tool input or an already-delimited body from the original JSON bytes.
/// Field names, types and domain constraints are enforced by the destination type.
///
/// # Errors
/// Rejects invalid lengths, malformed UTF-8 or JSON, non-object roots, duplicate
/// keys at any depth, excessive nesting and messages that fail typed deserialization.
pub fn decode_payload<T: DeserializeOwned>(payload: &[u8]) -> Result<T, FrameError> {
    serde_json::from_str(validate_object(payload)?).map_err(|_| FrameError::InvalidMessage)
}

fn validate_object(payload: &[u8]) -> Result<&str, FrameError> {
    checked_len(payload.len())?;
    let text = std::str::from_utf8(payload).map_err(|_| FrameError::InvalidJson)?;
    // Derived structs can also accept positional arrays. Require an object at the wire boundary.
    let mut parser = serde_json::Deserializer::from_str(text);
    parser
        .deserialize_map(UniqueJson::Message)
        .and_then(|_| parser.end())
        .map_err(|_| FrameError::InvalidJson)?;
    Ok(text)
}

// Walk all objects before Serde can ignore a field or collapse a map. Keep only
// keys in open objects, borrowing unescaped names. Serde JSON's recursion limit
// stays enabled. The typed pass reads numbers directly from the original input.
#[derive(Deserialize, Eq, Hash, PartialEq)]
#[serde(transparent)]
struct Key<'a>(#[serde(borrow)] Cow<'a, str>);

#[derive(Clone, Copy)]
enum UniqueJson {
    Message,
    Schema,
    Tag,
}

impl<'de> DeserializeSeed<'de> for UniqueJson {
    type Value = Self;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self, D::Error> {
        match self {
            Self::Tag => Key::deserialize(deserializer).map(|_| self),
            Self::Message | Self::Schema => deserializer.deserialize_any(self),
        }
    }
}

impl<'de> Visitor<'de> for UniqueJson {
    type Value = Self;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("JSON with unique object keys")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self, A::Error> {
        let mut keys = HashSet::new();
        while let Some(key) = map.next_key::<Key<'de>>()? {
            // Serde can accept a variant index or an externally tagged object
            // instead of a string, depending on whether the tag was buffered.
            // Schema properties may have these names without being wire tags.
            let field = match (self, key.0.as_ref()) {
                (Self::Message, "name" | "command" | "status" | "code" | "reason" | "view" | "permission" | "tool") => {
                    Self::Tag
                }
                (_, "params_schema") => Self::Schema,
                _ => self,
            };
            if !keys.insert(key) {
                return Err(serde::de::Error::custom("duplicate field"));
            }
            map.next_value_seed(field)?;
        }
        Ok(self)
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self, A::Error> {
        while seq.next_element_seed(self)?.is_some() {}
        Ok(self)
    }

    fn visit_unit<E>(self) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_bool<E>(self, _: bool) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_i64<E>(self, _: i64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_u64<E>(self, _: u64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_f64<E>(self, _: f64) -> Result<Self, E> {
        Ok(self)
    }

    fn visit_str<E>(self, _: &str) -> Result<Self, E> {
        Ok(self)
    }
}

#[cfg(test)]
mod tests;
