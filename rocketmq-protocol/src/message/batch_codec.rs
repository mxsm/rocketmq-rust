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

//! Decoding of the compact producer records stored inside an inner batch.

use byteorder::{BigEndian, ByteOrder};
use cheetah_string::CheetahText;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::{StoredBatchMember, StoredMessage};

use super::frame::{received_properties, FrameError};

pub(crate) const BATCH_MEMBER_HEADER: usize = 5 * std::mem::size_of::<i32>();

pub(crate) struct BatchMember<'a> {
    pub(crate) size: usize,
    pub(crate) flag: i32,
    pub(crate) body_end: usize,
    pub(crate) properties: &'a [u8],
}

impl<'a> BatchMember<'a> {
    /// Bounds each child separately so a length cannot consume bytes of the next child.
    pub(crate) fn parse(input: &'a [u8]) -> Option<Self> {
        let header = input.first_chunk::<BATCH_MEMBER_HEADER>()?;
        let size = usize::try_from(BigEndian::read_i32(header)).ok()?;
        let record = input.get(..size)?;
        let body_len = usize::try_from(BigEndian::read_i32(&header[16..])).ok()?;
        let body_end = BATCH_MEMBER_HEADER.checked_add(body_len)?;
        let (len, properties) = record.get(body_end..)?.split_first_chunk::<2>()?;
        if usize::try_from(i16::from_be_bytes(*len)).ok()? != properties.len() {
            return None;
        }
        Some(Self {
            size,
            flag: BigEndian::read_i32(&header[12..]),
            body_end,
            properties,
        })
    }
}

/// Expands the wire members of an already-read, uncompressed inner batch.
/// The caller decides whether to unwrap it according to the consumption protocol.
///
/// # Errors
///
/// Returns an error for a missing, empty, still-compressed or malformed batch,
/// including invalid property UTF-8. The result never contains just a prefix.
pub fn unpack_inner_batch(parent: &StoredMessage) -> Result<Vec<StoredMessage>, FrameError> {
    let flags = parent.meta.sys_flag.bits();
    if flags & MessageSysFlag::INNER_BATCH_FLAG == 0 || flags & MessageSysFlag::COMPRESSED_FLAG != 0 {
        return Err(FrameError::InvalidInnerBatch);
    }
    let body = parent
        .body
        .as_ref()
        .filter(|body| !body.is_empty())
        .ok_or(FrameError::InvalidInnerBatch)?;
    parent.unpack_inner_batch(decode_batch_members(body))
}

/// Borrows a compact producer batch and yields its members with their original body and property bytes.
///
/// # Errors
///
/// A malformed record or invalid property UTF-8 yields an error. Collect the results before submitting
/// any member of an atomic batch. Empty input contains zero members.
pub fn decode_batch_members(body: &bytes::Bytes) -> impl Iterator<Item = Result<StoredBatchMember, FrameError>> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        if at == body.len() {
            return None;
        }
        let Some(member) = BatchMember::parse(&body[at..]) else {
            at = body.len();
            return Some(Err(FrameError::InvalidInnerBatch));
        };
        let start = at;
        at += member.size;
        let data = body.slice(start + BATCH_MEMBER_HEADER..start + member.body_end);
        let encoded = body.slice(at - member.properties.len()..at);
        Some(
            CheetahText::try_from_bytes(encoded)
                .map_err(|_| FrameError::InvalidUtf8("inner batch properties"))
                .and_then(|text| {
                    Ok(StoredBatchMember {
                        flag: member.flag,
                        properties: received_properties(text, !data.is_empty())?,
                        body: data,
                    })
                }),
        )
    })
}
