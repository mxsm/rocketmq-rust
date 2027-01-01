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

//! Fixed-offset readers for the V1 and V2 CommitLog message formats.

mod checksum;
mod encode;
mod header;

pub use checksum::append_checksum_frame;
pub use encode::encode_frame;
pub use header::FrameHeader;

use std::ops::Range;
use std::str;

use byteorder::{BigEndian, ByteOrder};
use bytes::Bytes;
use cheetah_string::{CheetahString, CheetahText};
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::{HostAddr, Properties, PropertyError, StoreMeta, StoredMessage, SysFlag};
use rocketmq_model::utils::crc32_utils::crc32;

/// Sections of one complete frame, relative to its total-size field.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrameLayout {
    pub version: MessageVersion,
    pub body: Range<usize>,
    pub topic: Range<usize>,
    pub properties: Range<usize>,
}

/// Controls how the wire body is materialized. By default its original bytes are retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReadPolicy {
    pub read_body: bool,
    pub decompress_body: bool,
    /// Checks the CRC of a nonempty wire body before decompression when
    /// `read_body` is enabled. Skipped and empty bodies bypass this check.
    pub check_crc: bool,
}

impl Default for ReadPolicy {
    fn default() -> Self {
        Self {
            read_body: true,
            decompress_body: false,
            check_crc: false,
        }
    }
}

/// Failure while reading a CommitLog frame or its logical batch members.
#[derive(Debug, thiserror::Error)]
pub enum FrameError {
    #[error("invalid or truncated message frame size")]
    InvalidSize,
    #[error("unknown message magic code {0:#x}")]
    InvalidMagic(i32),
    #[error("invalid message host port {0}")]
    InvalidPort(i32),
    #[error("invalid {0} length in message frame")]
    InvalidLength(&'static str),
    #[error("invalid UTF-8 in message {0}")]
    InvalidUtf8(&'static str),
    #[error("stored message body CRC mismatch")]
    CrcMismatch,
    #[error("cannot decompress the stored message body")]
    Compression(#[source] rocketmq_error::Error),
    #[error(transparent)]
    Properties(#[from] PropertyError),
    #[error("invalid or unavailable inner batch body")]
    InvalidInnerBatch,
    #[error("could not reserve the decoded message batch")]
    Capacity(#[from] std::collections::TryReserveError),
}

// Even an empty V1 message with two IPv4 hosts occupies 91 bytes. Checking this
// during the size-chain walk also bounds the allocation made before full parsing.
fn record_size(bytes: &[u8]) -> Result<usize, FrameError> {
    let size = i32::from_be_bytes(*bytes.first_chunk().ok_or(FrameError::InvalidSize)?);
    if size < 91 || size as usize > bytes.len() {
        return Err(FrameError::InvalidSize);
    }
    Ok(size as usize)
}

struct RawFrame<'a> {
    source: &'a Bytes,
    frame: &'a [u8],
    start: usize,
    layout: FrameLayout,
    meta: StoreMeta,
}

fn read_port(bytes: &[u8; 4]) -> Result<u16, FrameError> {
    let port = i32::from_be_bytes(*bytes);
    u16::try_from(port).map_err(|_| FrameError::InvalidPort(port))
}

fn read_host(bytes: &[u8], v6: bool) -> Result<(HostAddr, &[u8]), FrameError> {
    if v6 {
        let (ip, rest) = bytes.split_first_chunk::<16>().ok_or(FrameError::InvalidSize)?;
        let (port, rest) = rest.split_first_chunk::<4>().ok_or(FrameError::InvalidSize)?;
        Ok((HostAddr::V6(*ip, read_port(port)?), rest))
    } else {
        let (ip, rest) = bytes.split_first_chunk::<4>().ok_or(FrameError::InvalidSize)?;
        let (port, rest) = rest.split_first_chunk::<4>().ok_or(FrameError::InvalidSize)?;
        Ok((HostAddr::V4(*ip, read_port(port)?), rest))
    }
}

/// Bounds of one frame, validated without reading the metadata the caller does not use.
struct FrameBounds {
    size: usize,
    version: MessageVersion,
    flags: i32,
    born_host: HostAddr,
    store_timestamp: i64,
    store_host: HostAddr,
    fixed: Range<usize>,
    body: Range<usize>,
    topic: Range<usize>,
    properties: Range<usize>,
}

impl FrameBounds {
    fn parse(input: &[u8]) -> Result<Self, FrameError> {
        let size = record_size(input)?;
        let frame = &input[..size];
        let (header, mut rest) = frame.split_first_chunk::<48>().ok_or(FrameError::InvalidSize)?;
        let magic = BigEndian::read_i32(&header[4..]);
        let version = MessageVersion::value_of_magic_code(magic).map_err(|_| FrameError::InvalidMagic(magic))?;
        let flags = BigEndian::read_i32(&header[36..]);
        let (born_host, after_born) = read_host(rest, flags & MessageSysFlag::BORNHOST_V6_FLAG != 0)?;
        rest = after_born;
        let (timestamp, after_timestamp) = rest.split_first_chunk::<8>().ok_or(FrameError::InvalidSize)?;
        let store_timestamp = i64::from_be_bytes(*timestamp);
        rest = after_timestamp;
        let (store_host, after_store) = read_host(rest, flags & MessageSysFlag::STOREHOSTADDRESS_V6_FLAG != 0)?;
        rest = after_store;
        let (fixed, tail) = rest.split_first_chunk::<16>().ok_or(FrameError::InvalidSize)?;
        let body_start = size - tail.len();
        let body_len =
            usize::try_from(BigEndian::read_i32(&fixed[12..])).map_err(|_| FrameError::InvalidLength("body"))?;
        let after_body = tail.get(body_len..).ok_or(FrameError::InvalidLength("body"))?;
        let (topic_len, after_length) = match version {
            MessageVersion::V1 => {
                let (len, rest) = after_body.split_first().ok_or(FrameError::InvalidLength("topic"))?;
                (usize::from(*len), rest)
            }
            MessageVersion::V2 => {
                let (len, rest) = after_body
                    .split_first_chunk()
                    .ok_or(FrameError::InvalidLength("topic"))?;
                (
                    usize::try_from(i16::from_be_bytes(*len)).map_err(|_| FrameError::InvalidLength("topic"))?,
                    rest,
                )
            }
        };
        let (len, properties) = after_length
            .get(topic_len..)
            .and_then(<[u8]>::split_first_chunk::<2>)
            .ok_or(FrameError::InvalidLength("properties"))?;
        if usize::try_from(i16::from_be_bytes(*len)).ok() != Some(properties.len()) {
            return Err(FrameError::InvalidLength("properties"));
        }
        let topic_start = size - after_length.len();
        let fixed_start = body_start - 16;
        Ok(Self {
            size,
            version,
            flags,
            born_host,
            store_timestamp,
            store_host,
            fixed: fixed_start..body_start,
            body: body_start..body_start + body_len,
            topic: topic_start..topic_start + topic_len,
            properties: size - properties.len()..size,
        })
    }

    fn layout(&self) -> FrameLayout {
        FrameLayout {
            version: self.version,
            body: self.body.clone(),
            topic: self.topic.clone(),
            properties: self.properties.clone(),
        }
    }
}

/// The index fields of one CommitLog record, without its complete metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FrameIndex {
    pub store_size: i32,
    pub commit_log_offset: i64,
    pub store_timestamp: i64,
    pub properties: Range<usize>,
}

impl FrameLayout {
    fn parse(input: &[u8]) -> Result<(Self, StoreMeta), FrameError> {
        let bounds = FrameBounds::parse(input)?;
        let header = &input[..48];
        let fixed = &input[bounds.fixed.clone()];
        Ok((
            bounds.layout(),
            StoreMeta {
                store_size: bounds.size as i32,
                body_crc: BigEndian::read_u32(&header[8..]),
                queue_id: BigEndian::read_i32(&header[12..]),
                flag: BigEndian::read_i32(&header[16..]),
                queue_offset: BigEndian::read_i64(&header[20..]),
                commit_log_offset: BigEndian::read_i64(&header[28..]),
                sys_flag: SysFlag::from_bits(bounds.flags),
                born_timestamp: BigEndian::read_i64(&header[40..]),
                born_host: bounds.born_host,
                store_timestamp: bounds.store_timestamp,
                store_host: bounds.store_host,
                reconsume_times: BigEndian::read_i32(fixed),
                prepared_transaction_offset: BigEndian::read_i64(&fixed[4..]),
            },
        ))
    }
}

/// Borrows the property text of the first complete CommitLog record in a mapped range.
///
/// # Errors
///
/// Returns an error for invalid framing, host ports or property UTF-8.
pub fn frame_properties(input: &[u8]) -> Result<&str, FrameError> {
    let (layout, _) = FrameLayout::parse(input)?;
    str::from_utf8(&input[layout.properties]).map_err(|_| FrameError::InvalidUtf8("properties"))
}

/// Reads the sections and metadata of exactly one CommitLog record without copying or retaining it.
///
/// The body CRC and the encoding of the topic and properties are left to the caller.
///
/// # Errors
///
/// Returns an error for invalid framing, host ports or trailing bytes.
pub fn parse_frame(input: &[u8]) -> Result<(FrameLayout, StoreMeta), FrameError> {
    let (layout, meta) = FrameLayout::parse(input)?;
    if input.len() != meta.store_size as usize {
        return Err(FrameError::InvalidSize);
    }
    Ok((layout, meta))
}

/// Reads only the index fields of exactly one CommitLog record.
///
/// Accepts the same records as [`parse_frame`] and checks for trailing bytes.
///
/// # Errors
///
/// Returns an error for invalid framing, host ports or trailing bytes.
pub fn parse_index_frame(input: &[u8]) -> Result<FrameIndex, FrameError> {
    let bounds = FrameBounds::parse(input)?;
    if input.len() != bounds.size {
        return Err(FrameError::InvalidSize);
    }
    Ok(FrameIndex {
        store_size: bounds.size as i32,
        commit_log_offset: BigEndian::read_i64(&input[28..36]),
        store_timestamp: bounds.store_timestamp,
        properties: bounds.properties,
    })
}

/// Reads the store timestamp of an index-selected record without decoding its body or properties.
///
/// # Errors
///
/// Returns an error for invalid framing, a non-UTF-8 topic or trailing bytes in the selection.
pub fn frame_store_timestamp(input: &[u8]) -> Result<i64, FrameError> {
    let (layout, meta) = parse_frame(input)?;
    str::from_utf8(&input[layout.topic]).map_err(|_| FrameError::InvalidUtf8("topic"))?;
    Ok(meta.store_timestamp)
}

impl<'a> RawFrame<'a> {
    fn at(source: &'a Bytes, start: usize) -> Result<Self, FrameError> {
        let input = source.get(start..).ok_or(FrameError::InvalidSize)?;
        let (layout, meta) = FrameLayout::parse(input)?;
        Ok(Self {
            source,
            frame: &input[..meta.store_size as usize],
            start,
            layout,
            meta,
        })
    }

    fn properties_bytes(&self) -> Bytes {
        self.slice(&self.layout.properties)
    }

    fn slice(&self, range: &Range<usize>) -> Bytes {
        self.source.slice(self.start + range.start..self.start + range.end)
    }

    fn topic<'b>(&self, previous: Option<&'b CheetahString>) -> Result<Topic<'a, 'b>, FrameError> {
        let bytes = &self.frame[self.layout.topic.clone()];
        match previous {
            Some(previous) if previous.as_bytes() == bytes => Ok(Topic::Shared(previous)),
            _ => Ok(Topic::Borrowed(
                str::from_utf8(bytes).map_err(|_| FrameError::InvalidUtf8("topic"))?,
            )),
        }
    }

    fn read_body(&self, policy: ReadPolicy) -> Result<(Option<Bytes>, SysFlag), FrameError> {
        let flags = self.meta.sys_flag;
        if !policy.read_body {
            return Ok((None, flags));
        }
        let body = &self.frame[self.layout.body.clone()];
        if body.is_empty() {
            return Ok((Some(Bytes::new()), flags));
        }
        if policy.check_crc && crc32(body) != self.meta.body_crc {
            return Err(FrameError::CrcMismatch);
        }
        if policy.decompress_body {
            if let Some(codec) = flags.compression().map_err(FrameError::Compression)? {
                let plain = codec.try_decompression(body).map_err(FrameError::Compression)?;
                return Ok((
                    Some(plain),
                    SysFlag::from_bits(MessageSysFlag::clear_compressed_flag(flags.bits())),
                ));
            }
        }
        Ok((Some(self.slice(&self.layout.body)), flags))
    }
}

// A few property bytes must not keep the whole response alive on their own.
pub(super) fn received_properties(text: CheetahText, retains_wire_body: bool) -> Result<Properties, PropertyError> {
    if retains_wire_body {
        Properties::from_frame(text)
    } else {
        Properties::from_text(text.to_cheetah_string())
    }
}

enum Topic<'a, 'b> {
    Borrowed(&'a str),
    Shared(&'b CheetahString),
}

impl Topic<'_, '_> {
    fn owned(self) -> CheetahString {
        match self {
            Self::Borrowed(text) => CheetahString::from_slice(text),
            Self::Shared(shared) => shared.clone(),
        }
    }
}

/// A validated view of exactly one CommitLog record. Text and body share the input storage.
pub struct FrameView<'a> {
    raw: RawFrame<'a>,
    topic: Topic<'a, 'a>,
    properties: CheetahText,
}

impl rocketmq_model::message::MessageView for FrameView<'_> {
    fn topic(&self) -> &str {
        self.topic()
    }
    fn flag(&self) -> rocketmq_model::message::MessageFlag {
        rocketmq_model::message::MessageFlag::from_bits(self.meta().flag)
    }
    fn body(&self) -> &[u8] {
        self.body()
    }
    fn property(&self, key: &str) -> Option<&str> {
        Properties::get_from_text(self.properties(), key)
    }
}

impl<'a> FrameView<'a> {
    /// Validates the envelope, both host layouts, V1/V2 lengths and UTF-8.
    ///
    /// # Errors
    ///
    /// Returns a frame error for malformed input or trailing bytes.
    pub fn parse(input: &'a Bytes) -> Result<Self, FrameError> {
        let raw = RawFrame::at(input, 0)?;
        if raw.frame.len() != input.len() {
            return Err(FrameError::InvalidSize);
        }
        Self::from_raw(raw, None)
    }

    fn from_raw(raw: RawFrame<'a>, previous: Option<&'a CheetahString>) -> Result<Self, FrameError> {
        let topic = raw.topic(previous)?;
        let properties =
            CheetahText::try_from_bytes(raw.properties_bytes()).map_err(|_| FrameError::InvalidUtf8("properties"))?;
        Ok(Self { raw, topic, properties })
    }

    pub fn layout(&self) -> &FrameLayout {
        &self.raw.layout
    }

    pub fn meta(&self) -> &StoreMeta {
        &self.raw.meta
    }

    pub fn topic(&self) -> &str {
        match self.topic {
            Topic::Borrowed(s) => s,
            Topic::Shared(s) => s.as_str(),
        }
    }

    pub fn body(&self) -> &[u8] {
        &self.raw.frame[self.raw.layout.body.clone()]
    }

    pub fn properties(&self) -> &str {
        self.properties.as_str()
    }

    /// Shares properties with a retained, nonempty wire body. Skipped, empty and decompressed
    /// bodies leave the message's property text independent of the response buffer.
    ///
    /// # Errors
    ///
    /// Returns an error if a requested CRC check or decompression fails.
    pub fn materialize(self, policy: ReadPolicy) -> Result<StoredMessage, FrameError> {
        Self::finish(self.raw, self.topic, policy, |retains_wire_body| {
            received_properties(self.properties, retains_wire_body)
        })
    }

    fn finish(
        raw: RawFrame<'a>,
        topic: Topic<'a, 'a>,
        policy: ReadPolicy,
        properties: impl FnOnce(bool) -> Result<Properties, PropertyError>,
    ) -> Result<StoredMessage, FrameError> {
        let (body, sys_flag) = raw.read_body(policy)?;
        let retains_wire_body = policy.read_body && !raw.layout.body.is_empty() && sys_flag == raw.meta.sys_flag;
        Ok(StoredMessage {
            topic: topic.owned(),
            body,
            properties: properties(retains_wire_body)?,
            meta: StoreMeta { sys_flag, ..raw.meta },
        })
    }
}

/// Decodes every frame, retaining the wire bodies.
///
/// # Errors
///
/// Returns a frame error if any record or trailing bytes are malformed.
pub fn decode_batch(input: &Bytes) -> Result<Vec<StoredMessage>, FrameError> {
    decode_batch_with_policy(input, ReadPolicy::default())
}

/// Checks the complete size chain before reserving the result and decoding the frames.
/// Adjacent equal topics share one value. An error discards the entire batch.
///
/// # Errors
///
/// Returns `FrameError::InvalidSize` if the initial record-size scan fails,
/// or `FrameError::Capacity` if reserving space for the result fails.
/// After these checks, returns the first frame decoding or body-policy
/// error encountered in input order.
pub fn decode_batch_with_policy(input: &Bytes, policy: ReadPolicy) -> Result<Vec<StoredMessage>, FrameError> {
    walk_batch(input, InvalidRecord::Fail, |view| view.materialize(policy).map(Some)).map(|batch| batch.messages)
}

/// Selects messages from their metadata and indexed properties before checking or decoding their bodies.
/// The selector returns a body policy for each retained record. All records, including rejected
/// records, must have complete framing and valid text.
///
/// # Errors
///
/// Returns an error and discards the whole result if any frame is malformed or a selected body fails its read policy.
pub fn decode_batch_filtered(
    input: &Bytes,
    select: impl FnMut(&StoreMeta, &Properties) -> Option<ReadPolicy>,
) -> Result<Vec<StoredMessage>, FrameError> {
    walk_batch(input, InvalidRecord::Fail, select_then_read(select)).map(|batch| batch.messages)
}

/// A complete record that could not be decoded. Its size lets the decoder locate later records.
/// [`decode_batch_skipping_invalid`] continues decoding after this record.
/// [`decode_batch_until_invalid`] stops here and counts the remaining records in
/// [`DecodedBatch::unread`].
#[derive(Debug)]
pub struct SkippedRecord {
    /// Position of the record in the input, from zero.
    pub index: usize,
    /// Queue offset from the record header.
    pub queue_offset: Option<i64>,
    /// Topic and store metadata, when the record's layout and topic were valid and only a later
    /// step failed, such as its properties or decompressing its body.
    pub header: Option<RecordHeader>,
    pub error: FrameError,
}

/// The parts of an undecodable record that still identify it, for example to acknowledge it or
/// to have the Broker move it by its CommitLog offset.
#[derive(Clone, Debug)]
pub struct RecordHeader {
    pub topic: CheetahString,
    pub meta: StoreMeta,
}

impl RecordHeader {
    fn read(input: &Bytes, start: usize) -> Option<Self> {
        let raw = RawFrame::at(input, start).ok()?;
        let topic = raw.topic(None).ok()?.owned();
        Some(Self { topic, meta: raw.meta })
    }
}

/// Messages decoded from a batch, together with the complete records that could not be decoded.
#[derive(Debug, Default)]
pub struct DecodedBatch {
    pub messages: Vec<StoredMessage>,
    pub skipped: Vec<SkippedRecord>,
    /// Complete records after the first invalid one that [`decode_batch_until_invalid`] did not read.
    pub unread: usize,
}

/// Decodes complete records using the supplied [`ReadPolicy`]. If a record fails
/// to decode under that policy, records the failure in [`DecodedBatch::skipped`]
/// and continues with the next complete record. A body that fails decompression
/// may still be readable as stored bytes when decompression is disabled.
///
/// # Errors
///
/// Returns an error and discards the batch when the size chain is broken, because the records after
/// the break cannot be located.
pub fn decode_batch_skipping_invalid(input: &Bytes, policy: ReadPolicy) -> Result<DecodedBatch, FrameError> {
    walk_batch(input, InvalidRecord::Skip, |view| view.materialize(policy).map(Some))
}

/// The counterpart of [`decode_batch_filtered`] that reports and skips undecodable complete records,
/// as [`decode_batch_skipping_invalid`] does.
///
/// # Errors
///
/// Returns an error and discards the batch when the size chain is broken.
pub fn decode_batch_filtered_skipping_invalid(
    input: &Bytes,
    select: impl FnMut(&StoreMeta, &Properties) -> Option<ReadPolicy>,
) -> Result<DecodedBatch, FrameError> {
    walk_batch(input, InvalidRecord::Skip, select_then_read(select))
}

/// Decodes records in order and stops at the first complete record that cannot be decoded. That
/// record is reported in [`DecodedBatch::skipped`] and the records after it are counted in
/// [`DecodedBatch::unread`]. Use this when results are matched to the response by position, as POP
/// receipts are: the messages returned keep their positions.
///
/// # Errors
///
/// Returns an error and discards the batch when the size chain is broken.
pub fn decode_batch_until_invalid(input: &Bytes, policy: ReadPolicy) -> Result<DecodedBatch, FrameError> {
    walk_batch(input, InvalidRecord::Stop, |view| view.materialize(policy).map(Some))
}

fn select_then_read(
    mut select: impl FnMut(&StoreMeta, &Properties) -> Option<ReadPolicy>,
) -> impl FnMut(FrameView<'_>) -> Result<Option<StoredMessage>, FrameError> {
    move |view: FrameView<'_>| {
        let mut properties = Properties::from_frame(view.properties)?;
        if let Some(policy) = select(&view.raw.meta, &properties) {
            FrameView::finish(view.raw, view.topic, policy, |retains_wire_body| {
                if !retains_wire_body {
                    properties.detach();
                }
                Ok(properties)
            })
            .map(Some)
        } else {
            Ok(None)
        }
    }
}

/// What a batch decode does with a complete record whose contents are invalid.
#[derive(Clone, Copy, PartialEq, Eq)]
enum InvalidRecord {
    Fail,
    Skip,
    Stop,
}

fn walk_batch(
    input: &Bytes,
    invalid: InvalidRecord,
    mut materialize: impl FnMut(FrameView<'_>) -> Result<Option<StoredMessage>, FrameError>,
) -> Result<DecodedBatch, FrameError> {
    let mut remaining = input.as_ref();
    let mut count = 0;
    while !remaining.is_empty() {
        remaining = &remaining[record_size(remaining)?..];
        count += 1;
    }
    let mut batch = DecodedBatch::default();
    batch.messages.try_reserve_exact(count)?;
    let mut start = 0;
    for index in 0..count {
        let decoded = RawFrame::at(input, start).and_then(|raw| {
            let size = raw.frame.len();
            let view = FrameView::from_raw(raw, batch.messages.last().map(|m| &m.topic))?;
            Ok((size, materialize(view)?))
        });
        match decoded {
            Ok((size, message)) => {
                if let Some(message) = message {
                    batch.messages.push(message);
                }
                start += size;
            }
            Err(error) if invalid != InvalidRecord::Fail => {
                // The size walk above located a complete record of at least the minimum size here.
                let record = &input[start..];
                batch.skipped.push(SkippedRecord {
                    index,
                    queue_offset: record.get(20..28).map(BigEndian::read_i64),
                    header: RecordHeader::read(input, start),
                    error,
                });
                if invalid == InvalidRecord::Stop {
                    batch.unread = count - index - 1;
                    break;
                }
                start += record_size(record)?;
            }
            Err(error) => return Err(error),
        }
    }
    Ok(batch)
}
