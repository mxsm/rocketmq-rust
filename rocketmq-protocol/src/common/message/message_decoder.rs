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

use std::borrow::Cow;
use std::collections::HashMap;
use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::net::Ipv6Addr;
use std::net::SocketAddr;
use std::str;

use byteorder::BigEndian;
use byteorder::ByteOrder;
use bytes::Buf;
use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use cheetah_string::CheetahString;

use crate::common::compression::compressor_factory::CompressorFactory;
use rocketmq_model::codec::string_to_bytes;
use rocketmq_model::common::message::message_client_ext::MessageClientExt;
use rocketmq_model::common::message::message_ext::MessageExt;
use rocketmq_model::common::message::message_id::MessageId;
use rocketmq_model::common::message::message_property::MessageProperties;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::Properties;
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_model::utils::message_utils::build_message_id_cheetah;

pub const CHARSET_UTF8: &str = "UTF-8";
pub const MESSAGE_MAGIC_CODE_POSITION: usize = 4;
pub const MESSAGE_FLAG_POSITION: usize = 16;
pub const MESSAGE_PHYSIC_OFFSET_POSITION: usize = 28;
pub const MESSAGE_STORE_TIMESTAMP_POSITION: usize = 56;
pub const MESSAGE_MAGIC_CODE: i32 = -626843481;
pub const MESSAGE_MAGIC_CODE_V2: i32 = -626843477;
pub const BLANK_MAGIC_CODE: i32 = -875286124;
pub const NAME_VALUE_SEPARATOR: char = '\u{0001}';
pub const PROPERTY_SEPARATOR: char = '\u{0002}';
pub const PHY_POS_POSITION: usize = 4 + 4 + 4 + 4 + 4 + 8;
pub const QUEUE_OFFSET_POSITION: usize = 4 + 4 + 4 + 4 + 4;
pub const SYSFLAG_POSITION: usize = 4 + 4 + 4 + 4 + 4 + 8 + 8;
pub const BORN_TIMESTAMP_POSITION: usize = 4 + 4 + 4 + 4 + 4 + 8 + 8 + 4 + 8;

pub fn string_to_message_properties(properties: Option<&CheetahString>) -> HashMap<CheetahString, CheetahString> {
    string_to_message_properties_with_additional(properties, 0)
}

/// Decodes message properties into a map with room for `additional` more entries.
///
/// See [`str_to_message_properties_with_additional`].
pub fn string_to_message_properties_with_additional(
    properties: Option<&CheetahString>,
    additional: usize,
) -> HashMap<CheetahString, CheetahString> {
    str_to_message_properties_with_additional(properties.map(CheetahString::as_str), additional)
}

pub fn str_to_message_properties(properties: Option<&str>) -> HashMap<CheetahString, CheetahString> {
    str_to_message_properties_with_additional(properties, 0)
}

/// Decodes message properties into a map with room for `additional` more entries.
///
/// The map is sized for every encoded pair before decoding, so it is not grown and rehashed while
/// the pairs are inserted. A caller that inserts a known number of properties afterwards passes
/// that number as `additional`.
pub fn str_to_message_properties_with_additional(
    properties: Option<&str>,
    additional: usize,
) -> HashMap<CheetahString, CheetahString> {
    let text = properties.unwrap_or_default();
    let bytes = text.as_bytes();
    let pairs = memchr::memchr_iter(NAME_VALUE_SEPARATOR as u8, bytes).count();
    Properties::decode_map_entries(
        text,
        pairs.saturating_add(additional),
        memchr::memchr_iter(PROPERTY_SEPARATOR as u8, bytes),
        |pair| memchr::memchr(NAME_VALUE_SEPARATOR as u8, pair),
    )
}

/// Encodes message properties with RocketMQ's name/value and property
/// separators.
#[inline]
pub fn message_properties_to_string(properties: &HashMap<CheetahString, CheetahString>) -> CheetahString {
    Properties::encode_map(properties)
}

/// Converts UTF-8 message protocol bytes into a [`CheetahString`], preserving
/// `String::from_utf8_lossy` compatibility for invalid input.
pub fn cheetah_from_utf8_lossy(bytes: &[u8]) -> CheetahString {
    match String::from_utf8_lossy(bytes) {
        Cow::Borrowed(value) => CheetahString::from_slice(value),
        Cow::Owned(value) => CheetahString::from_string(value),
    }
}

pub fn decode_client(
    byte_buffer: &mut Bytes,
    read_body: bool,
    de_compress_body: bool,
    is_set_properties_string: bool,
    check_crc: bool,
) -> Option<MessageClientExt> {
    decode(
        byte_buffer,
        read_body,
        de_compress_body,
        true,
        is_set_properties_string,
        check_crc,
    )
    .map(|msg_ext| MessageClientExt {
        message_ext_inner: msg_ext,
    })
}

/// Decodes one stored message frame from the front of `byte_buffer` and advances past it.
///
/// - `read_body` keeps the body, as a slice of `byte_buffer` unless it is decompressed.
/// - `de_compress_body` decompresses a body whose system flag marks it compressed and clears
///   the compressed bit on success, preserving the compression type.
/// - `is_client` lets the properties share the frame with a retained wire body instead of copying
///   them. Use it only where the message owns the reply frame, as client Pull and POP decoding do.
///   The frame then stays alive as long as the message or any clone of its properties; call
///   `MessageProperties::detach_from_frame` on a clone that is cached independently. Taking or
///   replacing the body detaches the properties automatically.
/// - `is_set_properties_string` also stores the raw property text under `propertiesString`.
/// - `check_crc` rejects a read body whose CRC32 differs from the stored one.
///
/// Returns `None` if the frame is malformed, the CRC check fails or decompression fails.
pub fn decode(
    byte_buffer: &mut Bytes,
    read_body: bool,
    de_compress_body: bool,
    is_client: bool,
    is_set_properties_string: bool,
    check_crc: bool,
) -> Option<MessageExt> {
    decode_with_previous_topic(
        byte_buffer,
        read_body,
        de_compress_body,
        is_client,
        is_set_properties_string,
        check_crc,
        None,
    )
}

fn decode_with_previous_topic(
    byte_buffer: &mut Bytes,
    read_body: bool,
    de_compress_body: bool,
    is_client: bool,
    is_set_properties_string: bool,
    check_crc: bool,
    previous_topic: Option<&CheetahString>,
) -> Option<MessageExt> {
    use crate::protocol::body::message_codec::PropertiesString;

    let properties_string = if is_set_properties_string {
        PropertiesString::Keep
    } else {
        PropertiesString::Skip
    };
    let (frame, encoded_properties) =
        crate::protocol::body::message_codec::decode_message_frame_with_encoded_properties(
            byte_buffer,
            properties_string,
            previous_topic,
        )
        .ok()?;

    let has_body = read_body && !frame.body.is_empty();
    if has_body && check_crc && crc32(&frame.body) != frame.body_crc {
        return None;
    }

    let decompress = has_body && de_compress_body && frame.sys_flag & MessageSysFlag::COMPRESSED_FLAG != 0;
    let retain_frame = is_client && has_body && !decompress;
    let mut message = Message::default();
    message.set_flag(frame.flag);
    message.set_topic(frame.topic);
    let sys_flag = if decompress {
        let codec = MessageSysFlag::try_get_compression_type(frame.sys_flag).ok()?;
        message.set_body(Some(codec.try_decompression(&frame.body).ok()?));
        MessageSysFlag::clear_compressed_flag(frame.sys_flag)
    } else {
        if has_body {
            message.set_body(Some(frame.body));
        }
        frame.sys_flag
    };

    // Parsed on first whole-map access: a consumer that reads its tags and sets a few properties
    // never builds the map.
    let mut properties = if retain_frame {
        MessageProperties::from_frame_bytes(encoded_properties)
    } else {
        MessageProperties::from_encoded(encoded_properties)
    };
    if is_set_properties_string && !frame.properties_string.is_empty() {
        properties.set_decoded_raw_text(frame.properties_string);
    }
    *message.properties_mut() = properties;
    Some(MessageExt {
        message,
        broker_name: CheetahString::default(),
        queue_id: frame.queue_id,
        store_size: frame.store_size,
        queue_offset: frame.queue_offset,
        sys_flag,
        born_timestamp: frame.born_timestamp,
        born_host: frame.born_host,
        store_timestamp: frame.store_timestamp,
        store_host: frame.store_host,
        msg_id: build_message_id_cheetah(frame.store_host, frame.commit_log_offset),
        commit_log_offset: frame.commit_log_offset,
        body_crc: frame.body_crc,
        reconsume_times: frame.reconsume_times,
        prepared_transaction_offset: frame.prepared_transaction_offset,
    })
}

/// Counts complete length-prefixed records, ignoring an incomplete suffix.
/// Use [`validated_inner_batch_count`] before accepting producer data.
pub fn count_inner_msg_num(bytes: Option<Bytes>) -> u32 {
    let mut remaining = bytes.as_deref().unwrap_or_default();
    let mut count = 0u32;
    while let Some(header) = remaining.first_chunk::<4>() {
        let size = i32::from_be_bytes(*header);
        if size < 4 || size as usize > remaining.len() {
            break;
        }
        remaining = &remaining[size as usize..];
        count = count.saturating_add(1);
    }
    count
}

const BATCH_MEMBER_HEADER: usize = 5 * std::mem::size_of::<i32>();

struct BatchMember<'a> {
    size: usize,
    flag: i32,
    body_end: usize,
    properties: &'a str,
}

impl<'a> BatchMember<'a> {
    fn parse(input: &'a [u8]) -> Option<Self> {
        let header = input.get(..BATCH_MEMBER_HEADER)?;
        let size = usize::try_from(BigEndian::read_i32(header)).ok()?;
        let record = input.get(..size)?;
        let flag = BigEndian::read_i32(&header[12..16]);
        let body_len = usize::try_from(BigEndian::read_i32(&header[16..])).ok()?;
        let body_end = BATCH_MEMBER_HEADER.checked_add(body_len)?;
        let (length, text) = record.get(body_end..)?.split_first_chunk::<2>()?;
        let property_len = usize::try_from(i16::from_be_bytes(*length)).ok()?;
        if text.len() != property_len {
            return None;
        }
        Some(Self {
            size,
            flag,
            body_end,
            properties: str::from_utf8(text).ok()?,
        })
    }
}

/// Counts a complete, uncompressed producer batch for the signed Store batch-size field.
/// Returns `None` for an empty batch, inconsistent frame lengths, invalid property UTF-8,
/// or a count above 32,767. Borrows the child frames without decoding their messages.
pub fn validated_inner_batch_count(mut body: &[u8]) -> Option<i16> {
    let mut count = 0i16;
    while !body.is_empty() {
        let member = BatchMember::parse(body)?;
        body = &body[member.size..];
        count = count.checked_add(1)?;
    }
    (count > 0).then_some(count)
}

/// Encodes producer batch members in their original order.
pub fn encode_messages(messages: &[Message]) -> rocketmq_error::Result<Bytes> {
    let mut bytes = BytesMut::new();
    for message in messages {
        encode_message_into(message, &mut bytes)?;
    }
    Ok(bytes.freeze())
}

pub fn encode_message(message: &Message) -> rocketmq_error::Result<Bytes> {
    encode_messages(std::slice::from_ref(message))
}

fn frame_properties(message: &Message) -> rocketmq_error::Result<(&Properties, i16)> {
    let props = message
        .properties()
        .as_wire()
        .map_err(|e| crate::error::invalid_argument(e.to_string()))?;
    let len = i16::try_from(props.encoded_len())
        .map_err(|_| crate::error::invalid_argument("message properties exceed the signed frame length"))?;
    Ok((props, len))
}

/// Appends one producer message to an aggregate buffer using the Java batch format.
///
/// # Errors
///
/// Returns an error before modifying the buffer if the message properties are invalid,
/// their length exceeds 32,767 bytes, or the record size does not fit the wire header.
pub fn encode_message_into(message: &Message, bytes: &mut BytesMut) -> rocketmq_error::Result<()> {
    let (properties, property_len) = frame_properties(message)?;
    let body = message.get_body().map_or(&[][..], Bytes::as_ref);
    // Five i32 header fields followed by the body and an i16-prefixed property block.
    let store_size = i32::try_from(22u64 + body.len() as u64 + property_len as u64)
        .map_err(|_| crate::error::invalid_argument("producer batch record exceeds the signed frame length"))?;
    bytes.reserve(store_size as usize);
    bytes.put_i32(store_size);
    bytes.put_i32(0);
    bytes.put_u32(0);
    bytes.put_i32(message.flag());
    bytes.put_i32(body.len() as i32);
    bytes.put_slice(body);
    bytes.put_i16(property_len);
    properties.encode_into(bytes);
    Ok(())
}

pub fn decodes_batch(byte_buffer: &mut Bytes, read_body: bool, decompress_body: bool) -> Vec<MessageExt> {
    decode_batch(byte_buffer, read_body, decompress_body, false, std::convert::identity)
}

/// Decodes client Pull or POP messages. Only a body kept as a slice of the reply
/// permits its properties to share the frame. Broker reads stay detached; see
/// [`decodes_batch_with_metadata_filter`] for tag-filtered Pull replies.
pub fn decode_client_batch(byte_buffer: &mut Bytes, read_body: bool, decompress_body: bool) -> Vec<MessageExt> {
    decode_batch(byte_buffer, read_body, decompress_body, true, std::convert::identity)
}

fn decode_batch<M: MessageTrait>(
    byte_buffer: &mut Bytes,
    read_body: bool,
    decompress_body: bool,
    is_client: bool,
    wrap: impl Fn(MessageExt) -> M,
) -> Vec<M> {
    let mut messages = Vec::new();
    while byte_buffer.has_remaining() {
        let previous_topic = if is_client {
            messages.last().map(MessageTrait::topic)
        } else {
            None
        };
        if let Some(msg_ext) = decode_with_previous_topic(
            byte_buffer,
            read_body,
            decompress_body,
            is_client,
            false,
            false,
            previous_topic,
        ) {
            messages.push(wrap(msg_ext));
        } else {
            break;
        }
    }
    messages
}

fn split_next_message_frame(byte_buffer: &mut Bytes) -> Option<Bytes> {
    let remaining = byte_buffer.remaining();
    if remaining < 4 {
        return None;
    }

    let mut header = byte_buffer.clone();
    let store_size = header.get_i32();
    if store_size <= 0 || store_size as usize > remaining {
        return None;
    }

    Some(byte_buffer.split_to(store_size as usize))
}

/// Moves the body out of a client-decoded message for the metadata filter without detaching its
/// properties from the frame.
///
/// `Message::take_body` copies frame-backed properties because a message without its wire body
/// must not keep the frame alive. Here the body is either put back unchanged through
/// [`restore_body_keeping_properties`] or the whole message is dropped, so the frame never
/// outlives both.
fn take_body_keeping_properties(msg_ext: &mut MessageExt) -> Option<Bytes> {
    let properties = std::mem::take(msg_ext.message.properties_mut());
    let body = msg_ext.message.take_body();
    *msg_ext.message.properties_mut() = properties;
    body
}

/// Returns the wire body taken by [`take_body_keeping_properties`], keeping frame-backed properties.
fn restore_body_keeping_properties(msg_ext: &mut MessageExt, body: Bytes) {
    let properties = std::mem::take(msg_ext.message.properties_mut());
    msg_ext.message.set_body(Some(body));
    *msg_ext.message.properties_mut() = properties;
}

/// Decodes client Pull messages and keeps those accepted by `should_decode_body`.
///
/// The filter sees each message's metadata and properties without its body. Accepted messages get
/// their body back and, when `decompress_body` is set, decompressed. As with
/// [`decode_client_batch`], an accepted message whose body stays a slice of the reply shares the
/// reply frame with its properties, and adjacent messages with the same topic share one topic
/// value. A filter that keeps a clone of the properties it inspects must call
/// `MessageProperties::detach_from_frame` on that clone.
pub fn decodes_batch_with_metadata_filter<F>(
    byte_buffer: &mut Bytes,
    read_body: bool,
    decompress_body: bool,
    mut should_decode_body: F,
) -> Vec<MessageExt>
where
    F: FnMut(&MessageExt) -> bool,
{
    let mut messages = Vec::new();
    while byte_buffer.has_remaining() {
        let Some(frame) = split_next_message_frame(byte_buffer) else {
            break;
        };
        // Decode each frame once. The filter still sees the message without its body; only an
        // accepted message gets its body back and, when asked, decompressed.
        let mut frame = frame;
        let previous_topic = messages.last().map(MessageTrait::topic);
        let Some(mut msg_ext) =
            decode_with_previous_topic(&mut frame, read_body, false, true, false, false, previous_topic)
        else {
            break;
        };
        let body = take_body_keeping_properties(&mut msg_ext);
        if !should_decode_body(&msg_ext) {
            continue;
        }
        if let Some(body) = body {
            restore_body_keeping_properties(&mut msg_ext, body);
            if decompress_body && !decompress_message_body(&mut msg_ext) {
                break;
            }
        }
        messages.push(msg_ext);
    }
    messages
}

/// Decompresses a decoded message's body in place when its system flag marks it compressed,
/// exactly as [`decode`] does when asked to. Returns `false` when the body cannot be decompressed.
fn decompress_message_body(msg_ext: &mut MessageExt) -> bool {
    let sys_flag = msg_ext.sys_flag();
    if (sys_flag & MessageSysFlag::COMPRESSED_FLAG) != MessageSysFlag::COMPRESSED_FLAG {
        return true;
    }
    let Some(body) = msg_ext.message.get_body().filter(|body| !body.is_empty()) else {
        return true;
    };
    let Ok(compression_type) = MessageSysFlag::try_get_compression_type(sys_flag) else {
        return false;
    };
    match compression_type.try_decompression(body) {
        Ok(decompressed) => {
            msg_ext.message.set_body(Some(decompressed));
            msg_ext.set_sys_flag(MessageSysFlag::clear_compressed_flag(sys_flag));
            true
        }
        Err(_) => false,
    }
}

pub fn decodes_batch_client(byte_buffer: &mut Bytes, read_body: bool, decompress_body: bool) -> Vec<MessageClientExt> {
    decode_batch(byte_buffer, read_body, decompress_body, true, MessageClientExt::new)
}

pub fn decode_messages_from(mut message_ext: MessageExt, vec_: &mut Vec<MessageExt>) {
    let Some(body) = message_ext.message.body_mut().raw_mut().as_mut() else {
        return;
    };
    let messages = decode_messages(body);
    for (index, message) in messages.into_iter().enumerate() {
        let mut message_ext_inner = MessageExt {
            message,
            ..MessageExt::default()
        };
        message_ext_inner.set_topic(message_ext.topic().to_owned());
        // Java computes the child offset using signed long addition.
        message_ext_inner.queue_offset = message_ext.queue_offset.wrapping_add(index as i64);
        message_ext_inner.queue_id = message_ext.queue_id;
        message_ext_inner.store_host = message_ext.store_host;
        message_ext_inner.born_host = message_ext.born_host;
        message_ext_inner.store_timestamp = message_ext.store_timestamp;
        message_ext_inner.born_timestamp = message_ext.born_timestamp;
        message_ext_inner.sys_flag = message_ext.sys_flag;
        message_ext_inner.commit_log_offset = message_ext.commit_log_offset;
        message_ext_inner.set_wait_store_msg_ok(message_ext.is_wait_store_msg_ok());
        vec_.push(message_ext_inner);
    }
}

pub fn decode_messages(buffer: &mut Bytes) -> Vec<Message> {
    let mut messages = Vec::new();
    while buffer.has_remaining() {
        let Some(message) = try_decode_message(buffer) else {
            break;
        };
        messages.push(message);
    }
    messages
}

pub fn decode_message(buffer: &mut Bytes) -> Message {
    try_decode_message(buffer).unwrap_or_default()
}

fn try_decode_message(buffer: &mut Bytes) -> Option<Message> {
    let member = BatchMember::parse(buffer)?;
    let mut message = Message::default();
    message.set_body(Some(buffer.slice(BATCH_MEMBER_HEADER..member.body_end)));
    message.set_properties(str_to_message_properties(Some(member.properties)));
    message.set_flag(member.flag);
    buffer.advance(member.size);
    Some(message)
}

const MSG_ID_IPV4_LEN: usize = 32;
const MSG_ID_IPV6_LEN: usize = 56;

pub fn validate_message_id(msg_id: &str) -> Result<(), String> {
    let msg_id = msg_id.trim();

    if msg_id.is_empty() {
        return Err("Message ID cannot be empty".to_string());
    }

    let port_start = match msg_id.len() {
        MSG_ID_IPV4_LEN => 8,
        MSG_ID_IPV6_LEN => 32,
        len => {
            return Err(format!(
                "Invalid message ID length: {len}. Expected {MSG_ID_IPV4_LEN} characters (IPv4) or {MSG_ID_IPV6_LEN} \
                 characters (IPv6)"
            ));
        }
    };

    if !msg_id.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("Message ID must be a valid hexadecimal string".to_string());
    }

    // The wire port is four bytes, but only its low two bytes fit in a socket address.
    if !msg_id[port_start..].starts_with("0000") {
        return Err("Message ID port must be in the range 0..=65535".to_string());
    }

    Ok(())
}

pub fn decode_message_id(msg_id: &str) -> Result<MessageId, String> {
    let msg_id = msg_id.trim();
    validate_message_id(msg_id)?;
    let bytes = string_to_bytes(msg_id).ok_or_else(|| "Failed to decode message ID: invalid hex string".to_string())?;
    let mut buffer = Bytes::from(bytes);
    let address = if msg_id.len() == MSG_ID_IPV4_LEN {
        let mut ip = [0u8; 4];
        buffer.copy_to_slice(&mut ip);
        let port = buffer.get_i32();
        SocketAddr::new(IpAddr::V4(Ipv4Addr::from(ip)), port as u16)
    } else {
        let mut ip = [0u8; 16];
        buffer.copy_to_slice(&mut ip);
        let port = buffer.get_i32();
        SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), port as u16)
    };
    Ok(MessageId {
        address,
        offset: buffer.get_i64(),
    })
}

pub fn encode(message_ext: &MessageExt, need_compress: bool) -> rocketmq_error::Result<Bytes> {
    let body = message_ext
        .get_body()
        .ok_or_else(|| crate::error::invalid_argument("message body is required"))?;
    let topic = message_ext.topic().as_bytes();
    let topic_len = topic.len();
    let (properties, property_len) = frame_properties(&message_ext.message)?;
    let properties_length = property_len as usize;
    let sys_flag = message_ext.sys_flag;
    let born_host_length = if (sys_flag & MessageSysFlag::BORNHOST_V6_FLAG) == 0 {
        8
    } else {
        20
    };
    let store_host_address_length = if (sys_flag & MessageSysFlag::STOREHOSTADDRESS_V6_FLAG) == 0 {
        8
    } else {
        20
    };
    let new_body = if need_compress && (sys_flag & MessageSysFlag::COMPRESSED_FLAG) == MessageSysFlag::COMPRESSED_FLAG {
        let compressor = CompressorFactory::get_compressor(MessageSysFlag::try_get_compression_type(sys_flag)?);
        let compressed_body = compressor.compress(body, 5)?;
        Some(compressed_body)
    } else {
        None
    };
    let body_len = new_body.as_ref().map_or(body.len(), |b| b.len());
    let store_size = if message_ext.store_size > 0 {
        message_ext.store_size as usize
    } else {
        4 // 1 TOTALSIZE
             + 4 // 2 MAGICCODE
             + 4 // 3 BODYCRC
             + 4 // 4 QUEUEID
             + 4 // 5 FLAG
             + 8 // 6 QUEUEOFFSET
             + 8 // 7 PHYSICALOFFSET
             + 4 // 8 SYSFLAG
             + 8 // 9 BORNTIMESTAMP
             + born_host_length // 10 BORNHOST
             + 8 // 11 STORETIMESTAMP
             + store_host_address_length // 12 STOREHOSTADDRESS
             + 4 // 13 RECONSUMETIMES
             + 8 // 14 Prepared Transaction Offset
             + 4 + body_len // 14 BODY
             + 1 + topic_len // 15 TOPIC
             + 2 + properties_length // 16 propertiesLength
    };
    let mut byte_buffer = BytesMut::with_capacity(store_size);

    // 1 TOTALSIZE
    byte_buffer.put_i32(store_size as i32);

    // 2 MAGICCODE
    byte_buffer.put_i32(MESSAGE_MAGIC_CODE);

    // 3 BODYCRC
    byte_buffer.put_u32(message_ext.body_crc);

    // 4 QUEUEID
    byte_buffer.put_i32(message_ext.queue_id);

    // 5 FLAG
    byte_buffer.put_i32(message_ext.message.flag());

    // 6 QUEUEOFFSET
    byte_buffer.put_i64(message_ext.queue_offset);

    // 7 PHYSICALOFFSET
    byte_buffer.put_i64(message_ext.commit_log_offset);

    // 8 SYSFLAG
    byte_buffer.put_i32(message_ext.sys_flag);

    // 9 BORNTIMESTAMP
    byte_buffer.put_i64(message_ext.born_timestamp);

    // 10 BORNHOST

    let born_host = message_ext.born_host;
    match born_host {
        SocketAddr::V4(value) => byte_buffer.extend(value.ip().octets()),
        SocketAddr::V6(value) => byte_buffer.extend(value.ip().octets()),
    };

    byte_buffer.put_i32(born_host.port() as i32);

    // 11 STORETIMESTAMP
    byte_buffer.put_i64(message_ext.store_timestamp);

    // 12 STOREHOST

    let store_host = message_ext.store_host;
    match store_host {
        SocketAddr::V4(value) => byte_buffer.extend(value.ip().octets()),
        SocketAddr::V6(value) => byte_buffer.extend(value.ip().octets()),
    };

    byte_buffer.put_i32(store_host.port() as i32);

    // 13 RECONSUMETIMES
    byte_buffer.put_i32(message_ext.reconsume_times);

    // 14 Prepared Transaction Offset
    byte_buffer.put_i64(message_ext.prepared_transaction_offset);

    // 15 BODY
    byte_buffer.put_i32(body_len as i32);
    if let Some(new_body) = new_body {
        byte_buffer.put_slice(&new_body);
    } else {
        byte_buffer.put_slice(body);
    }

    // 16 TOPIC
    byte_buffer.put_u8(topic_len as u8);
    byte_buffer.put_slice(topic);

    // 17 properties
    byte_buffer.put_i16(property_len);
    properties.encode_into(&mut byte_buffer);

    Ok(byte_buffer.freeze())
}

pub fn encode_uniquely(message_ext: &MessageExt, need_compress: bool) -> rocketmq_error::Result<Bytes> {
    let body = message_ext
        .get_body()
        .ok_or_else(|| crate::error::invalid_argument("message body is required"))?;
    let topics = message_ext.topic().as_bytes();
    let topic_len = topics.len();
    let (properties, property_len) = frame_properties(&message_ext.message)?;
    let properties_length = property_len as usize;
    let sys_flag = message_ext.sys_flag;
    let born_host_length = if (sys_flag & MessageSysFlag::BORNHOST_V6_FLAG) == 0 {
        8
    } else {
        20
    };
    let new_body = if need_compress && (sys_flag & MessageSysFlag::COMPRESSED_FLAG) == MessageSysFlag::COMPRESSED_FLAG {
        let compressor = CompressorFactory::get_compressor(MessageSysFlag::try_get_compression_type(sys_flag)?);
        let compressed_body = compressor.compress(body, 5)?;
        Some(compressed_body)
    } else {
        None
    };
    let body_len = new_body.as_ref().map_or(body.len(), |b| b.len());
    let store_size = if message_ext.store_size > 0 {
        message_ext.store_size as usize
    } else {
        4 // 1 TOTALSIZE
             + 4 // 2 MAGICCODE
             + 4 // 3 BODYCRC
             + 4 // 4 QUEUEID
             + 4 // 5 FLAG
             + 8 // 6 QUEUEOFFSET
             + 8 // 7 PHYSICALOFFSET
             + 4 // 8 SYSFLAG
             + 8 // 9 BORNTIMESTAMP
             + born_host_length // 10 BORNHOST
             + 4 // 11 RECONSUMETIMES
             + 8 // 12 Prepared Transaction Offset
             + 4 + body_len // 13 BODY
             + 1 + topic_len // 14 TOPIC
             + 2 + properties_length // 15 propertiesLength
    };
    let capacity = if message_ext.store_size > 0 {
        store_size.saturating_sub(8)
    } else {
        store_size
    };
    let mut byte_buffer = BytesMut::with_capacity(capacity);

    // 1 TOTALSIZE
    byte_buffer.put_i32(store_size as i32);

    // 2 MAGICCODE
    byte_buffer.put_i32(MESSAGE_MAGIC_CODE);

    // 3 BODYCRC
    byte_buffer.put_u32(message_ext.body_crc);

    // 4 QUEUEID
    byte_buffer.put_i32(message_ext.queue_id);

    // 5 FLAG
    byte_buffer.put_i32(message_ext.message.flag());

    // 6 QUEUEOFFSET
    byte_buffer.put_i64(message_ext.queue_offset);

    // 7 PHYSICALOFFSET
    byte_buffer.put_i64(message_ext.commit_log_offset);

    // 8 SYSFLAG
    byte_buffer.put_i32(message_ext.sys_flag);

    // 9 BORNTIMESTAMP
    byte_buffer.put_i64(message_ext.born_timestamp);

    // 10 BORNHOST

    let born_host = message_ext.born_host;
    match born_host {
        SocketAddr::V4(value) => byte_buffer.extend(value.ip().octets()),
        SocketAddr::V6(value) => byte_buffer.extend(value.ip().octets()),
    };
    byte_buffer.put_i32(born_host.port() as i32);

    // 11 RECONSUMETIMES
    byte_buffer.put_i32(message_ext.reconsume_times);

    // 12 Prepared Transaction Offset
    byte_buffer.put_i64(message_ext.prepared_transaction_offset);

    // 13 BODY
    byte_buffer.put_i32(body_len as i32);
    if let Some(new_body) = new_body {
        byte_buffer.put_slice(&new_body);
    } else {
        byte_buffer.put_slice(body);
    }

    // 14 TOPIC
    byte_buffer.put_i16(topic_len as i16);
    byte_buffer.put_slice(topics);

    // 15 properties
    byte_buffer.put_i16(property_len);
    properties.encode_into(&mut byte_buffer);

    Ok(byte_buffer.freeze())
}

pub fn create_crc32(mut input: &mut [u8], crc32: u32) {
    input.put(MessageConst::PROPERTY_CRC32.as_bytes());
    input.put_u8(NAME_VALUE_SEPARATOR as u8);
    let mut crc32 = crc32;
    for _ in 0..10 {
        let mut b = b'0';
        if crc32 > 0 {
            b += (crc32 % 10) as u8;
            crc32 /= 10;
        }
        input.put_u8(b);
    }
    input.put_u8(PROPERTY_SEPARATOR as u8);
}

/// Reads the properties of the first CommitLog record. On success the input cursor points to
/// that record's topic, even if additional records follow.
pub fn decode_properties(bytes: &mut Bytes) -> Option<HashMap<CheetahString, CheetahString>> {
    let frame_size = usize::try_from(i32::from_be_bytes(*bytes.first_chunk()?)).ok()?;
    if frame_size < SYSFLAG_POSITION + 4 || frame_size > bytes.len() {
        return None;
    }

    // Read sysFlag and magicCode using fixed positions.
    let sys_flag = BigEndian::read_i32(&bytes[SYSFLAG_POSITION..SYSFLAG_POSITION + 4]);
    let magic_code = BigEndian::read_i32(&bytes[MESSAGE_MAGIC_CODE_POSITION..MESSAGE_MAGIC_CODE_POSITION + 4]);
    let version = match MessageVersion::value_of_magic_code(magic_code) {
        Ok(value) => value,
        Err(_) => return None,
    };

    // Determine address lengths.
    let bornhost_length = if (sys_flag & MessageSysFlag::BORNHOST_V6_FLAG) == 0 {
        8
    } else {
        20
    };
    let storehost_address_length = if (sys_flag & MessageSysFlag::STOREHOSTADDRESS_V6_FLAG) == 0 {
        8
    } else {
        20
    };

    // Calculate the bodySizePosition as in Java.
    let body_size_position = 4   // TOTALSIZE
        + 4   // MAGICCODE
        + 4   // BODYCRC
        + 4   // QUEUEID
        + 4   // FLAG
        + 8   // QUEUEOFFSET
        + 8   // PHYSICALOFFSET
        + 4   // SYSFLAG
        + 8   // BORNTIMESTAMP
        + bornhost_length // BORNHOST
        + 8   // STORETIMESTAMP
        + storehost_address_length // STOREHOSTADDRESS
        + 4   // RECONSUMETIMES
        + 8; // Prepared Transaction Offset

    if frame_size < body_size_position + 4 {
        return None;
    }

    // Read the body size stored as an int.
    let body_size = usize::try_from(BigEndian::read_i32(&bytes[body_size_position..body_size_position + 4])).ok()?;
    let topic_length_position = body_size_position + 4 + body_size;
    let topic_and_properties_size = frame_size.checked_sub(topic_length_position + version.get_topic_length_size())?;
    bytes.advance(topic_length_position);
    let topic_length = version.get_topic_length(bytes);

    // The cursor now points to the topic, followed by the properties length and payload.
    let (length, properties) = bytes
        .get(topic_length..topic_and_properties_size)?
        .split_first_chunk::<2>()?;
    let length = usize::try_from(i16::from_be_bytes(*length)).ok()?;
    if length == 0 {
        return None;
    }
    let text = str::from_utf8(properties.get(..length)?).ok()?;
    Some(str_to_message_properties(Some(text)))
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;
    use bytes::BytesMut;

    use super::*;

    fn message_ext_with_tag(queue_offset: i64, tag: &str, body_size: usize) -> MessageExt {
        let message = Message::builder()
            .topic("MetadataFilterTopic")
            .tags(tag)
            .body(vec![b'x'; body_size])
            .build()
            .expect("test message should build");

        let mut message_ext = MessageExt::default();
        message_ext.set_message_inner(message);
        message_ext.set_queue_id(1);
        message_ext.set_queue_offset(queue_offset);
        message_ext.set_commit_log_offset(queue_offset * 1024);
        message_ext
    }

    #[test]
    fn validated_inner_batch_count_requires_complete_child_records() {
        let child = Message::builder()
            .topic("orders")
            .tags("paid")
            .body_slice(b"order")
            .build_unchecked();
        let encoded = encode_message(&child).unwrap();
        let batch = encoded.repeat(3);
        assert_eq!(validated_inner_batch_count(&batch), Some(3));
        assert_eq!(validated_inner_batch_count(&batch[..encoded.len()]), Some(1));
        assert_eq!(validated_inner_batch_count(&[]), None);
        for trailing_bytes in 1..encoded.len() {
            assert_eq!(
                validated_inner_batch_count(&batch[..encoded.len() + trailing_bytes]),
                None
            );
        }
        let empty_child = encode_message(&Message::default()).unwrap();
        let limit = empty_child.repeat(i16::MAX as usize);
        assert_eq!(validated_inner_batch_count(&limit), Some(i16::MAX));
        let mut over_limit = limit;
        over_limit.extend_from_slice(&empty_child);
        assert_eq!(validated_inner_batch_count(&over_limit), None);
    }

    #[test]
    fn encode_messages_matches_concatenated_single_message_wire_bytes() {
        let messages = vec![
            Message::builder()
                .topic("BatchTopic")
                .tags("TagA")
                .body_slice(b"first")
                .build_unchecked(),
            Message::builder()
                .topic("BatchTopic")
                .keys(vec!["key-a".to_string(), "key-b".to_string()])
                .body_slice(b"second-message")
                .build_unchecked(),
        ];
        let mut expected = BytesMut::new();
        for message in &messages {
            expected.put_slice(&encode_message(message).unwrap());
        }

        assert_eq!(encode_messages(&messages).unwrap(), expected.freeze());
    }

    #[test]
    fn batch_member_rejects_oversized_properties_before_writing_to_the_output() {
        let mut message = Message::default();
        let key = CheetahString::from_static_str("k");
        // One name byte and two wire separators.
        message.put_property(
            key.clone(),
            CheetahString::from_string("v".repeat(i16::MAX as usize - 3)),
        );
        let mut out = BytesMut::new();
        encode_message_into(&message, &mut out).unwrap();
        let before = out.clone();
        message.put_property(key, CheetahString::from_string("v".repeat(i16::MAX as usize - 2)));
        assert!(encode_message_into(&message, &mut out).is_err());
        assert_eq!(out, before);
        assert!(encode_messages(&[Message::default(), message]).is_err());
    }

    #[test]
    fn unpacked_children_keep_their_flags_and_advance_the_parent_queue_offset() {
        let flags = [0x32, -1, 0];
        let children = flags.map(|flag| {
            let mut child = Message::default();
            child.set_flag(flag);
            child
        });
        for (base, offsets) in [(41, [41, 42, 43]), (i64::MAX - 1, [i64::MAX - 1, i64::MAX, i64::MIN])] {
            let mut parent = MessageExt::default();
            parent.set_topic(CheetahString::from_static_str("BatchTopic"));
            parent.set_flag(0x7f);
            parent.set_sys_flag(MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG);
            parent.set_queue_offset(base);
            parent.set_body(encode_messages(&children).unwrap());

            let mut frame = encode(&parent, false).unwrap();
            let mut unpacked = Vec::new();
            for message in decode_client_batch(&mut frame, true, true) {
                decode_messages_from(message, &mut unpacked);
            }
            assert_eq!(
                unpacked.iter().map(MessageExt::queue_offset).collect::<Vec<_>>(),
                offsets
            );
            assert_eq!(unpacked.iter().map(MessageTrait::get_flag).collect::<Vec<_>>(), flags);
        }
    }

    #[test]
    fn client_batch_reuses_adjacent_long_topics_and_rejects_invalid_topic_bytes() {
        let first = "%RETRY%payments-long-consumer-group-a";
        let second = "%RETRY%payments-long-consumer-group-b";
        let topics = [first, first, second, second];
        let mut payload = BytesMut::new();
        let mut source = message_ext_with_tag(0, "Tag", 8);
        for topic in topics {
            source.set_topic(CheetahString::from_slice(topic));
            payload.put_slice(&encode(&source, false).unwrap());
        }
        let mut invalid = encode(&source, false).unwrap().to_vec();
        let pos = invalid
            .windows(second.len())
            .position(|bytes| bytes == second.as_bytes())
            .unwrap();
        invalid[pos + second.len() - 1] = 0xff;
        payload.put_slice(&invalid);

        let messages = decode_client_batch(&mut payload.freeze(), true, false);
        assert_eq!(
            messages.iter().map(|msg| msg.topic().as_str()).collect::<Vec<_>>(),
            topics
        );
        assert_eq!(messages[0].topic().as_ptr(), messages[1].topic().as_ptr());
        assert_eq!(messages[2].topic().as_ptr(), messages[3].topic().as_ptr());
    }

    #[test]
    fn client_properties_share_only_a_retained_wire_body() {
        use std::sync::Arc;

        for (is_client, read_body, compressed, size, shares) in [
            (true, true, false, 32, true),
            (false, true, false, 32, false),
            (true, false, false, 32, false),
            (true, true, true, 32, false),
            (true, true, false, 0, false),
        ] {
            let mut source = message_ext_with_tag(0, "a-long-tag-for-the-frame-lifetime-test", size);
            if compressed {
                source.set_sys_flag(MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZSTD_TYPE);
            }
            let wire: Arc<[u8]> = Arc::from(encode(&source, compressed).unwrap().as_ref());
            let range = wire.as_ptr_range();
            let owner = Arc::downgrade(&wire);
            let mut input = Bytes::from_owner(wire);
            let mut message = decode(&mut input, read_body, true, is_client, false, false).unwrap();
            drop(input);
            let tag = message.message.properties().get_str("TAGS").unwrap();
            assert_eq!(tag, "a-long-tag-for-the-frame-lifetime-test");
            assert_eq!(range.contains(&tag.as_ptr()), shares);
            let mut cached = message.message.properties().clone();
            cached.detach_from_frame();
            assert_eq!(cached.get_str("TAGS"), Some(tag));
            drop(message.message.take_body());
            assert!(owner.upgrade().is_none());
            assert_eq!(
                message.message.properties().get_str("TAGS"),
                Some("a-long-tag-for-the-frame-lifetime-test")
            );
            drop(message);
            assert!(owner.upgrade().is_none());
            assert_eq!(cached.get_str("TAGS"), Some("a-long-tag-for-the-frame-lifetime-test"));
        }
    }

    #[test]
    fn decodes_batch_with_metadata_filter_skips_bodies_for_rejected_frames() {
        let rejected = message_ext_with_tag(0, "Skip", 1024);
        let accepted = message_ext_with_tag(1, "Keep", 32);
        let mut payload = BytesMut::new();
        payload.put_slice(&encode(&rejected, false).expect("rejected message should encode"));
        payload.put_slice(&encode(&accepted, false).expect("accepted message should encode"));
        let mut payload = payload.freeze();
        let mut inspected = Vec::new();

        let messages = decodes_batch_with_metadata_filter(&mut payload, true, false, |metadata| {
            inspected.push((metadata.queue_offset, metadata.get_body().is_some(), metadata.tags()));
            metadata.tags().as_deref() == Some("Keep")
        });

        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].queue_offset, 1);
        assert_eq!(
            messages[0].get_body().expect("accepted body should materialize").len(),
            32
        );
        assert_eq!(payload.len(), 0);
        assert_eq!(inspected.len(), 2);
        assert_eq!(inspected[0], (0, false, Some(CheetahString::from_static_str("Skip"))));
        assert_eq!(inspected[1], (1, false, Some(CheetahString::from_static_str("Keep"))));
    }

    #[test]
    fn metadata_filter_decompresses_only_accepted_frames_like_a_plain_decode() {
        let mut payload = BytesMut::new();
        let mut accepted_wire = BytesMut::new();
        for (queue_offset, tag) in [(0, "Skip"), (1, "Keep"), (2, "Skip"), (3, "Keep")] {
            let mut message = message_ext_with_tag(queue_offset, tag, 256);
            message.set_sys_flag(MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZSTD_TYPE);
            let encoded = encode(&message, true).expect("compressed message should encode");
            payload.put_slice(&encoded);
            if tag == "Keep" {
                accepted_wire.put_slice(&encoded);
            }
        }
        let mut payload = payload.freeze();
        let mut accepted_wire = accepted_wire.freeze();

        let filtered = decodes_batch_with_metadata_filter(&mut payload, true, true, |metadata| {
            assert_eq!(
                metadata.sys_flag(),
                MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZSTD_TYPE
            );
            metadata.tags().as_deref() == Some("Keep")
        });
        let expected = decodes_batch(&mut accepted_wire, true, true);

        assert_eq!(filtered.len(), 2);
        assert_eq!(payload.len(), 0);
        for (decoded, reference) in filtered.iter().zip(&expected) {
            assert_eq!(decoded.queue_offset(), reference.queue_offset());
            assert_eq!(decoded.get_body(), reference.get_body());
            assert_eq!(
                decoded.get_body().map(Bytes::len),
                Some(256),
                "the accepted body is decompressed"
            );
            assert_eq!(decoded.msg_id(), reference.msg_id());
            assert_eq!(decoded.get_properties(), reference.get_properties());
            assert_eq!(decoded.sys_flag(), reference.sys_flag());
            assert_eq!(decoded.sys_flag(), MessageSysFlag::COMPRESSION_ZSTD_TYPE);
        }
    }

    #[test]
    fn metadata_filter_shares_the_reply_frame_with_accepted_wire_bodies() {
        use std::sync::Arc;

        let topic = "%RETRY%payments-long-consumer-group-a";
        let mut payload = BytesMut::new();
        for (queue_offset, tag) in [(0, "Skip"), (1, "Keep"), (2, "Skip"), (3, "Keep")] {
            let mut message = message_ext_with_tag(queue_offset, tag, 32);
            message.set_topic(CheetahString::from_slice(topic));
            payload.put_slice(&encode(&message, false).expect("message should encode"));
        }
        let wire: Arc<[u8]> = Arc::from(payload.as_ref());
        let range = wire.as_ptr_range();
        let owner = Arc::downgrade(&wire);
        let mut input = Bytes::from_owner(wire);

        let messages = decodes_batch_with_metadata_filter(&mut input, true, false, |metadata| {
            assert!(metadata.get_body().is_none(), "the filter sees metadata only");
            metadata.tags().as_deref() == Some("Keep")
        });
        drop(input);

        assert_eq!(
            messages.iter().map(|message| message.queue_offset).collect::<Vec<_>>(),
            [1, 3]
        );
        for message in &messages {
            assert_eq!(message.get_body().map(Bytes::len), Some(32));
            assert_eq!(message.topic().as_str(), topic);
            let tag = message.message.properties().get_str("TAGS").expect("tag should decode");
            assert_eq!(tag, "Keep");
            assert!(
                range.contains(&tag.as_ptr()),
                "accepted properties share the reply frame"
            );
        }
        assert_eq!(messages[0].topic().as_ptr(), messages[1].topic().as_ptr());
        drop(messages);
        assert!(
            owner.upgrade().is_none(),
            "rejected and dropped messages release the reply frame"
        );
    }

    #[test]
    fn message_properties_to_string_preserves_separator_format() {
        let mut properties = HashMap::new();
        properties.insert(
            CheetahString::from_static_str("key"),
            CheetahString::from_static_str("value"),
        );

        let encoded = message_properties_to_string(&properties);

        assert_eq!(encoded, "key\u{0001}value\u{0002}");
    }

    #[test]
    fn message_properties_to_string_empty_properties_returns_empty_string() {
        let properties = HashMap::new();

        let encoded = message_properties_to_string(&properties);

        assert!(encoded.is_empty());
    }

    #[test]
    fn message_properties_to_string_round_trips_small_property_map() {
        let properties = [
            ("topic", "benchmark-topic"),
            ("keys", "key-a"),
            ("tags", "tag-a"),
            ("trace", "trace-001"),
        ]
        .into_iter()
        .map(|(key, value)| {
            (
                CheetahString::from_static_str(key),
                CheetahString::from_static_str(value),
            )
        })
        .collect::<HashMap<_, _>>();

        let encoded = message_properties_to_string(&properties);
        let decoded = string_to_message_properties(Some(&encoded));

        assert_eq!(decoded, properties);
    }

    #[test]
    fn string_and_str_property_decoders_share_behavior() {
        let encoded =
            CheetahString::from_static_str("valid\u{0001}value\u{0002}empty\u{0001}\u{0002}next\u{0001}two\u{0002}");

        let from_cheetah = string_to_message_properties(Some(&encoded));
        let from_str = str_to_message_properties(Some(encoded.as_str()));

        assert_eq!(from_cheetah, from_str);
        assert_eq!(from_cheetah.len(), 2);
    }

    #[test]
    fn str_to_message_properties_ignores_empty_and_malformed_segments() {
        let encoded = concat!(
            "valid\u{0001}value\u{0002}",
            "\u{0002}",
            "empty_value\u{0001}\u{0002}",
            "missing_separator\u{0002}",
            "second\u{0001}two\u{0002}"
        );

        let decoded = str_to_message_properties(Some(encoded));

        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded.get("valid").map(CheetahString::as_str), Some("value"));
        assert_eq!(decoded.get("second").map(CheetahString::as_str), Some("two"));
    }

    #[test]
    fn property_maps_are_sized_for_their_pairs_and_the_requested_additional_entries() {
        let encoded = "a\u{0001}1\u{0002}b\u{0001}2\u{0002}";
        let decoded = str_to_message_properties_with_additional(Some(encoded), 3);
        assert_eq!(decoded.len(), 2);
        assert!(decoded.capacity() >= 5, "capacity {}", decoded.capacity());
        assert_eq!(decoded, str_to_message_properties(Some(encoded)));

        let absent = string_to_message_properties_with_additional(None, 2);
        assert!(absent.is_empty());
        assert!(absent.capacity() >= 2);
    }

    #[test]
    fn decode_messages_rejects_invalid_utf8_properties() {
        let mut bytes = BytesMut::new();
        let store_size = 4 // TOTALSIZE
            + 4 // MAGICCODE
            + 4 // BODYCRC
            + 4 // FLAG
            + 4 // BODY LENGTH
            + 2 // PROPERTIES LENGTH
            + 1; // INVALID PROPERTY BYTE

        bytes.put_i32(store_size);
        bytes.put_i32(0);
        bytes.put_i32(0);
        bytes.put_i32(0);
        bytes.put_i32(0);
        bytes.put_i16(1);
        bytes.put_u8(0xff);

        let mut bytes = bytes.freeze();

        assert!(decode_messages(&mut bytes).is_empty());
    }

    #[test]
    fn cheetah_from_utf8_lossy_borrows_valid_utf8() {
        let encoded = b"key\x01value\x02";

        let decoded = cheetah_from_utf8_lossy(encoded);

        assert_eq!(decoded, "key\u{0001}value\u{0002}");
    }

    #[test]
    fn cheetah_from_utf8_lossy_preserves_lossy_invalid_utf8_behavior() {
        let encoded = b"key\x01\xff\x02";

        let decoded = cheetah_from_utf8_lossy(encoded);

        assert_eq!(decoded.as_str(), String::from_utf8_lossy(encoded).as_ref());
    }

    #[test]
    fn count_inner_msg_num_counts_correctly_for_multiple_messages() {
        let mut bytes = BytesMut::new();
        bytes.put_i32(8);
        bytes.put_slice(&[0, 0, 0, 0]);
        bytes.put_i32(8);
        bytes.put_slice(&[0, 0, 0, 0]);
        assert_eq!(count_inner_msg_num(Some(bytes.freeze())), 2);
    }

    #[test]
    fn count_inner_msg_num_counts_correctly_for_single_message() {
        let mut bytes = BytesMut::new();
        bytes.put_i32(8);
        bytes.put_slice(&[0, 0, 0, 0]);
        assert_eq!(count_inner_msg_num(Some(bytes.freeze())), 1);
    }

    #[test]
    fn count_inner_msg_num_counts_zero_for_no_messages() {
        let bytes = BytesMut::new();
        assert_eq!(count_inner_msg_num(Some(bytes.freeze())), 0);
    }

    #[test]
    fn count_inner_msg_num_ignores_incomplete_messages() {
        let mut bytes = BytesMut::new();
        bytes.put_i32(4);
        assert_eq!(count_inner_msg_num(Some(bytes.freeze())), 1);
    }

    #[test]
    fn decode_message_id_ipv4() {
        let msg_id = "7F0000010000D8260BF075769D36C348";
        let message_id = decode_message_id(msg_id).unwrap();
        assert_eq!(message_id.address, "127.0.0.1:55334".parse().unwrap());
        assert_eq!(message_id.offset, 860316681131967304);
    }

    #[test]
    fn encode_with_compression() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::from("Hello, World!"));
        let result = encode(&message_ext, true);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_with_unknown_compression_type_returns_error() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::from_static(b"Hello, World!"));
        message_ext.set_sys_flag(MessageSysFlag::COMPRESSED_FLAG | (0x7 << 8));

        let result = encode(&message_ext, true);

        assert!(result.is_err());
    }

    #[test]
    fn decode_compressed_body_uses_sys_flag_compression_type() {
        let body = Bytes::from_static(b"Hello from compressed RocketMQ body");

        for compression_flag in [
            MessageSysFlag::COMPRESSION_LZ4_TYPE,
            MessageSysFlag::COMPRESSION_ZSTD_TYPE,
            MessageSysFlag::COMPRESSION_ZLIB_TYPE,
        ] {
            let mut message_ext = MessageExt::default();
            message_ext.set_body(body.clone());
            let metadata = compression_flag | MessageSysFlag::TRANSACTION_COMMIT_TYPE;
            message_ext.set_sys_flag(MessageSysFlag::COMPRESSED_FLAG | metadata);
            let mut encoded = encode(&message_ext, true).expect("compressed message should encode");
            let wire_body = decode(&mut encoded.clone(), true, false, true, false, false).unwrap();
            assert_eq!(wire_body.sys_flag(), message_ext.sys_flag());

            let decoded =
                decode(&mut encoded, true, true, false, false, false).expect("compressed message should decode");

            assert_eq!(decoded.get_body(), Some(&body));
            assert_eq!(decoded.sys_flag(), metadata);
        }

        let mut plain = MessageExt::default();
        plain.set_body(body.clone());
        plain.set_sys_flag(MessageSysFlag::TRANSACTION_COMMIT_TYPE);
        let mut encoded = encode(&plain, false).unwrap();
        let decoded = decode(&mut encoded, true, true, true, false, false).unwrap();
        assert_eq!(decoded.get_body(), Some(&body));
        assert_eq!(decoded.sys_flag(), plain.sys_flag());
    }

    #[test]
    fn lazily_decoded_properties_match_the_eager_frame_decoder() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::from_static(b"body"));
        message_ext.put_property(
            CheetahString::from_static_str("TAGS"),
            CheetahString::from_static_str("tag-a"),
        );
        message_ext.put_property(
            CheetahString::from_static_str("KEYS"),
            CheetahString::from_static_str("k1 k2"),
        );
        message_ext.put_property(
            CheetahString::from_static_str("UNIQ_KEY"),
            CheetahString::from_static_str("0A0B0C"),
        );
        let encoded = encode(&message_ext, false).expect("message should encode");

        let eager = crate::protocol::body::message_codec::decode_message_frame(&mut encoded.clone())
            .expect("frame should decode");
        for set_properties_string in [false, true] {
            let mut lazy_bytes = encoded.clone();
            let mut lazy = decode(&mut lazy_bytes, true, false, false, set_properties_string, false)
                .expect("message should decode");
            assert_eq!(lazy.get_tags(), Some(CheetahString::from_static_str("tag-a")));
            lazy.put_property(
                CheetahString::from_static_str("MIN_OFFSET"),
                CheetahString::from_static_str("3"),
            );

            let mut expected = eager.properties.clone();
            if set_properties_string {
                expected.insert(
                    CheetahString::from_static_str("propertiesString"),
                    eager.properties_string.clone(),
                );
            }
            expected.insert(
                CheetahString::from_static_str("MIN_OFFSET"),
                CheetahString::from_static_str("3"),
            );
            assert_eq!(lazy.properties(), &expected);
        }
    }

    #[test]
    fn encode_without_compression() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::from("Hello, World!"));
        let result = encode(&message_ext, false);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_with_empty_body() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::new());
        let result = encode(&message_ext, false);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_with_large_body() {
        let mut message_ext = MessageExt::default();
        let large_body = vec![0u8; 1024 * 1024];
        message_ext.set_body(Bytes::from(large_body));
        let result = encode(&message_ext, false);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_uniquely_with_compression() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::from("Hello, World!"));
        let result = encode_uniquely(&message_ext, true);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_uniquely_without_compression() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::from("Hello, World!"));
        let result = encode_uniquely(&message_ext, false);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_uniquely_with_empty_body() {
        let mut message_ext = MessageExt::default();
        message_ext.set_body(Bytes::new());
        let result = encode_uniquely(&message_ext, false);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    #[test]
    fn encode_uniquely_with_large_body() {
        let mut message_ext = MessageExt::default();
        let large_body = vec![0u8; 1024 * 1024];
        message_ext.set_body(Bytes::from(large_body));
        let result = encode_uniquely(&message_ext, false);
        assert!(result.is_ok());
        let bytes = result.unwrap();
        assert!(!bytes.is_empty());
    }

    // With two IPv4 hosts and an empty body, the V1 topic-length byte is at offset 88.
    const EMPTY_BODY_TOPIC_LENGTH_OFFSET: usize = 88;

    fn partial_properties_frame(size: usize, magic: i32) -> Bytes {
        let mut frame = BytesMut::zeroed(size);
        frame[..4].copy_from_slice(&(size as i32).to_be_bytes());
        frame[4..8].copy_from_slice(&magic.to_be_bytes());
        frame.freeze()
    }

    #[test]
    fn decode_properties_returns_none_if_bytes_length_is_insufficient() {
        let mut bytes = partial_properties_frame(SYSFLAG_POSITION + 3, MESSAGE_MAGIC_CODE);
        assert!(decode_properties(&mut bytes).is_none());
    }

    #[test]
    fn decode_properties_returns_none_if_magic_code_is_invalid() {
        let mut bytes = partial_properties_frame(SYSFLAG_POSITION + 4, -1);
        assert!(decode_properties(&mut bytes).is_none());
    }

    #[test]
    fn decode_properties_returns_none_if_body_size_is_insufficient() {
        let mut bytes = partial_properties_frame(EMPTY_BODY_TOPIC_LENGTH_OFFSET - 1, MESSAGE_MAGIC_CODE);
        assert!(decode_properties(&mut bytes).is_none());
    }

    #[test]
    fn decode_properties_returns_none_if_topic_length_is_insufficient() {
        let mut bytes = partial_properties_frame(EMPTY_BODY_TOPIC_LENGTH_OFFSET, MESSAGE_MAGIC_CODE);
        assert!(decode_properties(&mut bytes).is_none());
    }

    #[test]
    fn decode_properties_returns_none_if_properties_length_is_insufficient() {
        // One byte for the empty topic's length and only one byte for the two-byte properties length.
        let mut bytes = partial_properties_frame(EMPTY_BODY_TOPIC_LENGTH_OFFSET + 2, MESSAGE_MAGIC_CODE);
        assert!(decode_properties(&mut bytes).is_none());
    }

    #[test]
    fn validate_message_id_ipv4_32_chars() {
        let result = validate_message_id("AC11000100002A9F0000000000000001");
        assert!(result.is_ok());
    }

    #[test]
    fn validate_message_id_ipv6_56_chars() {
        let result = validate_message_id("20010db800000000000000000000000100002A9F0000000000000001");
        assert!(result.is_ok());
    }

    #[test]
    fn message_id_rejects_out_of_range_ports() {
        for ip in ["7F000001", "20010DB8000000000000000000000001"] {
            for port in ["00010000", "FFFFFFFF"] {
                let id = format!("{ip}{port}0000000000000001");
                assert!(decode_message_id(&id).is_err(), "decoded port {port} in {id}");
                assert!(validate_message_id(&id).is_err(), "accepted port {port} in {id}");
            }
        }
    }

    #[test]
    fn message_id_accepts_port_boundaries() {
        for ip in ["7F000001", "20010DB8000000000000000000000001"] {
            for port in [0, u16::MAX] {
                let id = format!("{ip}{port:08X}0000000000000001");
                validate_message_id(&id).unwrap();
                let message_id = decode_message_id(&id).unwrap();
                assert_eq!(message_id.address.port(), port);
                assert_eq!(message_id.offset, 1);
            }
        }
    }

    #[test]
    fn validate_message_id_ipv6_40_chars_rejected() {
        let result = validate_message_id("20010db800000000000000000000000100000001");
        assert!(result.is_err());
        if let Err(e) = result {
            assert!(e.contains("Invalid message ID length"));
            assert!(e.contains("56 characters (IPv6)"));
        }
    }

    #[test]
    fn decode_message_id_ipv6() {
        let msg_id = "20010db800000000000000000000000100002A9F0000000000000001";
        let message_id = decode_message_id(msg_id).unwrap();
        assert_eq!(message_id.address, "[2001:db8::1]:10911".parse().unwrap());
        assert_eq!(message_id.offset, 1);
    }

    #[test]
    fn decode_message_id_accepts_surrounding_whitespace() {
        for id in [
            "AC11000100002A9F0000000000000001",
            "20010db81234567800000000abcdef0100002A9F0000000000001234",
        ] {
            let padded = format!(" \t{id}\n");
            let expected = decode_message_id(id).unwrap();
            let actual = decode_message_id(&padded).unwrap();
            assert_eq!(actual.address, expected.address);
            assert_eq!(actual.offset, expected.offset);
        }
    }

    #[test]
    fn decode_message_id_ipv6_full_address() {
        let msg_id = "20010db81234567800000000abcdef0100002A9F0000000000001234";
        let message_id = decode_message_id(msg_id).unwrap();
        assert_eq!(
            message_id.address,
            "[2001:db8:1234:5678::abcd:ef01]:10911".parse().unwrap()
        );
        assert_eq!(message_id.offset, 4660);
    }
}
