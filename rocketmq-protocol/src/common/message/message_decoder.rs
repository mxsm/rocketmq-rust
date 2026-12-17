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
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str;

use crate::message::batch_codec::BatchMember;
use bytes::{BufMut, Bytes, BytesMut};
use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_id::MessageId;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::Properties;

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

/// Converts UTF-8 message protocol bytes into a [`CheetahString`], preserving
/// `String::from_utf8_lossy` compatibility for invalid input.
pub fn cheetah_from_utf8_lossy(bytes: &[u8]) -> CheetahString {
    match String::from_utf8_lossy(bytes) {
        Cow::Borrowed(value) => CheetahString::from_slice(value),
        Cow::Owned(value) => CheetahString::from_string(value),
    }
}

/// Counts a complete, uncompressed producer batch for the signed Store batch-size field.
/// Returns `None` for an empty batch, inconsistent frame lengths, invalid property UTF-8,
/// or a count above 32,767. Borrows the child frames without decoding their messages.
pub fn validated_inner_batch_count(mut body: &[u8]) -> Option<i16> {
    let mut count = 0i16;
    while !body.is_empty() {
        let member = BatchMember::parse(body)?;
        str::from_utf8(member.properties).ok()?;
        body = &body[member.size..];
        count = count.checked_add(1)?;
    }
    (count > 0).then_some(count)
}

/// Encodes producer batch members in their original order.
pub fn encode_messages(messages: &[Message]) -> rocketmq_error::Result<Bytes> {
    encode_batch_into(messages, BytesMut::new())
}

fn encode_batch_into(messages: &[Message], mut bytes: BytesMut) -> rocketmq_error::Result<Bytes> {
    for message in messages {
        encode_message_into(message, &mut bytes)?;
    }
    Ok(bytes.freeze())
}

/// Encodes a producer batch within its complete wire-body limit.
///
/// Returns `Ok(None)` when the valid records exceed the limit. The encoder checks sizes before
/// allocating the aggregate buffer and copies each body and property block once.
///
/// # Errors
///
/// Returns the same error as [`encode_messages`] for a member that cannot be encoded.
pub fn encode_messages_bounded(messages: &[Message], max_len: usize) -> rocketmq_error::Result<Option<Bytes>> {
    let mut total = Some(0usize);
    for message in messages {
        let size = encoded_message_len(message)?;
        total = total.and_then(|n| n.checked_add(size));
    }
    let Some(total) = total.filter(|&n| n <= max_len && n <= isize::MAX as usize) else {
        return Ok(None);
    };
    encode_batch_into(messages, BytesMut::with_capacity(total)).map(Some)
}

pub fn encode_message(message: &Message) -> rocketmq_error::Result<Bytes> {
    encode_messages(std::slice::from_ref(message))
}

fn frame_properties(message: &Message) -> rocketmq_error::Result<(&Properties, i16)> {
    let props = message.properties();
    let len = i16::try_from(props.encoded_len())
        .map_err(|_| crate::error::invalid_argument("message properties exceed the signed frame length"))?;
    Ok((props, len))
}

/// Returns the size of a compact producer batch record, including both length prefixes.
///
/// # Errors
///
/// Returns an error when the properties are unencodable or a signed member field would overflow.
pub fn encoded_message_len(message: &Message) -> rocketmq_error::Result<usize> {
    let (_, property_len) = frame_properties(message)?;
    batch_record_len(message.body_slice().len(), property_len).map(|length| length as usize)
}

fn batch_record_len(body_len: usize, property_len: i16) -> rocketmq_error::Result<i32> {
    // Five i32 fields, the body, and an i16-prefixed property block.
    i32::try_from(22u64 + body_len as u64 + property_len as u64)
        .map_err(|_| crate::error::invalid_argument("producer batch record exceeds the signed frame length"))
}

/// Appends one producer message to an aggregate buffer using the Java batch format.
///
/// # Errors
///
/// Returns an error before modifying the buffer if the encoded properties
/// exceed 32,767 bytes or the complete batch record length does not fit
/// in an `i32`. This function does not validate individual property entries.
pub fn encode_message_into(message: &Message, bytes: &mut BytesMut) -> rocketmq_error::Result<()> {
    let (properties, property_len) = frame_properties(message)?;
    let body = message.body_slice();
    let store_size = batch_record_len(body.len(), property_len)?;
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

const MSG_ID_IPV4_LEN: usize = 32;
const MSG_ID_IPV6_LEN: usize = 56;

pub fn validate_message_id(msg_id: &str) -> Result<(), String> {
    validated_message_id_parts(msg_id).map(|_| ())
}

fn validated_message_id_parts(msg_id: &str) -> Result<(&str, &str, &str), String> {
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

    let (ip, rest) = msg_id.split_at(port_start);
    let (port, offset) = rest.split_at(8);
    // The wire port is four bytes, but only its low two bytes fit in a socket address.
    if !port.starts_with("0000") {
        return Err("Message ID port must be in the range 0..=65535".to_string());
    }

    Ok((ip, port, offset))
}

pub fn decode_message_id(msg_id: &str) -> Result<MessageId, String> {
    let (ip, port, offset) = validated_message_id_parts(msg_id)?;
    let invalid_hex = |_| "Failed to decode message ID: invalid hex string".to_string();
    let ip = if ip.len() == 8 {
        IpAddr::V4(Ipv4Addr::from(u32::from_str_radix(ip, 16).map_err(invalid_hex)?))
    } else {
        IpAddr::V6(Ipv6Addr::from(u128::from_str_radix(ip, 16).map_err(invalid_hex)?))
    };
    let port = u16::from_str_radix(port, 16).map_err(invalid_hex)?;
    let offset = u64::from_str_radix(offset, 16).map_err(invalid_hex)?.cast_signed();
    Ok(MessageId {
        address: SocketAddr::new(ip, port),
        offset,
    })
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

#[cfg(test)]
mod tests {
    use super::*;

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

        let expected = expected.freeze();
        assert_eq!(encode_messages(&messages).unwrap(), expected);
        assert_eq!(
            encode_messages_bounded(&messages, expected.len()).unwrap(),
            Some(expected.clone())
        );
        assert_eq!(encode_messages_bounded(&messages, expected.len() - 1).unwrap(), None);
    }

    #[test]
    fn batch_member_rejects_oversized_properties_before_writing_to_the_output() {
        let mut message = Message::default();
        let key = CheetahString::from_static_str("k");
        // One name byte and two wire separators.
        message
            .put_property(key.clone(), "v".repeat(i16::MAX as usize - 3))
            .unwrap();
        let mut out = BytesMut::new();
        encode_message_into(&message, &mut out).unwrap();
        let before = out.clone();
        message.put_property(key, "v".repeat(i16::MAX as usize - 2)).unwrap();
        assert!(encode_message_into(&message, &mut out).is_err());
        assert_eq!(out, before);
        let members = [Message::default(), message];
        assert!(encode_messages(&members).is_err());
        assert!(encode_messages_bounded(&members, 0).is_err());
    }

    #[test]
    fn cheetah_from_utf8_lossy_borrows_valid_utf8() {
        let encoded = b"key\x01value\x02";

        let decoded = cheetah_from_utf8_lossy(encoded);

        assert_eq!(decoded, "key\u{0001}value\u{0002}");
    }

    #[test]
    fn compact_batch_rejects_non_utf8_member_properties() {
        let good = encode_message(&Message::default()).unwrap();
        let mut record = BytesMut::from(&good[..good.len() - 2]);
        record.put_i16(1);
        record.put_u8(0xff);
        let len = record.len() as i32;
        record[..4].copy_from_slice(&len.to_be_bytes());
        let wire = record.freeze();
        assert_eq!(validated_inner_batch_count(&wire), None);
        assert!(crate::message::batch_codec::decode_batch_members(&wire)
            .next()
            .unwrap()
            .is_err());
    }

    #[test]
    fn cheetah_from_utf8_lossy_preserves_lossy_invalid_utf8_behavior() {
        let encoded = b"key\x01\xff\x02";

        let decoded = cheetah_from_utf8_lossy(encoded);

        assert_eq!(decoded.as_str(), String::from_utf8_lossy(encoded).as_ref());
    }

    #[test]
    fn decode_message_id_ipv4() {
        let msg_id = "7F0000010000D8260BF075769D36C348";
        let message_id = decode_message_id(msg_id).unwrap();
        assert_eq!(message_id.address, "127.0.0.1:55334".parse().unwrap());
        assert_eq!(message_id.offset, 860316681131967304);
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
    fn decode_message_id_preserves_signed_offset_bits() {
        for ip in ["7F000001", "20010db8000000000000000000000001"] {
            for offset in [i64::MIN, -1, i64::MAX] {
                let id = format!("{ip}00002A9F{offset:016x}");
                assert_eq!(decode_message_id(&id).unwrap().offset, offset);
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
