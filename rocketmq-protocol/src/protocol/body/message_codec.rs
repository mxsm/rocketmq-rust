// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

use std::collections::HashMap;
use std::net::SocketAddr;

use bytes::Buf;
use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_error::Result;
use rocketmq_model::message::Properties;

use crate::message::frame::{RawFrame, ReadPolicy};

pub const MESSAGE_MAGIC_CODE: i32 = -626_843_481;
pub const MESSAGE_MAGIC_CODE_V2: i32 = -626_843_477;
pub const NAME_VALUE_SEPARATOR: u8 = 1;
pub const PROPERTY_SEPARATOR: u8 = 2;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DecodedMessageFrame {
    pub store_size: i32,
    pub magic_code: i32,
    pub body_crc: u32,
    pub queue_id: i32,
    pub flag: i32,
    pub queue_offset: i64,
    pub commit_log_offset: i64,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddr,
    pub store_timestamp: i64,
    pub store_host: SocketAddr,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
    pub body: Bytes,
    pub topic: CheetahString,
    pub properties_string: CheetahString,
    pub properties: HashMap<CheetahString, CheetahString>,
}

/// Reads one frame into the historical eager projection, including lossy property text.
pub fn decode_message_frame(input: &mut Bytes) -> Result<DecodedMessageFrame> {
    let decode_error = |error| crate::error::invalid_body_source("decode_message_frame", error);
    let frame = RawFrame::at(input, 0).map_err(decode_error)?;
    let meta = frame.meta;
    let topic = frame.owned_topic(None).map_err(decode_error)?;
    let property_bytes = frame.properties_bytes();
    let text = String::from_utf8_lossy(&property_bytes);
    let properties = Properties::decode_map(&text, 0);
    let properties_string = CheetahString::from(text.as_ref());
    let (body, _) = frame.read_body(ReadPolicy::default()).map_err(decode_error)?;
    let decoded = DecodedMessageFrame {
        store_size: meta.store_size,
        magic_code: frame.layout.version.get_magic_code(),
        body_crc: meta.body_crc,
        queue_id: meta.queue_id,
        flag: meta.flag,
        queue_offset: meta.queue_offset,
        commit_log_offset: meta.commit_log_offset,
        sys_flag: meta.sys_flag.bits(),
        born_timestamp: meta.born_timestamp,
        born_host: meta.born_host.into(),
        store_timestamp: meta.store_timestamp,
        store_host: meta.store_host.into(),
        reconsume_times: meta.reconsume_times,
        prepared_transaction_offset: meta.prepared_transaction_offset,
        body: body.unwrap_or_default(),
        topic,
        properties_string,
        properties,
    };
    input.advance(meta.store_size as usize);
    Ok(decoded)
}

pub fn decode_properties(bytes: &[u8]) -> HashMap<CheetahString, CheetahString> {
    Properties::decode_map(&String::from_utf8_lossy(bytes), 0)
}

#[cfg(test)]
mod tests {
    use bytes::BufMut;
    use bytes::BytesMut;

    use super::*;

    fn golden_frame() -> Bytes {
        let mut frame = BytesMut::new();
        frame.put_i32(0);
        frame.put_i32(MESSAGE_MAGIC_CODE);
        frame.put_u32(7);
        frame.put_i32(3);
        frame.put_i32(9);
        frame.put_i64(11);
        frame.put_i64(13);
        frame.put_i32(0);
        frame.put_i64(17);
        frame.put_slice(&[127, 0, 0, 1]);
        frame.put_i32(10911);
        frame.put_i64(19);
        frame.put_slice(&[127, 0, 0, 2]);
        frame.put_i32(10912);
        frame.put_i32(2);
        frame.put_i64(23);
        frame.put_i32(4);
        frame.put_slice(b"body");
        frame.put_u8(5);
        frame.put_slice(b"topic");
        frame.put_i16(8);
        frame.put_slice(b"k\x01value\x02");
        let len = frame.len() as i32;
        frame[..4].copy_from_slice(&len.to_be_bytes());
        frame.freeze()
    }

    #[test]
    fn decodes_frozen_v1_frame() {
        let decoded = decode_message_frame(&mut golden_frame()).unwrap();
        assert_eq!(decoded.topic, "topic");
        assert_eq!(decoded.body, Bytes::from_static(b"body"));
        assert_eq!(decoded.properties.get("k").map(CheetahString::as_str), Some("value"));
        assert_eq!(decoded.born_host.to_string(), "127.0.0.1:10911");
    }

    #[test]
    fn rejects_truncated_and_unknown_frames() {
        let mut truncated = golden_frame().slice(..20);
        assert!(decode_message_frame(&mut truncated).is_err());
        let mut unknown = golden_frame();
        let mut bytes = BytesMut::from(unknown.as_ref());
        bytes[4..8].copy_from_slice(&0_i32.to_be_bytes());
        unknown = bytes.freeze();
        assert!(decode_message_frame(&mut unknown).is_err());
    }
}
