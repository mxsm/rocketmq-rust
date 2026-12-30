// Copyright 2023 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use rocketmq_model::common::compression::compression_type::CompressionType;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::HostAddr;
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::common::message::message_decoder::{MESSAGE_MAGIC_CODE, MESSAGE_MAGIC_CODE_V2};
use rocketmq_protocol::message::frame::{
    append_checksum_frame, decode_batch_with_policy, frame_properties, FrameError, FrameView, ReadPolicy,
};

fn frozen_message_frame() -> Bytes {
    message_frame(MESSAGE_MAGIC_CODE, 7, 0, b"body", b"topic", b"k\x01value\x02")
}

fn message_frame(magic: i32, body_crc: u32, sys_flag: i32, body: &[u8], topic: &[u8], properties: &[u8]) -> Bytes {
    let mut frame = BytesMut::new();
    frame.put_i32(0);
    frame.put_i32(magic);
    frame.put_u32(body_crc);
    frame.put_i32(3);
    frame.put_i32(9);
    frame.put_i64(11);
    frame.put_i64(13);
    frame.put_i32(sys_flag);
    frame.put_i64(17);
    frame.put_slice(&[127, 0, 0, 1]);
    frame.put_i32(10911);
    frame.put_i64(19);
    frame.put_slice(&[127, 0, 0, 2]);
    frame.put_i32(10912);
    frame.put_i32(2);
    frame.put_i64(23);
    frame.put_i32(body.len() as i32);
    frame.put_slice(body);
    if magic == MESSAGE_MAGIC_CODE_V2 {
        frame.put_i16(topic.len() as i16);
    } else {
        frame.put_u8(topic.len() as u8);
    }
    frame.put_slice(topic);
    frame.put_i16(properties.len() as i16);
    frame.put_slice(properties);
    let len = frame.len() as i32;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    frame.freeze()
}

#[test]
fn stored_message_matches_frozen_frame() {
    let frame = frozen_message_frame();
    let view = FrameView::parse(&frame).unwrap();
    assert_eq!(view.properties(), "k\x01value\x02");
    let msg = view.materialize(ReadPolicy::default()).unwrap();
    assert_eq!(msg.topic(), "topic");
    assert_eq!(msg.body().unwrap().as_ref(), b"body");
    assert_eq!(msg.properties.get("k"), Some("value"));
    assert_eq!(
        (msg.meta.queue_id, msg.meta.queue_offset, msg.meta.commit_log_offset),
        (3, 11, 13)
    );
    assert_eq!(msg.meta.born_host, HostAddr::V4([127, 0, 0, 1], 10911));
    assert_eq!(msg.meta.store_host, HostAddr::V4([127, 0, 0, 2], 10912));
}

#[test]
fn property_view_is_bounded_by_the_first_record_in_a_mapped_range() {
    let first = frozen_message_frame();
    let mut records = BytesMut::from(first.as_ref());
    records.extend_from_slice(&first);
    let text = frame_properties(&records).unwrap();
    assert_eq!(text, "k\x01value\x02");
    assert_eq!(text.as_ptr(), records[first.len() - text.len()..].as_ptr());
}

#[test]
fn properties_decoder_rejects_a_length_extending_into_the_following_frame() {
    let first = frozen_message_frame();
    let mut input = BytesMut::from(first.as_ref());
    let properties_len = b"k\x01value\x02".len();
    let length_offset = first.len() - properties_len - 2;
    input[length_offset..length_offset + 2].copy_from_slice(&((properties_len + 1) as i16).to_be_bytes());
    input.extend_from_slice(&frozen_message_frame());
    assert!(frame_properties(&input).is_err());
}

#[test]
fn index_timestamp_reads_one_record_without_validating_property_text() {
    use rocketmq_protocol::message::frame::{frame_store_timestamp, parse_frame};

    let record = message_frame(MESSAGE_MAGIC_CODE, 0, 0, b"body", b"topic", b"key\x01\xff\x02");
    assert_eq!(frame_store_timestamp(&record).unwrap(), 19);
    let valid = Bytes::from(frozen_message_frame().to_vec());
    let view = FrameView::parse(&valid).unwrap();
    assert_eq!(parse_frame(&valid).unwrap(), (view.layout().clone(), *view.meta()));
    assert_eq!(parse_frame(&record).unwrap().1.store_timestamp, 19);
    assert!(parse_frame(&record[..record.len() - 1]).is_err());
    assert!(frame_store_timestamp(&record[..record.len() - 1]).is_err());
    let joined = [record.as_ref(), record.as_ref()].concat();
    assert!(parse_frame(&joined).is_err());
    assert!(frame_store_timestamp(&joined).is_err());
    let bad_topic = message_frame(MESSAGE_MAGIC_CODE_V2, 0, 0, b"", b"\xff", b"");
    assert!(matches!(
        frame_store_timestamp(&bad_topic),
        Err(FrameError::InvalidUtf8("topic"))
    ));
}

#[test]
fn index_frame_matches_full_parse_and_rejects_every_invalid_record() {
    use rocketmq_protocol::message::frame::{parse_frame, parse_index_frame};

    let valid = Bytes::from(frozen_message_frame().to_vec());
    let (layout, meta) = parse_frame(&valid).unwrap();
    let index = parse_index_frame(&valid).unwrap();
    assert_eq!(
        (
            index.store_size,
            index.commit_log_offset,
            index.store_timestamp,
            index.properties
        ),
        (
            meta.store_size,
            meta.commit_log_offset,
            meta.store_timestamp,
            layout.properties
        )
    );
    for record in [
        message_frame(MESSAGE_MAGIC_CODE_V2, 0, 0, b"body", &[b't'; 300], b"key\x01\xff\x02"),
        message_frame(MESSAGE_MAGIC_CODE, 0, 0, b"body", b"topic", b""),
    ] {
        let (layout, meta) = parse_frame(&record).unwrap();
        let index = parse_index_frame(&record).unwrap();
        assert_eq!(
            (
                index.store_size,
                index.commit_log_offset,
                index.store_timestamp,
                index.properties
            ),
            (
                meta.store_size,
                meta.commit_log_offset,
                meta.store_timestamp,
                layout.properties
            )
        );
    }
    let mut cases = vec![
        valid[..valid.len() - 1].to_vec(),
        Bytes::from([valid.as_ref(), valid.as_ref()].concat()).to_vec(),
    ];
    for (at, value) in [(52, 65_536_i32), (68, -1_i32)] {
        let mut bad = valid.to_vec();
        bad[at..at + 4].copy_from_slice(&value.to_be_bytes());
        cases.push(bad);
    }
    let mut bad_props = valid.to_vec();
    let length_offset = bad_props.len() - b"k\x01value\x02".len() - 2;
    let len = i16::from_be_bytes([bad_props[length_offset], bad_props[length_offset + 1]]);
    bad_props[length_offset..length_offset + 2].copy_from_slice(&(len + 1).to_be_bytes());
    cases.push(bad_props);
    let mut bad_magic = valid.to_vec();
    bad_magic[4..8].copy_from_slice(&0x1234_i32.to_be_bytes());
    cases.push(bad_magic);
    for case in cases {
        let full = parse_frame(&case).is_ok();
        let index = parse_index_frame(&case).is_ok();
        assert_eq!(index, full);
        assert!(!full || index);
    }
}

#[test]
fn rejects_truncated_frame() {
    let input = frozen_message_frame().slice(..24);
    assert!(FrameView::parse(&input).is_err());
    assert!(decode_batch_with_policy(&input, ReadPolicy::default()).is_err());
}

fn checked(read_body: bool, decompress_body: bool) -> ReadPolicy {
    ReadPolicy {
        read_body,
        decompress_body,
        check_crc: true,
    }
}

#[test]
fn metadata_only_decode_does_not_check_unread_body_crc() {
    let frame = message_frame(MESSAGE_MAGIC_CODE, 1, 0, b"bad-crc", b"topic", b"");
    let msg = FrameView::parse(&frame)
        .unwrap()
        .materialize(checked(false, false))
        .unwrap();
    assert!(msg.body.is_none());
}

#[test]
fn empty_body_decode_does_not_check_crc() {
    let frame = message_frame(MESSAGE_MAGIC_CODE, 1, 0, b"", b"topic", b"");
    let msg = FrameView::parse(&frame)
        .unwrap()
        .materialize(checked(true, false))
        .unwrap();
    assert_eq!(msg.body, Some(Bytes::new()));
}

#[test]
fn nonempty_body_bad_crc_is_rejected() {
    let frame = message_frame(MESSAGE_MAGIC_CODE, 1, 0, b"bad-crc", b"topic", b"");
    assert!(matches!(
        FrameView::parse(&frame).unwrap().materialize(checked(true, false)),
        Err(FrameError::CrcMismatch)
    ));
}

#[test]
fn compressed_body_is_crc_checked_before_decompression_and_then_expanded() {
    let original = b"compress me";
    let compressed = CompressionType::Zlib.try_compression(original).unwrap();
    let sys_flag = MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZLIB_TYPE;
    let frame = message_frame(
        MESSAGE_MAGIC_CODE,
        crc32(&compressed),
        sys_flag,
        &compressed,
        b"topic",
        b"",
    );
    let msg = FrameView::parse(&frame)
        .unwrap()
        .materialize(checked(true, true))
        .unwrap();
    assert_eq!(msg.body.unwrap().as_ref(), original);
}

#[test]
fn v2_topic_and_properties_string_match_the_wire() {
    let topic = vec![b't'; 300];
    let properties = b"key\x01value\x02";
    let frame = message_frame(MESSAGE_MAGIC_CODE_V2, crc32(b"body"), 0, b"body", &topic, properties);
    let view = FrameView::parse(&frame).unwrap();
    assert_eq!(view.topic().as_bytes(), topic);
    assert_eq!(view.properties().as_bytes(), properties);
    let msg = view.materialize(checked(true, false)).unwrap();
    assert_eq!(msg.properties.get("key"), Some("value"));
}

#[test]
fn checksum_record_matches_historical_bytes_with_v2_magic_and_lossy_properties() {
    let props = b"k\x01\xff\x02";
    let frame = message_frame(MESSAGE_MAGIC_CODE_V2, 7, 0, b"body", b"topic", props);
    let mut expected = BytesMut::new();
    expected.put_i32(frame.len() as i32);
    expected.put_i32(MESSAGE_MAGIC_CODE);
    expected.put_u32(7);
    expected.put_i32(3);
    expected.put_i32(9);
    expected.put_i64(11);
    expected.put_i64(13);
    expected.put_i32(0);
    expected.put_i64(17);
    expected.put_slice(&[127, 0, 0, 1]);
    expected.put_i32(10911);
    expected.put_i32(2);
    expected.put_i64(23);
    expected.put_i32(4);
    expected.put_slice(b"body");
    expected.put_i16(5);
    expected.put_slice(b"topic");
    expected.put_i16(6);
    expected.put_slice("k\x01\u{fffd}\x02".as_bytes());
    let mut actual = BytesMut::new();
    assert_eq!(append_checksum_frame(&frame, &mut actual).unwrap(), frame.len());
    assert_eq!(actual, expected);
    let empty = message_frame(MESSAGE_MAGIC_CODE, 1, 0, b"", b"topic", b"");
    assert_eq!(append_checksum_frame(&empty, &mut actual).unwrap(), empty.len());
    let too_long = message_frame(
        MESSAGE_MAGIC_CODE,
        1,
        0,
        b"abc",
        b"topic",
        &vec![0xff; i16::MAX as usize],
    );
    assert_eq!(append_checksum_frame(&too_long, &mut actual).unwrap(), too_long.len());
    assert!(append_checksum_frame(&frame[..35], &mut actual).is_err());
    assert_eq!(actual, expected);
}
