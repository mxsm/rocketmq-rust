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

use std::net::SocketAddr;
use std::sync::Arc;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use rocketmq_model::common::compression::compression_type::CompressionType;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::common::message::message_decoder;
use rocketmq_protocol::common::message::message_decoder::{MESSAGE_MAGIC_CODE, MESSAGE_MAGIC_CODE_V2};
use rocketmq_protocol::message::batch_codec::unpack_inner_batch;
use rocketmq_protocol::message::frame::{
    decode_batch, decode_batch_filtered, decode_batch_filtered_skipping_invalid, decode_batch_skipping_invalid,
    decode_batch_until_invalid, decode_batch_with_policy, encode_frame, FrameError, FrameView, ReadPolicy,
};

const PROPERTIES: &[u8] = b"TAGS\x01stored-tag\x02UNIQ_KEY\x01client-chosen-id\x02";

// Assemble Java's CommitLog layout independently of the Rust reader.
fn frame(topic: &[u8], body: &[u8], flags: i32, offset: i64) -> Bytes {
    let wide_topic = topic.len() > u8::MAX as usize;
    let mut frame = BytesMut::new();
    frame.put_i32(0);
    frame.put_i32(if wide_topic {
        MESSAGE_MAGIC_CODE_V2
    } else {
        MESSAGE_MAGIC_CODE
    });
    frame.put_u32(crc32(body));
    frame.put_i32(3);
    frame.put_i32(17);
    frame.put_i64(offset);
    frame.put_i64(0x1020 + offset);
    frame.put_i32(flags);
    frame.put_i64(0x0102_0304_0506_0708);
    let put_host = |frame: &mut BytesMut, v6_bit: i32, host_end: u8, port: i32| {
        if flags & v6_bit != 0 {
            let mut ip = [0; 16];
            ip[..4].copy_from_slice(&[0x20, 0x01, 0x0d, 0xb8]);
            ip[15] = host_end;
            frame.put_slice(&ip);
        } else {
            frame.put_slice(&[192, 0, 2, host_end]);
        }
        frame.put_i32(port);
    };
    put_host(&mut frame, MessageSysFlag::BORNHOST_V6_FLAG, 1, 32_768);
    frame.put_i64(0x1112_1314_1516_1718);
    put_host(&mut frame, MessageSysFlag::STOREHOSTADDRESS_V6_FLAG, 9, 65_535);
    frame.put_i32(2);
    frame.put_i64(113);
    frame.put_i32(body.len() as i32);
    frame.put_slice(body);
    if wide_topic {
        frame.put_i16(topic.len() as i16);
    } else {
        frame.put_u8(topic.len() as u8);
    }
    frame.put_slice(topic);
    frame.put_i16(PROPERTIES.len() as i16);
    frame.put_slice(PROPERTIES);
    let len = frame.len() as i32;
    frame[..4].copy_from_slice(&len.to_be_bytes());
    frame.freeze()
}

#[test]
fn batch_preserves_commitlog_fields_and_shares_the_receive_buffer() {
    let long_topic = "tenant.long.topic.".repeat(20);
    let flags = [
        0,
        MessageSysFlag::BORNHOST_V6_FLAG,
        MessageSysFlag::STOREHOSTADDRESS_V6_FLAG,
        MessageSysFlag::BORNHOST_V6_FLAG | MessageSysFlag::STOREHOSTADDRESS_V6_FLAG,
    ];
    let mut input = BytesMut::new();
    for (i, flag) in flags.into_iter().enumerate() {
        let topic = if i == 3 { "short" } else { long_topic.as_str() };
        input.put(frame(topic.as_bytes(), &[i as u8; 31], flag, 200 + i as i64));
    }
    let input = input.freeze();
    let batch = decode_batch(&input).unwrap();
    assert_eq!(batch.len(), 4);
    let mut remaining = input.as_ref();
    for (i, message) in batch.iter().enumerate() {
        let meta = message.meta;
        let size = i32::from_be_bytes(*remaining.first_chunk().unwrap());
        remaining = &remaining[size as usize..];
        assert_eq!(message.topic.as_str(), if i == 3 { "short" } else { &long_topic });
        assert_eq!(meta.store_size, size);
        assert_eq!(meta.body_crc, crc32(&[i as u8; 31]));
        assert_eq!(meta.flag, 17);
        assert_eq!(meta.queue_id, 3);
        assert_eq!(meta.queue_offset, 200 + i as i64);
        assert_eq!(meta.commit_log_offset, 0x1020 + 200 + i as i64);
        assert_eq!(meta.born_timestamp, 0x0102_0304_0506_0708);
        assert_eq!(meta.store_timestamp, 0x1112_1314_1516_1718);
        let born = if i % 2 == 1 {
            "[2001:db8::1]:32768"
        } else {
            "192.0.2.1:32768"
        };
        let store = if i >= 2 {
            "[2001:db8::9]:65535"
        } else {
            "192.0.2.9:65535"
        };
        assert_eq!(SocketAddr::from(meta.born_host), born.parse::<SocketAddr>().unwrap());
        assert_eq!(SocketAddr::from(meta.store_host), store.parse::<SocketAddr>().unwrap());
        assert_eq!(meta.sys_flag.bits(), flags[i]);
        assert_eq!((meta.reconsume_times, meta.prepared_transaction_offset), (2, 113));
        let store_wire = if i >= 2 {
            "20010DB80000000000000000000000090000FFFF"
        } else {
            "C00002090000FFFF"
        };
        assert_eq!(
            message.offset_msg_id().as_str(),
            format!("{store_wire}{:016X}", 0x1020 + 200 + i)
        );
        assert_eq!(message.client_msg_id().as_str(), "client-chosen-id");
        let tag = message.properties.get("TAGS").unwrap();
        assert_eq!(tag, "stored-tag");
        assert!(input.as_ptr_range().contains(&tag.as_ptr()));
        let body = message.body.as_deref().unwrap();
        assert_eq!(body, &[i as u8; 31]);
        assert!(input.as_ptr_range().contains(&body.as_ptr()));
    }
    assert!(remaining.is_empty());
    assert_eq!(batch[0].topic.as_ptr(), batch[1].topic.as_ptr());
    assert_eq!(batch[1].topic.as_ptr(), batch[2].topic.as_ptr());
}

#[test]
fn a_bad_second_record_rejects_the_whole_batch() {
    let first = frame(b"T", b"x", 0, 1);
    let join = |tail: &[u8]| Bytes::from([first.as_ref(), tail].concat());
    assert!(decode_batch(&Bytes::new()).unwrap().is_empty());
    assert_eq!(decode_batch(&first).unwrap().len(), 1);
    for end in 1..first.len() {
        assert!(decode_batch(&join(&first[..end])).is_err(), "truncation at {end}");
    }
    // IPv4/IPv4 layout for one-byte body and one-byte topic.
    let properties_len_at = first.len() - PROPERTIES.len() - 2;
    for (at, invalid) in [
        (0, &(-1_i32).to_be_bytes()[..]),
        (0, &(first.len() as i32 + 1).to_be_bytes()),
        (4, &0_i32.to_be_bytes()),
        (84, &(-1_i32).to_be_bytes()),
        (84, &i32::MAX.to_be_bytes()),
        (89, &[255_u8]),
        (90, &[255_u8]),
        (properties_len_at, &(-1_i16).to_be_bytes()),
        (properties_len_at, &i16::MAX.to_be_bytes()),
        (properties_len_at + 2, &[255_u8]),
    ] {
        let mut bad = first.to_vec();
        bad[at..at + invalid.len()].copy_from_slice(invalid);
        assert!(decode_batch(&join(&bad)).is_err(), "invalid field at {at}");
    }
    let mut overlong = first.to_vec();
    overlong.push(0);
    let len = overlong.len() as i32;
    overlong[..4].copy_from_slice(&len.to_be_bytes());
    assert!(FrameView::parse(&Bytes::from(overlong.clone())).is_err());
    assert!(decode_batch(&join(&overlong)).is_err());

    let mut negative_wide_topic = frame(&[b't'; 300], b"x", 0, 2).to_vec();
    negative_wide_topic[89..91].copy_from_slice(&(-1_i16).to_be_bytes());
    assert!(decode_batch(&join(&negative_wide_topic)).is_err());

    // A Java port occupies four bytes, but a valid socket port must fit in sixteen bits.
    for (at, value) in [(52, 65_536_i32), (68, -1_i32)] {
        let mut bad = first.to_vec();
        bad[at..at + 4].copy_from_slice(&value.to_be_bytes());
        assert!(decode_batch(&join(&bad)).is_err());
    }
}

#[test]
fn skipping_decode_reports_undecodable_records_and_keeps_their_neighbours() {
    let compressed = MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZLIB_TYPE;
    let mut bad_port = frame(b"T", b"x", 0, 4).to_vec();
    bad_port[52..56].copy_from_slice(&65_536_i32.to_be_bytes());
    let input = Bytes::from(
        [
            frame(b"T", b"x", 0, 1).as_ref(),
            frame(b"T", b"not a zlib stream", compressed, 2).as_ref(),
            frame(b"T", b"y", 0, 3).as_ref(),
            bad_port.as_slice(),
        ]
        .concat(),
    );
    let policy = ReadPolicy {
        read_body: true,
        decompress_body: true,
        check_crc: false,
    };
    assert!(decode_batch_with_policy(&input, policy).is_err());

    let decoded = decode_batch_skipping_invalid(&input, policy).unwrap();
    let offsets: Vec<_> = decoded.messages.iter().map(|m| m.meta.queue_offset).collect();
    assert_eq!(offsets, [1, 3]);
    let skipped: Vec<_> = decoded.skipped.iter().map(|s| (s.index, s.queue_offset)).collect();
    assert_eq!(skipped, [(1, Some(2)), (3, Some(4))]);
    assert!(matches!(decoded.skipped[0].error, FrameError::Compression(_)));
    assert!(matches!(decoded.skipped[1].error, FrameError::InvalidPort(65_536)));
    // Only the body failed, so the record can still be identified; a broken host cannot.
    let header = decoded.skipped[0].header.as_ref().expect("layout and topic are valid");
    assert_eq!((header.topic.as_str(), header.meta.queue_offset), ("T", 2));
    assert!(header.meta.sys_flag.bits() & MessageSysFlag::COMPRESSED_FLAG != 0);
    assert!(decoded.skipped[1].header.is_none());

    let filtered = decode_batch_filtered_skipping_invalid(&input, |_, _| Some(policy)).unwrap();
    assert_eq!(filtered.messages.len(), 2);
    assert_eq!(filtered.skipped.len(), 2);

    // A broken size chain still fails: the records after the break cannot be located.
    assert!(decode_batch_skipping_invalid(&input.slice(..input.len() - 1), policy).is_err());
}

#[test]
fn until_invalid_decode_keeps_only_the_records_before_the_first_bad_one() {
    let compressed = MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZLIB_TYPE;
    let input = Bytes::from(
        [
            frame(b"T", b"x", 0, 1).as_ref(),
            frame(b"T", b"not a zlib stream", compressed, 2).as_ref(),
            frame(b"T", b"y", 0, 3).as_ref(),
            frame(b"T", b"z", 0, 4).as_ref(),
        ]
        .concat(),
    );
    let policy = ReadPolicy {
        read_body: true,
        decompress_body: true,
        check_crc: false,
    };
    let decoded = decode_batch_until_invalid(&input, policy).unwrap();
    let offsets: Vec<_> = decoded.messages.iter().map(|m| m.meta.queue_offset).collect();
    assert_eq!(offsets, [1]);
    let skipped: Vec<_> = decoded.skipped.iter().map(|s| (s.index, s.queue_offset)).collect();
    assert_eq!(skipped, [(1, Some(2))]);
    assert_eq!(decoded.unread, 2);

    let clean = decode_batch_until_invalid(&frame(b"T", b"x", 0, 1), policy).unwrap();
    assert_eq!((clean.messages.len(), clean.skipped.len(), clean.unread), (1, 0, 0));
    assert!(decode_batch_until_invalid(&input.slice(..input.len() - 1), policy).is_err());
}

#[test]
fn filtering_skips_rejected_wire_bodies_but_validates_all_record_text() {
    let corrupt_body = frame(b"topic", b"invalid compressed body", MessageSysFlag::COMPRESSED_FLAG, 1);
    let selected = frame(b"topic", b"message", 0, 2);
    let joined = Bytes::from([corrupt_body.as_ref(), selected.as_ref()].concat());
    let policy = ReadPolicy {
        decompress_body: true,
        ..ReadPolicy::default()
    };
    let messages = decode_batch_filtered(&joined, |meta, properties| {
        assert_eq!(properties.get("TAGS"), Some("stored-tag"));
        (meta.queue_offset == 2).then_some(policy)
    })
    .unwrap();
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0].body.as_deref(), Some(b"message".as_slice()));
    assert!(decode_batch_filtered(&joined, |_, _| Some(policy)).is_err());

    let mut malformed = joined.to_vec();
    *malformed.last_mut().unwrap() = 0xff;
    assert!(decode_batch_filtered(&Bytes::from(malformed), |_, _| None).is_err());
}

#[test]
fn crc_uses_the_stored_bytes_before_optional_decompression() {
    let plain = b"body that is compressed on disk";
    let flags = MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZLIB_TYPE;
    let compressed = CompressionType::Zlib.try_compression(plain).unwrap();
    let input = frame(b"compressed", &compressed, flags, 1);
    let mut policy = ReadPolicy {
        read_body: true,
        decompress_body: false,
        check_crc: true,
    };
    let raw = FrameView::parse(&input).unwrap().materialize(policy).unwrap();
    assert_eq!(raw.body.as_deref(), Some(compressed.as_ref()));
    assert_eq!(raw.meta.sys_flag.bits(), flags);
    policy.decompress_body = true;
    let expanded = decode_batch_with_policy(&input, policy).unwrap().remove(0);
    assert_eq!(expanded.body.as_deref(), Some(plain.as_slice()));
    assert_eq!(expanded.meta.sys_flag.bits(), flags & !MessageSysFlag::COMPRESSED_FLAG);
    let mut invalid_crc = input.to_vec();
    invalid_crc[8] ^= 1;
    assert!(decode_batch_with_policy(&Bytes::from(invalid_crc), policy).is_err());
    policy.read_body = false;
    let skipped = decode_batch_with_policy(&input, policy).unwrap().remove(0);
    assert!(skipped.body.is_none());
    assert_eq!(skipped.meta.sys_flag.bits(), flags);

    let empty = frame(b"empty", b"", 0, 2);
    assert_eq!(decode_batch(&empty).unwrap()[0].body.as_deref(), Some(b"".as_slice()));
}

#[test]
fn inner_children_keep_their_own_flags_and_inherit_the_parent_offset_and_hosts() {
    let children = [(31, b"one".as_slice()), (32, b"two")].map(|(flag, body)| {
        let mut message = Message::builder().topic("batch").body_slice(body).build_unchecked();
        message.set_flag(flag);
        message
    });
    let encoded = message_decoder::encode_messages(&children).unwrap();
    let flags = MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG;
    let parent = decode_batch(&frame(b"batch", &encoded, flags, 41)).unwrap().remove(0);
    let expanded = unpack_inner_batch(&parent).unwrap();
    assert_eq!(expanded.len(), 2);
    for (i, child) in expanded.iter().enumerate() {
        assert_eq!(child.meta.flag, 31 + i as i32);
        assert_eq!(child.meta.queue_offset, 41 + i as i64);
        assert_eq!(child.meta.born_host, parent.meta.born_host);
        assert_eq!(child.meta.store_host, parent.meta.store_host);
        assert_eq!(child.offset_msg_id(), parent.offset_msg_id());
        assert_eq!(child.client_msg_id().as_str(), parent.offset_msg_id().as_str());
        assert_eq!(child.body.as_deref(), Some([b"one", b"two"][i].as_slice()));
        assert_eq!(child.topic, parent.topic);
        assert!(child.properties.get("UNIQ_KEY").is_none());
    }
    let corrupt = frame(b"batch", &encoded[..encoded.len() - 1], flags, 41);
    assert!(unpack_inner_batch(&decode_batch(&corrupt).unwrap()[0]).is_err());
}

#[test]
fn properties_release_the_reply_when_the_message_does_not_keep_its_wire_body() {
    let compressed = CompressionType::Zlib.try_compression(b"decompressed body").unwrap();
    let flags = MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZLIB_TYPE;
    for (wire, read_body, decompress) in [
        (frame(b"skip", b"body", 0, 0), false, false),
        (frame(b"empty", b"", 0, 0), true, false),
        (frame(b"decompress", &compressed, flags, 0), true, true),
    ] {
        let owner: Arc<[u8]> = Arc::from(wire.as_ref());
        let weak = Arc::downgrade(&owner);
        let buffer = Bytes::from_owner(owner);
        let policy = ReadPolicy {
            read_body,
            decompress_body: decompress,
            check_crc: true,
        };
        let messages = decode_batch_with_policy(&buffer, policy).unwrap();
        drop(buffer);
        assert!(weak.upgrade().is_none());
        assert_eq!(messages[0].properties.get("TAGS"), Some("stored-tag"));
        assert_eq!(messages[0].body.is_some(), read_body);
    }
}

#[test]
fn replacing_a_delivered_body_releases_the_reply_after_the_last_body_owner_drops() {
    let owner: Arc<[u8]> = Arc::from(frame(b"topic", b"original body", 0, 0).as_ref());
    let weak = Arc::downgrade(&owner);
    let mut message = decode_batch(&Bytes::from_owner(owner)).unwrap().remove(0);
    let old_body = message.replace_body(Some(Bytes::from_static(b"replacement")));
    assert!(weak.upgrade().is_some());
    drop(old_body);
    assert!(weak.upgrade().is_none());
    assert_eq!(message.tags(), Some("stored-tag"));
    assert_eq!(message.body().unwrap().as_ref(), b"replacement");
}

#[test]
fn retaining_an_empty_child_releases_its_siblings_wire_storage() {
    let mut empty = Message::builder().topic("batch").empty_body().build_unchecked();
    empty.set_tags("a-tag-long-enough-to-exceed-inline-storage").unwrap();
    let sibling = Message::builder()
        .topic("batch")
        .body_slice(&[42; 128])
        .build_unchecked();
    let members = message_decoder::encode_messages(&[empty, sibling]).unwrap();
    let flags = MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG;
    let owner: Arc<[u8]> = Arc::from(frame(b"batch", &members, flags, 0).as_ref());
    let weak = Arc::downgrade(&owner);
    let buffer = Bytes::from_owner(owner);
    let parent = decode_batch(&buffer).unwrap().remove(0);
    let children = unpack_inner_batch(&parent).unwrap();
    let empty = children.into_iter().next().unwrap();
    drop(parent);
    drop(buffer);
    assert!(weak.upgrade().is_none());
    assert_eq!(empty.body.as_deref(), Some(b"".as_slice()));
    assert_eq!(
        empty.properties.get("TAGS"),
        Some("a-tag-long-enough-to-exceed-inline-storage")
    );
}

#[test]
fn writer_rebuilds_actual_length_crc_and_host_layout_for_both_topic_versions() {
    for topic_len in [127, 128, 255, 256] {
        for flags in [
            0,
            MessageSysFlag::BORNHOST_V6_FLAG,
            MessageSysFlag::STOREHOSTADDRESS_V6_FLAG,
            MessageSysFlag::BORNHOST_V6_FLAG | MessageSysFlag::STOREHOSTADDRESS_V6_FLAG,
        ] {
            // Even lengths 128..255 arrive here as historical V1 records.
            let bytes = frame(&vec![b't'; topic_len], b"old", flags, 42);
            let mut message = decode_batch(&bytes).unwrap().remove(0);
            message.body = Some(Bytes::from_static(b"longer current body"));
            message.properties.set("afterRead", "new").unwrap();
            message.meta.sys_flag = Default::default();
            let mut output = BytesMut::new();
            encode_frame(&message, &mut output).unwrap();
            let input = output.freeze();
            let view = FrameView::parse(&input).unwrap();
            assert_eq!(
                view.layout().version.get_magic_code(),
                if topic_len > 127 {
                    MESSAGE_MAGIC_CODE_V2
                } else {
                    MESSAGE_MAGIC_CODE
                }
            );
            assert_eq!(view.meta().sys_flag.bits(), flags);
            let decoded = view
                .materialize(ReadPolicy {
                    check_crc: true,
                    ..ReadPolicy::default()
                })
                .unwrap();
            assert_eq!(decoded.meta.store_size as usize, input.len());
            assert_ne!(decoded.meta.store_size, message.meta.store_size);
            assert_eq!(decoded.meta.born_host, message.meta.born_host);
            assert_eq!(decoded.meta.store_host, message.meta.store_host);
            assert_eq!(decoded.offset_msg_id(), message.offset_msg_id());
            assert_eq!(decoded.body, message.body);
            assert_eq!(decoded.properties.get("afterRead"), Some("new"));
        }
    }
}

#[test]
fn writer_preserves_wire_compression_and_rejects_unencodable_records_before_appending() {
    let compressed = CompressionType::Zlib.try_compression(b"real payload").unwrap();
    let input = frame(
        b"T",
        &compressed,
        MessageSysFlag::COMPRESSED_FLAG | MessageSysFlag::COMPRESSION_ZLIB_TYPE,
        0,
    );
    let mut message = decode_batch(&input).unwrap().remove(0);
    let mut output = BytesMut::new();
    encode_frame(&message, &mut output).unwrap();
    assert_eq!(output.as_ref(), input.as_ref());
    let verified = FrameView::parse(&output.freeze())
        .unwrap()
        .materialize(ReadPolicy {
            read_body: true,
            decompress_body: true,
            check_crc: true,
        })
        .unwrap();
    assert_eq!(verified.body.as_deref(), Some(b"real payload".as_slice()));

    let mut output = BytesMut::from(b"unchanged".as_slice());
    message.body = None;
    assert!(encode_frame(&message, &mut output).is_err());
    message.body = Some(Bytes::new());
    message.topic = "x".repeat(i16::MAX as usize + 1).into();
    assert!(encode_frame(&message, &mut output).is_err());
    message.topic = "T".into();
    message.properties.set("large", &"x".repeat(i16::MAX as usize)).unwrap();
    assert!(encode_frame(&message, &mut output).is_err());
    assert_eq!(output.as_ref(), b"unchanged");
}
