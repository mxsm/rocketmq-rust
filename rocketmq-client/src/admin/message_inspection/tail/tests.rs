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

use bytes::{Bytes, BytesMut};
use rocketmq_model::message::{StoreMeta, StoredMessage, SysFlag};
use rocketmq_protocol::message::frame::encode_frame;

use super::*;

fn queue() -> MessageQueue {
    MessageQueue::from_parts("Orders", "broker-a", 3)
}

fn master() -> SocketAddr {
    "127.0.0.1:10911".parse().unwrap()
}

fn message() -> StoredMessage {
    let mut value = StoredMessage {
        topic: "Orders".into(),
        body: Some(Bytes::from_static(b"sample body")),
        meta: StoreMeta {
            queue_id: 3,
            queue_offset: 37,
            commit_log_offset: 1_200,
            store_timestamp: 1_800_000_000_000,
            store_host: master().into(),
            ..StoreMeta::default()
        },
        ..StoredMessage::default()
    };
    value.properties.set("KEYS", "private-marker").unwrap();
    value
}

fn frame(value: &StoredMessage) -> Bytes {
    let mut bytes = BytesMut::new();
    encode_frame(value, &mut bytes).unwrap();
    bytes.freeze()
}

fn entry(offset: i64, size: i32) -> ConsumeQueueData {
    ConsumeQueueData {
        physic_offset: offset,
        physic_size: size,
        ..Default::default()
    }
}

fn page(entries: Vec<ConsumeQueueData>) -> QueryConsumeQueueResponseBody {
    QueryConsumeQueueResponseBody {
        min_queue_index: 5,
        max_queue_index: 100,
        queue_data: Some(entries),
        ..Default::default()
    }
}

#[test]
fn bounds_are_checked_before_the_queue_index_request() {
    for (start, count) in [(-1, 2), (9, 0), (0, 33), (i64::MAX, 1), (i64::MAX - 5, 6)] {
        assert!(validate(&queue(), start, count).is_err());
    }
    validate(&queue(), 0, 32).unwrap();
}

#[test]
fn validate_the_entire_index_before_any_physical_request() {
    let allowed = vec![entry(50, 128), entry(178, 160)];
    assert_eq!(index(page(allowed.clone()), 37, 2).unwrap().len(), 2);
    for entries in [
        vec![],
        vec![entry(50, 128)],
        vec![entry(50, 128), entry(178, 128), entry(306, 128)],
        vec![entry(50, 128), entry(50, 128)],
        vec![entry(50, 128), entry(177, 128)],
        vec![entry(-50, 128), entry(178, 128)],
        vec![entry(50, 0), entry(178, 128)],
        vec![entry(50, 128), entry(i64::MAX, 1)],
        vec![entry(50, 128), entry(178, MAX_BYTES as i32)],
    ] {
        assert!(index(page(entries), 37, 2).is_err());
    }
    let mut moved = page(allowed.clone());
    moved.min_queue_index = 38;
    assert!(index(moved, 37, 2).is_err());
    let mut short = page(allowed);
    short.max_queue_index = 38;
    assert!(index(short, 37, 2).is_err());
}

#[test]
fn metadata_omits_bodies_and_opt_in_preserves_stored_bytes() {
    for compressed in [false, true] {
        let mut value = message();
        if compressed {
            value.meta.sys_flag = SysFlag::from_bits(MessageSysFlag::COMPRESSED_FLAG);
        }
        let bytes = frame(&value);
        let unit = entry(1_200, bytes.len() as i32);
        let row = project(&bytes, master(), &queue(), 37, &unit, false).unwrap();
        assert_eq!(row.offset, 37);
        assert_eq!(row.stored_at, value.store_timestamp());
        assert_eq!(row.size, unit.physic_size);
        assert_eq!(row.compressed, compressed);
        assert!(row.body.is_none());
        let row = project(&bytes, master(), &queue(), 37, &unit, true).unwrap();
        assert_eq!(row.body.as_deref(), Some(b"sample body".as_slice()));
    }
}

#[test]
fn an_index_entry_never_authorizes_a_different_record() {
    let check = |value: StoredMessage| {
        let bytes = frame(&value);
        let unit = entry(1_200, bytes.len() as i32);
        assert!(project(&bytes, master(), &queue(), 37, &unit, true).is_err());
    };
    let mut value = message();
    value.topic = "Unrelated".into();
    check(value);
    let mut value = message();
    value.meta.queue_id = 2;
    check(value);
    let mut value = message();
    value.meta.queue_offset = 38;
    check(value);
    let mut value = message();
    value.meta.commit_log_offset = 1_201;
    check(value);
    let mut value = message();
    value.meta.store_host = "127.0.0.2:10911".parse::<SocketAddr>().unwrap().into();
    check(value);
    for bit in [MessageSysFlag::INNER_BATCH_FLAG, MessageSysFlag::NEED_UNWRAP_FLAG] {
        let mut value = message();
        value.meta.sys_flag = SysFlag::from_bits(bit);
        check(value);
    }
}

#[test]
fn requested_body_requires_exact_frame_size_and_valid_wire_checksum() {
    let mut bytes = frame(&message()).to_vec();
    let unit = entry(1_200, bytes.len() as i32);
    let check = |bytes: Bytes| project(&bytes, master(), &queue(), 37, &unit, true);
    assert!(check(Bytes::copy_from_slice(&bytes[1..])).is_err());
    bytes[8] ^= 1;
    assert!(check(bytes.into()).is_err());
}
