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

use std::fmt::Write;
use std::hint::black_box;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use cheetah_string::CheetahString;
use cheetah_string::CheetahText;
use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use rocketmq_model::common::hasher::string_hasher::JavaStringHasher;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::Properties;
use rocketmq_model::message::UniqIdGenerator;
use rocketmq_model::message::{HostAddr, StoreMeta, StoredMessage};
use rocketmq_protocol::common::message::message_decoder;
use rocketmq_protocol::message::frame::ReadPolicy;
use rocketmq_protocol::message::frame::{decode_batch_with_policy, FrameHeader};

const USER_PROPERTIES: [(&str, &str); 4] = [
    ("bizType", "order"),
    ("tenant", "t-001"),
    ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    ("region-hint", "cn-east"),
];

const LOOKUP_KEYS: [&str; 6] = [
    "TAGS",
    "KEYS",
    "UNIQ_KEY",
    "DELAY",
    "TIMER_DELIVER_MS",
    "INNER_MULTI_DISPATCH",
];

fn outgoing(body: Bytes, user_properties: &[(&str, &str)]) -> Message {
    let mut builder = Message::builder()
        .topic("TopicTest")
        .tags("TagA")
        .key("order-1001")
        .body(body);
    for &(key, value) in user_properties {
        builder = builder.raw_property(key, value).unwrap();
    }
    let mut message = builder.build().unwrap();
    message.ensure_client_id().unwrap();
    message
}

fn producer(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_model");
    let body = Bytes::from(vec![7; 1024]);
    for user_count in [0, 4] {
        group.bench_function(BenchmarkId::new("producer_build_encode", 4 + user_count), |b| {
            b.iter(|| {
                let mut message = outgoing(body.clone(), &USER_PROPERTIES[..user_count]);
                let transaction = message
                    .property(MessageConst::PROPERTY_TRANSACTION_PREPARED)
                    .and_then(|value| value.parse::<bool>().ok())
                    .unwrap_or(false);
                let encoded = message.properties_mut().freeze().unwrap();
                black_box((transaction, encoded, message));
            });
        });
    }

    let batch_body = Bytes::from(vec![7; 256]);
    let mut buffer = BytesMut::with_capacity(64 * 1024);
    group.bench_function(BenchmarkId::new("producer_batch_32", "encode"), |b| {
        b.iter(|| {
            let messages: Vec<_> = (0..32).map(|_| outgoing(batch_body.clone(), &[])).collect();
            buffer.clear();
            for message in &messages {
                message_decoder::encode_message_into(message, &mut buffer).unwrap();
            }
            black_box((&buffer, messages));
        });
    });
    group.bench_function(BenchmarkId::new("uniq_id", "generate"), |b| {
        b.iter(UniqIdGenerator::next_id);
    });
}

fn consumer_frames() -> Bytes {
    let mut frames = BytesMut::new();
    let body = Bytes::from(vec![7; 1024]);
    for index in 0..32 {
        let mut message = StoredMessage {
            topic: "TopicTest".into(),
            body: Some(body.clone()),
            properties: Properties::new(),
            meta: StoreMeta {
                queue_id: 3,
                queue_offset: 1000 + index,
                commit_log_offset: (1 << 30) | (index * 1200),
                born_timestamp: 1_700_000_000_000,
                store_timestamp: 1_700_000_000_005,
                born_host: HostAddr::V4([10, 0, 0, 8], 53211),
                store_host: HostAddr::V4([10, 0, 0, 9], 10911),
                ..Default::default()
            },
        };
        for (key, value) in [
            ("TAGS", "TagA"),
            ("KEYS", "order-1001"),
            ("MSG_REGION", "DefaultRegion"),
            ("TRACE_ON", "true"),
            ("CLUSTER", "DefaultCluster"),
        ] {
            message.properties.set(key, value).unwrap();
        }
        message
            .properties
            .set("UNIQ_KEY", UniqIdGenerator::next_id().as_str())
            .unwrap();
        // The original Pull fixture carries a zero CRC and the timed read policy skips CRC.
        let mut header = FrameHeader::new(MessageVersion::V1, message.topic.as_bytes(), &message.meta).unwrap();
        header
            .write(
                &mut frames,
                &body,
                0,
                message.meta.flag,
                message.properties.encoded_len(),
            )
            .unwrap();
        message.properties.encode_into(&mut frames);
    }
    frames.freeze()
}

fn consumer(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_model");
    let frames = consumer_frames();
    let policy = ReadPolicy {
        read_body: true,
        decompress_body: true,
        check_crc: false,
    };
    assert_eq!(decode_batch_with_policy(&frames, policy).unwrap().len(), 32);
    for (offset_id, name) in [(false, "tags_client_id"), (true, "with_offset_id")] {
        for group_id in ["consumer_decode_32", "consumer_decode_32_v2"] {
            group.bench_function(BenchmarkId::new(group_id, name), |b| {
                b.iter(|| {
                    let messages = decode_batch_with_policy(&frames, policy).unwrap();
                    let mut length = 0;
                    for message in &messages {
                        length += message.properties.get(MessageConst::PROPERTY_TAGS).map_or(0, str::len);
                        length += message.client_msg_id().as_str().len();
                        if offset_id {
                            // Keep the requested hexadecimal text observable even when the ID width is known.
                            length += black_box(message.offset_msg_id().as_str()).len();
                        }
                    }
                    black_box((length, messages));
                });
            });
        }
    }
}

fn stored_properties(count: usize) -> Bytes {
    let id = UniqIdGenerator::next_id();
    let mut text = format!(
        "TAGS\u{1}TagA\u{2}KEYS\u{1}order-1001\u{2}WAIT\u{1}true\u{2}UNIQ_KEY\u{1}{id}\u{2}MSG_REGION\u{1}DefaultRegion\u{2}TRACE_ON\u{1}true\u{2}CLUSTER\u{1}DefaultCluster\u{2}"
    );
    for index in 7..count {
        write!(text, "userKey{index:02}\u{1}value-{index}\u{2}").unwrap();
    }
    Bytes::from(text)
}

fn iteration_frame(count: usize) -> Bytes {
    let mut text = String::new();
    for index in 0..count {
        write!(text, "key{index:02}\u{1}value-{index}\u{2}").unwrap();
    }
    Bytes::from(text)
}

fn request_header(user_properties: usize) -> CheetahString {
    let mut header = String::new();
    let mut add = |name: &str, value: &str| {
        header.push_str(name);
        header.push(message_decoder::NAME_VALUE_SEPARATOR);
        header.push_str(value);
        header.push(message_decoder::PROPERTY_SEPARATOR);
    };
    add(MessageConst::PROPERTY_TAGS, "TagA");
    add(MessageConst::PROPERTY_KEYS, "order-1001");
    add(MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "true");
    add(
        MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX,
        UniqIdGenerator::next_id().as_str(),
    );
    for &(name, value) in USER_PROPERTIES.iter().take(user_properties) {
        add(name, value);
    }
    for index in USER_PROPERTIES.len()..user_properties {
        add(&format!("userKey{index:02}"), &format!("value-{index}"));
    }
    CheetahString::from_string(header)
}

fn is_broker_reserved_property(name: &str) -> bool {
    matches!(
        name,
        MessageConst::PROPERTY_POP_CK
            | MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS
            | MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN
            | MessageConst::PROPERTY_TIMER_ID
            | MessageConst::PROPERTY_TIMER_OWNER_EPOCH
            | MessageConst::PROPERTY_TIMER_LANE
            | MessageConst::PROPERTY_TIMER_GENERATION
            | MessageConst::TIMER_ENGINE_TYPE
            | MessageConst::PROPERTY_TIMER_FORMAT_VERSION
            | MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT
    )
}

fn read_properties(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    iterate: &str,
    lookup: &str,
) {
    for count in [8, 64] {
        let frame = iteration_frame(count);
        group.bench_function(BenchmarkId::new(iterate, count), |b| {
            b.iter(|| {
                let text = CheetahText::try_from_bytes(frame.clone()).unwrap();
                let properties = Properties::from_frame(text).unwrap();
                let length: usize = properties.iter().map(|(key, value)| key.len() + value.len()).sum();
                black_box((length, properties));
            });
        });
    }
    for count in [8, 36] {
        let frame = stored_properties(count);
        group.bench_function(BenchmarkId::new(lookup, count), |b| {
            b.iter(|| {
                let text = CheetahText::try_from_bytes(frame.clone()).unwrap();
                let properties = Properties::from_frame(text).unwrap();
                let length: usize = LOOKUP_KEYS
                    .iter()
                    .map(|key| properties.get(key).map_or(0, str::len))
                    .sum();
                black_box((length, properties));
            });
        });
    }
}

fn properties(c: &mut Criterion) {
    let mut original = c.benchmark_group("message_model");
    read_properties(&mut original, "properties_iterate", "properties_lookup_6");
    original.finish();
    let mut group = c.benchmark_group("message_model/properties_v2");
    read_properties(&mut group, "iterate", "lookup_6");
    for user_count in [0, 4, 32, 64] {
        let header = request_header(user_count);
        let mut frame = BytesMut::with_capacity(4096);
        group.bench_function(BenchmarkId::new("broker_receive", user_count + 4), |b| {
            b.iter(|| {
                let mut properties = Properties::from_text(header.clone()).unwrap();
                properties.remove_base_where(is_broker_reserved_property);
                properties
                    .set(MessageConst::PROPERTY_MSG_REGION, "DefaultRegion")
                    .unwrap();
                properties.set(MessageConst::PROPERTY_TRACE_SWITCH, "true").unwrap();
                let create_id = properties
                    .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                    .is_none_or(str::is_empty);
                let transaction = properties
                    .get(MessageConst::PROPERTY_TRANSACTION_PREPARED)
                    .is_some_and(|s| s.parse().unwrap_or(false));
                let tags_code = i64::from(JavaStringHasher::hash_str(
                    properties.get(MessageConst::PROPERTY_TAGS).unwrap_or_default(),
                ));
                properties
                    .set(MessageConst::PROPERTY_CLUSTER, "DefaultCluster")
                    .unwrap();
                frame.clear();
                frame.put_u16(properties.encoded_len() as u16);
                properties.encode_into(&mut frame);
                black_box((create_id, transaction, tags_code, &frame, properties));
            });
        });
    }
}

criterion_group!(benches, producer, consumer, properties);
criterion_main!(benches);
