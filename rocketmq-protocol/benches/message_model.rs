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
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::common::message::message_ext::MessageExt;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::message_property::MessageProperties;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_model::message::Properties;
use rocketmq_protocol::common::message::message_decoder;
use rocketmq_protocol::message::frame::decode_batch_with_policy;
use rocketmq_protocol::message::frame::ReadPolicy;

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
    MessageClientIDSetter::set_uniq_id(&mut message);
    message
}

fn producer(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_model");
    let body = Bytes::from(vec![7; 1024]);
    for user_count in [0, 4] {
        group.bench_function(BenchmarkId::new("producer_build_encode", 4 + user_count), |b| {
            b.iter(|| {
                let message = outgoing(body.clone(), &USER_PROPERTIES[..user_count]);
                let transaction = message
                    .property_ref(&CheetahString::from_static_str(
                        MessageConst::PROPERTY_TRANSACTION_PREPARED,
                    ))
                    .and_then(|value| value.parse::<bool>().ok())
                    .unwrap_or(false);
                let encoded = message.properties().as_wire().unwrap().to_wire_string();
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
        b.iter(MessageClientIDSetter::create_uniq_id_cheetah);
    });
}

fn consumer_frames() -> Bytes {
    let mut frames = BytesMut::new();
    let body = Bytes::from(vec![7; 1024]);
    for index in 0..32 {
        let mut message = MessageExt::default();
        message.set_topic(CheetahString::from_static_str("TopicTest"));
        message.set_body(body.clone());
        message.set_queue_id(3);
        message.set_queue_offset(1000 + index);
        message.set_commit_log_offset((1 << 30) | (index * 1200));
        message.set_born_timestamp(1_700_000_000_000);
        message.set_store_timestamp(1_700_000_000_005);
        message.set_born_host(([10, 0, 0, 8], 53211).into());
        message.set_store_host(([10, 0, 0, 9], 10911).into());
        for (key, value) in [
            ("TAGS", "TagA"),
            ("KEYS", "order-1001"),
            ("MSG_REGION", "DefaultRegion"),
            ("TRACE_ON", "true"),
            ("CLUSTER", "DefaultCluster"),
        ] {
            message.put_property(
                CheetahString::from_static_str(key),
                CheetahString::from_static_str(value),
            );
        }
        message.put_property(
            CheetahString::from_static_str("UNIQ_KEY"),
            MessageClientIDSetter::create_uniq_id_cheetah(),
        );
        frames.put(message_decoder::encode(&message, false).unwrap());
    }
    frames.freeze()
}

fn consumer(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_model");
    let frames = consumer_frames();
    let decoded = message_decoder::decode_client_batch(&mut frames.clone(), true, true);
    assert_eq!(decoded.len(), 32);
    let policy = ReadPolicy {
        read_body: true,
        decompress_body: true,
        check_crc: false,
    };
    assert_eq!(decode_batch_with_policy(&frames, policy).unwrap().len(), decoded.len());
    for (offset_id, name) in [(false, "tags_client_id"), (true, "with_offset_id")] {
        group.bench_function(BenchmarkId::new("consumer_decode_32", name), |b| {
            b.iter(|| {
                let messages = message_decoder::decode_client_batch(&mut frames.clone(), true, true);
                let mut length = 0;
                for message in &messages {
                    let properties = message.message.properties();
                    length += properties.tags().map_or(0, str::len);
                    length += properties
                        .unique_client_msg_id()
                        .unwrap_or(message.msg_id().as_str())
                        .len();
                    if offset_id {
                        length += message.msg_id().len();
                    }
                }
                black_box((length, messages));
            });
        });
        group.bench_function(BenchmarkId::new("consumer_decode_32_v2", name), |b| {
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

fn stored_properties(count: usize) -> Bytes {
    let id = MessageClientIDSetter::create_uniq_id();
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

fn properties(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_model");
    for count in [8, 64] {
        let frame = iteration_frame(count);
        group.bench_function(BenchmarkId::new("properties_iterate", count), |b| {
            b.iter(|| {
                let properties = MessageProperties::from_frame_bytes(frame.clone());
                let length: usize = properties.iter().map(|(key, value)| key.len() + value.len()).sum();
                black_box((length, properties));
            });
        });
    }

    for count in [8, 36] {
        let frame = stored_properties(count);
        group.bench_function(BenchmarkId::new("properties_lookup_6", count), |b| {
            b.iter(|| {
                let properties = MessageProperties::from_frame_bytes(frame.clone());
                let length: usize = LOOKUP_KEYS
                    .iter()
                    .map(|key| properties.get_str(key).map_or(0, str::len))
                    .sum();
                black_box((length, properties));
            });
        });
    }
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
        &MessageClientIDSetter::create_uniq_id(),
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

fn properties_v2(c: &mut Criterion) {
    let mut group = c.benchmark_group("message_model/properties_v2");
    for count in [8, 64] {
        let frame = iteration_frame(count);
        group.bench_function(BenchmarkId::new("iterate", count), |b| {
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
        group.bench_function(BenchmarkId::new("lookup_6", count), |b| {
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
                let tags_code = MessageExtBrokerInner::tags_string_to_tags_code(
                    properties.get(MessageConst::PROPERTY_TAGS).unwrap_or_default(),
                );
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

criterion_group!(benches, producer, consumer, properties, properties_v2);
criterion_main!(benches);
