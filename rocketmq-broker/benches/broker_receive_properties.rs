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

//! Property handling in `SendMessageProcessor::process_send_message` and `send_message`
//! for a single send without hooks, through writing the store frame's property field.
//! Keep the timed path and reserved keys in sync when the Broker receive path changes.

use std::hint::black_box;

use bytes::BufMut;
use bytes::BytesMut;
use cheetah_string::CheetahString;
use criterion::criterion_group;
use criterion::criterion_main;
use criterion::BenchmarkId;
use criterion::Criterion;
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::message::MessageTrait;
use rocketmq_protocol::common::message::message_decoder::message_properties_to_string;
use rocketmq_protocol::common::message::message_decoder::string_to_message_properties_with_additional;
use rocketmq_protocol::common::message::message_decoder::NAME_VALUE_SEPARATOR;
use rocketmq_protocol::common::message::message_decoder::PROPERTY_SEPARATOR;

const USER_PROPERTIES: [(&str, &str); 4] = [
    ("bizType", "order"),
    ("tenant", "t-001"),
    ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    ("region-hint", "cn-east"),
];

fn request_header(user_properties: usize) -> CheetahString {
    let mut header = String::new();
    let mut add = |name: &str, value: &str| {
        header.push_str(name);
        header.push(NAME_VALUE_SEPARATOR);
        header.push_str(value);
        header.push(PROPERTY_SEPARATOR);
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

fn receive(header: &CheetahString, region: &CheetahString, cluster: &CheetahString, frame: &mut BytesMut) {
    let mut properties = string_to_message_properties_with_additional(Some(header), 2);
    properties.reserve(2);
    properties.insert(
        CheetahString::from_static_str(MessageConst::PROPERTY_MSG_REGION),
        region.clone(),
    );
    properties.insert(
        CheetahString::from_static_str(MessageConst::PROPERTY_TRACE_SWITCH),
        CheetahString::from_static_str("true"),
    );
    properties.retain(|name, _| !is_broker_reserved_property(name.as_str()));

    let create_uniq_key = properties
        .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .is_none_or(|value| value.is_empty());
    let transactional = properties
        .get(MessageConst::PROPERTY_TRANSACTION_PREPARED)
        .is_some_and(|value| value.parse().unwrap_or(false));
    let mut inner = MessageExtBrokerInner::default();
    inner.message_ext_inner.message.set_properties(properties);
    inner.tags_code = MessageExtBrokerInner::tags_string_to_tags_code(inner.tags().unwrap_or_default().as_str());
    let properties = inner.message_ext_inner.message.properties_mut().as_map_mut();
    properties.insert(
        CheetahString::from_static_str(MessageConst::PROPERTY_CLUSTER),
        cluster.clone(),
    );
    inner.properties_string = message_properties_to_string(properties);

    frame.clear();
    frame.put_u16(inner.properties_string.len() as u16);
    frame.put_slice(inner.properties_string.as_bytes());
    black_box((create_uniq_key, transactional, frame.as_ref(), inner));
}

fn broker_receive_properties(c: &mut Criterion) {
    let mut group = c.benchmark_group("broker_receive_properties");
    let region = CheetahString::from_slice("DefaultRegion");
    let cluster = CheetahString::from_slice("DefaultCluster");
    for user_properties in [0, 4, 32, 64] {
        let header = request_header(user_properties);
        let mut frame = BytesMut::with_capacity(4096);
        group.bench_with_input(BenchmarkId::new("header", user_properties + 4), &header, |b, header| {
            b.iter(|| receive(black_box(header), &region, &cluster, &mut frame));
        });
    }
    group.finish();
}

criterion_group!(benches, broker_receive_properties);
criterion_main!(benches);
