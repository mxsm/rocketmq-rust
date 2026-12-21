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

use std::io::Read;
use std::io::Write;

use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use flate2::read::ZlibDecoder;
use flate2::write::DeflateEncoder;
use flate2::Compression;
use rocketmq_model::version::RocketMqVersion;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RegisterBrokerBody;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RegisterBrokerDecodeLimits;
use rocketmq_protocol::protocol::body::broker_body::register_broker_body::RouteRegistrationBody;
use rocketmq_protocol::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use rocketmq_protocol::protocol::DataVersion;
use rocketmq_protocol::protocol::RemotingSerializable;

// Apache RocketMQ 5.5.0 RegisterBrokerBody.encode(true), with one topic and one filter server.
const JAVA_550_BODY: &[u8] = &[
    0x78, 0xda, 0x63, 0x60, 0x60, 0xd0, 0xad, 0x56, 0x4a, 0xce, 0x2f, 0xcd, 0x2b, 0x49, 0x2d, 0x52, 0xb2, 0x32, 0xd7,
    0x51, 0x2a, 0x2e, 0x49, 0x2c, 0x49, 0x0d, 0x4b, 0x2d, 0x2a, 0xce, 0xcc, 0xcf, 0x53, 0xb2, 0x32, 0xd0, 0x51, 0x2a,
    0xc9, 0xcc, 0x4d, 0x05, 0x0a, 0xe6, 0x16, 0x28, 0x59, 0x99, 0x18, 0xd5, 0x32, 0x30, 0x30, 0x30, 0x02, 0xb1, 0x82,
    0x57, 0x62, 0x59, 0xa2, 0xa9, 0xa9, 0x41, 0x48, 0x7e, 0x41, 0x66, 0xb2, 0x82, 0x91, 0x82, 0xb1, 0x82, 0x99, 0x42,
    0xb0, 0xa7, 0x9f, 0xbb, 0x8f, 0x6b, 0x7c, 0x88, 0xa3, 0xbb, 0x42, 0x35, 0x48, 0x9d, 0x40, 0xb4, 0x52, 0x5a, 0x66,
    0x0e, 0xd0, 0x5c, 0x2b, 0x43, 0x23, 0x03, 0x03, 0x03, 0xa5, 0x58, 0xa0, 0x18, 0x03, 0x00, 0x1a, 0x5a, 0x1d, 0xcb,
];

fn data_version_bytes() -> Vec<u8> {
    DataVersion::default()
        .encode()
        .expect("default DataVersion should encode")
}

fn payload_with_data_version() -> BytesMut {
    let data_version = data_version_bytes();
    let mut payload = BytesMut::new();
    payload.put_i32(i32::try_from(data_version.len()).expect("test DataVersion length should fit i32"));
    payload.extend_from_slice(&data_version);
    payload
}

fn compress(payload: &[u8]) -> Bytes {
    let mut encoder = DeflateEncoder::new(Vec::new(), Compression::fast());
    encoder.write_all(payload).expect("test payload should compress");
    Bytes::from(encoder.finish().expect("test compressor should finish"))
}

fn decode_compressed(payload: &[u8], limits: RegisterBrokerDecodeLimits) -> rocketmq_error::Result<RegisterBrokerBody> {
    RegisterBrokerBody::decode_with_limits(&compress(payload), true, RocketMqVersion::V5_0_0, limits)
}

#[test]
fn rejects_wire_body_over_limit() {
    let limits = RegisterBrokerDecodeLimits {
        max_wire_bytes: 3,
        ..RegisterBrokerDecodeLimits::default()
    };

    let result = RegisterBrokerBody::decode_with_limits(
        &Bytes::from_static(br#"{"topicConfigSerializeWrapper":{}}"#),
        false,
        RocketMqVersion::V4_9_4,
        limits,
    );

    assert!(result.is_err());
}

#[test]
fn rejects_negative_data_version_length() {
    let mut payload = BytesMut::new();
    payload.put_i32(-1);

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}

#[test]
fn rejects_negative_topic_count() {
    let mut payload = payload_with_data_version();
    payload.put_i32(-1);

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}

#[test]
fn rejects_truncated_topic_entry() {
    let mut payload = payload_with_data_version();
    payload.put_i32(1);
    payload.put_i32(16);
    payload.extend_from_slice(b"short");

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}

#[test]
fn rejects_topic_entry_that_cannot_be_decoded() {
    let mut payload = payload_with_data_version();
    payload.put_i32(1);
    payload.put_i32(3);
    payload.extend_from_slice(b"bad");

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}

#[test]
fn rejects_invalid_filter_server_json() {
    let mut payload = payload_with_data_version();
    payload.put_i32(0);
    payload.put_i32(5);
    payload.extend_from_slice(b"nope!");

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}

#[test]
fn rejects_negative_mapping_count_before_reserve() {
    let mut payload = payload_with_data_version();
    payload.put_i32(0);
    payload.put_i32(2);
    payload.extend_from_slice(b"[]");
    payload.put_i32(-1);

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}

#[test]
fn rejects_mapping_count_over_limit() {
    let mut payload = payload_with_data_version();
    payload.put_i32(0);
    payload.put_i32(2);
    payload.extend_from_slice(b"[]");
    payload.put_i32(2);
    let limits = RegisterBrokerDecodeLimits {
        max_mapping_count: 1,
        ..RegisterBrokerDecodeLimits::default()
    };

    assert!(decode_compressed(&payload, limits).is_err());
}

#[test]
fn rejects_decompressed_body_over_limit_while_reading() {
    let payload = vec![0_u8; 1_024];
    let limits = RegisterBrokerDecodeLimits {
        max_decompressed_bytes: 32,
        ..RegisterBrokerDecodeLimits::default()
    };

    assert!(decode_compressed(&payload, limits).is_err());
}

#[test]
fn rejects_non_compressed_topic_count_over_limit() {
    let mut wrapper = TopicConfigAndMappingSerializeWrapper::default();
    wrapper
        .topic_config_serialize_wrapper
        .topic_config_table
        .insert("TopicA".into(), rocketmq_model::topic::TopicConfig::default());
    let body = RegisterBrokerBody::new(wrapper, Vec::new());
    let encoded = Bytes::from(body.encode(false));
    let limits = RegisterBrokerDecodeLimits {
        max_topic_count: 0,
        ..RegisterBrokerDecodeLimits::default()
    };

    let result = RegisterBrokerBody::decode_with_limits(&encoded, false, RocketMqVersion::V5_0_0, limits);

    assert!(result.is_err());
}

#[test]
fn accepts_valid_compressed_registration() {
    let body = RegisterBrokerBody::new(
        TopicConfigAndMappingSerializeWrapper::default(),
        vec!["127.0.0.1:12000".into()],
    );
    let encoded = Bytes::from(body.encode(true));

    let decoded = RegisterBrokerBody::decode_with_limits(
        &encoded,
        true,
        RocketMqVersion::V5_0_0,
        RegisterBrokerDecodeLimits::default(),
    )
    .expect("valid compressed registration should decode");

    assert_eq!(decoded.filter_server_list, body.filter_server_list);
}

#[test]
fn accepts_java_static_queue_ids_in_json_registration() {
    let wire = Bytes::from_static(
        br#"{
            "filterServerList":[],
            "topicConfigSerializeWrapper":{
                "dataVersion":{"counter":1,"stateVersion":0,"timestamp":42},
                "mappingDataVersion":{"counter":2,"stateVersion":0,"timestamp":42},
                "topicConfigTable":{},"topicQueueMappingDetailMap":{},
                "topicQueueMappingInfoMap":{"Orders":{"topic":"Orders","bname":"broker-a",
                    "totalQueues":4,"epoch":7,"dirty":false,"currIdMap":{3:1}}}
            }
        }"#,
    );
    assert_java_static_mapping(&wire, false);
}

#[test]
fn accepts_java_static_queue_ids_in_compressed_registration() {
    let mapping = br#"{"topic":"Orders","bname":"broker-a","totalQueues":4,"epoch":7,"dirty":false,"currIdMap":{3:1}}"#;
    let mut payload = payload_with_data_version();
    payload.put_i32(0);
    payload.put_i32(2);
    payload.extend_from_slice(b"[]");
    payload.put_i32(1);
    payload.put_i32(i32::try_from(mapping.len()).unwrap());
    payload.extend_from_slice(mapping);
    assert_java_static_mapping(&compress(&payload), true);
}

fn assert_java_static_mapping(wire: &Bytes, compressed: bool) {
    let version = RocketMqVersion::V5_5_1;
    let routes = RouteRegistrationBody::decode_with_limits(wire, compressed, version, Default::default()).unwrap();
    let full = RegisterBrokerBody::decode(wire, compressed, version).unwrap();
    let mappings = routes.topic_config_serialize_wrapper().topic_queue_mapping_info_map();
    assert_eq!(mappings["Orders"].curr_id_map.as_ref().unwrap()[&3], 1);
    assert_eq!(
        mappings,
        full.topic_config_serialize_wrapper().topic_queue_mapping_info_map()
    );
}

#[test]
fn exchanges_java_zlib_registrations_and_reads_legacy_raw_deflate() {
    let java = RegisterBrokerBody::decode(&Bytes::from_static(JAVA_550_BODY), true, RocketMqVersion::V5_5_0).unwrap();
    let mut payload = Vec::new();
    ZlibDecoder::new(java.encode(true).as_slice())
        .read_to_end(&mut payload)
        .unwrap();
    let legacy = RegisterBrokerBody::decode(&compress(&payload), true, RocketMqVersion::V5_5_0).unwrap();

    for body in [java, legacy] {
        let config = body.topic_config_serialize_wrapper.topic_config_serialize_wrapper();
        assert_eq!(config.data_version().counter(), 7);
        assert_eq!(config.data_version().timestamp(), 42);
        assert_eq!(config.topic_config_table().len(), 1);
        let topic = &config.topic_config_table()["Java550Topic"];
        assert_eq!((topic.read_queue_nums, topic.write_queue_nums, topic.perm), (2, 3, 6));
        assert_eq!(body.filter_server_list[0].as_str(), "filter:12000");
    }
}

#[test]
fn java_zlib_registrations_require_the_flag_and_obey_the_inflation_limit() {
    let wire = Bytes::from_static(JAVA_550_BODY);
    let limits = RegisterBrokerDecodeLimits {
        max_decompressed_bytes: 32,
        ..RegisterBrokerDecodeLimits::default()
    };
    let mut corrupt = JAVA_550_BODY.to_vec();
    *corrupt.last_mut().unwrap() ^= 1;

    for result in [
        RegisterBrokerBody::decode(&wire, false, RocketMqVersion::V5_5_0),
        RegisterBrokerBody::decode_with_limits(&wire, true, RocketMqVersion::V5_5_0, limits),
        RegisterBrokerBody::decode(&Bytes::from(corrupt), true, RocketMqVersion::V5_5_0),
    ] {
        assert_eq!(result.unwrap_err().code(), rocketmq_error::PROTOCOL_BODY_INVALID.code());
    }
}

#[test]
fn rejects_trailing_bytes_for_current_broker_format() {
    let mut payload = payload_with_data_version();
    payload.put_i32(0);
    payload.put_i32(2);
    payload.extend_from_slice(b"[]");
    payload.put_i32(0);
    payload.put_u8(1);

    assert!(decode_compressed(&payload, RegisterBrokerDecodeLimits::default()).is_err());
}
