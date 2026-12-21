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

use std::collections::HashMap;
use std::io::prelude::*;

use bytes::Buf;
use bytes::BufMut;
use bytes::Bytes;
use bytes::BytesMut;
use cheetah_string::CheetahString;
use flate2::read::ZlibDecoder;
use flate2::write::ZlibEncoder;
use flate2::Compression;
use flate2::Decompress;
use rocketmq_model::topic::TopicConfig;
use rocketmq_model::version::RocketMqVersion;
use serde::Deserialize;
use serde::Serialize;

use crate::protocol::body::topic_info_wrapper::topic_config_wrapper::BrokerTopicConfigAndMapping;
use crate::protocol::body::topic_info_wrapper::topic_config_wrapper::RegistrationQueueConfig;
#[cfg(test)]
use crate::protocol::body::topic_info_wrapper::topic_config_wrapper::TopicConfigAndMappingSerializeWrapper;
use crate::protocol::fastjson::decode_with_numeric_keys;
use crate::protocol::fastjson::quote_unquoted_numeric_object_keys;
use crate::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
use crate::protocol::DataVersion;
use crate::protocol::RemotingDeserializable;
use crate::protocol::RemotingSerializable;

macro_rules! error { ($($tokens:tt)*) => { let _ = format_args!($($tokens)*); }; }
macro_rules! debug { ($($tokens:tt)*) => { let _ = format_args!($($tokens)*); }; }

mod route_registration_json;

mod representation {
    use super::*;

    #[derive(Debug, Serialize, Deserialize, Clone, Default)]
    #[serde(bound(deserialize = "T: Deserialize<'de>"))]
    pub struct RegisterBrokerBody<T> {
        #[serde(rename = "topicConfigSerializeWrapper")]
        pub topic_config_serialize_wrapper: BrokerTopicConfigAndMapping<T>,
        #[serde(rename = "filterServerList")]
        pub filter_server_list: Vec<CheetahString>,
    }
}

use representation::RegisterBrokerBody as BrokerRegistrationBody;

/// Complete registration body exchanged by Brokers and NameServers.
pub type RegisterBrokerBody = BrokerRegistrationBody<TopicConfig>;
/// Validated registration retaining the topic properties needed to publish routes.
pub type RouteRegistrationBody = BrokerRegistrationBody<RegistrationQueueConfig>;

/// Resource limits applied while decoding a broker registration body.
///
/// The defaults retain compatibility with large RocketMQ deployments while
/// bounding allocations before data supplied by the peer is trusted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RegisterBrokerDecodeLimits {
    pub max_wire_bytes: usize,
    pub max_decompressed_bytes: usize,
    pub max_topic_count: usize,
    pub max_mapping_count: usize,
    pub max_filter_server_count: usize,
    pub max_single_entry_bytes: usize,
}

impl Default for RegisterBrokerDecodeLimits {
    fn default() -> Self {
        Self {
            max_wire_bytes: 16 * 1024 * 1024,
            max_decompressed_bytes: 64 * 1024 * 1024,
            max_topic_count: 100_000,
            max_mapping_count: 100_000,
            max_filter_server_count: 10_000,
            max_single_entry_bytes: 1024 * 1024,
        }
    }
}

impl<T> BrokerRegistrationBody<T> {
    pub fn new(
        topic_config_serialize_wrapper: BrokerTopicConfigAndMapping<T>,
        filter_server_list: Vec<CheetahString>,
    ) -> Self {
        Self {
            topic_config_serialize_wrapper,
            filter_server_list,
        }
    }

    pub fn topic_config_serialize_wrapper(&self) -> &BrokerTopicConfigAndMapping<T> {
        &self.topic_config_serialize_wrapper
    }

    pub fn filter_server_list(&self) -> &Vec<CheetahString> {
        &self.filter_server_list
    }
}

impl RegisterBrokerBody {
    pub fn encode(&self, compress: bool) -> Vec<u8> {
        // Fast path: non-compressed data
        if !compress {
            return <Self as RemotingSerializable>::encode(self).unwrap_or_else(|e| {
                error!("Failed to encode RegisterBrokerBody: {:?}", e);
                Vec::new()
            });
        }

        // Get DataVersion from topic_config_serialize_wrapper (align with Java)
        let data_version = &self
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .data_version;

        // Encode DataVersion
        let data_version_buffer = match data_version.encode() {
            Ok(buf) => buf,
            Err(e) => {
                error!("Failed to encode DataVersion: {:?}", e);
                return Vec::new();
            }
        };

        // Get topic config table reference (avoid clone for better performance)
        let topic_config_table = &self
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;

        // Pre-calculate buffer size estimation for better performance
        let estimated_size = data_version_buffer.len()
            + topic_config_table.len() * 128  // estimate 128 bytes per topic config
            + 1024; // buffer for other data
        let mut bytes_mut = BytesMut::with_capacity(estimated_size);

        // Write DataVersion length and data
        bytes_mut.put_i32(data_version_buffer.len() as i32);
        bytes_mut.put(data_version_buffer.as_slice());

        // Write topic config number
        let topic_number = topic_config_table.len();
        bytes_mut.put_i32(topic_number as i32);

        // Write topic configs one by one.
        for topic_config in topic_config_table.values() {
            let topic_config_str = topic_config.encode();
            let topic_config_bytes = topic_config_str.as_bytes();
            bytes_mut.put_i32(topic_config_bytes.len() as i32);
            bytes_mut.put(topic_config_bytes);
        }

        // Serialize filter server list to JSON (align with Java)
        let filter_server_list_json = match serde_json::to_string(&self.filter_server_list) {
            Ok(json) => json,
            Err(e) => {
                error!("Failed to serialize filter server list: {:?}", e);
                String::from("[]")
            }
        };
        let filter_server_list_bytes = filter_server_list_json.as_bytes();

        // Write filter server list JSON length
        bytes_mut.put_i32(filter_server_list_bytes.len() as i32);
        // Write filter server list JSON
        bytes_mut.put(filter_server_list_bytes);

        // Write topic queue mapping info (align with Java: handle null case)
        let topic_queue_mapping_info_map = &self.topic_config_serialize_wrapper.topic_queue_mapping_info_map;

        bytes_mut.put_i32(topic_queue_mapping_info_map.len() as i32);

        for queue_mapping in topic_queue_mapping_info_map.values() {
            match queue_mapping.encode() {
                Ok(mapping_bytes) => {
                    let bytes_slice: &[u8] = mapping_bytes.as_slice();
                    bytes_mut.put_i32(bytes_slice.len() as i32);
                    bytes_mut.put(bytes_slice);
                }
                Err(e) => {
                    error!("Failed to encode TopicQueueMappingInfo: {:?}", e);
                    // Continue encoding other mappings
                }
            }
        }

        let uncompressed_data = bytes_mut.freeze();

        let mut encoder = ZlibEncoder::new(Vec::with_capacity(uncompressed_data.len() / 2), Compression::best());

        match encoder.write_all(uncompressed_data.as_ref()) {
            Ok(_) => {}
            Err(e) => {
                error!("Failed to write data to compressor: {:?}", e);
                return Vec::new();
            }
        }

        let compressed = match encoder.finish() {
            Ok(data) => data,
            Err(e) => {
                error!("Failed to finish compression: {:?}", e);
                return Vec::new();
            }
        };

        compressed
    }
}

impl RegisterBrokerBody {
    pub fn decode(
        bytes: &Bytes,
        compressed: bool,
        broker_version: RocketMqVersion,
    ) -> rocketmq_error::Result<RegisterBrokerBody> {
        Self::decode_with_limits(bytes, compressed, broker_version, RegisterBrokerDecodeLimits::default())
    }

    /// Decodes the full registration and enforces the configured wire, entry, and count limits.
    ///
    /// # Errors
    /// Returns a protocol error when the input is malformed or exceeds a limit.
    pub fn decode_with_limits(
        bytes: &Bytes,
        compressed: bool,
        broker_version: RocketMqVersion,
        limits: RegisterBrokerDecodeLimits,
    ) -> rocketmq_error::Result<Self> {
        Self::decode_registration(bytes, compressed, broker_version, limits, |wire, _| {
            crate::protocol::json_from_slice(wire)
        })
    }
}

impl RouteRegistrationBody {
    /// Validates each complete topic configuration and retains the properties used for routing.
    ///
    /// JSON keeps its outer table keys. A compressed entry obtains its key from its decoded
    /// topic name. Mapping data and filter servers retain their ordinary wire representation.
    ///
    /// # Errors
    /// Returns the same protocol, version-sensitive layout and limit errors as
    /// [`RegisterBrokerBody::decode_with_limits`].
    pub fn decode_with_limits(
        bytes: &Bytes,
        compressed: bool,
        broker_version: RocketMqVersion,
        limits: RegisterBrokerDecodeLimits,
    ) -> rocketmq_error::Result<Self> {
        Self::decode_registration(
            bytes,
            compressed,
            broker_version,
            limits,
            route_registration_json::decode,
        )
    }
}

impl<T: serde::de::DeserializeOwned + From<TopicConfig> + Default> BrokerRegistrationBody<T> {
    fn decode_registration(
        bytes: &Bytes,
        compressed: bool,
        broker_version: RocketMqVersion,
        limits: RegisterBrokerDecodeLimits,
        decode_json: impl Fn(&[u8], usize) -> serde_json::Result<Self>,
    ) -> rocketmq_error::Result<Self> {
        if bytes.len() > limits.max_wire_bytes {
            return Err(invalid_registration(format!(
                "registration body exceeds wire limit: {} > {} bytes",
                bytes.len(),
                limits.max_wire_bytes
            )));
        }

        // Fast path: non-compressed data
        if !compressed {
            // A large topic table holds hundreds of thousands of short strings; checking UTF-8
            // once for the whole body instead of per string is much cheaper.
            // Estimate only, bounded independently of the decoded entry-count limit.
            let hint = (bytes.len() / 192).min(limits.max_topic_count).min(32 * 1024);
            let body = crate::protocol::body::topic_info_wrapper::topic_config_wrapper::with_registration_topic_hint(
                hint,
                || {
                    // Java Fastjson can emit unquoted queue IDs in a static topic's currIdMap.
                    decode_json(bytes, hint).or_else(|error| {
                        std::str::from_utf8(bytes)
                            .ok()
                            .and_then(quote_unquoted_numeric_object_keys)
                            .and_then(|json| decode_json(json.as_bytes(), hint).ok())
                            .ok_or(error)
                    })
                },
            )
            .map_err(|source| {
                error!("Failed to decode RegisterBrokerBody: {:?}", source);
                invalid_registration_source(source)
            })?;
            validate_decoded_body(&body, limits)?;
            return Ok(body);
        }

        // Java uses a zlib wrapper. Earlier Rust Brokers wrote raw DEFLATE blocks.
        let decoder = ZlibDecoder::new_with_decompress(bytes.as_ref(), Decompress::new(has_zlib_header(bytes)));
        let read_limit = u64::try_from(limits.max_decompressed_bytes)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let mut limited_decoder = decoder.take(read_limit);
        let initial_capacity = bytes.len().saturating_mul(2).min(limits.max_decompressed_bytes);
        let mut decompressed = Vec::new();
        decompressed
            .try_reserve(initial_capacity)
            .map_err(invalid_registration_source)?;

        if let Err(source) = limited_decoder.read_to_end(&mut decompressed) {
            error!("Failed to decompress RegisterBrokerBody: {:?}", source);
            return Err(invalid_registration_source(source));
        }
        if decompressed.len() > limits.max_decompressed_bytes {
            return Err(invalid_registration(format!(
                "registration body exceeds decompressed limit: {} > {} bytes",
                decompressed.len(),
                limits.max_decompressed_bytes
            )));
        }

        let mut buf = decompressed.as_slice();

        // 1. Decode DataVersion
        let data_version_bytes = read_entry(&mut buf, "DataVersion", limits.max_single_entry_bytes)?;
        let data_version = DataVersion::decode(data_version_bytes).map_err(|source| {
            error!("Failed to decode DataVersion: {:?}", source);
            invalid_registration_source(source)
        })?;

        // 2. Decode TopicConfig table
        let topic_config_number = read_count(&mut buf, "topic config", limits.max_topic_count)?;
        debug!("{} topic configs to extract", topic_config_number);
        let mut topic_config_table = HashMap::new();
        topic_config_table
            .try_reserve(topic_config_number)
            .map_err(invalid_registration_source)?;

        for i in 0..topic_config_number {
            let topic_config_bytes = read_entry(&mut buf, "topic config", limits.max_single_entry_bytes)?;
            let topic_config_text = std::str::from_utf8(topic_config_bytes).map_err(invalid_registration_source)?;
            let mut topic_config = TopicConfig::default();
            if !topic_config.decode(topic_config_text) {
                return Err(invalid_registration(format!(
                    "topic config {i} has an invalid wire representation"
                )));
            }
            let Some(topic_name) = topic_config.topic_name.clone().filter(|name| !name.is_empty()) else {
                return Err(invalid_registration(format!("topic config {i} has no topic name")));
            };
            topic_config_table.insert(topic_name, T::from(topic_config));
        }

        // 3. Decode filter server list
        let filter_server_list_json = read_entry(&mut buf, "filter server list", limits.max_single_entry_bytes)?;
        let filter_server_list = serde_json::from_slice::<Vec<CheetahString>>(filter_server_list_json)
            .map_err(invalid_registration_source)?;
        if filter_server_list.len() > limits.max_filter_server_count {
            return Err(invalid_registration(format!(
                "filter server count exceeds limit: {} > {}",
                filter_server_list.len(),
                limits.max_filter_server_count
            )));
        }

        // 4. Decode TopicQueueMappingInfo (V5.0.0+)
        let mut topic_queue_mapping_info_map = HashMap::new();
        if broker_version >= RocketMqVersion::V5_0_0 {
            let topic_queue_mapping_num = read_count(&mut buf, "queue mapping", limits.max_mapping_count)?;
            topic_queue_mapping_info_map
                .try_reserve(topic_queue_mapping_num)
                .map_err(invalid_registration_source)?;

            for i in 0..topic_queue_mapping_num {
                let buffer = read_entry(&mut buf, "queue mapping", limits.max_single_entry_bytes)?;
                let info =
                    decode_with_numeric_keys::<TopicQueueMappingInfo>(buffer).map_err(invalid_registration_source)?;
                let Some(topic) = info.topic.clone().filter(|topic| !topic.is_empty()) else {
                    return Err(invalid_registration(format!("queue mapping {i} has no topic name")));
                };
                topic_queue_mapping_info_map.insert(topic, info);
            }
        }

        if broker_version >= RocketMqVersion::V5_0_0 && buf.has_remaining() {
            return Err(invalid_registration(format!(
                "registration body contains {} trailing bytes",
                buf.remaining()
            )));
        }

        let mut register_broker_body = Self::default();
        register_broker_body.topic_config_serialize_wrapper.mapping_data_version = data_version.clone();
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .data_version = data_version;
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table = topic_config_table;
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_queue_mapping_info_map = topic_queue_mapping_info_map;
        register_broker_body.filter_server_list = filter_server_list;

        Ok(register_broker_body)
    }
}

fn has_zlib_header(bytes: &[u8]) -> bool {
    let Some(&[method, flags]) = bytes.first_chunk::<2>() else {
        return false;
    };
    // RFC 1950 specifies DEFLATE, a window of at most 32 KiB, and a header divisible by 31.
    method & 0x0f == 8 && method >> 4 <= 7 && u16::from_be_bytes([method, flags]).is_multiple_of(31)
}

fn invalid_registration(reason: impl Into<String>) -> rocketmq_error::Error {
    crate::error::invalid_body("decode_register_broker_body", reason)
}

fn invalid_registration_source(source: impl std::error::Error + Send + Sync + 'static) -> rocketmq_error::Error {
    crate::error::invalid_body_source("decode_register_broker_body", source)
}

fn read_count(buf: &mut &[u8], field: &str, maximum: usize) -> rocketmq_error::Result<usize> {
    let count = read_i32(buf, field, "count")?;
    let count =
        usize::try_from(count).map_err(|_| invalid_registration(format!("{field} count must not be negative")))?;
    if count > maximum {
        return Err(invalid_registration(format!(
            "{field} count exceeds limit: {count} > {maximum}"
        )));
    }
    Ok(count)
}

fn read_entry<'a>(buf: &mut &'a [u8], field: &str, maximum: usize) -> rocketmq_error::Result<&'a [u8]> {
    let length = read_i32(buf, field, "length")?;
    let length =
        usize::try_from(length).map_err(|_| invalid_registration(format!("{field} length must not be negative")))?;
    if length > maximum {
        return Err(invalid_registration(format!(
            "{field} length exceeds limit: {length} > {maximum}"
        )));
    }
    if buf.remaining() < length {
        return Err(invalid_registration(format!(
            "insufficient data for {field}: expected {length}, remaining {}",
            buf.remaining()
        )));
    }
    let (entry, tail) = buf.split_at(length);
    *buf = tail;
    Ok(entry)
}

fn read_i32(buf: &mut &[u8], field: &str, measure: &str) -> rocketmq_error::Result<i32> {
    if buf.remaining() < std::mem::size_of::<i32>() {
        return Err(invalid_registration(format!("insufficient data for {field} {measure}")));
    }
    Ok(buf.get_i32())
}

fn validate_decoded_body<T>(
    body: &BrokerRegistrationBody<T>,
    limits: RegisterBrokerDecodeLimits,
) -> rocketmq_error::Result<()> {
    let topic_count = body
        .topic_config_serialize_wrapper
        .topic_config_serialize_wrapper
        .topic_config_table
        .len();
    if topic_count > limits.max_topic_count {
        return Err(invalid_registration(format!(
            "topic config count exceeds limit: {topic_count} > {}",
            limits.max_topic_count
        )));
    }
    let mapping_count = body.topic_config_serialize_wrapper.topic_queue_mapping_info_map.len();
    if mapping_count > limits.max_mapping_count {
        return Err(invalid_registration(format!(
            "queue mapping count exceeds limit: {mapping_count} > {}",
            limits.max_mapping_count
        )));
    }
    if body.filter_server_list.len() > limits.max_filter_server_count {
        return Err(invalid_registration(format!(
            "filter server count exceeds limit: {} > {}",
            body.filter_server_list.len(),
            limits.max_filter_server_count
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use bytes::Bytes;
    use cheetah_string::CheetahString;
    use rocketmq_model::topic::TopicConfig;
    use rocketmq_model::version::RocketMqVersion;

    use super::*;

    #[test]
    fn encode_without_compression() {
        let wrapper = TopicConfigAndMappingSerializeWrapper::default();
        let filter_list = vec!["filter1".into(), "filter2".into()];
        let body = RegisterBrokerBody::new(wrapper, filter_list);
        let encoded = body.encode(false);
        assert!(!encoded.is_empty());
    }

    #[test]
    fn encode_with_compression() {
        let wrapper = TopicConfigAndMappingSerializeWrapper::default();
        let filter_list = vec!["filter1".into(), "filter2".into()];
        let body = RegisterBrokerBody::new(wrapper, filter_list);
        let encoded = body.encode(true);
        assert!(!encoded.is_empty());
    }

    #[test]
    fn decode_without_compression() {
        let wrapper = TopicConfigAndMappingSerializeWrapper::default();
        let filter_list = vec!["filter1".into(), "filter2".into()];
        let body = RegisterBrokerBody::new(wrapper, filter_list);
        let encoded = body.encode(false);
        let decoded = RegisterBrokerBody::decode(&Bytes::from(encoded), false, RocketMqVersion::V5_0_0)
            .expect("decode should succeed");
        assert_eq!(decoded.filter_server_list, body.filter_server_list);
    }

    #[test]
    fn test_encode() {
        let mut register_broker_body = RegisterBrokerBody::default();
        let mut topic_config_table = HashMap::new();
        for i in 0..1 {
            topic_config_table.insert(
                CheetahString::from_string(i.to_string()),
                TopicConfig::new(CheetahString::from_string(i.to_string())),
            );
        }
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table = topic_config_table;
        let compare_encode = register_broker_body.encode(true);
        let compare_decode = RegisterBrokerBody::decode(&Bytes::from(compare_encode), true, RocketMqVersion::V5_0_0)
            .expect("decode should succeed");
        assert_eq!(
            register_broker_body
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .get("1"),
            compare_decode
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .get("1")
        );
    }

    #[test]
    fn test_decode_with_large_dataset() {
        // Test with larger dataset to verify performance optimizations
        let mut register_broker_body = RegisterBrokerBody::default();
        let mut topic_config_table = HashMap::new();

        // Create 100 topic configs
        for i in 0..100 {
            topic_config_table.insert(
                CheetahString::from_string(format!("topic_{}", i)),
                TopicConfig::new(CheetahString::from_string(format!("topic_{}", i))),
            );
        }
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table = topic_config_table;

        // Add filter servers
        register_broker_body.filter_server_list = vec!["filter1".into(), "filter2".into(), "filter3".into()];

        let encoded = register_broker_body.encode(true);
        let decoded = RegisterBrokerBody::decode(&Bytes::from(encoded), true, RocketMqVersion::V5_0_0)
            .expect("decode should succeed");

        assert_eq!(
            decoded
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .len(),
            100
        );
        assert_eq!(decoded.filter_server_list.len(), 3);
    }

    #[test]
    fn test_decode_empty_compressed_data() {
        // Test edge case: empty compressed data
        let body = RegisterBrokerBody::default();
        let encoded = body.encode(true);
        let decoded = RegisterBrokerBody::decode(&Bytes::from(encoded), true, RocketMqVersion::V5_0_0)
            .expect("decode should succeed");
        assert!(decoded
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table
            .is_empty());
    }

    #[test]
    fn test_decode_version_compatibility() {
        // Test V3 version (no TopicQueueMappingInfo)
        let body = RegisterBrokerBody::default();
        let encoded = body.encode(true);
        let decoded = RegisterBrokerBody::decode(&Bytes::from(encoded.clone()), true, RocketMqVersion::V3_0_11)
            .expect("decode should succeed");
        assert!(decoded
            .topic_config_serialize_wrapper
            .topic_queue_mapping_info_map
            .is_empty());

        // Test V5 version (with TopicQueueMappingInfo)
        let decoded_v5 = RegisterBrokerBody::decode(&Bytes::from(encoded), true, RocketMqVersion::V5_0_0)
            .expect("decode should succeed");
        // Should not panic
        assert!(decoded_v5
            .topic_config_serialize_wrapper
            .topic_queue_mapping_info_map
            .is_empty());
    }

    #[test]
    fn test_decode_invalid_compressed_data() {
        // Test with invalid compressed data
        let invalid_data = vec![1, 2, 3, 4, 5];
        let result = RegisterBrokerBody::decode(&Bytes::from(invalid_data), true, RocketMqVersion::V5_0_0);
        assert!(result.is_err(), "Should fail with invalid compressed data");
    }

    #[test]
    fn test_decode_insufficient_data() {
        // Test with insufficient data (less than 4 bytes for length field)
        let body = RegisterBrokerBody::default();
        let mut encoded = body.encode(true);
        // Truncate to create invalid data
        encoded.truncate(5);

        let result = RegisterBrokerBody::decode(&Bytes::from(encoded), true, RocketMqVersion::V5_0_0);
        assert!(result.is_err(), "Should fail with insufficient data");
    }

    #[test]
    fn test_decode_invalid_json() {
        // Test with invalid JSON in non-compressed mode
        let invalid_json = b"{ invalid json }";
        let result = RegisterBrokerBody::decode(&Bytes::from(invalid_json.to_vec()), false, RocketMqVersion::V5_0_0);
        assert!(result.is_err(), "Should fail with invalid JSON");
    }

    /// The uncompressed path checks UTF-8 once and parses the body as text; it must accept and
    /// reject exactly the bodies a byte-slice parse does, and decode the same values. That
    /// includes invalid UTF-8 in a skipped unknown field, which a byte-slice parse accepts.
    #[test]
    fn uncompressed_decode_matches_a_byte_slice_parse() {
        let empty = String::from_utf8(RegisterBrokerBody::default().encode(false)).expect("encoded body is JSON text");
        assert_eq!(empty.matches("\"topicConfigTable\":{}").count(), 1);
        let with_table = |table: &[u8]| {
            let (head, tail) = empty.split_once("\"topicConfigTable\":{}").expect("table field");
            let mut body = head.as_bytes().to_vec();
            body.extend_from_slice(b"\"topicConfigTable\":");
            body.extend_from_slice(table);
            body.extend_from_slice(tail.as_bytes());
            body
        };
        let topic = |key: &str, name: &str| {
            format!(
                r#""{key}":{{"topicName":"{name}","readQueueNums":8,"writeQueueNums":8,"perm":6,"topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{{"+k":"v"}}}}"#
            )
        };
        let valid = format!(
            "{{{},{},{}}}",
            topic("plain", "plain"),
            topic("主题-ü", "主题-ü"),
            topic(r#"esc\"apedé\n"#, r#"esc\"apedé\n"#)
        );
        let mut invalid_in_string = with_table(format!("{{{}}}", topic("bad-utf8", "bad-utf8")).as_bytes());
        let at = invalid_in_string
            .windows(8)
            .position(|window| window == b"bad-utf8")
            .expect("topic name");
        invalid_in_string[at + 3] = 0xff;
        let mut invalid_outside_string = with_table(b"{}");
        invalid_outside_string.insert(1, 0xc3);
        let mut invalid_in_unknown_field = with_table(b"{}");
        invalid_in_unknown_field.splice(1..1, br#""unknown":"bad?","#.iter().copied());
        let at = invalid_in_unknown_field
            .iter()
            .position(|byte| *byte == b'?')
            .expect("placeholder");
        invalid_in_unknown_field[at] = 0xff;
        let mut trailing = with_table(b"{}");
        trailing.extend_from_slice(b" x");

        let bodies = [
            with_table(valid.as_bytes()),
            with_table(format!("{{{}}}", topic("lone", r"\ud800")).as_bytes()),
            with_table(format!("{{{},{}}}", topic("dup", "first"), topic("dup", "second")).as_bytes()),
            with_table(br#"{"wrong":{"topicName":"wrong","readQueueNums":"8"}}"#),
            invalid_in_string,
            invalid_outside_string,
            invalid_in_unknown_field,
            trailing,
        ];
        let mut accepted = 0;
        for (index, body) in bodies.iter().enumerate() {
            let decoded = RegisterBrokerBody::decode(&Bytes::from(body.clone()), false, RocketMqVersion::V5_0_0);
            let expected = serde_json::from_slice::<RegisterBrokerBody>(body);
            match (decoded, expected) {
                (Ok(decoded), Ok(expected)) => {
                    accepted += 1;
                    let decoded = decoded.topic_config_serialize_wrapper();
                    let expected = expected.topic_config_serialize_wrapper();
                    assert_eq!(
                        decoded.topic_config_serialize_wrapper(),
                        expected.topic_config_serialize_wrapper(),
                        "body {index}"
                    );
                }
                (Err(_), Err(_)) => {}
                (decoded, expected) => panic!(
                    "body {index}: decode ok {} but byte-slice parse ok {}",
                    decoded.is_ok(),
                    expected.is_ok()
                ),
            }
        }
        assert_eq!(
            accepted, 3,
            "the valid table, the duplicate key and the skipped invalid field decode"
        );
        let decoded = RegisterBrokerBody::decode(&Bytes::from(bodies[0].clone()), false, RocketMqVersion::V5_0_0)
            .expect("valid body decodes");
        let table = decoded
            .topic_config_serialize_wrapper()
            .topic_config_serialize_wrapper()
            .topic_config_table();
        assert!(table.contains_key("主题-ü"));
        assert!(table.contains_key("esc\"aped\u{e9}\n"));
    }

    #[test]
    fn route_projection_validates_every_topic_before_replacing_duplicate_keys() {
        let wire = String::from_utf8(RegisterBrokerBody::default().encode(false)).unwrap();
        let (prefix, suffix) = wire.split_once("\"topicConfigTable\":{}").unwrap();
        let mut config = serde_json::to_value(TopicConfig::with_queues("different", 4, 8)).unwrap();
        config["topicName"] = serde_json::Value::Null;
        let original = config.to_string();
        let mut topics = (0..2049)
            .map(|index| format!(r#""key-{index}":{original}"#))
            .collect::<Vec<_>>()
            .join(",");
        config.as_object_mut().unwrap().remove("topicName");
        config["perm"] = serde_json::json!(2);
        config["readQueueNums"] = serde_json::json!(17);
        config["attributes"] = serde_json::json!({"later-field":"value"});
        let replacement = config.to_string();
        topics.push_str(&format!(r#","key-42":{replacement}"#));
        let input = |values: &str| Bytes::from(format!("{prefix}\"topicConfigTable\":{{{values}}}{suffix}"));
        let decode_full = |bytes: &Bytes| {
            RegisterBrokerBody::decode_with_limits(bytes, false, RocketMqVersion::V5_0_0, Default::default())
        };
        let decode_routes = |bytes: &Bytes| {
            RouteRegistrationBody::decode_with_limits(bytes, false, RocketMqVersion::V5_0_0, Default::default())
        };
        let data = input(&topics);
        assert!(data.len() >= 256 * 1024);
        let full = decode_full(&data).unwrap();
        let routes = decode_routes(&data).unwrap();
        let reference: RegisterBrokerBody = serde_json::from_slice(&data).unwrap();
        let full = full
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        let projected = routes
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        assert_eq!(
            full,
            reference
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
        );
        assert_eq!(full.len(), 2049);
        assert_eq!(projected.len(), full.len());
        for (key, config) in full {
            assert_eq!(projected[&key], RegistrationQueueConfig::from(config));
        }
        assert_eq!(projected["key-42"].read_queue_nums, 17);
        assert_eq!(projected["key-42"].perm, 2);
        for (field, invalid) in [
            ("attributes", serde_json::json!({"bad":true})),
            ("topicName", serde_json::json!(12)),
            ("order", serde_json::json!("false")),
            ("topicFilterType", serde_json::json!("UNKNOWN")),
        ] {
            let mut incorrect = config.clone();
            incorrect[field] = invalid;
            let invalid_first = input(&format!(r#"{topics},"key-42":{incorrect},"key-42":{replacement}"#));
            let full_error = decode_full(&invalid_first).unwrap_err();
            let projected_error = decode_routes(&invalid_first).unwrap_err();
            let serde_error = serde_json::from_slice::<RegisterBrokerBody>(&invalid_first).unwrap_err();
            assert_eq!(
                full_error.to_string(),
                invalid_registration_source(serde_error).to_string()
            );
            assert_eq!(projected_error.to_string(), full_error.to_string(), "field {field}");
        }
        let more = input(&topics);
        assert_eq!(
            decode_routes(&more).unwrap().filter_server_list,
            decode_full(&more).unwrap().filter_server_list
        );
    }

    #[test]
    fn route_projection_keeps_compressed_topic_names_and_count_limits() {
        let mut body = RegisterBrokerBody::default();
        let table = &mut body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        table.insert("outer-A".into(), TopicConfig::with_queues("inner", 3, 5));
        table.insert("outer-B".into(), TopicConfig::with_queues("inner", 8, 2));
        let compressed = Bytes::from(body.encode(true));
        let json = Bytes::from(body.encode(false));
        let version = RocketMqVersion::V5_0_0;
        let route = |bytes: &Bytes, compressed| {
            RouteRegistrationBody::decode_with_limits(bytes, compressed, version, Default::default()).unwrap()
        };
        let from_json = route(&json, false);
        let json_topics = from_json
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        assert_eq!(json_topics["outer-A"].read_queue_nums, 3);
        assert_eq!(json_topics["outer-B"].write_queue_nums, 2);
        assert!(!json_topics.contains_key("inner"));

        let from_compressed = route(&compressed, true);
        let compressed_topics = from_compressed
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        let full = RegisterBrokerBody::decode(&compressed, true, version).unwrap();
        let expected = full
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        assert_eq!(compressed_topics.len(), 1);
        assert_eq!(
            compressed_topics["inner"],
            RegistrationQueueConfig::from(expected["inner"].clone())
        );
        let limits = RegisterBrokerDecodeLimits {
            max_topic_count: 1,
            ..Default::default()
        };
        let full_error = RegisterBrokerBody::decode_with_limits(&compressed, true, version, limits).unwrap_err();
        let route_error = RouteRegistrationBody::decode_with_limits(&compressed, true, version, limits).unwrap_err();
        assert_eq!(route_error.to_string(), full_error.to_string());
    }

    #[test]
    fn test_encode_performance_with_large_dataset() {
        // Test encoding performance with large dataset
        let mut register_broker_body = RegisterBrokerBody::default();
        let mut topic_config_table = HashMap::new();

        // Create 1000 topic configs
        for i in 0..1000 {
            topic_config_table.insert(
                CheetahString::from_string(format!("topic_{}", i)),
                TopicConfig::new(CheetahString::from_string(format!("topic_{}", i))),
            );
        }
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table = topic_config_table;

        // Add filter servers
        register_broker_body.filter_server_list = vec![
            "filter1".into(),
            "filter2".into(),
            "filter3".into(),
            "filter4".into(),
            "filter5".into(),
        ];

        // Test compression
        let compressed = register_broker_body.encode(true);
        assert!(!compressed.is_empty());

        // Test non-compression
        let uncompressed = register_broker_body.encode(false);
        assert!(!uncompressed.is_empty());

        // Compressed should be smaller than uncompressed
        assert!(
            compressed.len() < uncompressed.len(),
            "Compressed size ({}) should be less than uncompressed size ({})",
            compressed.len(),
            uncompressed.len()
        );
    }

    #[test]
    fn test_encode_decode_roundtrip() {
        // Test complete roundtrip with various data
        let mut register_broker_body = RegisterBrokerBody::default();
        let mut topic_config_table = HashMap::new();

        // Add some topic configs
        for i in 0..50 {
            topic_config_table.insert(
                CheetahString::from_string(format!("test_topic_{}", i)),
                TopicConfig::new(CheetahString::from_string(format!("test_topic_{}", i))),
            );
        }
        register_broker_body
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table = topic_config_table;

        register_broker_body.filter_server_list = vec!["192.168.1.1:8080".into(), "192.168.1.2:8080".into()];

        // Encode with compression
        let encoded = register_broker_body.encode(true);

        // Decode
        let decoded = RegisterBrokerBody::decode(&Bytes::from(encoded), true, RocketMqVersion::V5_0_0)
            .expect("decode should succeed");

        // Verify data integrity
        assert_eq!(
            decoded
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .len(),
            50
        );
        assert_eq!(decoded.filter_server_list.len(), 2);
        assert_eq!(
            decoded.filter_server_list[0],
            CheetahString::from_static_str("192.168.1.1:8080")
        );
    }
}
