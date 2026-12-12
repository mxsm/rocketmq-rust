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

use cheetah_string::CheetahString;
use rocketmq_model::topic::TopicConfig;
use serde::Deserialize;
use serde::Serialize;

use crate::protocol::fastjson::decode_with_numeric_keys;
use crate::protocol::static_topic::topic_queue_mapping_detail::TopicQueueMappingDetail;
use crate::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;
use crate::protocol::DataVersion;

mod representation {
    use super::*;

    #[derive(Debug, Clone, Serialize, Deserialize, Default)]
    #[serde(from = "TopicConfigAndMappingWire<T>", bound(deserialize = "T: Deserialize<'de>"))]
    pub struct TopicConfigAndMappingSerializeWrapper<T> {
        #[serde(rename = "topicQueueMappingInfoMap")]
        pub topic_queue_mapping_info_map: HashMap<CheetahString, TopicQueueMappingInfo>,
        #[serde(rename = "topicQueueMappingDetailMap")]
        pub topic_queue_mapping_detail_map: HashMap<CheetahString, TopicQueueMappingDetail>,
        #[serde(rename = "mappingDataVersion")]
        pub mapping_data_version: DataVersion,
        #[serde(flatten)]
        pub topic_config_serialize_wrapper: TopicConfigSerializeWrapper<T>,
    }

    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
    pub struct TopicConfigSerializeWrapper<T> {
        #[serde(rename = "topicConfigTable")]
        pub topic_config_table: HashMap<CheetahString, T>,
        #[serde(rename = "dataVersion")]
        pub data_version: DataVersion,
    }
}

pub(crate) use representation::TopicConfigAndMappingSerializeWrapper as BrokerTopicConfigAndMapping;
use representation::TopicConfigSerializeWrapper as BrokerTopicTable;

/// A broker's topic configuration and static topic mappings, as sent in a registration body.
///
/// The JSON object carries the mapping fields and the [`TopicConfigSerializeWrapper`] fields
/// side by side. Decoding reads all five fields in one pass: through `#[serde(flatten)]` serde
/// would first buffer the whole object, the topic table included, as generic values and then
/// decode it a second time, which cost most of a NameServer's CPU per broker registration.
pub type TopicConfigAndMappingSerializeWrapper = BrokerTopicConfigAndMapping<TopicConfig>;
/// Snapshot of topic configurations in a broker registration.
pub type TopicConfigSerializeWrapper = BrokerTopicTable<TopicConfig>;
/// Routing queue properties and complete static mappings from a validated registration.
pub type RouteRegistrationTopics = BrokerTopicConfigAndMapping<RegistrationQueueConfig>;

/// Queue properties used by the NameServer after the complete topic configuration was validated.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(from = "TopicConfig")]
pub struct RegistrationQueueConfig {
    pub read_queue_nums: u32,
    pub write_queue_nums: u32,
    pub perm: u32,
    pub topic_sys_flag: u32,
}

impl From<TopicConfig> for RegistrationQueueConfig {
    fn from(config: TopicConfig) -> Self {
        Self {
            read_queue_nums: config.read_queue_nums,
            write_queue_nums: config.write_queue_nums,
            perm: config.perm,
            topic_sys_flag: config.topic_sys_flag,
        }
    }
}

/// The decoded form of [`TopicConfigAndMappingSerializeWrapper`]: the same required fields, with
/// unknown fields ignored, all at the top level.
#[derive(Deserialize)]
#[serde(bound(deserialize = "T: Deserialize<'de>"))]
struct TopicConfigAndMappingWire<T> {
    #[serde(rename = "topicQueueMappingInfoMap")]
    topic_queue_mapping_info_map: HashMap<CheetahString, TopicQueueMappingInfo>,
    #[serde(rename = "topicQueueMappingDetailMap")]
    topic_queue_mapping_detail_map: HashMap<CheetahString, TopicQueueMappingDetail>,
    #[serde(rename = "mappingDataVersion")]
    mapping_data_version: DataVersion,
    #[serde(rename = "topicConfigTable", deserialize_with = "decode_topic_configs")]
    topic_config_table: HashMap<CheetahString, T>,
    #[serde(rename = "dataVersion")]
    data_version: DataVersion,
}

thread_local! {
    static REGISTRATION_TOPIC_HINT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn with_registration_topic_hint<T>(hint: usize, decode: impl FnOnce() -> T) -> T {
    struct Restore(usize);
    impl Drop for Restore {
        fn drop(&mut self) {
            REGISTRATION_TOPIC_HINT.set(self.0);
        }
    }
    let _restore = Restore(REGISTRATION_TOPIC_HINT.replace(hint));
    decode()
}

pub(crate) fn insert_registration_topic<T>(
    topics: &mut HashMap<CheetahString, T>,
    hint: usize,
    name: CheetahString,
    config: T,
) {
    let distinct = topics.len();
    if distinct >= 256 && distinct == topics.capacity() && hint > distinct && !topics.contains_key(&name) {
        // Grow only when this new key already forces a resize. Large properties and filter
        // lists do not justify reserving more topic buckets.
        let target = hint.min(distinct.saturating_mul(4));
        let _ = topics.try_reserve(target - distinct);
    }
    topics.insert(name, config);
}

fn decode_topic_configs<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    de: D,
) -> Result<HashMap<CheetahString, T>, D::Error> {
    struct Topics<T>(usize, std::marker::PhantomData<T>);
    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for Topics<T> {
        type Value = HashMap<CheetahString, T>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("a map")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut source: M) -> Result<Self::Value, M::Error> {
            let mut topics = HashMap::new();
            while let Some((name, config)) = source.next_entry()? {
                insert_registration_topic(&mut topics, self.0, name, config);
            }
            Ok(topics)
        }
    }
    let hint = REGISTRATION_TOPIC_HINT.get();
    if hint < 256 {
        HashMap::deserialize(de)
    } else {
        de.deserialize_map(Topics(hint, std::marker::PhantomData))
    }
}

impl<T> From<TopicConfigAndMappingWire<T>> for BrokerTopicConfigAndMapping<T> {
    fn from(wire: TopicConfigAndMappingWire<T>) -> Self {
        Self {
            topic_queue_mapping_info_map: wire.topic_queue_mapping_info_map,
            topic_queue_mapping_detail_map: wire.topic_queue_mapping_detail_map,
            mapping_data_version: wire.mapping_data_version,
            topic_config_serialize_wrapper: BrokerTopicTable {
                topic_config_table: wire.topic_config_table,
                data_version: wire.data_version,
            },
        }
    }
}

impl TopicConfigAndMappingSerializeWrapper {
    /// Decodes a broker topic snapshot with possibly unquoted queue IDs in Java static topic mappings.
    ///
    /// # Errors
    ///
    /// Returns a decoding error if the body cannot be read as a topic and mapping snapshot.
    pub fn decode(bytes: &[u8]) -> rocketmq_error::Result<Self> {
        decode_with_numeric_keys(bytes)
    }
}

impl<T> BrokerTopicConfigAndMapping<T> {
    pub fn topic_queue_mapping_info_map(&self) -> &HashMap<CheetahString, TopicQueueMappingInfo> {
        &self.topic_queue_mapping_info_map
    }

    pub fn topic_queue_mapping_detail_map(&self) -> &HashMap<CheetahString /* topic */, TopicQueueMappingDetail> {
        &self.topic_queue_mapping_detail_map
    }

    pub fn mapping_data_version(&self) -> &DataVersion {
        &self.mapping_data_version
    }
    pub fn topic_config_serialize_wrapper(&self) -> &BrokerTopicTable<T> {
        &self.topic_config_serialize_wrapper
    }
}

impl<T> BrokerTopicTable<T> {
    pub fn topic_config_table(&self) -> &HashMap<CheetahString, T> {
        &self.topic_config_table
    }

    pub fn data_version(&self) -> &DataVersion {
        &self.data_version
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_config_and_mapping_serialize_wrapper_getters() {
        let mut wrapper = TopicConfigAndMappingSerializeWrapper::default();
        let _topic_config = TopicConfig::default();
        let topic_queue_mapping_info = TopicQueueMappingInfo::default();
        let topic_queue_mapping_detail = TopicQueueMappingDetail::default();
        let data_version = DataVersion::default();

        let topic_config_serialize_wrapper = TopicConfigSerializeWrapper::default();
        wrapper.mapping_data_version = data_version.clone();
        wrapper.topic_config_serialize_wrapper = topic_config_serialize_wrapper.clone();
        wrapper
            .topic_queue_mapping_info_map
            .insert("test".into(), topic_queue_mapping_info.clone());
        wrapper
            .topic_queue_mapping_detail_map
            .insert("test".into(), topic_queue_mapping_detail.clone());

        assert_eq!(wrapper.mapping_data_version(), &data_version);
        assert_eq!(wrapper.topic_queue_mapping_info_map().len(), 1);
        assert_eq!(wrapper.topic_queue_mapping_detail_map().len(), 1);
        assert_eq!(
            wrapper.topic_config_serialize_wrapper(),
            &topic_config_serialize_wrapper
        );
    }

    #[test]
    fn topic_config_serialize_wrapper_methods() {
        let mut wrapper = TopicConfigSerializeWrapper::default();
        let topic_config = TopicConfig::default();
        wrapper
            .topic_config_table
            .insert("test_topic".into(), topic_config.clone());
        let data_version = DataVersion::default();
        wrapper.data_version = data_version.clone();

        assert_eq!(
            wrapper
                .topic_config_table()
                .get(&CheetahString::from_static_str("test_topic")),
            Some(&topic_config)
        );
        assert_eq!(wrapper.data_version(), &data_version);
    }

    /// The derived decoding this type used before, kept as the reference.
    #[derive(Deserialize)]
    struct FlattenedReference {
        #[serde(rename = "topicQueueMappingInfoMap")]
        topic_queue_mapping_info_map: HashMap<CheetahString, TopicQueueMappingInfo>,
        #[serde(rename = "topicQueueMappingDetailMap")]
        topic_queue_mapping_detail_map: HashMap<CheetahString, TopicQueueMappingDetail>,
        #[serde(rename = "mappingDataVersion")]
        mapping_data_version: DataVersion,
        #[serde(flatten)]
        topic_config_serialize_wrapper: TopicConfigSerializeWrapper,
    }

    fn sample_wrapper() -> TopicConfigAndMappingSerializeWrapper {
        let mut wrapper = TopicConfigAndMappingSerializeWrapper::default();
        for index in 0..8 {
            let mut topic_config = TopicConfig::new(format!("topic-{index}"));
            topic_config.read_queue_nums = index;
            topic_config.write_queue_nums = index + 1;
            wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .insert(CheetahString::from(format!("topic-{index}")), topic_config);
        }
        let mut data_version = DataVersion::default();
        data_version.set_counter(7);
        data_version.set_timestamp(1_700_000_000_000);
        wrapper.topic_config_serialize_wrapper.data_version = data_version;
        wrapper.mapping_data_version.set_counter(2);
        wrapper
            .topic_queue_mapping_info_map
            .insert("static-topic".into(), TopicQueueMappingInfo::default());
        wrapper.topic_queue_mapping_detail_map.insert(
            "static-topic".into(),
            TopicQueueMappingDetail {
                topic_queue_mapping_info: TopicQueueMappingInfo::default(),
                hosted_queues: Some(HashMap::new()),
            },
        );
        wrapper
    }

    fn decode_both(json: &str) -> (Option<serde_json::Value>, Option<serde_json::Value>) {
        let current = serde_json::from_str::<TopicConfigAndMappingSerializeWrapper>(json)
            .ok()
            .map(|wrapper| serde_json::to_value(wrapper).unwrap());
        let reference = serde_json::from_str::<FlattenedReference>(json).ok().map(|reference| {
            serde_json::to_value(TopicConfigAndMappingSerializeWrapper {
                topic_queue_mapping_info_map: reference.topic_queue_mapping_info_map,
                topic_queue_mapping_detail_map: reference.topic_queue_mapping_detail_map,
                mapping_data_version: reference.mapping_data_version,
                topic_config_serialize_wrapper: reference.topic_config_serialize_wrapper,
            })
            .unwrap()
        });
        (current, reference)
    }

    #[test]
    fn single_pass_decoding_matches_the_flattened_decoding() {
        let encoded = serde_json::to_value(sample_wrapper()).unwrap();
        let mut with_unknown = encoded.clone();
        with_unknown
            .as_object_mut()
            .unwrap()
            .insert("unknownField".into(), serde_json::json!({"nested": [1, 2]}));
        for value in [encoded.clone(), with_unknown] {
            let (current, reference) = decode_both(&value.to_string());
            assert!(current.is_some());
            assert_eq!(current, reference);
            assert_eq!(current.as_ref(), Some(&encoded));
        }

        for missing in [
            "topicConfigTable",
            "dataVersion",
            "mappingDataVersion",
            "topicQueueMappingInfoMap",
            "topicQueueMappingDetailMap",
        ] {
            let mut value = encoded.clone();
            value.as_object_mut().unwrap().remove(missing);
            let (current, reference) = decode_both(&value.to_string());
            assert!(current.is_none(), "missing {missing} must still fail");
            assert!(reference.is_none(), "missing {missing} failed before as well");
        }
    }

    #[test]
    fn decode_java_static_topic_keys_in_broker_and_admin_responses() {
        use crate::protocol::body::topic_info_wrapper::TopicConfigSerializeWrapper as TopicPage;

        let body = br#"{
            "dataVersion":{"counter":1,"stateVersion":0,"timestamp":1234},
            "mappingDataVersion":{"counter":2,"stateVersion":0,"timestamp":1234},
            "topicConfigTable":{"orders":{"topicName":"orders","readQueueNums":4,"writeQueueNums":4,
                "perm":6,"topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{}}},
            "topicQueueMappingDetailMap":{"orders":{"topic":"orders","totalQueues":4,"epoch":7,"dirty":false,
                "currIdMap":{3:1},"hostedQueues":{3:[]}}},
            "topicQueueMappingInfoMap":{}
        }"#;

        let snapshot = TopicConfigAndMappingSerializeWrapper::decode(body).unwrap();
        let detail = &snapshot.topic_queue_mapping_detail_map()["orders"];
        assert_eq!(detail.topic_queue_mapping_info.curr_id_map.as_ref().unwrap()[&3], 1);
        assert!(detail.hosted_queues.as_ref().unwrap().contains_key(&3));

        let page = TopicPage::decode(body).unwrap();
        assert_eq!(page.topic_config_table().unwrap()["orders"].read_queue_nums, 4);
        assert_eq!(page.data_version().unwrap().counter(), 1);
    }

    #[test]
    fn decodes_a_java_registration_wrapper() {
        let json = r#"{"dataVersion":{"counter":3,"stateVersion":0,"timestamp":1700000000000},"mappingDataVersion":{"counter":0,"stateVersion":0,"timestamp":1700000000000},"topicConfigTable":{"TopicA":{"attributes":{},"order":false,"perm":6,"readQueueNums":4,"topicFilterType":"SINGLE_TAG","topicName":"TopicA","topicSysFlag":0,"writeQueueNums":4}},"topicQueueMappingDetailMap":{},"topicQueueMappingInfoMap":{}}"#;

        let wrapper: TopicConfigAndMappingSerializeWrapper = serde_json::from_str(json).unwrap();
        let (current, reference) = decode_both(json);

        assert_eq!(current, reference);
        let table = wrapper.topic_config_serialize_wrapper().topic_config_table();
        assert_eq!(table.len(), 1);
        assert_eq!(table[&CheetahString::from("TopicA")].read_queue_nums, 4);
        assert_eq!(wrapper.topic_config_serialize_wrapper().data_version().get_counter(), 3);
    }

    fn create_topic_config(name: &str) -> (CheetahString, TopicConfig) {
        (CheetahString::from(name), TopicConfig::default())
    }

    #[test]
    fn test_json_serialization_field_names() {
        let mut wrapper = TopicConfigSerializeWrapper::default();
        let (k, v) = create_topic_config("serde_topic");

        wrapper.topic_config_table.insert(k, v);

        let json = serde_json::to_string(&wrapper).unwrap();

        assert!(json.contains("topicConfigTable"));
        assert!(json.contains("dataVersion"));
    }

    #[test]
    fn test_json_deserialization_field_names() {
        let json = r#"
    {
        "topicConfigTable": {},
        "dataVersion": {
            "stateVersion": 0,
            "timestamp": 0,
            "counter": 0
        }
    }
    "#;

        let wrapper: TopicConfigSerializeWrapper = serde_json::from_str(json).unwrap();

        assert!(wrapper.topic_config_table.is_empty());
    }

    #[test]
    fn test_serde_roundtrip() {
        let mut wrapper = TopicConfigSerializeWrapper::default();

        let (k1, v1) = create_topic_config("topic_round_1");
        let (k2, v2) = create_topic_config("topic_round_2");

        wrapper.topic_config_table.insert(k1, v1);
        wrapper.topic_config_table.insert(k2, v2);

        let json = serde_json::to_string(&wrapper).unwrap();
        let decoded: TopicConfigSerializeWrapper = serde_json::from_str(&json).unwrap();

        assert_eq!(wrapper, decoded);
    }
}
