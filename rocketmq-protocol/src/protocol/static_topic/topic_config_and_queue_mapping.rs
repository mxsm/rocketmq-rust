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

use rocketmq_model::topic::TopicConfig;
use serde::Deserialize;
use serde::Serialize;

use crate::protocol::fastjson::decode_with_numeric_keys;
use crate::protocol::static_topic::topic_queue_mapping_detail::TopicQueueMappingDetail;

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub struct TopicConfigAndQueueMapping {
    #[serde(flatten)]
    pub topic_config: TopicConfig,

    #[serde(rename = "mappingDetail")]
    pub topic_queue_mapping_detail: Option<TopicQueueMappingDetail>,
}

impl TopicConfigAndQueueMapping {
    /// Decodes a single topic configuration, including Java mappings with unquoted queue IDs.
    ///
    /// # Errors
    ///
    /// Returns a decoding error if the response is not a valid topic configuration.
    pub fn decode(bytes: &[u8]) -> rocketmq_error::Result<Self> {
        decode_with_numeric_keys(bytes)
    }

    pub fn new(topic_config: TopicConfig, topic_queue_mapping_detail: Option<TopicQueueMappingDetail>) -> Self {
        Self {
            topic_config,
            topic_queue_mapping_detail,
        }
    }

    pub fn get_topic_queue_mapping_detail(&self) -> Option<&TopicQueueMappingDetail> {
        self.topic_queue_mapping_detail.as_ref()
    }

    pub fn set_topic_queue_mapping_detail(&mut self, topic_queue_mapping_detail: Option<TopicQueueMappingDetail>) {
        self.topic_queue_mapping_detail = topic_queue_mapping_detail;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::static_topic::topic_queue_mapping_info::TopicQueueMappingInfo;

    #[test]
    fn decode_java_get_topic_config_with_unquoted_hosted_queue_ids() {
        let body = br#"{
            "topicName":"orders","readQueueNums":16,"writeQueueNums":16,"perm":6,
            "topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{},
            "mappingDetail":{"topic":"orders","bname":"broker-a","totalQueues":4,"epoch":7,
                "dirty":false,"currIdMap":{},"hostedQueues":{3:[{"gen":0,"queueId":1,"bname":"broker-a",
                "logicOffset":0,"startOffset":0,"endOffset":-1,"timeOfStart":-1,"timeOfEnd":-1}]}}
        }"#;

        let response = TopicConfigAndQueueMapping::decode(body).unwrap();
        assert_eq!(response.topic_config.topic_name.as_deref(), Some("orders"));
        let detail = response.topic_queue_mapping_detail.unwrap();
        let items = TopicQueueMappingDetail::get_mapping_info(&detail, 3).unwrap();
        assert_eq!(items[0].queue_id, 1);
    }

    #[test]
    fn topic_config_and_queue_mapping_default() {
        let mapping = TopicConfigAndQueueMapping::default();
        assert_eq!(mapping.topic_config, TopicConfig::default());
        assert!(mapping.topic_queue_mapping_detail.is_none());
    }

    #[test]
    fn topic_config_and_queue_mapping_serde() {
        let topic_config = TopicConfig::new("test_topic");
        let mapping_detail = TopicQueueMappingDetail {
            topic_queue_mapping_info: TopicQueueMappingInfo {
                topic: Some("test_topic".into()),
                ..TopicQueueMappingInfo::default()
            },
            ..Default::default()
        };
        let mapping = TopicConfigAndQueueMapping::new(topic_config, Some(mapping_detail));

        let json = serde_json::to_string(&mapping).unwrap();
        let expected = r#"{"topicName":"test_topic","readQueueNums":16,"writeQueueNums":16,"perm":6,"topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{},"mappingDetail":{"topic":"test_topic","scope":"__global__","totalQueues":0,"bname":null,"epoch":0,"dirty":false,"currIdMap":null,"hostedQueues":{}}}"#;
        assert_eq!(json, expected);

        let deserialized: TopicConfigAndQueueMapping = serde_json::from_str(&json).unwrap();
        assert_eq!(mapping.topic_config.topic_name, deserialized.topic_config.topic_name);
        assert_eq!(
            mapping
                .topic_queue_mapping_detail
                .as_ref()
                .unwrap()
                .topic_queue_mapping_info
                .topic,
            deserialized
                .topic_queue_mapping_detail
                .as_ref()
                .unwrap()
                .topic_queue_mapping_info
                .topic
        );
    }

    #[test]
    fn topic_config_and_queue_mapping_new() {
        let topic_config = TopicConfig::new("test_topic");
        let mapping_detail = TopicQueueMappingDetail::default();
        let mapping = TopicConfigAndQueueMapping::new(topic_config.clone(), Some(mapping_detail.clone()));
        assert_eq!(mapping.topic_config, topic_config);
        assert_eq!(mapping.topic_queue_mapping_detail.as_ref().unwrap(), &mapping_detail);
    }

    #[test]
    fn get_set_topic_queue_mapping_detail() {
        let mut mapping = TopicConfigAndQueueMapping::default();
        let mapping_detail = TopicQueueMappingDetail::default();
        mapping.set_topic_queue_mapping_detail(Some(mapping_detail.clone()));
        assert_eq!(mapping.get_topic_queue_mapping_detail().unwrap(), &mapping_detail);

        mapping.set_topic_queue_mapping_detail(None);
        assert!(mapping.get_topic_queue_mapping_detail().is_none());
    }
}
