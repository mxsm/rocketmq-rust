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

//! CLI-owned static-topic mapping file I/O.

use std::path::Path;

use cheetah_string::CheetahString;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::utils::env_utils::EnvUtils;
use rocketmq_protocol::protocol::RemotingSerializable;
use rocketmq_protocol::protocol::static_topic::topic_remapping_detail_wrapper;
use rocketmq_protocol::protocol::static_topic::topic_remapping_detail_wrapper::TopicRemappingDetailWrapper;
use rocketmq_runtime::common::file_utils::file_to_string;
use rocketmq_runtime::common::file_utils::string_to_file;

pub fn read_mapping(path: impl AsRef<Path>) -> Option<TopicRemappingDetailWrapper> {
    file_to_string(path)
        .ok()
        .and_then(|contents| TopicRemappingDetailWrapper::decode(contents.as_bytes()).ok())
}

pub fn write_mapping(wrapper: &TopicRemappingDetailWrapper, after: bool) -> CanonicalResult<CheetahString> {
    let temp_dir = EnvUtils::get_property("java.io.tmpdir")
        .ok_or_else(|| crate::errors::configuration_missing("java.io.tmpdir"))?;
    write_mapping_to_dir(wrapper, after, &temp_dir)
}

fn write_mapping_to_dir(
    wrapper: &TopicRemappingDetailWrapper,
    after: bool,
    temp_dir: impl AsRef<Path>,
) -> CanonicalResult<CheetahString> {
    let suffix = if after {
        topic_remapping_detail_wrapper::SUFFIX_AFTER
    } else {
        topic_remapping_detail_wrapper::SUFFIX_BEFORE
    };
    let file_name = temp_dir
        .as_ref()
        .join(format!("{}-{}{}", wrapper.topic(), wrapper.get_epoch(), suffix));
    string_to_file(&wrapper.serialize_json()?, &file_name).map_err(crate::runtime_error)?;
    Ok(file_name.to_string_lossy().into_owned().into())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::collections::HashSet;

    use super::*;

    #[test]
    fn mapping_file_name_and_json_match_legacy_contract() {
        let wrapper = TopicRemappingDetailWrapper::new(
            "TopicA".into(),
            topic_remapping_detail_wrapper::TYPE_REMAPPING.into(),
            42,
            HashMap::new(),
            HashSet::new(),
            HashSet::new(),
        );
        let directory = std::env::temp_dir().join(format!("rocketmq-admin-static-topic-file-{}", std::process::id()));

        let before = write_mapping_to_dir(&wrapper, false, &directory).unwrap();
        let after = write_mapping_to_dir(&wrapper, true, &directory).unwrap();

        assert!(before.ends_with("TopicA-42.before"));
        assert!(after.ends_with("TopicA-42.after"));
        let decoded = read_mapping(before.as_str()).unwrap();
        assert_eq!(decoded.topic(), "TopicA");
        assert_eq!(decoded.get_epoch(), 42);
    }

    #[test]
    fn reads_java_mapping_with_unquoted_queue_ids() {
        let path = std::env::temp_dir().join(format!("rocketmq-admin-java-mapping-{}.before", std::process::id()));
        let json = r#"{
            "topic":"orders","type":"REMAPPING","epoch":77,
            "brokerToMapIn":["broker-0"],"brokerToMapOut":["broker-z"],
            "brokerConfigMap":{"broker-0":{
                "topicName":"orders","readQueueNums":16,"writeQueueNums":16,"perm":6,
                "topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,"attributes":{},
                "mappingDetail":{
                    "bname":"broker-0","currIdMap":{},"dirty":false,"epoch":77,"scope":"__global__",
                    "topic":"orders","totalQueues":12,
                    "hostedQueues":{3:[{"bname":"broker-0","endOffset":-1,"gen":0,"logicOffset":0,
                        "queueId":1,"startOffset":0,"timeOfEnd":-1,"timeOfStart":-1}]}
                }
            }}
        }"#;
        std::fs::write(&path, json).unwrap();
        let mapping = read_mapping(&path);
        std::fs::remove_file(path).unwrap();

        let wrapper = mapping.unwrap();
        assert_eq!(wrapper.method(), topic_remapping_detail_wrapper::TYPE_REMAPPING);
        let detail = wrapper.broker_config_map()["broker-0"]
            .get_topic_queue_mapping_detail()
            .unwrap();
        assert_eq!(detail.hosted_queues.as_ref().unwrap()[&3][0].queue_id, 1);
    }

    #[test]
    fn invalid_mapping_file_preserves_silent_compatibility() {
        assert!(read_mapping("this-file-does-not-exist.json").is_none());
    }
}
