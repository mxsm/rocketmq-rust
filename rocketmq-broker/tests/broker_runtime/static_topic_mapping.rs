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

use super::*;
use crate::config::config_manager::ConfigManager;

/// Everything the requests below need, so that one set of fields serves all of them.
fn request(code: RequestCode, topic: &'static str) -> RemotingCommand {
    let fields = [
        ("topic", topic),
        ("queueId", "0"),
        ("producerGroup", "mapping-producer"),
        ("defaultTopic", "TBW102"),
        ("defaultTopicQueueNums", "1"),
        ("bornTimestamp", "1"),
        ("flag", "0"),
        ("consumerGroup", "mapping-consumer"),
        ("queueOffset", "0"),
        ("maxMsgNums", "1"),
        ("sysFlag", "0"),
        ("commitOffset", "0"),
        ("suspendTimeoutMillis", "0"),
        ("subVersion", "1"),
        ("subscription", "*"),
        ("expressionType", "TAG"),
        ("timestamp", "0"),
    ];
    RemotingCommand::create_remoting_command(code)
        .set_ext_fields(
            fields
                .into_iter()
                .map(|(key, value)| {
                    (
                        CheetahString::from_static_str(key),
                        CheetahString::from_static_str(value),
                    )
                })
                .collect(),
        )
        .set_body("body")
}

fn mapping(topic: &str, owner: Option<&str>) -> String {
    let owner = owner.map_or(String::new(), |name| format!(r#""bname":"{name}","#));
    format!(
        r#""{topic}":{{"topic":"{topic}","totalQueues":1,{owner}"epoch":1,"dirty":false,"currIdMap":{{"0":0}},"hostedQueues":{{"0":[{{"gen":0,"queueId":0,{owner}"logicOffset":0,"startOffset":0,"endOffset":-1,"timeOfStart":-1,"timeOfEnd":-1}}]}}}}"#
    )
}

#[tokio::test]
async fn stored_mapping_of_another_broker_answers_not_leader_for_queue() {
    let mut runtime = new_phase3_test_runtime("foreign-static-topic").await;
    for topic in ["own-topic", "foreign-topic", "nameless-topic"] {
        runtime.seed_pop_topic_and_group_for_test(topic, "mapping-consumer");
    }
    let broker_name = runtime.composition.state.broker_config().broker_name().clone();
    let manager = runtime.composition.state.topic_queue_mapping_manager_handle();
    let stored = format!(
        r#"{{"topicQueueMappingInfoMap":{{{},{},{}}},"dataVersion":{{"stateVersion":0,"timestamp":1,"counter":1}}}}"#,
        mapping("own-topic", Some(broker_name.as_str())),
        mapping("foreign-topic", Some("another-broker")),
        mapping("nameless-topic", None),
    );
    manager.decode(&stored).unwrap();
    // The mappings stay: without one, the topic would accept messages like any other.
    for topic in ["own-topic", "foreign-topic", "nameless-topic"] {
        assert!(manager.get_topic_queue_mapping(topic).is_some(), "{topic}");
    }

    let (processor, _) = runtime
        .init_processor_checked()
        .expect("initialize canonical processors");
    for code in [
        RequestCode::SendMessage,
        RequestCode::PullMessage,
        RequestCode::QueryConsumerOffset,
        RequestCode::UpdateConsumerOffset,
        RequestCode::GetMaxOffset,
        RequestCode::GetMinOffset,
        RequestCode::SearchOffsetByTimestamp,
        RequestCode::GetEarliestMsgStoreTime,
    ] {
        for topic in ["foreign-topic", "nameless-topic"] {
            let response = process_broker_request(&processor, &mut request(code, topic)).await;
            assert_eq!(
                ResponseCode::from(response.code()),
                ResponseCode::NotLeaderForQueue,
                "{code:?} {topic}: {:?}",
                response.remark()
            );
        }
        let response = process_broker_request(&processor, &mut request(code, "own-topic")).await;
        assert_ne!(
            ResponseCode::from(response.code()),
            ResponseCode::NotLeaderForQueue,
            "{code:?}: {:?}",
            response.remark()
        );
    }
    drop((processor, manager));
    let _ = std::fs::remove_dir_all(runtime.message_store_config().store_path_root_dir.as_str());
}
