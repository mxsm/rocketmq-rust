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

use cheetah_string::CheetahString;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::MessageQueue;
use rocketmq_model::result::PullResponse;
use rocketmq_model::result::PullStatus;
use rocketmq_model::result::QueryResult;
use rocketmq_model::result::SendResult;
use rocketmq_model::result::SendStatus;
use rocketmq_model::topic::is_system_topic;
use rocketmq_model::topic::TopicConfig;
use rocketmq_model::topic::TopicFilterType;
use serde::Deserialize;

#[test]
fn auto_create_topic_is_a_system_topic_in_both_classifiers() {
    for (topic, expected) in [("TBW102", true), ("TBW102-orders", false), ("tbw102", false)] {
        assert_eq!(TopicValidator::is_system_topic(topic), expected, "{topic}");
        assert_eq!(is_system_topic(topic), expected, "{topic}");
    }
}

#[test]
fn unknown_topic_filter_preserves_the_owned_string_error_position() {
    struct OwnedFilter;
    impl<'de> Deserialize<'de> for OwnedFilter {
        fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            let value = String::deserialize(de)?;
            match value.as_str() {
                "SINGLE_TAG" | "MULTI_TAG" => Ok(OwnedFilter),
                _ => Err(serde::de::Error::unknown_variant(&value, &["SINGLE_TAG", "MULTI_TAG"])),
            }
        }
    }

    #[derive(Deserialize)]
    struct Envelope<T> {
        #[serde(rename = "topicFilterType")]
        _filter: T,
    }
    fn rejection<T: serde::de::DeserializeOwned>(input: &str) -> (String, usize, usize) {
        let error = serde_json::from_str::<T>(input).err().expect("filter must be rejected");
        (error.to_string(), error.line(), error.column())
    }
    for scalar in [r#""X""#, r#""escaped\u0020tag""#, "false"] {
        assert_eq!(rejection::<TopicFilterType>(scalar), rejection::<OwnedFilter>(scalar));
        let object = format!("{{\n \"topicFilterType\":{scalar}  \n}}");
        assert_eq!(
            rejection::<Envelope<TopicFilterType>>(&object),
            rejection::<Envelope<OwnedFilter>>(&object)
        );
    }
}

#[test]
fn message_queue_contract_preserves_wire_order_and_display() {
    let first = MessageQueue::from_parts("TopicA", "BrokerA", 1);
    let second = MessageQueue::from_parts("TopicA", "BrokerA", 2);

    assert!(first < second);
    assert_eq!(
        serde_json::to_string(&first).expect("queue should serialize"),
        r#"{"topic":"TopicA","brokerName":"BrokerA","queueId":1}"#
    );
    assert_eq!(
        first.to_string(),
        "MessageQueue [topic=TopicA, brokerName=BrokerA, queueId=1]"
    );
}

#[test]
fn topic_config_contract_preserves_defaults_and_round_trip() {
    let mut config = TopicConfig::new("TopicA");
    config.topic_filter_type = TopicFilterType::MultiTag;
    config
        .attributes
        .insert(CheetahString::from("message.type"), CheetahString::from("LITE"));

    let json = serde_json::to_string(&config).expect("topic config should serialize");
    let decoded: TopicConfig = serde_json::from_str(&json).expect("topic config should deserialize");

    assert_eq!(decoded, config);
    assert_eq!(TopicConfig::default().read_queue_nums, 16);
    assert_eq!(TopicConfig::default().write_queue_nums, 16);
    assert_eq!(TopicConfig::default().perm, 6);
}

#[test]
fn result_contracts_preserve_status_and_owned_message_order() {
    assert_eq!(SendStatus::FlushDiskTimeout.to_string(), "FLUSH_DISK_TIMEOUT");
    assert_eq!(PullStatus::from(2), PullStatus::NoMatchedMsg);
    assert_eq!(i32::from(PullStatus::OffsetIllegal), 3);

    let send = SendResult::new(
        SendStatus::SendOk,
        Some(CheetahString::from("msg-a")),
        Some("offset-a".to_owned()),
        Some(MessageQueue::from_parts("TopicA", "BrokerA", 1)),
        7,
    );
    let decoded: SendResult =
        serde_json::from_str(&serde_json::to_string(&send).expect("send result should serialize"))
            .expect("send result should deserialize");
    assert_eq!(decoded.get_queue_offset(), 7);

    let query = QueryResult::new(42, vec!["first", "second"]);
    assert_eq!(query.message_list(), &["first", "second"]);

    let response = PullResponse::new(PullStatus::Found, 12, 1, 20, vec!["first", "second"]);
    assert_eq!(response.messages(), Some(&["first", "second"][..]));
    assert_eq!(response.next_begin_offset(), 12);
}

#[test]
fn pull_response_distinguishes_absent_and_present_empty_messages() {
    let absent: PullResponse<String> = serde_json::from_str(
        r#"{"pull_status":"Found","next_begin_offset":1,"min_offset":0,"max_offset":2,"messages":null}"#,
    )
    .expect("an absent message collection should deserialize");
    let present_empty: PullResponse<String> = serde_json::from_str(
        r#"{"pull_status":"Found","next_begin_offset":1,"min_offset":0,"max_offset":2,"messages":[]}"#,
    )
    .expect("a present empty message collection should deserialize");

    assert_ne!(absent, present_empty);
    assert_eq!(
        serde_json::to_value(absent).expect("absent response should serialize")["messages"],
        serde_json::Value::Null
    );
    assert_eq!(
        serde_json::to_value(present_empty).expect("present empty response should serialize")["messages"],
        serde_json::json!([])
    );
}
