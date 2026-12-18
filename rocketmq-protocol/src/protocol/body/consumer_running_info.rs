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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fmt::Display;

use rocketmq_error::Result;
use rocketmq_model::message::MessageQueue;
use serde::Deserialize;
use serde::Serialize;
use serde_json_any_key::*;

use crate::protocol::admin::consume_stats::append_message_queue_object_key;
use crate::protocol::admin::consume_stats::normalize_queue_table_keys;
use crate::protocol::body::consume_status::ConsumeStatus;
use crate::protocol::body::pop_process_queue_info::PopProcessQueueInfo;
use crate::protocol::body::process_queue_info::ProcessQueueInfo;
use crate::protocol::heartbeat::consume_type::ConsumeType;
use crate::protocol::heartbeat::subscription_data::SubscriptionData;
use crate::protocol::RemotingDeserializable;

#[derive(Clone, Default, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumerRunningInfo {
    #[serde(default)]
    pub properties: BTreeMap<String, String>,
    #[serde(default)]
    pub subscription_set: BTreeSet<SubscriptionData>,
    #[serde(default, with = "any_key_map")]
    pub mq_table: BTreeMap<MessageQueue, ProcessQueueInfo>,
    #[serde(default, with = "any_key_map")]
    pub mq_pop_table: BTreeMap<MessageQueue, PopProcessQueueInfo>,
    #[serde(default)]
    pub status_table: BTreeMap<String, ConsumeStatus>,
    #[serde(default)]
    pub user_consumer_info: BTreeMap<String, String>,
    #[serde(skip)]
    pub consume_type: ConsumeType,
    #[serde(skip)]
    pub consume_orderly: bool,
    #[serde(skip)]
    pub prop_consumer_start_timestamp: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jstack: Option<String>,
}

impl ConsumerRunningInfo {
    pub const PROP_NAMESERVER_ADDR: &'static str = "PROP_NAMESERVER_ADDR";
    pub const PROP_THREADPOOL_CORE_SIZE: &'static str = "PROP_THREADPOOL_CORE_SIZE";
    pub const PROP_CONSUME_ORDERLY: &'static str = "PROP_CONSUMEORDERLY";
    pub const PROP_CONSUME_TYPE: &'static str = "PROP_CONSUME_TYPE";
    pub const PROP_CLIENT_VERSION: &'static str = "PROP_CLIENT_VERSION";
    pub const PROP_CONSUMER_START_TIMESTAMP: &'static str = "PROP_CONSUMER_START_TIMESTAMP";

    pub fn new() -> Self {
        ConsumerRunningInfo {
            properties: BTreeMap::new(),
            subscription_set: BTreeSet::new(),
            mq_table: BTreeMap::new(),
            mq_pop_table: BTreeMap::new(),
            status_table: BTreeMap::new(),
            user_consumer_info: BTreeMap::new(),
            consume_type: ConsumeType::ConsumePassively,
            consume_orderly: false,
            prop_consumer_start_timestamp: 0,
            jstack: None,
        }
    }

    pub fn set_property(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.properties.insert(key.into(), value.into());
    }

    pub fn encode_java_compatible(&self) -> Result<Vec<u8>> {
        Ok(self.to_java_compatible_json()?.into_bytes())
    }

    pub fn to_java_compatible_json(&self) -> Result<String> {
        let mut body = String::new();
        body.push_str("{\"properties\":");
        body.push_str(
            &serde_json::to_string(&self.properties)
                .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
        );
        body.push_str(",\"subscriptionSet\":");
        body.push_str(
            &serde_json::to_string(&self.subscription_set)
                .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
        );
        body.push_str(",\"mqTable\":{");
        append_process_queue_map(&mut body, &self.mq_table)?;
        body.push_str("},\"mqPopTable\":{");
        append_pop_process_queue_map(&mut body, &self.mq_pop_table)?;
        body.push_str("},\"statusTable\":");
        body.push_str(
            &serde_json::to_string(&self.status_table)
                .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
        );
        body.push_str(",\"userConsumerInfo\":");
        body.push_str(
            &serde_json::to_string(&self.user_consumer_info)
                .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
        );
        if let Some(jstack) = &self.jstack {
            body.push_str(",\"jstack\":");
            body.push_str(
                &serde_json::to_string(jstack)
                    .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
            );
        }
        body.push('}');
        Ok(body)
    }

    pub fn decode(body: &[u8]) -> Result<Self> {
        match <Self as RemotingDeserializable>::decode(body) {
            Ok(mut info) => {
                info.sync_derived_fields_from_properties();
                Ok(info)
            }
            Err(error) => {
                let Ok(raw_body) = std::str::from_utf8(body) else {
                    return Err(error);
                };
                let normalized = normalize_queue_table_keys(raw_body, &["mqTable", "mqPopTable"], None);
                if normalized == raw_body {
                    return Err(error);
                }
                let mut info = <Self as RemotingDeserializable>::decode_str(&normalized)?;
                info.sync_derived_fields_from_properties();
                Ok(info)
            }
        }
    }

    pub fn sync_properties_from_derived_fields(&mut self) {
        self.set_property(Self::PROP_CONSUME_TYPE, java_consume_type_name(self.consume_type));
        self.set_property(Self::PROP_CONSUME_ORDERLY, self.consume_orderly.to_string());
        self.set_property(
            Self::PROP_CONSUMER_START_TIMESTAMP,
            self.prop_consumer_start_timestamp.to_string(),
        );
    }

    pub fn sync_derived_fields_from_properties(&mut self) {
        if let Some(value) = self.properties.get(Self::PROP_CONSUME_TYPE) {
            self.consume_type = match value.as_str() {
                "CONSUME_PASSIVELY" | "ConsumePassively" => ConsumeType::ConsumePassively,
                "CONSUME_POP" | "ConsumePop" => ConsumeType::ConsumePop,
                _ => ConsumeType::ConsumeActively,
            };
        }
        if let Some(value) = self.properties.get(Self::PROP_CONSUME_ORDERLY) {
            self.consume_orderly = value == "true";
        }
        if let Some(value) = self.properties.get(Self::PROP_CONSUMER_START_TIMESTAMP) {
            if let Ok(timestamp) = value.parse::<u64>() {
                self.prop_consumer_start_timestamp = timestamp;
            }
        }
    }
}

fn java_consume_type_name(consume_type: ConsumeType) -> &'static str {
    match consume_type {
        ConsumeType::ConsumeActively => "CONSUME_ACTIVELY",
        ConsumeType::ConsumePassively => "CONSUME_PASSIVELY",
        ConsumeType::ConsumePop => "CONSUME_POP",
    }
}

fn append_process_queue_map(output: &mut String, table: &BTreeMap<MessageQueue, ProcessQueueInfo>) -> Result<()> {
    for (index, (queue, info)) in table.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        append_message_queue_object_key(output, queue)?;
        output.push(':');
        output.push_str(
            &serde_json::to_string(info)
                .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
        );
    }
    Ok(())
}

fn append_pop_process_queue_map(
    output: &mut String,
    table: &BTreeMap<MessageQueue, PopProcessQueueInfo>,
) -> Result<()> {
    for (index, (queue, info)) in table.iter().enumerate() {
        if index > 0 {
            output.push(',');
        }
        append_message_queue_object_key(output, queue)?;
        output.push(':');
        output.push_str(
            &serde_json::to_string(info)
                .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))?,
        );
    }
    Ok(())
}

impl Display for ConsumerRunningInfo {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("\n\n#Consumer Subscription#\n")?;
        for (index, subscription) in self.subscription_set.iter().enumerate() {
            writeln!(
                f,
                "{} Topic: {} ClassFilter: {} SubExpression: {}",
                index + 1,
                subscription.topic,
                subscription.class_filter_mode,
                subscription.sub_string
            )?;
        }

        f.write_str("\n\n#Consumer Offset#\n")?;
        f.write_str("#Topic #Broker Name #QID #Consumer Offset\n")?;
        for (queue, info) in &self.mq_table {
            writeln!(
                f,
                "{}  {}  {}  {}",
                queue.topic_str(),
                queue.broker_name(),
                queue.queue_id(),
                info.commit_offset
            )?;
        }

        f.write_str("\n\n#Consumer MQ Detail#\n")?;
        f.write_str("#Topic #Broker Name #QID #ProcessQueueInfo\n")?;
        for (queue, info) in &self.mq_table {
            writeln!(
                f,
                "{}  {}  {}  {info}",
                queue.topic_str(),
                queue.broker_name(),
                queue.queue_id()
            )?;
        }

        f.write_str("\n\n#Consumer Pop Detail#\n")?;
        f.write_str("#Topic #Broker Name #QID #ProcessQueueInfo\n")?;
        for (queue, info) in &self.mq_pop_table {
            writeln!(
                f,
                "{}  {}  {}  {info}",
                queue.topic_str(),
                queue.broker_name(),
                queue.queue_id()
            )?;
        }

        f.write_str("\n\n#Consumer RT&TPS#\n")?;
        f.write_str(
            "#Topic #Pull RT #Pull TPS #Consume RT #ConsumeOK TPS #ConsumeFailed TPS #ConsumeFailedMsgsInHour\n",
        )?;
        for (topic, status) in &self.status_table {
            writeln!(
                f,
                "{topic} {} {} {} {} {} {}",
                status.pull_rt,
                status.pull_tps,
                status.consume_rt,
                status.consume_ok_tps,
                status.consume_failed_tps,
                status.consume_failed_msgs
            )?;
        }

        f.write_str("\n\n#User Consume Info#\n")?;
        for (key, value) in &self.user_consumer_info {
            writeln!(f, "{key}: {value}")?;
        }
        Ok(())
    }
}

impl ConsumerRunningInfo {
    pub fn is_push_type(&self) -> bool {
        matches!(self.consume_type, ConsumeType::ConsumePassively)
    }

    pub fn analyze_subscription_at(
        cri_table: BTreeMap<String /* clientId */, ConsumerRunningInfo>,
        now_millis: u64,
    ) -> Result<()> {
        let mut clients = cri_table.into_values();
        let first = clients.next().ok_or_else(|| {
            crate::error::response_failure("analyze_subscription", "consumer running info table is empty")
        })?;

        let push = matches!(first.consume_type, ConsumeType::ConsumePassively);
        let start_for_a_while = now_millis.saturating_sub(first.prop_consumer_start_timestamp) > (1000 * 60 * 2);

        if push && start_for_a_while {
            let expected = first.subscriptions_without_version();
            if clients.any(|client| client.subscriptions_without_version() != expected) {
                return Err(crate::error::response_failure(
                    "analyze_subscription",
                    "different subscription in the same consumer group",
                ));
            }
        }
        Ok(())
    }

    fn subscriptions_without_version(self) -> BTreeSet<SubscriptionData> {
        self.subscription_set
            .into_iter()
            .map(|mut subscription| {
                // Each client timestamps its own subscription, even when the filters match.
                subscription.sub_version = 0;
                subscription
            })
            .collect()
    }

    pub fn analyze_process_queue_at(client_id: String, info: ConsumerRunningInfo, now_millis: u64) -> Result<String> {
        let mut sb = String::new();
        let push = matches!(info.consume_type, ConsumeType::ConsumePassively);

        let order_msg = info.consume_orderly;

        if push {
            for (k, v) in &info.mq_table {
                if order_msg {
                    if !v.locked {
                        sb.push_str(&format!(
                            "{} {} can't lock for a while, {}ms\n",
                            client_id,
                            k,
                            now_millis.saturating_sub(v.last_lock_timestamp)
                        ));
                    } else if v.droped && v.try_unlock_times > 0 {
                        sb.push_str(&format!(
                            "{} {} unlock {} times, still failed\n",
                            client_id, k, v.try_unlock_times
                        ));
                    }
                } else {
                    let diff = now_millis.saturating_sub(v.last_consume_timestamp);

                    if diff > (1000 * 60) && v.cached_msg_count > 0 {
                        sb.push_str(&format!(
                            "{} {} can't consume for a while, maybe blocked, {}ms\n",
                            client_id, k, diff
                        ));
                    }
                }
            }
        }

        Ok(sb)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn subscription_analysis_ignores_client_versions_but_detects_filter_changes() {
        let client = |version, selector: &str, expression_type: &str| {
            let mut info = ConsumerRunningInfo::new();
            info.subscription_set.insert(SubscriptionData {
                topic: "orders".into(),
                sub_string: selector.into(),
                expression_type: expression_type.into(),
                sub_version: version,
                ..Default::default()
            });
            info
        };
        for (selector, expression_type, consistent) in
            [("blue", "TAG", true), ("red", "TAG", false), ("blue", "SQL92", false)]
        {
            let clients = BTreeMap::from([
                ("client-a".to_owned(), client(100, "blue", "TAG")),
                ("client-b".to_owned(), client(200, selector, expression_type)),
            ]);
            assert_eq!(
                ConsumerRunningInfo::analyze_subscription_at(clients, 120_001).is_ok(),
                consistent
            );
        }
    }

    #[test]
    fn client_clock_ahead_preserves_subscription_startup_grace() {
        let mut first = ConsumerRunningInfo::new();
        first.prop_consumer_start_timestamp = 1001;
        let mut second = ConsumerRunningInfo::new();
        second.subscription_set.insert(SubscriptionData {
            topic: "orders".into(),
            ..Default::default()
        });
        let clients = BTreeMap::from([("a".to_owned(), first), ("b".to_owned(), second)]);
        assert!(ConsumerRunningInfo::analyze_subscription_at(clients.clone(), 1000).is_ok());
        assert!(ConsumerRunningInfo::analyze_subscription_at(clients, 121_002).is_err());
    }

    #[test]
    fn client_clock_ahead_does_not_report_a_stalled_consumer() {
        let mut info = ConsumerRunningInfo::new();
        info.mq_table.insert(
            MessageQueue::from_parts("orders", "broker-a", 0),
            ProcessQueueInfo {
                cached_msg_count: 1,
                last_consume_timestamp: 1001,
                ..Default::default()
            },
        );
        assert!(
            ConsumerRunningInfo::analyze_process_queue_at("a".into(), info.clone(), 1000)
                .unwrap()
                .is_empty()
        );
        assert!(ConsumerRunningInfo::analyze_process_queue_at("a".into(), info, 61_002)
            .unwrap()
            .contains("60001ms"));
    }

    #[test]
    fn client_clock_ahead_does_not_wrap_the_unlocked_queue_age() {
        let mut info = ConsumerRunningInfo::new();
        info.consume_orderly = true;
        info.mq_table.insert(
            MessageQueue::from_parts("orders", "broker-a", 0),
            ProcessQueueInfo {
                locked: false,
                last_lock_timestamp: 1001,
                ..Default::default()
            },
        );
        let report = ConsumerRunningInfo::analyze_process_queue_at("a".into(), info, 1000).unwrap();
        assert!(report.ends_with("can't lock for a while, 0ms\n"), "{report}");
    }

    #[test]
    fn analyze_subscription_empty_table_uses_response_process_error() {
        let error = ConsumerRunningInfo::analyze_subscription_at(BTreeMap::new(), 0)
            .expect_err("empty consumer running info should be rejected");

        assert_eq!(error.descriptor(), &rocketmq_error::PROTOCOL_RESPONSE_FAILED);
    }

    #[test]
    fn consumer_running_info_default() {
        let info = ConsumerRunningInfo::new();
        assert!(info.subscription_set.is_empty());
        assert!(info.mq_table.is_empty());
        assert!(info.mq_pop_table.is_empty());
        assert!(info.status_table.is_empty());
        assert!(info.user_consumer_info.is_empty());
        assert_eq!(info.consume_type, ConsumeType::ConsumePassively);
        assert!(!info.consume_orderly);
        assert_eq!(info.prop_consumer_start_timestamp, 0);
    }

    #[test]
    fn consumer_running_info_display() {
        let mut info = ConsumerRunningInfo::new();
        let subscription_data = SubscriptionData {
            topic: "topic".into(),
            sub_string: "*".into(),
            ..Default::default()
        };
        info.subscription_set.insert(subscription_data);

        let mq = MessageQueue::from_parts("topic", "broker", 1);
        let process_queue_info = ProcessQueueInfo {
            commit_offset: 100,
            cached_msg_min_offset: 0,
            cached_msg_max_offset: 100,
            cached_msg_count: 100,
            cached_msg_size_in_mib: 0,
            transaction_msg_min_offset: 0,
            transaction_msg_max_offset: 0,
            transaction_msg_count: 0,
            locked: false,
            try_unlock_times: 0,
            last_lock_timestamp: 0,
            droped: false,
            last_pull_timestamp: 0,
            last_consume_timestamp: 0,
        };
        info.mq_table.insert(mq.clone(), process_queue_info);

        let pop_process_queue_info = PopProcessQueueInfo::new(1, true, 2);
        info.mq_pop_table.insert(mq.clone(), pop_process_queue_info);

        let status = ConsumeStatus {
            pull_rt: 1.0,
            pull_tps: 2.0,
            consume_rt: 3.0,
            consume_ok_tps: 4.0,
            consume_failed_tps: 5.0,
            consume_failed_msgs: 6,
        };

        info.status_table.insert("clientId".to_string(), status);
        info.user_consumer_info
            .insert("userKey".to_string(), "userValue".to_string());

        let display = format!("{}", info);
        assert!(display.contains("#Consumer Subscription#"));
        assert!(display.contains("Topic: topic"));
        assert!(display.contains("#Consumer Offset#"));
        assert!(display.contains("broker"));
        assert!(display.contains("100"));
        assert!(display.contains("#Consumer MQ Detail#"));
        assert!(display.contains("#Consumer Pop Detail#"));
        assert!(display.contains("#Consumer RT&TPS#"));
        assert!(display.contains("clientId"));
        assert!(display.contains("#User Consume Info#"));
        assert!(display.contains("userKey: userValue"));
    }

    #[test]
    fn queue_table_names_in_subscriptions_do_not_hide_offsets() {
        for topic in ["mqTable", "mqPopTable", "offsetTable"] {
            let mut info = ConsumerRunningInfo::new();
            info.subscription_set.insert(SubscriptionData {
                topic: topic.into(),
                ..Default::default()
            });
            let queue = MessageQueue::from_parts(topic, "broker", 1);
            info.mq_table.insert(
                queue.clone(),
                ProcessQueueInfo {
                    commit_offset: 123,
                    ..Default::default()
                },
            );
            info.mq_pop_table
                .insert(queue.clone(), PopProcessQueueInfo::new(3, false, 11));

            let decoded = ConsumerRunningInfo::decode(&info.encode_java_compatible().unwrap()).unwrap();
            assert_eq!(decoded.subscription_set, info.subscription_set);
            assert_eq!(decoded.mq_table[&queue].commit_offset, 123);
            assert_eq!(decoded.mq_pop_table[&queue].wait_ack_count(), 3);
        }
    }

    #[test]
    fn consumer_running_info_java_compatible_encode_decode_preserves_mq_tables() {
        let mut info = ConsumerRunningInfo::new();
        info.consume_type = ConsumeType::ConsumePassively;
        info.consume_orderly = true;
        info.prop_consumer_start_timestamp = 12345;
        info.sync_properties_from_derived_fields();

        let mq = MessageQueue::from_parts("topic", "broker", 1);
        let process_queue_info = ProcessQueueInfo {
            commit_offset: 100,
            cached_msg_min_offset: 10,
            cached_msg_max_offset: 100,
            cached_msg_count: 3,
            cached_msg_size_in_mib: 1,
            transaction_msg_min_offset: 0,
            transaction_msg_max_offset: 0,
            transaction_msg_count: 0,
            locked: true,
            try_unlock_times: 0,
            last_lock_timestamp: 7,
            droped: false,
            last_pull_timestamp: 8,
            last_consume_timestamp: 9,
        };
        info.mq_table.insert(mq.clone(), process_queue_info);
        info.mq_pop_table
            .insert(mq.clone(), PopProcessQueueInfo::new(2, false, 11));

        let encoded = info
            .encode_java_compatible()
            .expect("consumer running info should encode");
        let encoded_text = std::str::from_utf8(&encoded).expect("encoded body should be utf8");
        assert!(encoded_text.contains("\"mqTable\":{{\"topic\":\"topic\""));

        assert!(encoded_text.contains("\"cachedMsgSizeInMiB\":1"));
        let java_info = ConsumerRunningInfo::decode(&encoded).expect("decode Java queue statistics");
        assert_eq!(java_info.mq_table[&mq].cached_msg_size_in_mib, 1);

        let legacy_body = encoded_text.replace("cachedMsgSizeInMiB", "cachedMsgSizeInMib");
        let legacy_info = ConsumerRunningInfo::decode(legacy_body.as_bytes()).expect("decode legacy queue statistics");
        assert_eq!(legacy_info.mq_table[&mq].cached_msg_size_in_mib, 1);

        let decoded = ConsumerRunningInfo::decode(&encoded).expect("consumer running info should decode");
        assert_eq!(decoded.mq_table.get(&mq).map(|item| item.commit_offset), Some(100));
        assert_eq!(decoded.mq_pop_table.get(&mq).map(|item| item.wait_ack_count()), Some(2));
        assert_eq!(
            decoded
                .properties
                .get(ConsumerRunningInfo::PROP_CONSUME_TYPE)
                .map(String::as_str),
            Some("CONSUME_PASSIVELY")
        );
        assert!(decoded.consume_orderly);
        assert_eq!(decoded.prop_consumer_start_timestamp, 12345);
    }

    #[test]
    fn consumer_running_info_java_compatible_encode_writes_cached_msg_size_in_mib_java_key() {
        let mut info = ConsumerRunningInfo::new();
        let mq = MessageQueue::from_parts("topic", "broker", 1);
        info.mq_table.insert(
            mq.clone(),
            ProcessQueueInfo {
                commit_offset: 100,
                cached_msg_count: 3,
                cached_msg_size_in_mib: 7,
                ..Default::default()
            },
        );

        let encoded = info
            .to_java_compatible_json()
            .expect("consumer running info should encode");
        assert!(encoded.contains("\"cachedMsgSizeInMiB\":7"), "{encoded}");
        assert!(!encoded.contains("cachedMsgSizeInMib"), "{encoded}");

        let decoded = ConsumerRunningInfo::decode(encoded.as_bytes()).expect("consumer running info should decode");
        assert_eq!(decoded.mq_table[&mq].cached_msg_size_in_mib, 7);
    }
}
