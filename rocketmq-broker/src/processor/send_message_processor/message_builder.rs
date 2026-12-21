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

use super::SendMessagePolicy;
use super::{RemotingCommand, SendMessageRequestHeader};
use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::timer_request::normalize_timer_request_fields;
use rocketmq_model::common::message::timer_request::TimerPolicySnapshot;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all::RETRY_GROUP_TOPIC_PREFIX;
use rocketmq_model::common::producer::HandleV1;
use rocketmq_model::message::EncodedProperties;
use rocketmq_model::message::Properties;
use rocketmq_model::message::PropertyError;
use rocketmq_model::message::SysFlag;
use rocketmq_runtime::common::time_utils;
use rocketmq_store::append::{AppendError, AppendMessage, AppendMetadata};
use rocketmq_store::TIMER_TOPIC;
use std::net::SocketAddr;

pub(in crate::processor) fn append_from_send_request(
    policy: &SendMessagePolicy,
    inbound_peer: SocketAddr,
    request: &RemotingCommand,
    header: &SendMessageRequestHeader,
    properties: Properties,
    queue_id: i32,
) -> Result<AppendMessage, AppendError> {
    let mut message = Message::default();
    message.set_topic(header.topic.clone());
    message.set_flag(header.flag);
    message.set_body(request.body().cloned());
    *message.properties_mut() = properties;
    AppendMessage::from_request(
        message,
        AppendMetadata {
            queue_id,
            sys_flag: SysFlag::from_bits(header.sys_flag),
            born_timestamp: header.born_timestamp,
            born_host: inbound_peer.into(),
            store_host: policy.store_host.into(),
            reconsume_times: header.reconsume_times.unwrap_or_default(),
            prepared_transaction_offset: 0,
        },
    )
}

pub(super) fn recall_handle_topic_and_timestamp(
    message: &Message,
    timer_max_delay_sec: u64,
    timer_precision_ms: u64,
) -> Option<(CheetahString, i64)> {
    if let Some(real_topic) = message.property(MessageConst::PROPERTY_REAL_TOPIC) {
        let timestamp = message
            .property(MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS)
            .and_then(|value| value.parse::<i64>().ok())
            .or_else(|| {
                message
                    .property(MessageConst::PROPERTY_TIMER_OUT_MS)
                    .and_then(|value| value.parse::<i64>().ok())
                    .and_then(|timer_out_ms| i64::try_from(timer_precision_ms).ok()?.checked_add(timer_out_ms))
            })?;
        return Some((CheetahString::from_slice(real_topic), timestamp));
    }

    let properties = message.properties();
    let delay_sec = properties.get(MessageConst::PROPERTY_TIMER_DELAY_SEC);
    let delay_ms = properties.get(MessageConst::PROPERTY_TIMER_DELAY_MS);
    let deliver_ms = properties.get(MessageConst::PROPERTY_TIMER_DELIVER_MS);
    if delay_sec.is_none() && delay_ms.is_none() && deliver_ms.is_none() {
        return None;
    }
    if message.delay_time_level() > 0 || message.topic().as_str() == TIMER_TOPIC {
        return None;
    }

    let max_delay_ms = timer_max_delay_sec.checked_mul(1000)?;
    let policy = TimerPolicySnapshot::try_new(timer_precision_ms, max_delay_ms).ok()?;
    let now = time_utils::current_millis();
    let normalized = normalize_timer_request_fields(delay_sec, delay_ms, deliver_ms, now, policy).ok()?;
    let timestamp = i64::try_from(normalized.original_deliver_ms).ok()?;
    Some((message.topic().clone(), timestamp))
}

/// Builds the recall handle of a timer message, or `None` for any other message and for retry
/// topics.
pub(super) fn build_recall_handle(
    message: &Message,
    timer_max_delay_sec: u64,
    timer_precision_ms: u64,
    broker_name: &CheetahString,
) -> Option<CheetahString> {
    let (real_topic, timestamp) = recall_handle_topic_and_timestamp(message, timer_max_delay_sec, timer_precision_ms)?;
    if real_topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) {
        return None;
    }
    let uniq_id = MessageClientIDSetter::get_uniq_id(message)?;
    Some(CheetahString::from_string(HandleV1::build_handle(
        real_topic,
        broker_name.clone(),
        timestamp.to_string(),
        uniq_id,
    )))
}

pub(super) fn should_create_uniq_key(properties: &Properties) -> bool {
    properties
        .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .is_none_or(str::is_empty)
}

/// Renders the region and trace switch that the Broker adds to every message it persists.
pub(super) fn region_and_trace_properties(region_id: &str, trace_on: bool) -> Result<EncodedProperties, PropertyError> {
    EncodedProperties::new(&[
        (MessageConst::PROPERTY_MSG_REGION, region_id),
        (
            MessageConst::PROPERTY_TRACE_SWITCH,
            if trace_on { "true" } else { "false" },
        ),
    ])
}

/// Adds the Broker's region and trace switch to the message that will be persisted.
pub(crate) fn enrich_send_message_properties(
    properties: &mut Properties,
    policy: &SendMessagePolicy,
) -> Result<(), PropertyError> {
    match &policy.region_and_trace {
        Ok(region_and_trace) => properties.set_encoded(region_and_trace),
        Err(error) => Err(*error),
    }
}

/// Whether a client-supplied property is one only the Broker may set.
pub(super) fn is_broker_reserved_property(name: &str) -> bool {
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

#[cfg(test)]
mod tests {
    use super::*;
    use rocketmq_store::MessageStoreConfig;

    fn recall_handle_topic_and_timestamp_with_defaults(message: &Message) -> Option<(CheetahString, i64)> {
        let config = MessageStoreConfig::default();
        recall_handle_topic_and_timestamp(message, config.timer_max_delay_sec, config.timer_precision_ms)
    }

    fn message_with_topic(topic: &str) -> Message {
        let mut message = Message::default();
        message.set_topic(CheetahString::from_slice(topic));
        message
    }

    #[test]
    fn recall_handle_timestamp_uses_transformed_timer_properties() {
        let mut message = message_with_topic(TIMER_TOPIC);
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_TIMER_OUT_MS, "123000")
            .unwrap();
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_REAL_TOPIC, "RecallTopic")
            .unwrap();

        let (topic, timestamp) = recall_handle_topic_and_timestamp_with_defaults(&message).expect("recall data");

        assert_eq!(topic, "RecallTopic");
        assert_eq!(timestamp, 124000);
    }

    #[test]
    fn recall_handle_timestamp_uses_absolute_deliver_time_before_store_transform() {
        let now = time_utils::current_millis();
        let deliver_ms = ((now + 60_000) / 1000) * 1000;
        let mut message = message_with_topic("RecallTopic");
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_TIMER_DELIVER_MS, &deliver_ms.to_string())
            .unwrap();

        let (topic, timestamp) = recall_handle_topic_and_timestamp_with_defaults(&message).expect("recall data");

        assert_eq!(topic, "RecallTopic");
        assert_eq!(timestamp, i64::try_from(deliver_ms).unwrap());
    }

    #[test]
    fn recall_handle_timestamp_uses_timer_delay_ms_before_store_transform() {
        let mut message = message_with_topic("RecallTopic");
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_TIMER_DELAY_MS, "60000")
            .unwrap();

        let now = time_utils::current_millis();
        let (topic, timestamp) = recall_handle_topic_and_timestamp_with_defaults(&message).expect("recall data");

        assert_eq!(topic, "RecallTopic");
        let min_expected = i64::try_from(now + 60_000).unwrap();
        let max_expected = i64::try_from(time_utils::current_millis() + 60_000).unwrap();
        assert!(
            (min_expected..=max_expected).contains(&timestamp),
            "timestamp {timestamp} should be derived from timer delay ms"
        );
    }

    #[test]
    fn recall_handle_timestamp_uses_timer_delay_sec_before_store_transform() {
        let mut message = message_with_topic("RecallTopic");
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_TIMER_DELAY_SEC, "60")
            .unwrap();

        let now = time_utils::current_millis();
        let (topic, timestamp) = recall_handle_topic_and_timestamp_with_defaults(&message).expect("recall data");

        assert_eq!(topic, "RecallTopic");
        let min_expected = i64::try_from(now + 60_000).unwrap();
        let max_expected = i64::try_from(time_utils::current_millis() + 60_000).unwrap();
        assert!(
            (min_expected..=max_expected).contains(&timestamp),
            "timestamp {timestamp} should be derived from timer delay sec"
        );
    }

    #[test]
    fn messages_without_a_timer_property_have_no_recall_handle() {
        let mut message = message_with_topic("PlainTopic");
        assert_eq!(recall_handle_topic_and_timestamp_with_defaults(&message), None);
        message.set_tags("TagA").unwrap();
        message.set_delay_time_level(3).unwrap();
        assert_eq!(recall_handle_topic_and_timestamp_with_defaults(&message), None);
        // A timer property does not override a delay level or the timer topic.
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_TIMER_DELAY_SEC, "60")
            .unwrap();
        assert_eq!(recall_handle_topic_and_timestamp_with_defaults(&message), None);
    }

    #[test]
    fn region_and_trace_are_stored_as_if_set_one_after_the_other() {
        let timer = |name: &str| format!("KEYS\u{1}k\u{2}{name}\u{1}60000\u{2}");
        let received = [
            String::new(),
            "UNIQ_KEY\u{1}id\u{2}WAIT\u{1}true\u{2}TAGS\u{1}TagA".to_owned(),
            "MSG_REGION\u{1}client\u{2}KEYS\u{1}k\u{2}".to_owned(),
            "TRACE_ON\u{1}false\u{2}KEYS\u{1}k\u{2}".to_owned(),
            "REAL_TOPIC\u{1}T\u{2}DELAY\u{1}3\u{2}".to_owned(),
            timer(MessageConst::PROPERTY_TIMER_DELAY_SEC),
            timer(MessageConst::PROPERTY_TIMER_DELAY_MS),
            timer(MessageConst::PROPERTY_TIMER_DELIVER_MS),
        ];
        for (region, trace_on) in [("DefaultRegion", true), ("region-b", false), ("", true)] {
            let region_and_trace = region_and_trace_properties(region, trace_on).unwrap();
            for received in &received {
                let mut expected = Properties::from_text(received.as_str().into()).unwrap();
                let mut stored = expected.clone();
                expected.set(MessageConst::PROPERTY_MSG_REGION, region).unwrap();
                expected
                    .set(MessageConst::PROPERTY_TRACE_SWITCH, &trace_on.to_string())
                    .unwrap();
                stored.set_encoded(&region_and_trace).unwrap();
                assert_eq!(stored.to_wire_string(), expected.to_wire_string());
            }
        }
        assert_eq!(
            region_and_trace_properties("a\u{2}b", true).unwrap_err(),
            PropertyError::InvalidValue
        );
    }

    #[test]
    fn filters_only_broker_owned_input_and_preserves_the_received_header() {
        use crate::processor::send_message_processor::ParsedSendRequest;
        use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader;

        let mut raw = String::from("KEYS\u{1}order-1\u{2}MSG_REGION\u{1}client-region\u{2}");
        let restricted = [
            MessageConst::PROPERTY_POP_CK,
            MessageConst::PROPERTY_TIMER_ORIGINAL_DELIVER_MS,
            MessageConst::PROPERTY_TIMER_DELIVERY_TOKEN,
            MessageConst::PROPERTY_TIMER_ID,
            MessageConst::PROPERTY_TIMER_OWNER_EPOCH,
            MessageConst::PROPERTY_TIMER_LANE,
            MessageConst::PROPERTY_TIMER_GENERATION,
            MessageConst::TIMER_ENGINE_TYPE,
            MessageConst::PROPERTY_TIMER_FORMAT_VERSION,
            MessageConst::PROPERTY_TIMER_POLICY_FINGERPRINT,
        ];
        for key in restricted {
            raw.push_str(key);
            raw.push_str("\u{1}client-value\u{2}");
        }
        let header = SendMessageRequestHeader {
            properties: Some(raw.clone().into()),
            ..Default::default()
        };
        let mut request = ParsedSendRequest::from_header(header).unwrap();
        let region_and_trace = region_and_trace_properties("region-a", true).unwrap();
        request.properties.set_encoded(&region_and_trace).unwrap();
        assert_eq!(request.header.properties.as_deref(), Some(raw.as_str()));
        assert_eq!(request.properties.get(MessageConst::PROPERTY_KEYS), Some("order-1"));
        assert_eq!(
            request.properties.get(MessageConst::PROPERTY_MSG_REGION),
            Some("region-a")
        );
        assert_eq!(
            request.properties.get(MessageConst::PROPERTY_TRACE_SWITCH),
            Some("true")
        );
        assert!(restricted.iter().all(|key| request.properties.get(key).is_none()));
        assert!(should_create_uniq_key(&request.properties));
        request
            .properties
            .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "java-uniq-id")
            .unwrap();
        assert!(!should_create_uniq_key(&request.properties));
    }
}
