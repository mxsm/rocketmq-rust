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

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::message_property::MessageProperties;
use rocketmq_model::common::message::timer_request::normalize_timer_request_fields;
use rocketmq_model::common::message::timer_request::TimerPolicySnapshot;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::PropertyError;
use rocketmq_runtime::common::time_utils;
use rocketmq_store::TIMER_TOPIC;

pub(super) fn recall_handle_topic_and_timestamp(
    message: &MessageExtBrokerInner,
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
        return Some((real_topic, timestamp));
    }

    if message.message_ext_inner.message.delay_time_level() > 0 || message.topic().as_str() == TIMER_TOPIC {
        return None;
    }

    let max_delay_ms = timer_max_delay_sec.checked_mul(1000)?;
    let policy = TimerPolicySnapshot::try_new(timer_precision_ms, max_delay_ms).ok()?;
    let now = time_utils::current_millis();
    let properties = message.message_ext_inner.message.properties();
    let normalized = normalize_timer_request_fields(
        properties.get_str(MessageConst::PROPERTY_TIMER_DELAY_SEC),
        properties.get_str(MessageConst::PROPERTY_TIMER_DELAY_MS),
        properties.get_str(MessageConst::PROPERTY_TIMER_DELIVER_MS),
        now,
        policy,
    )
    .ok()?;
    let timestamp = i64::try_from(normalized.original_deliver_ms).ok()?;
    Some((message.topic().clone(), timestamp))
}

pub(super) fn should_create_uniq_key(properties: &MessageProperties) -> bool {
    properties
        .get_str(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .is_none_or(str::is_empty)
}

/// Adds the Broker's region and trace switch to the message that will be persisted.
pub(super) fn enrich_send_message_properties(
    properties: &mut MessageProperties,
    region_id: CheetahString,
    trace_on: bool,
) -> Result<(), PropertyError> {
    properties.try_put(
        CheetahString::from_static_str(MessageConst::PROPERTY_MSG_REGION),
        region_id,
    )?;
    properties.try_put(
        CheetahString::from_static_str(MessageConst::PROPERTY_TRACE_SWITCH),
        CheetahString::from_static_str(if trace_on { "true" } else { "false" }),
    )
}

/// Supplies the legacy single-record encoder with the completed property text.
pub(super) fn prepare_store_properties(inner: &mut MessageExtBrokerInner) -> Result<(), PropertyError> {
    inner.properties_string = inner.message_ext_inner.message.properties().as_wire()?.to_wire_string();
    Ok(())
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

    fn recall_handle_topic_and_timestamp_with_defaults(
        message: &MessageExtBrokerInner,
    ) -> Option<(CheetahString, i64)> {
        let config = MessageStoreConfig::default();
        recall_handle_topic_and_timestamp(message, config.timer_max_delay_sec, config.timer_precision_ms)
    }

    fn message_with_topic(topic: &str) -> MessageExtBrokerInner {
        let mut message = MessageExtBrokerInner::default();
        message
            .message_ext_inner
            .message
            .set_topic(CheetahString::from_slice(topic));
        message
    }

    #[test]
    fn recall_handle_timestamp_uses_transformed_timer_properties() {
        let mut message = message_with_topic(TIMER_TOPIC);
        message.message_ext_inner.message.properties_mut().put(
            CheetahString::from_static_str(MessageConst::PROPERTY_TIMER_OUT_MS),
            CheetahString::from_static_str("123000"),
        );
        message.message_ext_inner.message.properties_mut().put(
            CheetahString::from_static_str(MessageConst::PROPERTY_REAL_TOPIC),
            CheetahString::from_static_str("RecallTopic"),
        );

        let (topic, timestamp) = recall_handle_topic_and_timestamp_with_defaults(&message).expect("recall data");

        assert_eq!(topic, "RecallTopic");
        assert_eq!(timestamp, 124000);
    }

    #[test]
    fn recall_handle_timestamp_uses_absolute_deliver_time_before_store_transform() {
        let now = time_utils::current_millis();
        let deliver_ms = ((now + 60_000) / 1000) * 1000;
        let mut message = message_with_topic("RecallTopic");
        message.message_ext_inner.message.properties_mut().put(
            CheetahString::from_static_str(MessageConst::PROPERTY_TIMER_DELIVER_MS),
            CheetahString::from_string(deliver_ms.to_string()),
        );

        let (topic, timestamp) = recall_handle_topic_and_timestamp_with_defaults(&message).expect("recall data");

        assert_eq!(topic, "RecallTopic");
        assert_eq!(timestamp, i64::try_from(deliver_ms).unwrap());
    }

    #[test]
    fn recall_handle_timestamp_uses_timer_delay_ms_before_store_transform() {
        let mut message = message_with_topic("RecallTopic");
        message.message_ext_inner.message.properties_mut().put(
            CheetahString::from_static_str(MessageConst::PROPERTY_TIMER_DELAY_MS),
            CheetahString::from_static_str("60000"),
        );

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
        message.message_ext_inner.message.properties_mut().put(
            CheetahString::from_static_str(MessageConst::PROPERTY_TIMER_DELAY_SEC),
            CheetahString::from_static_str("60"),
        );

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
        enrich_send_message_properties(&mut request.properties, "region-a".into(), true).unwrap();
        assert_eq!(request.header.properties.as_deref(), Some(raw.as_str()));
        assert_eq!(request.properties.get_str(MessageConst::PROPERTY_KEYS), Some("order-1"));
        assert_eq!(
            request.properties.get_str(MessageConst::PROPERTY_MSG_REGION),
            Some("region-a")
        );
        assert_eq!(
            request.properties.get_str(MessageConst::PROPERTY_TRACE_SWITCH),
            Some("true")
        );
        assert!(restricted.iter().all(|key| !request.properties.contains_key(key)));
        assert!(should_create_uniq_key(&request.properties));
        request
            .properties
            .try_put(
                MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX.into(),
                "java-uniq-id".into(),
            )
            .unwrap();
        assert!(!should_create_uniq_key(&request.properties));
        let mut inner = MessageExtBrokerInner::default();
        *inner.message_ext_inner.message.properties_mut() = request.properties;
        prepare_store_properties(&mut inner).unwrap();
        let stored = rocketmq_protocol::common::message::message_decoder::string_to_message_properties(Some(
            &inner.properties_string,
        ));
        assert_eq!(stored.get(MessageConst::PROPERTY_MSG_REGION).unwrap(), "region-a");
        assert_eq!(
            stored
                .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                .unwrap(),
            "java-uniq-id"
        );
        assert!(restricted.iter().all(|key| !stored.contains_key(*key)));
    }
}
