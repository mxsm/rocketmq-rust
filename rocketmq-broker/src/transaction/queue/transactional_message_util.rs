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

use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_store::append::AppendMessage;

pub struct TransactionalMessageUtil;

impl TransactionalMessageUtil {
    pub const REMOVE_TAG: &'static str = "d";
    pub const CHARSET: &'static str = "UTF-8";
    pub const OFFSET_SEPARATOR: &'static str = ",";
    pub const TRANSACTION_ID: &'static str = "__transactionId__";

    #[inline(always)]
    pub const fn build_op_topic() -> &'static str {
        TopicValidator::RMQ_SYS_TRANS_OP_HALF_TOPIC
    }
    #[inline(always)]
    pub const fn build_half_topic() -> &'static str {
        TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC
    }
    #[inline(always)]
    pub const fn build_consumer_group() -> &'static str {
        mix_all::CID_SYS_RMQ_TRANS
    }

    /// Restores a half message's producer route for transfer to another Broker.
    pub fn restore_half_append(mut append: AppendMessage) -> AppendMessage {
        let flags = append.sys_flag().bits() | MessageSysFlag::TRANSACTION_PREPARED_TYPE;
        let message = append.message_mut();
        let topic = message
            .properties()
            .get_owned(MessageConst::PROPERTY_REAL_TOPIC)
            .unwrap_or_default();
        let queue_id = message
            .property(MessageConst::PROPERTY_REAL_QUEUE_ID)
            .and_then(|value| value.parse().ok())
            .unwrap_or_default();
        if let Some(id) = message
            .properties()
            .get_owned(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        {
            *message.transaction_id_mut() = Some(id);
        }
        message.set_topic(topic);
        let properties = message.properties_mut();
        properties.put(MessageConst::PROPERTY_TRANSACTION_PREPARED.into(), "true".into());
        properties.remove(MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET);
        properties.remove(MessageConst::PROPERTY_REAL_QUEUE_ID);
        append.metadata_mut().queue_id = queue_id;
        append.metadata_mut().sys_flag = rocketmq_model::message::SysFlag::from_bits(flags);
        append
    }

    pub fn get_immunity_time(check_immunity_time_str: &str, transaction_timeout: u64) -> u64 {
        let mut check_immunity_time = 0;

        if let Ok(parsed_time) = check_immunity_time_str.parse::<u64>() {
            check_immunity_time = parsed_time.saturating_mul(1000);
        }

        if check_immunity_time < transaction_timeout {
            check_immunity_time = transaction_timeout;
        }
        check_immunity_time
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_op_topic_returns_correct_topic() {
        assert_eq!(
            TransactionalMessageUtil::build_op_topic(),
            TopicValidator::RMQ_SYS_TRANS_OP_HALF_TOPIC
        );
    }

    #[test]
    fn build_half_topic_returns_correct_topic() {
        assert_eq!(
            TransactionalMessageUtil::build_half_topic(),
            TopicValidator::RMQ_SYS_TRANS_HALF_TOPIC
        );
    }

    #[test]
    fn build_consumer_group_returns_correct_group() {
        assert_eq!(
            TransactionalMessageUtil::build_consumer_group(),
            mix_all::CID_SYS_RMQ_TRANS
        );
    }

    #[test]
    fn restored_half_append_preserves_the_original_body_wait_and_transaction_id() {
        let mut message = rocketmq_model::common::message::message_single::Message::default();
        message.set_topic(TransactionalMessageUtil::build_half_topic().into());
        message.set_body(Some(bytes::Bytes::from_static(b"order")));
        for (key, value) in [
            (MessageConst::PROPERTY_TAGS, "TagA"),
            (MessageConst::PROPERTY_REAL_TOPIC, "orders"),
            (MessageConst::PROPERTY_REAL_QUEUE_ID, "3"),
            (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "unique-order"),
            (MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "false"),
            (MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET, "7"),
        ] {
            message.properties_mut().try_put(key.into(), value.into()).unwrap();
        }
        let restored = TransactionalMessageUtil::restore_half_append(
            AppendMessage::from_request(message, Default::default()).unwrap(),
        );
        assert_eq!(restored.topic(), "orders");
        assert_eq!(restored.queue_id(), 3);
        assert_eq!(restored.message().transaction_id(), Some("unique-order"));
        assert_eq!(restored.message().body_slice(), b"order");
        let stored = restored.message().properties().as_wire().unwrap();
        assert_eq!(stored.get(MessageConst::PROPERTY_TRANSACTION_PREPARED), Some("true"));
        assert_eq!(stored.get(MessageConst::PROPERTY_TAGS), Some("TagA"));
        assert_eq!(stored.get(MessageConst::PROPERTY_WAIT_STORE_MSG_OK), Some("false"));
        assert_eq!(stored.get(MessageConst::PROPERTY_REAL_QUEUE_ID), None);
        assert_eq!(
            stored.get(MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET),
            None
        );
        assert_eq!(
            MessageSysFlag::get_transaction_value(restored.sys_flag().bits()),
            MessageSysFlag::TRANSACTION_PREPARED_TYPE
        );
    }

    #[test]
    fn get_immunity_time_with_valid_time_string() {
        let immunity_time = TransactionalMessageUtil::get_immunity_time("10", 5000);
        assert_eq!(immunity_time, 10000);
    }

    #[test]
    fn get_immunity_time_with_invalid_time_string() {
        let immunity_time = TransactionalMessageUtil::get_immunity_time("invalid", 5000);
        assert_eq!(immunity_time, 5000);
    }

    #[test]
    fn get_immunity_time_with_time_less_than_transaction_timeout() {
        let immunity_time = TransactionalMessageUtil::get_immunity_time("3", 5000);
        assert_eq!(immunity_time, 5000);
    }

    #[test]
    fn get_immunity_time_saturates_on_overflowing_value() {
        let immunity_time = TransactionalMessageUtil::get_immunity_time("18446744073709551615", 5000);
        assert_eq!(immunity_time, u64::MAX);
    }
}
