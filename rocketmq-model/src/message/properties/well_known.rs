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

//! Typed reads of well-known system properties, parsed like Java's `Message` getters.

use super::Properties;
use super::SystemKey;
use crate::common::message::MessageConst;

impl Properties {
    /// Returns the owned message keys parsed from the space-separated `KEYS` property.
    ///
    /// Skips empty entries and preserves the order of the remaining keys.
    /// Returns `None` when the property is absent and `Some(Vec::new())`
    /// when the property is present and contains only spaces.
    pub fn keys(&self) -> Option<Vec<String>> {
        self.get(SystemKey::Keys).map(|keys| {
            keys.split(MessageConst::KEY_SEPARATOR)
                .filter(|key| !key.is_empty())
                .map(str::to_string)
                .collect()
        })
    }

    pub fn delay_time_sec(&self) -> Option<u64> {
        self.get(SystemKey::DelayTimeSec)?.parse().ok()
    }

    pub fn delay_time_ms(&self) -> Option<u64> {
        self.get(SystemKey::DelayTimeMs)?.parse().ok()
    }

    pub fn deliver_time_ms(&self) -> Option<u64> {
        self.get(SystemKey::DeliverTimeMs)?.parse().ok()
    }

    pub fn buyer_id(&self) -> Option<&str> {
        self.get(SystemKey::BuyerId)
    }

    /// Whether the producer waits for the store to confirm the write: `true` unless the property
    /// is present and not `true` in any letter case, as Java's `Boolean.parseBoolean` reads it.
    pub fn wait_store_msg_ok(&self) -> bool {
        self.get(SystemKey::WaitStoreMsgOk)
            .is_none_or(|value| value.eq_ignore_ascii_case("true"))
    }

    pub fn origin_message_id(&self) -> Option<&str> {
        self.get(SystemKey::OriginMessageId)
    }

    pub fn retry_topic(&self) -> Option<&str> {
        self.get(SystemKey::RetryTopic)
    }

    pub fn real_topic(&self) -> Option<&str> {
        self.get(SystemKey::RealTopic)
    }

    pub fn real_queue_id(&self) -> Option<i32> {
        self.get(SystemKey::RealQueueId)?.parse().ok()
    }

    pub fn unique_client_msg_id(&self) -> Option<&str> {
        self.get(SystemKey::UniqueClientMsgId)
    }

    pub fn producer_group(&self) -> Option<&str> {
        self.get(SystemKey::ProducerGroup)
    }

    pub fn instance_id(&self) -> Option<&str> {
        self.get(SystemKey::InstanceId)
    }

    pub fn correlation_id(&self) -> Option<&str> {
        self.get(SystemKey::CorrelationId)
    }

    pub fn message_type(&self) -> Option<&str> {
        self.get(SystemKey::MessageType)
    }

    pub fn trace_switch(&self) -> bool {
        self.get(SystemKey::TraceSwitch) == Some("true")
    }

    /// Returns the ID a transaction listener sees for a prepared transaction message: its
    /// `UNIQ_KEY`, which is what Java's producer stores as the transaction ID after sending the
    /// half message. The ID is not a field of the wire format.
    pub fn prepared_transaction_id(&self) -> Option<&str> {
        if self.get(SystemKey::TransactionPrepared)?.eq_ignore_ascii_case("true") {
            self.get(SystemKey::UniqueClientMsgId)
        } else {
            None
        }
    }

    /// Returns the message priority, or `-1` like Java when missing or invalid.
    pub fn priority(&self) -> i32 {
        self.get(SystemKey::Priority)
            .and_then(|value| value.parse().ok())
            .unwrap_or(-1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wait_store_msg_ok_matches_java_boolean_parse_semantics() {
        let mut properties = Properties::new();
        assert!(properties.wait_store_msg_ok());
        for (value, expected) in [("true", true), ("TRUE", true), ("false", false), ("yes", false)] {
            properties.set(SystemKey::WaitStoreMsgOk, value).unwrap();
            assert_eq!(properties.wait_store_msg_ok(), expected, "{value}");
        }
    }

    #[test]
    fn priority_matches_java_default_and_parse_semantics() {
        let mut properties = Properties::new();
        assert_eq!(properties.priority(), -1);
        properties.set(SystemKey::Priority, "7").unwrap();
        assert_eq!(properties.priority(), 7);
        properties.set(SystemKey::Priority, "invalid").unwrap();
        assert_eq!(properties.priority(), -1);
    }

    #[test]
    fn keys_skip_empty_entries() {
        let mut properties = Properties::new();
        assert_eq!(properties.keys(), None);
        properties.set(SystemKey::Keys, "a  b").unwrap();
        assert_eq!(properties.keys(), Some(vec!["a".to_string(), "b".to_string()]));
    }
}
