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

mod storage;

pub use storage::MessageProperties;

use crate::common::message::MessageConst;
use crate::message::SystemKey;

impl MessageProperties {
    // Convenience accessors for well-known properties

    /// Returns the tags, if any.
    #[inline]
    pub fn tags(&self) -> Option<&str> {
        self.get(SystemKey::Tags)
    }

    /// Returns the keys as a vector, if any.
    pub fn keys(&self) -> Option<Vec<String>> {
        self.get(SystemKey::Keys).map(|s| {
            s.split(MessageConst::KEY_SEPARATOR)
                .filter(|k| !k.is_empty())
                .map(|k| k.to_string())
                .collect()
        })
    }

    /// Returns the delay time level.
    pub fn delay_level(&self) -> Option<i32> {
        self.get(SystemKey::DelayTimeLevel).and_then(|s| s.parse().ok())
    }

    /// Returns the delay time in seconds.
    pub fn delay_time_sec(&self) -> Option<u64> {
        self.get(SystemKey::DelayTimeSec).and_then(|s| s.parse().ok())
    }

    /// Returns the delay time in milliseconds.
    pub fn delay_time_ms(&self) -> Option<u64> {
        self.get(SystemKey::DelayTimeMs).and_then(|s| s.parse().ok())
    }

    /// Returns the delivery time in milliseconds.
    pub fn deliver_time_ms(&self) -> Option<u64> {
        self.get(SystemKey::DeliverTimeMs).and_then(|s| s.parse().ok())
    }

    /// Returns the buyer ID.
    pub fn buyer_id(&self) -> Option<&str> {
        self.get(SystemKey::BuyerId)
    }

    /// Returns whether to wait for store confirmation.
    pub fn wait_store_msg_ok(&self) -> bool {
        self.get(SystemKey::WaitStoreMsgOk)
            .map(|s| s.eq_ignore_ascii_case("true"))
            .unwrap_or(true)
    }

    /// Returns the origin message ID.
    pub fn origin_message_id(&self) -> Option<&str> {
        self.get(SystemKey::OriginMessageId)
    }

    /// Returns the retry topic.
    pub fn retry_topic(&self) -> Option<&str> {
        self.get(SystemKey::RetryTopic)
    }

    /// Returns the real topic.
    pub fn real_topic(&self) -> Option<&str> {
        self.get(SystemKey::RealTopic)
    }

    /// Returns the real queue ID.
    pub fn real_queue_id(&self) -> Option<i32> {
        self.get(SystemKey::RealQueueId).and_then(|s| s.parse().ok())
    }

    /// Returns the unique client message ID.
    pub fn unique_client_msg_id(&self) -> Option<&str> {
        self.get(SystemKey::UniqueClientMsgId)
    }

    /// Returns the producer group.
    pub fn producer_group(&self) -> Option<&str> {
        self.get(SystemKey::ProducerGroup)
    }

    /// Returns the instance ID.
    pub fn instance_id(&self) -> Option<&str> {
        self.get(SystemKey::InstanceId)
    }

    /// Returns the correlation ID.
    pub fn correlation_id(&self) -> Option<&str> {
        self.get(SystemKey::CorrelationId)
    }

    /// Returns the message type.
    pub fn message_type(&self) -> Option<&str> {
        self.get(SystemKey::MessageType)
    }

    /// Returns the trace switch.
    pub fn trace_switch(&self) -> bool {
        self.get(SystemKey::TraceSwitch).map(|s| s == "true").unwrap_or(false)
    }

    /// Returns the message priority, or `-1` like Java when missing or invalid.
    pub fn priority(&self) -> i32 {
        self.get(SystemKey::Priority).and_then(|s| s.parse().ok()).unwrap_or(-1)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn wait_store_msg_ok_matches_java_boolean_parse_semantics() {
        let mut properties = MessageProperties::new();
        assert!(properties.wait_store_msg_ok());

        properties.insert(SystemKey::WaitStoreMsgOk, "true");
        assert!(properties.wait_store_msg_ok());

        properties.insert(SystemKey::WaitStoreMsgOk, "TRUE");
        assert!(properties.wait_store_msg_ok());

        properties.insert(SystemKey::WaitStoreMsgOk, "false");
        assert!(!properties.wait_store_msg_ok());

        properties.insert(SystemKey::WaitStoreMsgOk, "yes");
        assert!(!properties.wait_store_msg_ok());
    }

    #[test]
    fn priority_matches_java_default_and_parse_semantics() {
        let mut properties = MessageProperties::new();
        assert_eq!(properties.priority(), -1);

        properties.insert(SystemKey::Priority, "7");
        assert_eq!(properties.priority(), 7);

        properties.insert(SystemKey::Priority, "invalid");
        assert_eq!(properties.priority(), -1);
    }

    fn entries(properties: &MessageProperties) -> HashMap<CheetahString, CheetahString> {
        properties.iter().map(|(k, v)| (k.into(), v.into())).collect()
    }

    fn reference(encoded: &[u8]) -> HashMap<CheetahString, CheetahString> {
        String::from_utf8_lossy(encoded)
            .split('\u{2}')
            .filter_map(|entry| entry.split_once('\u{1}'))
            .filter(|(k, v)| !k.is_empty() && !v.is_empty())
            .map(|(k, v)| (k.into(), v.into()))
            .collect()
    }

    #[test]
    fn indexed_lookups_and_iteration_match_the_eager_decoder() {
        // A small alphabet makes separators, duplicates and empty parts frequent.
        const ALPHABET: &[u8] = b"ab\x01\x02";
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..5_000 {
            let len = (next() % 24) as usize;
            let encoded: Vec<u8> = (0..len).map(|_| ALPHABET[(next() % 4) as usize]).collect();
            let expected = reference(&encoded);
            let bytes = bytes::Bytes::copy_from_slice(&encoded);
            for properties in [
                MessageProperties::from_encoded(bytes.clone()),
                MessageProperties::from_frame_bytes(bytes),
            ] {
                for key in ["a", "b", "ab", "ba", "aa", "bb", "aab", "c", ""] {
                    assert_eq!(
                        properties.get_str(key),
                        expected.get(key).map(CheetahString::as_str),
                        "key {key:?} in {encoded:?}"
                    );
                }
                assert_eq!(entries(&properties), expected, "map of {encoded:?}");
                assert_eq!(properties.len(), expected.len());
            }
        }
    }

    #[test]
    fn frame_properties_preserve_lossy_decoding_and_overlays_across_detach() {
        let invalid = bytes::Bytes::from_static(b"key\x01\xff\x02");
        let decoded = MessageProperties::from_frame_bytes(invalid.clone());
        assert_eq!(entries(&decoded), reference(&invalid));
        let mut properties = MessageProperties::from_frame_bytes(bytes::Bytes::from_static(b"key\x01value\x02"));
        assert_eq!(properties.get_str("key"), Some("value"));
        properties.put("overlay".into(), "new".into());
        properties.detach_from_frame();
        assert_eq!(properties.get_str("key"), Some("value"));
        assert_eq!(properties.get_str("overlay"), Some("new"));
    }

    #[test]
    fn byte_length_estimate_counts_retained_wire_text() {
        let properties = MessageProperties::from_encoded(bytes::Bytes::from_static(b"TAGS\x01a\x02KEYS\x01k\x02"));
        assert_eq!(properties.approximate_byte_len(), 14, "the encoded text");
        assert_eq!(properties.get_str("KEYS"), Some("k"));

        let mut map = HashMap::new();
        map.insert(
            CheetahString::from_static_str("TAGS"),
            CheetahString::from_static_str("a"),
        );
        assert_eq!(
            MessageProperties::from_map(map).approximate_byte_len(),
            7,
            "encoded key, value and separators"
        );
    }

    #[test]
    fn invalid_utf8_is_parsed_like_from_utf8_lossy() {
        let encoded = b"KEY\x01\xffvalue\x02\xfeK\x01v".to_vec();
        let properties = MessageProperties::from_encoded(bytes::Bytes::from(encoded.clone()));
        assert_eq!(entries(&properties), reference(&encoded));
        assert_eq!(properties.get_str("KEY"), Some("\u{fffd}value"));
    }

    #[test]
    fn edits_replace_previous_values_in_lookups_and_iteration() {
        let mut properties = MessageProperties::from_encoded(bytes::Bytes::from_static(b"TAGS\x01a\x02KEYS\x01k"));
        properties.put(
            CheetahString::from_static_str("TAGS"),
            CheetahString::from_static_str("b"),
        );
        properties.put(
            CheetahString::from_static_str("MIN_OFFSET"),
            CheetahString::from_static_str("7"),
        );
        properties.put(
            CheetahString::from_static_str("MIN_OFFSET"),
            CheetahString::from_static_str("8"),
        );
        assert_eq!(properties.get_str("TAGS"), Some("b"));
        assert_eq!(
            properties.get_owned("MIN_OFFSET"),
            Some(CheetahString::from_static_str("8"))
        );
        assert_eq!(properties.get_str("KEYS"), Some("k"));

        assert_eq!(properties.len(), 3);
        assert_eq!(
            properties
                .iter()
                .find(|(key, _)| *key == "TAGS")
                .map(|(_, value)| value),
            Some("b")
        );
        properties.put(
            CheetahString::from_static_str("KEYS"),
            CheetahString::from_static_str("z"),
        );
        assert_eq!(properties.get_str("KEYS"), Some("z"));
        assert_eq!(
            properties
                .iter()
                .find(|(key, _)| *key == "KEYS")
                .map(|(_, value)| value),
            Some("z")
        );

        assert_eq!(properties.remove("TAGS"), Some(CheetahString::from_static_str("b")));
        assert_eq!(properties.get_str("TAGS"), None);
        assert_eq!(properties.len(), 2);
    }

    #[test]
    fn cloned_properties_retain_edits() {
        let mut properties = MessageProperties::from_encoded(bytes::Bytes::from_static(b"TAGS\x01a"));
        properties.put(CheetahString::from_static_str("X"), CheetahString::from_static_str("1"));
        let clone = properties.clone();
        assert_eq!(clone.get_str("TAGS"), Some("a"));
        assert_eq!(clone.get_str("X"), Some("1"));
    }

    #[test]
    fn empty_encoded_properties_are_empty() {
        let properties = MessageProperties::from_encoded(bytes::Bytes::new());
        assert!(properties.is_empty());
        assert_eq!(properties.get_str("TAGS"), None);
    }

    #[test]
    fn unencodable_legacy_data_stays_readable_until_repaired() {
        use crate::message::PropertyError;

        let mut properties = MessageProperties::new();
        properties.put("ok".into(), "one".into());
        properties.put("extra".into(), "v".repeat(65_535).into());
        assert_eq!(properties.as_wire().unwrap_err(), PropertyError::TooLong);
        assert_eq!(properties.get_str("extra").unwrap().len(), 65_535);
        assert_eq!(properties.get_str("ok"), Some("one"));
        assert!(properties.try_put("bad".into(), "x\u{2}y".into()).is_err());
        assert_eq!(properties.get_str("bad"), None);
        properties.put("extra".into(), "two".into());
        assert_eq!(properties.as_wire().unwrap().get("extra"), Some("two"));
        assert_eq!(properties.as_wire().unwrap().get("ok"), Some("one"));

        let mut bytes = b"k\x01".to_vec();
        bytes.resize(32_767, 0xff);
        let mut historical = MessageProperties::from_frame_bytes(bytes.into());
        assert_eq!(historical.get_str("k").unwrap().len(), 3 * 32_765);
        assert_eq!(historical.as_wire().unwrap_err(), PropertyError::TooLong);
        historical.remove("k");
        assert_eq!(historical.as_wire().unwrap().encoded_len(), 0);
    }

    #[test]
    fn properties_string_is_an_ordinary_wire_key() {
        let text = b"bad-entry\x02propertiesString\x01first\x02propertiesString\x01last";
        let mut properties = MessageProperties::from_frame_bytes(bytes::Bytes::from_static(text));
        assert_eq!(properties.get_str("propertiesString"), Some("last"));
        assert!(properties.iter().eq([("propertiesString", "last")]));
        let mut wire = Vec::new();
        properties.as_wire().unwrap().encode_into(&mut wire);
        assert_eq!(wire.as_slice(), text);
        properties.try_put("propertiesString".into(), "edited".into()).unwrap();
        assert_eq!(
            properties.freeze().unwrap().as_bytes(),
            b"propertiesString\x01edited\x02"
        );
        assert_eq!(properties.remove("propertiesString").as_deref(), Some("edited"));
        assert!(properties.is_empty());
    }

    #[test]
    fn protocol_property_keys_include_java_message_const_gaps() {
        assert_eq!(SystemKey::OriginGroup.as_str(), "ORIGIN_GROUP");
        assert_eq!(SystemKey::TransOffset.as_str(), "TRANS_OFFSET");
        assert_eq!(SystemKey::TimerRollLabel.as_str(), "TIMER_ROLL_LABEL");
    }
}
