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

use std::collections::HashMap;

use rocketmq_model::message::MessageQueue;
use serde::de::Error as DeError;
use serde::de::MapAccess;
use serde::de::Visitor;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde_json_any_key::*;

use crate::protocol::admin::offset_wrapper::OffsetWrapper;
use crate::protocol::RemotingDeserializable;

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConsumeStats {
    #[serde(with = "any_key_map")]
    pub offset_table: HashMap<MessageQueue, OffsetWrapper>,
    pub consume_tps: f64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StrictConsumeStats {
    #[serde(deserialize_with = "deserialize_strict_offset_table")]
    offset_table: HashMap<MessageQueue, OffsetWrapper>,
    consume_tps: f64,
}

fn deserialize_strict_offset_table<'de, D>(deserializer: D) -> Result<HashMap<MessageQueue, OffsetWrapper>, D::Error>
where
    D: Deserializer<'de>,
{
    let mut unlimited = usize::MAX;
    deserializer.deserialize_map(StrictRows {
        remaining: &mut unlimited,
        exhausted: &mut false,
    })
}

struct StrictRows<'a> {
    remaining: &'a mut usize,
    exhausted: &'a mut bool,
}

impl<'de> serde::de::DeserializeSeed<'de> for StrictRows<'_> {
    type Value = HashMap<MessageQueue, OffsetWrapper>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_map(self)
    }
}

impl<'de> Visitor<'de> for StrictRows<'_> {
    type Value = HashMap<MessageQueue, OffsetWrapper>;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("an offset table with unique MessageQueue keys")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        // Never reserve space from an untrusted size hint.
        let mut offsets = HashMap::new();
        while let Some(encoded) = access.next_key::<String>()? {
            if *self.remaining == 0 {
                *self.exhausted = true;
                return Err(A::Error::custom("consume stats row budget exceeded"));
            }
            *self.remaining -= 1;
            let queue = serde_json::from_str::<MessageQueue>(&encoded).map_err(A::Error::custom)?;
            if offsets.insert(queue, access.next_value()?).is_some() {
                return Err(A::Error::custom("duplicate MessageQueue key in offset table"));
            }
        }
        Ok(offsets)
    }
}

struct LimitedStats<'a>(StrictRows<'a>);

impl<'de> Visitor<'de> for LimitedStats<'_> {
    type Value = ConsumeStats;

    fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("a bounded consume stats object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut access: A) -> Result<Self::Value, A::Error> {
        let mut rows = Some(self.0);
        let (mut offsets, mut tps) = (None, None);
        while let Some(key) = access.next_key::<String>()? {
            match key.as_str() {
                "offsetTable" => {
                    let seed = rows.take().ok_or_else(|| A::Error::duplicate_field("offsetTable"))?;
                    offsets = Some(access.next_value_seed(seed)?);
                }
                "consumeTps" if tps.is_some() => return Err(A::Error::duplicate_field("consumeTps")),
                "consumeTps" => tps = Some(access.next_value()?),
                _ => {
                    access.next_value::<serde::de::IgnoredAny>()?;
                }
            }
        }
        Ok(ConsumeStats {
            offset_table: offsets.ok_or_else(|| A::Error::missing_field("offsetTable"))?,
            consume_tps: tps.ok_or_else(|| A::Error::missing_field("consumeTps"))?,
        })
    }
}

impl ConsumeStats {
    pub fn new() -> Self {
        Self {
            offset_table: HashMap::new(),
            consume_tps: 0.0,
        }
    }

    pub fn compute_total_diff(&self) -> i64 {
        self.offset_table
            .values()
            .map(|value| value.get_broker_offset() - value.get_consumer_offset())
            .sum()
    }

    pub fn compute_inflight_total_diff(&self) -> i64 {
        self.offset_table
            .values()
            // -1 marks a queue with no commit or pull yet (static topics keep it), which counts as offset 0.
            .map(|value| value.get_pull_offset().max(0) - value.get_consumer_offset().max(0))
            .sum()
    }

    pub fn get_offset_table(&self) -> &HashMap<MessageQueue, OffsetWrapper> {
        &self.offset_table
    }

    pub fn get_offset_table_mut(&mut self) -> &mut HashMap<MessageQueue, OffsetWrapper> {
        &mut self.offset_table
    }

    pub fn set_offset_table(&mut self, offset_table: HashMap<MessageQueue, OffsetWrapper>) {
        self.offset_table = offset_table;
    }

    pub fn get_consume_tps(&self) -> f64 {
        self.consume_tps
    }

    pub fn set_consume_tps(&mut self, consume_tps: f64) {
        self.consume_tps = consume_tps;
    }

    pub fn decode(body: &[u8]) -> rocketmq_error::Result<Self> {
        match <Self as RemotingDeserializable>::decode(body) {
            Ok(stats) => Ok(stats),
            Err(error) => {
                let Ok(raw_body) = std::str::from_utf8(body) else {
                    return Err(error);
                };
                let normalized_body = normalize_nonstandard_offset_table_keys(raw_body);
                if normalized_body == raw_body {
                    return Err(error);
                }
                <Self as RemotingDeserializable>::decode_str(&normalized_body)
            }
        }
    }

    /// Decodes a consume-stats body while rejecting duplicate logical queue keys.
    pub fn decode_strict(body: &[u8]) -> rocketmq_error::Result<Self> {
        let raw_body = std::str::from_utf8(body)
            .map_err(|source| crate::error::serialization_source("deserialize", "JSON", source))?;
        let normalized_body = normalize_nonstandard_offset_table_keys(raw_body);
        let strict = serde_json::from_str::<StrictConsumeStats>(&normalized_body)
            .map_err(|error| crate::error::serialization_source("deserialize", "JSON", error))?;
        Ok(Self {
            offset_table: strict.offset_table,
            consume_tps: strict.consume_tps,
        })
    }

    /// Decodes strict Java or JSON stats against a shared row budget. Charges
    /// rows before decoding their values, even when a later field is invalid.
    /// Returns `Ok(None)` on the first excess row, discarding the entire table.
    /// Callers must bound wire bytes before normalizing Java object keys.
    ///
    /// # Errors
    /// Returns a decoding error for malformed or duplicate data encountered
    /// before the row limit.
    pub fn decode_strict_limited(body: &[u8], remaining: &mut usize) -> rocketmq_error::Result<Option<Self>> {
        let raw = std::str::from_utf8(body)
            .map_err(|source| crate::error::serialization_source("deserialize", "JSON", source))?;
        let normalized = normalize_nonstandard_offset_table_keys(raw);
        let mut decoder = serde_json::Deserializer::from_str(&normalized);
        let mut exhausted = false;
        let result = decoder
            .deserialize_map(LimitedStats(StrictRows {
                remaining,
                exhausted: &mut exhausted,
            }))
            .and_then(|stats| decoder.end().map(|()| stats));
        if exhausted {
            return Ok(None);
        }
        result
            .map(Some)
            .map_err(|source| crate::error::serialization_source("deserialize", "JSON", source))
    }

    pub fn encode_java_compatible(&self) -> rocketmq_error::Result<Vec<u8>> {
        let mut body = Vec::new();
        self.append_java_compatible_json(&mut body)?;
        // The broker converts the finished response to Bytes, which can reuse an exact-size buffer.
        body.shrink_to_fit();
        Ok(body)
    }

    pub fn to_java_compatible_json(&self) -> rocketmq_error::Result<String> {
        String::from_utf8(self.encode_java_compatible()?)
            .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))
    }

    pub(super) fn append_java_compatible_json(&self, body: &mut Vec<u8>) -> rocketmq_error::Result<()> {
        // Estimate the envelope and one queue key plus four offset fields per row.
        let estimated_size = self.offset_table.len().saturating_mul(160).saturating_add(64);
        body.reserve(estimated_size);
        body.extend_from_slice(b"{\"offsetTable\":{");
        for (index, (queue, offset)) in self.offset_table.iter().enumerate() {
            if index > 0 {
                body.push(b',');
            }
            // Fastjson uses the queue object itself as the key.
            write_json(body, queue)?;
            body.push(b':');
            write_json(body, offset)?;
        }
        body.extend_from_slice(b"},\"consumeTps\":");
        write_json(body, &self.consume_tps)?;
        body.push(b'}');
        Ok(())
    }
}

pub(in crate::protocol) fn write_json(body: &mut Vec<u8>, value: &impl Serialize) -> rocketmq_error::Result<()> {
    serde_json::to_writer(body, value).map_err(|error| crate::error::serialization_source("serialize", "JSON", error))
}

pub(crate) fn normalize_nonstandard_offset_table_keys(input: &str) -> String {
    normalize_queue_table_keys(input, &["offsetTable"], None)
}

enum MapKeys {
    Queues,
    Clients,
}

/// Quote Fastjson queue keys in the named tables and, optionally, in each client's offset table.
pub(crate) fn normalize_queue_table_keys(input: &str, queue_tables: &[&str], client_table: Option<&str>) -> String {
    let mut chars = input.char_indices().peekable();
    let mut output = String::with_capacity(input.len());

    while let Some((start, ch)) = chars.next() {
        if ch != '"' {
            output.push(ch);
            continue;
        }

        let Some(end) = consume_string_end(&mut chars) else {
            return input.to_owned();
        };
        output.push_str(&input[start..=end]);
        let key = &input[start + 1..end];
        let keys = if queue_tables.contains(&key) {
            MapKeys::Queues
        } else if Some(key) == client_table {
            MapKeys::Clients
        } else {
            continue;
        };

        while let Some((_, space)) = chars.next_if(|(_, ch)| ch.is_whitespace()) {
            output.push(space);
        }
        if chars.next_if(|(_, ch)| *ch == ':').is_none() {
            continue;
        }
        output.push(':');
        while let Some((_, space)) = chars.next_if(|(_, ch)| ch.is_whitespace()) {
            output.push(space);
        }
        if chars.next_if(|(_, ch)| *ch == '{').is_none() {
            continue;
        }
        output.push('{');
        if append_object_key_map_body(input, &mut chars, keys, &mut output).is_none() {
            return input.to_owned();
        }
    }
    output
}

fn append_object_key_map_body(
    input: &str,
    chars: &mut impl Iterator<Item = (usize, char)>,
    keys: MapKeys,
    output: &mut String,
) -> Option<()> {
    let mut expecting_key = true;
    let mut nested_value_depth = 0usize;

    while let Some((start, ch)) = chars.next() {
        match ch {
            '"' => {
                let end = consume_string_end(chars)?;
                output.push_str(&input[start..=end]);
                expecting_key = false;
            }
            '}' if nested_value_depth == 0 => {
                output.push('}');
                return Some(());
            }
            '{' if expecting_key => {
                if matches!(keys, MapKeys::Clients) {
                    return None;
                }
                let end = consume_balanced_object_end(chars)?;
                append_json_string(output, &input[start..=end]);
                expecting_key = false;
            }
            _ if expecting_key => output.push(ch),
            '{' if matches!(keys, MapKeys::Clients) && nested_value_depth == 0 => {
                output.push('{');
                append_object_key_map_body(input, chars, MapKeys::Queues, output)?;
            }
            _ => {
                match ch {
                    '{' | '[' => nested_value_depth += 1,
                    '}' | ']' => nested_value_depth = nested_value_depth.saturating_sub(1),
                    ',' if nested_value_depth == 0 => expecting_key = true,
                    _ => {}
                }
                output.push(ch);
            }
        }
    }
    Some(())
}

fn append_json_string(output: &mut String, value: &str) {
    output.push('"');
    for ch in value.chars() {
        match ch {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\u{08}' => output.push_str("\\b"),
            '\u{0C}' => output.push_str("\\f"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\t' => output.push_str("\\t"),
            ch if ch <= '\u{1F}' => {
                output.push_str("\\u00");
                const HEX: &[u8; 16] = b"0123456789abcdef";
                let byte = ch as u8;
                output.push(HEX[(byte >> 4) as usize] as char);
                output.push(HEX[(byte & 0x0f) as usize] as char);
            }
            ch => output.push(ch),
        }
    }
    output.push('"');
}

// The opening delimiter was consumed by the caller. Return the byte offset of its match.
fn consume_string_end(chars: &mut impl Iterator<Item = (usize, char)>) -> Option<usize> {
    while let Some((index, ch)) = chars.next() {
        match ch {
            '\\' => {
                chars.next()?;
            }
            '"' => return Some(index),
            _ => {}
        }
    }
    None
}

fn consume_balanced_object_end(chars: &mut impl Iterator<Item = (usize, char)>) -> Option<usize> {
    let mut depth = 1usize;
    while let Some((index, ch)) = chars.next() {
        match ch {
            '"' => {
                consume_string_end(chars)?;
            }
            '{' => depth += 1,
            '}' if depth == 1 => return Some(index),
            '}' => depth -= 1,
            _ => {}
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_rejects_unterminated_strings_without_panicking() {
        for body in [
            "\"",
            "{\"offsetTable",
            "{\"offsetTable\":{{\"topic\":\"unfinished",
            "{\"offsetTable\":{{\"topic\":\"topic\"",
            "{\"offsetTable\":{\"",
            "{\"offsetTable\":{\"key\":\"value",
            "{\"offsetTable\":{\"key\":\"value\\",
        ] {
            assert!(ConsumeStats::decode(body.as_bytes()).is_err(), "{body:?}");
            assert!(ConsumeStats::decode_strict(body.as_bytes()).is_err(), "{body:?}");
            assert_eq!(normalize_nonstandard_offset_table_keys(body), body);
        }
    }

    #[test]
    fn decode_preserves_standard_json_and_rejects_unrelated_malformed_input() {
        let decoded = ConsumeStats::decode(br#"{"offsetTable":{},"consumeTps":1.5}"#).unwrap();
        assert!(decoded.get_offset_table().is_empty());
        assert_eq!(decoded.get_consume_tps(), 1.5);
        for body in [r#"{"offsetTable":{},"consumeTps":}"#, r#"{"offsetTable":{},}"#] {
            assert_eq!(normalize_nonstandard_offset_table_keys(body), body);
            assert!(ConsumeStats::decode(body.as_bytes()).is_err());
        }
    }

    fn create_offset_wrapper(broker: i64, consumer: i64, pull: i64) -> OffsetWrapper {
        let mut wrapper = OffsetWrapper::new();
        wrapper.set_broker_offset(broker);
        wrapper.set_consumer_offset(consumer);
        wrapper.set_pull_offset(pull);
        wrapper
    }

    fn create_mq(topic: &str, queue_id: i32) -> MessageQueue {
        let json = format!(
            r#"{{"topic": "{}", "brokerName": "broker_1", "queueId": {}}}"#,
            topic, queue_id
        );
        serde_json::from_str(&json).expect("Failed to create MessageQueue for test")
    }

    #[test]
    fn methods_compute_consumer_lag() {
        let mut stats = ConsumeStats::new();
        assert_eq!(stats.get_consume_tps(), 0.0);
        assert!(stats.get_offset_table().is_empty());
        assert_eq!(stats.compute_total_diff(), 0);
        assert_eq!(stats.compute_inflight_total_diff(), 0);

        stats.set_consume_tps(5.67);
        let mut map = HashMap::new();
        map.insert(create_mq("topic_a", 0), create_offset_wrapper(500, 400, 450));
        stats.set_offset_table(map);
        stats
            .get_offset_table_mut()
            .insert(create_mq("topic_a", 1), create_offset_wrapper(200, 150, 180));

        assert_eq!(stats.get_consume_tps(), 5.67);
        assert_eq!(stats.get_offset_table().len(), 2);
        assert_eq!(stats.compute_total_diff(), 150);
        assert_eq!(stats.compute_inflight_total_diff(), 80);
    }

    #[test]
    fn inflight_diff_counts_a_queue_without_a_commit_from_zero() {
        let mut stats = ConsumeStats::new();
        stats
            .get_offset_table_mut()
            .insert(create_mq("topic_a", 0), create_offset_wrapper(4, -1, 4));
        stats
            .get_offset_table_mut()
            .insert(create_mq("topic_a", 1), create_offset_wrapper(0, -1, -1));

        assert_eq!(stats.compute_inflight_total_diff(), 4);
    }

    #[test]
    fn test_serialization_json_any_key() {
        let mut stats = ConsumeStats::new();
        let mq = create_mq("order", 2);
        stats.get_offset_table_mut().insert(mq, create_offset_wrapper(10, 5, 8));
        stats.set_consume_tps(1.0);

        let serialized = serde_json::to_string(&stats).expect("Serialization failed");

        assert!(serialized.contains("offsetTable"));
        assert!(serialized.contains("consumeTps"));

        let deserialized: ConsumeStats = serde_json::from_str(&serialized).expect("Deserialization failed");
        assert_eq!(deserialized.get_offset_table().len(), 1);
        assert_eq!(deserialized.compute_total_diff(), 5);
    }

    #[test]
    fn decode_accepts_nonstandard_offset_table_object_keys() {
        let body = r#"{"offsetTable":{{"topic":"TopicTest","brokerName":"broker-a","queueId":1}:{"brokerOffset":120,"consumerOffset":20,"pullOffset":80,"lastTimestamp":1700000000000}},"consumeTps":1.5}"#;

        let decoded = ConsumeStats::decode(body.as_bytes()).expect("consume stats should decode");

        assert_eq!(decoded.get_offset_table().len(), 1);
        assert_eq!(decoded.get_consume_tps(), 1.5);
        let (queue, offset) = decoded.get_offset_table().iter().next().expect("one queue");
        assert_eq!(queue.topic_str(), "TopicTest");
        assert_eq!(queue.broker_name(), "broker-a");
        assert_eq!(queue.queue_id(), 1);
        assert_eq!(offset.get_broker_offset(), 120);
        assert_eq!(offset.get_consumer_offset(), 20);
        assert_eq!(offset.get_pull_offset(), 80);
        assert_eq!(offset.get_last_timestamp(), 1_700_000_000_000);
    }

    #[test]
    fn strict_budget_charges_rows_even_when_a_table_is_rejected() {
        let mut stats = ConsumeStats::new();
        stats
            .offset_table
            .insert(create_mq("Orders", 0), OffsetWrapper::default());
        let body = stats.encode_java_compatible().unwrap();
        let mut left = 1;
        let decoded = ConsumeStats::decode_strict_limited(&body, &mut left).unwrap().unwrap();
        assert_eq!(decoded.offset_table.len(), 1);
        assert_eq!(left, 0);
        assert!(ConsumeStats::decode_strict_limited(&body, &mut left).unwrap().is_none());
        assert!(ConsumeStats::decode_strict_limited(b"{}", &mut left).is_err());

        stats
            .offset_table
            .insert(create_mq("Orders", 1), OffsetWrapper::default());
        let mut left = 1;
        let body = serde_json::to_vec(&stats).unwrap();
        assert!(ConsumeStats::decode_strict_limited(&body, &mut left).unwrap().is_none());
        assert_eq!(left, 0);
    }

    #[test]
    fn strict_decode_rejects_duplicate_logical_queue_keys() {
        let queue = serde_json::to_string(&create_mq("TopicTest", 1)).expect("queue key");
        let encoded_key = serde_json::to_string(&queue).expect("encoded key");
        let offset = r#"{"brokerOffset":120,"consumerOffset":20,"pullOffset":80,"lastTimestamp":0}"#;
        let body = format!(r#"{{"offsetTable":{{{encoded_key}:{offset},{encoded_key}:{offset}}},"consumeTps":1.5}}"#);

        assert!(ConsumeStats::decode_strict(body.as_bytes()).is_err());
        let mut left = 2;
        assert!(ConsumeStats::decode_strict_limited(body.as_bytes(), &mut left).is_err());
        assert_eq!(left, 0);
    }

    #[test]
    fn normalize_nonstandard_offset_table_keys_stringifies_object_keys() {
        let input = r#"{"offsetTable":{{"topic":"TopicTest","brokerName":"broker-a","queueId":1}:{"brokerOffset":120}},"consumeTps":1.5}"#;
        let normalized = normalize_nonstandard_offset_table_keys(input);

        assert_eq!(
            normalized,
            r#"{"offsetTable":{"{\"topic\":\"TopicTest\",\"brokerName\":\"broker-a\",\"queueId\":1}":{"brokerOffset":120}},"consumeTps":1.5}"#
        );
    }

    #[test]
    fn normalize_nonstandard_offset_table_keys_escapes_object_key_strings() {
        let input = r#"{"offsetTable":{{"topic":"Topic\"Quoted","brokerName":"broker\\one","queueId":1}:{"brokerOffset":120}},"consumeTps":1.5}"#;
        let normalized = normalize_nonstandard_offset_table_keys(input);
        let value: serde_json::Value = serde_json::from_str(&normalized).expect("normalized JSON should parse");
        let offset_table = value["offsetTable"].as_object().expect("offsetTable object");
        let key = offset_table.keys().next().expect("one queue key");

        assert_eq!(
            key,
            r#"{"topic":"Topic\"Quoted","brokerName":"broker\\one","queueId":1}"#
        );
    }

    #[test]
    fn java_compatible_encode_uses_object_keys_for_offset_table() {
        let mut stats = ConsumeStats::new();
        stats
            .get_offset_table_mut()
            .insert(create_mq("TopicTest", 1), create_offset_wrapper(120, 20, 80));
        stats.set_consume_tps(1.5);

        let encoded = String::from_utf8(stats.encode_java_compatible().expect("encode consume stats"))
            .expect("utf8 consume stats");

        assert!(encoded.contains(r#""offsetTable":{{"topic":"TopicTest","brokerName":"broker_1","queueId":1}:"#));
        assert!(!encoded.contains(r#""{\"topic\""#));

        let decoded = ConsumeStats::decode(encoded.as_bytes()).expect("decode java-compatible consume stats");
        assert_eq!(decoded.get_offset_table().len(), 1);
        assert_eq!(decoded.compute_total_diff(), 100);
    }
}
