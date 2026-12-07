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

use cheetah_string::CheetahString;
use rocketmq_model::topic::TopicConfig;
use serde::de::IgnoredAny;
use serde::Deserialize;

use super::RegistrationQueueConfig;
use super::RouteRegistrationBody;
use crate::protocol::body::topic_info_wrapper::topic_config_wrapper::insert_registration_topic;

const MIN_BODY_BYTES: usize = 256 * 1024;
const MAX_METADATA_BYTES: usize = 64 * 1024;
const MAX_FIRST_TOPIC_BYTES: usize = 4 * 1024;
const MAX_CONSECUTIVE_MISSES: usize = 3;

pub(super) fn decode(bytes: &[u8], topic_hint: usize) -> serde_json::Result<RouteRegistrationBody> {
    if bytes.len() < MIN_BODY_BYTES {
        return crate::protocol::json_from_slice(bytes);
    }
    let Ok(document) = std::str::from_utf8(bytes) else {
        // The byte deserializer can skip an unknown field containing invalid UTF-8.
        return serde_json::from_slice(bytes);
    };
    // Only the original document can supply the canonical error, including its line and column.
    decode_repeated_topics(document, topic_hint).map_or_else(|| serde_json::from_str(document), Ok)
}

fn decode_repeated_topics(document: &str, topic_hint: usize) -> Option<RouteRegistrationBody> {
    let prefix = &document[..document.floor_char_boundary(MAX_METADATA_BYTES)];
    let mut cursor = JsonCursor { rest: prefix };
    cursor.find_field("topicConfigSerializeWrapper")?;
    cursor.find_field("topicConfigTable")?;
    cursor.skip_whitespace();
    let table_start = prefix.len() - cursor.rest.len();
    cursor.rest = &document[table_start..];
    let topics = cursor.topic_table(topic_hint)?;
    let metadata_bytes = table_start.checked_add(cursor.rest.len())?;
    if metadata_bytes > MAX_METADATA_BYTES {
        return None;
    }

    // Serde still validates the original wrapper, versions, mappings, filters and trailing
    // input. Only the table just consumed is represented by an empty object during this pass.
    let mut metadata = String::with_capacity(metadata_bytes + 2);
    metadata.push_str(&document[..table_start]);
    metadata.push_str("{}");
    metadata.push_str(cursor.rest);
    let mut body: RouteRegistrationBody = serde_json::from_str(&metadata).ok()?;
    let table = &mut body
        .topic_config_serialize_wrapper
        .topic_config_serialize_wrapper
        .topic_config_table;
    if !table.is_empty() {
        return None;
    }
    *table = topics;
    Some(body)
}

/// The bytes on both sides of the name belong to one completely deserialized configuration.
/// Equality of both slices validates all the other fields, including fields unused by routing.
struct RepeatedTopic<'a> {
    before_name: &'a str,
    after_name: &'a str,
    queues: RegistrationQueueConfig,
}

impl<'a> RepeatedTopic<'a> {
    fn from_config(object: &'a str) -> Option<Self> {
        let config = serde_json::from_str::<TopicConfig>(object).ok()?;
        let mut cursor = JsonCursor { rest: object };
        cursor.find_field("topicName")?;
        cursor.skip_whitespace();
        let name_start = object.len() - cursor.rest.len();
        cursor.take::<IgnoredAny>()?;
        Some(Self {
            before_name: &object[..name_start],
            after_name: cursor.rest,
            queues: config.into(),
        })
    }

    fn consume(&self, cursor: &mut JsonCursor<'a>) -> Option<RegistrationQueueConfig> {
        let mut next = *cursor;
        next.skip_whitespace();
        next.rest = next.rest.strip_prefix(self.before_name)?;
        let _name = next.take::<Option<CheetahString>>()?;
        next.rest = next.rest.strip_prefix(self.after_name)?;
        *cursor = next;
        Some(self.queues)
    }
}

#[derive(Clone, Copy)]
struct JsonCursor<'a> {
    rest: &'a str,
}

impl<'a> JsonCursor<'a> {
    fn skip_whitespace(&mut self) {
        self.rest = self.rest.trim_start_matches([' ', '\t', '\r', '\n']);
    }

    fn consume(&mut self, token: char) -> Option<()> {
        self.skip_whitespace();
        self.rest = self.rest.strip_prefix(token)?;
        Some(())
    }

    fn take<T: Deserialize<'a>>(&mut self) -> Option<T> {
        let mut stream = serde_json::Deserializer::from_str(self.rest).into_iter::<T>();
        let value = stream.next()?.ok()?;
        self.rest = self.rest.get(stream.byte_offset()..)?;
        Some(value)
    }

    fn key(&mut self) -> Option<CheetahString> {
        let key = self.take()?;
        self.consume(':')?;
        Some(key)
    }

    fn find_field(&mut self, field: &str) -> Option<()> {
        self.consume('{')?;
        loop {
            if self.key()?.as_str() == field {
                return Some(());
            }
            self.take::<IgnoredAny>()?;
            self.consume(',')?;
        }
    }

    fn topic_table(&mut self, hint: usize) -> Option<HashMap<CheetahString, RegistrationQueueConfig>> {
        self.consume('{')?;
        let first_key = self.key()?;
        self.skip_whitespace();
        let window = &self.rest[..self.rest.floor_char_boundary(MAX_FIRST_TOPIC_BYTES)];
        let mut first = Self { rest: window };
        first.take::<IgnoredAny>()?;
        let first_len = window.len() - first.rest.len();
        let repeated = RepeatedTopic::from_config(&window[..first_len])?;
        self.rest = &self.rest[first_len..];
        let mut topics = HashMap::new();
        topics.insert(first_key, repeated.queues);
        let mut matched = false;
        let mut misses = 0;
        while self.consume('}').is_none() {
            self.consume(',')?;
            let key = self.key()?;
            let reusable = if misses < MAX_CONSECUTIVE_MISSES {
                repeated.consume(self)
            } else {
                None
            };
            let queues = if let Some(queues) = reusable {
                matched = true;
                misses = 0;
                queues
            } else {
                misses += 1;
                if misses == MAX_CONSECUTIVE_MISSES && !matched {
                    return None;
                }
                self.take::<TopicConfig>()?.into()
            };
            insert_registration_topic(&mut topics, hint, key, queues);
        }
        matched.then_some(topics)
    }
}

#[cfg(test)]
mod tests {
    use super::super::RegisterBrokerBody;
    use super::*;

    fn config(name: &str) -> String {
        // A nested field with the same name must not determine the variable part.
        let value = serde_json::to_string(&TopicConfig::with_queues("replace-name", 4, 8)).unwrap();
        value
            .replacen('{', r#"{"unknown":{"topicName":"nested"},"#, 1)
            .replace(r#""replace-name""#, name)
    }

    fn document(entries: &str) -> String {
        let body = RegisterBrokerBody {
            filter_server_list: vec!["second".into(), "first".into()],
            ..Default::default()
        };
        String::from_utf8(body.encode(false)).unwrap().replace(
            r#""topicConfigTable":{}"#,
            &format!(r#""topicConfigTable":{{{entries}}}"#),
        )
    }

    #[test]
    fn validates_repeated_topic_fields_and_replaces_the_outer_key() {
        let first = config(r#""inner""#);
        let second = config(r#""line\n\u4e2d\"""#);
        let null_name = config("null");
        let changed = first.replace(r#""readQueueNums":4"#, r#""readQueueNums":9"#);
        let wire = document(&format!(r#""a":{first},"b":{second},"c":{null_name},"a":{changed}"#));
        let projected = decode_repeated_topics(&wire, 0).unwrap();
        let reference: RouteRegistrationBody = serde_json::from_str(&wire).unwrap();
        let table = projected
            .topic_config_serialize_wrapper
            .topic_config_serialize_wrapper
            .topic_config_table;
        assert_eq!(table.len(), 3);
        assert_eq!(table["a"].read_queue_nums, 9);
        assert_eq!(
            table,
            reference
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
        );
        assert_eq!(projected.filter_server_list, reference.filter_server_list);
    }

    #[test]
    fn bounded_windows_accept_unicode_keys_across_their_last_byte() {
        let first = config(r#""first""#);
        let other = config(r#""other""#);
        let wire = document(&format!(r#""a":{first},"marker":{other}"#));
        let marker = wire.find("marker").unwrap();
        let first_value = wire.find(&first).unwrap();
        for boundary in [MAX_METADATA_BYTES, first_value + MAX_FIRST_TOPIC_BYTES] {
            let key = "x".repeat(boundary - marker - 1) + "中";
            let wire = wire.replace("marker", &key);
            assert!(!wire.is_char_boundary(boundary));
            let decoded = decode_repeated_topics(&wire, 0).unwrap();
            assert!(decoded
                .topic_config_serialize_wrapper
                .topic_config_serialize_wrapper
                .topic_config_table
                .contains_key(key.as_str()));
        }
    }

    #[test]
    fn defers_oversized_or_heterogeneous_configurations_to_serde() {
        let first = config(r#""first""#);
        let body = document(&format!(r#""a":{first},"b":{first}"#));
        let oversized_first = body.replacen("nested", &"a".repeat(MAX_FIRST_TOPIC_BYTES), 1);
        let oversized_metadata = body.replacen(r#""second""#, &format!(r#""{}""#, "a".repeat(MAX_METADATA_BYTES)), 1);
        let distinct = (1..=5)
            .map(|i| {
                format!(
                    r#""outer-{i}":{}"#,
                    first.replace(r#""readQueueNums":4"#, &format!(r#""readQueueNums":{i}"#))
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        for input in [oversized_first, oversized_metadata, document(&distinct)] {
            assert!(decode_repeated_topics(&input, 0).is_none());
            assert!(serde_json::from_str::<RouteRegistrationBody>(&input).is_ok());
        }
    }

    #[test]
    fn preserves_the_original_error_when_a_late_row_or_metadata_is_invalid() {
        let first = config(r#""first""#);
        let rows = (0..2049)
            .map(|i| format!(r#""outer-{i}":{first}"#))
            .collect::<Vec<_>>()
            .join(",");
        let invalid = first.replace(r#""order":false"#, r#""order":"false""#);
        let late_row = document(&format!("{rows},\n\"outer-0\":{invalid},\"outer-0\":{first}"));
        let late_syntax = late_row.replace(r#""filterServerList""#, "!");
        let late_metadata = document(&rows).replace(
            r#""filterServerList":["second","first"]"#,
            r#""filterServerList":false"#,
        );
        for wire in [late_row, late_syntax, late_metadata] {
            assert!(wire.len() >= MIN_BODY_BYTES);
            let expected = serde_json::from_str::<RouteRegistrationBody>(&wire).unwrap_err();
            let actual = decode(wire.as_bytes(), 0).unwrap_err();
            assert_eq!(actual.to_string(), expected.to_string());
            assert_eq!(
                (actual.classify(), actual.line(), actual.column()),
                (expected.classify(), expected.line(), expected.column())
            );
        }
    }
}
