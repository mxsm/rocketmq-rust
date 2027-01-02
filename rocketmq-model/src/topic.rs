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
use std::collections::HashSet;
use std::fmt;
use std::fmt::Display;

use cheetah_string::CheetahString;
use serde::Deserialize;
use serde::Deserializer;
use serde::Serialize;
use serde::Serializer;

const DEFAULT_TOPIC_PERMISSION: u32 = 0x1 << 2 | 0x1 << 1;
const MESSAGE_TYPE_ATTRIBUTE: &str = "message.type";
const LITE_EXPIRATION_ATTRIBUTE: &str = "lite.topic.expiration";

pub const RETRY_GROUP_TOPIC_PREFIX: &str = "%RETRY%";
pub const DLQ_GROUP_TOPIC_PREFIX: &str = "%DLQ%";
pub const SYSTEM_TOPIC_PREFIX: &str = "rmq_sys_";
pub const SYSTEM_TOPICS: &[&str] = &[
    "SCHEDULE_TOPIC_XXXX",
    "BenchmarkTest",
    "RMQ_SYS_TRANS_HALF_TOPIC",
    "RMQ_SYS_ROCKSDB_TRANS_HALF_TOPIC",
    "RMQ_SYS_TRACE_TOPIC",
    "RMQ_SYS_TRANS_OP_HALF_TOPIC",
    "RMQ_SYS_ROCKSDB_TRANS_OP_HALF_TOPIC",
    "TRANS_CHECK_MAX_TIME_TOPIC",
    "SELF_TEST_TOPIC",
    "OFFSET_MOVED_EVENT",
    "CHECKPOINT_TOPIC",
    crate::common::topic::TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC,
];

/// Returns whether a topic belongs to the stable RocketMQ system-topic set.
pub fn is_system_topic(topic: &str) -> bool {
    topic.starts_with(SYSTEM_TOPIC_PREFIX) || SYSTEM_TOPICS.contains(&topic)
}

/// Topic filter expression mode.
#[derive(Clone, Default, Eq, PartialEq, Copy)]
pub enum TopicFilterType {
    #[default]
    SingleTag,
    MultiTag,
}

impl TopicFilterType {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::SingleTag => "SINGLE_TAG",
            Self::MultiTag => "MULTI_TAG",
        }
    }
}

impl Display for TopicFilterType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl fmt::Debug for TopicFilterType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl From<&str> for TopicFilterType {
    fn from(value: &str) -> Self {
        match value {
            "MULTI_TAG" => Self::MultiTag,
            _ => Self::SingleTag,
        }
    }
}

impl From<String> for TopicFilterType {
    fn from(value: String) -> Self {
        Self::from(value.as_str())
    }
}

impl From<i32> for TopicFilterType {
    fn from(value: i32) -> Self {
        match value {
            1 => Self::MultiTag,
            _ => Self::SingleTag,
        }
    }
}

impl Serialize for TopicFilterType {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for TopicFilterType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct FilterVisitor;
        impl serde::de::Visitor<'_> for FilterVisitor {
            type Value = Result<TopicFilterType, String>;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<Self::Value, E> {
                Ok(match value {
                    "SINGLE_TAG" => Ok(TopicFilterType::SingleTag),
                    "MULTI_TAG" => Ok(TopicFilterType::MultiTag),
                    _ => Err(value.to_owned()),
                })
            }

            fn visit_bytes<E: serde::de::Error>(self, value: &[u8]) -> Result<Self::Value, E> {
                match std::str::from_utf8(value) {
                    Ok(s) => self.visit_str(s),
                    Err(_) => Err(E::invalid_value(serde::de::Unexpected::Bytes(value), &self)),
                }
            }
        }
        // Build a variant error after the deserializer has consumed the string, as the original
        // owned-string conversion did. Reporting it inside the visitor changes its wire position.
        deserializer
            .deserialize_string(FilterVisitor)?
            .map_err(|value| serde::de::Error::unknown_variant(&value, &["SINGLE_TAG", "MULTI_TAG"]))
    }
}

/// Semantic message kind associated with a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TopicMessageType {
    Unspecified,
    Normal,
    Fifo,
    Delay,
    Transaction,
    Priority,
    Lite,
    Mixed,
}

impl From<String> for TopicMessageType {
    fn from(value: String) -> Self {
        Self::from_name(&value)
    }
}

impl TopicMessageType {
    const ALL: [Self; 8] = [
        Self::Unspecified,
        Self::Normal,
        Self::Fifo,
        Self::Delay,
        Self::Transaction,
        Self::Priority,
        Self::Lite,
        Self::Mixed,
    ];

    fn from_name(name: &str) -> Self {
        // Preserve Unicode uppercasing for non-ASCII names, e.g. U+0131 maps to I.
        let uppercase = (!name.is_ascii()).then(|| name.to_uppercase());
        let name = uppercase.as_deref().unwrap_or(name);
        Self::ALL
            .into_iter()
            .find(|kind| name.eq_ignore_ascii_case(kind.as_str()))
            .unwrap_or(Self::Unspecified)
    }

    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Unspecified => "UNSPECIFIED",
            Self::Normal => "NORMAL",
            Self::Fifo => "FIFO",
            Self::Delay => "DELAY",
            Self::Transaction => "TRANSACTION",
            Self::Priority => "PRIORITY",
            Self::Lite => "LITE",
            Self::Mixed => "MIXED",
        }
    }

    pub fn topic_message_type_set() -> HashSet<String> {
        Self::ALL.into_iter().map(|value| value.as_str().to_owned()).collect()
    }

    /// Classifies a message by its properties; accepts any map whose keys borrow as `str`, such
    /// as `String` or `CheetahString` keys.
    pub fn parse_from_message_property<K, V, S>(properties: &HashMap<K, V, S>) -> Self
    where
        K: std::borrow::Borrow<str> + std::hash::Hash + Eq,
        V: AsRef<str>,
        S: std::hash::BuildHasher,
    {
        Self::classify(|key| properties.get(key).map(AsRef::as_ref))
    }

    /// Classifies the visible properties of a received or outgoing message.
    pub fn from_properties(properties: &crate::message::Properties) -> Self {
        Self::classify(|key| properties.get(key))
    }

    fn classify<'a>(get: impl Fn(&str) -> Option<&'a str>) -> Self {
        if get("TRAN_MSG").is_some_and(|value| value.eq_ignore_ascii_case("true")) {
            Self::Transaction
        } else if ["DELAY", "TIMER_DELIVER_MS", "TIMER_DELAY_SEC", "TIMER_DELAY_MS"]
            .iter()
            .any(|key| get(key).is_some())
        {
            Self::Delay
        } else if get("__SHARDINGKEY").is_some() {
            Self::Fifo
        } else if get("_SYS_MSG_PRIORITY_").is_some() {
            Self::Priority
        } else if get("__LITE_TOPIC").is_some() {
            Self::Lite
        } else {
            Self::Normal
        }
    }

    pub fn get_metrics_value(&self) -> String {
        self.as_str().to_ascii_lowercase()
    }
}

impl Display for TopicMessageType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Persistent topic configuration value object.
#[derive(Clone, Serialize, Deserialize, Debug, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct TopicConfig {
    pub topic_name: Option<CheetahString>,
    pub read_queue_nums: u32,
    pub write_queue_nums: u32,
    pub perm: u32,
    pub topic_filter_type: TopicFilterType,
    pub topic_sys_flag: u32,
    pub order: bool,
    /// Absent in files written by Java brokers before version 5.
    #[serde(default)]
    pub attributes: HashMap<CheetahString, CheetahString>,
}

impl TopicConfig {
    const DEFAULT_READ_QUEUE_NUMS: u32 = 16;
    const DEFAULT_WRITE_QUEUE_NUMS: u32 = 16;
    const SEPARATOR: &'static str = " ";

    pub fn new(topic_name: impl Into<CheetahString>) -> Self {
        Self {
            topic_name: Some(topic_name.into()),
            ..Self::default()
        }
    }

    pub fn with_queues(topic_name: impl Into<CheetahString>, read_queue_nums: u32, write_queue_nums: u32) -> Self {
        Self {
            read_queue_nums,
            write_queue_nums,
            ..Self::new(topic_name)
        }
    }

    pub fn with_perm(
        topic_name: impl Into<CheetahString>,
        read_queue_nums: u32,
        write_queue_nums: u32,
        perm: u32,
    ) -> Self {
        Self {
            read_queue_nums,
            write_queue_nums,
            perm,
            ..Self::new(topic_name)
        }
    }

    pub fn with_sys_flag(
        topic_name: impl Into<CheetahString>,
        read_queue_nums: u32,
        write_queue_nums: u32,
        perm: u32,
        topic_sys_flag: u32,
    ) -> Self {
        Self {
            read_queue_nums,
            write_queue_nums,
            perm,
            topic_sys_flag,
            ..Self::new(topic_name)
        }
    }

    pub fn get_topic_message_type(&self) -> TopicMessageType {
        self.attributes
            .get(MESSAGE_TYPE_ATTRIBUTE)
            .map(|value| TopicMessageType::from_name(value))
            .unwrap_or(TopicMessageType::Normal)
    }

    pub fn set_lite_topic_expiration(&mut self, lite_topic_expiration: i32) {
        if self.get_topic_message_type() == TopicMessageType::Lite {
            self.attributes.insert(
                CheetahString::from_static_str(LITE_EXPIRATION_ATTRIBUTE),
                CheetahString::from_string(lite_topic_expiration.to_string()),
            );
        }
    }

    pub fn get_lite_topic_expiration(&self) -> i32 {
        if self.get_topic_message_type() != TopicMessageType::Lite {
            return -1;
        }
        self.attributes
            .get(LITE_EXPIRATION_ATTRIBUTE)
            .and_then(|value| value.parse().ok())
            .unwrap_or(-1)
    }

    pub fn encode(&self) -> String {
        let mut encoded = [
            self.topic_name.as_deref().unwrap_or_default(),
            itoa::Buffer::new().format(self.read_queue_nums),
            itoa::Buffer::new().format(self.write_queue_nums),
            itoa::Buffer::new().format(self.perm),
            self.topic_filter_type.as_str(),
        ]
        .join(Self::SEPARATOR);
        if !self.attributes.is_empty() {
            let attributes = serde_json::to_string(&self.attributes).unwrap_or_default();
            encoded.reserve(Self::SEPARATOR.len() + attributes.len());
            encoded.push_str(Self::SEPARATOR);
            encoded.push_str(&attributes);
        }
        encoded
    }

    pub fn decode(&mut self, input: &str) -> bool {
        let mut fields = input.splitn(6, Self::SEPARATOR);
        let (Some(name), Some(read), Some(write), Some(permission), Some(filter)) = (
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
            fields.next(),
        ) else {
            return false;
        };
        self.topic_name = Some(name.into());
        self.read_queue_nums = read.parse().unwrap_or(Self::DEFAULT_READ_QUEUE_NUMS);
        self.write_queue_nums = write.parse().unwrap_or(Self::DEFAULT_WRITE_QUEUE_NUMS);
        self.perm = permission.parse().unwrap_or(DEFAULT_TOPIC_PERMISSION);
        self.topic_filter_type = filter.into();
        if let Some(attributes) = fields.next().and_then(|value| serde_json::from_str(value).ok()) {
            self.attributes = attributes;
        }
        true
    }

    pub fn get_read_queue_nums(&self) -> u32 {
        self.read_queue_nums
    }
}

impl Default for TopicConfig {
    fn default() -> Self {
        Self {
            topic_name: None,
            read_queue_nums: Self::DEFAULT_READ_QUEUE_NUMS,
            write_queue_nums: Self::DEFAULT_WRITE_QUEUE_NUMS,
            perm: DEFAULT_TOPIC_PERMISSION,
            topic_filter_type: TopicFilterType::SingleTag,
            topic_sys_flag: 0,
            order: false,
            attributes: HashMap::new(),
        }
    }
}

impl Display for TopicConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TopicConfig {{ topic_name: {:?}, read_queue_nums: {}, write_queue_nums: {}, perm: {}, topic_filter_type: \
             {}, topic_sys_flag: {}, order: {}, attributes: {:?} }}",
            self.topic_name,
            self.read_queue_nums,
            self.write_queue_nums,
            self.perm,
            self.topic_filter_type,
            self.topic_sys_flag,
            self.order,
            self.attributes
        )
    }
}

#[cfg(test)]
mod topic_message_type_tests {
    use std::collections::HashMap;

    use super::*;

    /// A precedence case: a description, the marker properties to classify, and the
    /// expected message type.
    type PrecedenceCase = (&'static str, &'static [(&'static str, &'static str)], TopicMessageType);

    fn props(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    #[test]
    fn topic_message_type_attribute_preserves_case_and_absence_rules() {
        let mut config = TopicConfig::new("orders");
        assert_eq!(config.get_topic_message_type(), TopicMessageType::Normal);
        for (name, expected) in [
            ("PrIoRiTy", TopicMessageType::Priority),
            ("f\u{131}fo", TopicMessageType::Fifo),
            (" LITE", TopicMessageType::Unspecified),
            ("", TopicMessageType::Unspecified),
        ] {
            config.attributes.insert(MESSAGE_TYPE_ATTRIBUTE.into(), name.into());
            assert_eq!(config.get_topic_message_type(), expected);
            assert_eq!(TopicMessageType::from(name.to_owned()), expected);
        }
    }

    #[test]
    fn parse_from_message_property_marker_precedence() {
        // Each row carries every lower-precedence marker alongside the winning one, so it
        // asserts which marker wins a tie rather than merely that a lone marker maps through.
        let cases: &[PrecedenceCase] = &[
            (
                "TRAN_MSG=true outranks delay and sharding markers",
                &[("TRAN_MSG", "true"), ("DELAY", "1"), ("__SHARDINGKEY", "k")],
                TopicMessageType::Transaction,
            ),
            (
                "a delay marker outranks sharding/priority/lite; TRAN_MSG=false does not force Transaction",
                &[
                    ("TRAN_MSG", "false"),
                    ("DELAY", "3"),
                    ("__SHARDINGKEY", "k"),
                    ("_SYS_MSG_PRIORITY_", "5"),
                    ("__LITE_TOPIC", "1"),
                ],
                TopicMessageType::Delay,
            ),
            (
                "__SHARDINGKEY outranks priority and lite",
                &[
                    ("__SHARDINGKEY", "k"),
                    ("_SYS_MSG_PRIORITY_", "5"),
                    ("__LITE_TOPIC", "1"),
                ],
                TopicMessageType::Fifo,
            ),
            (
                "_SYS_MSG_PRIORITY_ outranks lite",
                &[("_SYS_MSG_PRIORITY_", "5"), ("__LITE_TOPIC", "1")],
                TopicMessageType::Priority,
            ),
            (
                "__LITE_TOPIC alone selects Lite",
                &[("__LITE_TOPIC", "1")],
                TopicMessageType::Lite,
            ),
            (
                "TRAN_MSG=false with no other marker selects Normal",
                &[("TRAN_MSG", "false")],
                TopicMessageType::Normal,
            ),
            ("an empty property map selects Normal", &[], TopicMessageType::Normal),
        ];

        for (desc, pairs, expected) in cases {
            let got = TopicMessageType::parse_from_message_property(&props(pairs));
            assert_eq!(got, *expected, "{desc}");
        }
    }

    #[test]
    fn parse_from_message_property_treats_every_timer_key_as_delay() {
        for key in ["DELAY", "TIMER_DELIVER_MS", "TIMER_DELAY_SEC", "TIMER_DELAY_MS"] {
            let got = TopicMessageType::parse_from_message_property(&props(&[(key, "1")]));
            assert_eq!(got, TopicMessageType::Delay, "{key} should select Delay");
        }
    }

    #[test]
    fn parse_from_message_property_tran_msg_true_is_case_insensitive() {
        for value in ["true", "TRUE", "TrUe"] {
            let got = TopicMessageType::parse_from_message_property(&props(&[("TRAN_MSG", value)]));
            assert_eq!(
                got,
                TopicMessageType::Transaction,
                "TRAN_MSG={value} should select Transaction"
            );
        }
        // A TRAN_MSG value other than a case-insensitive "true" must not be read as Transaction.
        let got = TopicMessageType::parse_from_message_property(&props(&[("TRAN_MSG", "1")]));
        assert_eq!(got, TopicMessageType::Normal, "TRAN_MSG=1 is not Transaction");
    }
}
