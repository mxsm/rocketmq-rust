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

use std::fmt;
use std::fmt::Display;
use std::fmt::Formatter;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;

use serde::ser::SerializeStruct;
use serde::Deserialize;
use serde::Serialize;
use serde::Serializer;

pub mod admin;
pub mod auth_write_scope;
pub mod bodies;
pub mod body;
pub mod broker_sync_info;
pub mod command_custom_header;
pub mod encoded_frame;
pub mod fastjson;
pub mod filter;
pub mod forbidden_type;
pub mod header;
pub mod header_codec;
pub mod header_facade;
pub(crate) mod header_field_merge;
pub mod headers;
pub mod heartbeat;
pub mod heartbeat_facade;
pub mod namespace_util;
pub mod namesrv;
pub mod remoting_command;
pub mod remoting_command_compat;
pub mod remoting_command_defaults;
pub mod request_source;
pub mod request_type;
pub mod rocketmq_serializable;
pub mod route;
pub mod route_facade;
pub mod static_topic;
pub mod subscription;
pub mod topic;

pub use command_custom_header::CommandCustomHeader;
pub use command_custom_header::FromMap;
pub use command_custom_header::HeaderEncodeCapability;
pub use data_version_compat as data_version_facade;
pub use encoded_frame::EncodedFrame;
pub use encoded_frame::EncodedFrameHead;
pub use remoting_command::RemotingCommand;
pub use remoting_command_compat as remoting_command_facade;

pub mod data_version_compat;

#[derive(Debug)]
pub struct DataVersion {
    state_version: i64,
    timestamp: i64,
    counter: AtomicI64,
}

impl Serialize for DataVersion {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("DataVersion", 3)?;
        state.serialize_field("stateVersion", &self.state_version)?;
        state.serialize_field("timestamp", &self.timestamp)?;
        state.serialize_field("counter", &self.counter.load(Ordering::SeqCst))?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for DataVersion {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(rename_all = "camelCase")]
        struct Helper {
            #[serde(default)]
            state_version: i64,
            timestamp: i64,
            counter: i64,
        }

        let helper = Helper::deserialize(deserializer)?;
        Ok(Self::with_values(
            helper.state_version,
            helper.timestamp,
            helper.counter,
        ))
    }
}

impl Clone for DataVersion {
    fn clone(&self) -> Self {
        Self::with_values(self.state_version, self.timestamp, self.get_counter())
    }
}

impl PartialEq for DataVersion {
    fn eq(&self, other: &Self) -> bool {
        self.state_version == other.state_version
            && self.timestamp == other.timestamp
            && self.get_counter() == other.get_counter()
    }
}

impl Eq for DataVersion {}

impl PartialOrd for DataVersion {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for DataVersion {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.state_version
            .cmp(&other.state_version)
            .then_with(|| self.timestamp.cmp(&other.timestamp))
            .then_with(|| self.get_counter().cmp(&other.get_counter()))
    }
}

impl Default for DataVersion {
    fn default() -> Self {
        Self::with_values(0, 0, 0)
    }
}

impl DataVersion {
    pub const fn with_values(state_version: i64, timestamp: i64, counter: i64) -> Self {
        Self {
            state_version,
            timestamp,
            counter: AtomicI64::new(counter),
        }
    }

    pub fn assign_new_one(&mut self, data_version: &Self) {
        self.timestamp = data_version.timestamp;
        self.state_version = data_version.state_version;
        self.counter.store(data_version.get_counter(), Ordering::SeqCst);
    }

    pub fn get_state_version(&self) -> i64 {
        self.state_version
    }
    pub fn set_state_version(&mut self, value: i64) {
        self.state_version = value;
    }
    pub fn get_timestamp(&self) -> i64 {
        self.timestamp
    }
    pub fn set_timestamp(&mut self, value: i64) {
        self.timestamp = value;
    }
    pub fn get_counter(&self) -> i64 {
        self.counter.load(Ordering::Relaxed)
    }
    pub fn set_counter(&self, value: i64) {
        self.counter.store(value, Ordering::Relaxed);
    }
    pub fn increment_counter(&self) -> i64 {
        self.counter.fetch_add(1, Ordering::Relaxed) + 1
    }
    pub fn state_version(&self) -> i64 {
        self.state_version
    }
    pub fn timestamp(&self) -> i64 {
        self.timestamp
    }
    pub fn counter(&self) -> i64 {
        self.get_counter()
    }
    pub fn next_version_with_timestamp(&mut self, state_version: i64, timestamp: i64) {
        self.timestamp = timestamp;
        self.state_version = state_version;
        self.counter.fetch_add(1, Ordering::SeqCst);
    }
}

impl Display for DataVersion {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "State Version: {}, Timestamp: {}, Counter: {}",
            self.state_version,
            self.timestamp,
            self.get_counter()
        )
    }
}

pub trait RemotingSerializable {
    fn encode(&self) -> rocketmq_error::Result<Vec<u8>>;
    fn serialize_json(&self) -> rocketmq_error::Result<String>;
    fn serialize_json_pretty(&self) -> rocketmq_error::Result<String>;
}

pub trait RemotingDeserializable {
    type Output;
    fn decode(bytes: &[u8]) -> rocketmq_error::Result<Self::Output>;
    fn decode_str(value: &str) -> rocketmq_error::Result<Self::Output> {
        Self::decode(value.as_bytes())
    }
    fn decode_string(value: String) -> rocketmq_error::Result<Self::Output> {
        Self::decode_str(&value)
    }
}

impl<T: Serialize> RemotingSerializable for T {
    fn encode(&self) -> rocketmq_error::Result<Vec<u8>> {
        serde_json::to_vec(self).map_err(|error| crate::error::serialization_source("serialize", "JSON", error))
    }
    fn serialize_json(&self) -> rocketmq_error::Result<String> {
        serde_json::to_string(self).map_err(|error| crate::error::serialization_source("serialize", "JSON", error))
    }
    fn serialize_json_pretty(&self) -> rocketmq_error::Result<String> {
        serde_json::to_string_pretty(self)
            .map_err(|error| crate::error::serialization_source("serialize", "JSON", error))
    }
}

impl<T: serde::de::DeserializeOwned> RemotingDeserializable for T {
    type Output = T;
    fn decode(bytes: &[u8]) -> rocketmq_error::Result<Self::Output> {
        json_from_slice(bytes).map_err(|error| crate::error::serialization_source("deserialize", "JSON", error))
    }
}

/// Decodes JSON exactly as `serde_json::from_slice` does, but checks UTF-8 once for the whole
/// input instead of once per JSON string, which is faster for string-heavy bodies.
///
/// `from_slice` does not check the UTF-8 of strings it skips, such as unknown fields, so input
/// that is not valid UTF-8 as a whole still goes through `from_slice` and is accepted or rejected
/// as before.
pub(crate) fn json_from_slice<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> serde_json::Result<T> {
    match std::str::from_utf8(bytes) {
        Ok(text) => serde_json::from_str(text),
        Err(_) => serde_json::from_slice(bytes),
    }
}

#[repr(u8)]
#[derive(Debug, PartialEq, Eq)]
pub enum RemotingCommandType {
    REQUEST,
    RESPONSE,
}

impl RemotingCommandType {
    pub fn value_of(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::REQUEST),
            1 => Some(Self::RESPONSE),
            _ => None,
        }
    }

    pub fn get_code(&self) -> u8 {
        match self {
            Self::REQUEST => 0,
            Self::RESPONSE => 1,
        }
    }

    pub fn get_type_from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "REQUEST" => Some(Self::REQUEST),
            "RESPONSE" => Some(Self::RESPONSE),
            _ => None,
        }
    }
}

#[repr(u8)]
#[derive(Debug, PartialEq, Eq, Clone, Serialize, Default, Hash, Copy)]
pub enum LanguageCode {
    JAVA,
    CPP,
    DOTNET,
    PYTHON,
    DELPHI,
    ERLANG,
    RUBY,
    OTHER,
    HTTP,
    GO,
    PHP,
    OMS,
    #[default]
    RUST,
    #[allow(non_camel_case_types, reason = "matches the Java remoting wire language name")]
    NODE_JS,
}

impl fmt::Display for LanguageCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<LanguageCode> for u8 {
    fn from(code: LanguageCode) -> Self {
        code.get_code()
    }
}

impl From<LanguageCode> for i32 {
    fn from(code: LanguageCode) -> Self {
        code.get_code() as i32
    }
}

impl From<u32> for LanguageCode {
    fn from(code: u32) -> Self {
        u8::try_from(code).map_or(Self::OTHER, Self::from)
    }
}

impl From<i32> for LanguageCode {
    fn from(code: i32) -> Self {
        u8::try_from(code).map_or(Self::OTHER, Self::from)
    }
}

impl From<u8> for LanguageCode {
    fn from(code: u8) -> Self {
        Self::value_of(code).unwrap_or(Self::OTHER)
    }
}

impl LanguageCode {
    pub fn value_of(code: u8) -> Option<Self> {
        Some(match code {
            0 => Self::JAVA,
            1 => Self::CPP,
            2 => Self::DOTNET,
            3 => Self::PYTHON,
            4 => Self::DELPHI,
            5 => Self::ERLANG,
            6 => Self::RUBY,
            7 => Self::OTHER,
            8 => Self::HTTP,
            9 => Self::GO,
            10 => Self::PHP,
            11 => Self::OMS,
            12 => Self::RUST,
            13 => Self::NODE_JS,
            _ => Self::OTHER,
        })
    }

    pub fn get_code(&self) -> u8 {
        *self as u8
    }

    pub fn get_code_from_name(name: &str) -> Option<Self> {
        match name.to_ascii_uppercase().as_str() {
            "JAVA" => Some(Self::JAVA),
            "CPP" => Some(Self::CPP),
            "DOTNET" => Some(Self::DOTNET),
            "PYTHON" => Some(Self::PYTHON),
            "DELPHI" => Some(Self::DELPHI),
            "ERLANG" => Some(Self::ERLANG),
            "RUBY" => Some(Self::RUBY),
            "OTHER" => Some(Self::OTHER),
            "HTTP" => Some(Self::HTTP),
            "GO" => Some(Self::GO),
            "PHP" => Some(Self::PHP),
            "OMS" => Some(Self::OMS),
            "RUST" => Some(Self::RUST),
            "NODE_JS" | "NODEJS" => Some(Self::NODE_JS),
            _ => None,
        }
    }
}

struct LanguageCodeVisitor;

impl<'de> serde::de::Visitor<'de> for LanguageCodeVisitor {
    type Value = LanguageCode;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a language code name or integer")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(LanguageCode::get_code_from_name(value).unwrap_or(LanguageCode::OTHER))
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(u8::try_from(value).map_or(LanguageCode::OTHER, LanguageCode::from))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        Ok(u8::try_from(value).map_or(LanguageCode::OTHER, LanguageCode::from))
    }
}

impl<'de> Deserialize<'de> for LanguageCode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(LanguageCodeVisitor)
    }
}

#[repr(u8)]
#[derive(Debug, PartialEq, Eq, Clone, Copy, Serialize, Default)]
pub enum SerializeType {
    #[default]
    JSON,
    ROCKETMQ,
}

impl fmt::Display for SerializeType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl SerializeType {
    pub fn value_of(code: u8) -> Option<Self> {
        match code {
            0 => Some(Self::JSON),
            1 => Some(Self::ROCKETMQ),
            _ => None,
        }
    }

    pub fn get_code(&self) -> u8 {
        *self as u8
    }
}

struct SerializeTypeVisitor;

impl<'de> serde::de::Visitor<'de> for SerializeTypeVisitor {
    type Value = SerializeType;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a serialize type name or integer")
    }

    fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        match value.to_ascii_uppercase().as_str() {
            "JSON" => Ok(SerializeType::JSON),
            "ROCKETMQ" => Ok(SerializeType::ROCKETMQ),
            _ => Err(E::custom(format!("unsupported serialize type: {value}"))),
        }
    }

    fn visit_u64<E>(self, value: u64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        u8::try_from(value)
            .ok()
            .and_then(SerializeType::value_of)
            .ok_or_else(|| E::custom(format!("unsupported serialize type code: {value}")))
    }

    fn visit_i64<E>(self, value: i64) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        u8::try_from(value)
            .ok()
            .and_then(SerializeType::value_of)
            .ok_or_else(|| E::custom(format!("unsupported serialize type code: {value}")))
    }
}

impl<'de> Deserialize<'de> for SerializeType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_any(SerializeTypeVisitor)
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error as StdError;

    use serde::Deserialize;
    use serde::Serialize;
    use serde::Serializer;

    use super::DataVersion;
    use super::RemotingDeserializable;
    use super::RemotingSerializable;

    struct FailingJsonSerialize;

    impl Serialize for FailingJsonSerialize {
        fn serialize<S>(&self, _serializer: S) -> Result<S::Ok, S::Error>
        where
            S: Serializer,
        {
            Err(<S::Error as serde::ser::Error>::custom(
                "forced JSON serialization failure",
            ))
        }
    }

    #[derive(Debug, Deserialize)]
    struct DecodedValue;

    fn assert_json_source(error: &rocketmq_error::Error) {
        let direct_source = StdError::source(error).expect("JSON error source");
        assert!(direct_source.downcast_ref::<serde_json::Error>().is_some());
    }

    #[test]
    fn protocol_json_encode_preserves_source_and_public_boundary() {
        let error = FailingJsonSerialize.encode().unwrap_err();

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);
        assert_eq!(error.descriptor().public_message(), "Serialization failed");
        assert_json_source(&error);
    }

    #[test]
    fn decode_data_version_without_state_version() {
        let version = DataVersion::decode(br#"{"counter":7,"timestamp":1700000000123}"#).unwrap();
        assert_eq!(version, DataVersion::with_values(0, 1_700_000_000_123, 7));
    }

    #[test]
    fn protocol_json_decode_preserves_source_and_public_boundary() {
        let error = DecodedValue::decode(b"invalid").unwrap_err();

        assert_eq!(error.descriptor(), &rocketmq_error::CORE_SERIALIZATION_FAILED);
        assert_eq!(error.descriptor().public_message(), "Serialization failed");
        assert_json_source(&error);
    }

    /// The generic decode checks UTF-8 once for the whole body; it must accept and reject the
    /// same bodies as `serde_json::from_slice` and decode the same values.
    #[test]
    fn generic_decode_matches_a_byte_slice_parse() {
        #[derive(Debug, PartialEq, Deserialize)]
        struct Body {
            name: String,
            #[serde(default)]
            tags: Vec<String>,
        }

        let with_byte = |text: &str, byte: u8| {
            let mut body = text.as_bytes().to_vec();
            let at = body.iter().position(|b| *b == b'?').expect("placeholder");
            body[at] = byte;
            body
        };
        let bodies = [
            br#"{"name":"plain","tags":["a","b"]}"#.to_vec(),
            r#"{"name":"主题-ü","tags":["esc\"apedé\n"]}"#.as_bytes().to_vec(),
            br#"{"name":"lone \ud800"}"#.to_vec(),
            br#"{"name":1}"#.to_vec(),
            br#"{"name":"x"} trailing"#.to_vec(),
            with_byte(r#"{"name":"bad?"}"#, 0xff),
            with_byte(r#"{"name":"x","unknown":"bad?"}"#, 0xff),
            with_byte(r#"{"name":"x","unknown":{"k?":1}}"#, 0xff),
            with_byte(r#"{?"name":"x"}"#, 0xc3),
        ];
        let mut accepted = 0;
        for (index, body) in bodies.iter().enumerate() {
            let decoded = <Body as RemotingDeserializable>::decode(body);
            let expected = serde_json::from_slice::<Body>(body);
            match (decoded, expected) {
                (Ok(decoded), Ok(expected)) => {
                    accepted += 1;
                    assert_eq!(decoded, expected, "body {index}");
                }
                (Err(_), Err(_)) => {}
                (decoded, expected) => panic!(
                    "body {index}: decode ok {} but byte-slice parse ok {}",
                    decoded.is_ok(),
                    expected.is_ok()
                ),
            }
        }
        assert_eq!(accepted, 4, "two valid bodies and two skipped invalid strings decode");
    }
}
