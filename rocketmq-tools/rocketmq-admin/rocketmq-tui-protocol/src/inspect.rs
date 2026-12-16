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

use std::fmt;

use schemars::{schema_for, JsonSchema, Schema};
use serde::{Deserialize, Deserializer, Serialize};

use crate::request::{object, present};
use crate::types::{LagGroup, LagTopic};
use crate::ErrorCode;

const MAX_SECONDS: u64 = 86_400;
const MAX_TOKEN_BYTES: usize = 255;
const TOKEN: &str = r"^[^\s\x00-\x1f\x7f-\x9f]+$";
const PHYSICAL: &str = r"^([0-9a-fA-F]{8}|[0-9a-fA-F]{32})0000[0-9a-fA-F]{4}[0-7][0-9a-fA-F]{15}$";

/// The lookup kind is explicit. A hexadecimal business key stays a key.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MessageLookup<'a> {
    Key(&'a str),
    UniqueId(&'a str),
    PhysicalId(&'a str),
}

impl fmt::Debug for MessageLookup<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MessageLookup(..)")
    }
}

#[derive(Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Lookup {
    Key(String),
    UniqueId(String),
    PhysicalId(String),
}

/// Read masked metadata for one topic. The user chooses among multiple
/// matches in the TUI. No caller-supplied selection is accepted.
#[derive(Clone, Eq, PartialEq, Serialize, JsonSchema)]
#[schemars(with = "InspectFields")]
pub struct InspectMessageParams {
    topic: LagTopic,
    #[serde(flatten)]
    lookup: Lookup,
    #[serde(skip_serializing_if = "Option::is_none")]
    group: Option<LagGroup>,
    since_seconds: u64,
}

// Decode named fields before converting to the closed lookup enum so that
// unknown fields, explicit nulls and multiple indices are never ignored.
#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(inline, extend("oneOf" = [
    {"required":["key"]}, {"required":["unique_id"]}, {"required":["physical_id"]}
]))]
struct InspectFields {
    topic: LagTopic,
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    #[schemars(with = "LagGroup")]
    group: Option<LagGroup>,
    /// Business key, at most 255 UTF-8 bytes.
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String", extend("pattern" = TOKEN, "maxLength" = MAX_TOKEN_BYTES))]
    key: Option<String>,
    /// Producer-assigned ID, at most 255 UTF-8 bytes.
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String", extend("pattern" = TOKEN, "maxLength" = MAX_TOKEN_BYTES))]
    unique_id: Option<String>,
    /// Hexadecimal physical ID for a master pinned by the selected context.
    #[serde(default, deserialize_with = "present", skip_serializing_if = "Option::is_none")]
    #[schemars(with = "String", extend("pattern" = PHYSICAL))]
    physical_id: Option<String>,
    #[serde(default = "default_window")]
    #[schemars(extend("minimum" = 1, "maximum" = MAX_SECONDS))]
    since_seconds: u64,
}

fn default_window() -> u64 {
    1800
}

impl fmt::Debug for InspectMessageParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("InspectMessageParams(..)")
    }
}

impl<'de> Deserialize<'de> for InspectMessageParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let fields: InspectFields = object(d)?;
        let lookup = match (fields.key, fields.unique_id, fields.physical_id) {
            (Some(key), None, None) => Lookup::Key(key),
            (None, Some(id), None) => Lookup::UniqueId(id),
            (None, None, Some(id)) => Lookup::PhysicalId(id),
            _ => return Err(serde::de::Error::custom(ErrorCode::InvalidArgument)),
        };
        Self::checked(fields.topic, lookup, fields.group, fields.since_seconds).map_err(serde::de::Error::custom)
    }
}

impl InspectMessageParams {
    /// # Errors
    /// Rejects invalid scopes, tokens, physical ID encodings and time windows.
    /// Core additionally verifies that a physical ID belongs to a pinned master.
    pub fn try_new(
        topic: &str,
        lookup: MessageLookup<'_>,
        group: Option<&str>,
        since_seconds: u64,
    ) -> Result<Self, ErrorCode> {
        let lookup = match lookup {
            MessageLookup::Key(key) => Lookup::Key(key.to_owned()),
            MessageLookup::UniqueId(id) => Lookup::UniqueId(id.to_owned()),
            MessageLookup::PhysicalId(id) => Lookup::PhysicalId(id.to_owned()),
        };
        Self::checked(
            topic.to_owned().try_into()?,
            lookup,
            group.map(|name| name.to_owned().try_into()).transpose()?,
            since_seconds,
        )
    }

    fn checked(
        topic: LagTopic,
        lookup: Lookup,
        group: Option<LagGroup>,
        since_seconds: u64,
    ) -> Result<Self, ErrorCode> {
        let valid = match &lookup {
            Lookup::Key(token) | Lookup::UniqueId(token) => {
                (1..=MAX_TOKEN_BYTES).contains(&token.len())
                    && !token.chars().any(|c| c.is_whitespace() || c.is_control())
            }
            Lookup::PhysicalId(id) => valid_physical_id(id),
        };
        if !valid || !(1..=MAX_SECONDS).contains(&since_seconds) {
            return Err(ErrorCode::InvalidArgument);
        }
        Ok(Self {
            topic,
            lookup,
            group,
            since_seconds,
        })
    }

    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    pub fn group(&self) -> Option<&str> {
        self.group.as_ref().map(LagGroup::as_str)
    }

    pub fn lookup(&self) -> MessageLookup<'_> {
        match &self.lookup {
            Lookup::Key(key) => MessageLookup::Key(key),
            Lookup::UniqueId(id) => MessageLookup::UniqueId(id),
            Lookup::PhysicalId(id) => MessageLookup::PhysicalId(id),
        }
    }

    pub fn since_seconds(&self) -> u64 {
        self.since_seconds
    }

    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

// An IPv4 or IPv6 address, a four-byte port fitting u16 and a nonnegative i64 offset.
fn valid_physical_id(id: &str) -> bool {
    let port = match id.len() {
        32 => 8,
        56 => 32,
        _ => return false,
    };
    id.bytes().all(|b| b.is_ascii_hexdigit()) && id[port..].starts_with("0000") && id.as_bytes()[port + 8] <= b'7'
}
