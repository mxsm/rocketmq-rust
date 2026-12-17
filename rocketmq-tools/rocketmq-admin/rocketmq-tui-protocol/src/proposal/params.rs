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

//! Bind scalar input to one specific command before exposing a draft or receipt.

use std::collections::BTreeMap;
use std::fmt;

use serde::de::{Error as _, MapAccess, Visitor};
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;

use super::{ProposalCommand, TopicProposalParams};
use crate::ErrorCode;

const INVALID: ErrorCode = ErrorCode::InvalidArgument;
const MAX_PUBLIC_BYTES: usize = 8192;
const MAX_FIELDS: usize = 24;

/// Command-bound, public-only scalar values. Values stay absent until supplied.
/// A standalone map has no command discriminator, so deserialize the enclosing
/// request or receipt, or use [Self::from_fields] for a local form.
#[derive(Clone, Eq, PartialEq)]
pub struct ProposalParams {
    pub(super) command: ProposalCommand,
    values: BTreeMap<String, String>,
}

impl Default for ProposalParams {
    fn default() -> Self {
        Self {
            command: ProposalCommand::TopicUpdate,
            values: BTreeMap::new(),
        }
    }
}

impl fmt::Debug for ProposalParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ProposalParams(..)")
    }
}

impl ProposalParams {
    pub fn get(&self, name: &str) -> Option<&str> {
        self.values.get(name).map(String::as_str)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&str, &str)> {
        self.values.iter().map(|(key, value)| (key.as_str(), value.as_str()))
    }

    pub const fn command(&self) -> ProposalCommand {
        self.command
    }

    /// Validate the public portion of an operator's form. Numbers and flags
    /// use canonical form spellings and are serialized as their JSON types.
    ///
    /// # Errors
    /// Rejects duplicate, local, unknown, oversized or malformed fields.
    pub fn from_fields(
        command: ProposalCommand,
        fields: impl IntoIterator<Item = (String, String)>,
    ) -> Result<Self, ErrorCode> {
        let mut values = BTreeMap::new();
        for (key, value) in fields {
            if values.len() >= MAX_FIELDS || command.kind(&key).is_none() || values.insert(key, value).is_some() {
                return Err(INVALID);
            }
        }
        let params = Self { command, values };
        params.validate(command)?;
        Ok(params)
    }

    /// Validate only supplied public parameters. The local TUI still checks
    /// required fields, credentials, targets, parameter combinations and scope.
    ///
    /// # Errors
    /// Returns an invalid argument for another command or invalid field values.
    pub fn validate(&self, command: ProposalCommand) -> Result<(), ErrorCode> {
        if self.command != command || self.values.len() > MAX_FIELDS {
            return Err(INVALID);
        }
        let mut remaining = MAX_PUBLIC_BYTES;
        for (key, value) in self.iter() {
            remaining = remaining.checked_sub(key.len() + value.len()).ok_or(INVALID)?;
            command.kind(key).and_then(|kind| kind.scalar(value)).ok_or(INVALID)?;
        }
        // Commands with a broker address in the local form accept a broker
        // name or a cluster. Controller operations may require both identities.
        if command.accepts_field_name("broker_addr")
            && self.get("broker_name").is_some()
            && self.get("cluster_name").is_some()
        {
            return Err(INVALID);
        }
        if self
            .get("from_broker")
            .is_some_and(|from| self.get("to_broker") == Some(from))
        {
            return Err(INVALID);
        }
        if command == ProposalCommand::BrokerCommitLogReadAhead {
            // The manual service gives enable precedence over disable and
            // mode. Do not let one public field silently override another.
            let enable = self.get("enable") == Some("true");
            let disable = self.get("disable") == Some("true");
            let mode = self.get("mode").is_some();
            if (enable && disable)
                || (mode && (enable || disable))
                || (self.get("show_only") == Some("true")
                    && (mode || enable || disable || self.get("read_ahead_size").is_some()))
            {
                return Err(INVALID);
            }
        }
        if let (Some(begin), Some(end)) = (self.get("begin_timestamp"), self.get("end_timestamp")) {
            if begin.parse::<u64>().map_err(|_| INVALID)? > end.parse::<u64>().map_err(|_| INVALID)? {
                return Err(INVALID);
            }
        }
        Ok(())
    }

    /// Recover the original typed Topic patch without inserting defaults.
    ///
    /// # Errors
    /// Returns an invalid argument for any other command or malformed patch.
    pub fn topic_params(&self) -> Result<TopicProposalParams, ErrorCode> {
        self.validate(ProposalCommand::TopicUpdate)?;
        serde_json::from_value(serde_json::to_value(self).map_err(|_| INVALID)?).map_err(|_| INVALID)
    }
}

impl TryFrom<TopicProposalParams> for ProposalParams {
    type Error = ErrorCode;

    fn try_from(value: TopicProposalParams) -> Result<Self, Self::Error> {
        value.validate()?;
        let fields: WireFields =
            serde_json::from_value(serde_json::to_value(value).map_err(|_| INVALID)?).map_err(|_| INVALID)?;
        fields.bind(ProposalCommand::TopicUpdate)
    }
}

impl Serialize for ProposalParams {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(self.values.len()))?;
        for (key, value) in self.iter() {
            let scalar = self
                .command
                .kind(key)
                .and_then(|kind| kind.scalar(value))
                .ok_or_else(|| serde::ser::Error::custom(INVALID))?;
            map.serialize_entry(key, &scalar)?;
        }
        map.end()
    }
}

// The command tag can occur after params. Retain JSON types until it is
// known. Deserialize a map directly so duplicate keys never collapse.
pub(crate) struct WireFields(BTreeMap<String, Value>);

impl WireFields {
    pub(crate) fn bind(self, command: ProposalCommand) -> Result<ProposalParams, ErrorCode> {
        let mut values = BTreeMap::new();
        for (key, scalar) in self.0 {
            let text = match &scalar {
                Value::String(s) => s.clone(),
                Value::Bool(_) | Value::Number(_) => scalar.to_string(),
                Value::Null | Value::Array(_) | Value::Object(_) => return Err(INVALID),
            };
            if command.kind(&key).and_then(|kind| kind.scalar(&text)) != Some(scalar) {
                return Err(INVALID);
            }
            values.insert(key, text);
        }
        let params = ProposalParams { command, values };
        params.validate(command)?;
        Ok(params)
    }
}

impl<'de> Deserialize<'de> for WireFields {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> Visitor<'de> for Fields {
            type Value = WireFields;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a bounded map of public fields")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = BTreeMap::new();
                while let Some(key) = map.next_key::<String>()? {
                    if fields.len() >= MAX_FIELDS || key.len() > 64 || fields.contains_key(&key) {
                        return Err(M::Error::custom(INVALID));
                    }
                    let value: Value = map.next_value()?;
                    if !value.is_string() && !value.is_boolean() && !value.is_u64() {
                        return Err(M::Error::custom(INVALID));
                    }
                    fields.insert(key, value);
                }
                Ok(WireFields(fields))
            }
        }
        deserializer.deserialize_map(Fields)
    }
}
