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

//! Proposals carry a draft only. Review, target resolution and confirmation
//! belong to the paired window and have no IPC request representation.

use std::fmt;
use std::str::FromStr;

use schemars::{schema_for, JsonSchema, Schema};
use serde::{Deserialize, Deserializer, Serialize};

use crate::request::{present, string_tag};
use crate::{display_name, ErrorCode, RequestKey, SessionId};

mod command;
mod field;
mod params;
mod schema;

pub use command::ProposalCommand;
pub use params::ProposalParams;
pub(crate) use params::WireFields;

/// Submitting the same request key again must compare the entire draft,
/// including the agent's explanation. No field requests immediate execution.
#[derive(Clone, Eq, PartialEq, Serialize)]
pub struct ProposeChange {
    pub session_id: SessionId,
    pub request_key: RequestKey,
    pub command: ProposalCommand,
    pub params: ProposalParams,
    /// Plain text supplied by the agent. Never include secrets in a reason.
    pub reason: String,
}

impl<'de> Deserialize<'de> for ProposeChange {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Draft {
            session_id: SessionId,
            request_key: RequestKey,
            #[serde(deserialize_with = "string_tag")]
            command: ProposalCommand,
            params: WireFields,
            #[serde(deserialize_with = "reason")]
            reason: String,
        }
        let draft: Draft = crate::request::object(d)?;
        Ok(Self {
            session_id: draft.session_id,
            request_key: draft.request_key,
            command: draft.command,
            params: draft.params.bind(draft.command).map_err(serde::de::Error::custom)?,
            reason: draft.reason,
        })
    }
}

impl fmt::Debug for ProposeChange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProposeChange")
            .field("command", &self.command)
            .finish_non_exhaustive()
    }
}

fn reason<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let text = String::deserialize(d)?;
    if text.trim().is_empty() || text.chars().count() > 512 || display_name(&text) != text {
        return Err(serde::de::Error::custom(ErrorCode::InvalidArgument));
    }
    Ok(text)
}

// The form and the wire share a closed set of spellings. Deserialize as
// strings to exclude Serde's alternate numeric and object enum encodings.
macro_rules! proposal_tag {
    ($name:ident { $($variant:ident => $value:literal),+ $(,)? }) => {
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
        pub enum $name {
            $(#[serde(rename = $value)] $variant),+
        }

        impl $name {
            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $value),+
                }
            }
        }

        impl FromStr for $name {
            type Err = ErrorCode;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($value => Ok(Self::$variant),)+
                    _ => Err(ErrorCode::InvalidArgument),
                }
            }
        }
    }
}

proposal_tag!(ProposalTarget {
    Broker => "broker",
    Cluster => "cluster",
});
proposal_tag!(ProposalMessageType {
    Normal => "normal",
    Fifo => "fifo",
    Delay => "delay",
    Transaction => "transaction",
    Unspecified => "unspecified",
});

/// Omitted fields are deliberately absent. A patch must preserve them on
/// each existing broker, and the operator must review any creation defaults.
#[derive(Clone, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TopicProposalParams {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "topic")]
    #[schemars(with = "String", extend("pattern" = r"^[a-zA-Z0-9_%|-]{1,127}$"))]
    pub topic: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "optional_tag")]
    #[schemars(with = "ProposalTarget")]
    pub target_type: Option<ProposalTarget>,
    /// Exact broker or cluster name in this context. Do not supply an address.
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "target")]
    #[schemars(with = "String", extend("pattern" = r"^[a-zA-Z0-9._%-]{1,128}$"))]
    pub target: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "queues")]
    #[schemars(with = "u32", extend("minimum" = 1, "maximum" = 128))]
    pub read_queue_nums: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "queues")]
    #[schemars(with = "u32", extend("minimum" = 1, "maximum" = 128))]
    pub write_queue_nums: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "permission")]
    #[schemars(with = "u32", extend("minimum" = 2, "maximum" = 7))]
    pub perm: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "bool")]
    pub order: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "optional_tag")]
    #[schemars(with = "ProposalMessageType")]
    pub message_type: Option<ProposalMessageType>,
}

impl fmt::Debug for TopicProposalParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TopicProposalParams(..)")
    }
}

impl TopicProposalParams {
    pub fn schema() -> Schema {
        schema_for!(Self)
    }

    /// Validate only supplied fields, including local edits. The TUI must
    /// separately check the complete request, permissions and live scope.
    ///
    /// # Errors
    /// Returns an invalid argument for a malformed name, address, queue count or permission.
    pub fn validate(&self) -> Result<(), ErrorCode> {
        if self.topic.as_deref().is_none_or(valid_topic)
            && self.target.as_deref().is_none_or(valid_target)
            && self.read_queue_nums.is_none_or(valid_queues)
            && self.write_queue_nums.is_none_or(valid_queues)
            && self.perm.is_none_or(valid_permission)
        {
            Ok(())
        } else {
            Err(ErrorCode::InvalidArgument)
        }
    }

    pub fn user_fields(&self) -> Vec<String> {
        [
            ("topic", self.topic.is_none()),
            ("target_type", self.target_type.is_none()),
            ("target", self.target.is_none()),
        ]
        .into_iter()
        .filter(|(_, missing)| *missing)
        .map(|(field, _)| field.to_owned())
        .collect()
    }
}

fn valid_topic(name: &str) -> bool {
    (1..=127).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"%_-|".contains(&b))
}

pub(crate) fn valid_target(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._%-".contains(&b))
        && name.parse::<std::net::IpAddr>().is_err()
        && !matches!(name, "." | "..")
}

fn valid_queues(count: u32) -> bool {
    (1..=128).contains(&count)
}

fn valid_permission(value: u32) -> bool {
    (2..=7).contains(&value)
}

pub(crate) fn optional_tag<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    string_tag(d).map(Some)
}

fn topic<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    checked(d, |name: &String| valid_topic(name))
}

fn target<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    checked(d, |name: &String| valid_target(name))
}

fn queues<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    checked(d, |count| valid_queues(*count))
}

fn permission<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u32>, D::Error> {
    checked(d, |value| valid_permission(*value))
}

fn checked<'de, T: Deserialize<'de>, D: Deserializer<'de>>(
    d: D,
    valid: impl FnOnce(&T) -> bool,
) -> Result<Option<T>, D::Error> {
    let value = T::deserialize(d)?;
    if !valid(&value) {
        return Err(serde::de::Error::custom(ErrorCode::InvalidArgument));
    }
    Ok(Some(value))
}
