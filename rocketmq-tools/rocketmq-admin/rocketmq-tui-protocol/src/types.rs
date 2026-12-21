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

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::limits::{DEFAULT_WAIT_MS, MAX_KEY_BYTES, MAX_NAME_BYTES, MAX_WAIT_MS};
use crate::ErrorCode;

// Each type has a single checked construction path, including deserialization.
// Schema patterns apply to the wire spelling, before name normalization.
macro_rules! identifier {
    ($(#[$attr:meta])* $name:ident, $pattern:literal, $parse:expr) => {
        #[derive(Clone, Eq, Hash, PartialEq, Serialize, Deserialize, JsonSchema)]
        $(#[$attr])*
        #[serde(try_from = "String")]
        #[schemars(extend("pattern" = $pattern))]
        pub struct $name(String);

        impl TryFrom<String> for $name {
            type Error = ErrorCode;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                ($parse)(value).map(Self).ok_or(ErrorCode::InvalidArgument)
            }
        }

        impl $name {
            pub fn as_str(&self) -> &str {
                &self.0
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(concat!(stringify!($name), "(..)"))
            }
        }
    };
}

identifier!(
    /// An instance is named by 128 random bits encoded as lowercase hex after the prefix.
    SessionId, "^s_[0-9a-f]{32}$", |value: String| {
        let id = value.strip_prefix("s_")?;
        (id.len() == 32 && id.bytes().all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))).then_some(value)
    }
);

impl SessionId {
    /// Callers supply fresh random bytes on each TUI startup.
    pub fn from_bytes(bytes: [u8; 16]) -> Self {
        Self(format!("s_{:032x}", u128::from_be_bytes(bytes)))
    }
}

fn key_char(b: u8) -> bool {
    b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')
}

identifier!(
    /// A caller-generated idempotency key scoped to one approved connection.
    RequestKey, "^[a-zA-Z0-9_-]{1,64}$", |value: String| {
        ((1..=MAX_KEY_BYTES).contains(&value.len()) && value.bytes().all(key_char)).then_some(value)
    }
);

identifier!(
    /// An opaque identifier assigned by the TUI.
    ExecutionId, "^e_[a-zA-Z0-9_-]+$", |value: String| {
        let id = value.strip_prefix("e_")?;
        (!id.is_empty() && id.bytes().all(key_char)).then_some(value)
    }
);

identifier!(
    /// The catalog's only single-word ID is `doctor`.
    ///
    /// ```
    /// use rocketmq_tui_protocol::CommandId;
    ///
    /// assert!(CommandId::try_from("doctor".to_owned()).is_ok());
    /// assert!(CommandId::try_from("unknown".to_owned()).is_err());
    /// ```
    CommandId, r"^(doctor|[a-zA-Z0-9_]+(\.[a-zA-Z0-9_]+)+)$", |value: String| {
        let dotted = value.contains('.') && value.split('.').all(|part| !part.is_empty()
            && part.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
        (value == "doctor" || dotted).then_some(value)
    }
);

// The diagnostic sampler accepts a narrower alphabet and length than
// consumer.progress. Validate the original spelling before any normalization.
fn sample_name(value: &str) -> bool {
    (1..=127).contains(&value.len()) && value.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-%".contains(&b))
}

identifier!(
    #[schemars(inline)]
    LagGroup,
    "^[a-zA-Z0-9._%-]{1,127}$",
    |value: String| sample_name(&value).then_some(value)
);

identifier!(
    #[schemars(inline, extend("not" = {"pattern": "^%(RETRY|DLQ)%"}))]
    LagTopic,
    "^[a-zA-Z0-9._%-]{1,127}$",
    |value: String| {
        (sample_name(&value) && !value.starts_with("%RETRY%") && !value.starts_with("%DLQ%")).then_some(value)
    }
);

// Apply the same byte limit and normalization before request-key comparison.
// Admin Core also checks the domain rules for each type before any discovery.
macro_rules! query_name {
    ($name:ident) => {
        identifier!(
            /// Case-sensitive. The length limit counts UTF-8 bytes after trimming.
            $name, r"^[^\x00-\x1f\x7f-\x9f*?]*[^\s\x00-\x1f\x7f-\x9f*?][^\x00-\x1f\x7f-\x9f*?]*$", |value: String| {
                if value.contains(['*', '?']) || value.contains(char::is_control) {
                    return None;
                }
                let trimmed = value.trim();
                (1..=MAX_NAME_BYTES).contains(&trimmed.len()).then(|| trimmed.to_owned())
            }
        );
    };
}

query_name!(ClusterName);
query_name!(ConsumerGroup);
query_name!(TopicName);

// Match TopicValidator for route and cluster reads without narrowing the
// existing consumer.progress wire contract. Reject controls before trimming.
identifier!(
    #[schemars(inline)]
    RouteTopic,
    r"^[^\S\x00-\x1f\x7f-\x9f]*[a-zA-Z0-9_%|-]{1,127}[^\S\x00-\x1f\x7f-\x9f]*$",
    |value: String| {
        if value.contains(char::is_control) {
            return None;
        }
        let topic = value.trim();
        ((1..=127).contains(&topic.len()) && topic.bytes().all(|b| b.is_ascii_alphanumeric() || b"%_-|".contains(&b)))
            .then(|| topic.to_owned())
    }
);

/// Total wait budget, including busy retries. Zero requests an immediate reply.
/// Ending the wait does not cancel the execution.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "u16")]
#[schemars(extend("maximum" = MAX_WAIT_MS))]
pub struct WaitMs(u16);

impl TryFrom<u16> for WaitMs {
    type Error = ErrorCode;

    fn try_from(value: u16) -> Result<Self, Self::Error> {
        (value <= MAX_WAIT_MS)
            .then_some(Self(value))
            .ok_or(ErrorCode::InvalidArgument)
    }
}

impl Default for WaitMs {
    fn default() -> Self {
        Self(DEFAULT_WAIT_MS)
    }
}

impl WaitMs {
    pub fn get(self) -> u16 {
        self.0
    }
}
