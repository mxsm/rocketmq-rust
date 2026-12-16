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

//! Read-only checks scoped to the paired context. Timing is expressed in whole seconds.

use schemars::{schema_for, JsonSchema, Schema};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;

use crate::request::object;
use crate::types::{LagGroup, LagTopic};
use crate::ErrorCode;

const MAX_INTERVAL: u64 = 60;
const MAX_ROUNDS: usize = 12;
// Reserve the last full 8 s sample in the Core watch budget of 600 s.
const MAX_LAST_START: u64 = 600 - 8;

/// The selected window supplies the complete environment and read policy.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DoctorParams {}

impl DoctorParams {
    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(try_from = "u64")]
#[schemars(inline, extend("minimum" = 1, "maximum" = MAX_INTERVAL))]
struct Interval(u64);

impl Default for Interval {
    fn default() -> Self {
        Self(10)
    }
}

impl TryFrom<u64> for Interval {
    type Error = ErrorCode;

    fn try_from(seconds: u64) -> Result<Self, Self::Error> {
        (1..=MAX_INTERVAL)
            .contains(&seconds)
            .then_some(Self(seconds))
            .ok_or(ErrorCode::InvalidArgument)
    }
}

/// Compare exactly two samples from one group and one business topic.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiagnoseLagParams {
    group: LagGroup,
    topic: LagTopic,
    #[serde(default)]
    interval_seconds: Interval,
}

impl DiagnoseLagParams {
    /// # Errors
    /// Rejects invalid sampler names, retry or dead-letter topics and intervals outside 1–60 seconds.
    pub fn try_new(group: &str, topic: &str, interval_seconds: u64) -> Result<Self, ErrorCode> {
        Ok(Self {
            group: group.to_owned().try_into()?,
            topic: topic.to_owned().try_into()?,
            interval_seconds: interval_seconds.try_into()?,
        })
    }

    pub fn group(&self) -> &str {
        self.group.as_str()
    }

    pub fn topic(&self) -> &str {
        self.topic.as_str()
    }

    pub fn interval_seconds(&self) -> u64 {
        self.interval_seconds.0
    }

    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

/// Observe the same group and topic in 2–12 planned slots within ten minutes.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, JsonSchema)]
pub struct WatchLagParams(WatchFields);

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(inline, transform = watch_limits)]
struct WatchFields {
    group: LagGroup,
    topic: LagTopic,
    #[serde(default)]
    interval_seconds: Interval,
    #[serde(default = "default_rounds")]
    #[schemars(extend("minimum" = 2, "maximum" = MAX_ROUNDS))]
    rounds: usize,
}

fn default_rounds() -> usize {
    6
}

impl<'de> Deserialize<'de> for WatchLagParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::checked(object(d)?).map_err(serde::de::Error::custom)
    }
}

impl WatchLagParams {
    /// # Errors
    /// Rejects invalid sample targets, unbounded schedules and plans without
    /// enough time to take the last sample.
    pub fn try_new(group: &str, topic: &str, interval_seconds: u64, rounds: usize) -> Result<Self, ErrorCode> {
        Self::checked(WatchFields {
            group: group.to_owned().try_into()?,
            topic: topic.to_owned().try_into()?,
            interval_seconds: interval_seconds.try_into()?,
            rounds,
        })
    }

    fn checked(fields: WatchFields) -> Result<Self, ErrorCode> {
        if !(2..=MAX_ROUNDS).contains(&fields.rounds) || fields.interval_seconds.0 > max_interval(fields.rounds) {
            return Err(ErrorCode::InvalidArgument);
        }
        Ok(Self(fields))
    }

    pub fn group(&self) -> &str {
        self.0.group.as_str()
    }

    pub fn topic(&self) -> &str {
        self.0.topic.as_str()
    }

    pub fn interval_seconds(&self) -> u64 {
        self.0.interval_seconds.0
    }

    pub fn rounds(&self) -> usize {
        self.0.rounds
    }

    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

fn max_interval(rounds: usize) -> u64 {
    MAX_LAST_START / (rounds - 1) as u64
}

fn watch_limits(schema: &mut Schema) {
    let mut limits = Vec::new();
    for rounds in 2..=MAX_ROUNDS {
        let maximum = max_interval(rounds);
        if maximum < MAX_INTERVAL {
            limits.push(json!({
                "if": {"required": ["rounds"], "properties": {"rounds": {"const": rounds}}},
                "then": {"properties": {"interval_seconds": {"maximum": maximum}}}
            }));
        }
    }
    schema.insert("allOf".into(), limits.into());
}
