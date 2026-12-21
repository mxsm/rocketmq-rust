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

use std::time::Duration;

use schemars::{schema_for, JsonSchema, Schema};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::json;

use crate::limits::{MONITORING_SCAN_ALLOWANCE, MONITORING_TIMEOUT};
use crate::request::object;
use crate::ErrorCode;

const MAX_ROUNDS: u32 = 10;
const MIN_INTERVAL_MS: u64 = 1_000;
const MAX_INTERVAL_MS: u64 = 60_000;
const MAX_EVENTS: usize = 256;

/// Each run needs approval in the selected window and samples lag for all groups in scope.
/// Total time between rounds cannot exceed 120 seconds. The execution deadline also includes RPCs.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, JsonSchema)]
pub struct MonitoringParams(MonitoringFields);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default, deny_unknown_fields)]
#[schemars(inline, transform = add_wait_limits)]
struct MonitoringFields {
    #[schemars(extend("minimum" = 1, "maximum" = MAX_ROUNDS))]
    round_count: u32,
    #[schemars(extend("minimum" = MIN_INTERVAL_MS, "maximum" = MAX_INTERVAL_MS))]
    round_interval_millis: u64,
    /// Limits retained events only. Each round still scans all groups in scope.
    #[schemars(extend("minimum" = 1, "maximum" = MAX_EVENTS))]
    max_events: usize,
}

impl Default for MonitoringFields {
    fn default() -> Self {
        Self {
            round_count: 3,
            round_interval_millis: 5_000,
            max_events: 128,
        }
    }
}

impl<'de> Deserialize<'de> for MonitoringParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let fields: MonitoringFields = object(d)?;
        Self::try_new(fields.round_count, fields.round_interval_millis, fields.max_events)
            .map_err(serde::de::Error::custom)
    }
}

impl MonitoringParams {
    /// # Errors
    /// Returns [`ErrorCode::InvalidArgument`] for out-of-range inputs or excessive cumulative wait.
    pub fn try_new(round_count: u32, round_interval_millis: u64, max_events: usize) -> Result<Self, ErrorCode> {
        if !(1..=MAX_ROUNDS).contains(&round_count)
            || !(MIN_INTERVAL_MS..=MAX_INTERVAL_MS).contains(&round_interval_millis)
            || !(1..=MAX_EVENTS).contains(&max_events)
            || u128::from(round_count - 1) * u128::from(round_interval_millis) > MONITORING_TIMEOUT.as_millis()
        {
            return Err(ErrorCode::InvalidArgument);
        }
        Ok(Self(MonitoringFields {
            round_count,
            round_interval_millis,
            max_events,
        }))
    }

    pub fn round_count(&self) -> u32 {
        self.0.round_count
    }

    pub fn round_interval_millis(&self) -> u64 {
        self.0.round_interval_millis
    }

    pub fn max_events(&self) -> usize {
        self.0.max_events
    }

    /// How long an approved scan may run. The pauses between rounds are
    /// limited to [`MONITORING_TIMEOUT`], so the budget adds
    /// [`MONITORING_SCAN_ALLOWANCE`] for the scans. It is never shorter than
    /// [`MONITORING_TIMEOUT`].
    pub fn run_budget(&self) -> Duration {
        let waits = Duration::from_millis(u64::from(self.0.round_count - 1) * self.0.round_interval_millis);
        MONITORING_TIMEOUT.max(waits + MONITORING_SCAN_ALLOWANCE)
    }

    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

// JSON Schema has no product constraint. Advertise a narrower interval only
// for round counts whose combined pauses would otherwise exceed the budget.
fn add_wait_limits(schema: &mut Schema) {
    let mut limits = Vec::new();
    for rounds in 2..=MAX_ROUNDS {
        let max_ms = MONITORING_TIMEOUT.as_millis() / u128::from(rounds - 1);
        if max_ms < u128::from(MAX_INTERVAL_MS) {
            limits.push(json!({
                "if": {"required": ["round_count"], "properties": {"round_count": {"const": rounds}}},
                "then": {"properties": {"round_interval_millis": {"maximum": max_ms}}}
            }));
        }
    }
    schema.insert("allOf".into(), limits.into());
}
