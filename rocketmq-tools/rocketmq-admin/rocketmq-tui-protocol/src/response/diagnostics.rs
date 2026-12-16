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

//! Diagnostics expose closed outcomes and aggregate evidence. Names, addresses,
//! raw warnings, samples and configuration remain in the selected window.

use std::fmt::Display;
use std::str::FromStr;

use schemars::JsonSchema;
use serde::de::IntoDeserializer;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::request::string_tag;

/// Outcome of a diagnostic report, independent of the execution receipt status.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DiagnosticStatus {
    Complete,
    SnapshotOnly,
    Planned,
    Blocked,
    Partial,
    Invalid,
    NotFound,
    Failed,
    Timeout,
    Denied,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DoctorCheck {
    NotChecked,
    Interrupted,
    Passed,
    ClusterMismatch,
    MasterMissing,
    UnexpectedMaster,
    Duplicate,
    InvalidEvidence,
    RouteMissing,
    RouteMismatch,
    Denied,
    Timeout,
    DeadlineSkipped,
    Unavailable,
    BudgetExhausted,
}

/// Read evidence for the configured target. No check establishes write access.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DoctorSummary {
    #[serde(deserialize_with = "string_tag")]
    pub status: DiagnosticStatus,
    #[serde(deserialize_with = "string_tag")]
    pub identity: DoctorCheck,
    #[serde(deserialize_with = "string_tag")]
    pub route: DoctorCheck,
    pub expected_masters: u32,
    pub passed_masters: u32,
}

/// Totals require complete coverage. Observed lag may survive a partial sample.
/// Null denotes unavailable evidence and a measured zero is the string "0".
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiagnoseLagSummary {
    #[serde(deserialize_with = "string_tag")]
    pub status: DiagnosticStatus,
    pub samples: u32,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub first_total_lag: Option<u128>,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub total_lag: Option<u128>,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub observed_lag: Option<u128>,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub lag_delta: Option<i128>,
    pub truncated: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LagTrend {
    Rising,
    Recovering,
    Steady,
    Mixed,
}

/// Delta and trend describe the full window. A single adjacent comparison
/// cannot stand in for a trend across missing samples.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct WatchLagSummary {
    #[serde(deserialize_with = "string_tag")]
    pub status: DiagnosticStatus,
    pub rounds: u32,
    pub recorded_rounds: u32,
    pub complete_rounds: u32,
    pub missing_rounds: u32,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub first_total_lag: Option<u128>,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub total_lag: Option<u128>,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub lag_delta: Option<i128>,
    #[serde(deserialize_with = "nullable_trend")]
    #[schemars(schema_with = "Option::<LagTrend>::json_schema")]
    pub trend: Option<LagTrend>,
}

/// Preview only. Queue offsets, the requested time and any reset form stay local.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PlanOffsetSummary {
    #[serde(deserialize_with = "string_tag")]
    pub status: DiagnosticStatus,
    pub eligible: bool,
    pub rewind_queues: u32,
    pub skipped_queues: u32,
    pub blocked_queues: u32,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub impact_offsets: Option<u128>,
    #[serde(serialize_with = "write_zero", deserialize_with = "read_zero")]
    #[schemars(extend("const" = 0))]
    pub remote_writes: u8,
}

/// The one-based selection is local to this result. No lookup token,
/// message, client address or trace record crosses the result boundary.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InspectMessageSummary {
    #[serde(deserialize_with = "string_tag")]
    pub status: DiagnosticStatus,
    #[schemars(extend("maximum" = 32))]
    pub candidates: u32,
    #[serde(deserialize_with = "nullable")]
    #[schemars(schema_with = "Option::<u32>::json_schema")]
    pub selected: Option<u32>,
    pub lookup_truncated: bool,
    /// Whether the observed consumer commit has passed the selected offset.
    /// A commit is not evidence of successful business processing.
    #[serde(deserialize_with = "nullable")]
    #[schemars(schema_with = "Option::<bool>::json_schema")]
    pub passed: Option<bool>,
    #[serde(serialize_with = "write_decimal", deserialize_with = "read_decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub gap: Option<u64>,
    #[schemars(extend("maximum" = 128))]
    pub trace_records: u32,
    pub trace_truncated: bool,
}

// Each receipt includes these fields, even when evidence is unavailable.
fn nullable<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<T>::deserialize(d)
}

// Mirror Core's bounded key lookup and trace collection without importing
// client dependencies into the protocol or the stdio adapter.
pub(super) fn read_inspection<'de, D: Deserializer<'de>>(d: D) -> Result<InspectMessageSummary, D::Error> {
    let summary = InspectMessageSummary::deserialize(d)?;
    if summary.candidates > 32
        || summary.trace_records > 128
        || summary.selected.is_some_and(|n| n == 0 || n > summary.candidates)
    {
        return Err(serde::de::Error::custom("invalid inspection counts or selection"));
    }
    Ok(summary)
}

fn read_zero<'de, D: Deserializer<'de>>(d: D) -> Result<u8, D::Error> {
    match u8::deserialize(d)? {
        0 => Ok(0),
        _ => Err(serde::de::Error::custom("expected a read-only preview")),
    }
}

fn write_zero<S: Serializer>(value: &u8, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        0 => serializer.serialize_u8(0),
        _ => Err(serde::ser::Error::custom("expected a read-only preview")),
    }
}

fn nullable_trend<'de, D: Deserializer<'de>>(d: D) -> Result<Option<LagTrend>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|name| LagTrend::deserialize(name.into_deserializer()))
        .transpose()
}

fn write_decimal<T: Display, S: Serializer>(value: &Option<T>, serializer: S) -> Result<S::Ok, S::Error> {
    match value {
        Some(number) => serializer.collect_str(number),
        None => serializer.serialize_none(),
    }
}

fn read_decimal<'de, T: FromStr + Display, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    Option::<String>::deserialize(d)?
        .map(|text| {
            text.parse::<T>()
                .ok()
                .filter(|n| n.to_string() == text)
                .ok_or_else(|| serde::de::Error::custom("expected an exact decimal integer"))
        })
        .transpose()
}
