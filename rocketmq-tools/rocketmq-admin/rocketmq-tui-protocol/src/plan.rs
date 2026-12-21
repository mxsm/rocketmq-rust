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

use crate::request::object;
use crate::types::{LagGroup, LagTopic};
use crate::ErrorCode;

// OffsetPlanProof::valid_target also excludes protected consumer groups and
// system topics. Only built-in exclusions are known outside the window.
// Core checks its live system topic registry before performing the preview.
const RESERVED_GROUPS: &[&str] = &[
    "DEFAULT_CONSUMER",
    "TOOLS_CONSUMER",
    "SCHEDULE_CONSUMER",
    "FILTERSRV_CONSUMER",
    "__MONITOR_CONSUMER",
    "SELF_TEST_C_GROUP",
    "CID_ONS-HTTP-PROXY",
    "CID_ONSAPI_PERMISSION",
    "CID_ONSAPI_OWNER",
    "CID_ONSAPI_PULL",
    "CID_DefaultHeartBeatSyncerTopic",
];
const RESERVED_TOPICS: &[&str] = &[
    "TBW102",
    "SCHEDULE_TOPIC_XXXX",
    "BenchmarkTest",
    "RMQ_SYS_TRANS_HALF_TOPIC",
    "RMQ_SYS_TRACE_TOPIC",
    "RMQ_SYS_TRANS_OP_HALF_TOPIC",
    "TRANS_CHECK_MAX_TIME_TOPIC",
    "SELF_TEST_TOPIC",
    "OFFSET_MOVED_EVENT",
    "CHECKPOINT_TOPIC",
    "RMQ_SYS_ROCKSDB_TRANS_HALF_TOPIC",
    "RMQ_SYS_ROCKSDB_TRANS_OP_HALF_TOPIC",
];
const NAME: &str = "^[a-zA-Z0-9_%-]{1,127}$";
const TIME: &str = concat!(
    r"^[0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])[Tt]",
    r"([01][0-9]|2[0-3]):[0-5][0-9]:[0-5][0-9](\.[0-9]{1,3})?",
    r"([Zz]|[+-]([01][0-9]|2[0-3]):[0-5][0-9])$"
);

/// Preview the effect of a rewind. Only the user may transfer a preview
/// to a reset form in the selected window.
#[derive(Clone, Eq, PartialEq, Serialize, JsonSchema)]
pub struct PlanOffsetParams(PlanFields);

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
#[schemars(inline)]
struct PlanFields {
    #[schemars(with = "String", extend("pattern" = NAME, "not" = {
        "anyOf": [{"enum": RESERVED_GROUPS}, {"pattern": "^(%SYS%|CID_RMQ_SYS_)"}]
    }))]
    group: LagGroup,
    #[schemars(with = "String", extend("pattern" = NAME, "not" = {
        "anyOf": [{"enum": RESERVED_TOPICS}, {"pattern": "^(%RETRY%|%DLQ%|rmq_sys_)"}]
    }))]
    topic: LagTopic,
    /// RFC 3339 with a known offset and at most three fractional digits.
    #[schemars(extend("pattern" = TIME, "maxLength" = 29, "not" = {"pattern": "-00:00$"}))]
    rewind_to: String,
}

impl fmt::Debug for PlanOffsetParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PlanOffsetParams(..)")
    }
}

impl<'de> Deserialize<'de> for PlanOffsetParams {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::checked(object(d)?).map_err(serde::de::Error::custom)
    }
}

impl PlanOffsetParams {
    /// # Errors
    /// Rejects invalid or reserved targets and malformed zoned timestamps.
    /// Core resolves the calendar date and verifies the resulting UTC instant.
    pub fn try_new(group: &str, topic: &str, rewind_to: &str) -> Result<Self, ErrorCode> {
        Self::checked(PlanFields {
            group: group.to_owned().try_into()?,
            topic: topic.to_owned().try_into()?,
            rewind_to: rewind_to.to_owned(),
        })
    }

    fn checked(fields: PlanFields) -> Result<Self, ErrorCode> {
        let group = fields.group.as_str();
        let topic = fields.topic.as_str();
        if group.contains('.')
            || group.starts_with("%SYS%")
            || group.starts_with("CID_RMQ_SYS_")
            || RESERVED_GROUPS.contains(&group)
            || topic.contains('.')
            || topic.starts_with("rmq_sys_")
            || RESERVED_TOPICS.contains(&topic)
            || !valid_time(&fields.rewind_to)
        {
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

    pub fn rewind_to(&self) -> &str {
        &self.0.rewind_to
    }

    pub fn schema() -> Schema {
        schema_for!(Self)
    }
}

// Bound the wire syntax without pulling a date library into the stdio adapter.
fn valid_time(text: &str) -> bool {
    if !text.is_ascii() || !(20..=29).contains(&text.len()) || text.ends_with("-00:00") {
        return false;
    }
    let (whole, suffix) = text.split_at(19);
    let zone = if let Some(rest) = suffix.strip_prefix('.') {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=3).contains(&digits) {
            return false;
        }
        &rest[digits..]
    } else {
        suffix
    };
    let stamp = whole.as_bytes();
    stamp[..4].iter().all(u8::is_ascii_digit)
        && stamp[4] == b'-'
        && field(&stamp[5..7], 1, 12)
        && stamp[7] == b'-'
        && field(&stamp[8..10], 1, 31)
        && matches!(stamp[10], b'T' | b't')
        && clock(&stamp[11..16])
        && stamp[16] == b':'
        && field(&stamp[17..], 0, 59)
        && (matches!(zone, "Z" | "z") || (zone.starts_with(['+', '-']) && clock(&zone.as_bytes()[1..])))
}

fn clock(hm: &[u8]) -> bool {
    hm.len() == 5 && hm[2] == b':' && field(&hm[..2], 0, 23) && field(&hm[3..], 0, 59)
}

fn field(pair: &[u8], min: u8, max: u8) -> bool {
    let [tens @ b'0'..=b'9', ones @ b'0'..=b'9'] = pair else {
        return false;
    };
    (min..=max).contains(&((tens - b'0') * 10 + (ones - b'0')))
}
