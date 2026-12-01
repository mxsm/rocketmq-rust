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

//! Read-only bounded samples produced by one Store incarnation.

use serde::{Deserialize, Serialize};

/// Both points carry byte positions from the same reset domain. A previous
/// point is absent until the Store has received sufficiently separated reads.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoreProgressWindow {
    #[serde(deserialize_with = "generation")]
    pub source_generation: String,
    pub previous: Option<StoreProgressPoint>,
    pub current: StoreProgressPoint,
}

/// Offsets are exclusive CommitLog byte frontiers. An unpublished frontier
/// and an unavailable observation remain absent.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct StoreProgressPoint {
    #[serde(deserialize_with = "generation")]
    pub source_generation: String,
    pub observed_at_millis: u64,
    pub monotonic_millis: u64,
    pub written_bytes: u64,
    pub flushed_bytes: Option<u64>,
    pub dispatch_eligible_bytes: Option<u64>,
    pub dispatched_bytes: Option<u64>,
    pub tiered: Option<TieredWalPoint>,
}

/// Retry bytes measure records in the Tiered retry ledger. The protected span
/// measures logical bytes between the earliest pinned segment and the write
/// frontier. Neither quantity represents allocated filesystem space.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TieredWalPoint {
    pub retry_records: u64,
    pub retry_source_bytes: u64,
    pub oldest_retry_age_millis: Option<u64>,
    pub retry_max_bytes: u64,
    pub retry_max_age_millis: u64,
    pub protected_wal_span_bytes: Option<u64>,
    pub cursor_source_epoch: Option<u64>,
    pub cursor_next_offset: Option<u64>,
}

fn generation<'de, D: serde::Deserializer<'de>>(de: D) -> Result<String, D::Error> {
    let id = String::deserialize(de)?;
    if id.len() != 36
        || id == "00000000-0000-0000-0000-000000000000"
        || !id.bytes().enumerate().all(|(i, c)| {
            if matches!(i, 8 | 13 | 18 | 23) {
                c == b'-'
            } else {
                c.is_ascii_hexdigit()
            }
        })
    {
        return Err(serde::de::Error::custom("invalid Store generation UUID"));
    }
    Ok(id)
}
