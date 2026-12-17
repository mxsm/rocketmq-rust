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

//! Budgets shared by the session host and adapter. All durations except the
//! caller's wait budget are measured against the host's monotonic clock.

use std::time::Duration;

/// Excludes the four-byte big-endian length prefix.
pub const MAX_FRAME_BYTES: usize = 64 * 1024;
pub const MAX_SUMMARY_BYTES: usize = 16 * 1024;
pub const MAX_NAME_BYTES: usize = 128;
pub const MAX_KEY_BYTES: usize = 64;
pub const DEFAULT_WAIT_MS: u16 = 10_000;
pub const MAX_WAIT_MS: u16 = 20_000;

pub const MAX_CONNECTIONS: usize = 1;
pub const MAX_QUERIES: usize = 1;
pub const MAX_PENDING_PROPOSALS: usize = 3;
pub const INBOX_CAPACITY: usize = 8;
/// Per connection. Cancellation and revocation are exempt.
pub const REQUESTS_PER_SECOND: u32 = 5;
pub const REQUEST_BURST: u32 = 8;
/// Keep the key even after the corresponding result expires. Reject new
/// keys at capacity instead of evicting an old key and running it twice.
pub const MAX_REQUEST_KEYS: usize = 256;
pub const MAX_RESULTS: usize = 16;
pub const RESULT_TTL: Duration = Duration::from_secs(600);
pub const PAIRING_TIMEOUT: Duration = Duration::from_secs(120);
pub const AUTH_IDLE_TIMEOUT: Duration = Duration::from_secs(1800);
pub const AUTH_LIFETIME: Duration = Duration::from_secs(4 * 3600);
pub const APPROVAL_TIMEOUT: Duration = Duration::from_secs(300);
pub const PROPOSAL_TIMEOUT: Duration = Duration::from_secs(600);
pub const SNAPSHOT_TIMEOUT: Duration = Duration::from_secs(15);
pub const MONITORING_TIMEOUT: Duration = Duration::from_secs(120);
/// Time allowed for the scans themselves, on top of the pauses between rounds.
pub const MONITORING_SCAN_ALLOWANCE: Duration = Duration::from_secs(60);
pub const USER_INPUT_GRACE: Duration = Duration::from_secs(3);
