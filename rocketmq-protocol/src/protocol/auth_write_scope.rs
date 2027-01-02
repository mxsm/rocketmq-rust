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

//! Optional, signed preconditions for authentication metadata mutations.
//! Legacy clients omit the field and retain the cluster broadcast contract.

use serde::{Deserialize, Serialize};

/// Runtime statistic and request extension. A fenced write returns the next scope here.
pub const AUTH_WRITE_SCOPE: &str = "authWriteScope";
/// Local maintenance must never fan out into a replicated group.
pub const LOCAL_ONLY: &str = "local";
/// An explicitly addressed mutation must never be forwarded to a different Broker.
pub const DIRECT_ONLY: &str = "direct";

/// Opaque publication identity issued by the current master. No credentials are included.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuthWriteScope {
    pub cluster: String,
    pub group: String,
    pub master: u64,
    pub epoch: i32,
    pub revision: u64,
}
