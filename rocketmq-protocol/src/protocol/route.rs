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

pub mod route_data_view;
pub mod topic_route_data;
mod topic_route_json;

/// Optional extension on an exact, unfiltered NameServer topic route read.
pub const NAMESERVER_ROUTE_ORIGIN_V1: &str = "nameserverRouteOriginV1";

/// Source-side route generation and broker refresh range sampled by one NameServer.
/// The UUID identifies this process lifetime. Generations are comparable only within it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub struct NameserverRouteOrigin {
    pub incarnation: String,
    pub generation: u64,
    pub published_at_ms: u64,
    pub sampled_at_ms: u64,
    pub oldest_broker_refresh_ms: u64,
    pub newest_broker_refresh_ms: u64,
    pub broker_endpoints: u16,
}

impl NameserverRouteOrigin {
    /// Decode bounded extension data from a peer supporting the optional observation.
    pub fn from_field(value: &str) -> Option<Self> {
        if value.len() > 384 {
            return None;
        }
        let origin: Self = serde_json::from_str(value).ok()?;
        (origin.incarnation.len() == 32
            && origin.incarnation.bytes().all(|byte| byte.is_ascii_hexdigit())
            && origin.generation > 0
            && origin.published_at_ms > 0
            && origin.published_at_ms <= origin.sampled_at_ms
            && origin.oldest_broker_refresh_ms > 0
            && origin.oldest_broker_refresh_ms <= origin.newest_broker_refresh_ms
            && origin.newest_broker_refresh_ms <= origin.sampled_at_ms
            && (1..=256).contains(&origin.broker_endpoints))
        .then_some(origin)
    }
}
