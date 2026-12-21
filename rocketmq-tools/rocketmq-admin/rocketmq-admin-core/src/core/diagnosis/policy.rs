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

//! Consumer lag thresholds and per-target selection, independent of a configuration file.

use serde::Deserialize;

/// The thresholds one diagnosis is evaluated against.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Thresholds {
    /// Backlog, in messages, up to which the group is healthy.
    pub lag: i64,
    /// Consume delay from which a backlog counts as delayed.
    pub consume_delay_ms: u64,
    /// In-flight messages from which a POP group holds too many unacknowledged.
    pub pop_inflight: i64,
    /// How recently a retry or dead-letter Topic must have received a message to count as growing.
    pub retry_activity_window_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConsumerLagPolicy {
    pub profile: String,
    pub defaults: Thresholds,
    pub overrides: Vec<DiagnosisOverride>,
}

impl Thresholds {
    pub const DEFAULT: Self = Self {
        lag: 1_000,
        consume_delay_ms: 5 * 60 * 1_000,
        pop_inflight: 1_000,
        retry_activity_window_ms: 10 * 60 * 1_000,
    };
}

impl Default for ConsumerLagPolicy {
    fn default() -> Self {
        Self {
            profile: "production-default".to_owned(),
            defaults: Thresholds::DEFAULT,
            overrides: Vec::new(),
        }
    }
}

/// Replaces diagnosis thresholds for one Topic, one Consumer Group, or one Topic and Consumer Group
/// pair. A threshold the override leaves out keeps the value it would otherwise have.
///
/// Every override that selects a diagnosis applies, the least specific first: a Topic override,
/// then a Consumer Group override, then the override that names both.
#[derive(Debug, Clone, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DiagnosisOverride {
    #[serde(default)]
    pub topic: Option<String>,
    #[serde(default)]
    pub consumer_group: Option<String>,
    #[serde(default)]
    pub consumer_lag_threshold: Option<i64>,
    #[serde(default)]
    pub consume_delay_threshold_ms: Option<u64>,
    #[serde(default)]
    pub pop_inflight_threshold: Option<i64>,
    #[serde(default)]
    pub retry_activity_window_ms: Option<u64>,
}

impl ConsumerLagPolicy {
    /// The thresholds for one Consumer Group, on one Topic or, with `topic` set to `None`, across
    /// every Topic it consumes.
    ///
    /// Every override that selects the target applies, the least specific first: one that names
    /// only the Topic, then one that names only the group, then one that names both. A later
    /// override replaces only the thresholds it sets. An override that names a Topic never
    /// applies to a diagnosis across Topics.
    pub fn thresholds_for(&self, topic: Option<&str>, consumer_group: &str) -> Thresholds {
        let mut matching = self
            .overrides
            .iter()
            .filter(|entry| {
                entry.topic.as_deref().is_none_or(|name| Some(name) == topic)
                    && entry
                        .consumer_group
                        .as_deref()
                        .is_none_or(|name| name == consumer_group)
            })
            .collect::<Vec<_>>();
        matching.sort_by_key(|entry| (entry.consumer_group.is_some(), entry.topic.is_some()));
        matching
            .into_iter()
            .fold(self.defaults, |thresholds, entry| Thresholds {
                lag: entry.consumer_lag_threshold.unwrap_or(thresholds.lag),
                consume_delay_ms: entry.consume_delay_threshold_ms.unwrap_or(thresholds.consume_delay_ms),
                pop_inflight: entry.pop_inflight_threshold.unwrap_or(thresholds.pop_inflight),
                retry_activity_window_ms: entry
                    .retry_activity_window_ms
                    .unwrap_or(thresholds.retry_activity_window_ms),
            })
    }
}
