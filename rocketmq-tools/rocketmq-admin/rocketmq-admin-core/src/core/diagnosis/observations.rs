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

//! Evidence collected from complete source results.
//!
//! Summaries display at most [`LISTED_BROKER_LIMIT`] names per list. Rules still see every Broker.

use std::collections::BTreeSet;

use serde::Serialize;

use crate::core::consumer_observation::{
    ConsumerConnectionState, ConsumerConsumeType, ConsumerGroupConfigState, ConsumerMessageModel,
    QueryConsumerGroupDetailsResult,
};
use crate::core::topic_observation::{QueryTopicConfigResult, TopicConfigDifferenceField};

/// How many Broker names one list of an evidence summary holds.
pub const LISTED_BROKER_LIMIT: usize = 10;

/// The read bit of a RocketMQ Topic permission.
const PERM_READ: u32 = 0b100;

/// The write bit of a RocketMQ Topic permission.
const PERM_WRITE: u32 = 0b010;

/// Whether a Topic permission lets consumers read.
pub fn permits_read(perm: u32) -> bool {
    perm & PERM_READ != 0
}

/// Whether a Topic permission lets producers write.
pub fn permits_write(perm: u32) -> bool {
    perm & PERM_WRITE != 0
}

/// The first [`LISTED_BROKER_LIMIT`] names of a sorted set.
fn listed(names: &BTreeSet<String>) -> Vec<String> {
    names.iter().take(LISTED_BROKER_LIMIT).cloned().collect()
}

/// Connections and subscription configuration of one Consumer Group, over every Broker that holds
/// its configuration.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ConsumerGroupState {
    pub cluster: String,
    pub consumer_group: String,
    /// Brokers that hold the subscription configuration of the group.
    pub configured_broker_count: usize,
    pub online_consumer_count: u64,
    /// Brokers that at least one consumer of the group is connected to.
    pub online_broker_count: usize,
    /// Brokers that report no consumer of the group.
    pub offline_broker_count: usize,
    pub offline_brokers: Vec<String>,
    /// Brokers whose configuration disables consumption for the group.
    pub consume_disabled_broker_count: usize,
    pub consume_disabled_brokers: Vec<String>,
    /// Whether every configured Broker reported its connections. Only then does an online count of
    /// zero establish that no consumer is online.
    pub connections_complete: bool,
    pub consume_types: Vec<ConsumerConsumeType>,
    pub message_models: Vec<ConsumerMessageModel>,
    pub generated_at: String,
    // Missing fields cannot serve as a negative observation. Keep these
    // details internal to the rules, outside the report payload.
    #[serde(skip)]
    pub(super) enablement_known: bool,
    #[serde(skip)]
    pub(super) consume_types_known: bool,
    #[serde(skip)]
    offline: BTreeSet<String>,
    #[serde(skip)]
    consume_disabled: BTreeSet<String>,
}

impl ConsumerGroupState {
    /// Summarizes the details of a group. `sources_complete` is `false` when a Broker did not
    /// answer, in which case its row is missing and the connection view is incomplete.
    pub fn from_observation(
        cluster: String,
        generated_at: String,
        details: QueryConsumerGroupDetailsResult,
        sources_complete: bool,
    ) -> Self {
        let mut offline = BTreeSet::new();
        let mut consume_disabled = BTreeSet::new();
        let mut configured_broker_count = 0;
        let mut online_broker_count = 0;
        let mut connections_complete = sources_complete;
        let mut enablement_known = true;
        let mut consume_types_known = true;
        for row in &details.brokers {
            if row.config_state != ConsumerGroupConfigState::Present {
                continue;
            }
            configured_broker_count += 1;
            enablement_known &= row.consume_enable.is_some();
            if row.connection_state == Some(ConsumerConnectionState::Online) {
                consume_types_known &= !matches!(row.consume_type, None | Some(ConsumerConsumeType::Unknown));
            }
            if row.consume_enable == Some(false) {
                consume_disabled.insert(row.broker_name.clone());
            }
            match row.connection_state {
                Some(ConsumerConnectionState::Online) => online_broker_count += 1,
                Some(ConsumerConnectionState::Offline) => {
                    offline.insert(row.broker_name.clone());
                }
                None => connections_complete = false,
            }
        }
        let consume_types = [
            ConsumerConsumeType::Push,
            ConsumerConsumeType::Pull,
            ConsumerConsumeType::Pop,
            ConsumerConsumeType::Unknown,
        ]
        .into_iter()
        .filter(|kind| {
            details
                .brokers
                .iter()
                .any(|row| row.consume_type.as_ref() == Some(kind))
        })
        .collect();
        let message_models = [
            ConsumerMessageModel::Clustering,
            ConsumerMessageModel::Broadcasting,
            ConsumerMessageModel::Unknown,
        ]
        .into_iter()
        .filter(|model| {
            details
                .brokers
                .iter()
                .any(|row| row.message_model.as_ref() == Some(model))
        })
        .collect();
        Self {
            cluster,
            consumer_group: details.consumer_group,
            configured_broker_count,
            online_consumer_count: details.total_connection_count,
            online_broker_count,
            offline_broker_count: offline.len(),
            offline_brokers: listed(&offline),
            consume_disabled_broker_count: consume_disabled.len(),
            consume_disabled_brokers: listed(&consume_disabled),
            connections_complete,
            consume_types,
            message_models,
            generated_at,
            enablement_known,
            consume_types_known,
            offline,
            consume_disabled,
        }
    }

    /// Whether the evidence establishes that no consumer of the group is connected anywhere.
    pub fn no_consumer_online(&self) -> bool {
        self.connections_complete && self.configured_broker_count > 0 && self.online_broker_count == 0
    }

    /// Whether `broker_name` reported that no consumer of the group is connected to it.
    pub fn is_offline_on(&self, broker_name: &str) -> bool {
        self.offline.contains(broker_name)
    }

    /// Whether every Broker that holds the configuration disables consumption.
    pub fn consumption_disabled_everywhere(&self) -> bool {
        self.configured_broker_count > 0 && self.consume_disabled.len() == self.configured_broker_count
    }

    /// Every Broker that disabled consumption, including names omitted from the summary.
    pub fn disabled_brokers(&self) -> &BTreeSet<String> {
        &self.consume_disabled
    }

    pub fn uses_pop(&self) -> bool {
        self.consume_types.contains(&ConsumerConsumeType::Pop)
    }
}

/// The parts of a Topic configuration that decide whether it can be consumed, over every Broker
/// that holds the Topic.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct TopicConfigSummary {
    pub cluster: String,
    pub topic: String,
    pub broker_count: usize,
    /// Brokers whose configuration of the Topic denies reads.
    pub read_denied_broker_count: usize,
    pub read_denied_brokers: Vec<String>,
    /// Configuration fields that differ between Brokers.
    pub inconsistent_fields: Vec<TopicConfigDifferenceField>,
    pub generated_at: String,
    #[serde(skip)]
    read_denied: BTreeSet<String>,
    #[serde(skip)]
    readable: BTreeSet<String>,
}

impl TopicConfigSummary {
    /// Summarize permissions and configuration differences over all observed Brokers.
    pub fn from_observation(cluster: String, generated_at: String, config: QueryTopicConfigResult) -> Self {
        let mut readable = BTreeSet::new();
        let mut read_denied = BTreeSet::new();
        for row in &config.brokers {
            if permits_read(row.perm) {
                readable.insert(row.broker_name.clone());
            } else {
                read_denied.insert(row.broker_name.clone());
            }
        }
        Self {
            cluster,
            topic: config.topic,
            broker_count: config.brokers.len(),
            read_denied_broker_count: read_denied.len(),
            read_denied_brokers: listed(&read_denied),
            inconsistent_fields: config.inconsistent_fields,
            generated_at,
            read_denied,
            readable,
        }
    }

    /// Whether the Topic configuration on `broker_name` denies reads.
    pub fn denies_read_on(&self, broker_name: &str) -> bool {
        self.read_denied.contains(broker_name)
    }

    /// Whether the Topic configuration on `broker_name` allows reads.
    pub fn allows_read_on(&self, broker_name: &str) -> bool {
        self.readable.contains(broker_name)
    }

    /// Every Broker whose configuration of the Topic denies reads.
    pub fn read_denied(&self) -> &BTreeSet<String> {
        &self.read_denied
    }
}

/// What a Topic holds and when it last grew.
///
/// The diagnoses read it for the retry and the dead-letter Topic of a Consumer Group, which
/// exist only once a message was written to them, and for a Topic that is diagnosed itself.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct TopicActivity {
    pub cluster: String,
    pub topic: String,
    /// `false` when the Topic does not exist: nothing was ever written to it.
    pub exists: bool,
    pub queue_count: usize,
    pub message_count: u64,
    /// Store time of the newest message, which is when the Topic last grew.
    pub last_message_at: Option<String>,
    /// How long before this observation that message was stored.
    pub last_message_age_ms: Option<u64>,
    pub generated_at: String,
}

impl TopicActivity {
    /// Whether the Topic holds messages and received one within `window_ms`.
    pub fn grew_within(&self, window_ms: u64) -> bool {
        self.message_count > 0 && self.last_message_age_ms.is_some_and(|age| age <= window_ms)
    }
}

/// Milliseconds from `earlier` to `now`. A Broker clock ahead of this server yields zero.
pub fn elapsed_millis(earlier: i64, now: i64) -> u64 {
    u64::try_from(now.saturating_sub(earlier)).unwrap_or_default()
}

/// A duration in the largest unit that keeps it readable: `850 ms`, `45 s`, `12 min`, `3.5 h`, `2.1 d`.
pub fn duration_text(millis: u64) -> String {
    const SECOND: u64 = 1_000;
    const MINUTE: u64 = 60 * SECOND;
    const HOUR: u64 = 60 * MINUTE;
    const DAY: u64 = 24 * HOUR;
    if millis < SECOND {
        format!("{millis} ms")
    } else if millis < 2 * MINUTE {
        format!("{} s", millis / SECOND)
    } else if millis < 2 * HOUR {
        format!("{} min", millis / MINUTE)
    } else if millis < 2 * DAY {
        format!("{:.1} h", millis as f64 / HOUR as f64)
    } else {
        format!("{:.1} d", millis as f64 / DAY as f64)
    }
}

/// A message rate in the unit that keeps it readable: per second, per minute or per hour.
pub fn rate_text(messages_per_second: f64) -> String {
    if messages_per_second >= 1.0 {
        format!("{messages_per_second:.1} messages per second")
    } else if messages_per_second * 60.0 >= 1.0 {
        format!("{:.1} messages per minute", messages_per_second * 60.0)
    } else {
        format!("{:.1} messages per hour", messages_per_second * 3_600.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn elapsed_time_is_never_negative() {
        assert_eq!(elapsed_millis(1_000, 4_000), 3_000);
        assert_eq!(elapsed_millis(4_000, 1_000), 0);
        assert_eq!(elapsed_millis(i64::MIN, i64::MAX), u64::MAX / 2);
    }

    #[test]
    fn durations_are_written_in_a_readable_unit() {
        let text = [850, 45_000, 12 * 60_000, 210 * 60_000, 50 * 3_600_000 + 24 * 60_000].map(duration_text);
        assert_eq!(text, ["850 ms", "45 s", "12 min", "3.5 h", "2.1 d"]);
        assert_eq!(
            [100_100.0, 1.3, 0.5, 0.000_278].map(rate_text),
            [
                "100100.0 messages per second",
                "1.3 messages per second",
                "30.0 messages per minute",
                "1.0 messages per hour"
            ]
        );
    }
}
