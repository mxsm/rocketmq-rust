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

//! Per-Broker lag observations for an already resolved inventory.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;
use serde::{Deserialize, Serialize};

use super::broker::{canonical_remoting_endpoint, logical_broker_name};
use super::consumer_observation::{MAX_CONSUMER_OBSERVATION_TARGETS, MAX_CONSUMER_PROGRESS_ROWS};
use super::query::AdminQueryResult;
use super::{AdminError, AdminFuture, AdminResult};

/// At least one Broker needed per-group reads that did not fit in the remaining budget.
pub const BROKER_LAG_BUDGET_WARNING: &str = "broker_lag_call_budget_exhausted";

/// A pinned inventory. Endpoints are inputs only and never appear in result rows.
/// Supplying the expected groups makes missing observations identifiable even
/// when a Broker fails without sending a single row.
pub struct QueryBrokerLagRequest {
    brokers: BTreeMap<String, String>,
    groups: BTreeSet<String>,
    timeout: Duration,
}

impl QueryBrokerLagRequest {
    /// Bind each logical Broker to a distinct master. The timeout covers its
    /// entire observation, including any per-group fallback.
    ///
    /// # Errors
    /// Rejects empty or oversized inventories, invalid names, invalid or
    /// shared endpoints and a zero or unrepresentable timeout.
    pub fn try_new(
        mut brokers: BTreeMap<String, String>,
        groups: BTreeSet<String>,
        timeout: Duration,
    ) -> AdminResult<Self> {
        if !(1..=MAX_CONSUMER_OBSERVATION_TARGETS).contains(&brokers.len()) {
            return Err(AdminError::invalid_argument("brokers", "invalid Broker count"));
        }
        if !(1..=MAX_CONSUMER_PROGRESS_ROWS).contains(&groups.len())
            || groups
                .iter()
                .any(|group| validate_subscription_group_name(group).is_err())
        {
            return Err(AdminError::invalid_argument(
                "groups",
                "invalid consumer group inventory",
            ));
        }
        if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
            return Err(AdminError::invalid_argument("timeout", "invalid Broker timeout"));
        }
        let invalid = || AdminError::invalid_argument("brokers", "invalid or duplicate Broker target");
        let mut seen = BTreeSet::new();
        for (name, endpoint) in &mut brokers {
            *endpoint = canonical_remoting_endpoint(endpoint).ok_or_else(invalid)?;
            if logical_broker_name(name)? != *name || !seen.insert(endpoint.as_str()) {
                return Err(invalid());
            }
        }
        Ok(Self {
            brokers,
            groups,
            timeout,
        })
    }

    pub fn brokers(&self) -> &BTreeMap<String, String> {
        &self.brokers
    }

    pub fn groups(&self) -> &BTreeSet<String> {
        &self.groups
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }
}

/// Only an observed queue can contribute a known numeric value, including zero.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GroupLag {
    /// Sum of the observed queues' Broker offsets minus their committed offsets.
    Known(u64),
    /// The Broker replied successfully without any offset rows for this group.
    NoOffsets,
    /// A failure or budget restriction prevented a trustworthy observation.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupLagRow {
    pub broker_name: String,
    pub consumer_group: String,
    pub lag: GroupLag,
}

/// Separate from the single-group observation trait so existing implementations
/// need no new methods.
pub trait BrokerLagQueryAdmin: Send {
    /// Return one row per requested Broker and group in name order. Deduct
    /// each attempted RPC from `remaining_calls`, even on failure or cancellation.
    /// Reserve the initial fan-out before admitting any per-group fallback.
    ///
    /// # Errors
    /// Rejects a closed session, insufficient initial budget or total failure.
    /// Partial results identify failed Brokers in `source_failures`.
    fn query_broker_lag<'a>(
        &'a mut self,
        request: &'a QueryBrokerLagRequest,
        remaining_calls: &'a mut usize,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<GroupLagRow>>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inventory_is_bounded_and_pins_distinct_normalized_targets() {
        let group = || BTreeSet::from(["orders".to_owned()]);
        let broker = || BTreeMap::from([("east".to_owned(), "East.Example:10911".to_owned())]);
        let timeout = Duration::from_secs(1);
        let request = QueryBrokerLagRequest::try_new(broker(), group(), timeout).unwrap();
        assert_eq!(request.brokers()["east"], "east.example:10911");
        assert!(QueryBrokerLagRequest::try_new(broker(), group(), Duration::ZERO).is_err());
        assert!(QueryBrokerLagRequest::try_new(broker(), BTreeSet::new(), timeout).is_err());
        assert!(QueryBrokerLagRequest::try_new(broker(), ["group/invalid".to_owned()].into(), timeout).is_err());
        assert!(QueryBrokerLagRequest::try_new(BTreeMap::new(), group(), timeout).is_err());
        for name in ["127.0.0.1", "east%1", " east"] {
            let invalid = [(name.to_owned(), "east.example:10911".to_owned())].into();
            assert!(QueryBrokerLagRequest::try_new(invalid, group(), timeout).is_err());
        }
        let mut duplicate = broker();
        duplicate.insert("other".into(), "east.example:10911".into());
        assert!(QueryBrokerLagRequest::try_new(duplicate, group(), timeout).is_err());
        let too_many = (0..=MAX_CONSUMER_OBSERVATION_TARGETS)
            .map(|i| (format!("b{i}"), format!("b{i}:10911")))
            .collect();
        assert!(QueryBrokerLagRequest::try_new(too_many, group(), timeout).is_err());
    }
}
