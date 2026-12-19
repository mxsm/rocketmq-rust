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

//! Cluster health from the registered instances and the masters' replication
//! views. Registration, runtime activity, version and replication coverage
//! are independent. All clocks and measurements come from the caller.

mod rules;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};

pub use rules::assess;
use serde::{Deserialize, Serialize};

use super::health::Gap;
use super::LISTED_BROKER_LIMIT;
use crate::core::infrastructure_observation::BrokerHaObservation;

/// Stable report version used by existing cluster diagnosis clients.
pub const CLUSTER_HEALTH_RULES_VERSION: &str = "rocketmq-mcp.rules.cluster-health.v1";

/// The source of a finding or a missing measurement.
pub mod evidence_id {
    pub const BROKER_INVENTORY: &str = "broker_inventory";
    pub const BROKER_ACTIVITY: &str = "broker_activity";
    pub const BROKER_VERSION: &str = "broker_version";
    pub const HA_STATUS: &str = "ha_status";
}

/// A registration remains visible even if its runtime could not be read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instance {
    pub broker_name: String,
    pub broker_id: u64,
    pub broker_active: Option<bool>,
    pub version: Option<String>,
}

/// Collector failures grouped by the fields they affect. For example,
/// failure to read a version leaves registration counts usable.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Gaps {
    pub inventory: Option<Gap>,
    pub activity: Option<Gap>,
    pub version: Option<Gap>,
    pub replication: Option<Gap>,
}

/// A partial read may supply both a summary and a gap. Replay callers
/// must preserve gaps together with the serialized summaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Evidence<'a> {
    pub inventory: Option<&'a BrokerInventory>,
    pub replication: Option<&'a ReplicationSummary>,
    pub gaps: Gaps,
}

/// Follow-up identifiers. Each presentation layer selects its own commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Advice {
    NoBrokerRegistered,
    MasterMissing,
    BrokerInstanceInactive,
    NoInSyncReplica,
    ReplicaNotInSync,
    MasterWithoutReplica,
    VersionSkew,
}

const MASTER_ID: u64 = 0;

/// The first [`LISTED_BROKER_LIMIT`] names of a sorted set.
fn listed(names: &BTreeSet<String>) -> Vec<String> {
    names.iter().take(LISTED_BROKER_LIMIT).cloned().collect()
}

/// The Broker instances a cluster has registered, counted.
///
/// A Broker name stands for a master and its replicas. Each list holds at most
/// [`LISTED_BROKER_LIMIT`] names; the count next to it covers every Broker.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BrokerInventory {
    pub cluster: String,
    pub broker_count: usize,
    pub instance_count: usize,
    pub master_count: usize,
    pub replica_count: usize,
    /// Registered instances explicitly reported inactive.
    pub inactive_instance_count: usize,
    pub inactive_master_count: usize,
    pub inactive_brokers: Vec<String>,
    pub brokers_without_master_count: usize,
    pub brokers_without_master: Vec<String>,
    pub masters_without_replica_count: usize,
    pub masters_without_replica: Vec<String>,
    /// The Broker versions in use, most instances first.
    pub versions: Vec<VersionCount>,
    pub generated_at: String,
    /// Only used to build the replication summary from live registrations.
    /// It is intentionally absent from serialized inventory snapshots.
    #[serde(skip)]
    replicas: BTreeMap<String, usize>,
    /// Live rows missing activity. Serialized reports retain the original
    /// schema and their callers carry this information in `Gaps::activity`.
    #[serde(skip)]
    missing_activity: usize,
}

/// How many instances run one Broker version.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct VersionCount {
    pub version: String,
    pub instance_count: usize,
}

impl BrokerInventory {
    /// Count all registrations, keeping unknown activity and versions
    /// separate from confirmed inactivity and observed version counts.
    pub fn from_rows(cluster: &str, rows: &[Instance], generated_at: String) -> Self {
        let mut names = BTreeSet::new();
        let mut with_master = BTreeSet::new();
        let mut inactive = BTreeSet::new();
        let mut replicas = BTreeMap::<String, usize>::new();
        let mut versions = BTreeMap::<&str, usize>::new();
        let mut inactive_master_count = 0;
        let mut inactive_instance_count = 0;
        let mut missing_activity = 0;
        for row in rows {
            names.insert(row.broker_name.clone());
            if let Some(version) = &row.version {
                *versions.entry(version.as_str()).or_default() += 1;
            }
            if row.broker_id == MASTER_ID {
                with_master.insert(row.broker_name.clone());
            } else {
                *replicas.entry(row.broker_name.clone()).or_default() += 1;
            }
            match row.broker_active {
                Some(false) => {
                    inactive.insert(row.broker_name.clone());
                    inactive_instance_count += 1;
                    inactive_master_count += usize::from(row.broker_id == MASTER_ID);
                }
                Some(true) => {}
                None => missing_activity += 1,
            }
        }
        let without_master = names.difference(&with_master).cloned().collect::<BTreeSet<_>>();
        let without_replica = with_master
            .iter()
            .filter(|name| !replicas.contains_key(*name))
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut versions = versions
            .into_iter()
            .map(|(version, instance_count)| VersionCount {
                version: version.to_string(),
                instance_count,
            })
            .collect::<Vec<_>>();
        // The sort is stable, so the version order of the map breaks ties.
        versions.sort_by_key(|version| std::cmp::Reverse(version.instance_count));
        Self {
            cluster: cluster.to_string(),
            broker_count: names.len(),
            instance_count: rows.len(),
            master_count: with_master.len(),
            replica_count: replicas.values().sum(),
            inactive_instance_count,
            inactive_master_count,
            inactive_brokers: listed(&inactive),
            brokers_without_master_count: without_master.len(),
            brokers_without_master: listed(&without_master),
            masters_without_replica_count: without_replica.len(),
            masters_without_replica: listed(&without_replica),
            versions,
            generated_at,
            replicas,
            missing_activity,
        }
    }

    fn replicas_of(&self, broker_name: &str) -> usize {
        self.replicas.get(broker_name).copied().unwrap_or_default()
    }
}

/// How the replicas of a cluster keep up with their masters, counted over every master that
/// reported.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ReplicationSummary {
    pub cluster: String,
    /// Masters that reported their replication.
    pub master_count: usize,
    /// Masters that have replicas, none of them in sync.
    pub masters_without_in_sync_replica_count: usize,
    pub masters_without_in_sync_replica: Vec<String>,
    /// Masters with a replica in sync and another one behind.
    pub masters_with_lagging_replica_count: usize,
    pub masters_with_lagging_replica: Vec<String>,
    /// How far the furthest replica is behind its master, in bytes.
    pub max_replica_lag_bytes: i64,
    pub generated_at: String,
}

impl ReplicationSummary {
    /// Summarizes the replication view of the masters. A master has replicas when one is
    /// connected to it or, with the `inventory` at hand, when one is registered under its name.
    /// Supply the live [`BrokerInventory::from_rows`] result here. The serialized
    /// inventory omits the full replica map, so replay uses the saved replication
    /// summary directly.
    pub fn from_ha(
        cluster: &str,
        rows: &[BrokerHaObservation],
        inventory: Option<&BrokerInventory>,
        generated_at: String,
    ) -> Self {
        let mut without_in_sync = BTreeSet::new();
        let mut with_lagging = BTreeSet::new();
        let mut max_replica_lag_bytes = 0;
        let mut master_count = 0;
        for master in rows.iter().filter(|broker| broker.broker_id == MASTER_ID) {
            master_count += 1;
            let registered = inventory.map_or(0, |inventory| inventory.replicas_of(&master.broker_name));
            let lagging = master
                .connections
                .iter()
                .filter(|connection| !connection.in_sync)
                .map(|connection| connection.diff)
                .max();
            max_replica_lag_bytes = max_replica_lag_bytes.max(lagging.unwrap_or_default());
            if master.in_sync_slave_count == 0 {
                if registered.max(master.connections.len()) > 0 {
                    without_in_sync.insert(master.broker_name.clone());
                }
            } else if lagging.is_some() {
                with_lagging.insert(master.broker_name.clone());
            }
        }
        Self {
            cluster: cluster.to_owned(),
            master_count,
            masters_without_in_sync_replica_count: without_in_sync.len(),
            masters_without_in_sync_replica: listed(&without_in_sync),
            masters_with_lagging_replica_count: with_lagging.len(),
            masters_with_lagging_replica: listed(&with_lagging),
            max_replica_lag_bytes,
            generated_at,
        }
    }
}
