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

//! Column metadata and shared physical reads for one query.
//! Read order is inventory, bulk observations, per-object work, then client reports.

use std::fmt::Write;

use clap::ValueEnum;

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Kind {
    Groups,
    Clients,
    Topics,
    Queues,
    Brokers,
    Ops,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Unit {
    Cluster,
    Broker,
    BrokerObject,
    Client,
}

impl Unit {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Cluster => "1",
            Self::Broker => "B",
            Self::BrokerObject => "B*O",
            Self::Client => "C",
        }
    }
}

/// Distinct samples have distinct identities even when they use the same method.
/// The declaration order also orders prerequisites before dependent reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Read {
    GroupInventory,
    TopicInventory,
    Topology,
    GroupConfig,
    GroupLag,
    TopicConfig,
    QueueProgress,
    BrokerRuntime,
    ClientConnections,
    GroupConnections,
    QueueConnections,
    TopicSubscribers,
    TopicStats,
    BrokerHa,
    TopicRate,
    QueueGrowth,
    ClientRuntime,
}

impl Read {
    pub(super) fn method(self) -> &'static str {
        match self {
            Self::GroupInventory => "cluster_consumer_inventory",
            Self::TopicInventory => "get_topic_inventory",
            Self::Topology => "cluster_observation_at",
            Self::GroupLag => "query_broker_lag (317)",
            Self::GroupConfig => "get_all_subscription_group",
            Self::TopicConfig => "get_all_topic_config",
            Self::QueueProgress => "consumer_progress_at",
            Self::BrokerRuntime => "fetch_broker_runtime_stats",
            Self::GroupConnections | Self::QueueConnections | Self::ClientConnections => "consumer_connection_at",
            Self::TopicSubscribers => "topic_consumer_groups_at",
            Self::TopicStats => "topic_stats_at",
            Self::BrokerHa => "broker_ha_runtime_at",
            Self::TopicRate => "topic_stats_at (second sample)",
            Self::QueueGrowth => "consumer_progress_at (second sample)",
            Self::ClientRuntime => "consumer_running_info_at",
        }
    }

    pub(super) fn unit(self) -> Unit {
        match self {
            Self::GroupInventory | Self::TopicInventory | Self::Topology => Unit::Cluster,
            Self::GroupLag
            | Self::GroupConfig
            | Self::TopicConfig
            | Self::QueueProgress
            | Self::QueueConnections
            | Self::ClientConnections
            | Self::BrokerRuntime
            | Self::BrokerHa
            | Self::QueueGrowth => Unit::Broker,
            Self::GroupConnections | Self::TopicSubscribers | Self::TopicStats | Self::TopicRate => Unit::BrokerObject,
            Self::ClientRuntime => Unit::Client,
        }
    }

    pub(super) fn after_filter(self) -> bool {
        self >= Self::GroupConnections
    }
}

pub(super) struct Column {
    pub(super) name: &'static str,
    pub(super) datatype: &'static str,
    pub(super) reads: &'static [Read],
}

pub(super) fn calls(reads: &[Read]) -> String {
    if reads.is_empty() {
        return "0".to_owned();
    }
    reads.iter().map(|r| r.unit().label()).collect::<Vec<_>>().join(" + ")
}

const fn column(name: &'static str, datatype: &'static str, reads: &'static [Read]) -> Column {
    Column { name, datatype, reads }
}

static GROUPS: &[Column] = &[
    column("lag", "integer", &[Read::GroupLag]),
    column("topics", "integer", &[Read::GroupConfig]),
    column("consume_enabled", "boolean", &[Read::GroupConfig]),
    column("clients", "integer", &[Read::GroupConnections]),
    column("owner", "string", &[Read::GroupConnections, Read::ClientRuntime]),
];

static CLIENTS: &[Column] = &[
    column("client_id", "string", &[Read::ClientConnections]),
    column("group", "string", &[Read::ClientConnections]),
    column("online", "boolean", &[Read::ClientConnections]),
];

static TOPICS: &[Column] = &[
    column("queues", "integer", &[Read::TopicConfig]),
    column("perm", "integer", &[Read::TopicConfig]),
    column("type", "string", &[Read::TopicConfig]),
    column("groups", "integer", &[Read::TopicSubscribers]),
    column("idle_days", "integer", &[Read::TopicStats]),
    column("rate", "number", &[Read::TopicStats, Read::TopicRate]),
];

static QUEUES: &[Column] = &[
    column("lag", "integer", &[Read::QueueProgress]),
    column("offset", "integer", &[Read::QueueProgress]),
    column("idle", "integer", &[Read::QueueProgress]),
    column("growth", "integer", &[Read::QueueProgress, Read::QueueGrowth]),
    column("owner", "string", &[Read::QueueConnections, Read::ClientRuntime]),
];

static OPS: &[Column] = &[
    column("context", "string", &[]),
    column("cluster", "string", &[]),
    column("object", "string", &[]),
    column("started", "string", &[]),
    column("change", "string", &[]),
    column("brokers", "integer", &[]),
    column("result", "string", &[]),
    column("note", "string", &[]),
];

static BROKERS: &[Column] = &[
    column("disk", "number", &[Read::BrokerRuntime]),
    column("version", "string", &[Read::BrokerRuntime]),
    column("role", "string", &[Read::BrokerRuntime]),
    column("in_sync", "boolean", &[Read::BrokerHa]),
];

pub(super) const UNITS: &str = "B = Brokers, O = objects, C = distinct group/client pairs";

impl Kind {
    pub(super) fn columns(self) -> &'static [Column] {
        match self {
            Self::Groups => GROUPS,
            Self::Clients => CLIENTS,
            Self::Topics => TOPICS,
            Self::Queues => QUEUES,
            Self::Brokers => BROKERS,
            Self::Ops => OPS,
        }
    }

    pub(super) fn inventory_for(self, filtered: bool) -> &'static [Read] {
        match self {
            // A plain group listing includes configured groups that have never
            // connected and therefore have no retry topic yet.
            Self::Groups if !filtered => &[Read::GroupConfig],
            Self::Groups => &[Read::GroupInventory],
            Self::Clients => &[Read::GroupInventory, Read::ClientConnections],
            Self::Topics => &[Read::TopicInventory],
            Self::Queues => &[Read::GroupInventory, Read::QueueProgress],
            Self::Brokers => &[Read::Topology],
            Self::Ops => &[],
        }
    }

    pub(super) fn table(self) -> String {
        let mut text = format!("{:<18} {:<10} {:<10} READ METHOD\n", "COLUMN", "TYPE", "CALLS");
        for column in self.columns() {
            let calls = calls(column.reads);
            let sources = column.reads.iter().map(|r| r.method()).collect::<Vec<_>>().join(", ");
            let _ = writeln!(
                text,
                "{:<18} {:<10} {calls:<10} {sources}",
                column.name, column.datatype
            );
        }
        let _ = writeln!(text, "{UNITS}. Shared reads count once.");
        let plain = self.inventory_for(false);
        let filtered = self.inventory_for(true);
        let _ = write!(text, "Inventory: {}", calls(plain));
        if plain != filtered {
            let _ = write!(text, " (plain), {} (with --where)", calls(filtered));
        } else if self == Self::Queues {
            text.push_str(" (includes queue progress for one group)");
        } else if self == Self::Clients {
            text.push_str(" (includes connections for one group)");
        }
        text.push('\n');
        text
    }
}
