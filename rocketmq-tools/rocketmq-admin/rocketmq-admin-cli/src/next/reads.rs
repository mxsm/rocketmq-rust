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

//! All query verbs borrow the same read capabilities. No session construction,
//! credential handling or mutation capability crosses this boundary.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use rocketmq_admin_core::core::broker::{BrokerQueryAdmin, HealthBroker};
use rocketmq_admin_core::core::broker_lag::BrokerLagQueryAdmin;
use rocketmq_admin_core::core::client_connection::ClientConnectionQueryAdmin;
use rocketmq_admin_core::core::config_state::ConfigStateQueryAdmin;
use rocketmq_admin_core::core::consumer::{ClusterConsumerInventory, ConsumerQueryAdmin, GroupConfigTables};
use rocketmq_admin_core::core::consumer_observation::ConsumerObservationQueryAdmin;
use rocketmq_admin_core::core::consumer_runtime::ConsumerRuntimeQueryAdmin;
use rocketmq_admin_core::core::infrastructure_observation::InfrastructureObservationQueryAdmin;
use rocketmq_admin_core::core::lite::LiteBrokerQueryAdmin;
use rocketmq_admin_core::core::message::MessageMetadataQueryAdmin;
use rocketmq_admin_core::core::message_index::MessageIndexQueryAdmin;
use rocketmq_admin_core::core::proxy::ProxyQueryAdmin;
use rocketmq_admin_core::core::security::AclUserQueryAdmin;
use rocketmq_admin_core::core::topic::{TopicInventoryAdmin, TopicQueryAdmin};
use rocketmq_admin_core::core::topic_observation::{TopicObservationQueryAdmin, TopicSubscriberQueryAdmin};
use rocketmq_error::CliExitCode;

use super::filter::PlanError;

// The original sixteen query traits plus the separate batched lag capability.
// Keeping a single list prevents the blanket implementation drifting from the trait.
macro_rules! read_capabilities {
    ($($capability:ident),+ $(,)?) => {
        pub(super) trait Reads: $( $capability + )+ Send {}
        impl<T: ?Sized> Reads for T where T: $( $capability + )+ Send {}
    };
}

read_capabilities!(
    AclUserQueryAdmin,
    BrokerQueryAdmin,
    ClientConnectionQueryAdmin,
    ConfigStateQueryAdmin,
    ConsumerObservationQueryAdmin,
    ConsumerQueryAdmin,
    ConsumerRuntimeQueryAdmin,
    InfrastructureObservationQueryAdmin,
    LiteBrokerQueryAdmin,
    MessageIndexQueryAdmin,
    MessageMetadataQueryAdmin,
    ProxyQueryAdmin,
    TopicInventoryAdmin,
    TopicObservationQueryAdmin,
    TopicQueryAdmin,
    TopicSubscriberQueryAdmin,
    BrokerLagQueryAdmin,
);

/// Replay already has both progress samples. Only live queries wait for fresh evidence.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Source {
    Live,
    Recording,
}

/// Named contexts authorize pinned masters only. Direct ad hoc health queries
/// already have their inventory from cluster selection. An ad hoc recording
/// observes the inventory again each round. It reports a missing or changed
/// master but only ever contacts the masters it started with.
pub(super) enum HealthInventory {
    Registered,
    Discovered(Vec<HealthBroker>),
    Observed,
}

/// A single invocation owns one budget. Endpoints never enter a report.
pub(super) struct Scope {
    pub(super) cluster: String,
    pub(super) masters: BTreeMap<String, String>,
    /// Brokers that only `ls brokers` may accept without a registered master.
    /// No read goes to them, and the listing reports them as incomplete.
    pub(super) without_master: BTreeSet<String>,
    pub(super) health: HealthInventory,
    pub(super) remaining: usize,
    pub(super) source: Source,
    pub(super) now_millis: i64,
    pub(super) truncated: bool,
}

impl Scope {
    pub(super) fn ensure(&self, calls: usize) -> Result<(), Error> {
        if calls > self.remaining {
            return Err(Error::Budget);
        }
        Ok(())
    }

    pub(super) fn charge(&mut self, calls: usize) -> Result<(), Error> {
        self.ensure(calls)?;
        self.remaining -= calls;
        Ok(())
    }
}

#[derive(Debug)]
pub(super) enum Error {
    Usage(&'static str),
    LegacyCommand(&'static str),
    /// Allowlisted field comparisons only. Never interpolate an RPC diagnostic.
    UndoConflict(String),
    Unavailable(&'static str),
    Permission(&'static str),
    Missing(&'static str),
    NotRecorded(Vec<&'static str>),
    InventoryChanged,
    /// Two adjacent rounds that contacted different masters, by round time.
    Repinned {
        before: String,
        after: String,
    },
    Budget,
    Plan(PlanError),
    Target(super::target::Failure),
}

impl Error {
    pub(super) fn code(&self) -> i32 {
        match self {
            Self::Missing(_) => CliExitCode::NOT_FOUND,
            Self::Permission(_) => CliExitCode::PERMISSION,
            Self::Unavailable(_) | Self::NotRecorded(_) | Self::InventoryChanged => CliExitCode::SOFTWARE,
            Self::Usage(_)
            | Self::LegacyCommand(_)
            | Self::UndoConflict(_)
            | Self::Repinned { .. }
            | Self::Budget
            | Self::Plan(_)
            | Self::Target(_) => CliExitCode::USAGE,
        }
        .as_i32()
    }
}

impl From<PlanError> for Error {
    fn from(error: PlanError) -> Self {
        Self::Plan(error)
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Usage(reason) | Self::Missing(reason) | Self::Unavailable(reason) | Self::Permission(reason) => {
                f.write_str(reason)
            }
            Self::UndoConflict(diagnostic) => f.write_str(diagnostic),
            Self::LegacyCommand(command) => write!(f, "Blocked. Review 'rocketmq-rs mqadmin-rs help {command}'."),
            Self::InventoryChanged => f.write_str("The Broker inventory does not match the pinned target."),
            Self::Repinned { before, after } => write!(
                f,
                "The recorded masters changed. Pack each part separately, one with --to {before} and one with --from {after}."
            ),
            Self::NotRecorded(methods) => write!(f, "not recorded: {}", methods.join(", ")),
            Self::Budget => {
                f.write_str("The next read would exceed the call budget. Narrow the query or raise --max-calls.")
            }
            Self::Plan(error) => error.fmt(f),
            Self::Target(error) => error.fmt(f),
        }
    }
}

/// Use the complete Broker tables for an exact group. A newly provisioned
/// group may have no retry topic yet. A single-group read can create one.
pub(super) async fn group_tables(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    group: &str,
) -> Result<GroupConfigTables, Error> {
    scope.charge(scope.masters.len())?;
    let tables = reads
        .get_all_subscription_group(&scope.masters)
        .await
        .map_err(|_| Error::Unavailable("Cannot verify local group membership."))?;
    if !tables.data.values().any(|t| t.contains_key(group)) {
        if tables.partial || tables.data.len() != scope.masters.len() {
            return Err(Error::Unavailable("Incomplete consumer group inventory."));
        }
        return Err(Error::Missing("Consumer group not found."));
    }
    Ok(tables.data)
}

/// The small discovery inventory is sufficient for active groups. Resolve
/// a miss against complete tables before declaring a scoped group absent.
pub(super) async fn require_group(reads: &mut dyn Reads, scope: &mut Scope, group: &str) -> Result<(), Error> {
    if !groups(reads, scope).await?.contains(group) {
        group_tables(reads, scope, group).await?;
    }
    Ok(())
}

pub(super) async fn groups(reads: &mut dyn Reads, scope: &mut Scope) -> Result<BTreeSet<String>, Error> {
    Ok(inventory(reads, scope).await?.groups)
}

pub(super) async fn inventory(reads: &mut dyn Reads, scope: &mut Scope) -> Result<ClusterConsumerInventory, Error> {
    scope.charge(1)?;
    reads
        .cluster_consumer_inventory(&scope.cluster)
        .await
        .map_err(|_| Error::Unavailable("Cannot read the cluster's consumer group inventory."))
}
