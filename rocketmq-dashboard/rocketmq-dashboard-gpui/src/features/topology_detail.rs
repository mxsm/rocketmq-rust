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

//! The observation of one selected node, prepared for the detail below the map.

use rocketmq_dashboard_common::*;

use super::{id_name, node_name, number, optional_rate};
use crate::{
    i18n::{tr, tr_format},
    route::{AppRoute, BrokerTab, ConsumerTab, RouteKey, TopicTab},
};

/// What the replication evidence says about a Broker. The Broker ID alone does not prove a role.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BrokerRole {
    Master,
    Slave,
    Unknown,
}

impl BrokerRole {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Master => tr("Master"),
            Self::Slave => tr("Slave"),
            Self::Unknown => tr("Unknown"),
        }
    }
}

fn replication<'a>(
    snapshot: &'a TopologySnapshot,
    broker: &'a BrokerIdentity,
) -> impl Iterator<Item = (&'a TopologyLayer, &'a TopologyReplicationGroup)> {
    snapshot
        .layers
        .values()
        .flat_map(|layer| layer.replication.iter().map(move |group| (layer, group)))
        .filter(|(_, group)| group.cluster == broker.cluster && group.broker_name == broker.broker_name)
}

pub(crate) fn broker_role(snapshot: &TopologySnapshot, broker: &BrokerIdentity) -> BrokerRole {
    let same_group = |id: &TopologyNodeId| {
        matches!(id, TopologyNodeId::Broker(other)
            if other.cluster == broker.cluster && other.broker_name == broker.broker_name)
    };
    // A master that sends to its replicas is direct evidence. The sync set and the configured
    // election follow.
    let sender = snapshot
        .layers
        .values()
        .flat_map(|layer| &layer.edges)
        .find(|edge| edge.id.kind == TopologyEdgeKind::Replication && same_group(&edge.id.from))
        .and_then(|edge| match &edge.id.from {
            TopologyNodeId::Broker(master) => Some(master.broker_id),
            _ => None,
        });
    let master = sender.or_else(|| {
        replication(snapshot, broker).find_map(|(_, group)| {
            group
                .sync_state
                .as_ref()
                .map(|sync| sync.master_broker_id)
                .or_else(|| (group.election == TopologyElection::Configured).then_some(0))
        })
    });
    match master {
        Some(id) if id == broker.broker_id => BrokerRole::Master,
        Some(_) => BrokerRole::Slave,
        None => BrokerRole::Unknown,
    }
}

/// Facts from one kind of evidence.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct FactGroup {
    pub title: &'static str,
    /// The time of this evidence. Groups expire independently.
    pub observed: Option<u64>,
    /// The last read of the layer did not confirm this evidence.
    pub stale: bool,
    pub facts: Vec<(&'static str, String)>,
    pub note: Option<&'static str>,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct NodeDetail {
    pub id: TopologyNodeId,
    pub name: String,
    pub subtitle: String,
    pub availability: EndpointAvailability,
    pub stale: bool,
    pub observed_at_ms: u64,
    /// The most important values. Traffic is unknown unless it was observed.
    pub figures: Vec<(&'static str, String)>,
    pub groups: Vec<FactGroup>,
    pub route: Option<AppRoute>,
}

/// Counts the links of a node of one kind in the current view.
fn links(layout: &TopologyLayout, id: &TopologyNodeId, kind: TopologyEdgeKind) -> String {
    layout
        .edges
        .iter()
        .filter(|edge| edge.id.kind == kind && (edge.id.from == *id || edge.id.to == *id))
        .count()
        .to_string()
}

pub(super) fn node_detail(
    snapshot: &TopologySnapshot,
    layout: &TopologyLayout,
    placed: &PlacedTopologyNode,
) -> NodeDetail {
    let node = &placed.node;
    let traffic = &node.traffic;
    let kind = tr(node.id.kind_label());
    let clusters = node.clusters.iter().cloned().collect::<Vec<_>>().join(", ");
    let mut detail = NodeDetail {
        id: node.id.clone(),
        name: node_name(&node.id, &node.label, Some(&snapshot.context)).into_owned(),
        subtitle: if clusters.is_empty() {
            kind.to_owned()
        } else {
            format!("{kind} · {clusters}")
        },
        availability: node.availability,
        stale: placed.stale,
        observed_at_ms: node.observed_at_ms,
        figures: Vec::new(),
        groups: Vec::new(),
        route: None,
    };
    match &node.id {
        TopologyNodeId::Configuration => {
            detail.figures.push((
                "Endpoints",
                links(layout, &node.id, TopologyEdgeKind::ConfiguredEndpoint),
            ));
            detail.route = Some(AppRoute::OpsSettings);
        }
        TopologyNodeId::NameServer(_) => {
            detail
                .figures
                .push(("Clusters", links(layout, &node.id, TopologyEdgeKind::Registration)));
            detail.route = Some(AppRoute::OpsSettings);
        }
        TopologyNodeId::Cluster(_) => {
            // One registration link belongs to the NameServer, the others to the Brokers.
            let brokers = layout
                .edges
                .iter()
                .filter(|edge| edge.id.kind == TopologyEdgeKind::Registration && edge.id.from == node.id)
                .count();
            detail.figures.push(("Broker nodes", brokers.to_string()));
            detail.subtitle = kind.to_owned();
            detail.route = Some(AppRoute::Brokers);
        }
        TopologyNodeId::Broker(identity) => {
            detail.name = format!("{} / ID {}", identity.broker_name, identity.broker_id);
            detail.subtitle = format!(
                "{} · {} · {} {}",
                identity.cluster,
                identity.address,
                tr("Version"),
                node.broker_version.as_deref().unwrap_or_else(|| tr("Unknown"))
            );
            detail.figures = vec![
                ("Role", broker_role(snapshot, identity).label().to_owned()),
                ("Produce TPS", optional_rate(traffic.produce_tps)),
                ("Consume TPS", optional_rate(traffic.consume_tps)),
            ];
            detail.groups = replication_groups(snapshot, identity);
            detail.route = RouteKey::parse(&identity.address)
                .ok()
                .map(|broker| AppRoute::BrokerDetail {
                    broker,
                    tab: BrokerTab::Overview,
                });
        }
        TopologyNodeId::Topic(name) => {
            detail
                .figures
                .push(("Broker nodes", links(layout, &node.id, TopologyEdgeKind::TopicRoute)));
            detail.route = RouteKey::parse(name).ok().map(|topic| AppRoute::TopicDetail {
                topic,
                tab: TopicTab::Overview,
            });
        }
        TopologyNodeId::Producer(_) => {
            detail.figures = vec![
                ("Connections", number(traffic.connections)),
                ("Broker nodes", links(layout, &node.id, TopologyEdgeKind::Produce)),
            ];
            detail.route = Some(AppRoute::Producers);
        }
        TopologyNodeId::Consumer(name) => {
            detail.figures = vec![
                ("Connections", number(traffic.connections)),
                ("Consume TPS", optional_rate(traffic.consume_tps)),
                ("Message backlog", number(traffic.backlog_messages)),
                ("Broker nodes", links(layout, &node.id, TopologyEdgeKind::Consume)),
            ];
            detail.route = RouteKey::parse(name).ok().map(|group| AppRoute::ConsumerDetail {
                group,
                tab: ConsumerTab::Clients,
            });
        }
        TopologyNodeId::Controller(address) => detail.groups = controller_groups(snapshot, address),
    }
    detail
}

/// Every kind of evidence has its own time, so a new answer of one does not renew the others.
fn outdated(layer: &TopologyLayer, observed: Option<u64>) -> bool {
    observed.is_some_and(|time| layer.state == TopologySourceState::Failed || time < layer.attempted_at_ms)
}

fn replication_groups(snapshot: &TopologySnapshot, broker: &BrokerIdentity) -> Vec<FactGroup> {
    let mut groups = Vec::new();
    for (layer, group) in replication(snapshot, broker) {
        let old = |observed| outdated(layer, observed);
        groups.push(FactGroup {
            title: "Configuration",
            observed: group.config_observed_at_ms,
            stale: old(group.config_observed_at_ms),
            facts: vec![("Election", tr(group.election.label()).to_owned())],
            note: None,
        });
        let replica = group.replicas.iter().find(|replica| replica.identity == *broker);
        let mut facts = Vec::new();
        if group.ha_observed_at_ms.is_some() {
            facts.push(("Master commit log offset", number(group.master_commit_log_max_offset)));
            facts.push(("In-sync slaves", number(group.in_sync_slave_count)));
            if let Some(replica) = replica {
                facts.push(("Lag in bytes", number(replica.lag_bytes)));
                facts.push(("In sync", flag(replica.in_sync)));
                facts.push(("Transfer in bytes/s", number(replica.bytes_per_second)));
            }
        }
        groups.push(FactGroup {
            title: "HA connection",
            observed: group.ha_observed_at_ms,
            stale: old(group.ha_observed_at_ms),
            note: facts
                .is_empty()
                .then_some("No HA connection was observed. This alone does not mean a fault."),
            facts,
        });
        let ids = |ids: &[u64]| {
            if ids.is_empty() {
                tr("None").to_owned()
            } else {
                ids.iter().map(u64::to_string).collect::<Vec<_>>().join(", ")
            }
        };
        groups.push(match &group.sync_state {
            Some(sync) => FactGroup {
                title: "Controller sync set",
                observed: group.sync_observed_at_ms,
                stale: old(group.sync_observed_at_ms),
                facts: vec![
                    ("Master ID", sync.master_broker_id.to_string()),
                    ("Master epoch", sync.master_epoch.to_string()),
                    ("Sync set epoch", sync.sync_state_set_epoch.to_string()),
                    ("In-sync IDs", ids(&sync.in_sync_broker_ids)),
                    ("Out-of-sync IDs", ids(&sync.out_of_sync_broker_ids)),
                ],
                note: None,
            },
            None => FactGroup {
                title: "Controller sync set",
                observed: None,
                stale: false,
                facts: Vec::new(),
                note: Some("No Controller sync set was observed for this Broker group."),
            },
        });
    }
    if groups.is_empty() {
        groups.push(FactGroup {
            title: "Replication",
            observed: None,
            stale: false,
            facts: Vec::new(),
            note: Some("There is no current replication observation for this Broker group."),
        });
    }
    groups
}

fn controller_groups(snapshot: &TopologySnapshot, address: &str) -> Vec<FactGroup> {
    let text = |value: &Option<String>| value.clone().unwrap_or_else(|| tr("Unknown").to_owned());
    snapshot
        .layers
        .values()
        .flat_map(|layer| layer.controllers.iter().map(move |controller| (layer, controller)))
        .filter(|(_, controller)| controller.address == address)
        .map(|(layer, controller)| FactGroup {
            title: "Controller metadata",
            observed: controller.observed_at_ms,
            stale: outdated(layer, controller.observed_at_ms),
            facts: vec![
                ("Controller group", text(&controller.group)),
                ("Leader", flag(controller.is_leader)),
                ("Leader ID", text(&controller.leader_id)),
                ("Peers", number(controller.peer_count)),
                ("Last log index", number(controller.last_log_index)),
                ("Committed log index", number(controller.committed_log_index)),
                ("Applied log index", number(controller.applied_log_index)),
            ],
            note: None,
        })
        .collect()
}

fn flag(value: Option<bool>) -> String {
    match value {
        Some(true) => tr("Yes"),
        Some(false) => tr("No"),
        None => tr("Unknown"),
    }
    .to_owned()
}

/// Why a node is no longer selected. It stays on the page until the next selection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LostSelection {
    pub id: TopologyNodeId,
    pub reason: LostReason,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum LostReason {
    /// The node is still observed, but not in the shown Cluster.
    Filtered(String),
    /// The node is observed, but the view has reached its display limit.
    Omitted,
    /// A complete read of the same source no longer returned the node.
    Removed,
    /// The last observation is too old. This says nothing about the node.
    Expired,
}

impl LostSelection {
    pub(crate) fn message(&self) -> String {
        let node = format!("{} {}", tr(self.id.kind_label()), id_name(&self.id));
        match &self.reason {
            LostReason::Filtered(cluster) => tr_format!(
                "%{node} is not in the Cluster %{cluster}, so it is no longer selected. Its observation is not affected.",
                node = node,
                cluster = cluster
            ),
            LostReason::Omitted => tr_format!(
                "%{node} is over the display limit of this view, so it is no longer selected.",
                node = node
            ),
            LostReason::Removed => tr_format!(
                "%{node} is missing from a complete read, so it is no longer selected.",
                node = node
            ),
            LostReason::Expired => tr_format!(
                "The observation of %{node} expired without a new one, so it is no longer selected. This does not mean that it was deleted.",
                node = node
            ),
        }
    }
}
