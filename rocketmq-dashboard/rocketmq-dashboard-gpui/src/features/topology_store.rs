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

use crate::i18n::{tr, tr_format};
use crate::route::{AppRoute, BrokerTab, ConsumerTab, RouteKey, TopicTab};
use rocketmq_dashboard_common::*;
use std::borrow::Cow;

#[path = "topology_sphere_store.rs"]
mod sphere;

pub(crate) fn node_name<'a>(id: &TopologyNodeId, label: &'a str, context: Option<&TopologyContext>) -> Cow<'a, str> {
    match (id, context) {
        (TopologyNodeId::Configuration, Some(context)) => Cow::Owned(tr_format!(
            "%{scope} · revision %{revision}",
            scope = format!("{:?}", context.scope),
            revision = context.revision
        )),
        (TopologyNodeId::NameServer(address), _) if label.strip_prefix(address.as_str()) == Some(" · selected") => {
            Cow::Owned(tr_format!("%{address} · selected", address = address))
        }
        _ => Cow::Borrowed(label),
    }
}

#[derive(Default)]
pub(crate) struct TopologyStore {
    pub cache: TopologyCache,
    pub layout: TopologyLayout,
    pub sphere: sphere::TopologySphereStore,
    pub selection: Option<TopologySelection>,
    pub cluster: Option<String>,
    pub clusters: Vec<String>,
    pub diff: TopologyDiff,
    pub changes: Vec<String>,
    pub sources: Vec<String>,
    pub detail: Vec<String>,
    pub traffic: Vec<String>,
    pub route: Option<AppRoute>,
    scale_index: usize,
}
impl TopologyStore {
    pub fn apply(&mut self, snapshot: TopologySnapshot) {
        self.diff = self.cache.apply(
            snapshot.context,
            snapshot.layers.into_values().collect(),
            snapshot.generated_at_ms,
        );
        self.clusters = self
            .cache
            .snapshot()
            .map(TopologySnapshot::clusters)
            .unwrap_or_default();
        if self
            .cluster
            .as_ref()
            .is_some_and(|cluster| !self.clusters.contains(cluster))
        {
            self.cluster = None;
        }
        self.rebuild();
    }
    pub fn clear(&mut self) {
        *self = Self::default();
    }
    pub fn expire(&mut self, now: u64) {
        self.diff = self.cache.expire(now);
        self.rebuild();
    }
    pub fn set_cluster(&mut self, cluster: Option<String>) {
        self.cluster = cluster;
        self.rebuild();
    }
    pub fn zoom(&mut self, increase: bool) {
        self.scale_index = if increase {
            (self.scale_index + 1).min(2)
        } else {
            self.scale_index.saturating_sub(1)
        };
        self.rebuild();
    }
    pub fn select(&mut self, id: TopologyNodeId) {
        if let Some(snapshot) = self.cache.snapshot() {
            self.selection = Some(TopologySelection {
                context: snapshot.context.clone(),
                node: id,
            });
        }
        self.rebuild();
    }
    pub fn rebuild(&mut self) {
        let Some(snapshot) = self.cache.snapshot() else {
            return;
        };
        self.layout = layout_topology(snapshot, self.cluster.as_deref(), [0.75, 1., 1.25][self.scale_index]);
        let context = snapshot.context.clone();
        self.refresh_panels();
        self.sphere.rebuild(
            &self.layout,
            self.selection.as_ref().map(|selection| &selection.node),
            context,
        );
    }

    pub(super) fn refresh_labels(&mut self) {
        self.refresh_panels();
        self.sphere.refresh_labels();
    }

    fn refresh_panels(&mut self) {
        let Some(snapshot) = self.cache.snapshot() else { return };
        self.changes = vec![
            tr_format!(
                "%{added} nodes added · %{changed} node observations changed · %{removed} confirmed node removals · %{missing} expired/unconfirmed missing",
                added = self.diff.added.len(),
                changed = self.diff.changed.len(),
                removed = self.diff.removed.len(),
                missing = self.diff.unconfirmed_missing
            ),
            tr_format!(
                "Display omitted %{nodes} nodes and %{edges} edges. Producer and Consumer sides are limited to 50 each.",
                nodes = self.layout.omitted_nodes,
                edges = self.layout.omitted_edges
            ),
        ];
        self.sources = snapshot
            .layers
            .values()
            .map(|layer| {
                let state = match layer.state {
                    TopologySourceState::Complete => tr("Complete"),
                    TopologySourceState::Partial => crate::i18n::tr_context("observation.partial", "Partial"),
                    TopologySourceState::Failed => tr("Failed"),
                };
                let stale = if layer.expired {
                    tr(" / expired")
                } else if layer.is_stale() {
                    tr(" / cached")
                } else {
                    ""
                };
                tr_format!(
                    "%{source} · %{state}%{code}%{bounded} · %{prefix}%{total} records, %{drawn} drawn · %{edges} edges · observed %{time}%{stale}",
                    source = tr(layer.source.label()),
                    state = state,
                    code = layer.code.map_or_else(String::new, |code| format!(" / {}", code.label())),
                    bounded = if layer.truncated { tr(" / bounded") } else { "" },
                    prefix = if layer.total_complete { "" } else { "≥" },
                    total = layer.total,
                    drawn = layer.nodes.len(),
                    edges = layer.total_edges,
                    time = time(layer.observed_at_ms),
                    stale = stale,
                )
            })
            .collect();
        self.traffic = self
            .layout
            .nodes
            .iter()
            .filter(|node| {
                node.node.traffic.produce_tps.is_some()
                    || node.node.traffic.consume_tps.is_some()
                    || node.node.traffic.backlog_messages.is_some()
            })
            .take(50)
            .map(|placed| {
                tr_format!(
                    "%{node} · produce %{produce} · consume %{consume} · backlog %{messages} messages%{stale}",
                    node = node_name(&placed.node.id, &placed.node.label, Some(&snapshot.context)),
                    produce = rate(placed.node.traffic.produce_tps),
                    consume = rate(placed.node.traffic.consume_tps),
                    messages = number(placed.node.traffic.backlog_messages),
                    stale = if placed.stale { tr(" · cached") } else { "" }
                )
            })
            .collect();
        if self.traffic.is_empty() {
            self.traffic
                .push(tr("No traffic metrics were observed in this view.").into());
        }
        let selected = self
            .selection
            .as_ref()
            .filter(|selection| selection.context == snapshot.context)
            .and_then(|selection| self.layout.nodes.iter().find(|node| node.node.id == selection.node));
        self.detail.clear();
        self.route = None;
        let Some(selected) = selected else {
            self.selection = None;
            return;
        };
        let node = &selected.node;
        self.detail.push(format!(
            "{} · {}{}",
            tr(node.id.kind_label()),
            node_name(&node.id, &node.label, Some(&snapshot.context)),
            if selected.stale { tr(" · cached") } else { "" }
        ));
        self.detail.push(tr_format!(
            "Observed %{time} · availability %{availability}",
            time = time(Some(node.observed_at_ms)),
            availability = match node.availability {
                EndpointAvailability::Unknown => tr("Unknown"),
                EndpointAvailability::Available => tr("Available"),
                EndpointAvailability::Unavailable => tr("Unavailable"),
            }
        ));
        self.detail.push(tr_format!(
            "Connections %{connections} · produce %{produce} · consume %{consume} · backlog %{messages} messages",
            connections = number(node.traffic.connections),
            produce = rate(node.traffic.produce_tps),
            consume = rate(node.traffic.consume_tps),
            messages = number(node.traffic.backlog_messages)
        ));
        self.route = match &node.id {
            TopologyNodeId::Configuration | TopologyNodeId::NameServer(_) => Some(AppRoute::OpsSettings),
            TopologyNodeId::Cluster(_) => Some(AppRoute::Brokers),
            TopologyNodeId::Broker(identity) => {
                self.detail.push(tr_format!(
                    "Cluster %{cluster} · Broker %{broker} · id %{id} · %{address} · version %{version}",
                    cluster = identity.cluster,
                    broker = identity.broker_name,
                    id = identity.broker_id,
                    address = identity.address,
                    version = node.broker_version.as_deref().unwrap_or_else(|| tr("Unknown"))
                ));
                let mut observed_replication = false;
                for group in snapshot
                    .layers
                    .values()
                    .flat_map(|layer| layer.replication.iter())
                    .filter(|group| group.cluster == identity.cluster && group.broker_name == identity.broker_name)
                {
                    observed_replication = true;
                    self.detail.push(tr_format!(
                        "Election %{election} · config %{config} · HA %{ha} · Controller sync %{sync}",
                        election = tr(group.election.label()),
                        config = time(group.config_observed_at_ms),
                        ha = time(group.ha_observed_at_ms),
                        sync = time(group.sync_observed_at_ms)
                    ));
                    self.detail.push(tr_format!(
                        "Master commit-log bytes %{bytes} · in-sync slave count %{replicas}",
                        bytes = number(group.master_commit_log_max_offset),
                        replicas = number(group.in_sync_slave_count)
                    ));
                    if let Some(replica) = group.replicas.iter().find(|replica| replica.identity == *identity) {
                        self.detail.push(tr_format!(
                            "HA lag %{lag} bytes · HA in-sync %{sync} · transfer %{rate} bytes/s",
                            lag = number(replica.lag_bytes),
                            sync = number(replica.in_sync),
                            rate = number(replica.bytes_per_second)
                        ));
                    }
                    if let Some(sync) = &group.sync_state {
                        self.detail.push(tr_format!(
                            "Controller master id %{master} · master epoch %{master_epoch} · sync epoch %{sync_epoch} · in-sync %{in_sync} · out-of-sync %{out_of_sync}",
                            master = sync.master_broker_id,
                            master_epoch = sync.master_epoch,
                            sync_epoch = sync.sync_state_set_epoch,
                            in_sync = format!("{:?}", sync.in_sync_broker_ids),
                            out_of_sync = format!("{:?}", sync.out_of_sync_broker_ids),
                        ));
                    }
                }
                if !observed_replication {
                    self.detail.push(
                        tr("Election Unknown · No current replication observation for this Broker group.").into(),
                    );
                }
                RouteKey::parse(&identity.address)
                    .ok()
                    .map(|broker| AppRoute::BrokerDetail {
                        broker,
                        tab: BrokerTab::Overview,
                    })
            }
            TopologyNodeId::Topic(name) => RouteKey::parse(name).ok().map(|topic| AppRoute::TopicDetail {
                topic,
                tab: TopicTab::Overview,
            }),
            TopologyNodeId::Consumer(name) => RouteKey::parse(name).ok().map(|group| AppRoute::ConsumerDetail {
                group,
                tab: ConsumerTab::Clients,
            }),
            TopologyNodeId::Producer(_) => Some(AppRoute::Producers),
            TopologyNodeId::Controller(address) => {
                for controller in snapshot
                    .layers
                    .values()
                    .flat_map(|layer| layer.controllers.iter())
                    .filter(|controller| controller.address == *address)
                {
                    self.detail.push(tr_format!(
                        "Metadata %{state} · group %{group} · leader %{leader} · leader id %{id} · peers %{peers}",
                        state = time(controller.observed_at_ms),
                        group = controller.group.as_deref().unwrap_or_else(|| tr("Unknown")),
                        leader = number(controller.is_leader),
                        id = controller.leader_id.as_deref().unwrap_or_else(|| tr("Unknown")),
                        peers = number(controller.peer_count)
                    ));
                    self.detail.push(tr_format!(
                        "Raft last %{last} · committed %{committed} · applied %{applied}",
                        last = number(controller.last_log_index),
                        committed = number(controller.committed_log_index),
                        applied = number(controller.applied_log_index)
                    ));
                }
                None
            }
        };
    }
}
pub(crate) fn time(value: Option<u64>) -> String {
    value
        .and_then(|value| i64::try_from(value).ok())
        .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| tr("Unknown").into())
}
fn number(value: Option<impl std::fmt::Display>) -> String {
    value
        .map(|value| value.to_string())
        .unwrap_or_else(|| tr("Unknown").into())
}
fn rate(value: Option<f64>) -> String {
    value
        .map(|value| format!("{value:.2} msg/s"))
        .unwrap_or_else(|| tr("Unknown").into())
}
