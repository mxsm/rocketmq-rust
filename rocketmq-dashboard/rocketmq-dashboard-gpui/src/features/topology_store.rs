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

use std::{borrow::Cow, collections::BTreeMap, rc::Rc};

use rocketmq_dashboard_common::{topology::sphere::SphereViewport, *};

use crate::{
    components::{figures, status_badge::BadgeTone, topology_map::MapLink},
    i18n::{Language, tr, tr_format},
};

#[path = "topology_detail.rs"]
mod detail;
#[path = "topology_sphere_store.rs"]
mod sphere;

pub(crate) use detail::{BrokerRole, FactGroup, LostReason, LostSelection, NodeDetail};

/// Rows of the traffic table.
const TRAFFIC_LIMIT: usize = 50;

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

/// The name of a node without its observation. Brokers with one name differ by ID and address.
pub(crate) fn id_name(id: &TopologyNodeId) -> String {
    match id {
        TopologyNodeId::Configuration => String::new(),
        TopologyNodeId::Broker(broker) => {
            format!("{} / ID {} ({})", broker.broker_name, broker.broker_id, broker.address)
        }
        TopologyNodeId::NameServer(name)
        | TopologyNodeId::Cluster(name)
        | TopologyNodeId::Topic(name)
        | TopologyNodeId::Producer(name)
        | TopologyNodeId::Consumer(name)
        | TopologyNodeId::Controller(name) => name.clone(),
    }
}

/// One independently read layer.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct SourceRow {
    pub source: TopologySource,
    pub state: String,
    pub tone: BadgeTone,
    /// Counts of the environment. The Cluster filter does not change them.
    pub records: String,
    pub nodes: String,
    pub edges: String,
    pub observed: String,
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct TrafficRow {
    pub kind: &'static str,
    pub name: String,
    pub scope: String,
    pub produce: String,
    pub consume: String,
    pub backlog: String,
    pub stale: bool,
}

#[derive(Default)]
pub(crate) struct TopologyStore {
    pub cache: TopologyCache,
    pub layout: TopologyLayout,
    pub links: Rc<[MapLink]>,
    pub roles: BTreeMap<TopologyNodeId, BrokerRole>,
    pub sphere: sphere::TopologySphereStore,
    pub selection: Option<TopologySelection>,
    pub lost: Option<LostSelection>,
    pub cluster: Option<String>,
    pub clusters: Vec<String>,
    pub diff: TopologyDiff,
    pub changes: Vec<String>,
    pub sources: Vec<SourceRow>,
    pub detail: Option<NodeDetail>,
    pub traffic: Vec<TrafficRow>,
    pub traffic_total: usize,
    /// Steps of 25 percent from the size that fits the view.
    zoom_steps: i8,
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
        // A picker can confirm its value more than once. That must not remove the notice.
        if self.cluster == cluster {
            return;
        }
        self.cluster = cluster;
        self.lost = None;
        self.rebuild();
    }
    pub fn zoom(&mut self, increase: bool) {
        self.zoom_steps = (self.zoom_steps + if increase { 1 } else { -1 }).clamp(-1, 2);
        self.rebuild();
    }
    pub fn can_zoom(&self, increase: bool) -> bool {
        self.zoom_steps != if increase { 2 } else { -1 }
    }
    pub fn scale(&self) -> f32 {
        1. + f32::from(self.zoom_steps) * 0.25
    }
    /// The map fits the width of the canvas that also shows the sphere.
    pub fn set_viewport(&mut self, viewport: SphereViewport) -> bool {
        let width = self.sphere.viewport.width;
        let changed = self.sphere.set_viewport(viewport);
        if self.sphere.viewport.width != width {
            self.rebuild();
        }
        changed
    }
    pub fn select(&mut self, id: TopologyNodeId) {
        if let Some(snapshot) = self.cache.snapshot() {
            self.selection = Some(TopologySelection {
                context: snapshot.context.clone(),
                node: id,
            });
            self.lost = None;
        }
        self.rebuild();
    }
    pub fn selected(&self, id: &TopologyNodeId) -> bool {
        self.selection.as_ref().is_some_and(|selection| selection.node == *id)
    }
    pub fn rebuild(&mut self) {
        let Some(snapshot) = self.cache.snapshot() else {
            return;
        };
        self.layout = layout_topology(
            snapshot,
            self.cluster.as_deref(),
            self.sphere.viewport.width,
            self.scale(),
        );
        self.roles = self
            .layout
            .nodes
            .iter()
            .filter_map(|placed| match &placed.node.id {
                TopologyNodeId::Broker(broker) => Some((placed.node.id.clone(), detail::broker_role(snapshot, broker))),
                _ => None,
            })
            .collect();
        let context = snapshot.context.clone();
        self.drop_lost_selection();
        self.links = MapLink::prepare(&self.layout, self.selection.as_ref().map(|selection| &selection.node));
        self.refresh_panels();
        self.sphere.rebuild(
            &self.layout,
            self.selection.as_ref().map(|selection| &selection.node),
            context,
        );
    }

    /// A selection must stay visible. The page tells why it was dropped.
    fn drop_lost_selection(&mut self) {
        let (Some(snapshot), Some(selection)) = (self.cache.snapshot(), &self.selection) else {
            return;
        };
        let current = selection.context == snapshot.context;
        if current && self.layout.nodes.iter().any(|placed| placed.node.id == selection.node) {
            return;
        }
        if current {
            let observed = snapshot
                .layers
                .values()
                .flat_map(|layer| &layer.nodes)
                .find(|node| node.id == selection.node);
            let reason = match (observed, &self.cluster) {
                (Some(node), Some(cluster)) if !node.clusters.contains(cluster) => {
                    LostReason::Filtered(cluster.clone())
                }
                (Some(_), _) => LostReason::Omitted,
                (None, _) if self.diff.removed.contains(&selection.node) => LostReason::Removed,
                (None, _) => LostReason::Expired,
            };
            self.lost = Some(LostSelection {
                id: selection.node.clone(),
                reason,
            });
        }
        self.selection = None;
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
        self.sources = snapshot.layers.values().map(source_row).collect();
        // Totals and traffic belong to the environment, whatever the map shows.
        let observed = snapshot
            .nodes()
            .into_iter()
            .filter(|node| {
                node.traffic.produce_tps.is_some()
                    || node.traffic.consume_tps.is_some()
                    || node.traffic.backlog_messages.is_some()
            })
            .collect::<Vec<_>>();
        self.traffic_total = observed.len();
        self.traffic = observed
            .into_iter()
            .take(TRAFFIC_LIMIT)
            .map(|node| TrafficRow {
                kind: node.id.kind_label(),
                name: node_name(&node.id, &node.label, Some(&snapshot.context)).into_owned(),
                scope: node.clusters.iter().cloned().collect::<Vec<_>>().join(", "),
                produce: optional_rate(node.traffic.produce_tps),
                consume: optional_rate(node.traffic.consume_tps),
                backlog: number(node.traffic.backlog_messages),
                stale: snapshot.is_stale(&node),
            })
            .collect();
        self.detail = self.selection.as_ref().and_then(|selection| {
            self.layout
                .nodes
                .iter()
                .find(|placed| placed.node.id == selection.node)
                .map(|placed| detail::node_detail(snapshot, &self.layout, placed))
        });
    }
}

fn source_row(layer: &TopologyLayer) -> SourceRow {
    let (state, tone) = match layer.state {
        TopologySourceState::Complete => (tr("Complete"), BadgeTone::Success),
        TopologySourceState::Partial => (Language::current().partial_observation(), BadgeTone::Warning),
        TopologySourceState::Failed => (tr("Failed"), BadgeTone::Danger),
    };
    let mut parts = vec![state.to_owned()];
    parts.extend(layer.code.map(|code| code.label().to_owned()));
    if layer.truncated {
        parts.push(tr("limited").to_owned());
    }
    let age = if layer.expired {
        tr(" / expired")
    } else if layer.is_stale() {
        tr(" / cached")
    } else {
        ""
    };
    SourceRow {
        source: layer.source,
        state: parts.join(" · "),
        tone,
        records: format!(
            "{}{}",
            if layer.total_complete { "" } else { "≥" },
            figures::grouped(layer.total as i64)
        ),
        nodes: figures::grouped(layer.nodes.len() as i64),
        edges: figures::grouped(layer.total_edges as i64),
        observed: format!("{}{age}", time(layer.observed_at_ms)),
    }
}

pub(crate) fn time(value: Option<u64>) -> String {
    value
        .and_then(|value| i64::try_from(value).ok())
        .and_then(chrono::DateTime::<chrono::Utc>::from_timestamp_millis)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S UTC").to_string())
        .unwrap_or_else(|| tr("Unknown").into())
}
fn number<T>(value: Option<T>) -> String
where
    i128: TryFrom<T>,
{
    value
        .and_then(|value| i128::try_from(value).ok())
        .map(figures::grouped)
        .unwrap_or_else(|| tr("Unknown").into())
}
fn optional_rate(value: Option<f64>) -> String {
    value.map(figures::rate).unwrap_or_else(|| tr("Unknown").into())
}
