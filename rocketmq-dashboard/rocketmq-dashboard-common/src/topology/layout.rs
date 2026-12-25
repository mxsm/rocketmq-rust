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

use super::*;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TopologyBox {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
}
#[derive(Clone, Debug, PartialEq)]
pub struct PlacedTopologyNode {
    pub node: TopologyNode,
    pub bounds: TopologyBox,
    pub stale: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopologyBandKind {
    Topics,
    Producers,
    Consumers,
}
/// The caption above the cards of one kind.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct TopologyBand {
    pub kind: TopologyBandKind,
    /// Cards in this view. Cards over the display limit are not counted.
    pub count: usize,
    pub bounds: TopologyBox,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TopologyLayout {
    pub nodes: Vec<PlacedTopologyNode>,
    pub edges: Vec<TopologyEdge>,
    /// The corners of the line of each edge, in the order of `edges`.
    pub paths: Vec<Vec<[f32; 2]>>,
    pub bands: Vec<TopologyBand>,
    pub width: f32,
    pub height: f32,
    pub omitted_nodes: usize,
    pub omitted_edges: usize,
}

/// Deterministic layers and structural edge clipping, computed before a renderer paints.
///
/// `width` is the visible width. At the scale 1 the map fits into it.
pub fn layout_topology(snapshot: &TopologySnapshot, cluster: Option<&str>, width: f32, scale: f32) -> TopologyLayout {
    let mut nodes = snapshot
        .nodes()
        .into_iter()
        .filter(|node| {
            cluster.is_none_or(|cluster| {
                matches!(
                    node.id,
                    TopologyNodeId::Configuration | TopologyNodeId::NameServer(_) | TopologyNodeId::Controller(_)
                ) || node.clusters.contains(cluster)
            })
        })
        .collect::<Vec<_>>();
    nodes.sort_by(|a, b| match (&a.id, &b.id) {
        (TopologyNodeId::Producer(_), TopologyNodeId::Producer(_))
        | (TopologyNodeId::Consumer(_), TopologyNodeId::Consumer(_)) => {
            b.traffic.connections.cmp(&a.traffic.connections).then(a.id.cmp(&b.id))
        }
        _ => a.id.cmp(&b.id),
    });
    let mut producer_count = 0;
    let mut consumer_count = 0;
    let before = nodes.len();
    nodes.retain(|node| match node.id {
        TopologyNodeId::Producer(_) => {
            producer_count += 1;
            producer_count <= TOPOLOGY_GROUP_DISPLAY_LIMIT
        }
        TopologyNodeId::Consumer(_) => {
            consumer_count += 1;
            consumer_count <= TOPOLOGY_GROUP_DISPLAY_LIMIT
        }
        _ => true,
    });
    let omitted_nodes = before.saturating_sub(nodes.len()) + nodes.len().saturating_sub(TOPOLOGY_NODE_LIMIT);
    nodes.truncate(TOPOLOGY_NODE_LIMIT);
    let visible = nodes.iter().map(|node| node.id.clone()).collect::<BTreeSet<_>>();
    let mut edges = BTreeMap::new();
    for layer in snapshot.layers.values() {
        for edge in &layer.edges {
            if visible.contains(&edge.id.from) && visible.contains(&edge.id.to) {
                edges.insert(edge.id.clone(), edge.clone());
            }
        }
    }
    let omitted_edges = edges.len().saturating_sub(TOPOLOGY_EDGE_LIMIT);
    let edges = edges.into_values().take(TOPOLOGY_EDGE_LIMIT).collect::<Vec<_>>();
    let arrangement = arrangement::arrange(&nodes, &edges, width, scale);
    TopologyLayout {
        nodes: nodes
            .into_iter()
            .zip(arrangement.boxes)
            .map(|(node, bounds)| PlacedTopologyNode {
                stale: snapshot.is_stale(&node),
                node,
                bounds,
            })
            .collect(),
        edges,
        paths: arrangement.paths,
        bands: arrangement.bands,
        width: arrangement.width,
        height: arrangement.height,
        omitted_nodes,
        omitted_edges,
    }
}
