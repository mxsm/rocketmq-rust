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

//! Card positions and connecting lines of the 2D map.
//!
//! Layers run from the top to the bottom: access nodes, Clusters, Brokers, Topics, Groups. Lines
//! stay in the space between the cards. A line that must pass a layer goes behind its cards.

use super::*;

const MARGIN: f32 = 20.;
/// Space between two columns. The vertical lines run in it.
const GAP: f32 = 28.;
const LAYER_GAP: f32 = 44.;
/// The space above a layer with a caption.
const CAPTION_GAP: f32 = 58.;
const CAPTION_HEIGHT: f32 = 20.;
/// Space between a master and its replica. It has room for an arrow.
const REPLICA_GAP: f32 = 34.;
const CARD_WIDTH: f32 = 200.;
const CARD_HEIGHT: f32 = 56.;
const RESOURCE_MIN_WIDTH: f32 = 164.;
const RESOURCE_HEIGHT: f32 = 34.;
const RESOURCE_ROW_GAP: f32 = 10.;
const MIN_WIDTH: f32 = 520.;

/// Distances of the vertical lines from the cards. Different kinds must not cover each other.
const REPLICATION_LANE: f32 = 5.;
const REGISTRATION_LANE: f32 = 12.;
const CONTROLLER_LANE: f32 = 19.;
const TRAFFIC_LANE: f32 = 9.;

pub(super) struct Arrangement {
    /// One rectangle for each node in the same order.
    pub boxes: Vec<TopologyBox>,
    /// One line for each edge in the same order.
    pub paths: Vec<Vec<[f32; 2]>>,
    pub bands: Vec<TopologyBand>,
    pub width: f32,
    pub height: f32,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Layer {
    Access,
    Cluster,
    Broker,
    Resource(TopologyBandKind),
}

fn layer(id: &TopologyNodeId) -> Layer {
    match id {
        TopologyNodeId::Configuration | TopologyNodeId::NameServer(_) | TopologyNodeId::Controller(_) => Layer::Access,
        TopologyNodeId::Cluster(_) => Layer::Cluster,
        TopologyNodeId::Broker(_) => Layer::Broker,
        TopologyNodeId::Topic(_) => Layer::Resource(TopologyBandKind::Topics),
        TopologyNodeId::Producer(_) => Layer::Resource(TopologyBandKind::Producers),
        TopologyNodeId::Consumer(_) => Layer::Resource(TopologyBandKind::Consumers),
    }
}

/// How many columns fit into the width.
fn columns(width: f32, card: f32) -> usize {
    (((width + GAP) / (card + GAP)).floor() as usize).max(1)
}

struct Builder<'a> {
    nodes: &'a [TopologyNode],
    edges: &'a [TopologyEdge],
    boxes: Vec<TopologyBox>,
    bands: Vec<TopologyBand>,
    width: f32,
    /// First free vertical position.
    bottom: f32,
    broker_top: f32,
    /// Vertical position of the shared line above the Topics and above the Groups.
    topic_bus: Option<f32>,
    group_bus: f32,
    topic_lanes: Vec<f32>,
}

/// `width` is the visible width before the scale is applied. A small one is extended.
pub(super) fn arrange(nodes: &[TopologyNode], edges: &[TopologyEdge], width: f32, scale: f32) -> Arrangement {
    let width = if width.is_finite() {
        width.max(MIN_WIDTH)
    } else {
        MIN_WIDTH
    };
    let mut builder = Builder {
        nodes,
        edges,
        boxes: vec![
            TopologyBox {
                x: 0.,
                y: 0.,
                width: CARD_WIDTH,
                height: CARD_HEIGHT,
            };
            nodes.len()
        ],
        bands: Vec::new(),
        width,
        bottom: MARGIN + REGISTRATION_LANE,
        broker_top: 0.,
        topic_bus: None,
        group_bus: 0.,
        topic_lanes: Vec::new(),
    };
    builder.place_access();
    builder.place_brokers();
    builder.place_topics();
    builder.place_groups();
    let positions = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| (&node.id, index))
        .collect::<BTreeMap<_, _>>();
    let paths = edges
        .iter()
        .map(
            |edge| match (positions.get(&edge.id.from), positions.get(&edge.id.to)) {
                (Some(&from), Some(&to)) => builder.route(edge.id.kind, from, to),
                _ => Vec::new(),
            },
        )
        .map(|points| points.into_iter().map(|[x, y]| [x * scale, y * scale]).collect())
        .collect();
    let scaled = |rect: TopologyBox| TopologyBox {
        x: rect.x * scale,
        y: rect.y * scale,
        width: rect.width * scale,
        height: rect.height * scale,
    };
    Arrangement {
        boxes: builder.boxes.into_iter().map(scaled).collect(),
        paths,
        bands: builder
            .bands
            .into_iter()
            .map(|band| TopologyBand {
                bounds: scaled(band.bounds),
                ..band
            })
            .collect(),
        width: width * scale,
        height: (builder.bottom + MARGIN) * scale,
    }
}

impl Builder<'_> {
    fn members(&self, wanted: Layer) -> Vec<usize> {
        self.nodes
            .iter()
            .enumerate()
            .filter(|(_, node)| layer(&node.id) == wanted)
            .map(|(index, _)| index)
            .collect()
    }

    /// Rows of cards with the standard size. Each row is centered.
    fn place_centered(&mut self, members: &[usize], top: f32) -> f32 {
        let mut y = top;
        for row in members.chunks(columns(self.width - 2. * MARGIN, CARD_WIDTH)) {
            let used = row.len() as f32 * (CARD_WIDTH + GAP) - GAP;
            for (column, &index) in row.iter().enumerate() {
                self.boxes[index].x = (self.width - used) / 2. + column as f32 * (CARD_WIDTH + GAP);
                self.boxes[index].y = y;
            }
            y += CARD_HEIGHT + LAYER_GAP;
        }
        if members.is_empty() {
            y
        } else {
            y - LAYER_GAP
        }
    }

    fn place_access(&mut self) {
        let access = self.members(Layer::Access);
        if !access.is_empty() {
            self.bottom = self.place_centered(&access, self.bottom) + LAYER_GAP;
        }
    }

    /// Nodes of one Broker group share a column, with the master at the top.
    fn broker_stacks(&self) -> Vec<Vec<usize>> {
        let mut stacks: Vec<Vec<usize>> = Vec::new();
        for index in self.members(Layer::Broker) {
            let group = |index: usize| match &self.nodes[index].id {
                TopologyNodeId::Broker(broker) => Some((&broker.cluster, &broker.broker_name)),
                _ => None,
            };
            match stacks.iter_mut().find(|stack| group(stack[0]) == group(index)) {
                Some(stack) => stack.push(index),
                None => stacks.push(vec![index]),
            }
        }
        for stack in &mut stacks {
            // Only a replication observation can place another node than the lowest ID at the top.
            let sends = |index: &usize| {
                self.edges
                    .iter()
                    .any(|edge| edge.id.kind == TopologyEdgeKind::Replication && edge.id.from == self.nodes[*index].id)
            };
            stack.sort_by_key(|index| !sends(index));
        }
        stacks
    }

    fn place_brokers(&mut self) {
        let clusters = self.members(Layer::Cluster);
        let stacks = self.broker_stacks();
        let per_row = columns(self.width - 2. * MARGIN, CARD_WIDTH);
        let cluster_top = self.bottom;
        self.broker_top = if clusters.is_empty() {
            cluster_top
        } else if stacks.len() <= per_row {
            cluster_top + CARD_HEIGHT + LAYER_GAP
        } else {
            self.place_centered(&clusters, cluster_top) + LAYER_GAP
        };
        let mut y = self.broker_top;
        for row in stacks.chunks(per_row) {
            let used = row.len() as f32 * (CARD_WIDTH + GAP) - GAP;
            for (column, stack) in row.iter().enumerate() {
                for (depth, &index) in stack.iter().enumerate() {
                    self.boxes[index].x = (self.width - used) / 2. + column as f32 * (CARD_WIDTH + GAP);
                    self.boxes[index].y = y + depth as f32 * (CARD_HEIGHT + REPLICA_GAP);
                }
            }
            let depth = row.iter().map(Vec::len).max().unwrap_or(1) as f32;
            y += depth * (CARD_HEIGHT + REPLICA_GAP) - REPLICA_GAP + LAYER_GAP;
        }
        if stacks.is_empty() {
            if !clusters.is_empty() {
                self.bottom = self.place_centered(&clusters, cluster_top);
            }
            return;
        }
        self.bottom = y - LAYER_GAP;
        if stacks.len() <= per_row {
            self.center_clusters(&clusters, cluster_top);
        }
    }

    /// Each Cluster is centered above its own Brokers.
    fn center_clusters(&mut self, clusters: &[usize], top: f32) {
        let mut spans = Vec::new();
        for &index in clusters {
            let TopologyNodeId::Cluster(name) = &self.nodes[index].id else {
                continue;
            };
            let mut span: Option<(f32, f32)> = None;
            for (node, rect) in self.nodes.iter().zip(&self.boxes) {
                if matches!(&node.id, TopologyNodeId::Broker(broker) if broker.cluster == *name) {
                    let (left, right) = span.unwrap_or((rect.x, rect.x));
                    span = Some((left.min(rect.x), right.max(rect.x)));
                }
            }
            spans.push((index, span));
        }
        if spans.iter().any(|(_, span)| span.is_none()) {
            // A Cluster without a Broker has no place of its own.
            self.place_centered(clusters, top);
            return;
        }
        for (index, span) in spans {
            let (left, right) = span.unwrap_or_default();
            self.boxes[index].x = (left + right) / 2.;
            self.boxes[index].y = top;
        }
    }

    /// A grid that fills its width. Returns the lower edge and the lanes between the columns.
    fn place_grid(&mut self, kind: TopologyBandKind, left: f32, width: f32, top: f32) -> (f32, Vec<f32>) {
        let members = self.members(Layer::Resource(kind));
        let count = columns(width, RESOURCE_MIN_WIDTH);
        let card = (width - (count - 1) as f32 * GAP) / count as f32;
        for (position, &index) in members.iter().enumerate() {
            self.boxes[index] = TopologyBox {
                x: left + (position % count) as f32 * (card + GAP),
                y: top + (position / count) as f32 * (RESOURCE_HEIGHT + RESOURCE_ROW_GAP),
                width: card,
                height: RESOURCE_HEIGHT,
            };
        }
        self.bands.push(TopologyBand {
            kind,
            count: members.len(),
            bounds: TopologyBox {
                x: left,
                y: top - CAPTION_HEIGHT,
                width,
                height: CAPTION_HEIGHT,
            },
        });
        let rows = members.len().div_ceil(count) as f32;
        let lanes = (0..=count)
            .map(|column| left + column as f32 * (card + GAP) - GAP / 2.)
            .collect();
        (
            top + rows * (RESOURCE_HEIGHT + RESOURCE_ROW_GAP) - RESOURCE_ROW_GAP,
            lanes,
        )
    }

    fn next_grid_top(&self) -> f32 {
        self.bottom + CAPTION_GAP
    }

    fn place_topics(&mut self) {
        if self.members(Layer::Resource(TopologyBandKind::Topics)).is_empty() {
            return;
        }
        let top = self.next_grid_top();
        self.topic_bus = Some(top - CAPTION_HEIGHT - 16.);
        let (bottom, lanes) = self.place_grid(TopologyBandKind::Topics, MARGIN, self.width - 2. * MARGIN, top);
        self.bottom = bottom;
        self.topic_lanes = lanes;
    }

    /// Producers at the left and Consumers at the right.
    fn place_groups(&mut self) {
        let kinds = [TopologyBandKind::Producers, TopologyBandKind::Consumers]
            .into_iter()
            .filter(|kind| !self.members(Layer::Resource(*kind)).is_empty())
            .collect::<Vec<_>>();
        if kinds.is_empty() {
            return;
        }
        let top = self.next_grid_top();
        self.group_bus = top - CAPTION_HEIGHT - 16.;
        let width = (self.width - 2. * MARGIN + GAP) / kinds.len() as f32 - GAP;
        for (position, kind) in kinds.into_iter().enumerate() {
            let left = MARGIN + position as f32 * (width + GAP);
            let (bottom, _) = self.place_grid(kind, left, width, top);
            self.bottom = self.bottom.max(bottom);
        }
    }

    fn route(&self, kind: TopologyEdgeKind, from: usize, to: usize) -> Vec<[f32; 2]> {
        let (upper, lower) = (self.boxes[from], self.boxes[to]);
        match (layer(&self.nodes[from].id), layer(&self.nodes[to].id)) {
            (Layer::Broker, Layer::Resource(target)) => self.route_traffic(upper, lower, target),
            // The line starts at the Producer, so that its direction stays the observed one.
            (Layer::Resource(source), Layer::Broker) => {
                let mut points = self.route_traffic(lower, upper, source);
                points.reverse();
                points
            }
            (Layer::Broker, Layer::Broker) => route_replica(upper, lower),
            (Layer::Access, Layer::Access) => {
                let y = upper.y.min(lower.y) - REGISTRATION_LANE;
                vec![
                    [center(upper), upper.y],
                    [center(upper), y],
                    [center(lower), y],
                    [center(lower), lower.y],
                ]
            }
            (_, Layer::Broker) => {
                let lane = if kind == TopologyEdgeKind::Controller {
                    CONTROLLER_LANE
                } else {
                    REGISTRATION_LANE
                };
                let bus = self.broker_top - LAYER_GAP / 2. + lane - REGISTRATION_LANE;
                let first_row = lower.y <= self.broker_top;
                route_down(
                    upper,
                    lower,
                    bus,
                    (kind == TopologyEdgeKind::Controller || !first_row).then_some(lane),
                )
            }
            _ => route_down(upper, lower, lower.y - LAYER_GAP / 2., None),
        }
    }

    /// From the right side of a Broker down to the left side of a Topic or a Group.
    fn route_traffic(&self, broker: TopologyBox, target: TopologyBox, kind: TopologyBandKind) -> Vec<[f32; 2]> {
        let exit = broker.x + broker.width + TRAFFIC_LANE;
        let entry = target.x - TRAFFIC_LANE;
        let mut points = vec![
            [broker.x + broker.width, broker.y + broker.height / 2.],
            [exit, broker.y + broker.height / 2.],
        ];
        let mut lane = exit;
        if let Some(bus) = self.topic_bus {
            points.push([lane, bus]);
            if kind != TopologyBandKind::Topics {
                lane = self
                    .topic_lanes
                    .iter()
                    .copied()
                    .min_by(|a, b| (a - exit).abs().total_cmp(&(b - exit).abs()))
                    .unwrap_or(exit);
                points.push([lane, bus]);
            }
        }
        if kind != TopologyBandKind::Topics {
            points.push([lane, self.group_bus]);
        }
        let bus = points.last().map_or(target.y, |point| point[1]);
        points.extend([
            [entry, bus],
            [entry, target.y + target.height / 2.],
            [target.x, target.y + target.height / 2.],
        ]);
        points
    }
}

fn center(rect: TopologyBox) -> f32 {
    rect.x + rect.width / 2.
}

/// Down to the shared line `bus`, along it, and into the top of the card. A `side` lane enters the
/// left side instead, because another card can be above this one.
fn route_down(from: TopologyBox, to: TopologyBox, bus: f32, side: Option<f32>) -> Vec<[f32; 2]> {
    let start = center(from);
    let mut points = vec![[start, from.y + from.height], [start, bus]];
    match side {
        None => points.extend([[center(to), bus], [center(to), to.y]]),
        Some(lane) => {
            let x = to.x - lane;
            let y = to.y + to.height / 2.;
            points.extend([[x, bus], [x, y], [to.x, y]]);
        }
    }
    points
}

fn route_replica(master: TopologyBox, replica: TopologyBox) -> Vec<[f32; 2]> {
    let next = (replica.y - master.y - master.height - REPLICA_GAP).abs() < 1.;
    if master.x == replica.x && next {
        return vec![[center(master), master.y + master.height], [center(replica), replica.y]];
    }
    let (from, to) = (master.y + master.height / 2., replica.y + replica.height / 2.);
    let lane = master.x.min(replica.x) - REPLICATION_LANE;
    vec![[master.x, from], [lane, from], [lane, to], [replica.x, to]]
}
