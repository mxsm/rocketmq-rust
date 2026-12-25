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

//! The 2D topology map: its background, connecting lines, cards and legend.

use std::rc::Rc;

use gpui::{
    App, Bounds, Div, Hsla, InteractiveElement as _, IntoElement, ParentElement as _, PathBuilder, Pixels, Point,
    SharedString, Styled as _, Window, canvas, div, fill, point, prelude::FluentBuilder as _, px, size,
};
use gpui_component::{Icon, IconName, StyledExt as _};
use rocketmq_dashboard_common::{
    BrokerIdentity, EndpointAvailability, PlacedTopologyNode, TopologyBand, TopologyBandKind, TopologyContext,
    TopologyEdge, TopologyEdgeKind, TopologyLayout, TopologyNodeId,
};

use crate::{
    assets::DashboardIcon,
    components::status_badge::{self, BadgeTone},
    features::topology_store::{BrokerRole, node_name},
    i18n::tr,
    theme::{ActivePalette as _, metrics},
};

/// Distance of the background dots.
const DOTS: f32 = 22.;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum LinkStyle {
    /// Topic routes and clients. There are many of them, so they are quiet.
    Traffic,
    /// The configured connection, registrations and Controllers.
    Structure,
    /// `None` when the HA connection did not report its state.
    Replication(Option<bool>),
}

impl LinkStyle {
    pub(crate) fn of(edge: &TopologyEdge) -> Self {
        match edge.id.kind {
            TopologyEdgeKind::TopicRoute | TopologyEdgeKind::Produce | TopologyEdgeKind::Consume => Self::Traffic,
            TopologyEdgeKind::ConfiguredEndpoint | TopologyEdgeKind::Registration | TopologyEdgeKind::Controller => {
                Self::Structure
            }
            TopologyEdgeKind::Replication => Self::Replication(edge.in_sync),
        }
    }

    /// `marked` lines belong to the selected node. A replication keeps the color of its state.
    pub(crate) fn color(self, marked: bool, cx: &App) -> Hsla {
        let palette = cx.palette();
        match self {
            Self::Replication(Some(true)) => palette.success.base,
            Self::Replication(Some(false)) => palette.warning.base,
            _ if marked => palette.accent,
            Self::Traffic => palette.line,
            Self::Structure | Self::Replication(None) => palette.dim,
        }
    }

    pub(crate) fn path(self, marked: bool) -> PathBuilder {
        let path = PathBuilder::stroke(px(if marked { 1.75 } else { 1. }));
        match self {
            Self::Replication(_) => path.dash_array(&[px(4.), px(3.)]),
            _ => path,
        }
    }
}

/// The line of one edge, prepared by the store.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct MapLink {
    pub style: LinkStyle,
    /// The line starts or ends at the selected node.
    pub marked: bool,
    points: Vec<[f32; 2]>,
}

impl MapLink {
    /// Marked lines come last, so that they are drawn above the others.
    pub(crate) fn prepare(layout: &TopologyLayout, selected: Option<&TopologyNodeId>) -> Rc<[Self]> {
        let mut links = layout
            .edges
            .iter()
            .zip(&layout.paths)
            .map(|(edge, points)| Self {
                style: LinkStyle::of(edge),
                marked: selected.is_some_and(|id| edge.id.from == *id || edge.id.to == *id),
                points: points.clone(),
            })
            .collect::<Vec<_>>();
        links.sort_by_key(|link| (link.marked, link.style != LinkStyle::Traffic));
        links.into()
    }

    fn dashed(&self) -> bool {
        matches!(self.style, LinkStyle::Replication(_))
    }
}

/// The dots behind the map. They stay in place while the map scrolls.
pub(crate) fn background(cx: &App) -> impl IntoElement + use<> {
    let color = cx.palette().strong_line;
    canvas(
        |_, _, _| {},
        move |bounds, (), window, _| {
            let (columns, rows) = (
                (f32::from(bounds.size.width) / DOTS) as usize,
                (f32::from(bounds.size.height) / DOTS) as usize,
            );
            for row in 0..=rows {
                for column in 0..=columns {
                    let offset = point(px(column as f32 * DOTS + DOTS / 2.), px(row as f32 * DOTS + DOTS / 2.));
                    let dot = Bounds::new(bounds.origin + offset, size(px(1.5), px(1.5)));
                    if bounds.contains(&dot.bottom_right()) {
                        window.paint_quad(fill(dot, color));
                    }
                }
            }
        },
    )
    .absolute()
    .inset_0()
}

/// Paints lines prepared by the store. No topology aggregation runs while a frame is drawn.
pub(crate) fn links(links: Rc<[MapLink]>) -> impl IntoElement {
    canvas(
        move |_, _, _| links,
        move |bounds, links, window, cx| {
            // Lines that look the same share one path.
            for group in links.chunk_by(|one, two| one.style == two.style && one.marked == two.marked) {
                let first = &group[0];
                let color = first.style.color(first.marked, cx);
                let mut path = first.style.path(first.marked);
                for link in group {
                    for (index, corner) in link.points.iter().enumerate() {
                        let position = bounds.origin + point(px(corner[0]), px(corner[1]));
                        if index == 0 {
                            path.move_to(position);
                        } else {
                            path.line_to(position);
                        }
                    }
                }
                if let Ok(path) = path.build() {
                    window.paint_path(path, color);
                }
                if first.dashed() {
                    for link in group {
                        paint_arrow(link, bounds.origin, color, window);
                    }
                }
            }
        },
    )
    .absolute()
    .size_full()
}

/// The arrow of a replication points at the node that receives the data.
fn paint_arrow(link: &MapLink, origin: Point<Pixels>, color: Hsla, window: &mut Window) {
    let [.., before, end] = link.points.as_slice() else {
        return;
    };
    let length = ((end[0] - before[0]).powi(2) + (end[1] - before[1]).powi(2)).sqrt();
    if length < 1. {
        return;
    }
    let (x, y) = ((end[0] - before[0]) / length, (end[1] - before[1]) / length);
    let corner = |side: f32| origin + point(px(end[0] - x * 6. - y * side * 4.), px(end[1] - y * 6. + x * side * 4.));
    let mut path = PathBuilder::stroke(px(1.5));
    path.move_to(corner(1.));
    path.line_to(origin + point(px(end[0]), px(end[1])));
    path.line_to(corner(-1.));
    if let Ok(path) = path.build() {
        window.paint_path(path, color);
    }
}

pub(crate) fn board(width: f32, height: f32) -> Div {
    div().relative().flex_none().w(px(width)).h(px(height))
}

/// Text follows the size of the cards, but it stays readable.
fn text_size(size: f32, scale: f32) -> Pixels {
    px((size * scale).max(9.))
}

pub(crate) fn caption(band: &TopologyBand, scale: f32, cx: &App) -> Div {
    let label = match band.kind {
        TopologyBandKind::Topics => tr("Topics"),
        TopologyBandKind::Producers => tr("Producers"),
        TopologyBandKind::Consumers => tr("Consumers"),
    };
    div()
        .absolute()
        .left(px(band.bounds.x))
        .top(px(band.bounds.y))
        .flex()
        .gap_2()
        .text_size(text_size(12., scale))
        .text_color(cx.palette().secondary_text)
        .child(div().font_medium().child(label))
        .child(band.count.to_string())
}

pub(crate) fn node_icon(id: &TopologyNodeId) -> Icon {
    match id {
        TopologyNodeId::Configuration => Icon::new(IconName::Settings),
        TopologyNodeId::NameServer(_) => DashboardIcon::Network.into(),
        TopologyNodeId::Cluster(_) => Icon::new(IconName::LayoutDashboard),
        TopologyNodeId::Broker(_) => DashboardIcon::Server.into(),
        TopologyNodeId::Topic(_) => DashboardIcon::Layers.into(),
        TopologyNodeId::Producer(_) => DashboardIcon::RadioTower.into(),
        TopologyNodeId::Consumer(_) => DashboardIcon::Users.into(),
        TopologyNodeId::Controller(_) => DashboardIcon::ShieldCheck.into(),
    }
}

pub(crate) fn availability(value: EndpointAvailability) -> (&'static str, BadgeTone) {
    match value {
        EndpointAvailability::Available => (tr("Available"), BadgeTone::Success),
        EndpointAvailability::Unavailable => (tr("Unavailable"), BadgeTone::Danger),
        EndpointAvailability::Unknown => (tr("Unknown"), BadgeTone::Neutral),
    }
}

/// The ID is part of the label, because nodes of one Broker group share their name.
pub(crate) fn broker_line(broker: &BrokerIdentity, role: BrokerRole) -> String {
    match role {
        BrokerRole::Unknown => format!("ID {}", broker.broker_id),
        _ => format!("{} · ID {}", role.label(), broker.broker_id),
    }
}

/// The content of a card. The tooltip and the detail keep the full identity.
pub(crate) fn card(
    placed: &PlacedTopologyNode,
    index: usize,
    role: Option<BrokerRole>,
    context: Option<&TopologyContext>,
    selected: bool,
    scale: f32,
    cx: &App,
) -> Div {
    let palette = cx.palette();
    let node = &placed.node;
    let name = node_name(&node.id, &node.label, context).into_owned();
    let kind = tr(node.id.kind_label());
    let (title, line) = match &node.id {
        TopologyNodeId::Configuration | TopologyNodeId::NameServer(_) | TopologyNodeId::Controller(_) => {
            (kind.to_owned(), Some(name))
        }
        TopologyNodeId::Cluster(_) => (name, Some(kind.to_owned())),
        TopologyNodeId::Broker(broker) => (
            broker.broker_name.clone(),
            Some(broker_line(broker, role.unwrap_or(BrokerRole::Unknown))),
        ),
        TopologyNodeId::Topic(_) | TopologyNodeId::Producer(_) | TopologyNodeId::Consumer(_) => (name, None),
    };
    let one_line = |text: String| {
        div()
            .min_w_0()
            .w_full()
            .overflow_hidden()
            .whitespace_normal()
            .text_ellipsis()
            .line_clamp(1)
            .child(text)
    };
    let compact = line.is_none();
    // An observation without an answer has no dot, so that it cannot look healthy.
    let dot = match node.availability {
        EndpointAvailability::Available => Some(palette.success.base),
        EndpointAvailability::Unavailable => Some(palette.danger.base),
        EndpointAvailability::Unknown => None,
    };
    let padding = if compact { 8. } else { 12. } * scale;
    div()
        .debug_selector(move || format!("topology-node-label-{index}"))
        .size_full()
        .min_w_0()
        .overflow_hidden()
        .flex()
        .items_center()
        .gap(px(9. * scale))
        .px(px(padding))
        .when(placed.stale, |card| card.opacity(0.65))
        .child(
            node_icon(&node.id)
                .size(px(if compact { 14. } else { 18. } * scale))
                .flex_none()
                .text_color(if selected {
                    palette.accent
                } else {
                    palette.secondary_text
                }),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .flex()
                .flex_col()
                .gap(px(2. * scale))
                .line_height(gpui::relative(1.3))
                .child(
                    div()
                        .w_full()
                        .flex()
                        .items_center()
                        .gap(px(6. * scale))
                        .child(
                            one_line(title)
                                .flex_1()
                                .text_size(text_size(if compact { 12. } else { 13. }, scale))
                                .when(!compact, |title| title.font_semibold())
                                .text_color(palette.heading),
                        )
                        .children(dot.map(|color| div().size(px(7. * scale)).flex_none().rounded_full().bg(color))),
                )
                .children(line.map(|line| {
                    one_line(line)
                        .text_size(text_size(11.5, scale))
                        .text_color(palette.secondary_text)
                })),
        )
        .when(placed.stale, |card| {
            card.child(
                div()
                    .flex_none()
                    .text_size(text_size(11., scale))
                    .text_color(palette.warning.base)
                    .child(tr("Cached")),
            )
        })
}

/// Explains the lines and dots. The text repeats what the color means. `kinds` are the colors of
/// the nodes, where the shape does not show their kind.
pub(crate) fn legend(kinds: &[(&'static str, Hsla)], cx: &App) -> Div {
    let palette = cx.palette();
    let entry = |sample: Div, label: &'static str| {
        div()
            .flex()
            .items_center()
            .gap_2()
            .child(sample)
            .child(SharedString::from(label))
    };
    let line = |color: Hsla| div().w(px(22.)).h(px(2.)).flex_none().bg(color);
    let dashes = |color: Hsla| {
        div()
            .flex_none()
            .flex()
            .gap(px(3.))
            .children((0..3).map(move |_| div().w(px(5.)).h(px(2.)).bg(color)))
    };
    div()
        .w_full()
        .min_w_0()
        .px_5()
        .py(px(10.))
        .flex()
        .flex_wrap()
        .items_center()
        .gap_x_5()
        .gap_y_1()
        .border_t_1()
        .border_color(palette.rule)
        .rounded_b(metrics::PANEL_RADIUS)
        .text_xs()
        .text_color(palette.secondary_text)
        .child(entry(line(palette.dim), tr("Registration and control")))
        .child(entry(dashes(palette.success.base), tr("Replication in sync")))
        .child(entry(dashes(palette.warning.base), tr("Replication behind")))
        .child(entry(line(palette.line), tr("Topic routes and clients")))
        .when(kinds.is_empty(), |legend| {
            legend
                .child(status_badge::dot(tr("Available"), BadgeTone::Success, cx).text_xs())
                .child(status_badge::dot(tr("Unavailable"), BadgeTone::Danger, cx).text_xs())
        })
        .children(
            kinds
                .iter()
                .map(|(label, color)| entry(div().size(px(8.)).flex_none().rounded_full().bg(*color), tr(label))),
        )
}
