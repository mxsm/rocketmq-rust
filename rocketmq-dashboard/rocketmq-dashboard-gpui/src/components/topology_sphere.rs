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

//! The painted part of the sphere: its bodies, grids and connecting lines.

use std::sync::Arc;

use gpui::{
    App, Bounds, Hsla, IntoElement, PathBuilder, Styled as _, canvas, linear_color_stop, linear_gradient, point, px,
    size,
};
use rocketmq_dashboard_common::{
    TopologyNodeId,
    topology::sphere::{SphereGlobe, SphereProjection, SphereViewport},
};

use super::topology_map::LinkStyle;
use crate::theme::ActivePalette as _;

/// The color of a node, because its dot does not show its kind.
pub(crate) fn node_color(id: &TopologyNodeId, cx: &App) -> Hsla {
    let palette = cx.palette();
    match id {
        TopologyNodeId::Cluster(_) | TopologyNodeId::Broker(_) => palette.heading,
        TopologyNodeId::Topic(_) => palette.info.base,
        TopologyNodeId::Producer(_) => palette.produce,
        TopologyNodeId::Consumer(_) => palette.consume,
        TopologyNodeId::Configuration | TopologyNodeId::NameServer(_) | TopologyNodeId::Controller(_) => palette.dim,
    }
}

/// Names and colors for the legend.
pub(crate) fn node_kinds(cx: &App) -> [(&'static str, Hsla); 5] {
    let palette = cx.palette();
    [
        ("Clusters and Brokers", palette.heading),
        ("Topics", palette.info.base),
        ("Producers", palette.produce),
        ("Consumers", palette.consume),
        ("NameServers and Controllers", palette.dim),
    ]
}

/// Paints immutable geometry; committed canvas bounds prepare the next frame.
pub(crate) fn surface(
    projection: Option<Arc<SphereProjection>>,
    selected: Option<TopologyNodeId>,
    observe: impl FnOnce(SphereViewport, &mut App) + 'static,
) -> impl IntoElement {
    canvas(
        move |_, _, _| projection,
        move |bounds, projection, window, cx| {
            let viewport = SphereViewport {
                width: bounds.size.width.into(),
                height: bounds.size.height.into(),
            };
            // GPUI can prepaint speculative zero-width layouts before a committed paint.
            // Empty canvases have no visible content and must not invalidate usable geometry.
            if viewport.width <= 0. || viewport.height <= 0. {
                return;
            }
            observe(viewport, cx);
            let Some(projection) = projection.filter(|projection| projection.viewport == viewport) else {
                return;
            };
            let at = |[x, y]: [f32; 2]| bounds.origin + point(px(x), px(y));
            let palette = cx.palette();
            for globe in &projection.globes {
                let radius = px(globe.radius);
                let body = Bounds::new(at(globe.center) - point(radius, radius), size(radius * 2., radius * 2.));
                let color = if globe.globe == SphereGlobe::Brokers {
                    palette.primary.surface
                } else {
                    palette.neutral
                };
                // The light comes from above. The lower part keeps the color of the page.
                window.paint_quad(
                    gpui::fill(
                        body,
                        linear_gradient(180., linear_color_stop(color, 0.), linear_color_stop(palette.panel, 1.)),
                    )
                    .corner_radii(radius),
                );
                let mut path = PathBuilder::stroke(px(1.));
                for (from, to) in &globe.grid {
                    path.move_to(at(*from));
                    path.line_to(at(*to));
                }
                if let Ok(path) = path.build() {
                    window.paint_path(path, palette.line);
                }
            }
            // Lines to the far side first, then the visible side, then the selected node.
            let marked = |link: &&rocketmq_dashboard_common::topology::sphere::ProjectedSphereEdge| {
                selected
                    .as_ref()
                    .is_some_and(|id| link.edge.id.from == *id || link.edge.id.to == *id)
            };
            let mut links = projection
                .edges
                .iter()
                .map(|link| {
                    let style = LinkStyle::of(&link.edge);
                    ((marked(&link), link.front, style != LinkStyle::Traffic), style, link)
                })
                .collect::<Vec<_>>();
            links.sort_by_key(|(order, ..)| *order);
            for group in links.chunk_by(|one, two| one.0 == two.0 && one.1 == two.1) {
                let ((marked, front, _), style, _) = group[0];
                let mut path = style.path(marked);
                for (.., link) in group {
                    path.move_to(at(link.from));
                    path.line_to(at(link.to));
                }
                let color = style.color(marked, cx);
                if let Ok(path) = path.build() {
                    window.paint_path(path, if front || marked { color } else { color.opacity(0.45) });
                }
            }
        },
    )
    .absolute()
    .left_0()
    .right_0()
    .top_0()
    .bottom_0()
}
