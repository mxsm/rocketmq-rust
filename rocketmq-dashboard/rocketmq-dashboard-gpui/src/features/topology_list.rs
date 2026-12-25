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

//! The topology as a list. The arrow keys move the selection that the map and the sphere share.

use gpui::{
    Context, InteractiveElement as _, IntoElement, KeyDownEvent, ParentElement as _, ScrollStrategy,
    StatefulInteractiveElement as _, Styled as _, Window, div, prelude::FluentBuilder as _, px, uniform_list,
};
use gpui_component::{StyledExt as _, scroll::ScrollableElement as _};
use rocketmq_dashboard_common::{PlacedTopologyNode, TopologyNodeId};

use super::{Presentation, TopologyView, node_tooltip};
use crate::{
    components::{status_badge, topology_map},
    features::topology_store::{BrokerRole, node_name, time},
    i18n::{LiveTooltip as _, tr},
    theme::ActivePalette as _,
};

const ROW_HEIGHT: f32 = 40.;
const KIND_WIDTH: f32 = 120.;
const STATE_WIDTH: f32 = 110.;
const TIME_WIDTH: f32 = 190.;

impl TopologyView {
    fn list_key(&mut self, event: &KeyDownEvent, window: &mut Window, cx: &mut Context<Self>) {
        let nodes = &self.store.layout.nodes;
        let Some(last) = nodes.len().checked_sub(1) else {
            return;
        };
        let current = nodes.iter().position(|placed| self.store.selected(&placed.node.id));
        let next = match event.keystroke.key.as_str() {
            "down" => current.map_or(0, |index| (index + 1).min(last)),
            "up" => current.map_or(last, |index| index.saturating_sub(1)),
            "pagedown" => current.map_or(0, |index| (index + 10).min(last)),
            "pageup" => current.map_or(0, |index| index.saturating_sub(10)),
            "home" => 0,
            "end" => last,
            "enter" => {
                cx.stop_propagation();
                return self.open_selected(cx);
            }
            _ => return,
        };
        cx.stop_propagation();
        let id = nodes[next].node.id.clone();
        self.select(id, window, cx);
        self.reveal_selection(cx);
    }

    /// Scrolls the list to the selected row.
    pub(super) fn reveal_row(&self) {
        if let Some(index) = self
            .store
            .layout
            .nodes
            .iter()
            .position(|placed| self.store.selected(&placed.node.id))
        {
            self.list_scroll.scroll_to_item(index, ScrollStrategy::Center);
        }
    }

    pub(super) fn render_list(&self, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let header = div()
            .w_full()
            .flex_none()
            .h(px(36.))
            .px_5()
            .flex()
            .items_center()
            .gap_3()
            .border_b_1()
            .border_color(palette.rule)
            .bg(palette.faint)
            .text_sm()
            .font_medium()
            .text_color(palette.secondary_text)
            .child(div().w(px(KIND_WIDTH)).flex_none().child(tr("Kind")))
            .child(div().flex_1().min_w_0().child(tr("Name")))
            .child(div().flex_1().min_w_0().child(tr("Cluster")))
            .child(div().w(px(STATE_WIDTH)).flex_none().child(tr("Availability")))
            .child(div().w(px(TIME_WIDTH)).flex_none().child(tr("Observed at")));
        let rows = uniform_list(
            "topology-list-rows",
            self.store.layout.nodes.len(),
            cx.processor(|view, range: std::ops::Range<usize>, _, cx| {
                range
                    .filter_map(|index| {
                        let placed = view.store.layout.nodes.get(index)?;
                        Some(view.render_row(index, placed, cx).into_any_element())
                    })
                    .collect::<Vec<_>>()
            }),
        )
        .size_full()
        .track_scroll(self.list_scroll.clone());
        div()
            .size_full()
            .flex()
            .flex_col()
            .bg(palette.panel)
            .child(header)
            .child(
                div()
                    .id("topology-list-body")
                    .debug_selector(|| "topology-list-body".to_owned())
                    .track_focus(&self.list_focus)
                    .on_key_down(cx.listener(Self::list_key))
                    .relative()
                    .flex_1()
                    .min_h_0()
                    .border_1()
                    .border_color(gpui::transparent_black())
                    .focus(|body| body.border_color(palette.focus_ring))
                    .child(rows)
                    .vertical_scrollbar(&self.list_scroll),
            )
    }

    fn render_row(&self, index: usize, placed: &PlacedTopologyNode, cx: &Context<Self>) -> impl IntoElement + use<> {
        let palette = cx.palette();
        let id = placed.node.id.clone();
        let selected = self.store.selected(&id);
        let context = self.store.cache.snapshot().map(|snapshot| &snapshot.context);
        let name = match &id {
            TopologyNodeId::Broker(broker) => {
                let role = self.store.roles.get(&id).copied().unwrap_or(BrokerRole::Unknown);
                format!(
                    "{} · {} · {}",
                    broker.broker_name,
                    topology_map::broker_line(broker, role),
                    broker.address
                )
            }
            _ => node_name(&id, &placed.node.label, context).into_owned(),
        };
        let clusters = placed.node.clusters.iter().cloned().collect::<Vec<_>>().join(", ");
        let (state, tone) = topology_map::availability(placed.node.availability);
        let cell = |text: String| {
            div()
                .flex_1()
                .min_w_0()
                .overflow_hidden()
                .whitespace_normal()
                .text_ellipsis()
                .line_clamp(1)
                .child(text)
        };
        div()
            .id(("topology-list-row", index))
            .debug_selector(move || format!("topology-list-node-{index}"))
            .w_full()
            .h(px(ROW_HEIGHT))
            .px_5()
            .flex()
            .items_center()
            .gap_3()
            .border_b_1()
            .border_color(palette.rule)
            .text_sm()
            .text_color(palette.text)
            .cursor_pointer()
            .when(selected, |row| row.bg(palette.selected_row))
            .when(!selected, |row| row.hover(|row| row.bg(palette.hover)))
            .live_tooltip(node_tooltip(cx.weak_entity(), id.clone(), Presentation::List))
            .on_click(cx.listener(move |view, _, window, cx| {
                view.list_focus.focus(window);
                view.select(id.clone(), window, cx);
            }))
            .child(
                div()
                    .w(px(KIND_WIDTH))
                    .flex_none()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        topology_map::node_icon(&placed.node.id)
                            .size(px(15.))
                            .flex_none()
                            .text_color(palette.secondary_text),
                    )
                    .child(tr(placed.node.id.kind_label())),
            )
            .child(cell(name).text_color(palette.heading))
            .child(cell(clusters))
            .child(
                div()
                    .w(px(STATE_WIDTH))
                    .flex_none()
                    .child(status_badge::dot(state, tone, cx)),
            )
            .child(
                div()
                    .w(px(TIME_WIDTH))
                    .flex_none()
                    .text_color(if placed.stale {
                        palette.warning.base
                    } else {
                        palette.secondary_text
                    })
                    .child(format!(
                        "{}{}",
                        time(Some(placed.node.observed_at_ms)),
                        if placed.stale { tr(" · cached") } else { "" }
                    )),
            )
    }
}
