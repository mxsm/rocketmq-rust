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

//! The controls, the canvas and the panels of the topology page.

use std::rc::Rc;

use gpui::{
    Context, InteractiveElement as _, IntoElement, MouseButton, ParentElement as _, Pixels,
    StatefulInteractiveElement as _, Styled as _, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, Icon, IconName, Selectable as _, Sizable as _, StyledExt as _, button::ButtonVariants as _,
    scroll::ScrollableElement as _, select::Select, tab::TabBar,
};
use rocketmq_dashboard_common::*;

use crate::{
    assets::DashboardIcon,
    components::{
        focus_button::{focus_button, focus_tab},
        topology_map, topology_panels, topology_sphere,
    },
    i18n::{LiveTooltip as _, tr, tr_format},
    theme::{ActivePalette as _, metrics},
};

use super::{Presentation, TopologyView, node_tooltip};

impl TopologyView {
    fn render_map(&self, cx: &Context<Self>) -> gpui::Div {
        let context = self.store.cache.snapshot().map(|snapshot| &snapshot.context);
        let layout = &self.store.layout;
        let scale = self.store.scale();
        let palette = cx.palette();
        let cards = layout.nodes.iter().enumerate().map(|(index, placed)| {
            let id = placed.node.id.clone();
            let selected = self.store.selected(&id);
            div()
                .id(("topology-card", index))
                .debug_selector(move || format!("topology-node-{index}"))
                .absolute()
                .left(px(placed.bounds.x))
                .top(px(placed.bounds.y))
                .w(px(placed.bounds.width))
                .h(px(placed.bounds.height))
                .rounded(metrics::CONTROL_RADIUS)
                .border_1()
                .border_color(palette.line)
                .bg(palette.panel)
                .cursor_pointer()
                .when(selected, |card| {
                    card.border_color(palette.primary.base)
                        .bg(palette.primary.surface)
                        .shadow_md()
                })
                .when(!selected, |card| {
                    card.shadow_xs().hover(|card| card.border_color(palette.strong_line))
                })
                .live_tooltip(node_tooltip(cx.weak_entity(), id.clone(), Presentation::Map))
                // A press on a card selects it. It does not start to move the map.
                .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
                .on_click(cx.listener(move |view, _, window, cx| {
                    view.focus_handle.focus(window);
                    view.select(id.clone(), window, cx);
                }))
                .child(topology_map::card(
                    placed,
                    index,
                    self.store.roles.get(&placed.node.id).copied(),
                    context,
                    selected,
                    scale,
                    cx,
                ))
        });
        topology_map::board(layout.width, layout.height)
            .child(topology_map::links(Rc::clone(&self.store.links)))
            .children(layout.bands.iter().map(|band| topology_map::caption(band, scale, cx)))
            .children(cards)
    }

    pub(super) fn render_toolbar(&self, cx: &mut Context<Self>) -> gpui::Div {
        const MODES: [(TopologyRefresh, &str, &str); 4] = [
            (TopologyRefresh::Manual, "Manual", "topology-interval-0"),
            (TopologyRefresh::FiveSeconds, "5s", "topology-interval-1"),
            (TopologyRefresh::TenSeconds, "10s", "topology-interval-2"),
            (TopologyRefresh::ThirtySeconds, "30s", "topology-interval-3"),
        ];
        let status = if !self.visible || !self.active {
            tr("Paused while the page or application is inactive.")
        } else if self.loading {
            tr("Reading the layers…")
        } else if self.refresh == TopologyRefresh::Manual {
            tr("Read-only. Values without an observation stay unknown.")
        } else {
            tr("The next read starts after the previous one has finished.")
        };
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_3()
            .child(
                div().w(px(220.)).debug_selector(|| "topology-cluster".into()).child(
                    Select::new(&self.cluster_picker)
                        .search_placeholder(tr("Search..."))
                        .placeholder(tr("All clusters")),
                ),
            )
            .child(
                focus_button("topology-all-clusters")
                    .label(tr("All clusters"))
                    .outline()
                    .selected(self.store.cluster.is_none())
                    .debug_selector(|| "topology-all-clusters".into())
                    .on_click(cx.listener(|view, _, window, cx| {
                        view.store.set_cluster(None);
                        view.cluster_picker
                            .update(cx, |picker, cx| picker.set_selected_index(None, window, cx));
                        view.sync_node_picker(window, cx);
                        cx.notify();
                    })),
            )
            .child(
                div()
                    .flex_1()
                    .min_w(px(160.))
                    .whitespace_normal()
                    .text_xs()
                    .text_color(cx.palette().auxiliary_text)
                    .child(status),
            )
            .child(
                TabBar::new("topology-refresh-modes")
                    .segmented()
                    .selected_index(
                        MODES
                            .iter()
                            .position(|(mode, ..)| *mode == self.refresh)
                            .unwrap_or_default(),
                    )
                    .children(
                        MODES.map(|(_, label, id)| focus_tab().label(tr(label)).debug_selector(move || id.to_owned())),
                    )
                    .on_click(cx.listener(|view, index: &usize, window, cx| {
                        if let Some((mode, ..)) = MODES.get(*index) {
                            view.refresh = *mode;
                            view.restart(window, cx);
                        }
                    })),
            )
            .child(
                focus_button("topology-refresh")
                    .label(tr("Refresh"))
                    .icon(IconName::Redo)
                    .loading(self.loading)
                    .outline()
                    .debug_selector(|| "topology-refresh".into())
                    .on_click(cx.listener(|view, _, window, cx| view.restart(window, cx))),
            )
    }

    pub(super) fn render_view_header(&self, cx: &mut Context<Self>) -> gpui::Div {
        const VIEWS: [(Presentation, &str, &str); 3] = [
            (Presentation::Map, "Map", "topology-map"),
            (Presentation::Sphere, "Sphere", "topology-sphere"),
            (Presentation::List, "List", "topology-list"),
        ];
        let palette = cx.palette();
        let brokers = self
            .store
            .layout
            .nodes
            .iter()
            .filter(|placed| matches!(placed.node.id, TopologyNodeId::Broker(_)))
            .count();
        let title = div()
            .min_w_0()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_x_4()
            .child(
                div()
                    .font_semibold()
                    .text_color(palette.heading)
                    .child(self.store.cluster.clone().unwrap_or_else(|| tr("All clusters").into())),
            )
            .child(
                div()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(tr_format!("%{count} Broker nodes", count = brokers)),
            );
        let zoom = |id: &'static str, icon: IconName, label: &'static str, increase: bool| {
            focus_button(id)
                .icon(icon)
                .outline()
                .tooltip(tr(label))
                .disabled(
                    self.presentation == Presentation::List || (self.shows_map() && !self.store.can_zoom(increase)),
                )
                .debug_selector(move || id.to_owned())
                .on_click(cx.listener(move |view, _, window, cx| {
                    // The camera keys keep working after a click on this button.
                    view.focus_handle.focus(window);
                    view.zoom(increase, cx);
                }))
        };
        let controls = div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_3()
            .child(
                div()
                    .w(px(250.))
                    .debug_selector(|| "topology-node-picker".into())
                    .child(
                        Select::new(&self.node_picker)
                            .search_placeholder(tr("Search..."))
                            .placeholder(tr("Search and select a node")),
                    ),
            )
            .child(
                div()
                    .flex()
                    .gap_1()
                    .child(zoom("topology-zoom-out", IconName::Minus, "Zoom out", false))
                    .child(zoom("topology-zoom-in", IconName::Plus, "Zoom in", true)),
            )
            .child(
                TabBar::new("topology-views")
                    .segmented()
                    .selected_index(
                        VIEWS
                            .iter()
                            .position(|(view, ..)| *view == self.presentation)
                            .unwrap_or_default(),
                    )
                    .children(
                        VIEWS.map(|(_, label, id)| focus_tab().label(tr(label)).debug_selector(move || id.to_owned())),
                    )
                    .on_click(cx.listener(|view, index: &usize, window, cx| {
                        if let Some((next, ..)) = VIEWS.get(*index) {
                            view.presentation = *next;
                            match next {
                                Presentation::List => view.reveal_row(),
                                // The camera keys work without another click.
                                Presentation::Map | Presentation::Sphere => view.focus_handle.focus(window),
                            }
                            cx.notify();
                        }
                    })),
            );
        div()
            .w_full()
            .min_w_0()
            .px_5()
            .py_3()
            .flex()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap_3()
            .border_b_1()
            .border_color(palette.rule)
            .child(title)
            .child(controls)
    }

    pub(super) fn render_canvas(&self, height: Pixels, cx: &mut Context<Self>) -> gpui::Div {
        let projection = if self.presentation == Presentation::Sphere {
            self.store.sphere.projection.as_ref().ok().cloned()
        } else {
            None
        };
        let map = self.shows_map();
        let drawing = if projection.is_some() {
            self.render_sphere(cx).into_any_element()
        } else if map {
            div()
                .absolute()
                .inset_0()
                .child(
                    div()
                        .id("topology-map-scroll")
                        .size_full()
                        .overflow_scroll()
                        .track_scroll(&self.map_scroll)
                        .child(self.render_map(cx)),
                )
                .vertical_scrollbar(&self.map_scroll)
                .horizontal_scrollbar(&self.map_scroll)
                .into_any_element()
        } else {
            self.render_list(cx).into_any_element()
        };
        let weak = cx.entity().downgrade();
        let observer = topology_sphere::surface(
            projection,
            self.store.selection.as_ref().map(|selection| selection.node.clone()),
            move |viewport, cx| {
                cx.defer(move |cx| {
                    let _ = weak.update(cx, |view, cx| {
                        if view.store.set_viewport(viewport) {
                            cx.notify();
                        }
                    });
                });
            },
        );
        div()
            .relative()
            .w_full()
            .min_w_0()
            .h(height)
            .flex_shrink_0()
            .overflow_hidden()
            .bg(cx.palette().canvas)
            .debug_selector(|| "topology-viewport".into())
            .on_scroll_wheel(cx.listener(Self::wheel))
            .when(self.presentation != Presentation::List, |canvas| {
                canvas
                    .cursor_grab()
                    .on_mouse_move(cx.listener(Self::pan))
                    .on_mouse_up(MouseButton::Left, cx.listener(|view, _, _, _| view.drag = None))
            })
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|view, event: &gpui::MouseDownEvent, window, _| {
                    if view.presentation != Presentation::List {
                        view.focus_handle.focus(window);
                    }
                    if view.presentation != Presentation::List {
                        view.drag = Some((event.position, view.map_scroll.offset()));
                    }
                }),
            )
            .when(self.presentation != Presentation::List, |canvas| {
                canvas.child(topology_map::background(cx))
            })
            .child(observer)
            .child(drawing)
            .when(self.store.layout.nodes.is_empty(), |canvas| {
                canvas.child(
                    div()
                        .absolute()
                        .inset_0()
                        .flex()
                        .items_center()
                        .justify_center()
                        .text_sm()
                        .text_color(cx.palette().secondary_text)
                        .child(if self.loading {
                            tr("Reading the layers…")
                        } else {
                            tr("No node was observed yet.")
                        }),
                )
            })
    }

    pub(super) fn render_detail(&self, cx: &mut Context<Self>) -> gpui::Div {
        let Some(detail) = &self.store.detail else {
            return topology_panels::no_selection(cx);
        };
        let open = focus_button("topology-open-entity")
            .label(tr("Open entity"))
            .icon(Icon::from(DashboardIcon::Route))
            .link()
            .disabled(detail.route.is_none())
            .debug_selector(|| "topology-open-entity".into())
            .on_click(cx.listener(|view, _, _, cx| view.open_selected(cx)));
        topology_panels::detail(detail, open, cx)
    }

    pub(super) fn render_traffic(&self, cx: &mut Context<Self>) -> gpui::Div {
        let toggle = (self.store.traffic.len() > topology_panels::TRAFFIC_ROWS).then(|| {
            focus_button("topology-traffic-all")
                .debug_selector(|| "topology-traffic-all".to_owned())
                .label(if self.show_all_traffic {
                    tr("Show fewer").to_owned()
                } else {
                    tr_format!("Show all %{count} entries", count = self.store.traffic.len())
                })
                .link()
                .small()
                .on_click(cx.listener(|view, _, _, cx| {
                    view.show_all_traffic = !view.show_all_traffic;
                    cx.notify();
                }))
        });
        topology_panels::traffic(&self.store, self.show_all_traffic, toggle, cx)
    }
}
