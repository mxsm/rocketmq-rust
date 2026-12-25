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

use gpui::{
    AppContext as _, Context, Entity, EventEmitter, FocusHandle, InteractiveElement as _, IntoElement, KeyDownEvent,
    MouseButton, MouseMoveEvent, ParentElement as _, Pixels, Point, Render, ScrollHandle, ScrollWheelEvent,
    SharedString, Styled as _, Subscription, Task, UniformListScrollHandle, Window, div, point,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    scroll::ScrollableElement as _,
    select::{SearchableVec, SelectEvent, SelectItem, SelectState},
};
use rocketmq_dashboard_common::topology::sphere::SphereZoom;
use rocketmq_dashboard_common::*;

use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        states::{NoticeTone, notice},
        topology_map, topology_panels, topology_sphere,
    },
    features::topology_store::{TopologyStore, id_name, node_name},
    i18n::tr,
    route::AppRoute,
    services::{AppServices, topology::now_ms},
    state::UiError,
    theme::ActivePalette as _,
};

#[path = "topology_list.rs"]
mod list;
#[path = "topology_render.rs"]
mod render;
#[path = "topology_sphere_view.rs"]
mod sphere_view;

#[derive(Clone)]
pub(crate) struct NodeChoice {
    id: TopologyNodeId,
    node_label: String,
    config_context: Option<TopologyContext>,
}
impl SelectItem for NodeChoice {
    type Value = TopologyNodeId;
    /// Brokers with one name differ by their Cluster, ID and address.
    fn title(&self) -> SharedString {
        let kind = tr(self.id.kind_label());
        match &self.id {
            TopologyNodeId::Broker(broker) => format!("{kind} · {} · {}", id_name(&self.id), broker.cluster),
            _ => format!(
                "{kind} · {}",
                node_name(&self.id, &self.node_label, self.config_context.as_ref())
            ),
        }
        .into()
    }
    fn value(&self) -> &Self::Value {
        &self.id
    }
}
#[derive(Clone)]
pub(crate) enum TopologyIntent {
    Navigate(AppRoute),
    Producer(String),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Presentation {
    Map,
    List,
    Sphere,
}

fn node_tooltip(
    owner: gpui::WeakEntity<TopologyView>,
    id: TopologyNodeId,
    presentation: Presentation,
) -> impl Fn(&gpui::App) -> String + Clone {
    move |cx| {
        owner
            .read_with(cx, |view, _| {
                let store = &view.store;
                let node = match presentation {
                    Presentation::Sphere => store
                        .sphere
                        .projection
                        .as_ref()
                        .ok()
                        .and_then(|projection| projection.nodes.iter().find(|point| point.placed.node.id == id))
                        .map(|point| (&point.placed, !point.front)),
                    Presentation::Map | Presentation::List => store
                        .layout
                        .nodes
                        .iter()
                        .find(|placed| placed.node.id == id)
                        .map(|placed| (placed, false)),
                };
                let Some((placed, far_side)) = node else {
                    return String::new();
                };
                let context = store.cache.snapshot().map(|snapshot| &snapshot.context);
                let name = match &id {
                    TopologyNodeId::Broker(_) => id_name(&id),
                    _ => node_name(&id, &placed.node.label, context).into_owned(),
                };
                if presentation == Presentation::List {
                    return name;
                }
                format!(
                    "{} · {}{}{}",
                    tr(id.kind_label()),
                    name,
                    if placed.stale { tr(" · cached") } else { "" },
                    if far_side { tr(" · far side") } else { "" }
                )
            })
            .unwrap_or_default()
    }
}

pub(crate) struct TopologyView {
    services: AppServices,
    pub store: TopologyStore,
    cluster_picker: Entity<SelectState<SearchableVec<String>>>,
    node_picker: Entity<SelectState<SearchableVec<NodeChoice>>>,
    _subscriptions: Vec<Subscription>,
    loop_task: Option<Task<()>>,
    epoch: u64,
    visible: bool,
    active: bool,
    loading: bool,
    refresh: TopologyRefresh,
    presentation: Presentation,
    error: Option<UiError>,
    show_all_traffic: bool,
    focus_handle: FocusHandle,
    list_focus: FocusHandle,
    list_scroll: UniformListScrollHandle,
    map_scroll: ScrollHandle,
    /// Where a drag of the map began, with the scroll offset at that time.
    drag: Option<(Point<Pixels>, Point<Pixels>)>,
}
impl EventEmitter<TopologyIntent> for TopologyView {}
impl TopologyView {
    pub fn new(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let cluster_picker =
            cx.new(|cx| SelectState::new(SearchableVec::new(Vec::<String>::new()), None, window, cx).searchable(true));
        let node_picker = cx.new(|cx| {
            SelectState::new(SearchableVec::new(Vec::<NodeChoice>::new()), None, window, cx).searchable(true)
        });
        let subscriptions = vec![
            cx.observe_global_in::<crate::i18n::Language>(window, |view, _, cx| {
                view.store.refresh_labels();
                cx.notify();
            }),
            cx.subscribe_in(&cluster_picker, window, |view, _, event, window, cx| {
                let SelectEvent::Confirm(cluster) = event;
                view.store.set_cluster(cluster.clone());
                view.sync_node_picker(window, cx);
                cx.notify();
            }),
            cx.subscribe_in(&node_picker, window, |view, _, event, _, cx| {
                if let SelectEvent::Confirm(Some(id)) = event {
                    view.store.select(id.clone());
                    view.reveal_selection(cx);
                    cx.notify();
                }
            }),
            cx.observe_window_activation(window, |view, window, cx| {
                view.set_active(window.is_window_active(), window, cx);
            }),
        ];
        Self {
            services,
            store: TopologyStore::default(),
            cluster_picker,
            node_picker,
            _subscriptions: subscriptions,
            loop_task: None,
            epoch: 0,
            visible: false,
            active: window.is_window_active(),
            loading: false,
            refresh: TopologyRefresh::Manual,
            presentation: Presentation::Map,
            error: None,
            show_all_traffic: false,
            focus_handle: cx.focus_handle().tab_stop(true),
            list_focus: cx.focus_handle().tab_stop(true),
            list_scroll: UniformListScrollHandle::new(),
            map_scroll: ScrollHandle::new(),
            drag: None,
        }
    }
    pub fn set_visible(&mut self, visible: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.visible == visible {
            if visible && self.active && self.loop_task.is_none() {
                self.restart(window, cx);
            }
            return;
        }
        self.visible = visible;
        self.restart(window, cx);
    }
    fn set_active(&mut self, active: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.active == active {
            return;
        }
        self.active = active;
        self.restart(window, cx);
    }
    pub fn clear_for_context(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.stop();
        self.visible = false;
        self.store.clear();
        self.error = None;
        self.cluster_picker.update(cx, |picker, cx| {
            picker.set_items(SearchableVec::new(Vec::new()), window, cx);
            picker.set_selected_index(None, window, cx);
        });
        self.sync_node_picker(window, cx);
        cx.notify();
    }
    fn stop(&mut self) {
        self.epoch = self.epoch.saturating_add(1);
        self.loop_task = None;
        self.loading = false;
    }
    fn restart(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.stop();
        if !self.visible || !self.active {
            cx.notify();
            return;
        }
        if let Ok(now) = now_ms() {
            self.store.expire(now);
        }
        self.loading = true;
        self.error = None;
        let epoch = self.epoch;
        let services = self.services.clone();
        let context = services.topology_context();
        let refresh = self.refresh;
        self.loop_task = Some(cx.spawn_in(window, async move |this, cx| {
            let (sender, mut receiver) = tokio::sync::mpsc::channel(1);
            let receive = async {
                while let Some(result) = receiver.recv().await {
                    let accepted = this
                        .update_in(cx, |view, window, cx| {
                            if view.epoch != epoch
                                || !view.visible
                                || !view.active
                                || view.services.topology_context() != context
                            {
                                return false;
                            }
                            view.loading = false;
                            match result {
                                Ok(snapshot) => {
                                    view.store.apply(snapshot);
                                    view.error = None;
                                }
                                Err(error) => {
                                    if let Ok(now) = now_ms() {
                                        view.store.apply(TopologySnapshot {
                                            context: context.clone(),
                                            generated_at_ms: now,
                                            layers: TopologySource::ALL
                                                .into_iter()
                                                .map(|source| {
                                                    (
                                                        source,
                                                        TopologyLayer::failed(
                                                            source,
                                                            now,
                                                            TopologyFailureCode::Unavailable,
                                                        ),
                                                    )
                                                })
                                                .collect(),
                                        });
                                    }
                                    view.error = Some(error);
                                }
                            }
                            let items = view.store.clusters.clone();
                            let selected = view.store.cluster.clone();
                            view.cluster_picker.update(cx, |picker, cx| {
                                picker.set_items(SearchableVec::new(items), window, cx);
                                if let Some(selected) = selected {
                                    picker.set_selected_value(&selected, window, cx);
                                } else {
                                    picker.set_selected_index(None, window, cx);
                                }
                            });
                            view.sync_node_picker(window, cx);
                            cx.notify();
                            true
                        })
                        .unwrap_or(false);
                    if !accepted {
                        receiver.close();
                        break;
                    }
                }
            };
            let watch = services.watch_topology(context.clone(), refresh, sender);
            let (result, _) = tokio::join!(watch, receive);
            if let Err(error) = result {
                let _ = this.update(cx, |view, cx| {
                    if view.epoch == epoch {
                        view.loading = false;
                        view.error = Some(error);
                        cx.notify();
                    }
                });
            }
        }));
        cx.notify();
    }
    fn sync_node_picker(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let items: Vec<_> = self
            .store
            .layout
            .nodes
            .iter()
            .map(|node| NodeChoice {
                id: node.node.id.clone(),
                node_label: node.node.label.clone(),
                config_context: self
                    .store
                    .cache
                    .snapshot()
                    .filter(|_| node.node.id == TopologyNodeId::Configuration)
                    .map(|snapshot| snapshot.context.clone()),
            })
            .collect();
        let selected = self.store.selection.as_ref().map(|selection| selection.node.clone());
        self.node_picker.update(cx, |picker, cx| {
            picker.set_items(SearchableVec::new(items), window, cx);
            if let Some(selected) = selected {
                picker.set_selected_value(&selected, window, cx);
            } else {
                picker.set_selected_index(None, window, cx);
            }
        });
    }
    fn select(&mut self, id: TopologyNodeId, window: &mut Window, cx: &mut Context<Self>) {
        self.store.select(id);
        self.sync_node_picker(window, cx);
        cx.notify();
    }
    fn open_selected(&mut self, cx: &mut Context<Self>) {
        if let Some(TopologySelection {
            node: TopologyNodeId::Producer(group),
            ..
        }) = &self.store.selection
        {
            cx.emit(TopologyIntent::Producer(group.clone()));
        } else if let Some(route) = self.store.detail.as_ref().and_then(|detail| detail.route.as_ref()) {
            cx.emit(TopologyIntent::Navigate(route.clone()));
        }
    }
    /// Scrolls the map or the list, so that a node selected elsewhere is visible.
    fn reveal_selection(&mut self, cx: &mut Context<Self>) {
        self.reveal_row();
        if let Some(bounds) = self
            .store
            .layout
            .nodes
            .iter()
            .find(|placed| self.store.selected(&placed.node.id))
            .map(|placed| placed.bounds)
        {
            let offset = self.map_scroll.offset();
            let viewport = self.map_scroll.bounds().size;
            // Keeps the position when the card is already visible.
            let shift = |offset: Pixels, view: Pixels, start: f32, size: f32| {
                if view <= px(0.) || (px(start) + offset >= px(0.) && px(start + size) + offset <= view) {
                    offset
                } else {
                    (view / 2. - px(start + size / 2.)).min(px(0.))
                }
            };
            self.map_scroll.set_offset(point(
                shift(offset.x, viewport.width, bounds.x, bounds.width),
                shift(offset.y, viewport.height, bounds.y, bounds.height),
            ));
        }
        cx.notify();
    }
    /// Moves the map with the pointer. The scroll area limits the position to the map.
    fn pan(&mut self, event: &MouseMoveEvent, _: &mut Window, cx: &mut Context<Self>) {
        let Some((start, offset)) = self.drag else {
            return;
        };
        if event.pressed_button != Some(MouseButton::Left) {
            self.drag = None;
            return;
        }
        if !self.shows_map() {
            // One degree for three pixels turns the visible side in one drag over the canvas.
            let moved = event.position - start;
            self.store
                .sphere
                .rotate(f32::from(moved.x) / 3., f32::from(moved.y) / 3.);
            self.drag = Some((event.position, offset));
            cx.notify();
            return;
        }
        let limit = self.map_scroll.max_offset();
        let next = offset + event.position - start;
        self.map_scroll.set_offset(point(
            next.x.min(px(0.)).max(-limit.width),
            next.y.min(px(0.)).max(-limit.height),
        ));
        cx.notify();
    }
    /// The wheel moves the page only when the map or the list has reached its end.
    fn wheel(&mut self, event: &ScrollWheelEvent, window: &mut Window, cx: &mut Context<Self>) {
        let handle = match self.presentation {
            Presentation::List => self.list_scroll.0.borrow().base_handle.clone(),
            _ if self.shows_map() => self.map_scroll.clone(),
            _ => return,
        };
        let delta = event.delta.pixel_delta(window.line_height());
        let (offset, limit) = (handle.offset(), handle.max_offset());
        let moves = |delta: Pixels, offset: Pixels, limit: Pixels| {
            delta < px(0.) && offset > -limit || delta > px(0.) && offset < px(0.)
        };
        if moves(delta.y, offset.y, limit.height) || moves(delta.x, offset.x, limit.width) {
            cx.stop_propagation();
        }
    }
    /// Keys of the focused canvas. The arrows move the map, and with Alt they turn the sphere.
    fn canvas_key(&mut self, event: &KeyDownEvent, _: &mut Window, cx: &mut Context<Self>) {
        let keystroke = &event.keystroke;
        if self.presentation == Presentation::Sphere && keystroke.modifiers.alt {
            let Some(key) = sphere_view::camera_key(&keystroke.key) else {
                return;
            };
            self.move_camera(key, cx);
        } else if self.shows_map() && !keystroke.modifiers.modified() {
            const STEP: Pixels = px(60.);
            let (offset, limit) = (self.map_scroll.offset(), self.map_scroll.max_offset());
            let step = match keystroke.key.as_str() {
                "left" => point(STEP, px(0.)),
                "right" => point(-STEP, px(0.)),
                "up" => point(px(0.), STEP),
                "down" => point(px(0.), -STEP),
                _ => return,
            };
            self.map_scroll.set_offset(point(
                (offset.x + step.x).min(px(0.)).max(-limit.width),
                (offset.y + step.y).min(px(0.)).max(-limit.height),
            ));
        } else {
            return;
        }
        cx.stop_propagation();
        cx.notify();
    }
    fn shows_map(&self) -> bool {
        match self.presentation {
            Presentation::Map => true,
            Presentation::List => false,
            Presentation::Sphere => self.store.sphere.projection.is_err(),
        }
    }
    fn zoom(&mut self, increase: bool, cx: &mut Context<Self>) {
        if self.presentation == Presentation::Sphere && self.store.sphere.projection.is_ok() {
            self.store
                .sphere
                .zoom(if increase { SphereZoom::In } else { SphereZoom::Out });
        } else {
            self.store.zoom(increase);
        }
        cx.notify();
    }
}

impl Render for TopologyView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let unavailable = self
            .store
            .cache
            .snapshot()
            .is_some_and(TopologySnapshot::all_remote_failed);
        let gutter = page_gutter(window);
        let width = ShellLayout::for_window(window).content_width(window, cx);
        // The summary of the selection stays visible below the canvas in a usual window.
        let height = (window.viewport_size().height - px(480.)).max(px(400.)).min(px(760.));
        let main = topology_panels::panel(cx)
            .child(self.render_view_header(cx))
            .child(
                div()
                    .id("topology-canvas")
                    .w_full()
                    .flex()
                    .flex_col()
                    .border_1()
                    .border_color(gpui::transparent_black())
                    .when(self.presentation != Presentation::List, |canvas| {
                        canvas
                            .track_focus(&self.focus_handle)
                            .on_key_down(cx.listener(Self::canvas_key))
                            .focus(|canvas| canvas.border_color(cx.palette().focus_ring))
                    })
                    .when(self.presentation == Presentation::Sphere, |canvas| {
                        canvas.child(self.render_sphere_controls(cx))
                    })
                    .child(self.render_canvas(height, cx)),
            )
            .when(self.presentation != Presentation::List, |main| {
                main.child(if self.shows_map() {
                    topology_map::legend(&[], cx)
                } else {
                    topology_map::legend(&topology_sphere::node_kinds(cx), cx)
                })
            });
        div()
            .id("topology-workspace")
            .debug_selector(|| "topology-workspace".into())
            .size_full()
            .min_w_0()
            .overflow_y_scrollbar()
            .child(
                // A scrolled column would shrink the panels to their content.
                div()
                    .w(width + gutter * 2.)
                    .px(gutter)
                    .pb_6()
                    .flex()
                    .flex_col()
                    .gap_4()
                    .child(self.render_toolbar(cx))
                    .when(unavailable, |page| {
                        page.child(notice(
                            NoticeTone::Danger,
                            tr("Operational topology sources are unavailable. Retained observations keep their original time; no healthy empty topology is inferred."),
                            cx,
                        ))
                    })
                    .children(
                        self.error
                            .as_ref()
                            .map(|error| notice(NoticeTone::Danger, error.localized_summary(), cx)),
                    )
                    .children(
                        self.store
                            .lost
                            .as_ref()
                            .map(|lost| topology_panels::lost_selection(lost, cx)),
                    )
                    .child(main)
                    .child(self.render_detail(cx))
                    .child(topology_panels::sources(&self.store, cx))
                    .child(self.render_traffic(cx)),
            )
    }
}

#[cfg(test)]
#[path = "topology_tests.rs"]
mod tests;
