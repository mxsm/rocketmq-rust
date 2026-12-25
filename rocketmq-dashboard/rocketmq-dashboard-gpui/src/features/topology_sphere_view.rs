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

//! The sphere presentation: its nodes, camera controls and shortcuts.

use gpui::{
    Context, InteractiveElement as _, MouseButton, ParentElement as _, SharedString, StatefulInteractiveElement as _,
    Styled as _, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{Disableable as _, IconName, Sizable as _, StyledExt as _};
use rocketmq_dashboard_common::{
    EndpointAvailability, TopologyNodeId,
    topology::sphere::{SphereLabel, SphereTurn},
};

use crate::{
    components::{
        focus_button::focus_button,
        states::{NoticeTone, notice},
        topology_sphere,
    },
    i18n::{LiveTooltip as _, tr},
    theme::{ActivePalette as _, NumericText as _},
};

use super::{Presentation, TopologyView, node_tooltip};

/// The camera shortcuts. The canvas must have the keyboard focus, so that they never take a key
/// from a search field or another page.
pub(super) fn camera_key(key: &str) -> Option<CameraKey> {
    Some(match key {
        "left" => CameraKey::Turn(SphereTurn::Left),
        "right" => CameraKey::Turn(SphereTurn::Right),
        "up" => CameraKey::Turn(SphereTurn::Up),
        "down" => CameraKey::Turn(SphereTurn::Down),
        "pageup" => CameraKey::Zoom(true),
        "pagedown" => CameraKey::Zoom(false),
        "f" => CameraKey::Focus,
        "r" => CameraKey::Reset,
        _ => return None,
    })
}

#[derive(Clone, Copy)]
pub(super) enum CameraKey {
    Turn(SphereTurn),
    Zoom(bool),
    Focus,
    Reset,
}

impl TopologyView {
    pub(super) fn move_camera(&mut self, key: CameraKey, cx: &mut Context<Self>) {
        match key {
            CameraKey::Turn(direction) => self.store.sphere.turn(direction),
            CameraKey::Zoom(increase) => self.zoom(increase, cx),
            CameraKey::Focus => self.store.sphere.focus(),
            CameraKey::Reset => self.store.sphere.reset(),
        }
        cx.notify();
    }

    pub(super) fn render_sphere(&self, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let surface = div()
            .absolute()
            .inset_0()
            .debug_selector(|| "topology-sphere-surface".into());
        let Ok(projection) = &self.store.sphere.projection else {
            return surface;
        };
        let captions = projection.globes.iter().map(|globe| {
            div()
                .absolute()
                .left(px(globe.center[0] - 105.))
                .top(px(globe.center[1] + globe.radius + 6.))
                .w(px(210.))
                .text_center()
                .text_xs()
                .text_color(palette.secondary_text)
                .child(tr(globe.globe.label()))
        });
        // The selected node and its label come last, so that nothing covers them.
        let (marked, others): (Vec<_>, Vec<_>) = projection
            .nodes
            .iter()
            .enumerate()
            .partition(|(_, point)| self.store.selected(&point.placed.node.id));
        let nodes = others.into_iter().chain(marked).map(|(index, point)| {
            let node = &point.placed.node;
            let id = node.id.clone();
            let selected = self.store.selected(&id);
            let diameter = match &id {
                _ if selected => 18.,
                TopologyNodeId::Cluster(_) | TopologyNodeId::Broker(_) => 14.,
                _ => 11.,
            };
            let ring = if selected {
                palette.accent
            } else if node.availability == EndpointAvailability::Unavailable {
                palette.danger.base
            } else {
                palette.panel
            };
            div()
                .id(SharedString::from(format!("topology-sphere:{id:?}")))
                .debug_selector(move || format!("topology-sphere-node-{index}"))
                .absolute()
                .left(px(point.center[0] - diameter / 2.))
                .top(px(point.center[1] - diameter / 2.))
                .size(px(diameter))
                .rounded_full()
                .border_2()
                .border_color(ring)
                .bg(topology_sphere::node_color(&id, cx))
                .when(!point.front, |dot| dot.opacity(0.4))
                .cursor_pointer()
                .hover(|dot| dot.border_color(palette.accent))
                .live_tooltip(node_tooltip(cx.weak_entity(), id.clone(), Presentation::Sphere))
                .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
                .on_click(cx.listener(move |view, _, window, cx| {
                    view.focus_handle.focus(window);
                    view.select(id.clone(), window, cx);
                }))
        });
        let label = |label: &SphereLabel| {
            let selected = self.store.selected(&label.id);
            div()
                .absolute()
                .left(px(label.bounds.x))
                .top(px(label.bounds.y))
                .max_w(px(label.bounds.width))
                .h(px(label.bounds.height))
                .px_1()
                .rounded_sm()
                .bg(palette.panel.opacity(0.88))
                .text_xs()
                .line_height(px(label.bounds.height))
                .overflow_hidden()
                .one_line()
                .text_color(if selected { palette.accent } else { palette.text })
                .when(selected, |label| label.font_semibold())
                .child(label.text.clone())
        };
        // The projection puts the selected label first.
        let (first, rest) = match projection.labels.split_first() {
            Some((first, rest)) if self.store.selected(&first.id) => (Some(first), rest),
            _ => (None, projection.labels.as_slice()),
        };
        surface
            .children(captions)
            .children(rest.iter().map(label))
            .children(nodes)
            .children(first.map(label))
    }

    pub(super) fn render_sphere_controls(&self, cx: &mut Context<Self>) -> gpui::Div {
        const TURNS: [(SphereTurn, IconName, &str); 4] = [
            (SphereTurn::Left, IconName::ArrowLeft, "Rotate left"),
            (SphereTurn::Right, IconName::ArrowRight, "Rotate right"),
            (SphereTurn::Up, IconName::ArrowUp, "Rotate up"),
            (SphereTurn::Down, IconName::ArrowDown, "Rotate down"),
        ];
        let turns = TURNS.into_iter().enumerate().map(|(index, (direction, icon, label))| {
            focus_button(("topology-sphere-turn", index))
                .icon(icon)
                .tooltip(tr(label))
                .small()
                .outline()
                .debug_selector(move || format!("topology-sphere-turn-{index}"))
                .on_click(cx.listener(move |view, _, _, cx| view.move_camera(CameraKey::Turn(direction), cx)))
        });
        div()
            .w_full()
            .min_w_0()
            .px_5()
            .py_3()
            .flex()
            .flex_col()
            .gap_2()
            .border_b_1()
            .border_color(cx.palette().rule)
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_2()
                    .children(turns)
                    .child(
                        focus_button("topology-sphere-focus")
                            .label(tr("Focus selected"))
                            .small()
                            .outline()
                            .disabled(self.store.selection.is_none())
                            .debug_selector(|| "topology-sphere-focus".into())
                            .on_click(cx.listener(|view, _, _, cx| view.move_camera(CameraKey::Focus, cx))),
                    )
                    .child(
                        focus_button("topology-sphere-reset")
                            .label(tr("Reset camera"))
                            .small()
                            .outline()
                            .debug_selector(|| "topology-sphere-reset".into())
                            .on_click(cx.listener(|view, _, _, cx| view.move_camera(CameraKey::Reset, cx))),
                    )
                    .child(
                        div()
                            .flex_1()
                            .min_w(px(260.))
                            .whitespace_normal()
                            .text_xs()
                            .text_color(cx.palette().auxiliary_text)
                            .child(tr(
                                "Drag to rotate. With the focus on the canvas: Alt+arrows rotate, Alt+PageUp or PageDown zooms, Alt+F shows the selected node, Alt+R resets. Dimmed nodes are on the far side.",
                            )),
                    ),
            )
            .children(self.store.sphere.projection.as_ref().err().map(|reason| {
                notice(NoticeTone::Info, tr(reason.message()), cx)
                    .debug_selector(|| "topology-sphere-fallback".into())
            }))
    }
}
