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
    Context, InteractiveElement as _, KeyDownEvent, ParentElement as _, SharedString, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _, Sizable as _,
    button::{Button, ButtonVariants as _},
};
use rocketmq_dashboard_common::topology::sphere::SphereTurn;

use crate::{
    components::states::{NoticeTone, notice},
    i18n::{LiveTooltip as _, tr},
    theme::ActivePalette as _,
};

use super::{Presentation, TopologyView, node_tooltip};

impl TopologyView {
    pub(super) fn sphere_key(&mut self, event: &KeyDownEvent, _: &mut Window, cx: &mut Context<Self>) {
        if self.presentation != Presentation::Sphere || !event.keystroke.modifiers.alt {
            return;
        }
        match event.keystroke.key.as_str() {
            "left" => self.store.sphere.turn(SphereTurn::Left),
            "right" => self.store.sphere.turn(SphereTurn::Right),
            "up" => self.store.sphere.turn(SphereTurn::Up),
            "down" => self.store.sphere.turn(SphereTurn::Down),
            "pageup" => self.zoom(true, cx),
            "pagedown" => self.zoom(false, cx),
            "f" => self.store.sphere.focus(),
            "r" => self.store.sphere.reset(),
            _ => return,
        }
        cx.stop_propagation();
        cx.notify();
    }
    pub(super) fn render_sphere(&self, cx: &mut Context<Self>) -> gpui::Div {
        let mut surface = div()
            .absolute()
            .left_0()
            .right_0()
            .top_0()
            .bottom_0()
            .debug_selector(|| "topology-sphere-surface".into());
        let Ok(projection) = &self.store.sphere.projection else {
            return surface;
        };
        for globe in &projection.globes {
            surface = surface.child(
                div()
                    .absolute()
                    .left(px(globe.center[0] - 105.))
                    .top(px(globe.center[1] + globe.radius + 6.))
                    .w(px(210.))
                    .text_center()
                    .text_xs()
                    .text_color(cx.theme().muted_foreground)
                    .child(tr(globe.globe.label())),
            );
        }
        for label in &projection.labels {
            surface = surface.child(
                div()
                    .absolute()
                    .left(px(label.bounds.x))
                    .top(px(label.bounds.y))
                    .w(px(label.bounds.width))
                    .h(px(label.bounds.height))
                    .text_xs()
                    .overflow_hidden()
                    .truncate()
                    .child(label.text.clone()),
            );
        }
        for (index, point) in projection.nodes.iter().enumerate() {
            let id = point.placed.node.id.clone();
            let selected = self
                .store
                .selection
                .as_ref()
                .is_some_and(|selection| selection.node == id);
            let diameter = if selected { 18. } else { 12. };
            surface = surface.child(
                div()
                    .absolute()
                    .left(px(point.center[0] - diameter / 2.))
                    .top(px(point.center[1] - diameter / 2.))
                    .child(
                        Button::new(SharedString::from(format!("topology-sphere:{id:?}")))
                            .label("●")
                            .compact()
                            .outline()
                            .when(selected, |button| button.primary())
                            .w(px(diameter))
                            .h(px(diameter))
                            .p_0()
                            .rounded_full()
                            .when(!point.front, |button| button.opacity(0.45))
                            .live_tooltip(node_tooltip(cx.weak_entity(), id.clone(), Presentation::Sphere))
                            .debug_selector(move || format!("topology-sphere-node-{index}"))
                            .on_click(cx.listener(move |view, _, window, cx| view.select(id.clone(), window, cx))),
                    ),
            );
        }
        surface
    }

    pub(super) fn render_sphere_controls(&self, cx: &mut Context<Self>) -> gpui::Div {
        const TURNS: [(SphereTurn, &str); 4] = [
            (SphereTurn::Left, "Rotate left"),
            (SphereTurn::Right, "Rotate right"),
            (SphereTurn::Up, "Rotate up"),
            (SphereTurn::Down, "Rotate down"),
        ];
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
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .children(TURNS.into_iter().enumerate().map(|(index, (direction, label))| {
                        Button::new(("topology-sphere-turn", index))
                            .label(tr(label))
                            .small()
                            .outline()
                            .debug_selector(move || format!("topology-sphere-turn-{index}"))
                            .on_click(cx.listener(move |view, _, _, cx| {
                                view.store.sphere.turn(direction);
                                cx.notify();
                            }))
                    }))
                    .child(
                        Button::new("topology-sphere-focus")
                            .label(tr("Focus selected"))
                            .small()
                            .outline()
                            .disabled(self.store.selection.is_none())
                            .debug_selector(|| "topology-sphere-focus".into())
                            .on_click(cx.listener(|view, _, _, cx| {
                                view.store.sphere.focus();
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("topology-sphere-reset")
                            .label(tr("Reset camera"))
                            .small()
                            .outline()
                            .debug_selector(|| "topology-sphere-reset".into())
                            .on_click(cx.listener(|view, _, _, cx| {
                                view.store.sphere.reset();
                                cx.notify();
                            })),
                    ),
            )
            .child(
                div()
                    .whitespace_normal()
                    .text_xs()
                    .text_color(cx.palette().auxiliary_text)
                    .child(tr(
                        "Static native projection · Dimmed nodes indicate the far side · Up to 32 labels. Keyboard: Alt+arrows rotate, Alt+PageUp/PageDown zoom, Alt+F focuses selection, Alt+R resets. Node search and the list share selection.",
                    )),
            )
            .children(self.store.sphere.projection.as_ref().err().map(|reason| {
                notice(NoticeTone::Info, tr(reason.message()), cx)
                    .debug_selector(|| "topology-sphere-fallback".into())
            }))
    }
}
