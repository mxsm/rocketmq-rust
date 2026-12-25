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
//! The consumer groups with the largest backlog, from the same read as the total backlog.

use gpui::{MouseButton, StatefulInteractiveElement as _, relative};
use gpui_component::Sizable as _;

use super::{
    current::{one_line, panel, panel_header, quiet},
    *,
};
use crate::{
    components::figures::grouped,
    components::focus_button::focus_button,
    infrastructure::admin_provider::RankedGroup,
    route::{ConsumerTab, RouteKey},
    theme::{ActivePalette as _, NumericText as _, metrics},
};

impl DashboardView {
    pub(super) fn render_ranking(&self, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let slot = &self.store.overview;
        let load = slot.state.value();
        let ranking = load.and_then(|load| load.backlog_ranking.as_ref());
        let note = |text: String| div().text_xs().text_color(palette.auxiliary_text).child(text);
        let body = div().px_3().py_3().flex().flex_col().gap_1();
        let body = match ranking {
            Some(ranking) => {
                let peak = ranking.groups.first().map_or(1, |group| group.backlog);
                let empty = match (ranking.discovery_complete, ranking.unknown_groups) {
                    (true, 0) => tr("No group has a backlog."),
                    _ => tr("No known group has a backlog."),
                };
                body.children(
                    ranking
                        .groups
                        .iter()
                        .enumerate()
                        .map(|(index, group)| self.render_ranked_group(index, group, peak, cx)),
                )
                .when(ranking.groups.is_empty(), |body| {
                    body.child(quiet(empty, cx).px_2())
                })
                .child(
                    div()
                        .px_2()
                        .pt_1()
                        .flex()
                        .flex_col()
                        .gap_1()
                        .when(!ranking.discovery_complete, |notes| {
                            notes.child(
                                note(
                                    tr("Not every Broker listed its groups, so groups or parts of their backlog can be missing.")
                                        .to_owned(),
                                )
                                .debug_selector(|| "dashboard-ranking-incomplete".to_owned())
                                .text_color(palette.warning.base),
                            )
                        })
                        .when(ranking.unknown_groups > 0, |notes| {
                            notes.child(
                                note(tr_format!(
                                    "Groups with an unknown backlog, not ranked: %{count}",
                                    count = ranking.unknown_groups
                                ))
                                .debug_selector(|| "dashboard-ranking-unknown".to_owned())
                                .text_color(palette.warning.base),
                            )
                        })
                        .children(
                            slot.last_updated_epoch_ms()
                                .map(|time| note(super::history::format_timestamp(time, "%H:%M:%S UTC"))),
                        ),
                )
            }
            None if load.is_some() => body.child(
                quiet(tr("The backlog of the groups could not be read."), cx)
                    .debug_selector(|| "dashboard-ranking-failed".to_owned())
                    .px_2(),
            ),
            // The failure and its retry are below the key figures, because one read serves both.
            None if matches!(slot.state, Loadable::Failed { .. }) => body.child(quiet(tr("Unknown"), cx).px_2()),
            None => body.child(quiet(tr("Loading…"), cx).px_2()),
        };
        panel(cx)
            .debug_selector(|| "dashboard-ranking".to_owned())
            .child(
                panel_header(
                    div()
                        .text_size(px(15.))
                        .font_semibold()
                        .text_color(palette.heading)
                        .child(tr("Largest backlogs")),
                    div().child(
                        focus_button("dashboard-ranking-all")
                            .debug_selector(|| "dashboard-ranking-all".to_owned())
                            .label(tr("View all"))
                            .small()
                            .outline()
                            .on_click(cx.listener(|_, _, _, cx| {
                                cx.emit(DashboardIntent::Navigate(AppRoute::Consumers));
                            })),
                    ),
                )
                .border_b_1()
                .border_color(palette.rule),
            )
            .child(body)
    }

    /// One row that opens the consumer progress of the group.
    fn render_ranked_group(
        &self,
        index: usize,
        group: &RankedGroup,
        peak: i64,
        cx: &mut Context<Self>,
    ) -> gpui::Stateful<gpui::Div> {
        let palette = cx.palette();
        let share = (group.backlog as f64 / peak.max(1) as f64).clamp(0.01, 1.) as f32;
        let name = group.group.clone();
        div()
            .id(("dashboard-ranked-group", index))
            .debug_selector(move || format!("dashboard-ranked-group-{index}"))
            .tab_index(0)
            .w_full()
            .min_w_0()
            .px_2()
            .py(px(7.))
            .flex()
            .flex_col()
            .gap(px(6.))
            .rounded(metrics::CONTROL_RADIUS)
            .border_1()
            .border_color(gpui::transparent_black())
            .focus(|row| row.border_color(palette.focus_ring))
            .hover(|row| row.bg(palette.hover))
            .on_mouse_down(MouseButton::Left, |_, window, _| window.prevent_default())
            .cursor_pointer()
            .on_click(cx.listener(move |_, _, _, cx| {
                if let Ok(group) = RouteKey::parse(&name) {
                    let tab = ConsumerTab::Progress;
                    cx.emit(DashboardIntent::Navigate(AppRoute::ConsumerDetail { group, tab }));
                }
            }))
            .child(
                div()
                    .w_full()
                    .flex()
                    .items_center()
                    .gap_2()
                    .text_sm()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .text_color(palette.text)
                            .child(one_line(group.group.clone())),
                    )
                    .when(group.system, |line| {
                        line.child(
                            div()
                                .flex_none()
                                .text_xs()
                                .text_color(palette.auxiliary_text)
                                .child(tr("System")),
                        )
                    })
                    .child(
                        div()
                            .flex_none()
                            .font_semibold()
                            .numeric()
                            .text_color(palette.heading)
                            .child(grouped(group.backlog)),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .h(px(6.))
                    .rounded_full()
                    .overflow_hidden()
                    .bg(palette.line)
                    .child(div().h_full().w(relative(share)).rounded_full().bg(palette.backlog)),
            )
    }
}
