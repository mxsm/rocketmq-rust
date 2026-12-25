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

//! Panels below the topology map.

use gpui::{App, Div, InteractiveElement as _, IntoElement as _, ParentElement as _, Styled as _, div, px};
use gpui_component::StyledExt as _;

use crate::{
    components::{
        figures,
        grid::{self, GridRow},
        states::{NoticeTone, notice},
        status_badge, topology_map,
    },
    features::topology_store::{FactGroup, LostSelection, NodeDetail, SourceRow, TopologyStore, TrafficRow, time},
    i18n::{tr, tr_format},
    theme::{ActivePalette as _, metrics},
};

pub(crate) fn panel(cx: &App) -> Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .flex()
        .flex_col()
        .rounded(metrics::PANEL_RADIUS)
        .border_1()
        .border_color(palette.line)
        .bg(palette.panel)
}

fn quiet(text: impl Into<gpui::SharedString>, cx: &App) -> Div {
    div()
        .w_full()
        .min_w_0()
        .whitespace_normal()
        .text_sm()
        .text_color(cx.palette().secondary_text)
        .child(text.into())
}

/// Tells what happened to a selection that the view no longer shows.
pub(crate) fn lost_selection(lost: &LostSelection, cx: &App) -> Div {
    notice(NoticeTone::Info, lost.message(), cx).debug_selector(|| "topology-selection-lost".to_owned())
}

pub(crate) fn no_selection(cx: &App) -> Div {
    panel(cx).px_5().py_4().child(quiet(
        tr("Select a node to see its observation, its links and its replication evidence."),
        cx,
    ))
}

/// The summary of the selected node. `open` leads to the page of the entity.
pub(crate) fn detail(detail: &NodeDetail, open: impl gpui::IntoElement, cx: &App) -> Div {
    let palette = cx.palette();
    let (state, tone) = topology_map::availability(detail.availability);
    let heading = div()
        .flex_1()
        .min_w(px(280.))
        .flex()
        .items_center()
        .gap_4()
        .child(
            div()
                .size(px(40.))
                .flex_none()
                .flex()
                .items_center()
                .justify_center()
                .rounded(metrics::CONTROL_RADIUS)
                .bg(palette.primary.surface)
                .child(
                    topology_map::node_icon(&detail.id)
                        .size(px(20.))
                        .text_color(palette.accent),
                ),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .child(
                    div()
                        .debug_selector(|| "topology-detail-name".to_owned())
                        .whitespace_normal()
                        .font_semibold()
                        .text_color(palette.heading)
                        .child(detail.name.clone()),
                )
                .child(quiet(detail.subtitle.clone(), cx))
                .child(
                    div()
                        .mt_1()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_x_3()
                        .child(status_badge::dot(state, tone, cx))
                        .child(div().text_xs().text_color(palette.auxiliary_text).child(tr_format!(
                            "Observed %{time}%{stale}",
                            time = time(Some(detail.observed_at_ms)),
                            stale = if detail.stale { tr(" · cached") } else { "" }
                        ))),
                ),
        )
        .child(open);
    let figures = (!detail.figures.is_empty()).then(|| {
        div()
            .flex_1()
            .min_w(px(130. * detail.figures.len().min(3) as f32))
            .child(figures::strip(
                detail
                    .figures
                    .iter()
                    .map(|(label, value)| figures::figure(tr(label), value.clone())),
                cx,
            ))
    });
    panel(cx)
        .debug_selector(|| "topology-detail".to_owned())
        .px_5()
        .py_4()
        .gap_4()
        .child(
            div()
                .w_full()
                .flex()
                .flex_wrap()
                .items_center()
                .gap_5()
                .child(heading)
                .children(figures),
        )
        .children((!detail.groups.is_empty()).then(|| {
            div()
                .w_full()
                .pt_4()
                .border_t_1()
                .border_color(palette.rule)
                .flex()
                .flex_wrap()
                .gap_6()
                .children(detail.groups.iter().map(|group| fact_group(group, cx)))
        }))
}

fn fact_group(group: &FactGroup, cx: &App) -> Div {
    div()
        .flex_1()
        .min_w(px(270.))
        .flex()
        .flex_col()
        .gap_2()
        .child(
            div()
                .font_medium()
                .text_sm()
                .text_color(cx.palette().heading)
                .child(tr(group.title)),
        )
        .children(group.observed.map(|observed| {
            div()
                .text_xs()
                .text_color(if group.stale {
                    cx.palette().warning.base
                } else {
                    cx.palette().auxiliary_text
                })
                .child(tr_format!(
                    "Observed %{time}%{stale}",
                    time = time(Some(observed)),
                    stale = if group.stale { tr(" · cached") } else { "" }
                ))
        }))
        .children(
            group
                .facts
                .iter()
                .map(|(label, value)| figures::fact(tr(label), value.clone(), cx)),
        )
        .children(group.note.map(|note| quiet(tr(note), cx)))
}

fn table_panel(title: &'static str, description: &'static str, cx: &App) -> Div {
    panel(cx).px_5().py_4().gap_3().child(
        div()
            .child(div().font_semibold().text_color(cx.palette().heading).child(tr(title)))
            .child(quiet(tr(description), cx)),
    )
}

/// The layers of the last read. One failed layer does not hide the others.
pub(crate) fn sources(store: &TopologyStore, cx: &App) -> Div {
    let row = |row: &SourceRow| GridRow {
        cells: vec![
            tr(row.source.label()).into(),
            status_badge::dot(row.state.clone(), row.tone, cx)
                .into_any_element()
                .into(),
            row.records.clone().into(),
            row.nodes.clone().into(),
            row.edges.clone().into(),
            row.observed.clone().into(),
        ],
        note: None,
    };
    table_panel(
        "Sources and observation times",
        "Every layer is read on its own for the whole environment. The Cluster filter does not change these totals.",
        cx,
    )
    .child(grid::render(
        "topology-sources",
        &[
            grid::flexible("Layer"),
            grid::text("State", 190.),
            grid::number("Records", 80.),
            grid::number("Nodes", 70.),
            grid::number("Links", 70.),
            grid::number("Observed at", 210.),
        ],
        store.sources.iter().map(row),
        None,
        cx,
    ))
    .children(store.changes.iter().map(|line| quiet(line.clone(), cx).text_xs()))
}

/// The first rows, or all of them.
pub(crate) const TRAFFIC_ROWS: usize = 10;

pub(crate) fn traffic(store: &TopologyStore, all: bool, toggle: Option<impl gpui::IntoElement>, cx: &App) -> Div {
    let body = table_panel(
        "Observed traffic",
        "Rates in messages per second and backlog in messages, for the whole environment.",
        cx,
    );
    if store.traffic.is_empty() {
        return body.child(quiet(tr("No traffic was observed."), cx));
    }
    let row = |row: &TrafficRow| GridRow {
        cells: vec![
            tr(row.kind).into(),
            row.name.clone().into(),
            row.scope.clone().into(),
            row.produce.clone().into(),
            row.consume.clone().into(),
            row.backlog.clone().into(),
        ],
        note: row.stale.then(|| tr("This value is from an earlier read.").into()),
    };
    let limit = if all { usize::MAX } else { TRAFFIC_ROWS };
    body.child(grid::render(
        "topology-traffic",
        &[
            grid::text("Kind", 80.),
            grid::flexible("Name"),
            grid::text("Cluster", 130.),
            grid::number("Produce TPS", 100.),
            grid::number("Consume TPS", 100.),
            grid::number("Backlog", 110.),
        ],
        store.traffic.iter().take(limit).map(row),
        None,
        cx,
    ))
    .children((store.traffic_total > store.traffic.len()).then(|| {
        quiet(
            tr_format!(
                "The first %{shown} of %{total} entries with traffic.",
                shown = store.traffic.len(),
                total = store.traffic_total
            ),
            cx,
        )
    }))
    .children(toggle.map(|toggle| div().child(toggle)))
}
