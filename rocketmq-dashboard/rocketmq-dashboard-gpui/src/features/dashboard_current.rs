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
//! What the cluster does now: key figures, Broker throughput and the sampled Topics.

use gpui::{Hsla, SharedString, relative};
use gpui_component::{
    Sizable as _,
    button::ButtonVariants as _,
    tab::{Tab, TabBar},
};
use rocketmq_dashboard_common::{BrokerCurrentMetric, TopicCurrentLoad, TopicCurrentStage};

use super::*;
use crate::{
    components::{
        figures::{grouped, rate},
        grid::{self, GridRow},
    },
    infrastructure::history_health::CollectionStatus,
    route::{BrokerTab, RouteKey, TopicTab},
    theme::{ActivePalette as _, NumericText as _, metrics},
};

/// Brokers in the throughput chart.
const CHART_BROKERS: usize = 6;
/// Rows of a table before it is expanded.
const FIRST_ROWS: usize = 5;
/// Rows of an expanded table. The service samples no more Topics than this.
const ALL_ROWS: usize = 20;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum CurrentTab {
    #[default]
    Topics,
    Brokers,
}

const TABS: [(CurrentTab, &str, &str); 2] = [
    (CurrentTab::Topics, "Topics", "dashboard-tab-topics"),
    (CurrentTab::Brokers, "Brokers", "dashboard-tab-brokers"),
];

impl DashboardView {
    /// The refresh action and the time of the values. The shell shows them next to the page title.
    pub(crate) fn render_header_actions(&self, cx: &mut Context<Self>) -> gpui::Div {
        let store = &self.store;
        let loading = is_loading(&store.overview.state)
            || is_loading(&store.topic_current.state)
            || is_loading(&store.broker_current.state);
        // The oldest time, because it is true for every value on the page.
        let updated = [
            store.overview.last_updated_epoch_ms(),
            store.topic_current.last_updated_epoch_ms(),
            store.broker_current.last_updated_epoch_ms(),
        ]
        .into_iter()
        .flatten()
        .min()
        .and_then(|time| chrono::DateTime::from_timestamp_millis(i64::try_from(time).ok()?));
        div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_3()
            .children(updated.map(|time| {
                div()
                    .debug_selector(|| "dashboard-updated".to_owned())
                    .text_sm()
                    .text_color(cx.palette().auxiliary_text)
                    .child(tr_format!("Updated %{time} UTC", time = time.format("%H:%M:%S")))
            }))
            .child(
                Button::new("refresh-dashboard")
                    .debug_selector(|| "refresh-dashboard".to_owned())
                    .label(tr("Refresh"))
                    .outline()
                    .loading(loading)
                    .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
            )
    }

    /// The four key figures. A figure that was not observed is never shown as zero.
    pub(super) fn render_overview(&self, layout: DashboardLayout, cx: &mut Context<Self>) -> gpui::Div {
        let min_width = match layout {
            DashboardLayout::Wide { .. } => px(160.),
            DashboardLayout::Compact { .. } => px(270.),
        };
        let slot = &self.store.overview;
        let load = slot.state.value();
        let waiting = load.is_none() && matches!(slot.state, Loadable::Idle | Loadable::InitialLoading);
        let shown = |value: Option<Observed<String>>| match value {
            Some(Observed::Observed(value)) => value,
            None if waiting => "…".to_owned(),
            _ => tr("Unknown").to_owned(),
        };
        let count = |value: fn(&rocketmq_dashboard_common::DashboardOverview) -> Observed<u64>| {
            shown(load.map(|load| value(&load.overview).map(grouped)))
        };
        let cards = [
            (MetricArt::Broker, "Brokers", count(|overview| overview.broker_count)),
            (MetricArt::Topic, "Topics", count(|overview| overview.topic_count)),
            (
                MetricArt::Consumer,
                "Consumer groups",
                count(|overview| overview.consumer_group_count),
            ),
            (
                MetricArt::Backlog,
                "Message backlog",
                shown(load.map(|load| load.overview.consumer_backlog.map(grouped))),
            ),
        ];
        let actions = load
            .map(|load| dashboard_actions(&load.overview))
            .unwrap_or_default()
            .into_iter()
            .enumerate()
            .map(|(index, action)| {
                let label = match action {
                    DashboardAction::OpenOperations => tr("Open Operations"),
                    DashboardAction::OpenBrokers => tr("Open Brokers"),
                };
                Button::new(("dashboard-action", index))
                    .label(label)
                    .small()
                    .outline()
                    .on_click(cx.listener(move |view, _, _, cx| view.emit_action(action.clone(), cx)))
            })
            .collect::<Vec<_>>();
        div()
            .flex()
            .flex_col()
            .gap_3()
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_3()
                    .when(matches!(slot.state, Loadable::Refreshing(_)), |row| {
                        row.debug_selector(|| "dashboard-overview-refreshing".to_owned())
                    })
                    .children(
                        cards
                            .into_iter()
                            .map(|(art, label, value)| metric_card::render(art, tr(label), value, min_width, cx)),
                    ),
            )
            .when_some(load.filter(|load| load.has_warning()), |column, load| {
                column.child(states::notice(
                    states::NoticeTone::Warning,
                    tr_format!(
                        "Partial data — %{count} overview observations are unavailable.",
                        count = load.failed_resources
                    ),
                    cx,
                ))
            })
            .children(failure(
                "dashboard-overview",
                tr("Overview"),
                slot,
                cx.listener(|view, _, _, cx| view.refresh_overview(cx)),
                cx,
            ))
            .when(!actions.is_empty(), |column| {
                column.child(div().flex().flex_wrap().gap_2().children(actions))
            })
    }

    /// Compares the current rates of the busiest Brokers.
    pub(super) fn render_throughput(&self, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let slot = &self.store.broker_current;
        let brokers = slot.state.value().map_or(&[][..], Vec::as_slice);
        let now = chrono::Utc::now().timestamp_millis().max(0) as u64;
        let collection_off = self
            .store
            .health
            .state
            .value()
            .is_some_and(|health| health.status(now) == CollectionStatus::Disabled);
        let peak = brokers
            .iter()
            .flat_map(|broker| [broker.produce_tps, broker.consume_tps])
            .filter_map(observed)
            .fold(0., f64::max);
        let legend = |label: &'static str, color: Hsla| {
            div()
                .w(RATE_WIDTH)
                .flex_none()
                .flex()
                .items_center()
                .justify_end()
                .gap(px(6.))
                .child(div().size(px(8.)).flex_none().rounded_full().bg(color))
                .child(tr(label))
        };
        let row = || div().w_full().min_w_0().flex().items_center().gap_4();
        let rows = brokers.iter().take(CHART_BROKERS).enumerate().map(|(index, broker)| {
            row()
                .debug_selector(move || format!("dashboard-throughput-{index}"))
                .child(
                    div()
                        .w(NODE_WIDTH)
                        .flex_none()
                        .min_w_0()
                        .child(one_line(broker.identity.broker_name.clone()).text_color(palette.text))
                        .child(
                            one_line(node_scope(broker))
                                .text_xs()
                                .text_color(palette.auxiliary_text),
                        ),
                )
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .flex()
                        .flex_col()
                        .gap(px(4.))
                        .child(bar(broker.produce_tps, peak, palette.produce, palette.line))
                        .child(bar(broker.consume_tps, peak, palette.consume, palette.line)),
                )
                .children([broker.produce_tps, broker.consume_tps].map(|value| {
                    div()
                        .w(RATE_WIDTH)
                        .flex_none()
                        .text_right()
                        .numeric()
                        .text_color(palette.text)
                        .child(observed_rate(value))
                }))
        });
        let hidden = brokers.len().saturating_sub(CHART_BROKERS);
        panel(cx)
            .debug_selector(|| "dashboard-throughput".to_owned())
            .child(panel_header(
                div()
                    .text_size(PANEL_TITLE)
                    .font_semibold()
                    .text_color(palette.heading)
                    .child(tr("Current Broker throughput")),
                div()
                    .when(collection_off, |end| {
                        end.child(
                            div()
                                .text_sm()
                                .text_color(palette.auxiliary_text)
                                .child(tr("History collection is off")),
                        )
                        .child(
                            Button::new("dashboard-collection-settings")
                                .debug_selector(|| "dashboard-collection-settings".to_owned())
                                .label(tr("Collection settings"))
                                .small()
                                .outline()
                                .on_click(cx.listener(|_, _, _, cx| {
                                    cx.emit(DashboardIntent::Navigate(AppRoute::OpsSettings));
                                })),
                        )
                    })
                    .when(matches!(slot.state, Loadable::Refreshing(_)), |end| {
                        end.debug_selector(|| "dashboard-broker-current-refreshing".to_owned())
                    }),
            ))
            .child(
                div()
                    .px_5()
                    .pb_4()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .text_sm()
                    .children(failure(
                        "dashboard-broker-current",
                        tr("Current Broker throughput"),
                        slot,
                        cx.listener(|view, _, _, cx| view.refresh_broker_current(cx)),
                        cx,
                    ))
                    .children(waiting_text(&slot.state, tr("No Broker is registered."), cx))
                    .when(!brokers.is_empty(), |body| {
                        body.child(
                            row()
                                .text_xs()
                                .text_color(palette.secondary_text)
                                .child(div().w(NODE_WIDTH).flex_none().child(tr("Broker node")))
                                .child(div().flex_1())
                                .child(legend("Produce TPS", palette.produce))
                                .child(legend("Consume TPS", palette.consume)),
                        )
                        .children(rows)
                    })
                    .when(hidden > 0, |body| {
                        body.child(div().text_xs().text_color(palette.auxiliary_text).child(tr_format!(
                            "Only the busiest Brokers are shown. Others: %{count}",
                            count = hidden
                        )))
                    }),
            )
    }

    /// Shows the sampled Topics or the Brokers, five rows first.
    pub(super) fn render_resources(&self, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let topics = self.store.topic_current.state.value();
        let brokers = self.store.broker_current.state.value().map(Vec::len);
        let (total, note, route) = match self.current_tab {
            CurrentTab::Topics => (
                topics.map_or(0, |load| load.items.len()),
                topics.map(|load| {
                    tr_format!(
                        "Sampled Topics: %{count} of %{total}",
                        count = load.items.len(),
                        total = load.application_topics
                    )
                }),
                AppRoute::Topics,
            ),
            CurrentTab::Brokers => (
                brokers.unwrap_or_default(),
                brokers.map(|count| tr_format!("Brokers: %{count}", count = count)),
                AppRoute::Brokers,
            ),
        };
        let shown = if self.show_all_rows { ALL_ROWS } else { FIRST_ROWS };
        let refreshing = match self.current_tab {
            CurrentTab::Topics => matches!(self.store.topic_current.state, Loadable::Refreshing(_)),
            CurrentTab::Brokers => false,
        };
        panel(cx)
            .debug_selector(|| "dashboard-resources".to_owned())
            .child(
                panel_header(
                    div().child(
                        TabBar::new("dashboard-current-tabs")
                            .underline()
                            .selected_index(
                                TABS.iter()
                                    .position(|(tab, ..)| *tab == self.current_tab)
                                    .unwrap_or_default(),
                            )
                            .children(TABS.map(|(_, label, id)| {
                                Tab::new().label(tr(label)).debug_selector(move || id.to_owned())
                            }))
                            .on_click(cx.listener(|view, index: &usize, _, cx| {
                                if let Some((tab, ..)) = TABS.get(*index) {
                                    view.current_tab = *tab;
                                    view.show_all_rows = false;
                                    cx.notify();
                                }
                            })),
                    ),
                    div()
                        .children(note.map(|note| div().text_sm().text_color(palette.auxiliary_text).child(note)))
                        .child(
                            Button::new("dashboard-view-all")
                                .debug_selector(|| "dashboard-view-all".to_owned())
                                .label(tr("View all"))
                                .small()
                                .outline()
                                .on_click(cx.listener(move |_, _, _, cx| {
                                    cx.emit(DashboardIntent::Navigate(route.clone()));
                                })),
                        )
                        .when(refreshing, |end| {
                            end.debug_selector(|| "dashboard-topic-current-refreshing".to_owned())
                        }),
                )
                .border_b_1()
                .border_color(palette.rule),
            )
            .child(match self.current_tab {
                CurrentTab::Topics => self.render_topics(shown, cx),
                CurrentTab::Brokers => self.render_brokers(shown, cx),
            })
            .when(total > FIRST_ROWS, |panel| {
                panel.child(
                    div().px_5().pb_4().child(
                        Button::new("dashboard-more-rows")
                            .debug_selector(|| "dashboard-more-rows".to_owned())
                            .label(if self.show_all_rows {
                                tr("Show fewer").to_owned()
                            } else {
                                tr_format!("Show %{count} rows", count = total.min(ALL_ROWS))
                            })
                            .small()
                            .ghost()
                            .on_click(cx.listener(|view, _, _, cx| {
                                view.show_all_rows = !view.show_all_rows;
                                cx.notify();
                            })),
                    ),
                )
            })
    }

    fn render_topics(&self, shown: usize, cx: &mut Context<Self>) -> gpui::Div {
        let slot = &self.store.topic_current;
        let load = slot.state.value();
        let items = load.map_or(&[][..], |load| load.items.as_slice());
        let rows = items
            .iter()
            .take(shown)
            .enumerate()
            .map(|(index, item)| {
                let topic = item.topic.clone();
                GridRow {
                    cells: vec![
                        one_line(item.topic.clone()).into_any_element().into(),
                        match item.total_messages {
                            Observed::Observed(value) => grouped(value),
                            Observed::Unknown => tr("Unknown").to_owned(),
                        }
                        .into(),
                        observed_rate(item.produce_tps).into(),
                        observed_rate(item.consume_tps).into(),
                        Button::new(("dashboard-open-topic", index))
                            .debug_selector(move || format!("dashboard-open-topic-{index}"))
                            .label(tr("Open"))
                            .small()
                            .outline()
                            .on_click(cx.listener(move |_, _, _, cx| {
                                if let Ok(topic) = RouteKey::parse(&topic) {
                                    let tab = TopicTab::Overview;
                                    cx.emit(DashboardIntent::Navigate(AppRoute::TopicDetail { topic, tab }));
                                }
                            }))
                            .into_any_element()
                            .into(),
                    ],
                    note: load.and_then(|load| topic_failures(load, &item.topic)),
                }
            })
            .collect::<Vec<_>>();
        let coverage = load.filter(|load| load.failed_topics > 0 || load.omitted_topics > 0);
        table_body()
            .children(failure(
                "dashboard-topic-current",
                tr("Topics"),
                slot,
                cx.listener(|view, _, _, cx| view.refresh_topic_current(cx)),
                cx,
            ))
            .children(waiting_text(&slot.state, tr("No application Topics are registered."), cx))
            .when(load.is_some_and(|load| load.items.is_empty()), |body| {
                body.child(quiet(tr("No application Topics are registered."), cx))
            })
            .when(!rows.is_empty(), |body| {
                body.child(grid::render(
                    "dashboard-topics",
                    &[
                        grid::flexible("Topic"),
                        grid::number("Stored messages", 130.),
                        grid::number("Produce TPS", 100.),
                        grid::number("Consume TPS", 100.),
                        grid::text("", 60.),
                    ],
                    rows,
                    None,
                    cx,
                ))
            })
            .children(coverage.map(|load| {
                div()
                    .debug_selector(|| "dashboard-topic-coverage".to_owned())
                    .text_xs()
                    .text_color(cx.palette().secondary_text)
                    .child(tr_format!(
                        "Partial ranking: %{incomplete} candidate Topics incomplete; %{outside} application Topics outside the 200-candidate window. Up to 20 are sampled.",
                        incomplete = load.failed_topics,
                        outside = load.omitted_topics,
                    ))
            }))
    }

    fn render_brokers(&self, shown: usize, cx: &mut Context<Self>) -> gpui::Div {
        let slot = &self.store.broker_current;
        let brokers = slot.state.value().map_or(&[][..], Vec::as_slice);
        let rows = brokers
            .iter()
            .take(shown)
            .enumerate()
            .map(|(index, broker)| {
                let address = broker.identity.address.clone();
                GridRow {
                    cells: vec![
                        one_line(broker.identity.broker_name.clone()).into_any_element().into(),
                        one_line(node_scope(broker)).into_any_element().into(),
                        observed_rate(broker.produce_tps).into(),
                        observed_rate(broker.consume_tps).into(),
                        Button::new(("dashboard-open-broker", index))
                            .debug_selector(move || format!("dashboard-open-broker-{index}"))
                            .label(tr("Open"))
                            .small()
                            .outline()
                            .on_click(cx.listener(move |_, _, _, cx| {
                                if let Ok(broker) = RouteKey::parse(&address) {
                                    let tab = BrokerTab::Overview;
                                    cx.emit(DashboardIntent::Navigate(AppRoute::BrokerDetail { broker, tab }));
                                }
                            }))
                            .into_any_element()
                            .into(),
                    ],
                    note: None,
                }
            })
            .collect::<Vec<_>>();
        table_body()
            .children(waiting_text(&slot.state, tr("No Broker is registered."), cx))
            .when(!rows.is_empty(), |body| {
                body.child(grid::render(
                    "dashboard-brokers",
                    &[
                        grid::flexible("Broker"),
                        grid::text("Cluster", 200.),
                        grid::number("Produce TPS", 100.),
                        grid::number("Consume TPS", 100.),
                        grid::text("", 60.),
                    ],
                    rows,
                    None,
                    cx,
                ))
            })
    }
}

const PANEL_TITLE: gpui::Pixels = px(15.);
const NODE_WIDTH: gpui::Pixels = px(150.);
const RATE_WIDTH: gpui::Pixels = px(96.);

fn is_loading<T>(state: &Loadable<T>) -> bool {
    matches!(state, Loadable::InitialLoading | Loadable::Refreshing(_))
}

fn panel(cx: &gpui::App) -> gpui::Div {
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

fn panel_header(start: gpui::Div, end: gpui::Div) -> gpui::Div {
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
        .child(start)
        .child(end.flex().flex_wrap().items_center().gap_3())
}

fn table_body() -> gpui::Div {
    div().px_5().py_4().flex().flex_col().gap_3()
}

fn quiet(text: impl Into<SharedString>, cx: &gpui::App) -> gpui::Div {
    div()
        .py_2()
        .text_sm()
        .text_color(cx.palette().secondary_text)
        .child(text.into())
}

/// Text in place of rows that are not there yet.
fn waiting_text<T>(state: &Loadable<T>, empty: &str, cx: &gpui::App) -> Option<gpui::Div> {
    match state {
        Loadable::Idle | Loadable::InitialLoading => Some(quiet(tr("Loading…"), cx)),
        Loadable::Empty => Some(quiet(empty.to_owned(), cx)),
        _ => None,
    }
}

/// A failed read with its own retry. Values of an earlier read stay on the page with their time.
fn failure<T>(
    id: &'static str,
    title: &str,
    slot: &ResourceSlot<T>,
    retry: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
    cx: &gpui::App,
) -> Option<gpui::Div> {
    let Loadable::Failed { previous, error } = &slot.state else {
        return None;
    };
    if previous.is_some() {
        return states::resource_status(id, title, &slot.state, slot.last_updated_epoch_ms(), retry, cx);
    }
    Some(
        states::notice(
            states::NoticeTone::Danger,
            tr_format!("%{title}: %{error}", title = title, error = error.localized_summary()),
            cx,
        )
        .debug_selector(move || format!("{id}-error"))
        .child(
            Button::new(SharedString::from(format!("retry-{id}")))
                .debug_selector(move || format!("retry-{id}"))
                .label(tr("Retry"))
                .outline()
                .small()
                .on_click(retry),
        ),
    )
}

/// One line with an ellipsis. A line that cannot wrap keeps the width of its first layout, so the
/// text system would never shorten it.
fn one_line(text: impl Into<SharedString>) -> gpui::Div {
    div()
        .w_full()
        .min_w_0()
        .overflow_hidden()
        .whitespace_normal()
        .text_ellipsis()
        .line_clamp(1)
        .child(text.into())
}

/// Tells Brokers with the same name apart. The ID does not prove the role of the node.
fn node_scope(broker: &BrokerCurrentMetric) -> String {
    tr_format!(
        "%{cluster} · ID %{id}",
        cluster = broker.identity.cluster,
        id = broker.identity.broker_id
    )
}

fn observed(value: Observed<f64>) -> Option<f64> {
    match value {
        Observed::Observed(value) if value.is_finite() => Some(value),
        _ => None,
    }
}

fn observed_rate(value: Observed<f64>) -> String {
    observed(value).map_or_else(|| tr("Unknown").to_owned(), rate)
}

/// A value in relation to the highest rate. An unknown rate has no track, so it differs from zero.
fn bar(value: Observed<f64>, peak: f64, color: Hsla, track: Hsla) -> gpui::Div {
    let track_bar = div().w_full().h(px(6.)).rounded_full().overflow_hidden();
    match observed(value) {
        None => track_bar,
        Some(value) => {
            let share = if peak > 0. { (value / peak).clamp(0., 1.) } else { 0. };
            track_bar
                .bg(track)
                .child(div().h_full().w(relative(share as f32)).rounded_full().bg(color))
        }
    }
}

fn topic_failures(load: &TopicCurrentLoad, topic: &str) -> Option<SharedString> {
    let text = load
        .failures
        .iter()
        .filter(|failure| failure.topic == topic)
        .map(|failure| {
            let stage = match failure.stage {
                TopicCurrentStage::Rates => tr("Rates"),
                TopicCurrentStage::Offsets => tr("Offsets"),
            };
            tr_format!(
                "%{stage}: %{count} target observations unavailable",
                stage = stage,
                count = failure.failed_targets
            )
        })
        .collect::<Vec<_>>()
        .join(" · ");
    (!text.is_empty()).then(|| text.into())
}
