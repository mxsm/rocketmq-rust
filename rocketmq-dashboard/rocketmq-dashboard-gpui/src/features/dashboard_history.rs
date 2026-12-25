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

//! The main panel: the current Broker rates and the collected history of one UTC day.

use std::{cell::Cell, rc::Rc, sync::Arc};

use gpui::{FocusHandle, SharedString, StatefulInteractiveElement as _};
use gpui_component::{IconName, Sizable as _, button::ButtonVariants as _, select::SelectItem, tab::TabBar};
use rocketmq_dashboard_common::{HistoryMetricKind, HistoryPoint};

use super::{
    current::{failure, is_loading, panel, panel_header, quiet},
    *,
};
use crate::{
    components::{
        figures::{grouped, rate},
        focus_button::{focus_button, focus_tab},
        grid::{self, GridRow},
        trend::{self, Chart, PlotArea, Sample, Series},
    },
    infrastructure::history_health::{CollectionStatus, HistoryCollectionHealth},
    theme::{ActivePalette as _, NumericText as _, metrics},
};

/// Exact values on one page.
const PAGE_POINTS: usize = 24;
const HOUR_MS: u64 = 3_600_000;
/// The shortest gap in the lines. A longer collection interval extends it.
const MIN_GAP_MS: u64 = 150_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MainView {
    /// The rates that the Brokers report now.
    Current,
    /// The collected produce and consume rates of one Broker.
    Throughput,
    BrokerCount,
    Topics,
}

const VIEWS: [(MainView, &str, &str); 4] = [
    (MainView::Current, "Current throughput", "dashboard-view-current"),
    (MainView::Throughput, "Throughput trend", "dashboard-view-throughput"),
    (MainView::BrokerCount, "Broker count", "dashboard-view-broker-count"),
    (MainView::Topics, "Topic history", "dashboard-view-topics"),
];

impl MainView {
    fn slots(self) -> &'static [HistorySlot] {
        match self {
            Self::Current => &[],
            Self::Throughput => &[HistorySlot::BrokerProduce, HistorySlot::BrokerConsume],
            Self::BrokerCount => &[HistorySlot::BrokerCount],
            Self::Topics => &[HistorySlot::Topic],
        }
    }
}

/// The part of the UTC day in the chart. It ends when the day ends, or now for the current day.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Span {
    #[default]
    Hour,
    SixHours,
    Day,
}

const SPANS: [(Span, &str, &str); 3] = [
    (Span::Hour, "1 hour", "dashboard-span-hour"),
    (Span::SixHours, "6 hours", "dashboard-span-six-hours"),
    (Span::Day, "Day", "dashboard-span-day"),
];

pub(super) struct ChartState {
    pub(super) span: Span,
    /// When the values were requested. The chart of the current day ends here.
    pub(super) requested_epoch_ms: u64,
    /// The time that the user looks at. Without one, the latest values are shown.
    pub(super) inspected: Option<u64>,
    pub(super) show_points: bool,
    pub(super) page: usize,
    pub(super) focus: FocusHandle,
    area: PlotArea,
}

impl ChartState {
    pub(super) fn new(cx: &gpui::App) -> Self {
        Self {
            span: Span::default(),
            requested_epoch_ms: now_epoch_ms(),
            inspected: None,
            show_points: false,
            page: 0,
            focus: cx.focus_handle().tab_stop(true),
            area: Rc::new(Cell::new(Default::default())),
        }
    }

    fn reset_position(&mut self) {
        self.inspected = None;
        self.page = 0;
    }
}

#[derive(Clone)]
pub(super) struct BrokerOption {
    broker: BrokerIdentity,
    /// Another Broker has the same cluster, name and ID.
    ambiguous: bool,
}

impl SelectItem for BrokerOption {
    type Value = BrokerIdentity;

    fn title(&self) -> SharedString {
        let broker = &self.broker;
        let title = tr_format!(
            "%{broker} · ID %{id} · %{cluster}",
            broker = broker.broker_name,
            id = broker.broker_id,
            cluster = broker.cluster
        );
        if self.ambiguous {
            format!("{title} · {}", broker.address).into()
        } else {
            title.into()
        }
    }

    fn value(&self) -> &Self::Value {
        &self.broker
    }
}

#[derive(Clone)]
pub(super) struct TopicHistoryOption(pub Option<String>);

impl SelectItem for TopicHistoryOption {
    type Value = Option<String>;
    fn title(&self) -> SharedString {
        self.0.clone().unwrap_or_else(|| tr("All topics").into()).into()
    }
    fn value(&self) -> &Self::Value {
        &self.0
    }
}

pub(super) fn utc_day_range(day: chrono::NaiveDate) -> Result<(u64, u64), UiError> {
    let start = day
        .and_hms_opt(0, 0, 0)
        .and_then(|time| u64::try_from(time.and_utc().timestamp_millis()).ok());
    start
        .and_then(|start| start.checked_add(86_400_000 - 1).map(|end| (start, end)))
        .ok_or_else(|| {
            UiError::new(
                "Select a UTC date on or after 1970-01-01.",
                UiErrorCode::Validation,
                false,
            )
        })
}

impl DashboardView {
    pub(super) fn start_health_updates(&mut self, cx: &mut Context<Self>) {
        self.health_task = Some(cx.spawn(async move |this, cx| {
            loop {
                let Ok((services, request)) = this.update(cx, |view, _| {
                    (view.services.clone(), view.store.health.begin(view.revision))
                }) else {
                    break;
                };
                if let Some(request) = request {
                    let result = services.dashboard_history_health(request.revision()).await.map(Some);
                    let _ = this.update(cx, |view, cx| {
                        view.store.health.finish(request, view.revision, result);
                        // The first result can open the history view.
                        view.load_shown_history(cx);
                        cx.notify();
                    });
                }
                cx.background_executor().timer(std::time::Duration::from_secs(5)).await;
            }
        }));
    }

    pub(super) fn sync_topic_picker(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut items = vec![TopicHistoryOption(None)];
        if let Some(load) = self.store.topic_current.state.value() {
            items.extend(
                load.available_topics
                    .iter()
                    .cloned()
                    .map(|topic| TopicHistoryOption(Some(topic))),
            );
        }
        let selected = self.selected_topic.clone();
        self.topic_picker.update(cx, |picker, cx| {
            picker.set_items(SearchableVec::new(items), window, cx);
            picker.set_selected_value(&selected, window, cx);
        });
    }

    pub(super) fn sync_broker_picker(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut brokers = self
            .store
            .broker_current
            .state
            .value()
            .into_iter()
            .flatten()
            .map(|broker| broker.identity.clone())
            .collect::<Vec<_>>();
        brokers.sort_by(|left, right| {
            let key = |broker: &BrokerIdentity| {
                (
                    broker.cluster.clone(),
                    broker.broker_name.clone(),
                    broker.broker_id,
                    broker.address.clone(),
                )
            };
            key(left).cmp(&key(right))
        });
        let items = brokers
            .iter()
            .map(|broker| BrokerOption {
                broker: broker.clone(),
                ambiguous: brokers.iter().any(|other| {
                    other.address != broker.address
                        && other.broker_id == broker.broker_id
                        && other.broker_name == broker.broker_name
                        && other.cluster == broker.cluster
                }),
            })
            .collect::<Vec<_>>();
        let selected = self.selected_broker.clone();
        self.broker_picker.update(cx, |picker, cx| {
            picker.set_items(SearchableVec::new(items), window, cx);
            match selected {
                Some(selected) => picker.set_selected_value(&selected, window, cx),
                None => picker.set_selected_index(None, window, cx),
            }
        });
    }

    /// Without a choice, the page opens the trend when samples are collected.
    pub(super) fn shown_view(&self) -> MainView {
        self.main_view.unwrap_or_else(|| match self.collection() {
            Some((_, status)) if status != CollectionStatus::Disabled => MainView::Throughput,
            _ => MainView::Current,
        })
    }

    fn collection(&self) -> Option<(HistoryCollectionHealth, CollectionStatus)> {
        let health = self.store.health.state.value().copied()?;
        Some((health, health.status(now_epoch_ms())))
    }

    fn select_view(&mut self, view: MainView, cx: &mut Context<Self>) {
        if self.main_view == Some(view) {
            return;
        }
        self.main_view = Some(view);
        self.chart.reset_position();
        self.load_shown_history(cx);
        cx.notify();
    }

    pub(super) fn select_history_day(&mut self, day: chrono::NaiveDate, cx: &mut Context<Self>) {
        if self.history_date == day {
            return;
        }
        self.history_date = day;
        self.clear_history(&HistorySlot::ALL);
        self.load_shown_history(cx);
        cx.notify();
    }

    pub(super) fn select_history_topic(&mut self, topic: Option<String>, cx: &mut Context<Self>) {
        if self.selected_topic == topic {
            return;
        }
        self.selected_topic = topic;
        self.clear_history(&[HistorySlot::Topic]);
        self.load_shown_history(cx);
        cx.notify();
    }

    pub(super) fn select_history_broker(&mut self, broker: BrokerIdentity, cx: &mut Context<Self>) {
        if self.selected_broker.as_ref() == Some(&broker) {
            return;
        }
        self.selected_broker = Some(broker);
        self.clear_history(&[HistorySlot::BrokerProduce, HistorySlot::BrokerConsume]);
        self.load_shown_history(cx);
        cx.notify();
    }

    /// Cancels the reads and drops their values, because they belong to another selection.
    pub(super) fn clear_history(&mut self, slots: &[HistorySlot]) {
        for slot in slots {
            self.history_tasks[*slot as usize] = None;
            self.store.history_mut(*slot).clear();
        }
        self.chart.reset_position();
    }

    /// Reads the shown history again. Hidden history is dropped and read when it is opened.
    pub(super) fn refresh_history(&mut self, cx: &mut Context<Self>) {
        let shown = self.shown_view().slots();
        for slot in HistorySlot::ALL {
            if shown.contains(&slot) {
                self.refresh_history_slot(slot, cx);
            } else {
                self.history_tasks[slot as usize] = None;
                self.store.history_mut(slot).clear();
            }
        }
    }

    /// Reads the parts of the shown history that were not requested yet.
    pub(super) fn load_shown_history(&mut self, cx: &mut Context<Self>) {
        for slot in self.shown_view().slots() {
            if matches!(self.store.history(*slot).state, Loadable::Idle) {
                self.refresh_history_slot(*slot, cx);
            }
        }
    }

    pub(super) fn refresh_history_slot(&mut self, slot: HistorySlot, cx: &mut Context<Self>) {
        let broker = self.selected_broker.clone();
        if matches!(slot, HistorySlot::BrokerProduce | HistorySlot::BrokerConsume) && broker.is_none() {
            return;
        }
        let revision = self.revision;
        let Some(request) = self.store.history_mut(slot).begin(revision) else {
            return;
        };
        self.chart.requested_epoch_ms = now_epoch_ms();
        let services = self.services.clone();
        let topic = self.selected_topic.clone();
        let day = self.history_date;
        self.history_tasks[slot as usize] = Some(cx.spawn(async move |this, cx| {
            let result = async {
                let (start, end) = utc_day_range(day)?;
                let services = &services;
                let count = |metric| services.dashboard_count_history(revision, metric, start, end);
                let broker_rate = |metric| async move {
                    match broker {
                        Some(broker) => {
                            services
                                .dashboard_broker_history(revision, metric, broker, start, end)
                                .await
                        }
                        None => Ok(Vec::new()),
                    }
                };
                let points = match (slot, topic) {
                    (HistorySlot::Topic, Some(topic)) => {
                        services.dashboard_topic_history(revision, topic, start, end).await
                    }
                    (HistorySlot::Topic, None) => count(HistoryMetricKind::TopicCount).await,
                    (HistorySlot::BrokerCount, _) => count(HistoryMetricKind::BrokerCount).await,
                    (HistorySlot::BrokerProduce, _) => broker_rate(HistoryMetricKind::BrokerProduceTps).await,
                    (HistorySlot::BrokerConsume, _) => broker_rate(HistoryMetricKind::BrokerConsumeTps).await,
                }?;
                Ok((!points.is_empty()).then_some(points))
            }
            .await;
            let _ = this.update(cx, |view, cx| {
                if view.store.history_mut(slot).finish(request, view.revision, result) {
                    cx.notify();
                }
            });
        }));
    }

    fn change_day(&mut self, delta: i64, window: &mut Window, cx: &mut Context<Self>) {
        let Some(day) = self.history_date.checked_add_signed(chrono::TimeDelta::days(delta)) else {
            return;
        };
        if utc_day_range(day).is_err() {
            return;
        }
        self.date_picker
            .update(cx, |picker, cx| picker.set_date(day, window, cx));
        self.select_history_day(day, cx);
    }

    /// The window of the chart. It never leaves the selected UTC day.
    pub(super) fn chart_window(&self) -> (u64, u64) {
        let Ok((start, end)) = utc_day_range(self.history_date) else {
            return (0, 0);
        };
        let requested = self.chart.requested_epoch_ms;
        let end = if requested > start { end.min(requested) } else { end };
        let start = match self.chart.span {
            Span::Hour => start.max(end.saturating_sub(HOUR_MS)),
            Span::SixHours => start.max(end.saturating_sub(6 * HOUR_MS)),
            Span::Day => start,
        };
        (start, end)
    }

    pub(super) fn render_main_panel(&self, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let shown = self.shown_view();
        let collection_off = self
            .collection()
            .is_some_and(|(_, status)| status == CollectionStatus::Disabled);
        let slot = &self.store.broker_current;
        let tabs = TabBar::new("dashboard-main-views")
            .underline()
            .selected_index(VIEWS.iter().position(|(view, ..)| *view == shown).unwrap_or_default())
            .children(VIEWS.map(|(_, label, id)| focus_tab().label(tr(label)).debug_selector(move || id.to_owned())))
            .on_click(cx.listener(|view, index: &usize, _, cx| {
                if let Some((next, ..)) = VIEWS.get(*index) {
                    view.select_view(*next, cx);
                }
            }));
        panel(cx)
            .debug_selector(|| "dashboard-main-panel".to_owned())
            .child(
                panel_header(
                    div().child(tabs),
                    div()
                        .when(collection_off, |end| {
                            end.child(
                                div()
                                    .text_sm()
                                    .text_color(palette.auxiliary_text)
                                    .child(tr("History collection is off")),
                            )
                            .child(
                                focus_button("dashboard-collection-settings")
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
                )
                .border_b_1()
                .border_color(palette.rule),
            )
            .child(
                div()
                    .px_5()
                    .py_4()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .children(failure(
                        "dashboard-broker-current",
                        tr("Current Broker throughput"),
                        slot,
                        cx.listener(|view, _, _, cx| view.refresh_broker_current(cx)),
                        cx,
                    ))
                    .child(match shown {
                        MainView::Current => self.render_throughput(cx),
                        _ => self.render_history(shown, cx),
                    }),
            )
    }

    fn render_history(&self, shown: MainView, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let (start, end) = self.chart_window();
        let lines = shown
            .slots()
            .iter()
            .map(|slot| Line {
                slot: *slot,
                id: slot_id(*slot),
                label: tr(match slot {
                    HistorySlot::Topic if self.selected_topic.is_some() => "Stored messages",
                    HistorySlot::Topic => "Topics",
                    HistorySlot::BrokerCount => "Brokers",
                    HistorySlot::BrokerProduce => "Produce TPS",
                    HistorySlot::BrokerConsume => "Consume TPS",
                }),
                rate: shown == MainView::Throughput,
                series: Series {
                    color: match slot {
                        HistorySlot::BrokerConsume => palette.consume,
                        _ => palette.produce,
                    },
                    samples: samples(self.store.history(*slot).state.value(), start, end),
                },
            })
            .collect::<Vec<_>>();
        let failures = lines
            .iter()
            .filter_map(|line| {
                let slot = line.slot;
                failure(
                    line.id,
                    line.label,
                    self.store.history(slot),
                    cx.listener(move |view, _, _, cx| view.refresh_history_slot(slot, cx)),
                    cx,
                )
            })
            .collect::<Vec<_>>();
        let loading = lines
            .iter()
            .any(|line| matches!(self.store.history(line.slot).state, Loadable::InitialLoading));
        let failed = lines
            .iter()
            .all(|line| matches!(self.store.history(line.slot).state, Loadable::Failed { .. }));
        let observed = lines
            .iter()
            .any(|line| self.store.history(line.slot).state.value().is_some());
        let times: Arc<[u64]> = times(&lines).into();
        let body = div().flex().flex_col().gap_3().child(self.render_toolbar(shown, cx));
        let body = body.children(failures);
        let body = if shown == MainView::Throughput && self.selected_broker.is_none() {
            body.child(quiet(tr("No Broker available"), cx))
        } else if !times.is_empty() {
            self.render_chart(body, lines, times, cx)
        } else if loading {
            body.child(quiet(tr("Loading…"), cx))
        } else if observed {
            body.child(
                quiet(tr("No observations in this part of the day."), cx)
                    .debug_selector(|| "dashboard-history-outside".to_owned()),
            )
        } else if failed {
            body
        } else {
            body.child(quiet(tr("No observations for this UTC day and selection."), cx))
        };
        body.child(
            div()
                .flex()
                .flex_col()
                .gap_1()
                .text_xs()
                .text_color(palette.auxiliary_text)
                .child(self.collection_text())
                .child(tr(
                    "History contains real observations only, up to the latest 1,440 points per query. Collection status describes this session.",
                )),
        )
    }

    fn render_toolbar(&self, shown: MainView, cx: &mut Context<Self>) -> gpui::Div {
        let refreshing = shown
            .slots()
            .iter()
            .any(|slot| is_loading(&self.store.history(*slot).state));
        let step = |id: &'static str, icon: IconName, label: &'static str, days: i64| {
            focus_button(id)
                .debug_selector(move || id.to_owned())
                .icon(icon)
                .tooltip(tr(label))
                .outline()
                .on_click(cx.listener(move |view, _, window, cx| view.change_day(days, window, cx)))
        };
        div()
            .w_full()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_2()
            .when(shown == MainView::Throughput, |bar| {
                bar.child(
                    div()
                        .id("dashboard-history-broker")
                        .debug_selector(|| "dashboard-history-broker".to_owned())
                        .w(px(260.))
                        .child(
                            Select::new(&self.broker_picker)
                                .placeholder(tr("Select a Broker"))
                                .search_placeholder(tr("Search..."))
                                .disabled(self.selected_broker.is_none()),
                        ),
                )
            })
            .when(shown == MainView::Topics, |bar| {
                bar.child(
                    div()
                        .id("dashboard-history-topic")
                        .debug_selector(|| "dashboard-history-topic".to_owned())
                        .w(px(260.))
                        .child(Select::new(&self.topic_picker).search_placeholder(tr("Search..."))),
                )
            })
            .child(step(
                "dashboard-history-previous-day",
                IconName::ChevronLeft,
                "Previous day",
                -1,
            ))
            .child(
                div()
                    .id("dashboard-history-date")
                    .debug_selector(|| "dashboard-history-date".to_owned())
                    .w(px(150.))
                    .child(DatePicker::new(&self.date_picker)),
            )
            .child(step(
                "dashboard-history-next-day",
                IconName::ChevronRight,
                "Next day",
                1,
            ))
            .child(
                TabBar::new("dashboard-history-spans")
                    .segmented()
                    .selected_index(
                        SPANS
                            .iter()
                            .position(|(span, ..)| *span == self.chart.span)
                            .unwrap_or_default(),
                    )
                    .children(
                        SPANS.map(|(_, label, id)| focus_tab().label(tr(label)).debug_selector(move || id.to_owned())),
                    )
                    .on_click(cx.listener(|view, index: &usize, _, cx| {
                        if let Some((span, ..)) = SPANS.get(*index) {
                            view.chart.span = *span;
                            view.chart.reset_position();
                            cx.notify();
                        }
                    })),
            )
            .child(
                focus_button("refresh-dashboard-history")
                    .debug_selector(|| "refresh-dashboard-history".to_owned())
                    .label(tr("Refresh history"))
                    .loading(refreshing)
                    .outline()
                    .on_click(cx.listener(|view, _, _, cx| view.refresh_history(cx))),
            )
    }

    fn render_chart(&self, body: gpui::Div, lines: Vec<Line>, times: Arc<[u64]>, cx: &mut Context<Self>) -> gpui::Div {
        let palette = cx.palette();
        let (start, end) = self.chart_window();
        // The inspected sample can disappear with a refresh.
        let marked = self
            .chart
            .inspected
            .filter(|time| times.binary_search(time).is_ok())
            .or_else(|| times.last().copied());
        let values = lines.iter().enumerate().map(|(index, line)| {
            let value = line
                .series
                .samples
                .iter()
                .find(|sample| Some(sample.epoch_ms) == marked)
                .map_or_else(|| tr("No sample").to_owned(), |sample| line.value(sample.value));
            div()
                .debug_selector(move || format!("dashboard-history-value-{index}"))
                .flex()
                .items_center()
                .gap_2()
                .child(div().size(px(8.)).flex_none().rounded_full().bg(line.series.color))
                .child(div().text_sm().text_color(palette.secondary_text).child(line.label))
                .child(div().font_semibold().text_color(palette.heading).numeric().child(value))
        });
        let summary = div()
            .flex()
            .flex_wrap()
            .items_center()
            .justify_between()
            .gap_x_4()
            .gap_y_1()
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_x_5()
                    .gap_y_1()
                    .children(values)
                    .children(marked.map(|time| {
                        div()
                            .text_sm()
                            .text_color(palette.auxiliary_text)
                            .numeric()
                            .child(format_timestamp(time, "%H:%M:%S UTC"))
                    })),
            )
            .child(
                div()
                    .debug_selector(|| "dashboard-history-window".to_owned())
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(format!(
                        "{}–{}",
                        format_timestamp(start, "%Y-%m-%d %H:%M"),
                        format_timestamp(end, "%H:%M UTC")
                    )),
            );
        let points = self.render_points(&lines, &times, cx);
        let interval = self
            .collection()
            .map_or(0, |(health, _)| health.interval_seconds.saturating_mul(2_500));
        let whole = lines.iter().all(|line| !line.rate);
        let chart = Chart {
            series: lines.into_iter().map(|line| line.series).collect(),
            start_ms: start,
            end_ms: end,
            max_gap_ms: interval.max(MIN_GAP_MS),
            from_zero: !(self.shown_view() == MainView::Topics && self.selected_topic.is_some()),
            whole,
        }
        .render(marked, self.chart.area.clone(), cx);
        let (pointer_times, key_times) = (times.clone(), times);
        body.child(summary)
            .child(
                div()
                    .id("dashboard-history-chart")
                    .debug_selector(|| "dashboard-history-chart".to_owned())
                    .track_focus(&self.chart.focus)
                    .rounded(metrics::CONTROL_RADIUS)
                    .border_1()
                    .border_color(gpui::transparent_black())
                    .focus(|chart| chart.border_color(palette.focus_ring))
                    .on_mouse_move(cx.listener(move |view, event: &gpui::MouseMoveEvent, _, cx| {
                        let time =
                            Chart::nearest_time(&pointer_times, start, end, view.chart.area.get(), event.position.x);
                        view.inspect(time, cx);
                    }))
                    .on_hover(cx.listener(|view, inside: &bool, _, cx| {
                        if !inside {
                            view.inspect(None, cx);
                        }
                    }))
                    .on_key_down(cx.listener(move |view, event: &gpui::KeyDownEvent, _, cx| {
                        let last = key_times.len().saturating_sub(1);
                        let current = marked
                            .and_then(|time| key_times.binary_search(&time).ok())
                            .unwrap_or(last);
                        let next = match event.keystroke.key.as_str() {
                            "left" => current.saturating_sub(1),
                            "right" => (current + 1).min(last),
                            "home" => 0,
                            "end" => last,
                            _ => return,
                        };
                        cx.stop_propagation();
                        view.inspect(key_times.get(next).copied(), cx);
                    }))
                    .child(chart),
            )
            .child(points)
    }

    fn inspect(&mut self, time: Option<u64>, cx: &mut Context<Self>) {
        if self.chart.inspected != time {
            self.chart.inspected = time;
            cx.notify();
        }
    }

    fn render_points(&self, lines: &[Line], times: &[u64], cx: &mut Context<Self>) -> gpui::Div {
        let count = times.len();
        let page = self.chart.page.min(count.saturating_sub(1) / PAGE_POINTS);
        let toggle = focus_button("dashboard-history-points")
            .debug_selector(|| "dashboard-history-points".to_owned())
            .label(if self.chart.show_points {
                tr("Hide exact values")
            } else {
                tr("Show exact values")
            })
            .small()
            .ghost()
            .on_click(cx.listener(|view, _, _, cx| {
                view.chart.show_points = !view.chart.show_points;
                cx.notify();
            }));
        let turn = |id: &'static str, label: &'static str, enabled: bool, next: usize| {
            focus_button(id)
                .debug_selector(move || id.to_owned())
                .label(tr(label))
                .small()
                .outline()
                .disabled(!enabled)
                .on_click(cx.listener(move |view, _, _, cx| {
                    view.chart.page = next;
                    cx.notify();
                }))
        };
        let controls = div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_2()
            .child(toggle)
            .child(
                div()
                    .text_xs()
                    .text_color(cx.palette().auxiliary_text)
                    .child(tr_format!("Observed times: %{count}", count = count)),
            )
            .when(self.chart.show_points && count > PAGE_POINTS, |controls| {
                controls
                    .child(turn(
                        "dashboard-points-newer",
                        "Newer points",
                        page > 0,
                        page.saturating_sub(1),
                    ))
                    .child(turn(
                        "dashboard-points-older",
                        "Older points",
                        (page + 1) * PAGE_POINTS < count,
                        page + 1,
                    ))
            });
        if !self.chart.show_points {
            return div().child(controls);
        }
        let mut columns = vec![grid::flexible("Time (UTC)")];
        columns.extend(lines.iter().map(|line| match line.slot {
            HistorySlot::BrokerProduce => grid::number("Produce TPS", 130.),
            HistorySlot::BrokerConsume => grid::number("Consume TPS", 130.),
            HistorySlot::BrokerCount => grid::number("Brokers", 130.),
            HistorySlot::Topic if self.selected_topic.is_some() => grid::number("Stored messages", 160.),
            HistorySlot::Topic => grid::number("Topics", 130.),
        }));
        let rows = times
            .iter()
            .rev()
            .skip(page * PAGE_POINTS)
            .take(PAGE_POINTS)
            .map(|time| GridRow {
                cells: std::iter::once(format_timestamp(*time, "%H:%M:%S%.3f").into())
                    .chain(lines.iter().map(|line| {
                        let samples = &line.series.samples;
                        match samples.binary_search_by_key(time, |sample| sample.epoch_ms) {
                            Ok(index) => line.exact(samples[index].value).into(),
                            Err(_) => "—".into(),
                        }
                    }))
                    .collect(),
                note: None,
            });
        let rows = grid::render("dashboard-points", &columns, rows, None, cx);
        div().flex().flex_col().gap_2().child(controls).child(rows)
    }

    fn collection_text(&self) -> String {
        let Some((health, status)) = self.collection() else {
            return tr("Collection status unavailable").into();
        };
        let status = match status {
            CollectionStatus::Disabled => tr("Collection disabled"),
            CollectionStatus::Standby => tr("Waiting for collection ownership"),
            CollectionStatus::Warming => tr("Warming up"),
            CollectionStatus::Normal => tr("Collecting normally"),
            CollectionStatus::Stale => tr("Stale collection"),
            CollectionStatus::Partial => tr("Partial collection"),
        };
        let latest = health.latest_success().map_or_else(
            || tr("None this session").into(),
            |time| format_timestamp(time, "%Y-%m-%d %H:%M:%S UTC"),
        );
        tr_format!(
            "%{status} · Latest successful collection: %{latest}",
            status = status,
            latest = latest
        )
    }
}

/// One line of the chart with its read.
struct Line {
    slot: HistorySlot,
    id: &'static str,
    label: &'static str,
    rate: bool,
    series: Series,
}

impl Line {
    fn value(&self, value: f64) -> String {
        if self.rate {
            rate(value)
        } else {
            grouped(value.round() as i64)
        }
    }

    /// The table keeps the digits that the rounded value above the chart drops.
    fn exact(&self, value: f64) -> String {
        if self.rate {
            value.to_string()
        } else {
            self.value(value)
        }
    }
}

const fn slot_id(slot: HistorySlot) -> &'static str {
    match slot {
        HistorySlot::Topic => "dashboard-topic-history",
        HistorySlot::BrokerCount => "dashboard-broker-count-history",
        HistorySlot::BrokerProduce => "dashboard-broker-produce-history",
        HistorySlot::BrokerConsume => "dashboard-broker-consume-history",
    }
}

fn times(lines: &[Line]) -> Vec<u64> {
    trend::sample_times(lines.iter().map(|line| &line.series))
}

/// The observations in the window, in the order of time. Services return them sorted.
fn samples(points: Option<&Vec<HistoryPoint>>, start: u64, end: u64) -> Vec<Sample> {
    points
        .into_iter()
        .flatten()
        .filter(|point| (start..=end).contains(&point.timestamp_epoch_ms))
        .map(|point| Sample {
            epoch_ms: point.timestamp_epoch_ms,
            value: point.value,
        })
        .collect()
}

fn now_epoch_ms() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}

pub(super) fn format_timestamp(epoch_ms: u64, format: &str) -> String {
    i64::try_from(epoch_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map(|time| time.format(format).to_string())
        .unwrap_or_else(|| tr("Unknown time").into())
}
