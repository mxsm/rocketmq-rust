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

//! Real five-resource Dashboard page.

use crate::i18n::{tr, tr_format};

use gpui::{
    AnyWindowHandle, AppContext as _, Context, Entity, EventEmitter, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, Styled as _, Subscription, Task, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _, StyledExt as _,
    button::Button,
    calendar::Date,
    date_picker::{DatePicker, DatePickerEvent, DatePickerState},
    scroll::ScrollableElement as _,
    select::{SearchableVec, Select, SelectEvent, SelectState},
};
use rocketmq_dashboard_common::{BrokerIdentity, DashboardAction, HistoryMetricKind, Observed, dashboard_actions};

use crate::{
    assets::MetricArt,
    components::{metric_card, states, trend},
    features::dashboard_store::{DashboardLayout, DashboardStore, ResourceSlot},
    route::AppRoute,
    services::{AppServices, brokers::BrokerCacheInvalidation},
    state::{Loadable, UiError, UiErrorCode},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DashboardIntent {
    Navigate(AppRoute),
}

#[path = "dashboard_history.rs"]
mod history;
use history::{TopicHistoryOption, utc_day_range};

pub struct DashboardView {
    services: AppServices,
    revision: u64,
    store: DashboardStore,
    selected_topic: Option<String>,
    selected_broker: Option<BrokerIdentity>,
    history_date: chrono::NaiveDate,
    date_picker: Entity<DatePickerState>,
    topic_picker: Entity<SelectState<SearchableVec<TopicHistoryOption>>>,
    window: AnyWindowHandle,
    _subscriptions: Vec<Subscription>,
    broker_metric: HistoryMetricKind,
    topic_point_page: usize,
    broker_point_page: usize,
    health_task: Option<Task<()>>,
    overview_task: Option<Task<()>>,
    topic_current_task: Option<Task<()>>,
    broker_current_task: Option<Task<()>>,
    topic_history_task: Option<Task<()>>,
    broker_history_task: Option<Task<()>>,
}

impl EventEmitter<DashboardIntent> for DashboardView {}

impl DashboardView {
    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let history_date = chrono::Utc::now().date_naive();
        let date_picker = cx.new(|cx| {
            let mut state = DatePickerState::new(window, cx).date_format("%Y-%m-%d");
            state.set_date(history_date, window, cx);
            state
        });
        let topic_picker = cx.new(|cx| {
            SelectState::new(
                SearchableVec::new(vec![TopicHistoryOption(None)]),
                Some(gpui_component::IndexPath::default().row(0)),
                window,
                cx,
            )
            .searchable(true)
        });
        let subscriptions = vec![
            cx.subscribe(&date_picker, |view, _, event, cx| {
                if let DatePickerEvent::Change(Date::Single(Some(day))) = event {
                    view.select_history_day(*day, cx);
                }
            }),
            cx.subscribe(&topic_picker, |view, _, event, cx| {
                if let SelectEvent::Confirm(Some(topic)) = event {
                    view.select_history_topic(topic.clone(), cx);
                }
            }),
        ];
        let mut view = Self {
            services,
            revision,
            store: DashboardStore::default(),
            selected_topic: None,
            selected_broker: None,
            history_date,
            date_picker,
            topic_picker,
            window: window.window_handle(),
            _subscriptions: subscriptions,
            broker_metric: HistoryMetricKind::BrokerCount,
            topic_point_page: 0,
            broker_point_page: 0,
            health_task: None,
            overview_task: None,
            topic_current_task: None,
            broker_current_task: None,
            topic_history_task: None,
            broker_history_task: None,
        };
        view.refresh(cx);
        view.start_health_updates(cx);
        view
    }

    #[cfg(test)]
    pub(crate) fn topic_history_for_test(&self) -> &Loadable<Vec<rocketmq_dashboard_common::HistoryPoint>> {
        &self.store.topic_history.state
    }

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        self.revision = revision;
        self.refresh(cx);
    }

    /// Discards the previous environment before its replacement provider is installed.
    pub fn clear_for_environment(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.revision = revision;
        self.overview_task = None;
        self.topic_current_task = None;
        self.broker_current_task = None;
        self.topic_history_task = None;
        self.broker_history_task = None;
        self.store.overview.clear();
        self.store.topic_current.clear();
        self.store.broker_current.clear();
        self.store.topic_history.clear();
        self.store.broker_history.clear();
        self.selected_topic = None;
        self.selected_broker = None;
        self.sync_topic_picker(window, cx);
        self.store.health.clear();
        self.topic_point_page = 0;
        self.broker_point_page = 0;
        cx.notify();
    }

    pub fn consume_invalidations(&mut self, invalidations: &[BrokerCacheInvalidation], cx: &mut Context<Self>) {
        if invalidations.contains(&BrokerCacheInvalidation::DashboardOverview) {
            self.store.overview.invalidate();
            self.refresh_overview(cx);
        }
        if invalidations.contains(&BrokerCacheInvalidation::DashboardBrokerCurrent) {
            self.store.broker_current.invalidate();
            self.refresh_broker_current(cx);
        }
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        self.refresh_overview(cx);
        self.refresh_topic_current(cx);
        self.refresh_broker_current(cx);
        self.refresh_topic_history(cx);
        self.refresh_broker_history(cx);
        cx.notify();
    }

    fn refresh_overview(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.overview.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let revision = self.revision;
        self.overview_task = Some(cx.spawn(async move |this, cx| {
            let result = services.dashboard_overview(revision).await.map(Some);
            let _ = this.update(cx, |view, cx| {
                view.store.overview.finish(request, view.revision, result);
                cx.notify();
            });
        }));
    }

    fn refresh_topic_current(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.topic_current.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let revision = self.revision;
        let window = self.window;
        self.topic_current_task = Some(cx.spawn(async move |this, cx| {
            let result = services.dashboard_topic_current(revision).await.map(Some);
            let _ = cx.update_window(window, |_, window, cx| {
                this.update(cx, |view, cx| {
                    if !view.store.topic_current.finish(request, view.revision, result) {
                        return;
                    }
                    if view.reconcile_topic_selection() {
                        view.store.topic_history.clear();
                        view.refresh_topic_history(cx);
                    }
                    view.sync_topic_picker(window, cx);
                    cx.notify();
                })
            });
        }));
    }

    fn refresh_broker_current(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.broker_current.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let revision = self.revision;
        self.broker_current_task = Some(cx.spawn(async move |this, cx| {
            let result = services
                .dashboard_broker_current(revision)
                .await
                .map(|items| (!items.is_empty()).then_some(items));
            let _ = this.update(cx, |view, cx| {
                if !view.store.broker_current.finish(request, view.revision, result) {
                    return;
                }
                if view.reconcile_broker_selection() && view.broker_metric != HistoryMetricKind::BrokerCount {
                    view.store.broker_history.invalidate();
                    view.refresh_broker_history(cx);
                }
                cx.notify();
            });
        }));
    }

    fn refresh_topic_history(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.topic_history.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let topic = self.selected_topic.clone();
        let day = self.history_date;
        self.topic_history_task = Some(cx.spawn(async move |this, cx| {
            let result = async {
                let (start, end) = utc_day_range(day)?;
                let points = match topic {
                    Some(topic) => {
                        services
                            .dashboard_topic_history(request.revision(), topic, start, end)
                            .await?
                    }
                    None => {
                        services
                            .dashboard_count_history(request.revision(), HistoryMetricKind::TopicCount, start, end)
                            .await?
                    }
                };
                Ok((!points.is_empty()).then_some(points))
            }
            .await;
            let _ = this.update(cx, |view, cx| {
                if !view.store.topic_history.finish(request, view.revision, result) {
                    return;
                }
                let last_page = view
                    .store
                    .topic_history
                    .state
                    .value()
                    .map_or(0, |points| points.len().saturating_sub(1) / 24);
                view.topic_point_page = view.topic_point_page.min(last_page);
                cx.notify();
            });
        }));
    }

    fn refresh_broker_history(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.broker_history.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let identity = self.selected_broker.clone();
        let metric = self.broker_metric;
        let day = self.history_date;
        self.broker_history_task = Some(cx.spawn(async move |this, cx| {
            let result = async {
                let (start, end) = utc_day_range(day)?;
                let points = if metric == HistoryMetricKind::BrokerCount {
                    services
                        .dashboard_count_history(request.revision(), metric, start, end)
                        .await?
                } else if let Some(identity) = identity {
                    services
                        .dashboard_broker_history(request.revision(), metric, identity, start, end)
                        .await?
                } else {
                    return Ok(None);
                };
                Ok((!points.is_empty()).then_some(points))
            }
            .await;
            let _ = this.update(cx, |view, cx| {
                if !view.store.broker_history.finish(request, view.revision, result) {
                    return;
                }
                let last_page = view
                    .store
                    .broker_history
                    .state
                    .value()
                    .map_or(0, |points| points.len().saturating_sub(1) / 24);
                view.broker_point_page = view.broker_point_page.min(last_page);
                cx.notify();
            });
        }));
    }

    fn emit_action(&mut self, action: DashboardAction, cx: &mut Context<Self>) {
        let route = match action {
            DashboardAction::OpenOperations => AppRoute::OpsSettings,
            DashboardAction::OpenBrokers => AppRoute::Brokers,
        };
        cx.emit(DashboardIntent::Navigate(route));
    }

    fn reconcile_topic_selection(&mut self) -> bool {
        if self.selected_topic.as_ref().is_some_and(|selected| {
            !self
                .store
                .topic_current
                .state
                .value()
                .is_some_and(|load| load.available_topics.contains(selected))
        }) {
            self.selected_topic = None;
            return true;
        }
        false
    }

    fn reconcile_broker_selection(&mut self) -> bool {
        let brokers = self.store.broker_current.state.value();
        let next = match (&self.selected_broker, brokers) {
            (Some(selected), Some(brokers)) if brokers.iter().any(|item| &item.identity == selected) => {
                Some(selected.clone())
            }
            (_, Some(brokers)) => brokers.first().map(|item| item.identity.clone()),
            (_, None) => None,
        };
        let changed = next != self.selected_broker;
        self.selected_broker = next;
        changed
    }

    fn render_overview(&self, layout: DashboardLayout, cx: &mut Context<Self>) -> gpui::Div {
        let metric_min_width = match layout {
            DashboardLayout::Wide { .. } => px(190.),
            DashboardLayout::Compact { .. } => px(300.),
        };
        let Some(load) = self.store.overview.state.value() else {
            return states::resource_message(tr("Overview"), &self.store.overview.state, cx);
        };
        let status = states::resource_status(
            "dashboard-overview",
            tr("Overview"),
            &self.store.overview.state,
            self.store.overview.last_updated_epoch_ms(),
            cx.listener(|view, _, _, cx| view.refresh_overview(cx)),
            cx,
        );
        let overview = &load.overview;
        div()
            .flex()
            .flex_col()
            .gap_3()
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_3()
                    .child(metric_card::render(
                        MetricArt::Broker,
                        tr("Brokers"),
                        observed_u64(overview.broker_count),
                        metric_min_width,
                        cx,
                    ))
                    .child(metric_card::render(
                        MetricArt::Topic,
                        tr("Topics"),
                        observed_u64(overview.topic_count),
                        metric_min_width,
                        cx,
                    ))
                    .child(metric_card::render(
                        MetricArt::Consumer,
                        tr("Consumers"),
                        observed_u64(overview.consumer_group_count),
                        metric_min_width,
                        cx,
                    ))
                    .child(metric_card::render(
                        MetricArt::Backlog,
                        tr("Backlog"),
                        observed_i64(overview.consumer_backlog),
                        metric_min_width,
                        cx,
                    )),
            )
            .when(load.has_warning(), |this| {
                this.child(states::notice(
                    states::NoticeTone::Warning,
                    tr_format!(
                        "Partial data — %{count} overview observations are unavailable.",
                        count = load.failed_resources
                    ),
                    cx,
                ))
            })
            .children(status)
            .child(
                div()
                    .flex()
                    .gap_2()
                    .children(
                        dashboard_actions(overview)
                            .into_iter()
                            .enumerate()
                            .map(|(index, action)| {
                                let label = match action {
                                    DashboardAction::OpenOperations => tr("Open Operations"),
                                    DashboardAction::OpenBrokers => tr("Open Brokers"),
                                };
                                Button::new(("dashboard-action", index))
                                    .label(label)
                                    .outline()
                                    .on_click(cx.listener(move |view, _, _, cx| view.emit_action(action.clone(), cx)))
                            }),
                    ),
            )
    }

    fn render_current(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        let topics = self.store.topic_current.state.value();
        let brokers = self.store.broker_current.state.value();
        let topic_status = states::resource_status(
            "dashboard-topic-current",
            tr("Topic Current"),
            &self.store.topic_current.state,
            self.store.topic_current.last_updated_epoch_ms(),
            cx.listener(|view, _, _, cx| view.refresh_topic_current(cx)),
            cx,
        );
        let broker_status = states::resource_status(
            "dashboard-broker-current",
            tr("Broker Current"),
            &self.store.broker_current.state,
            self.store.broker_current.last_updated_epoch_ms(),
            cx.listener(|view, _, _, cx| view.refresh_broker_current(cx)),
            cx,
        );
        div()
            .flex()
            .flex_wrap()
            .gap_4()
            .child(
                div()
                    .flex_1()
                    .min_w(px(320.))
                    .p_4()
                    .rounded_lg()
                    .border_1()
                    .border_color(theme.border)
                    .child(div().font_semibold().child(tr("Topic Current")))
                    .children(topics.into_iter().flat_map(|load| load.items.iter()).map(|item| {
                        div()
                            .py_2()
                            .flex()
                            .justify_between()
                            .child(item.topic.clone())
                            .child(div().flex().flex_col().items_end()
                                .child(tr_format!("%{count} messages", count = observed_u64(item.total_messages)))
                                .child(div().text_xs().text_color(theme.muted_foreground)
                                    .child(tr_format!("In: %{incoming} · Out: %{outgoing}", incoming = observed_f64(item.produce_tps), outgoing = observed_f64(item.consume_tps))))
                                .children(topics.into_iter().flat_map(|load| load.failures.iter())
                                    .filter(|failure| failure.topic == item.topic).map(|failure| {
                                        let stage = match failure.stage {
                                            rocketmq_dashboard_common::TopicCurrentStage::Rates => tr("Rates"),
                                            rocketmq_dashboard_common::TopicCurrentStage::Offsets => tr("Offsets"),
                                        };
                                        div().text_xs().text_color(theme.warning)
                                            .child(tr_format!("%{stage}: %{count} target observations unavailable", stage = stage, count = failure.failed_targets))
                                    })))
                    }))
                    .children(topics.filter(|load| load.failed_topics > 0 || load.omitted_topics > 0).map(|load|
                        div().text_sm().text_color(theme.warning).child(tr_format!(
                            "Partial ranking: %{incomplete} candidate Topics incomplete; %{outside} application Topics outside the 200-candidate window. Up to 20 are sampled.",
                            incomplete = load.failed_topics,
                            outside = load.omitted_topics,
                        ))))
                    .children(topic_status)
                    .when(topics.is_some_and(|load| load.items.is_empty()), |this| {
                        this.child(div().text_sm().text_color(theme.muted_foreground)
                            .child(tr("No application Topics are registered.")))
                    })
                    .when(topics.is_none(), |this| {
                        this.child(states::resource_message(
                            tr("Topic Current"),
                            &self.store.topic_current.state,
                            cx
                        ))
                    }),
            )
            .child(
                div()
                    .flex_1()
                    .min_w(px(320.))
                    .p_4()
                    .rounded_lg()
                    .border_1()
                    .border_color(theme.border)
                    .child(div().font_semibold().child(tr("Broker Current")))
                    .children(brokers.into_iter().flat_map(|items| items.iter().take(8)).map(|item| {
                        div()
                            .py_2()
                            .flex()
                            .justify_between()
                            .child(item.identity.broker_name.clone())
                            .child(observed_f64(item.combined_tps))
                    }))
                    .children(broker_status)
                    .when(brokers.is_none(), |this| {
                        this.child(states::resource_message(
                            tr("Broker Current"),
                            &self.store.broker_current.state,
                            cx
                        ))
                    }),
            )
    }
}

impl Render for DashboardView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let layout = DashboardLayout::for_width(f32::from(window.viewport_size().width));
        div()
            .size_full()
            .px(crate::components::app_shell::page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_4()
            .child(
                div().flex().justify_end().child(
                    Button::new("refresh-dashboard")
                        .label(tr("Refresh"))
                        .outline()
                        .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                ),
            )
            .child(
                div().flex_1().min_h_0().overflow_y_scrollbar().child(
                    div()
                        .flex()
                        .flex_col()
                        .gap_6()
                        .child(self.render_overview(layout, cx))
                        .child(self.render_current(cx))
                        .child(self.render_history(cx)),
                ),
            )
    }
}

fn observed_u64(value: Observed<u64>) -> String {
    match value {
        Observed::Observed(value) => value.to_string(),
        Observed::Unknown => tr("Unknown").into(),
    }
}

fn observed_i64(value: Observed<i64>) -> String {
    match value {
        Observed::Observed(value) => value.to_string(),
        Observed::Unknown => tr("Unknown").into(),
    }
}

fn observed_f64(value: Observed<f64>) -> String {
    match value {
        Observed::Observed(value) => format!("{value:.2} TPS"),
        Observed::Unknown => tr("Unknown").into(),
    }
}

#[cfg(test)]
#[path = "dashboard_tests.rs"]
mod tests;
