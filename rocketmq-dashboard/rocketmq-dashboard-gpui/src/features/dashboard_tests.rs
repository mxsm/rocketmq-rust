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

//! Dashboard controls and retained-data regressions.

use std::{cell::RefCell, rc::Rc, sync::Arc};

use gpui::{AppContext as _, point, px, size};
use gpui_component::Root;
use rocketmq_dashboard_common::{
    BrokerCurrentMetric, BrokerIdentity, DashboardOverview, HistoryPoint, TopicCurrentLoad, TopicCurrentObservation,
};

use rocketmq_dashboard_common::HistoryMetricKind;

use super::{
    history::{Span, utc_day_range},
    *,
};
use crate::services::{
    dashboard::DashboardOverviewLoad, dashboard_broker::test_support::FakeDashboardBrokerOperations,
};

fn error() -> UiError {
    UiError::new("History unavailable", UiErrorCode::Connection, true)
}

#[gpui::test]
fn environment_clear_discards_all_dashboard_values_and_rejects_old_requests(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let (view, cx) = cx.add_window_view(|window, cx| DashboardView::new(window, AppServices::default(), 10, cx));
    cx.run_until_parked();
    cx.update(|window, app| {
        view.update(app, |view, cx| {
            view.store.overview.replace(DashboardOverviewLoad {
                overview: DashboardOverview::default(),
                failed_resources: 0,
                backlog_ranking: None,
            });
            view.store.topic_current.replace(TopicCurrentLoad::default());
            view.store.broker_current.replace(Vec::new());
            view.store.topic_history.replace(Vec::new());
            view.store.broker_produce_history.replace(Vec::new());
            view.store.broker_consume_history.replace(Vec::new());
            view.main_view = Some(MainView::Throughput);
            view.selected_topic = Some("orders".into());
            view.selected_broker = Some(BrokerIdentity {
                cluster: "a".into(),
                broker_name: "broker".into(),
                broker_id: 0,
                address: "first:10911".into(),
            });
            let old_request = view.store.topic_current.begin(10).unwrap();
            view.topic_picker.update(cx, |picker, cx| {
                picker.set_items(
                    SearchableVec::new(vec![
                        TopicHistoryOption(None),
                        TopicHistoryOption(Some("orders".into())),
                    ]),
                    window,
                    cx,
                );
                picker.set_selected_value(&Some("orders".into()), window, cx);
            });
            view.clear_for_environment(11, window, cx);
            assert_eq!(view.topic_picker.read(cx).selected_value(), Some(&None));
            assert!(view.store.overview.state.value().is_none());
            assert!(view.store.topic_current.state.value().is_none());
            assert!(view.store.broker_current.state.value().is_none());
            assert!(view.store.topic_history.state.value().is_none());
            assert!(view.store.broker_produce_history.state.value().is_none());
            assert!(view.store.broker_consume_history.state.value().is_none());
            assert_eq!(view.shown_view(), MainView::Current);
            assert!(view.selected_topic.is_none());
            assert!(view.selected_broker.is_none());
            assert!(
                !view
                    .store
                    .topic_current
                    .finish(old_request, 11, Ok(Some(TopicCurrentLoad::default())))
            );
            assert!(matches!(view.store.topic_current.state, Loadable::Idle));
        })
    });
}

#[gpui::test]
fn retained_dashboard_resources_render_refresh_and_inline_error_retry_states(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let services =
        AppServices::default().with_dashboard_broker_operations(Arc::new(FakeDashboardBrokerOperations::default()));
    let capture = Rc::new(RefCell::new(None));
    let capture_view = capture.clone();
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let view = cx.new(|cx| DashboardView::new(window, services, 11, cx));
        capture_view.replace(Some(view.clone()));
        Root::new(view, window, cx)
    });
    let view = capture.borrow_mut().take().expect("Dashboard entity");
    cx.run_until_parked();

    let (overview_request, topic_request, broker_request) = cx.update(|_, app| {
        view.update(app, |view, cx| {
            let overview = view.store.overview.begin(11).expect("overview ready request");
            assert!(view.store.overview.finish(
                overview,
                11,
                Ok(Some(DashboardOverviewLoad {
                    overview: DashboardOverview::default(),
                    failed_resources: 0,
                    backlog_ranking: None,
                }))
            ));
            let topic = view.store.topic_current.begin(11).expect("topic ready request");
            assert!(view.store.topic_current.finish(
                topic,
                11,
                Ok(Some(load(vec![TopicCurrentObservation {
                    topic: "orders".into(),
                    total_messages: Observed::Observed(7),
                    produce_tps: Observed::Unknown,
                    consume_tps: Observed::Unknown,
                }])))
            ));
            let broker = view.store.broker_current.begin(11).expect("broker ready request");
            assert!(view.store.broker_current.finish(
                broker,
                11,
                Ok(Some(vec![BrokerCurrentMetric::observed(
                    BrokerIdentity {
                        cluster: "cluster-a".into(),
                        broker_name: "broker-a".into(),
                        broker_id: 0,
                        address: "127.0.0.1:10911".into(),
                    },
                    "5.3.2".into(),
                    1.0,
                    2.0,
                )]))
            ));
            assert!(view.store.overview.last_updated_epoch_ms().is_some());
            assert!(view.store.topic_current.last_updated_epoch_ms().is_some());
            assert!(view.store.broker_current.last_updated_epoch_ms().is_some());
            let requests = (
                view.store.overview.begin(11).expect("overview refresh"),
                view.store.topic_current.begin(11).expect("topic refresh"),
                view.store.broker_current.begin(11).expect("broker refresh"),
            );
            cx.notify();
            requests
        })
    });

    cx.simulate_resize(size(px(1_440.), px(900.)));
    cx.draw(point(px(0.), px(0.)), size(px(1_440.), px(900.)), |_, _| root.clone());
    cx.read(|app| {
        let view = view.read(app);
        assert!(matches!(view.store.overview.state, Loadable::Refreshing(_)));
        assert!(matches!(view.store.topic_current.state, Loadable::Refreshing(_)));
        assert!(matches!(view.store.broker_current.state, Loadable::Refreshing(_)));
    });
    for selector in [
        "dashboard-overview-refreshing",
        "dashboard-topic-current-refreshing",
        "dashboard-broker-current-refreshing",
    ] {
        assert!(cx.debug_bounds(selector).is_some(), "missing refresh state: {selector}");
    }

    let observed_at = cx.read(|app| view.read(app).store.overview.last_updated_epoch_ms());
    cx.update(|_, app| {
        view.update(app, |view, cx| {
            let error = UiError::new("Current metrics unavailable", UiErrorCode::Connection, true);
            assert!(view.store.overview.finish(overview_request, 11, Err(error.clone())));
            assert!(view.store.topic_current.finish(topic_request, 11, Err(error.clone())));
            assert!(view.store.broker_current.finish(broker_request, 11, Err(error)));
            cx.notify();
        });
    });
    cx.draw(point(px(0.), px(0.)), size(px(1_440.), px(900.)), |_, _| root.clone());
    for selector in [
        "dashboard-overview-error",
        "dashboard-overview-last-updated",
        "retry-dashboard-overview",
        "dashboard-topic-current-error",
        "dashboard-topic-current-last-updated",
        "retry-dashboard-topic-current",
        "dashboard-broker-current-error",
        "dashboard-broker-current-last-updated",
        "retry-dashboard-broker-current",
    ] {
        assert!(
            cx.debug_bounds(selector).is_some(),
            "missing retained error state: {selector}"
        );
    }
    cx.read(|app| {
        let view = view.read(app);
        assert!(matches!(
            view.store.overview.state,
            Loadable::Failed { previous: Some(_), .. }
        ));
        assert_eq!(
            view.store.overview.last_updated_epoch_ms(),
            observed_at,
            "a failed refresh must keep the time of the value on screen"
        );
        assert!(view.store.topic_current.state.value().is_some());
        assert!(view.store.broker_current.state.value().is_some());
    });
}

fn load(items: Vec<TopicCurrentObservation>) -> TopicCurrentLoad {
    TopicCurrentLoad {
        total_topics: items.len(),
        application_topics: items.len(),
        candidates: items.iter().map(|item| item.topic.clone()).collect(),
        available_topics: items.iter().map(|item| item.topic.clone()).collect(),
        items,
        ..Default::default()
    }
}

fn click(cx: &mut gpui::VisualTestContext, selector: &'static str) {
    let bounds = cx
        .debug_bounds(selector)
        .unwrap_or_else(|| panic!("missing {selector}"));
    cx.simulate_click(bounds.center(), gpui::Modifiers::default());
    cx.run_until_parked();
}

fn broker(name: &str, id: u64, rates: Option<(f64, f64)>) -> BrokerCurrentMetric {
    let identity = BrokerIdentity {
        cluster: "cluster-a".into(),
        broker_name: name.into(),
        broker_id: id,
        address: format!("{name}-{id}:10911"),
    };
    match rates {
        Some((produce, consume)) => BrokerCurrentMetric::observed(identity, "5.3.2".into(), produce, consume),
        None => BrokerCurrentMetric::unknown(identity, rocketmq_dashboard_common::EndpointAvailability::Unavailable),
    }
}

#[gpui::test]
fn the_current_view_expands_its_rows_and_opens_the_exact_resource(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    fake.queue_topic_current(Ok((0..8)
        .map(|index| TopicCurrentObservation {
            topic: format!("orders-{index}"),
            total_messages: Observed::Observed(1_000 - index),
            produce_tps: Observed::Unknown,
            consume_tps: Observed::Observed(0.),
        })
        .collect()));
    fake.queue_broker_current(Ok(vec![
        broker("broker-a", 0, Some((20., 10.))),
        broker("broker-a", 1, None),
    ]));
    let capture = Rc::new(RefCell::new(None));
    let capturing = capture.clone();
    let services = AppServices::default().with_dashboard_broker_operations(fake.clone());
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let view = cx.new(|cx| DashboardView::new(window, services, 9, cx));
        capturing.replace(Some(view.clone()));
        Root::new(view, window, cx)
    });
    let view = capture.borrow_mut().take().unwrap();
    let routes = Rc::new(RefCell::new(Vec::new()));
    let opened = routes.clone();
    let _subscription = cx.update(|_, app| {
        app.subscribe(&view, move |_, event: &DashboardIntent, _| {
            let DashboardIntent::Navigate(route) = event;
            opened.borrow_mut().push(route.format_path());
        })
    });
    cx.run_until_parked();
    let draw = |cx: &mut gpui::VisualTestContext| {
        let area = size(px(1440.), px(1400.));
        cx.simulate_resize(area);
        cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
    };
    draw(cx);
    // An offline node keeps its row. Its rate is unknown, not zero.
    assert!(cx.debug_bounds("dashboard-throughput-1").is_some());
    assert!(cx.debug_bounds("dashboard-topics-row-4").is_some());
    assert!(cx.debug_bounds("dashboard-topics-row-5").is_none());
    click(cx, "dashboard-more-rows");
    draw(cx);
    assert!(cx.debug_bounds("dashboard-topics-row-7").is_some());
    click(cx, "dashboard-open-topic-1");
    click(cx, "dashboard-tab-brokers");
    draw(cx);
    click(cx, "dashboard-open-broker-1");
    click(cx, "dashboard-view-all");
    assert_eq!(
        *routes.borrow(),
        [
            "/topics/orders-1/overview",
            "/brokers/broker-a-1:10911/overview",
            "/brokers"
        ]
    );
    assert_eq!(
        fake.calls().topic_current_revisions,
        [9],
        "tabs and rows send no request"
    );
}

#[gpui::test]
fn a_first_failure_keeps_the_other_resources_and_retries_alone(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    fake.queue_topic_current(Err(error()));
    fake.queue_broker_current(Ok(vec![broker("broker-a", 0, Some((0., 0.)))]));
    let services = AppServices::default().with_dashboard_broker_operations(fake.clone());
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let view = cx.new(|cx| DashboardView::new(window, services, 9, cx));
        Root::new(view, window, cx)
    });
    cx.run_until_parked();
    let area = size(px(960.), px(1400.));
    cx.simulate_resize(area);
    cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
    assert!(cx.debug_bounds("dashboard-throughput-0").is_some());
    assert!(cx.debug_bounds("dashboard-topic-current-error").is_some());
    let overview = fake.calls().overview_revisions.len();
    fake.queue_topic_current(Ok(Vec::new()));
    click(cx, "retry-dashboard-topic-current");
    let calls = fake.calls();
    assert_eq!(calls.topic_current_revisions.len(), 2);
    assert_eq!(calls.overview_revisions.len(), overview);
}

#[gpui::test]
fn a_failed_broker_read_explains_the_empty_broker_table_and_can_be_retried(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    fake.queue_broker_current(Err(error()));
    let services = AppServices::default().with_dashboard_broker_operations(fake.clone());
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let view = cx.new(|cx| DashboardView::new(window, services, 9, cx));
        Root::new(view, window, cx)
    });
    cx.run_until_parked();
    let area = size(px(960.), px(1400.));
    let draw = |cx: &mut gpui::VisualTestContext| {
        cx.simulate_resize(area);
        cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
    };
    draw(cx);
    click(cx, "dashboard-tab-brokers");
    draw(cx);
    assert!(cx.debug_bounds("dashboard-brokers-error").is_some());
    fake.queue_broker_current(Ok(vec![broker("broker-a", 0, Some((0., 0.)))]));
    click(cx, "retry-dashboard-brokers");
    draw(cx);
    assert!(cx.debug_bounds("dashboard-open-broker-0").is_some());
}

#[gpui::test]
fn key_figures_are_in_one_row_from_840_pixels(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let services =
        AppServices::default().with_dashboard_broker_operations(Arc::new(FakeDashboardBrokerOperations::default()));
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let view = cx.new(|cx| DashboardView::new(window, services, 9, cx));
        Root::new(view, window, cx)
    });
    cx.run_until_parked();
    for (width, columns) in [(640., 2), (839., 2), (840., 4), (1_540., 4)] {
        let area = size(px(width), px(900.));
        cx.simulate_resize(area);
        cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
        let tops = ["Broker", "Topic", "Consumer", "Backlog"].map(|art| {
            let name: &'static str = Box::leak(format!("metric-text-{art}").into_boxed_str());
            cx.debug_bounds(name).unwrap().top()
        });
        let first = tops.iter().filter(|top| **top == tops[0]).count();
        assert_eq!(first, columns, "cards in the first row at {width}px");
    }
}

#[gpui::test]
fn utc_day_topic_and_broker_metric_controls_issue_the_selected_history_queries(cx: &mut gpui::TestAppContext) {
    cx.update(gpui_component::init);
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    fake.queue_topic_current(Ok(vec![TopicCurrentObservation {
        topic: "orders".into(),
        total_messages: Observed::Observed(2),
        produce_tps: Observed::Observed(0.5),
        consume_tps: Observed::Observed(0.0),
    }]));
    fake.queue_broker_current(Ok(vec![BrokerCurrentMetric::observed(
        BrokerIdentity {
            cluster: "c".into(),
            broker_name: "b".into(),
            broker_id: 0,
            address: "b:10911".into(),
        },
        "5.3.2".into(),
        0.5,
        0.0,
    )]));
    let capture = Rc::new(RefCell::new(None));
    let capturing = capture.clone();
    let services = AppServices::default().with_dashboard_broker_operations(fake.clone());
    let (root, cx) = cx.add_window_view(move |window, cx| {
        let view = cx.new(|cx| DashboardView::new(window, services, 9, cx));
        capturing.replace(Some(view.clone()));
        Root::new(view, window, cx)
    });
    let view = capture.borrow_mut().take().unwrap();
    cx.run_until_parked();
    cx.simulate_resize(size(px(1440.), px(1400.)));
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    let initial = fake.calls();
    assert!(initial.topic_history.is_empty() && initial.broker_history.is_empty());
    assert!(initial.count_history.is_empty(), "history is read when it is opened");
    click(cx, "dashboard-view-broker-count");
    assert_eq!(
        fake.calls().count_history.last().unwrap().0,
        HistoryMetricKind::BrokerCount
    );
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "dashboard-view-topics");
    assert_eq!(
        fake.calls().count_history.last().unwrap().0,
        HistoryMetricKind::TopicCount
    );
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    let original_day = cx.read(|app| view.read(app).history_date);
    click(cx, "dashboard-history-previous-day");
    assert_eq!(
        cx.read(|app| view.read(app).history_date),
        original_day.pred_opt().unwrap()
    );
    let day = cx.read(|app| view.read(app).history_date);
    let expected = utc_day_range(day).unwrap();
    assert_eq!(expected.1 - expected.0, 86_399_999);
    assert!(
        fake.calls()
            .count_history
            .iter()
            .next_back()
            .is_some_and(|(_, start, end)| (*start, *end) == expected)
    );
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    fake.queue_topic_history(Ok(vec![HistoryPoint {
        metric: HistoryMetricKind::TopicMessages,
        series_identity: "orders".into(),
        timestamp_epoch_ms: expected.0 + 1_000,
        value: 2.0,
        source_revision: 9,
    }]));
    click(cx, "dashboard-history-topic");
    cx.simulate_keystrokes("down enter");
    cx.run_until_parked();
    assert_eq!(
        cx.read(|app| view.read(app).selected_topic.clone()),
        Some("orders".into())
    );
    assert_eq!(
        fake.calls().topic_history.last().unwrap(),
        &("orders".into(), expected.0, expected.1)
    );
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    assert_eq!(fake.calls().overview_revisions, [9]);
    assert_eq!(fake.calls().topic_current_revisions, [9]);
    let last_success = cx
        .read(|app| view.read(app).store.topic_history.last_updated_epoch_ms())
        .unwrap();
    fake.queue_topic_history(Err(error()));
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "refresh-dashboard-history");
    cx.read(|app| {
        let view = view.read(app);
        assert!(matches!(
            view.store.topic_history.state,
            Loadable::Failed { previous: Some(_), .. }
        ));
        assert_eq!(view.store.topic_history.state.value().unwrap()[0].value, 2.0);
        assert_eq!(view.store.topic_history.last_updated_epoch_ms(), Some(last_success));
    });
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "retry-dashboard-topic-history");
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "dashboard-view-throughput");
    let rates = fake.calls().broker_history;
    assert_eq!(rates.len(), 2, "one read for each line");
    assert_eq!(rates[0].0, HistoryMetricKind::BrokerProduceTps);
    assert_eq!(rates[1].0, HistoryMetricKind::BrokerConsumeTps);
    assert!(
        rates
            .iter()
            .all(|(_, broker, start, end)| (broker, *start, *end) == (&rates[0].1, expected.0, expected.1))
    );
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "dashboard-view-topics");

    // Returning to All topics uses the count metric; it does not sum the twenty sampled Topics.
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "dashboard-history-topic");
    cx.simulate_keystrokes("up enter");
    cx.run_until_parked();
    assert!(cx.read(|app| view.read(app).selected_topic.is_none()));
    assert_eq!(
        fake.calls().count_history.last().unwrap().0,
        HistoryMetricKind::TopicCount
    );
    // A catalog refresh that removes the applied Topic must also select All topics in the widget.
    cx.draw(point(px(0.), px(0.)), size(px(1440.), px(1400.)), |_, _| root.clone());
    click(cx, "dashboard-history-topic");
    cx.simulate_keystrokes("down enter");
    cx.run_until_parked();
    assert_eq!(
        cx.read(|app| view.read(app).selected_topic.clone()),
        Some("orders".into())
    );
    fake.queue_topic_current(Ok(Vec::new()));
    cx.update(|_, app| view.update(app, |view, cx| view.refresh_topic_current(cx)));
    cx.run_until_parked();
    cx.read(|app| {
        let view = view.read(app);
        assert!(view.selected_topic.is_none());
        assert_eq!(view.topic_picker.read(app).selected_value(), Some(&None));
    });
}

#[test]
fn utc_day_ranges_include_the_final_millisecond_and_exclude_the_next_day() {
    let day = chrono::NaiveDate::from_ymd_opt(2026, 10, 29).unwrap();
    let (start, end) = utc_day_range(day).unwrap();
    let next = utc_day_range(day.succ_opt().unwrap()).unwrap().0;
    let points = [start - 1, start, end, next].map(|timestamp_epoch_ms| HistoryPoint {
        metric: HistoryMetricKind::TopicCount,
        series_identity: "cluster".into(),
        timestamp_epoch_ms,
        value: 0.0,
        source_revision: 1,
    });
    let filtered = rocketmq_dashboard_common::filter_history_range(&points, start, end);
    assert_eq!(
        filtered
            .iter()
            .map(|point| point.timestamp_epoch_ms)
            .collect::<Vec<_>>(),
        [start, end]
    );
}

fn rate_points(metric: HistoryMetricKind, start: u64, values: &[(u64, f64)]) -> Vec<HistoryPoint> {
    values
        .iter()
        .map(|(offset, value)| HistoryPoint {
            metric,
            series_identity: "broker".into(),
            timestamp_epoch_ms: start + offset,
            value: *value,
            source_revision: 9,
        })
        .collect()
}

struct HistoryPage {
    fake: Arc<FakeDashboardBrokerOperations>,
    view: Entity<DashboardView>,
    root: Entity<Root>,
}

impl HistoryPage {
    /// Opens the page with collection on and two Brokers that differ in their ID only.
    fn open(cx: &mut gpui::TestAppContext) -> (Self, &mut gpui::VisualTestContext) {
        cx.update(gpui_component::init);
        let fake = Arc::new(FakeDashboardBrokerOperations::default());
        fake.collect_history_every(60);
        fake.queue_broker_current(Ok(vec![
            broker("broker-a", 0, Some((2., 1.))),
            broker("broker-a", 1, Some((1., 1.))),
        ]));
        let capture = Rc::new(RefCell::new(None));
        let capturing = capture.clone();
        let services = AppServices::default().with_dashboard_broker_operations(fake.clone());
        let (root, cx) = cx.add_window_view(move |window, cx| {
            let view = cx.new(|cx| DashboardView::new(window, services, 9, cx));
            capturing.replace(Some(view.clone()));
            Root::new(view, window, cx)
        });
        let view = capture.borrow_mut().take().unwrap();
        cx.run_until_parked();
        let page = Self { fake, view, root };
        page.draw(1_440., cx);
        (page, cx)
    }

    fn draw(&self, width: f32, cx: &mut gpui::VisualTestContext) {
        let area = size(px(width), px(1_600.));
        cx.simulate_resize(area);
        for _ in 0..2 {
            cx.draw(point(px(0.), px(0.)), area, |_, _| self.root.clone());
        }
    }

    fn click(&self, selector: &'static str, cx: &mut gpui::VisualTestContext) {
        click(cx, selector);
        self.draw(1_440., cx);
    }

    fn read<T>(&self, cx: &gpui::VisualTestContext, read: impl FnOnce(&DashboardView) -> T) -> T {
        cx.read(|app| read(self.view.read(app)))
    }
}

#[gpui::test]
fn one_failed_rate_keeps_the_other_line_and_a_new_broker_drops_both(cx: &mut gpui::TestAppContext) {
    let (page, cx) = HistoryPage::open(cx);
    // Collected samples open the trend without a click.
    assert_eq!(page.read(cx, DashboardView::shown_view), MainView::Throughput);
    let first = page.read(cx, |view| view.selected_broker.clone()).unwrap();
    assert_eq!(first.broker_id, 0);

    page.click("dashboard-history-previous-day", cx);
    let day = page.read(cx, |view| view.history_date);
    let (start, end) = utc_day_range(day).unwrap();
    let hour = end - 3_600_000;
    page.fake.queue_broker_history(Ok(rate_points(
        HistoryMetricKind::BrokerProduceTps,
        hour,
        &[(60_000, 4.), (120_000, 6.)],
    )));
    page.fake.queue_broker_history(Err(error()));
    page.click("refresh-dashboard-history", cx);
    assert!(cx.debug_bounds("dashboard-history-chart").is_some());
    assert!(cx.debug_bounds("dashboard-broker-consume-history-error").is_some());
    assert!(cx.debug_bounds("dashboard-broker-produce-history-error").is_none());

    // The retry reads the failed line alone.
    let before = page.fake.calls().broker_history.len();
    page.fake.queue_broker_history(Ok(rate_points(
        HistoryMetricKind::BrokerConsumeTps,
        hour,
        &[(60_000, 0.)],
    )));
    page.click("retry-dashboard-broker-consume-history", cx);
    let calls = page.fake.calls().broker_history;
    assert_eq!(calls.len(), before + 1);
    let retry = calls.last().unwrap();
    assert_eq!(
        (retry.0, &retry.1, retry.2, retry.3),
        (HistoryMetricKind::BrokerConsumeTps, &first, start, end)
    );

    // A late answer of the first Broker must not reach the second one.
    let late = cx.update(|_, app| {
        page.view
            .update(app, |view, _| view.store.broker_produce_history.begin(9).unwrap())
    });
    let second = BrokerIdentity {
        broker_id: 1,
        address: "broker-a-1:10911".into(),
        ..first
    };
    cx.update(|_, app| {
        page.view
            .update(app, |view, cx| view.select_history_broker(second.clone(), cx))
    });
    cx.run_until_parked();
    cx.update(|_, app| {
        page.view.update(app, |view, _| {
            let points = rate_points(HistoryMetricKind::BrokerProduceTps, hour, &[(0, 99.)]);
            assert!(!view.store.broker_produce_history.finish(late, 9, Ok(Some(points))));
            assert!(view.store.broker_produce_history.state.value().is_none());
            assert!(view.store.broker_consume_history.state.value().is_none());
        });
    });
    let calls = page.fake.calls().broker_history;
    assert!(calls[calls.len() - 2..].iter().all(|call| call.1 == second));
}

#[gpui::test]
fn the_window_stays_in_the_day_and_samples_are_read_with_pointer_and_keyboard(cx: &mut gpui::TestAppContext) {
    let (page, cx) = HistoryPage::open(cx);
    page.click("dashboard-history-previous-day", cx);
    let day = page.read(cx, |view| view.history_date);
    let (start, end) = utc_day_range(day).unwrap();
    let last = end - 60_000;
    let points = |metric| {
        rate_points(
            metric,
            start,
            &[(0, 1.), (last - start - 60_000, 2.), (last - start, 3.)],
        )
    };
    page.fake
        .queue_broker_history(Ok(points(HistoryMetricKind::BrokerProduceTps)));
    page.fake
        .queue_broker_history(Ok(points(HistoryMetricKind::BrokerConsumeTps)));
    page.click("refresh-dashboard-history", cx);
    assert_eq!(page.read(cx, DashboardView::chart_window), (end - 3_600_000, end));

    let chart = cx.debug_bounds("dashboard-history-chart").unwrap();
    cx.simulate_mouse_move(
        point(chart.right() - px(30.), chart.center().y),
        None,
        gpui::Modifiers::default(),
    );
    assert_eq!(page.read(cx, |view| view.chart.inspected), Some(last));
    let calls = page.fake.calls().broker_history.len();
    page.click("dashboard-span-day", cx);
    assert_eq!(page.read(cx, |view| view.chart.span), Span::Day);
    assert_eq!(page.read(cx, DashboardView::chart_window), (start, end));
    assert_eq!(
        page.fake.calls().broker_history.len(),
        calls,
        "a window needs no new read"
    );

    cx.update(|window, app| page.view.read(app).chart.focus.clone().focus(window));
    page.draw(1_440., cx);
    for (key, time) in [
        ("left", last - 60_000),
        ("home", start),
        ("right", last - 60_000),
        ("end", last),
    ] {
        cx.simulate_keystrokes(key);
        page.draw(1_440., cx);
        assert_eq!(page.read(cx, |view| view.chart.inspected), Some(time), "after {key}");
    }
}

#[gpui::test]
fn exact_values_are_paged_and_fit_at_compact_and_fullscreen_sizes(cx: &mut gpui::TestAppContext) {
    let (page, cx) = HistoryPage::open(cx);
    page.click("dashboard-history-previous-day", cx);
    let day = page.read(cx, |view| view.history_date);
    let hour = utc_day_range(day).unwrap().1 - 3_600_000;
    let values = (0..30).map(|index| (index * 60_000, 0.25)).collect::<Vec<_>>();
    page.fake
        .queue_broker_history(Ok(rate_points(HistoryMetricKind::BrokerProduceTps, hour, &values)));
    page.click("refresh-dashboard-history", cx);
    page.click("dashboard-history-points", cx);
    assert!(cx.debug_bounds("dashboard-points-row-23").is_some());
    assert!(cx.debug_bounds("dashboard-points-row-24").is_none());
    page.click("dashboard-points-older", cx);
    assert_eq!(page.read(cx, |view| view.chart.page), 1);
    page.click("dashboard-points-newer", cx);
    assert_eq!(page.read(cx, |view| view.chart.page), 0);
    for width in [640., 960., 1_440., 2_560.] {
        page.draw(width, cx);
        let panel = cx.debug_bounds("dashboard-main-panel").unwrap();
        assert!(panel.left() >= px(0.) && panel.right() <= px(width));
        for selector in [
            "dashboard-history-chart",
            "dashboard-history-window",
            "dashboard-history-value-1",
            "dashboard-points",
            "refresh-dashboard-history",
        ] {
            let bounds = cx.debug_bounds(selector).unwrap();
            assert!(
                bounds.left() >= panel.left() && bounds.right() <= panel.right(),
                "{selector} leaves the panel at {width}px"
            );
        }
        let chart = cx.debug_bounds("dashboard-history-chart").unwrap();
        assert!(
            chart.size.width >= panel.size.width - px(50.),
            "narrow chart at {width}px"
        );
    }
}

#[gpui::test]
fn the_ranking_opens_the_progress_of_a_group_and_shows_what_it_cannot_know(cx: &mut gpui::TestAppContext) {
    use crate::infrastructure::admin_provider::{BacklogRanking, RankedGroup};
    let (page, cx) = HistoryPage::open(cx);
    let set = |ranking: Option<BacklogRanking>, cx: &mut gpui::VisualTestContext| {
        cx.update(|_, app| {
            page.view.update(app, |view, cx| {
                view.store.overview.replace(DashboardOverviewLoad {
                    overview: DashboardOverview::default(),
                    failed_resources: 0,
                    backlog_ranking: ranking,
                });
                cx.notify();
            })
        });
    };
    let group = |name: &str, backlog| RankedGroup {
        group: name.into(),
        backlog,
        system: false,
    };
    let complete = BacklogRanking {
        groups: vec![group("payments", 30), group(&"long-group-name-".repeat(12), 12)],
        unknown_groups: 0,
        discovery_complete: true,
    };
    set(Some(complete.clone()), cx);
    let requests = page.fake.calls().overview_revisions.len();
    let routes = Rc::new(RefCell::new(Vec::new()));
    let opened = routes.clone();
    let _subscription = cx.update(|_, app| {
        app.subscribe(&page.view, move |_, event: &DashboardIntent, _| {
            let DashboardIntent::Navigate(route) = event;
            opened.borrow_mut().push(route.format_path());
        })
    });
    for (width, ratio) in [
        (1_440., Some(1.96)),
        (1_240., Some(1.85)),
        (900., Some(1.8)),
        (700., None),
    ] {
        page.draw(width, cx);
        let main = cx.debug_bounds("dashboard-main-panel").unwrap();
        let ranking = cx.debug_bounds("dashboard-ranking").unwrap();
        match ratio {
            Some(ratio) => {
                assert!(
                    (main.size.width / ranking.size.width - ratio).abs() < 0.02,
                    "at {width}px"
                );
                assert_eq!((main.top(), main.bottom()), (ranking.top(), ranking.bottom()));
            }
            None => assert!(ranking.top() > main.bottom() && ranking.size.width == main.size.width),
        }
    }
    page.draw(1_440., cx);
    assert!(cx.debug_bounds("dashboard-ranking-unknown").is_none());
    assert!(cx.debug_bounds("dashboard-ranking-incomplete").is_none());
    page.click("dashboard-ranked-group-0", cx);
    page.click("dashboard-ranking-all", cx);
    assert_eq!(*routes.borrow(), ["/consumers/payments/progress", "/consumers"]);

    set(
        Some(BacklogRanking {
            unknown_groups: 2,
            discovery_complete: false,
            ..complete
        }),
        cx,
    );
    page.draw(1_440., cx);
    assert!(cx.debug_bounds("dashboard-ranking-unknown").is_some());
    assert!(cx.debug_bounds("dashboard-ranking-incomplete").is_some());
    set(None, cx);
    page.draw(1_440., cx);
    assert!(cx.debug_bounds("dashboard-ranking-failed").is_some());
    assert_eq!(page.fake.calls().overview_revisions.len(), requests);
}
