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
//! List panels: a toolbar, a scrolling body and a pager. The three kinds of paging differ in what
use rocketmq_dashboard_common::{ConsumerDiagnosticKind, ConsumerDiagnosticPayload, ConsumerUnknownReason};

use super::*;
use crate::{
    features::consumer_detail::ConsumerDetail,
    state::{UiError, UiErrorCode},
};

fn row(topic: &str, broker: &str, queue: i32, delta: i64) -> ConsumerProgressRow {
    ConsumerProgressRow {
        topic: topic.into(),
        broker_name: broker.into(),
        queue_id: queue,
        broker_offset: 1_000_000,
        consumer_offset: 1_000_000 - delta,
        delta,
        last_timestamp: 0,
    }
}

fn observed(rows: Vec<ConsumerProgressRow>) -> ConsumerObservation<ConsumerProgress> {
    ConsumerObservation::Complete(ConsumerProgress::from_rows(group(), rows))
}

fn named(name: &str, lag: ConsumerObservation<i64>) -> ConsumerGroupObservation {
    ConsumerGroupObservation {
        identity: ConsumerIdentity::parse(name).unwrap(),
        lag,
        ..group_observation()
    }
}

fn open_tab(
    view: &Entity<ConsumersView>,
    name: &str,
    tab: ConsumerTab,
    cx: &mut gpui::VisualTestContext,
) -> Entity<ConsumerDetail> {
    cx.update(|window, app| view.update(app, |view, cx| view.open_route(name, tab, window, cx)));
    cx.run_until_parked();
    cx.read(|app| view.read(app).detail_for_test().unwrap())
}

fn queues(detail: &Entity<ConsumerDetail>, cx: &mut gpui::VisualTestContext) -> Vec<(String, String, i32, i64)> {
    cx.read(|app| detail.read(app).progress_rows_for_test())
}

#[gpui::test]
fn progress_separates_equal_queue_numbers_and_keeps_the_chosen_topic_after_a_refresh(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeConsumerBackend::default());
    backend.queue_inventory(Ok(inventory(vec![group_observation()])));
    let (root, cx, view) = mount(cx, AppServices::default().with_consumer_backend(backend.clone()));
    cx.run_until_parked();
    let rows = |audit: i64| {
        let mut rows = vec![
            row("orders", "broker-a", 0, 40),
            row("orders", "broker-b", 0, 60),
            row("orders", "broker-a", 1, 0),
            row("audit", "broker-a", 0, audit),
        ];
        rows.extend((1..=24).map(|queue| row("audit", "broker-a", queue, 0)));
        rows
    };
    backend.queue_progress(Ok(observed(rows(-5))));
    let detail = open_tab(&view, group().as_str(), ConsumerTab::Progress, cx);
    draw(&root, cx, 1600., 1400.);
    // Queue 0 of both Brokers is shown, and the one that is further behind comes first.
    let expected = |broker: &str, delta| ("orders".to_owned(), broker.to_owned(), 0, delta);
    assert_eq!(
        queues(&detail, cx),
        [expected("broker-b", 60), expected("broker-a", 40)]
    );
    for selector in [
        "consumer-progress-bar-0",
        "consumer-progress-bar-1",
        "consumer-progress-row-1",
    ] {
        assert!(cx.debug_bounds(selector).is_some(), "{selector}");
    }
    assert!(cx.debug_bounds("consumer-progress-bar-2").is_none());
    assert!(cx.debug_bounds("consumer-progress-row-2").is_none());

    click_debug(cx, "consumer-progress-topic-1");
    assert!(
        queues(&detail, cx).is_empty(),
        "a negative lag is not a queue that is behind"
    );
    draw(&root, cx, 1600., 1400.);
    click_debug(cx, "consumer-progress-all-queues");
    let all = queues(&detail, cx);
    assert_eq!((all.len(), all.last().unwrap().3), (25, -5));
    draw(&root, cx, 1600., 1400.);
    assert!(cx.debug_bounds("consumer-progress-row-19").is_some());
    assert!(
        cx.debug_bounds("consumer-progress-row-20").is_none(),
        "rows are shown in pages"
    );

    backend.queue_progress(Ok(observed(rows(9))));
    cx.update(|_, app| detail.update(app, |detail, cx| detail.retry_active(cx)));
    cx.run_until_parked();
    let first = queues(&detail, cx)[0].clone();
    assert_eq!(first, ("audit".into(), "broker-a".into(), 0, 9));
}

#[gpui::test]
fn list_headers_sort_and_filters_apply_without_another_request(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeConsumerBackend::default());
    let mut system = named("system", ConsumerObservation::Complete(7));
    system.category = ConsumerCategory::System;
    system.connection_state = ConsumerObservation::Complete(ConsumerConnectionState::Connected);
    let unknown = named(
        "unknown",
        ConsumerObservation::Unknown {
            reason: ConsumerUnknownReason::Unavailable,
        },
    );
    backend.queue_inventory(Ok(inventory(vec![
        unknown,
        named("b-zero", ConsumerObservation::Complete(0)),
        named("a-zero", ConsumerObservation::Complete(0)),
        system,
    ])));
    let (root, cx, view) = mount(cx, AppServices::default().with_consumer_backend(backend.clone()));
    let names = |cx: &mut gpui::VisualTestContext| {
        cx.read(|app| {
            let page = view.read(app).store.page();
            page.items
                .iter()
                .map(|item| item.identity.as_str().to_owned())
                .collect::<Vec<_>>()
        })
    };
    draw(&root, cx, 1600., 900.);
    assert_eq!(names(cx), ["system", "a-zero", "b-zero", "unknown"]);
    click_debug(cx, "sort-lag");
    assert_eq!(names(cx), ["a-zero", "b-zero", "system", "unknown"]);
    draw(&root, cx, 1600., 900.);
    click_debug(cx, "sort-group");
    assert_eq!(names(cx), ["a-zero", "b-zero", "system", "unknown"]);
    draw(&root, cx, 1600., 900.);
    click_debug(cx, "sort-group");
    assert_eq!(names(cx), ["unknown", "system", "b-zero", "a-zero"]);

    let (keyword, connection, category) = cx.read(|app| view.read(app).filters_for_test());
    let pick = |index: usize| Some(gpui_component::IndexPath::default().row(index));
    cx.update(|window, app| {
        connection.update(app, |picker, cx| {
            picker.set_selected_index(pick(1), window, cx);
            let value = picker.selected_value().cloned();
            cx.emit(gpui_component::select::SelectEvent::Confirm(value));
        })
    });
    assert_eq!(names(cx), ["system"]);
    cx.update(|window, app| {
        category.update(app, |picker, cx| {
            picker.set_selected_index(pick(1), window, cx);
            let value = picker.selected_value().cloned();
            cx.emit(gpui_component::select::SelectEvent::Confirm(value));
        })
    });
    assert!(names(cx).is_empty());

    // Opening and closing a detail keeps the filters and the order.
    cx.update(|window, app| keyword.update(app, |input, cx| input.focus(window, cx)));
    draw(&root, cx, 1600., 900.);
    cx.simulate_input("zero");
    assert!(names(cx).is_empty());
    cx.update(|window, app| view.update(app, |view, cx| view.clear_for_environment(8, window, cx)));
    cx.read(|app| {
        assert_eq!(connection.read(app).selected_value(), Some(&None));
        assert_eq!(category.read(app).selected_value(), Some(&None));
        assert_eq!(keyword.read(app).value(), "");
    });
    assert_eq!(backend.calls().inventory.len(), 1);
}

#[gpui::test]
fn a_failed_diagnostic_can_be_retried_and_a_late_one_never_reaches_another_group(cx: &mut gpui::TestAppContext) {
    let backend = Arc::new(FakeConsumerBackend::default());
    let other = named("other", ConsumerObservation::Complete(0));
    backend.queue_inventory(Ok(inventory(vec![group_observation(), other])));
    let (root, cx, view) = mount(cx, AppServices::default().with_consumer_backend(backend.clone()));
    cx.run_until_parked();
    backend.queue_clients(Ok(clients()));
    let detail = open_tab(&view, group().as_str(), ConsumerTab::Clients, cx);
    draw(&root, cx, 1600., 1400.);
    backend.queue_diagnostic(Err(UiError::new("Client is busy.", UiErrorCode::Connection, true)));
    click_debug(cx, "consumer-jstack-0");
    draw(&root, cx, 1600., 1400.);
    let reply = backend.queue_pending_diagnostic();
    click_debug(cx, "retry-consumer-diagnostic");
    let calls = backend.calls().diagnostic;
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[1].1.kind, ConsumerDiagnosticKind::Jstack);
    assert_eq!(calls[1].1.client.as_str(), "client-a");

    backend.queue_clients(Ok(clients()));
    let next = open_tab(&view, "other", ConsumerTab::Clients, cx);
    let payload = ConsumerDiagnosticPayload::new(Vec::new(), Some("private-jstack".into()), false);
    assert!(reply.send(Ok(payload)).is_err(), "the request ends with its group");
    cx.run_until_parked();
    for detail in [&detail, &next] {
        assert!(cx.read(|app| matches!(detail.read(app).store.diagnostic.state, Loadable::Idle)));
    }
}
