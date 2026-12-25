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

//! Paths across pages. Following a link never starts a search or a write.

use std::sync::Arc;

use rocketmq_dashboard_common::{
    ConnectionScope, ConsumerIdentity, ConsumerObservation, ConsumerProgress, ConsumerProgressRow, TopologyNodeId,
};

use super::{detail_routes_tests::Shell, tests::broker_item};
use crate::{
    features::consumers::ConsumersView,
    route::{AppRoute, BrokerTab, ConsumerTab, RouteKey, TopicTab},
    services::{
        AppServices, ConfigRouteTransition, ConfigUpdatePhase, ConfigUpdated,
        consumers::test_support::FakeConsumerBackend,
        dlq::test_support::{self as dead_letters, FakeDlqBackend, group_inventory},
        messages::test_support::{self as messages, FakeMessageBackend},
        topology::test_support::FakeTopologyBackend,
    },
};

const BROKER: &str = "127.0.0.1:10911";

fn key(value: &str) -> RouteKey {
    RouteKey::parse(value).unwrap()
}

fn progress_route() -> AppRoute {
    AppRoute::ConsumerDetail {
        group: key("group-a"),
        tab: ConsumerTab::Progress,
    }
}

fn topic_route(topic: &str) -> AppRoute {
    AppRoute::TopicDetail {
        topic: key(topic),
        tab: TopicTab::Overview,
    }
}

fn progress() -> ConsumerObservation<ConsumerProgress> {
    let row = |topic: &str, delta| ConsumerProgressRow {
        topic: topic.into(),
        broker_name: "broker-a".into(),
        queue_id: 0,
        broker_offset: 1_000,
        consumer_offset: 1_000 - delta,
        delta,
        last_timestamp: 0,
    };
    ConsumerObservation::Complete(ConsumerProgress::from_rows(
        ConsumerIdentity::parse("group-a").unwrap(),
        vec![row("orders", 60), row("audit", 5)],
    ))
}

fn route(shell: &mut Shell) -> AppRoute {
    let dashboard = shell.dashboard.clone();
    shell.cx.read(|app| dashboard.read(app).history.current().clone())
}

fn click(shell: &mut Shell, selector: &'static str) {
    shell.draw();
    let bounds = shell
        .cx
        .debug_bounds(selector)
        .unwrap_or_else(|| panic!("missing control {selector}"));
    shell.cx.simulate_click(bounds.center(), gpui::Modifiers::default());
    shell.cx.run_until_parked();
}

fn back(shell: &mut Shell) {
    shell.act(|view, window, cx| view.back(window, cx));
}

fn shown_topics(shell: &mut Shell) -> Vec<String> {
    let dashboard = shell.dashboard.clone();
    shell.cx.read(|app| {
        let view: &ConsumersView = dashboard.read(app).legacy_pages.consumers.read(app);
        let rows = view.detail_for_test().unwrap().read(app).progress_rows_for_test();
        rows.into_iter().map(|(topic, ..)| topic).collect()
    })
}

fn open(services: impl FnOnce(AppServices) -> AppServices, cx: &mut gpui::TestAppContext) -> Shell {
    Shell::open_services(1680., vec![broker_item(BROKER)], services, cx)
}

#[gpui::test]
fn progress_leads_to_a_message_draft_and_back_to_the_same_group_and_topic(cx: &mut gpui::TestAppContext) {
    let consumers = Arc::new(FakeConsumerBackend::default());
    for _ in 0..2 {
        consumers.queue_progress(Ok(progress()));
    }
    let search = Arc::new(FakeMessageBackend::default());
    let (group_backend, message_backend) = (consumers.clone(), search.clone());
    let mut shell = open(
        |services| {
            services
                .with_consumer_backend(group_backend)
                .with_message_backend(message_backend)
        },
        cx,
    );
    shell.go(&progress_route());
    click(&mut shell, "consumer-progress-topic-1");
    assert_eq!(shown_topics(&mut shell), ["audit"]);
    click(&mut shell, "consumer-progress-query-messages");
    assert_eq!(route(&mut shell), AppRoute::Messages);
    let dashboard = shell.dashboard.clone();
    shell.cx.read(|app| {
        let page = dashboard.read(app).legacy_pages.messages.read(app);
        assert_eq!(page.topic_input().read(app).value(), "audit");
        assert!(page.search_is_idle());
    });
    back(&mut shell);
    assert_eq!(route(&mut shell), progress_route());
    assert_eq!(shown_topics(&mut shell), ["audit"], "the chosen Topic is still chosen");
    assert!(search.calls().query.is_empty(), "only Search reads messages");
}

#[gpui::test]
fn topology_opens_a_node_and_keeps_its_selection_for_the_way_back(cx: &mut gpui::TestAppContext) {
    let topology = Arc::new(FakeTopologyBackend::default());
    let mut shell = open(|services| services.with_topology_backend(topology), cx);
    shell.cx.deactivate_window();
    shell.cx.update(|window, _| window.activate_window());
    shell.go(&AppRoute::Topology);
    let page = {
        let dashboard = shell.dashboard.clone();
        shell.cx.read(|app| dashboard.read(app).legacy_pages.topology.clone())
    };
    for (node, target) in [
        (TopologyNodeId::Topic("orders".into()), topic_route("orders")),
        (TopologyNodeId::Producer("producer-a".into()), AppRoute::Producers),
    ] {
        shell.act(|_, _, cx| page.update(cx, |page, _| page.store.select(node.clone())));
        click(&mut shell, "topology-open-entity");
        assert_eq!(route(&mut shell), target);
        back(&mut shell);
        assert_eq!(route(&mut shell), AppRoute::Topology);
        let selection = shell.cx.read(|app| page.read(app).store.selection.clone());
        assert_eq!(selection.unwrap().node, node);
    }
}

#[gpui::test]
fn a_dead_letter_leads_to_its_search_group_and_topic_without_a_search_and_not_past_a_sign_out(
    cx: &mut gpui::TestAppContext,
) {
    let search = Arc::new(FakeMessageBackend::default());
    let mut found = messages::page();
    found.rows[0].identity = dead_letters::row(1).metadata.identity;
    search.queue_query(Ok(found));
    let dlq = Arc::new(FakeDlqBackend::default());
    dlq.queries.lock().unwrap().push_back(Ok(dead_letters::page()));
    let consumers = Arc::new(FakeConsumerBackend::default());
    for _ in 0..4 {
        consumers.queue_inventory(Ok(group_inventory()));
    }
    let (message_backend, dlq_backend) = (search.clone(), dlq.clone());
    let mut shell = open(
        |services| {
            services
                .with_consumer_backend(consumers)
                .with_message_backend(message_backend)
                .with_dlq_backend(dlq_backend)
        },
        cx,
    );
    // The configuration behind these fakes has revision 0.
    shell.act(|view, window, cx| {
        view.legacy_pages
            .dlq
            .update(cx, |page, cx| page.set_revision(0, window, cx));
    });
    shell.act(|view, window, cx| view.open_message_search("%DLQ%group-a", window, cx));
    click(&mut shell, "message-search");
    click(&mut shell, "message-open-row-0");
    click(&mut shell, "message-link-1");
    assert_eq!(route(&mut shell), AppRoute::DlqMessages);
    assert!(dlq.calls().queries.is_empty(), "the operator starts the search");
    click(&mut shell, "dlq-search");
    let queries = dlq.calls().queries;
    assert_eq!(queries.len(), 1);
    assert_eq!(queries[0].consumer_group, "group-a");
    assert_eq!(
        queries[0].message_id.as_deref(),
        Some(dead_letters::row(1).metadata.identity.message_id.as_str())
    );
    let stored = dead_letters::row(1).metadata.store_timestamp;
    assert!((queries[0].begin..=queries[0].end).contains(&stored));
    click(&mut shell, "dlq-open-0");
    click(&mut shell, "message-link-0");
    assert_eq!(
        route(&mut shell),
        topic_route("orders"),
        "the original Topic, not the DLQ Topic"
    );
    back(&mut shell);
    let dashboard = shell.dashboard.clone();
    assert!(
        shell
            .cx
            .read(|app| dashboard.read(app).legacy_pages.dlq.read(app).query_is_idle()),
        "messages are not kept while another page is open"
    );
    // The group page leads to the same search, but without an ID of an earlier message.
    shell.go(&AppRoute::ConsumerDetail {
        group: key("group-a"),
        tab: ConsumerTab::Overview,
    });
    click(&mut shell, "consumer-query-dlq");
    assert_eq!(route(&mut shell), AppRoute::DlqMessages);
    assert_eq!(dlq.calls().queries.len(), 1);
    assert_eq!(search.calls().query.len(), 1);
    assert!(dlq.calls().consumes.is_empty());
    shell.act(|view, window, cx| view.sign_out(window, cx));
    shell.cx.read(|app| {
        let dashboard = dashboard.read(app);
        assert_eq!(dashboard.history.back_target(), None);
        assert_eq!(dashboard.history.forward_target(), None);
    });
}

#[gpui::test]
fn another_connection_drops_the_details_of_the_history_and_a_new_timeout_keeps_them(cx: &mut gpui::TestAppContext) {
    let mut shell = open(|services| services, cx);
    let detail = AppRoute::BrokerDetail {
        broker: key(BROKER),
        tab: BrokerTab::Runtime,
    };
    shell.go(&AppRoute::Brokers);
    shell.go(&detail);
    shell.go(&AppRoute::OpsSettings);
    let changed = |shell: &mut Shell| {
        shell.act(|view, window, cx| {
            let event = ConfigUpdated {
                revision: view.configuration_revision + 1,
                phase: ConfigUpdatePhase::Invalidated,
                route_transition: ConfigRouteTransition::None,
            };
            view.handle_config_updated(event, window, cx);
        });
        let dashboard = shell.dashboard.clone();
        shell.cx.read(|app| dashboard.read(app).history.back_target().cloned())
    };
    assert_eq!(changed(&mut shell), Some(detail));
    shell.act(|view, _, _| view.source = Some((ConnectionScope::Proxy, None, Some("127.0.0.1:8081".into()))));
    assert_eq!(changed(&mut shell), Some(AppRoute::Brokers));
    assert_eq!(route(&mut shell), AppRoute::OpsSettings);
}
