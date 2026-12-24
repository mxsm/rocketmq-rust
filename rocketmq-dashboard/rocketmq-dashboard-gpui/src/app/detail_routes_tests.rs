// Copyright 2025 The RocketMQ Rust Authors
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

use std::{cell::RefCell, rc::Rc, sync::Arc};

use gpui::{AppContext as _, Entity, VisualTestContext, point, px, size};
use gpui_component::{Root, WindowExt as _};

use super::{
    RocketmqDashboard,
    tests::{broker_item, services, topic_item},
};
use crate::{
    route::{AppRoute, BrokerTab, ConsumerTab, RouteKey, TopicTab},
    services::{
        FakeAuthService, StartupSnapshot, dashboard_broker::test_support::FakeDashboardBrokerOperations,
        dlq::test_support::group_inventory,
    },
};

const BROKER: &str = "127.0.0.1:10911";

struct Shell {
    dashboard: Entity<RocketmqDashboard>,
    root: Entity<Root>,
    cx: VisualTestContext,
}

impl Shell {
    /// Opens the main shell with one Broker, Topic and consumer group already listed.
    fn open(cx: &mut gpui::TestAppContext) -> Self {
        cx.update(gpui_component::init);
        let brokers = Arc::new(FakeDashboardBrokerOperations::default());
        for _ in 0..8 {
            brokers.queue_inventory(Ok(vec![broker_item(BROKER)]));
        }
        let services = services(
            StartupSnapshot {
                configuration_revision: 1,
                login_required: false,
                has_valid_session: false,
            },
            FakeAuthService::authenticated(),
        )
        .with_dashboard_broker_operations(brokers);
        let capture = Rc::new(RefCell::new(None));
        let captured = capture.clone();
        let window = cx.add_window(move |window, cx| {
            let dashboard = cx.new(|cx| RocketmqDashboard::with_services(window, services, cx));
            captured.replace(Some(dashboard.clone()));
            Root::new(dashboard, window, cx)
        });
        let root = window.root(cx).unwrap();
        let mut cx = VisualTestContext::from_window(window.into(), cx);
        cx.run_until_parked();
        let dashboard = capture.borrow_mut().take().unwrap();
        cx.update(|_, app| {
            let pages = &dashboard.read(app).legacy_pages;
            let (topics, consumers) = (pages.topics.clone(), pages.consumers.clone());
            topics.update(app, |view, _| {
                view.store.replace_inventory(rocketmq_dashboard_common::TopicInventory {
                    items: vec![topic_item("orders")],
                    targets: Vec::new(),
                    completeness: rocketmq_dashboard_common::TopicCompleteness::Complete,
                    failures: Vec::new(),
                });
            });
            consumers.update(app, |view, _| view.store.inventory.replace(group_inventory()));
        });
        Self { dashboard, root, cx }
    }

    fn act(
        &mut self,
        action: impl FnOnce(&mut RocketmqDashboard, &mut gpui::Window, &mut gpui::Context<RocketmqDashboard>),
    ) {
        let dashboard = self.dashboard.clone();
        self.cx
            .update(|window, app| dashboard.update(app, |view, cx| action(view, window, cx)));
        self.cx.run_until_parked();
    }

    fn go(&mut self, route: &AppRoute) {
        self.act(|view, window, cx| view.navigate(route.clone(), window, cx));
    }

    fn draw(&mut self) {
        let root = self.root.clone();
        for _ in 0..2 {
            self.cx
                .draw(point(px(0.), px(0.)), size(px(960.), px(640.)), |_, _| root.clone());
        }
    }

    fn escape(&mut self) {
        self.draw();
        self.cx.simulate_keystrokes("escape");
        self.cx.run_until_parked();
    }

    #[track_caller]
    fn assert_at(&mut self, route: &AppRoute, sheet: bool) {
        let current = self.cx.read(|app| self.dashboard.read(app).history.current().clone());
        assert_eq!(&current, route);
        assert_eq!(
            self.cx.update(|window, app| window.has_active_sheet(app)),
            sheet,
            "{route}"
        );
    }
}

fn details() -> [(AppRoute, AppRoute); 3] {
    [
        (
            AppRoute::Brokers,
            AppRoute::BrokerDetail {
                broker: RouteKey::parse(BROKER).unwrap(),
                tab: BrokerTab::Runtime,
            },
        ),
        (
            AppRoute::Topics,
            AppRoute::TopicDetail {
                topic: RouteKey::parse("orders").unwrap(),
                tab: TopicTab::Stats,
            },
        ),
        (
            AppRoute::Consumers,
            AppRoute::ConsumerDetail {
                group: RouteKey::parse("group-a").unwrap(),
                tab: ConsumerTab::Clients,
            },
        ),
    ]
}

#[gpui::test]
fn dismissing_a_detail_returns_every_list_route_after_earlier_programmatic_closes(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    for (list, detail) in details() {
        shell.go(&list);
        shell.go(&detail);
        shell.assert_at(&detail, true);
        for _ in 0..2 {
            shell.act(|view, window, cx| view.back(window, cx));
            shell.assert_at(&list, false);
            shell.act(|view, window, cx| view.forward(window, cx));
            shell.assert_at(&detail, true);
        }
        shell.escape();
        shell.assert_at(&list, false);

        shell.go(&detail);
        shell.assert_at(&detail, true);
        shell.escape();
        shell.assert_at(&list, false);
    }
}

#[gpui::test]
fn moving_between_details_of_different_pages_keeps_the_routed_detail_visible(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    let details = details().map(|(_, detail)| detail);
    for detail in &details {
        shell.go(detail);
        shell.assert_at(detail, true);
    }
    for detail in details.iter().rev().skip(1) {
        shell.act(|view, window, cx| view.back(window, cx));
        shell.assert_at(detail, true);
    }
    for detail in &details[1..] {
        shell.act(|view, window, cx| view.forward(window, cx));
        shell.assert_at(detail, true);
    }
    shell.escape();
    shell.assert_at(&AppRoute::Consumers, false);
}

#[gpui::test]
fn deleting_a_group_leaves_its_detail_route(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    let (list, detail) = details()[2].clone();
    shell.go(&list);
    shell.go(&detail);
    shell.act(|view, _, cx| {
        let detail = view.legacy_pages.consumers.read(cx).detail_for_test().unwrap();
        detail.update(cx, |_, cx| {
            let mut inventory = group_inventory();
            inventory.groups.clear();
            cx.emit(crate::features::consumer_detail::ConsumerDetailIntent::Deleted(
                inventory,
            ));
        });
    });
    shell.assert_at(&list, false);
}

#[gpui::test]
fn navigation_drawer_replaces_a_detail_and_closes_after_a_selection(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    shell.cx.simulate_resize(size(px(960.), px(640.)));
    for (list, detail) in details() {
        shell.go(&detail);
        shell.act(|view, window, cx| view.open_navigation_drawer(window, cx));
        shell.assert_at(&list, true);
        shell.escape();
        shell.assert_at(&list, false);
    }
    shell.act(|view, window, cx| view.open_navigation_drawer(window, cx));
    shell.act(|view, window, cx| view.select_from_drawer(AppRoute::Topology, window, cx));
    shell.assert_at(&AppRoute::Topology, false);
}

#[gpui::test]
fn crossing_the_sidebar_breakpoint_keeps_the_page_and_its_detail(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    for (list, detail) in details() {
        shell.go(&list);
        shell.go(&detail);
        for width in [1023., 1024., 1023., 1024.] {
            shell.cx.simulate_resize(size(px(width), px(640.)));
            shell.cx.run_until_parked();
            shell.assert_at(&detail, true);
        }
        shell.escape();
        shell.assert_at(&list, false);
    }
}

#[gpui::test]
fn widening_the_window_replaces_the_drawer_and_returns_focus(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    shell.cx.simulate_resize(size(px(1023.), px(640.)));
    shell.go(&AppRoute::Topics);
    shell.act(|view, window, cx| view.open_navigation_drawer(window, cx));
    shell.assert_at(&AppRoute::Topics, true);
    shell.cx.simulate_resize(size(px(1024.), px(640.)));
    shell.cx.run_until_parked();
    shell.assert_at(&AppRoute::Topics, false);
    let dashboard = shell.dashboard.clone();
    shell
        .cx
        .update(|window, app| assert!(dashboard.read(app).navigation_trigger_focus.is_focused(window)));

    // A detail that opens afterwards belongs to its page. The breakpoint does not close it.
    let (list, detail) = details()[1].clone();
    shell.go(&detail);
    shell.cx.simulate_resize(size(px(1023.), px(640.)));
    shell.cx.simulate_resize(size(px(1024.), px(640.)));
    shell.cx.run_until_parked();
    shell.assert_at(&detail, true);
    shell.escape();
    shell.assert_at(&list, false);
}

#[gpui::test]
fn sidebar_entries_open_with_the_keyboard_while_the_sidebar_is_folded(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    let area = size(px(1440.), px(900.));
    shell.cx.simulate_resize(area);
    let root = shell.root.clone();
    let draw = |cx: &mut VisualTestContext| {
        for _ in 0..2 {
            cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
        }
    };
    draw(&mut shell.cx);
    let trigger = shell.cx.debug_bounds("navigation-trigger").unwrap().center();
    assert_eq!(shell.cx.debug_bounds("sidebar").unwrap().size.width, px(212.));
    shell.cx.simulate_click(trigger, gpui::Modifiers::default());
    draw(&mut shell.cx);
    assert_eq!(shell.cx.debug_bounds("sidebar").unwrap().size.width, px(66.));

    let entry = shell.cx.debug_bounds("navigation-item-Topics").unwrap().center();
    shell.cx.simulate_click(entry, gpui::Modifiers::default());
    shell.assert_at(&AppRoute::Topics, false);

    // Entries come before the top bar, so one step back from its first control is the last entry.
    let dashboard = shell.dashboard.clone();
    shell.cx.update(|window, app| {
        dashboard.read(app).navigation_trigger_focus.focus(window);
        window.focus_prev();
    });
    draw(&mut shell.cx);
    shell.cx.simulate_event(gpui::KeyUpEvent {
        keystroke: gpui::Keystroke::parse("enter").unwrap(),
    });
    shell.assert_at(&AppRoute::OpsSettings, false);
}

#[gpui::test]
fn list_panels_fill_the_page_when_their_columns_are_narrower_than_the_window(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    for (route, selector) in [
        (AppRoute::Brokers, "brokers-panel"),
        (AppRoute::Topics, "topics-panel"),
        (AppRoute::Consumers, "consumer-inventory-table"),
        (AppRoute::Messages, "messages-panel"),
    ] {
        shell.go(&route);
        for width in [1024., 1440., 1800., 2560.] {
            let viewport = size(px(width), px(900.));
            shell.cx.simulate_resize(viewport);
            let root = shell.root.clone();
            for _ in 0..2 {
                shell.cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
            }
            let page = shell.cx.debug_bounds("page-content").unwrap();
            let panel = shell.cx.debug_bounds(selector).unwrap();
            assert!(
                panel.size.width >= page.size.width - px(64.) && panel.right() <= page.right(),
                "{selector} at {width}: {panel:?} in {page:?}"
            );
        }
    }
}
