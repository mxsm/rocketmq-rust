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

use gpui::{AppContext as _, Entity, Focusable as _, VisualTestContext, point, px, size};
use gpui_component::{Root, WindowExt as _};

use super::{
    RocketmqDashboard,
    tests::{broker_item, services, topic_item},
};
use crate::{
    components::{app_shell::ShellLayout, table_columns::ResourceTable as _},
    route::{AppRoute, BrokerTab, ConsumerTab, RouteKey, TopicTab},
    services::{
        FakeAuthService, StartupSnapshot, dashboard_broker::test_support::FakeDashboardBrokerOperations,
        dlq::test_support::group_inventory,
    },
};

const BROKER: &str = "127.0.0.1:10911";

pub(super) struct Shell {
    pub(super) dashboard: Entity<RocketmqDashboard>,
    pub(super) root: Entity<Root>,
    pub(super) brokers: Arc<FakeDashboardBrokerOperations>,
    pub(super) cx: VisualTestContext,
}

impl Shell {
    /// Opens the main shell with one Broker, Topic and consumer group already listed.
    pub(super) fn open(cx: &mut gpui::TestAppContext) -> Self {
        Self::open_at(960., cx)
    }

    pub(super) fn open_at(width: f32, cx: &mut gpui::TestAppContext) -> Self {
        Self::open_with(width, vec![broker_item(BROKER)], cx)
    }

    pub(super) fn open_with(
        width: f32,
        listed: Vec<rocketmq_dashboard_common::BrokerInventoryItem>,
        cx: &mut gpui::TestAppContext,
    ) -> Self {
        Self::open_services(width, listed, |services| services, cx)
    }

    pub(super) fn open_services(
        width: f32,
        listed: Vec<rocketmq_dashboard_common::BrokerInventoryItem>,
        backends: impl FnOnce(crate::services::AppServices) -> crate::services::AppServices,
        cx: &mut gpui::TestAppContext,
    ) -> Self {
        cx.update(gpui_component::init);
        cx.update(crate::components::detail_host::init);
        let brokers = Arc::new(FakeDashboardBrokerOperations::default());
        for _ in 0..8 {
            brokers.queue_inventory(Ok(listed.clone()));
            brokers.queue_runtime(Ok(vec![rocketmq_dashboard_common::RuntimeEntry::new(
                "brokerVersion".into(),
                "5.5.0".into(),
            )]));
        }
        let services = services(
            StartupSnapshot {
                configuration_revision: 1,
                login_required: false,
                has_valid_session: false,
            },
            FakeAuthService::authenticated(),
        )
        .with_dashboard_broker_operations(brokers.clone());
        let services = backends(services);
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
        cx.simulate_resize(size(px(width), px(900.)));
        Self {
            dashboard,
            root,
            brokers,
            cx,
        }
    }

    pub(super) fn act(
        &mut self,
        action: impl FnOnce(&mut RocketmqDashboard, &mut gpui::Window, &mut gpui::Context<RocketmqDashboard>),
    ) {
        let dashboard = self.dashboard.clone();
        self.cx
            .update(|window, app| dashboard.update(app, |view, cx| action(view, window, cx)));
        self.cx.run_until_parked();
    }

    pub(super) fn go(&mut self, route: &AppRoute) {
        self.act(|view, window, cx| view.navigate(route.clone(), window, cx));
    }

    pub(super) fn draw(&mut self) {
        let root = self.root.clone();
        let area = self.cx.update(|window, _| window.viewport_size());
        for _ in 0..2 {
            self.cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
        }
    }

    pub(super) fn resize(&mut self, width: f32) {
        self.cx.simulate_resize(size(px(width), px(900.)));
        self.cx.run_until_parked();
        self.draw();
    }

    /// Returns whether a detail is open next to the list on any of the three routed pages.
    fn inline(&mut self) -> bool {
        let dashboard = self.dashboard.clone();
        self.cx.read(|app| {
            let pages = &dashboard.read(app).legacy_pages;
            [
                pages.brokers.read(app).has_inline_detail(),
                pages.topics.read(app).has_inline_detail(),
                pages.consumers.read(app).has_inline_detail(),
            ]
            .contains(&true)
        })
    }

    #[track_caller]
    fn assert_detail(&mut self, route: &AppRoute, open: bool) {
        let split = self.cx.update(|window, _| window.viewport_size().width >= px(1240.));
        self.assert_at(route, open && !split);
        assert_eq!(self.inline(), open && split, "{route}");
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
    for width in [960., 1240., 1600.] {
        let mut shell = Shell::open_at(width, cx);
        for (list, detail) in details() {
            shell.go(&list);
            shell.go(&detail);
            shell.assert_detail(&detail, true);
            for _ in 0..2 {
                shell.act(|view, window, cx| view.back(window, cx));
                shell.assert_detail(&list, false);
                shell.act(|view, window, cx| view.forward(window, cx));
                shell.assert_detail(&detail, true);
            }
            shell.escape();
            shell.assert_detail(&list, false);

            shell.go(&detail);
            shell.assert_detail(&detail, true);
            shell.escape();
            shell.assert_detail(&list, false);
        }
    }
}

#[gpui::test]
fn moving_between_details_of_different_pages_keeps_the_routed_detail_visible(cx: &mut gpui::TestAppContext) {
    for width in [960., 1240., 1600.] {
        let mut shell = Shell::open_at(width, cx);
        let details = details().map(|(_, detail)| detail);
        for detail in &details {
            shell.go(detail);
            shell.assert_detail(detail, true);
        }
        for detail in details.iter().rev().skip(1) {
            shell.act(|view, window, cx| view.back(window, cx));
            shell.assert_detail(detail, true);
        }
        for detail in &details[1..] {
            shell.act(|view, window, cx| view.forward(window, cx));
            shell.assert_detail(detail, true);
        }
        shell.escape();
        shell.assert_detail(&AppRoute::Consumers, false);
    }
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
        for width in [1024., 1440., 1800., 2560., 3840.] {
            let viewport = size(px(width), px(900.));
            shell.cx.simulate_resize(viewport);
            let root = shell.root.clone();
            for _ in 0..2 {
                shell.cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
            }
            let page = shell.cx.debug_bounds("page-content").unwrap();
            let panel = shell.cx.debug_bounds(selector).unwrap();
            let sidebar = ShellLayout::new(viewport).sidebar.unwrap();
            assert_eq!(
                (page.left(), page.right()),
                (sidebar, px(width)),
                "no empty sides at {width}"
            );
            assert!(
                panel.size.width >= page.size.width - px(64.) && panel.right() <= page.right(),
                "{selector} at {width}: {panel:?} in {page:?}"
            );
        }
    }
}

#[gpui::test]
fn a_taller_window_shows_more_rows_on_a_page(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open(cx);
    for route in [AppRoute::Topics, AppRoute::Consumers, AppRoute::Producers] {
        shell.go(&route);
        let mut rows = |height: f32| {
            let viewport = size(px(2560.), px(height));
            shell.cx.simulate_resize(viewport);
            let root = shell.root.clone();
            for _ in 0..3 {
                shell.cx.draw(point(px(0.), px(0.)), viewport, |_, _| root.clone());
                shell.cx.run_until_parked();
            }
            shell.cx.read(|app| {
                let pages = &shell.dashboard.read(app).legacy_pages;
                match route {
                    AppRoute::Topics => pages.topics.read(app).store.page_size,
                    AppRoute::Consumers => pages.consumers.read(app).store.page_size,
                    _ => pages.producers.read(app).store.page_size,
                }
            })
        };
        let tall = rows(1369.);
        assert!(tall >= 18, "{route:?} shows {tall} rows");
        assert_eq!(rows(560.), 10, "{route:?} keeps the smallest page in a low window");
        assert_eq!(rows(1369.), tall, "{route:?}");
    }
}

#[gpui::test]
fn resizing_moves_one_detail_and_keeps_its_input_focus_requests_and_list_columns(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open_at(1600., cx);
    let (list, detail) = details()[0].clone();
    shell.go(&list);
    shell.draw();
    let brokers = shell
        .cx
        .read(|app| shell.dashboard.read(app).legacy_pages.brokers.clone());
    let table = shell.cx.read(|app| brokers.read(app).table_for_test());
    let columns = |shell: &mut Shell| {
        shell.cx.update(|_, app| {
            table.update(app, |table, _| {
                let columns = table.delegate_mut().columns_mut();
                (0..columns.len())
                    .map(|index| (columns.key(index).to_owned(), columns.column(index).width))
                    .collect::<Vec<_>>()
            })
        })
    };
    shell.cx.update(|_, app| {
        table.update(app, |table, cx| {
            table.delegate_mut().columns_mut().move_column(3, 0);
            table.refresh(cx);
            let mut widths: Vec<_> = (0..10)
                .map(|index| table.delegate_mut().columns_mut().column(index).width)
                .collect();
            widths[1] = px(333.);
            cx.emit(gpui_component::table::TableEvent::ColumnWidthsChanged(widths));
        });
    });
    let full = columns(&mut shell);
    assert_eq!((full[0].0.as_str(), full[1].1), ("address", px(333.)));

    shell.go(&detail);
    shell.draw();
    let inspector = shell.cx.read(|app| brokers.read(app).inspector_for_test().unwrap());
    let filter = shell.cx.read(|app| inspector.read(app).runtime_filter_for_test());
    shell
        .cx
        .update(|window, app| filter.update(app, |input, cx| input.focus(window, cx)));
    shell.draw();
    let requests = shell.brokers.calls().runtime.len();
    let widths = [
        1510., 1509., 1240., 1239., 1024., 1023., 1024., 1239., 1240., 1023., 1240., 1509., 1510.,
    ];
    for (index, width) in widths.into_iter().enumerate() {
        shell.resize(width);
        shell.assert_detail(&detail, true);
        shell.cx.simulate_input("x");
        shell.draw();
        assert_eq!(
            shell.cx.read(|app| filter.read(app).value().len()),
            index + 1,
            "the input must keep the focus at {width}"
        );
        let current = shell.cx.read(|app| brokers.read(app).inspector_for_test().unwrap());
        assert_eq!(current, inspector);
        assert_eq!(shell.brokers.calls().runtime.len(), requests);
        if width >= 1240. {
            let compact = columns(&mut shell);
            let keys: Vec<_> = compact.iter().map(|(key, _)| key.as_str()).collect();
            if width >= 1510. {
                assert_eq!(keys, ["broker", "id", "role", "availability", "produce-tps", "actions"]);
            } else {
                assert_eq!(keys, ["broker", "id", "role", "availability", "actions"]);
            }
            // The compact columns fill the list without horizontal scrolling.
            let panel = shell.cx.debug_bounds("brokers-panel").unwrap().size.width;
            let total: f32 = compact.iter().map(|(_, width)| f32::from(*width)).sum();
            assert!((f32::from(panel) - total).abs() <= 4., "{width}: {panel} and {total}");
            assert!(shell.cx.debug_bounds("detail-inline").unwrap().size.width >= px(482.));
        } else {
            assert_eq!(columns(&mut shell), full);
        }
    }
    // A folded sidebar leaves more room, which the compact columns use.
    for _ in 0..2 {
        let before = columns(&mut shell)[0].1;
        shell.act(|view, window, cx| view.toggle_navigation(window, cx));
        shell.draw();
        let compact = columns(&mut shell);
        assert_ne!(compact[0].1, before);
        let panel = shell.cx.debug_bounds("brokers-panel").unwrap().size.width;
        let total: f32 = compact.iter().map(|(_, width)| f32::from(*width)).sum();
        assert!((f32::from(panel) - total).abs() <= 4., "{panel} and {total}");
    }
    shell.act(|view, window, cx| view.back(window, cx));
    shell.assert_detail(&list, false);
    shell.act(|view, window, cx| view.forward(window, cx));
    shell.assert_detail(&detail, true);
    shell.escape();
    shell.assert_detail(&list, false);
    shell.draw();
    assert_eq!(columns(&mut shell), full);
    shell
        .cx
        .update(|window, app| assert!(table.focus_handle(app).is_focused(window)));
}

#[gpui::test]
fn a_detail_moves_after_the_dialog_over_it_closes(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open_at(1240., cx);
    let (list, detail) = details()[1].clone();
    shell.go(&detail);
    shell.draw();
    shell
        .cx
        .update(|window, app| window.open_dialog(app, |dialog, _, _| dialog.title("Question")));
    shell.resize(1239.);
    assert!(shell.inline(), "the open dialog must keep its place and focus");
    shell.cx.simulate_keystrokes("escape");
    shell.draw();
    shell.draw();
    shell.assert_detail(&detail, true);
    shell.escape();
    shell.assert_detail(&list, false);
}

#[gpui::test]
fn the_list_stays_usable_next_to_its_detail(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open_at(1600., cx);
    let (list, detail) = details()[0].clone();
    shell.go(&list);
    shell.go(&detail);
    shell.draw();
    for selector in ["close-detail", "open-broker-row-0"] {
        assert!(shell.cx.debug_bounds(selector).is_some(), "{selector}");
    }
    let close = shell.cx.debug_bounds("close-detail").unwrap().center();
    shell.cx.simulate_click(close, gpui::Modifiers::default());
    shell.assert_detail(&list, false);
    shell.draw();
    let open = shell.cx.debug_bounds("open-broker-row-0").unwrap().center();
    shell.cx.simulate_click(open, gpui::Modifiers::default());
    shell.cx.run_until_parked();
    assert!(shell.inline());
    // Another page never keeps the detail of this one.
    shell.go(&AppRoute::Topology);
    shell.assert_detail(&AppRoute::Topology, false);
}

#[gpui::test]
fn querying_messages_from_a_topic_only_fills_in_its_name(cx: &mut gpui::TestAppContext) {
    let mut shell = Shell::open_at(1440., cx);
    shell.act(|view, _, cx| {
        view.legacy_pages.consumers.update(cx, |_, cx| {
            cx.emit(crate::features::consumers::ConsumersIntent::QueryMessages(
                "payments".into(),
            ));
        });
    });
    shell.assert_at(&AppRoute::Messages, false);
    let dashboard = shell.dashboard.clone();
    shell.cx.read(|app| {
        let messages = dashboard.read(app).legacy_pages.messages.read(app);
        assert_eq!(messages.topic_input().read(app).value().as_str(), "payments");
        assert!(messages.search_is_idle());
    });
    for width in [960., 1440.] {
        let mut shell = Shell::open_at(width, cx);
        shell.go(&AppRoute::TopicDetail {
            topic: RouteKey::parse("orders").unwrap(),
            tab: TopicTab::Overview,
        });
        shell.act(|view, _, cx| {
            let detail = view.legacy_pages.topics.read(cx).detail_for_test().unwrap();
            detail.update(cx, |_, cx| {
                cx.emit(crate::features::topic_detail::TopicDetailIntent::QueryMessages(
                    rocketmq_dashboard_common::TopicIdentity::parse("orders").unwrap(),
                ));
            });
        });
        shell.assert_at(&AppRoute::Messages, false);
        let dashboard = shell.dashboard.clone();
        shell.cx.read(|app| {
            let messages = dashboard.read(app).legacy_pages.messages.read(app);
            assert_eq!(messages.topic_input().read(app).value().as_str(), "orders");
            assert!(messages.search_is_idle());
        });
    }
}
