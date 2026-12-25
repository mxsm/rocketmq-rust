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

use gpui::{Entity, EntityInputHandler as _};

use super::*;
use crate::app::{detail_routes_tests::Shell, tests::broker_item};

const MASTER: &str = "127.0.0.1:10911";
const OTHER: &str = "127.0.0.2:10911";

/// Two Brokers with the same name, one Topic and one consumer group are in memory.
fn open(width: f32, cx: &mut gpui::TestAppContext) -> Shell {
    let mut shell = Shell::open_with(width, vec![broker_item(MASTER), broker_item(OTHER)], cx);
    shell.cx.update(|window, app| {
        init(app);
        window.activate_window();
    });
    shell.cx.run_until_parked();
    shell.go(&AppRoute::Brokers);
    shell.go(&AppRoute::Dashboard);
    shell.draw();
    shell
}

fn press(shell: &mut Shell, keys: &str) {
    shell.cx.simulate_keystrokes(keys);
    shell.cx.run_until_parked();
    shell.draw();
}

fn write(shell: &mut Shell, text: &str) {
    shell.cx.simulate_input(text);
    shell.cx.run_until_parked();
    shell.draw();
}

fn search(shell: &mut Shell) -> Option<Entity<QuickSearch>> {
    let dashboard = shell.dashboard.clone();
    shell.cx.read(|app| dashboard.read(app).quick_search.upgrade())
}

fn names(shell: &mut Shell) -> Vec<String> {
    let search = search(shell).expect("the search is open");
    shell.cx.read(|app| search.read(app).names_for_test())
}

fn route(shell: &mut Shell) -> AppRoute {
    let dashboard = shell.dashboard.clone();
    shell.cx.read(|app| dashboard.read(app).history.current().clone())
}

#[gpui::test]
fn the_shortcut_finds_equal_broker_names_by_identity_without_a_request(cx: &mut gpui::TestAppContext) {
    let mut shell = open(1440., cx);
    let requests = format!("{:?}", shell.brokers.calls());
    press(&mut shell, "secondary-k");
    assert_eq!(names(&mut shell).len(), 15, "an empty search lists the pages");
    write(&mut shell, "BROKER-a");
    assert_eq!(
        names(&mut shell),
        [
            format!("broker-a cluster-a · ID 0 · {MASTER}"),
            format!("broker-a cluster-a · ID 0 · {OTHER}")
        ]
    );
    press(&mut shell, "down down up");
    let selected = search(&mut shell).unwrap();
    assert_eq!(shell.cx.read(|app| selected.read(app).selected_for_test()), 1);
    drop(selected);
    assert_eq!(
        format!("{:?}", shell.brokers.calls()),
        requests,
        "searching reads only from memory"
    );
    press(&mut shell, "enter");
    assert_eq!(
        route(&mut shell),
        AppRoute::BrokerDetail {
            broker: RouteKey::parse(OTHER).unwrap(),
            tab: BrokerTab::Overview,
        }
    );
    assert!(search(&mut shell).is_none(), "a closed search keeps no names");
}

#[gpui::test]
fn escape_returns_the_focus_and_a_search_without_a_match_offers_the_resource_pages(cx: &mut gpui::TestAppContext) {
    let mut shell = open(960., cx);
    let dashboard = shell.dashboard.clone();
    shell.act(|view, window, _| view.navigation_trigger_focus.focus(window));
    shell.draw();
    let trigger = shell.cx.debug_bounds("open-quick-search").unwrap();
    shell.cx.simulate_click(trigger.center(), gpui::Modifiers::default());
    shell.cx.run_until_parked();
    shell.draw();
    write(&mut shell, "no such name");
    assert!(names(&mut shell).is_empty());
    assert!(shell.cx.debug_bounds("quick-search-empty").is_some());
    press(&mut shell, "escape");
    assert!(search(&mut shell).is_none());
    assert!(
        shell
            .cx
            .update(|window, app| dashboard.read(app).navigation_trigger_focus.is_focused(window))
    );
    press(&mut shell, "secondary-k");
    write(&mut shell, "no such name");
    // Only the producer groups are not loaded, so their page comes first.
    press(&mut shell, "down down enter");
    assert_eq!(route(&mut shell), AppRoute::Topics);
    let topics = shell.cx.read(|app| dashboard.read(app).legacy_pages.topics.clone());
    shell
        .cx
        .read(|app| assert_eq!(topics.read(app).store.draft_filter.keyword, "no such name"));
}

#[gpui::test]
fn unsaved_settings_are_asked_about_before_a_result_opens(cx: &mut gpui::TestAppContext) {
    let mut shell = open(1440., cx);
    shell.go(&AppRoute::OpsSettings);
    shell.act(|view, _, cx| {
        view.legacy_pages.ops.update(cx, |ops, cx| ops.mark_transport_dirty(cx));
    });
    shell.draw();
    press(&mut shell, "secondary-k");
    write(&mut shell, "orders");
    press(&mut shell, "enter");
    assert_eq!(route(&mut shell), AppRoute::OpsSettings);
    assert!(shell.cx.update(|window, app| window.has_active_dialog(app)));
    // The question keeps its place. The shortcut does not cover it.
    press(&mut shell, "secondary-k");
    assert!(search(&mut shell).is_none());
    press(&mut shell, "enter");
    assert_eq!(
        route(&mut shell),
        AppRoute::TopicDetail {
            topic: RouteKey::parse("orders").unwrap(),
            tab: TopicTab::Overview,
        }
    );
}

#[gpui::test]
fn an_environment_change_or_sign_out_closes_the_search_and_drops_its_names(cx: &mut gpui::TestAppContext) {
    let mut shell = open(1440., cx);
    press(&mut shell, "secondary-k");
    write(&mut shell, "orders");
    assert_eq!(names(&mut shell), ["orders"]);
    shell.act(|view, window, cx| view.clear_environment_state(2, window, cx));
    shell.draw();
    assert!(search(&mut shell).is_none());
    press(&mut shell, "secondary-k");
    write(&mut shell, "orders");
    assert!(
        names(&mut shell).is_empty(),
        "the names belong to the earlier environment"
    );
    assert!(shell.cx.debug_bounds("quick-search-coverage").is_some());
    shell.act(|view, window, cx| view.finish_sign_out(window, cx));
    shell.draw();
    assert!(search(&mut shell).is_none());
    press(&mut shell, "secondary-k");
    assert!(
        search(&mut shell).is_none(),
        "nothing can be searched before the sign-in"
    );
}

#[gpui::test]
fn an_input_method_keeps_enter_and_the_arrows_while_it_composes(cx: &mut gpui::TestAppContext) {
    let mut shell = open(1440., cx);
    press(&mut shell, "secondary-k");
    let search = search(&mut shell).unwrap();
    let input = shell.cx.read(|app| search.read(app).input_for_test());
    shell.cx.update(|window, app| {
        input.update(app, |input, cx| {
            input.replace_and_mark_text_in_range(None, "zhuti", None, window, cx);
        });
    });
    shell.draw();
    press(&mut shell, "down enter");
    assert_eq!(shell.cx.read(|app| search.read(app).selected_for_test()), 0);
    assert_eq!(route(&mut shell), AppRoute::Dashboard);
    shell.cx.update(|window, app| {
        input.update(app, |input, cx| {
            input.replace_text_in_range(None, "topics", window, cx);
        });
    });
    drop((search, input));
    shell.draw();
    press(&mut shell, "enter");
    assert_eq!(route(&mut shell), AppRoute::Topics);
}

#[gpui::test]
fn the_release_of_enter_does_not_click_the_button_below_the_closed_search(cx: &mut gpui::TestAppContext) {
    let mut shell = open(960., cx);
    shell.cx.update(|_, app| crate::components::key_press::init(app));
    let dashboard = shell.dashboard.clone();
    let release = |shell: &mut Shell| {
        shell.cx.simulate_event(gpui::KeyUpEvent {
            keystroke: gpui::Keystroke::parse("enter").unwrap(),
        });
        shell.draw();
    };
    // The menu button keeps the focus after the drawer closes.
    let menu = shell.cx.debug_bounds("navigation-trigger").unwrap().center();
    shell.cx.simulate_click(menu, gpui::Modifiers::none());
    shell.draw();
    press(&mut shell, "escape");
    press(&mut shell, "secondary-k");
    write(&mut shell, "topics");
    press(&mut shell, "enter");
    assert_eq!(route(&mut shell), AppRoute::Topics);
    release(&mut shell);
    assert!(!shell.cx.read(|app| dashboard.read(app).panels.drawer));
    // The same button still works with its own press.
    press(&mut shell, "enter");
    release(&mut shell);
    assert!(shell.cx.read(|app| dashboard.read(app).panels.drawer));
}
