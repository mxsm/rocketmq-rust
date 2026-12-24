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

//! Theme switching must change colors only.

use std::sync::Arc;

use gpui::{AppContext as _, Entity, ParentElement as _, VisualTestContext, point, px, size};
use gpui_component::{
    ActiveTheme as _, Root, ThemeMode, WindowExt as _,
    dialog::Dialog,
    input::{Input, InputState},
};
use rocketmq_runtime::{ProcessMemoryLimit, RuntimeConfig, RuntimeOwner};

use super::tests::baseline_dashboard;
use crate::{
    preferences::Preferences,
    route::AppRoute,
    services::{StartupSnapshot, dashboard_broker::test_support::FakeDashboardBrokerOperations},
    state::{UiError, UiErrorCode},
    theme,
};

const READY: StartupSnapshot = StartupSnapshot {
    configuration_revision: 1,
    login_required: false,
    has_valid_session: false,
};

fn draw(root: &Entity<Root>, cx: &mut VisualTestContext) {
    let area = size(px(1440.), px(900.));
    cx.simulate_resize(area);
    cx.draw(point(px(0.), px(0.)), area, |_, _| root.clone());
}

fn click_toggle(root: &Entity<Root>, cx: &mut VisualTestContext) {
    draw(root, cx);
    let toggle = cx.debug_bounds("toggle-theme").expect("theme button");
    cx.simulate_click(toggle.center(), gpui::Modifiers::default());
    draw(root, cx);
}

#[gpui::test]
fn switching_the_theme_keeps_the_draft_cursor_layers_route_and_requests(cx: &mut gpui::TestAppContext) {
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    let (dashboard, root, mut cx) = baseline_dashboard(Ok(READY), &fake, cx);
    let cx = &mut cx;
    let input = cx.update(|window, app| {
        theme::apply(ThemeMode::Dark, app);
        dashboard.update(app, |dashboard, cx| dashboard.navigate(AppRoute::Brokers, window, cx));
        window.open_sheet(app, |sheet, _, _| sheet.title("Inspector"));
        let input = app.new(|cx| InputState::new(window, cx));
        let field = input.clone();
        window.open_dialog(app, move |dialog: Dialog, _, _| dialog.child(Input::new(&field)));
        input.update(app, |input, cx| input.focus(window, cx));
        input
    });
    draw(&root, cx);
    cx.simulate_input("order-draft");
    cx.simulate_keystrokes("left left");
    cx.run_until_parked();
    let state = |cx: &mut VisualTestContext| {
        cx.update(|window, app| {
            let calls = fake.calls();
            let layers = window.has_active_sheet(app) && window.has_active_dialog(app);
            let page = dashboard.read(app);
            (
                (input.read(app).value(), input.read(app).cursor()),
                window.focused(app),
                layers,
                page.history.current().clone(),
                (page.subscriptions.len(), page.legacy_pages.entity_ids()),
                (calls.overview_revisions.len(), calls.inventory_revisions.len()),
            )
        })
    };
    let before = state(cx);
    assert_eq!(before.0, ("order-draft".into(), 9));
    assert!(before.1.is_some() && before.2);

    for expected in [ThemeMode::Light, ThemeMode::Dark] {
        cx.update(theme::toggle);
        draw(&root, cx);
        cx.run_until_parked();
        assert_eq!(cx.read(|app| app.theme().mode), expected);
        assert!(state(cx) == before, "only the colors may change");
    }
}

#[gpui::test]
fn the_same_theme_button_works_in_the_shell_and_before_sign_in(cx: &mut gpui::TestAppContext) {
    let login = StartupSnapshot {
        login_required: true,
        ..READY
    };
    let failed = UiError::new("startup failed", UiErrorCode::Unknown, true);
    for snapshot in [Ok(READY), Ok(login), Err(failed)] {
        let fake = Arc::new(FakeDashboardBrokerOperations::default());
        let (_dashboard, root, mut cx) = baseline_dashboard(snapshot, &fake, cx);
        cx.update(|_, app| theme::apply(ThemeMode::Dark, app));
        click_toggle(&root, &mut cx);
        assert_eq!(cx.read(|app| app.theme().mode), ThemeMode::Light);
        click_toggle(&root, &mut cx);
        assert_eq!(cx.read(|app| app.theme().mode), ThemeMode::Dark);
    }
}

#[gpui::test]
fn the_latest_choice_is_saved_and_a_failed_write_only_notifies(cx: &mut gpui::TestAppContext) {
    cx.executor().allow_parking();
    let runtime = RuntimeOwner::plan(RuntimeConfig::for_parallelism("theme-test", 1))
        .unwrap()
        .with_memory_limit(ProcessMemoryLimit::configured(256 * 1024 * 1024).unwrap())
        .build()
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let config = directory.path().join("profile").join("config.json");
    let preferences = || Preferences::<ThemeMode>::new(&config, runtime.root_context().component("theme"));
    let fake = Arc::new(FakeDashboardBrokerOperations::default());
    let (_dashboard, root, mut cx) = baseline_dashboard(Ok(READY), &fake, cx);
    let cx = &mut cx;
    cx.update(|_, app| theme::initialize(ThemeMode::Dark, preferences(), app));
    let settle = |cx: &mut VisualTestContext| {
        let report = cx
            .update(|_, app| theme::take_pending_save(app))
            .expect("scheduled write");
        cx.executor().block_test(report);
        cx.update(|window, app| window.notifications(app).len())
    };

    for _ in 0..3 {
        click_toggle(&root, cx);
    }
    assert_eq!(settle(cx), 0);
    assert_eq!(preferences().load(), ThemeMode::Light);

    // A file in place of the profile directory makes the next write fail.
    std::fs::remove_dir_all(config.parent().unwrap()).unwrap();
    std::fs::write(config.parent().unwrap(), "blocked").unwrap();
    click_toggle(&root, cx);
    assert_eq!(settle(cx), 1);
    assert_eq!(cx.read(|app| app.theme().mode), ThemeMode::Dark);

    // Shutdown writes the retained choice once the directory is available again.
    std::fs::remove_file(config.parent().unwrap()).unwrap();
    cx.update(|_, app| app.global::<Preferences<ThemeMode>>().flush());
    assert_eq!(preferences().load(), ThemeMode::Dark);
    runtime.shutdown_runtime_blocking().unwrap();
}
