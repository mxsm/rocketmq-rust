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

//! Appearance, focus and size changes must not read, and nothing they start may pile up.

use std::{sync::Arc, time::Duration};

use gpui::{AppContext as _, VisualTestContext};
use gpui_component::{ActiveTheme as _, ThemeMode};
use rocketmq_runtime::{ProcessMemoryLimit, RuntimeConfig, RuntimeOwner};

use super::{detail_routes_tests::Shell, tests::broker_item};
use crate::{
    i18n::Language,
    preferences::Preferences,
    route::{AppRoute, RouteKey, TopicTab},
    theme,
};

const ROUNDS: usize = 20;

/// Counts the live entities. New entities fill all free slots first, so after enough of them the
/// highest slot is the number of entities.
fn live_entities(cx: &mut VisualTestContext) -> u64 {
    const PROBES: u64 = 4096;
    let highest = cx.update(|_, app| {
        let probes = (0..PROBES).map(|_| app.new(|_| ())).collect::<Vec<_>>();
        probes
            .iter()
            .map(|probe| probe.entity_id().as_u64() & u64::from(u32::MAX))
            .max()
            .unwrap()
    });
    cx.run_until_parked();
    highest - PROBES
}

/// Changes everything around the page that is not its data. Every second round is back at the start.
fn change_appearance(shell: &mut Shell, round: usize) {
    let (language, width) = [(Language::SimplifiedChinese, 960.), (Language::English, 1440.)][round % 2];
    shell.cx.update(theme::toggle);
    // The text itself comes from a process-wide locale that other tests share.
    shell.cx.update(|_, app| app.set_global(language));
    shell.cx.deactivate_window();
    shell.cx.update(|window, _| window.activate_window());
    shell.resize(width);
}

#[gpui::test]
fn twenty_rounds_of_theme_language_focus_and_size_changes_read_and_keep_nothing(cx: &mut gpui::TestAppContext) {
    cx.executor().allow_parking();
    let runtime = RuntimeOwner::plan(RuntimeConfig::for_parallelism("lifecycle-test", 1))
        .unwrap()
        .with_memory_limit(ProcessMemoryLimit::configured(256 * 1024 * 1024).unwrap())
        .build()
        .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let writes = runtime.root_context().component("theme");
    let preferences = Preferences::<ThemeMode>::new(&directory.path().join("config.json"), writes.clone());
    let mut shell = Shell::open_at(1440., cx);
    shell.cx.update(|_, app| {
        app.set_global(Language::English);
        theme::initialize(ThemeMode::Dark, preferences, app);
    });

    let topic = AppRoute::TopicDetail {
        topic: RouteKey::parse("orders").unwrap(),
        tab: TopicTab::Overview,
    };
    for route in [AppRoute::Dashboard, AppRoute::Topology, topic, AppRoute::Messages] {
        shell.go(&route);
        shell.draw();
        // Details move between the page and a Sheet, which creates some entities once.
        (0..2).for_each(|round| change_appearance(&mut shell, round));
        let owned = |shell: &mut Shell| {
            let dashboard = shell.dashboard.clone();
            let entities = live_entities(&mut shell.cx);
            let calls = format!("{:?}", shell.brokers.calls());
            let holders = Arc::strong_count(&shell.brokers);
            shell.cx.read(|app| {
                let view = dashboard.read(app);
                let pages = (view.subscriptions.len(), view.legacy_pages.entity_ids());
                (view.history.current().clone(), calls, holders, pages, entities)
            })
        };
        let before = owned(&mut shell);
        assert_eq!(before.0, route);
        (0..ROUNDS).for_each(|round| change_appearance(&mut shell, round));
        assert!(
            owned(&mut shell) == before,
            "{route}: {before:?} became {:?}",
            owned(&mut shell)
        );
        assert_eq!(shell.cx.read(|app| app.theme().mode), ThemeMode::Dark);
    }

    let report = runtime.block_on(writes.task_group().shutdown(Duration::from_secs(5)));
    assert!(report.is_healthy(), "{}", report.to_json());
    assert_eq!(writes.task_group().task_count(), 0);
    runtime.shutdown_runtime_blocking().unwrap();
}

#[gpui::test]
fn a_held_read_ends_once_and_only_for_the_operator_who_started_it(cx: &mut gpui::TestAppContext) {
    for signs_out in [false, true] {
        let mut shell = Shell::open_at(1440., cx);
        // The first pages read the prepared answers of one Broker. The held one has three.
        while shell.brokers.calls().inventory_revisions.len() < 8 {
            shell.act(|view, _, cx| view.legacy_pages.brokers.update(cx, |brokers, cx| brokers.refresh(cx)));
        }
        shell
            .brokers
            .queue_inventory(Ok(vec![broker_item("127.0.0.1:10911"); 3]));
        let release = shell.brokers.hold_next_inventory();
        shell.go(&AppRoute::Brokers);
        shell.act(|view, _, cx| view.legacy_pages.brokers.update(cx, |brokers, cx| brokers.refresh(cx)));
        let listed = |shell: &mut Shell| {
            let dashboard = shell.dashboard.clone();
            shell.cx.read(|app| {
                let brokers = dashboard.read(app).legacy_pages.brokers.read(app);
                brokers.loaded().map(<[_]>::len)
            })
        };
        let reads = shell.brokers.calls().inventory_revisions.len();
        (0..4).for_each(|round| change_appearance(&mut shell, round));
        assert!(!release.is_closed(), "the read still runs");
        assert_eq!(shell.brokers.calls().inventory_revisions.len(), reads);
        if signs_out {
            shell.act(|view, window, cx| view.sign_out(window, cx));
            assert!(release.is_closed(), "signing out ends the read");
            // The new page asks again. Without a session, the real service refuses that before any request.
            assert_eq!(listed(&mut shell), None);
        } else {
            release.send(()).unwrap();
            shell.cx.run_until_parked();
            assert_eq!(listed(&mut shell), Some(3));
            assert_eq!(shell.brokers.calls().inventory_revisions.len(), reads);
        }
    }
}
