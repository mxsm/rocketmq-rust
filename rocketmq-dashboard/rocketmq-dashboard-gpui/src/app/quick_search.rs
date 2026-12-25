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

//! The quick search of the shell: what it can find and how it opens a result.

use gpui::{App, AppContext as _, Context, ParentElement as _, Styled as _, Window, px};
use gpui_component::{Root, WindowExt as _};
use std::collections::BTreeSet;

use super::{ReadyScreen, RocketmqDashboard, StartupState};
use crate::{
    components::{
        quick_search::{self, OpenQuickSearch, QuickSearch, SearchEntry, SearchIndex, SearchKind, SearchTarget},
        sidebar::navigation_groups,
    },
    i18n::tr,
    route::{AppRoute, BrokerTab, ConsumerTab, RouteKey, TopicTab},
};

/// Registers the shortcut for the whole application, because no element has to be focused.
pub(crate) fn init(cx: &mut App) {
    quick_search::init(cx);
    cx.on_action(|_: &OpenQuickSearch, cx| {
        let Some(window) = cx.active_window() else {
            return;
        };
        // The window is busy until this key event ends.
        cx.defer(move |cx| {
            let _ = window.update(cx, |root, window, cx| {
                let dashboard = root
                    .downcast::<Root>()
                    .ok()
                    .and_then(|root| root.read(cx).view().clone().downcast::<RocketmqDashboard>().ok());
                if let Some(dashboard) = dashboard {
                    dashboard.update(cx, |dashboard, cx| dashboard.open_quick_search(window, cx));
                }
            });
        });
    });
}

impl RocketmqDashboard {
    /// Opens the search over the current names. An open dialog keeps its draft and the focus.
    pub(super) fn open_quick_search(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.startup_state != StartupState::Ready(ReadyScreen::MainShell) || window.has_active_dialog(cx) {
            return;
        }
        self.set_connection_panel(false, window, cx);
        let index = self.search_index(cx);
        let search = cx.new(|cx| QuickSearch::new(index, window, cx));
        // The dialog owns the search and its names, so closing the dialog drops both.
        cx.subscribe_in(&search, window, |dashboard, _, target: &SearchTarget, window, cx| {
            window.close_dialog(cx);
            dashboard.open_search_target(target.clone(), window, cx);
        })
        .detach();
        #[cfg(test)]
        {
            self.quick_search = search.downgrade();
        }
        let content = search.clone();
        window.open_dialog(cx, move |dialog, window, _| {
            let viewport = window.viewport_size();
            dialog
                .close_button(false)
                .w((viewport.width - px(32.)).min(px(640.)))
                .margin_top((viewport.height * 0.12).min(px(110.)))
                .max_h(viewport.height - px(32.))
                .child(content.clone())
        });
        search.update(cx, |search, cx| search.focus(window, cx));
    }

    /// Collects names from memory. Message bodies, passwords, diagnostics and policies are not names.
    fn search_index(&self, cx: &App) -> SearchIndex {
        let pages = navigation_groups()
            .into_iter()
            .flat_map(|group| group.items.into_iter().map(move |item| (group.label, item)));
        let mut entries = pages
            .map(|(group, item)| {
                SearchEntry::new(
                    SearchKind::Page,
                    tr(item.label).to_owned(),
                    tr(group).to_owned(),
                    SearchTarget::Route(item.route),
                )
                .also(item.label)
                .icon(item.icon)
            })
            .collect::<Vec<_>>();
        let mut incomplete = Vec::new();
        let mut covers = |kind, complete: bool| {
            if !complete {
                incomplete.push(kind);
            }
        };
        let pages = &self.legacy_pages;
        let dashboard = pages.dashboard.read(cx);

        let brokers = pages.brokers.read(cx).loaded();
        covers(SearchKind::Broker, brokers.is_some());
        let sampled = brokers
            .is_none()
            .then(|| dashboard.sampled_brokers())
            .into_iter()
            .flatten();
        for broker in brokers.into_iter().flatten().map(|item| &item.identity).chain(sampled) {
            let Ok(key) = RouteKey::parse(broker.address.clone()) else {
                continue;
            };
            let route = AppRoute::BrokerDetail {
                broker: key,
                tab: BrokerTab::Overview,
            };
            entries.push(SearchEntry::new(
                SearchKind::Broker,
                broker.broker_name.clone(),
                format!("{} · ID {} · {}", broker.cluster, broker.broker_id, broker.address),
                SearchTarget::Route(route),
            ));
        }

        let topics = pages.topics.read(cx).loaded();
        covers(SearchKind::Topic, topics.is_some());
        let sampled = topics
            .is_none()
            .then(|| dashboard.sampled_topics())
            .into_iter()
            .flatten();
        let topics = topics.into_iter().flatten().map(|item| item.identity.as_str());
        for topic in topics.chain(sampled.map(String::as_str)) {
            let Ok(key) = RouteKey::parse(topic) else {
                continue;
            };
            let route = AppRoute::TopicDetail {
                topic: key,
                tab: TopicTab::Overview,
            };
            entries.push(SearchEntry::new(
                SearchKind::Topic,
                topic.to_owned(),
                String::new(),
                SearchTarget::Route(route),
            ));
        }

        let groups = pages.consumers.read(cx).loaded();
        covers(SearchKind::Consumer, groups.is_some());
        let sampled = groups
            .is_none()
            .then(|| dashboard.sampled_groups())
            .into_iter()
            .flatten();
        let groups = groups.into_iter().flatten().map(|group| group.identity.as_str());
        for group in groups.chain(sampled) {
            let Ok(key) = RouteKey::parse(group) else {
                continue;
            };
            let route = AppRoute::ConsumerDetail {
                group: key,
                tab: ConsumerTab::Overview,
            };
            entries.push(SearchEntry::new(
                SearchKind::Consumer,
                group.to_owned(),
                String::new(),
                SearchTarget::Route(route),
            ));
        }

        let producers = pages.producers.read(cx).loaded();
        covers(SearchKind::Producer, producers.is_some());
        let producers = producers
            .into_iter()
            .flatten()
            .map(|group| group.identity.as_str().to_owned())
            .collect::<BTreeSet<_>>();
        entries.extend(producers.into_iter().map(|group| {
            SearchEntry::new(
                SearchKind::Producer,
                group.clone(),
                String::new(),
                SearchTarget::Producer(group),
            )
        }));
        SearchIndex { entries, incomplete }
    }

    /// Uses the normal navigation, so unsaved settings are asked about first.
    fn open_search_target(&mut self, target: SearchTarget, window: &mut Window, cx: &mut Context<Self>) {
        match target {
            SearchTarget::Route(route) => self.select_from_drawer(route, window, cx),
            SearchTarget::Producer(group) => {
                self.select_from_drawer(AppRoute::Producers, window, cx);
                if self.history.current() == &AppRoute::Producers {
                    self.legacy_pages
                        .producers
                        .update(cx, |view, cx| view.select_topology_group(group, window, cx));
                }
            }
            SearchTarget::LookIn { kind, text } => {
                let Some(page) = kind.page() else {
                    return;
                };
                self.select_from_drawer(page.clone(), window, cx);
                if self.history.current() != &page {
                    return;
                }
                let pages = &self.legacy_pages;
                match kind {
                    SearchKind::Page => {}
                    SearchKind::Broker => pages.brokers.update(cx, |view, cx| view.search_for(&text, window, cx)),
                    SearchKind::Topic => pages.topics.update(cx, |view, cx| view.search_for(&text, window, cx)),
                    SearchKind::Consumer => pages
                        .consumers
                        .update(cx, |view, cx| view.search_for(&text, window, cx)),
                    SearchKind::Producer => pages
                        .producers
                        .update(cx, |view, cx| view.search_for(&text, window, cx)),
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "quick_search_tests.rs"]
mod tests;
