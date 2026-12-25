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

use gpui::{Context, Subscription, Window};

use super::{LegacyPageCache, RocketmqDashboard};
use crate::{
    features::message_detail::{DlqEntry, MessageLink},
    route::AppRoute,
};

impl RocketmqDashboard {
    pub(super) fn message_subscriptions(
        pages: &LegacyPageCache,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> [Subscription; 2] {
        [
            cx.subscribe_in(&pages.messages, window, |this, _, link: &MessageLink, window, cx| {
                this.open_message_link(link, window, cx);
            }),
            cx.subscribe_in(&pages.dlq, window, |this, _, link: &MessageLink, window, cx| {
                this.open_message_link(link, window, cx);
            }),
        ]
    }

    fn open_message_link(&mut self, link: &MessageLink, window: &mut Window, cx: &mut Context<Self>) {
        match link {
            MessageLink::Route(route) => self.navigate(route.clone(), window, cx),
            MessageLink::Dlq { group, entry } => self.open_dlq_search(group, Some(entry), window, cx),
        }
    }

    /// Opens the message search with a Topic. It fills in the name and starts no search.
    pub(super) fn open_message_search(&mut self, topic: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.navigate(AppRoute::Messages, window, cx);
        if matches!(self.history.current(), AppRoute::Messages) {
            self.legacy_pages
                .messages
                .update(cx, |view, cx| view.choose_topic(topic, window, cx));
        }
    }

    /// Opens the dead-letter search with a group. It fills in the fields and starts no search.
    pub(super) fn open_dlq_search(
        &mut self,
        group: &str,
        entry: Option<&DlqEntry>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.navigate(AppRoute::DlqMessages, window, cx);
        if matches!(self.history.current(), AppRoute::DlqMessages) {
            self.legacy_pages
                .dlq
                .update(cx, |view, cx| view.choose_group(group, entry, window, cx));
        }
    }

    /// Selects a producer group. The operator still chooses the Topic of its connections.
    pub(super) fn open_producer_group(&mut self, group: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.navigate(AppRoute::Producers, window, cx);
        if matches!(self.history.current(), AppRoute::Producers) {
            self.legacy_pages.producers.update(cx, |view, cx| {
                view.select_topology_group(group.to_owned(), window, cx);
            });
        }
    }
}
