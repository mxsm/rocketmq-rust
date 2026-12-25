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

//! Four-tab Message inspector with one lazy, bounded sensitive payload.

use crate::{
    components::form_dialog::single_line,
    features::dashboard_store::ResourceSlot,
    features::message_trace_store::SelectedTrace,
    route::{AppRoute, ConsumerTab, RouteKey, TopicTab},
    services::{AppServices, messages::MessageRequestScope},
    state::Loadable,
};
use gpui::{AppContext as _, Context, Entity, EventEmitter, Subscription, Task, Window};
use gpui_component::input::{InputEvent, InputState};
use rocketmq_dashboard_common::{DEFAULT_TRACE_TOPIC, MessageMetadataRow, MessagePayload};

use super::message_body::BodyView;

/// The Topic of the dead-letter messages of a consumer group starts with this.
pub(super) const DLQ_TOPIC_PREFIX: &str = "%DLQ%";

/// One dead-letter message. Its search also needs a time range that contains the message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DlqEntry {
    pub message_id: String,
    pub store_timestamp: i64,
}

/// A resource that a message names. Opening it starts no search.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MessageLink {
    Route(AppRoute),
    Dlq { group: String, entry: DlqEntry },
}
impl MessageLink {
    pub(super) fn topic(topic: &str) -> Option<Self> {
        let topic = RouteKey::parse(topic).ok()?;
        let tab = TopicTab::Overview;
        Some(Self::Route(AppRoute::TopicDetail { topic, tab }))
    }
    pub(super) fn group(group: &str) -> Option<Self> {
        let group = RouteKey::parse(group).ok()?;
        let tab = ConsumerTab::Overview;
        Some(Self::Route(AppRoute::ConsumerDetail { group, tab }))
    }
    /// The entry in the dead-letter search of a message that was read from its Topic.
    fn dlq(row: &MessageMetadataRow) -> Option<Self> {
        let group = row.identity.topic.strip_prefix(DLQ_TOPIC_PREFIX)?.to_owned();
        let entry = DlqEntry {
            message_id: row.identity.message_id.clone(),
            store_timestamp: row.store_timestamp,
        };
        Some(Self::Dlq { group, entry })
    }
}

pub enum MessageDetailIntent {
    Consume,
    Open(MessageLink),
}
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum MessageTab {
    #[default]
    Overview,
    Properties,
    Body,
    Trace,
}

pub struct MessageDetail {
    services: AppServices,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    revision: u64,
    row: MessageMetadataRow,
    links: Vec<(&'static str, MessageLink)>,
    tab: MessageTab,
    payload: ResourceSlot<MessagePayload>,
    task: Option<Task<()>>,
    body: Option<BodyView>,
    consume_disabled_reason: Option<&'static str>,
    trace: SelectedTrace,
    trace_task: Option<Task<()>>,
    trace_topic: Option<Entity<InputState>>,
    trace_subscription: Option<Subscription>,
}
impl EventEmitter<MessageDetailIntent> for MessageDetail {}
impl MessageDetail {
    pub fn new(services: AppServices, revision: u64, row: MessageMetadataRow) -> Self {
        let session_owner = services.current_session();
        Self {
            services,
            session_owner,
            access_task: None,
            revision,
            links: [
                MessageLink::topic(&row.identity.topic).map(|link| ("Open Topic", link)),
                MessageLink::dlq(&row).map(|link| ("Open in DLQ Messages", link)),
            ]
            .into_iter()
            .flatten()
            .collect(),
            row,
            tab: MessageTab::Overview,
            payload: ResourceSlot::default(),
            task: None,
            body: None,
            consume_disabled_reason: None,
            trace: SelectedTrace::default(),
            trace_task: None,
            trace_topic: None,
            trace_subscription: None,
        }
    }
    /// The detail of a dead-letter message. The page that shows it knows its original.
    pub fn read_only(
        services: AppServices,
        revision: u64,
        row: MessageMetadataRow,
        links: Vec<(&'static str, MessageLink)>,
        reason: &'static str,
    ) -> Self {
        let mut detail = Self::new(services, revision, row);
        detail.links = links;
        detail.consume_disabled_reason = Some(reason);
        detail
    }
    pub fn set_consume_disabled(&mut self, reason: Option<&'static str>, cx: &mut Context<Self>) {
        self.consume_disabled_reason = reason;
        cx.notify();
    }
    pub(super) fn load_payload(&mut self, cx: &mut Context<Self>) {
        if self.services.current_session() != self.session_owner {
            return;
        }
        let Some(request) = self.payload.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let identity = self.row.identity.clone();
        self.task = Some(cx.spawn(async move |this, cx| {
            let scope = MessageRequestScope {
                revision: request.revision(),
                epoch: request.epoch(),
            };
            let result = services.message_payload(scope, identity).await.map(Some);
            let _ = this.update(cx, |detail, cx| {
                if !detail.payload.finish(request, detail.revision, result) {
                    return;
                }
                detail.body = detail.payload.state.value().map(BodyView::from_payload);
                cx.notify();
            });
        }));
    }
    pub fn clear_sensitive(&mut self, cx: &mut Context<Self>) {
        self.access_task = None;
        self.session_owner = None;
        self.task = None;
        self.payload.clear();
        self.body = None;
        self.trace_task = None;
        self.trace.clear();
        self.trace_topic = None;
        self.trace_subscription = None;
        cx.notify();
    }
    fn copy(&mut self, value: String, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(crate::components::protected_action::copy(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            value,
            window,
            cx,
        ));
    }
    fn toggle_body_format(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(crate::components::protected_action::run(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            window,
            cx,
            |detail, _, cx| {
                if let Some(body) = &mut detail.body {
                    body.toggle_format();
                    cx.notify();
                }
            },
        ));
    }
    fn select_tab(&mut self, tab: MessageTab, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(crate::components::protected_action::run(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            window,
            cx,
            move |detail, window, cx| detail.select_authorized_tab(tab, window, cx),
        ));
    }
    fn select_authorized_tab(&mut self, tab: MessageTab, window: &mut Window, cx: &mut Context<Self>) {
        self.tab = tab;
        if matches!(tab, MessageTab::Body | MessageTab::Properties) && matches!(self.payload.state, Loadable::Idle) {
            self.load_payload(cx);
        }
        if tab == MessageTab::Trace {
            if self.trace_topic.is_none() {
                let topic = cx.new(|cx| {
                    InputState::new(window, cx)
                        .validate(single_line)
                        .default_value(DEFAULT_TRACE_TOPIC)
                });
                self.trace_subscription = Some(cx.subscribe(&topic, |detail, _, event, cx| match event {
                    InputEvent::Change => {
                        detail.trace_task = None;
                        detail.trace.clear();
                        cx.notify();
                    }
                    InputEvent::PressEnter { .. } => detail.load_trace(cx),
                    _ => {}
                }));
                self.trace_topic = Some(topic);
            }
            if matches!(self.trace.state, Loadable::Idle) {
                self.load_trace(cx);
            }
        }
        cx.notify();
    }
    fn load_trace(&mut self, cx: &mut Context<Self>) {
        if self.services.current_session() != self.session_owner {
            return;
        }
        let trace_topic = self.trace_topic.as_ref().map_or_else(
            || DEFAULT_TRACE_TOPIC.to_owned(),
            |input| input.read(cx).value().trim().to_owned(),
        );
        let Some(request) = self.trace.begin(self.row.identity.clone(), trace_topic, self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.trace_task = Some(cx.spawn(async move |this, cx| {
            let result = services.message_trace(request.scope, request.query.clone()).await;
            let _ = this.update(cx, |detail, cx| {
                if detail.trace.finish(&request, detail.revision, result) {
                    detail.trace_task = None;
                    cx.notify();
                }
            });
        }));
        cx.notify();
    }
    #[cfg(test)]
    pub(crate) fn select_body_for_test(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.select_tab(MessageTab::Body, window, cx);
    }
    #[cfg(test)]
    pub(crate) fn has_payload(&self) -> bool {
        self.payload.state.value().is_some() || self.body.is_some()
    }
    #[cfg(test)]
    pub(crate) fn trace_for_test(&self) -> Option<&rocketmq_dashboard_common::MessageTrace> {
        self.trace.state.value()
    }
}

#[cfg(test)]
#[path = "message_detail_session_tests.rs"]
mod session_tests;

#[path = "message_detail_render.rs"]
mod render;
