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

pub(super) use crate::components::trace_timeline::format_time;
use crate::i18n::{tr, tr_format};
use crate::{
    features::dashboard_store::ResourceSlot,
    features::message_trace_store::SelectedTrace,
    services::{AppServices, messages::MessageRequestScope},
    state::Loadable,
};
use gpui::{
    AppContext as _, Context, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _, Render,
    Styled as _, Subscription, Task, Window, div,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _,
    button::Button,
    input::{Input, InputEvent, InputState},
    scroll::ScrollableElement as _,
    tab::{Tab, TabBar},
};
use rocketmq_dashboard_common::{DEFAULT_TRACE_TOPIC, MESSAGE_BODY_MAX_BYTES, MessageMetadataRow, MessagePayload};

pub enum MessageDetailIntent {
    Consume,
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
    tab: MessageTab,
    payload: ResourceSlot<MessagePayload>,
    task: Option<Task<()>>,
    preview: Option<BodyPreview>,
    json: bool,
    copied: bool,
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
            row,
            tab: MessageTab::Overview,
            payload: ResourceSlot::default(),
            task: None,
            preview: None,
            json: false,
            copied: false,
            consume_disabled_reason: None,
            trace: SelectedTrace::default(),
            trace_task: None,
            trace_topic: None,
            trace_subscription: None,
        }
    }
    pub fn read_only(services: AppServices, revision: u64, row: MessageMetadataRow, reason: &'static str) -> Self {
        let mut detail = Self::new(services, revision, row);
        detail.consume_disabled_reason = Some(reason);
        detail
    }
    fn load_payload(&mut self, cx: &mut Context<Self>) {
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
                detail.preview = detail.payload.state.value().map(BodyPreview::from_payload);
                detail.json = detail.preview.as_ref().is_some_and(|preview| preview.pretty.is_some());
                cx.notify();
            });
        }));
    }
    pub fn clear_sensitive(&mut self, cx: &mut Context<Self>) {
        self.access_task = None;
        self.session_owner = None;
        self.task = None;
        self.payload.clear();
        self.preview = None;
        self.json = false;
        self.trace_task = None;
        self.trace.clear();
        self.trace_topic = None;
        self.trace_subscription = None;
        cx.notify();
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
                let topic = cx.new(|cx| InputState::new(window, cx).default_value(DEFAULT_TRACE_TOPIC));
                self.trace_subscription = Some(cx.subscribe(&topic, |detail, _, event, cx| {
                    if matches!(event, InputEvent::Change) {
                        detail.trace_task = None;
                        detail.trace.clear();
                        cx.notify();
                    }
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
        self.payload.state.value().is_some() || self.preview.is_some()
    }
    #[cfg(test)]
    pub(crate) fn trace_for_test(&self) -> Option<&rocketmq_dashboard_common::MessageTrace> {
        self.trace.state.value()
    }

    fn content(&self, cx: &Context<Self>) -> gpui::Div {
        match self.tab {
            MessageTab::Overview => div()
                .flex()
                .flex_col()
                .gap_2()
                .child(tr_format!("Topic: %{topic}", topic = self.row.identity.topic))
                .child(tr_format!("Message ID: %{id}", id = self.row.identity.message_id))
                .child(
                    Button::new("message-copy-id")
                        .label(tr("Copy Message ID"))
                        .outline()
                        .debug_selector(|| "message-copy-id".into())
                        .on_click(cx.listener(|detail, _, window, cx| {
                            let message_id = detail.row.identity.message_id.clone();
                            detail.access_task = Some(crate::components::protected_action::run(
                                detail.services.clone(),
                                detail.session_owner.clone(),
                                detail.revision,
                                window,
                                cx,
                                move |detail, _, cx| {
                                    cx.write_to_clipboard(gpui::ClipboardItem::new_string(message_id));
                                    detail.copied = true;
                                    cx.notify();
                                },
                            ));
                        })),
                )
                .children(self.copied.then(|| div().child(tr("Message ID copied."))))
                .child(tr_format!(
                    "Tags: %{tags}",
                    tags = self
                        .row
                        .tags
                        .as_ref()
                        .map_or_else(|| "-".into(), |value| value.display())
                ))
                .child(tr_format!(
                    "Keys: %{keys}",
                    keys = self
                        .row
                        .keys
                        .as_ref()
                        .map_or_else(|| "-".into(), |value| value.display())
                ))
                .child(tr_format!("Born host: %{host}", host = self.row.born_host.display()))
                .child(tr_format!("Store host: %{host}", host = self.row.store_host.display()))
                .child(tr_format!(
                    "Born (UTC): %{born} · Stored (UTC): %{stored}",
                    born = format_time(self.row.born_timestamp),
                    stored = format_time(self.row.store_timestamp)
                ))
                .child(tr_format!(
                    "Queue: %{queue} · Queue offset: %{offset}",
                    queue = self.row.queue_id,
                    offset = self.row.queue_offset
                ))
                .child(tr_format!(
                    "Stored bytes: %{bytes} · Reconsumed: %{reconsumed}",
                    bytes = self.row.store_size,
                    reconsumed = self.row.reconsume_times
                ))
                .child(tr_format!(
                    "Flags: %{flags} · System flags: %{system} · Transaction offset: %{offset}",
                    flags = self.row.flag,
                    system = self.row.sys_flag,
                    offset = self.row.prepared_transaction_offset
                ))
                .child(
                    Button::new("message-consume")
                        .label(tr("Consume directly…"))
                        .outline()
                        .disabled(self.consume_disabled_reason.is_some())
                        .debug_selector(|| "message-consume".into())
                        .on_click(cx.listener(|_, _, _, cx| cx.emit(MessageDetailIntent::Consume))),
                )
                .children(self.consume_disabled_reason.map(|reason| {
                    div()
                        .text_sm()
                        .debug_selector(|| "message-consume-unavailable-reason".into())
                        .child(tr(reason))
                })),
            MessageTab::Trace => div()
                .w_full()
                .min_w_0()
                .flex()
                .flex_col()
                .gap_3()
                .children(
                    self.trace_topic
                        .as_ref()
                        .map(|topic| div().w_full().child(tr("Trace Topic")).child(Input::new(topic))),
                )
                .child(
                    Button::new("message-trace-reload")
                        .label(tr("Reload Trace"))
                        .outline()
                        .debug_selector(|| "message-trace-reload".into())
                        .on_click(cx.listener(|detail, _, _, cx| detail.load_trace(cx))),
                )
                .child(crate::components::trace_timeline::render(&self.trace.state, cx)),
            MessageTab::Body | MessageTab::Properties => {
                let Some(payload) = self.payload.state.value() else {
                    return match &self.payload.state {
                        Loadable::Failed { error, .. } => {
                            div().flex().flex_col().gap_2().child(error.localized_summary()).child(
                                Button::new("message-detail-retry")
                                    .label(tr("Retry details"))
                                    .outline()
                                    .on_click(cx.listener(|detail, _, _, cx| detail.load_payload(cx))),
                            )
                        }
                        _ => div().child(tr("Loading Message details…")),
                    };
                };
                if self.tab == MessageTab::Properties {
                    return div()
                        .flex()
                        .flex_col()
                        .gap_2()
                        .child(if payload.properties_truncated {
                            tr("Properties preview is limited to 128 entries / 64 KiB.")
                        } else {
                            tr("Message properties")
                        })
                        .children(
                            payload
                                .properties()
                                .iter()
                                .map(|(key, value)| div().flex().gap_2().child(key.clone()).child(value.clone())),
                        )
                        .children(
                            payload
                                .properties()
                                .is_empty()
                                .then(|| div().child(tr("No properties returned."))),
                        );
                }
                let Some(preview) = &self.preview else {
                    return div().child(tr("Body preview unavailable."));
                };
                let text = if self.json {
                    preview.pretty.as_ref().unwrap_or(&preview.raw)
                } else {
                    &preview.raw
                };
                div()
                    .flex()
                    .flex_col()
                    .gap_2()
                    .child(tr_format!(
                        "%{bytes} bytes in source · %{kind}",
                        bytes = payload.original_body_bytes,
                        kind = if preview.utf8 {
                            tr("UTF-8 text")
                        } else {
                            tr("Binary / lossy UTF-8 preview")
                        }
                    ))
                    .children((payload.body_truncated || preview.limited).then(|| {
                        div().child(tr(
                            "Preview truncated to a bounded size; the original message is unchanged.",
                        ))
                    }))
                    .children(preview.pretty.as_ref().map(|_| {
                        Button::new("message-body-format")
                            .label(if self.json {
                                tr("Show plain text")
                            } else {
                                tr("Format JSON")
                            })
                            .outline()
                            .debug_selector(|| "message-body-format".into())
                            .on_click(cx.listener(|detail, _, window, cx| {
                                detail.access_task = Some(crate::components::protected_action::run(
                                    detail.services.clone(),
                                    detail.session_owner.clone(),
                                    detail.revision,
                                    window,
                                    cx,
                                    |detail, _, cx| {
                                        detail.json = !detail.json;
                                        cx.notify();
                                    },
                                ));
                            }))
                    }))
                    .child(
                        div()
                            .id("message-body-preview")
                            .debug_selector(|| "message-body-preview".into())
                            .text_sm()
                            .font_family("monospace")
                            .whitespace_normal()
                            .child(text.clone()),
                    )
            }
        }
    }
}

#[cfg(test)]
#[path = "message_detail_session_tests.rs"]
mod session_tests;
impl Render for MessageDetail {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let index = match self.tab {
            MessageTab::Overview => 0,
            MessageTab::Properties => 1,
            MessageTab::Body => 2,
            MessageTab::Trace => 3,
        };
        div()
            .size_full()
            .flex()
            .flex_col()
            .gap_3()
            .text_color(cx.theme().foreground)
            .child(
                TabBar::new("message-detail-tabs")
                    .selected_index(index)
                    .children(
                        [
                            (tr("Overview"), "message-tab-overview"),
                            (tr("Properties"), "message-tab-properties"),
                            (tr("Body"), "message-tab-body"),
                            (tr("Trace"), "message-tab-trace"),
                        ]
                        .into_iter()
                        .map(|(label, id)| Tab::new().label(label).debug_selector(move || id.into())),
                    )
                    .on_click(cx.listener(|detail, index, window, cx| {
                        detail.select_tab(
                            match *index {
                                0 => MessageTab::Overview,
                                1 => MessageTab::Properties,
                                2 => MessageTab::Body,
                                _ => MessageTab::Trace,
                            },
                            window,
                            cx,
                        )
                    })),
            )
            .child(div().flex_1().min_h_0().overflow_y_scrollbar().child(self.content(cx)))
    }
}

struct BodyPreview {
    raw: String,
    pretty: Option<String>,
    utf8: bool,
    limited: bool,
}
impl BodyPreview {
    fn from_payload(payload: &MessagePayload) -> Self {
        let utf8 = std::str::from_utf8(payload.body()).is_ok();
        let mut raw = String::from_utf8_lossy(payload.body()).into_owned();
        let mut limited = raw.len() > MESSAGE_BODY_MAX_BYTES;
        raw.truncate(raw.floor_char_boundary(MESSAGE_BODY_MAX_BYTES));
        let pretty = if utf8 && !payload.body_truncated {
            serde_json::from_slice::<serde_json::Value>(payload.body())
                .ok()
                .and_then(|value| serde_json::to_string_pretty(&value).ok())
                .map(|mut text| {
                    if text.len() > MESSAGE_BODY_MAX_BYTES {
                        limited = true;
                        text.truncate(text.floor_char_boundary(MESSAGE_BODY_MAX_BYTES));
                    }
                    text
                })
        } else {
            None
        };
        Self {
            raw,
            pretty,
            utf8,
            limited,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::services::messages::test_support::row;
    use std::collections::BTreeMap;
    #[test]
    fn message_body_preview_formats_json_preserves_text_and_bounds_lossy_or_expanded_output() {
        let json = MessagePayload::bounded(row().identity, br#"{"key":[1,2]}"#.to_vec(), BTreeMap::new());
        let preview = BodyPreview::from_payload(&json);
        assert!(preview.pretty.unwrap().contains("\n"));
        assert_eq!(preview.raw, r#"{"key":[1,2]}"#);
        let text = MessagePayload::bounded(row().identity, b"plain\ntext".to_vec(), BTreeMap::new());
        let preview = BodyPreview::from_payload(&text);
        assert!(preview.pretty.is_none());
        assert_eq!(preview.raw, "plain\ntext");
        let binary = MessagePayload::bounded(row().identity, vec![0xff; MESSAGE_BODY_MAX_BYTES + 1], BTreeMap::new());
        let preview = BodyPreview::from_payload(&binary);
        assert!(!preview.utf8);
        assert!(preview.limited);
        assert!(preview.raw.len() <= MESSAGE_BODY_MAX_BYTES);
        assert!(preview.pretty.is_none());
    }
}
