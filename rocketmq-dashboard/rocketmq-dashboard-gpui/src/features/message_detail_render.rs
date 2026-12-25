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
//! The four tabs of a message. Only the overview is available without another read.

use gpui::{
    Context, Div, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _, button::ButtonVariants as _, input::Input,
    scroll::ScrollableElement as _, tab::TabBar,
};
use rocketmq_dashboard_common::{MessagePayload, MessageTextPreview};

use super::{BodyView, MessageDetail, MessageDetailIntent, MessageTab};
use crate::{
    components::{
        figures::{self, fact, figure, grouped},
        focus_button::{focus_button, focus_tab},
        grid::{self, GridRow, flexible, text},
        list_panel,
        states::{self, NoAction, NoticeTone},
        trace_timeline::{self, precise_time},
    },
    i18n::{tr, tr_format},
    state::Loadable,
    theme::ActivePalette as _,
};

const TABS: [(MessageTab, &str, &str); 4] = [
    (MessageTab::Overview, "Overview", "message-tab-overview"),
    (MessageTab::Properties, "Properties", "message-tab-properties"),
    (MessageTab::Body, "Body", "message-tab-body"),
    (MessageTab::Trace, "Trace", "message-tab-trace"),
];

fn column() -> Div {
    div().w_full().min_w_0().flex().flex_col().gap_4()
}

/// Tags or Keys. A message can have none.
fn label(value: &Option<MessageTextPreview>) -> String {
    value
        .as_ref()
        .map_or_else(|| tr("None").to_owned(), MessageTextPreview::display)
}

impl MessageDetail {
    fn render_header(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let identity = &self.row.identity;
        div()
            .w_full()
            .min_w_0()
            .flex_shrink_0()
            .px_4()
            .pt_3()
            .flex()
            .flex_col()
            .gap_1()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .font_semibold()
                            .text_color(palette.heading)
                            .child(identity.message_id.clone()),
                    )
                    .child(
                        focus_button("message-copy-id")
                            .debug_selector(|| "message-copy-id".to_owned())
                            .icon(IconName::Copy)
                            .tooltip(tr("Copy Message ID"))
                            .xsmall()
                            .ghost()
                            .flex_none()
                            .on_click(cx.listener(|detail, _, window, cx| {
                                detail.copy(detail.row.identity.message_id.clone(), window, cx);
                            })),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .whitespace_normal()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .child(identity.topic.clone()),
            )
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_1()
                    .ml(px(-8.))
                    .children(self.links.iter().enumerate().map(|(index, (label, link))| {
                        let link = link.clone();
                        focus_button(("message-link", index))
                            .debug_selector(move || format!("message-link-{index}"))
                            .label(tr(label))
                            .icon(IconName::ExternalLink)
                            .small()
                            .ghost()
                            .on_click(cx.listener(move |_, _, _, cx| cx.emit(MessageDetailIntent::Open(link.clone()))))
                    })),
            )
            .child(
                TabBar::new("message-detail-tabs")
                    .underline()
                    .selected_index(TABS.iter().position(|(tab, ..)| *tab == self.tab).unwrap_or_default())
                    .children(TABS.map(|(_, label, id)| focus_tab().label(tr(label)).debug_selector(move || id.into())))
                    .on_click(cx.listener(|detail, index: &usize, window, cx| {
                        if let Some((tab, ..)) = TABS.get(*index) {
                            detail.select_tab(*tab, window, cx);
                        }
                    })),
            )
    }

    fn render_overview(&self, cx: &mut Context<Self>) -> Div {
        let row = &self.row;
        column()
            .child(figures::strip(
                [
                    figure(tr("Queue"), row.queue_id.to_string()),
                    figure(tr("Queue offset"), grouped(row.queue_offset)),
                    figure(tr("Stored bytes"), grouped(row.store_size)),
                    figure(tr("Redeliveries"), grouped(row.reconsume_times)),
                ],
                cx,
            ))
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(fact(tr("Stored (UTC)"), precise_time(row.store_timestamp), cx))
                    .child(fact(tr("Born (UTC)"), precise_time(row.born_timestamp), cx))
                    .child(fact(tr("Tags"), label(&row.tags), cx))
                    .child(fact(tr("Keys"), label(&row.keys), cx))
                    .child(fact(tr("Born host"), row.born_host.display(), cx))
                    .child(fact(tr("Store host"), row.store_host.display(), cx))
                    .child(fact(
                        tr("Flags"),
                        tr_format!("%{flags} · system %{system}", flags = row.flag, system = row.sys_flag),
                        cx,
                    ))
                    .child(fact(
                        tr("Transaction offset"),
                        grouped(row.prepared_transaction_offset),
                        cx,
                    )),
            )
            .child(self.render_consume(cx))
    }

    fn render_consume(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let action = focus_button("message-consume")
            .label(tr("Consume directly…"))
            .small()
            .outline()
            .disabled(self.consume_disabled_reason.is_some())
            .debug_selector(|| "message-consume".into())
            .on_click(cx.listener(|_, _, _, cx| cx.emit(MessageDetailIntent::Consume)));
        div()
            .w_full()
            .min_w_0()
            .pt_4()
            .flex()
            .flex_col()
            .gap_1()
            .border_t_1()
            .border_color(palette.rule)
            .child(figures::section(tr("Direct consumption"), Some(action), cx))
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .whitespace_normal()
                    .text_sm()
                    .text_color(palette.secondary_text)
                    .map(|text| match self.consume_disabled_reason {
                        Some(reason) => text
                            .debug_selector(|| "message-consume-unavailable-reason".into())
                            .child(tr(reason)),
                        None => text.child(tr("Sends this message once to one client of a consumer group.")),
                    }),
            )
    }

    /// Shows why the properties and the body are not available.
    fn render_unavailable(&self, cx: &mut Context<Self>) -> Div {
        match &self.payload.state {
            Loadable::Failed { error, .. } => states::error_state(
                tr("The message details could not be loaded"),
                error.localized_summary(),
                Some(cx.listener(|detail: &mut Self, _: &gpui::ClickEvent, _, cx| detail.load_payload(cx))),
                None::<NoAction>,
                cx,
            )
            .debug_selector(|| "message-payload-error".to_owned()),
            _ => div()
                .text_sm()
                .text_color(cx.palette().secondary_text)
                .child(tr("Loading Message details…")),
        }
    }

    fn render_properties(&self, payload: &MessagePayload, cx: &mut Context<Self>) -> Div {
        let count = payload.properties().len();
        column()
            .when(payload.properties_truncated, |body| {
                body.child(
                    states::notice(
                        NoticeTone::Warning,
                        tr("Properties preview is limited to 128 entries / 64 KiB."),
                        cx,
                    )
                    .debug_selector(|| "message-properties-truncated".to_owned()),
                )
            })
            .child(if count == 0 {
                states::empty_state(
                    tr("No properties"),
                    tr("The message was returned without properties."),
                    cx,
                )
            } else {
                grid::render(
                    "message-properties",
                    &[text("Name", 190.), flexible("Value")],
                    payload.properties().iter().map(|(name, value)| GridRow {
                        cells: vec![name.clone().into(), value.clone().into()],
                        note: None,
                    }),
                    None,
                    cx,
                )
            })
    }

    /// The text has its own scroll area below these controls.
    fn render_body(&self, payload: &MessagePayload, body: &BodyView, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let summary = tr_format!(
            "%{bytes} bytes in source · %{kind}",
            bytes = grouped(payload.original_body_bytes as u64),
            kind = if body.is_utf8() {
                tr("UTF-8 text")
            } else {
                tr("Binary / lossy UTF-8 preview")
            }
        );
        let format = body.is_json().then(|| {
            focus_button("message-body-format")
                .label(if body.is_formatted() {
                    tr("Show plain text")
                } else {
                    tr("Format JSON")
                })
                .small()
                .outline()
                .debug_selector(|| "message-body-format".into())
                .on_click(cx.listener(|detail, _, window, cx| detail.toggle_body_format(window, cx)))
        });
        let truncated = payload.body_truncated || body.is_limited();
        column()
            .size_full()
            .gap_3()
            .child(
                div()
                    .w_full()
                    .flex_shrink_0()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w(px(180.))
                            .whitespace_normal()
                            .text_sm()
                            .text_color(palette.secondary_text)
                            .child(summary),
                    )
                    .children(format)
                    .child(
                        focus_button("message-body-copy")
                            .debug_selector(|| "message-body-copy".to_owned())
                            .icon(IconName::Copy)
                            .tooltip(tr("Copy the text on screen"))
                            .small()
                            .ghost()
                            .on_click(cx.listener(|detail, _, window, cx| {
                                if let Some(text) = detail.body.as_ref().map(|body| body.text().to_string()) {
                                    detail.copy(text, window, cx);
                                }
                            })),
                    ),
            )
            .when(truncated, |column| {
                column.child(
                    states::notice(
                        NoticeTone::Warning,
                        tr("Preview truncated to a bounded size; the original message is unchanged."),
                        cx,
                    )
                    .debug_selector(|| "message-body-truncated".to_owned()),
                )
            })
            .child(
                div()
                    .debug_selector(|| "message-body-preview".into())
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .overflow_hidden()
                    .rounded(crate::theme::metrics::CONTROL_RADIUS)
                    .border_1()
                    .border_color(palette.rule)
                    .bg(palette.faint)
                    .child(body.render(cx)),
            )
    }

    fn render_trace(&self, cx: &mut Context<Self>) -> Div {
        column()
            .child(
                div()
                    .w_full()
                    .flex()
                    .flex_wrap()
                    .items_end()
                    .gap_2()
                    .children(
                        self.trace_topic
                            .as_ref()
                            .map(|topic| list_panel::field("Trace Topic", Input::new(topic), cx)),
                    )
                    .child(
                        focus_button("message-trace-reload")
                            .label(tr("Reload Trace"))
                            .outline()
                            .debug_selector(|| "message-trace-reload".into())
                            .on_click(cx.listener(|detail, _, _, cx| detail.load_trace(cx))),
                    ),
            )
            .child(trace_timeline::render(
                &self.trace.state,
                (
                    "The Trace Topic was changed",
                    "Select “Reload Trace” to read the records from it.",
                ),
                cx.listener(|detail, _, _, cx| detail.load_trace(cx)),
                cx,
            ))
    }
}

impl Render for MessageDetail {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let payload = self.payload.state.value();
        let content = match (self.tab, payload, &self.body) {
            (MessageTab::Overview, ..) => self.render_overview(cx),
            (MessageTab::Trace, ..) => self.render_trace(cx),
            (MessageTab::Properties, Some(payload), _) => self.render_properties(payload, cx),
            (MessageTab::Body, Some(payload), Some(body)) => self.render_body(payload, body, cx),
            _ => self.render_unavailable(cx),
        };
        // The body scrolls below its controls. The other tabs scroll as a whole.
        let fixed = self.tab == MessageTab::Body && self.body.is_some();
        let area = div().flex_1().min_h_0().w_full();
        div()
            .size_full()
            .min_w_0()
            .flex()
            .flex_col()
            .text_color(cx.palette().text)
            .child(self.render_header(cx))
            .child(if fixed {
                area.p_4().child(content)
            } else {
                area.child(
                    div()
                        .size_full()
                        .overflow_y_scrollbar()
                        .child(div().w_full().min_w_0().p_4().child(content)),
                )
            })
    }
}
