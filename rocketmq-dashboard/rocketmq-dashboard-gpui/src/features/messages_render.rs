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
//! Layout of the Messages page: the query, the page of results and the open message.

use gpui::{
    Context, Div, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    input::Input,
    tab::{Tab, TabBar},
};
use rocketmq_dashboard_common::{MessagePageExtent, MessageSearchQuery};

use super::MessagesView;
use crate::{
    components::{
        app_shell::page_gutter,
        detail_host,
        list_panel::{self, Paging, field},
        states::{self, NoAction, NoticeTone},
        table_columns, topic_picker,
        trace_timeline::format_time,
    },
    features::{message_dialogs::ConsumeState, messages_store::MessageSearchMode},
    i18n::{tr, tr_format},
    state::Loadable,
    theme::{ActivePalette as _, NumericText as _},
};

const MODES: [(MessageSearchMode, &str, &str); 3] = [
    (MessageSearchMode::TopicRange, "By time", "message-mode-range"),
    (MessageSearchMode::Key, "By Key", "message-mode-key"),
    (MessageSearchMode::MessageId, "By Message ID", "message-mode-id"),
];
/// Minutes before now.
const RANGES: [(i64, &str); 3] = [(15, "Last 15 minutes"), (60, "Last hour"), (24 * 60, "Last day")];

/// Names the query that the results belong to.
fn describe(query: &MessageSearchQuery) -> String {
    match query {
        MessageSearchQuery::TopicRange { topic, begin, end, .. } => tr_format!(
            "%{topic} · %{begin} to %{end} UTC",
            topic = topic,
            begin = format_time(*begin),
            end = format_time(*end),
        ),
        MessageSearchQuery::Key { topic, key } => tr_format!("%{topic} · Key %{key}", topic = topic, key = key),
        MessageSearchQuery::MessageId { topic, message_id } => {
            tr_format!("%{topic} · Message ID %{id}", topic = topic, id = message_id)
        }
    }
}

impl MessagesView {
    /// Says what the query needs or what limits its result.
    fn hint(&self) -> &'static str {
        match &self.topic_candidates.state {
            Loadable::InitialLoading => "Loading the Topics. You can already enter one.",
            Loadable::Failed { previous: None, .. } => "Topics could not be listed. Enter the Topic.",
            state
                if state
                    .value()
                    .is_some_and(|inventory| !inventory.completeness.is_complete()) =>
            {
                "Some Topics could not be listed. Enter a Topic that is missing."
            }
            _ => match self.mode {
                MessageSearchMode::TopicRange => {
                    "Each page is a scan of the Broker queues and is sorted by stored time. The total is not known."
                }
                MessageSearchMode::Key => "A Key search returns at most 64 messages.",
                MessageSearchMode::MessageId => "Use the physical ID or the ID that the producer assigned.",
            },
        }
    }

    fn render_query(&self, direct: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let selected = MODES.iter().position(|(mode, ..)| *mode == self.mode);
        let tabs = TabBar::new("message-modes")
            .underline()
            .selected_index(selected.unwrap_or_default())
            .children(MODES.map(|(_, label, id)| Tab::new().label(tr(label)).debug_selector(move || id.into())))
            .on_click(cx.listener(|view, index: &usize, window, cx| {
                if let Some((mode, ..)) = MODES.get(*index) {
                    view.set_mode(*mode, window, cx);
                }
            }));
        let range = self.mode == MessageSearchMode::TopicRange;
        let picker = div()
            .w_full()
            .flex()
            .items_center()
            .gap_1()
            .child(
                div()
                    .id("message-topic-picker")
                    .debug_selector(|| "message-topic-picker".into())
                    .flex_1()
                    .min_w_0()
                    .child(topic_picker::render(&self.topic_picker)),
            )
            .child(
                Button::new("message-topics-refresh")
                    .debug_selector(|| "message-topics-refresh".into())
                    .icon(IconName::Redo)
                    .tooltip(tr("Refresh Topics"))
                    .ghost()
                    .disabled(!direct)
                    .loading(matches!(
                        self.topic_candidates.state,
                        Loadable::InitialLoading | Loadable::Refreshing(_)
                    ))
                    .on_click(cx.listener(|view, _, window, cx| view.load_topics(window, cx))),
            );
        let fields = div()
            .w_full()
            .flex()
            .flex_wrap()
            .items_end()
            .gap_3()
            .child(field("Listed Topics", picker, cx))
            .child(field("Topic", Input::new(&self.topic), cx))
            .map(|fields| match self.mode {
                MessageSearchMode::TopicRange => fields
                    .child(
                        field("Begin (UTC)", Input::new(&self.begin), cx)
                            .debug_selector(|| "message-begin-field".into())
                            .min_w(px(176.)),
                    )
                    .child(
                        field("End (UTC, inclusive)", Input::new(&self.end), cx)
                            .debug_selector(|| "message-end-field".into())
                            .min_w(px(176.)),
                    )
                    .child(
                        field("Rows per page", Input::new(&self.page_size), cx)
                            .debug_selector(|| "message-page-size-field".into())
                            .min_w(px(96.))
                            .max_w(px(96.)),
                    ),
                MessageSearchMode::Key => fields.child(
                    field("Message Key", Input::new(&self.key), cx)
                        .debug_selector(|| "message-key-field".into())
                        .min_w(px(260.))
                        .max_w(px(460.)),
                ),
                MessageSearchMode::MessageId => fields.child(
                    field("Message ID", Input::new(&self.message_id), cx)
                        .debug_selector(|| "message-id-field".into())
                        .min_w(px(260.))
                        .max_w(px(460.)),
                ),
            })
            .child(
                Button::new("message-search")
                    .debug_selector(|| "message-search".into())
                    .label(tr("Search"))
                    .icon(IconName::Search)
                    .primary()
                    .disabled(!direct)
                    .loading(matches!(self.store.rows, Loadable::InitialLoading))
                    .on_click(cx.listener(|view, _, window, cx| view.search(window, cx))),
            );
        let footer = div()
            .w_full()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_2()
            .child(match &self.draft_error {
                Some(error) => div()
                    .debug_selector(|| "message-query-error".to_owned())
                    .flex_1()
                    .min_w(px(260.))
                    .text_sm()
                    .text_color(palette.danger.base)
                    .child(error.localized_summary()),
                None => div()
                    .flex_1()
                    .min_w(px(260.))
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(tr(self.hint())),
            })
            .when(range, |footer| {
                footer.children(RANGES.map(|(minutes, label)| {
                    Button::new(("message-range", minutes as usize))
                        .debug_selector(move || format!("message-range-{minutes}"))
                        .label(tr(label))
                        .xsmall()
                        .ghost()
                        .on_click(cx.listener(move |view, _, window, cx| view.choose_range(minutes, window, cx)))
                }))
            });
        list_panel::surface(
            None,
            div()
                .w_full()
                .flex()
                .flex_col()
                .child(
                    div()
                        .w_full()
                        .px_4()
                        .pt_1()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .justify_between()
                        .gap_2()
                        .border_b_1()
                        .border_color(palette.rule)
                        .child(tabs)
                        .child(
                            div()
                                .text_sm()
                                .text_color(palette.auxiliary_text)
                                .child(tr("NameServer Direct")),
                        ),
                )
                .child(
                    div()
                        .w_full()
                        .p_4()
                        .flex()
                        .flex_col()
                        .gap_2()
                        .child(fields)
                        .child(footer),
                ),
            None,
            cx,
        )
    }

    /// Explains a result without rows.
    fn render_message(&self, cx: &mut Context<Self>) -> Option<Div> {
        let retry = cx.listener(|view: &mut Self, _: &gpui::ClickEvent, window, cx| view.refresh(window, cx));
        match &self.store.rows {
            Loadable::Idle if self.store.draft_changed && self.store.applied.is_some() => Some(
                states::empty_state(
                    tr("The query was changed"),
                    tr("“Search” applies the changes. “Refresh” repeats the earlier query."),
                    cx,
                )
                .debug_selector(|| "message-draft-changed".to_owned()),
            ),
            Loadable::Idle => Some(states::empty_state(
                tr("No query yet"),
                tr("Choose or enter a Topic, then select “Search”."),
                cx,
            )),
            Loadable::Failed { previous: None, error } => Some(
                states::error_state(
                    tr("The messages could not be loaded"),
                    error.localized_summary(),
                    Some(retry),
                    None::<NoAction>,
                    cx,
                )
                .debug_selector(|| "message-query-failed".to_owned()),
            ),
            state if state.value().is_some_and(|page| page.rows.is_empty()) => {
                let (title, description) = match &self.store.applied {
                    Some(MessageSearchQuery::TopicRange { page: 2.., .. }) => (
                        "This page is empty",
                        "The earlier page was full, so another one was possible. There are no more messages.",
                    ),
                    Some(MessageSearchQuery::Key { .. }) => (
                        "No message with this Key",
                        "The Brokers of the Topic returned no match. Keys are case sensitive.",
                    ),
                    Some(MessageSearchQuery::MessageId { .. }) => (
                        "No message with this ID",
                        "The Topic has no message with this physical or producer ID. It can have expired.",
                    ),
                    _ => (
                        "No message in this time range",
                        "Check the Topic and the range. Times are in UTC.",
                    ),
                };
                Some(
                    states::empty_state(tr(title), tr(description), cx)
                        .debug_selector(|| "message-result-empty".to_owned()),
                )
            }
            _ => None,
        }
    }

    fn render_results(&self, direct: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let applied = self.store.applied.as_ref();
        let loading = matches!(self.store.rows, Loadable::InitialLoading | Loadable::Refreshing(_));
        let result = self.store.rows.value();
        let header = div()
            .w_full()
            .flex()
            .items_center()
            .gap_3()
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(
                        div()
                            .flex()
                            .items_baseline()
                            .gap_2()
                            .child(
                                div()
                                    .font_semibold()
                                    .text_color(palette.heading)
                                    .child(tr("Query results")),
                            )
                            .children(result.map(|page| {
                                div()
                                    .debug_selector(|| "message-page-count".to_owned())
                                    .text_sm()
                                    .numeric()
                                    .text_color(palette.auxiliary_text)
                                    .child(tr_format!("%{count} on this page", count = page.rows.len()))
                            })),
                    )
                    .children(applied.map(|query| {
                        div()
                            .debug_selector(|| "message-applied-query".to_owned())
                            .w_full()
                            .min_w_0()
                            .whitespace_normal()
                            .text_xs()
                            .text_color(palette.secondary_text)
                            .child(describe(query))
                    })),
            )
            .child(
                Button::new("message-refresh")
                    .debug_selector(|| "message-refresh".into())
                    .label(tr("Refresh"))
                    .small()
                    .outline()
                    .disabled(applied.is_none() || !direct)
                    .loading(matches!(self.store.rows, Loadable::Refreshing(_)))
                    .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
            );
        let limited = result.is_some_and(|page| page.extent == MessagePageExtent::KeyLimitReached);
        let retained = match &self.store.rows {
            Loadable::Failed {
                previous: Some(_),
                error,
            } => Some(format!(
                "{} {}",
                error.localized_summary(),
                tr("The earlier result is still shown.")
            )),
            _ => None,
        };
        let owner = cx.weak_entity();
        let table = table_columns::frame(&self.table, {
            let owner = owner.clone();
            move |row, window, cx| {
                let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
            }
        });
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .children(retained.map(|text| div().p_3().child(states::notice(NoticeTone::Warning, text, cx))))
            .when(limited, |body| {
                body.child(
                    div().p_3().child(
                        states::notice(
                            NoticeTone::Warning,
                            tr("Key results reached the 64-match limit; additional matches may exist."),
                            cx,
                        )
                        .debug_selector(|| "message-key-limit".to_owned()),
                    ),
                )
            })
            .child(match self.render_message(cx) {
                Some(message) => div()
                    .id("message-result-state")
                    .flex_1()
                    .min_h_0()
                    .overflow_hidden()
                    .child(message)
                    .into_any_element(),
                None => div().flex_1().min_h_0().child(table).into_any_element(),
            });
        // Only a scan of a time range has pages.
        let pager = matches!(applied, Some(MessageSearchQuery::TopicRange { .. })).then(|| {
            Paging::Scan {
                page: applied.map_or(1, MessageSearchQuery::page),
                rows: result.map_or(0, |page| page.rows.len()),
                next: result.is_some_and(|page| page.extent == MessagePageExtent::MoreMayExist),
            }
            .render(
                ["message-previous-page", "message-next-page"],
                loading,
                move |next, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.page(next, window, cx));
                },
                cx,
            )
        });
        list_panel::panel(Some(header), body, pager, cx).debug_selector(|| "messages-panel".to_owned())
    }
}

impl MessagesView {
    /// The last direct consumption. It outlives its dialog, its detail and the results.
    fn render_consumed(&self, cx: &mut Context<Self>) -> Option<Div> {
        let (identity, outcome) = self.consumed.as_ref()?;
        let running = outcome.state == ConsumeState::Running;
        let id = table_columns::short_id(&identity.message_id, 8, 10);
        Some(
            outcome
                .notice(cx)
                .debug_selector(|| "message-consume-outcome".to_owned())
                .child(div().flex_none().text_xs().child(tr_format!("Message %{id}", id = id)))
                .when(!running, |notice| {
                    notice.child(
                        Button::new("message-consume-dismiss")
                            .debug_selector(|| "message-consume-dismiss".to_owned())
                            .icon(IconName::Close)
                            .tooltip(tr("Close"))
                            .xsmall()
                            .ghost()
                            .on_click(cx.listener(|view, _, _, cx| {
                                view.consumed = None;
                                cx.notify();
                            })),
                    )
                }),
        )
    }
}

impl Render for MessagesView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let direct = self.is_direct();
        let results = self.render_results(direct, cx);
        div()
            .id("messages-workspace")
            .debug_selector(|| "messages-workspace".into())
            .size_full()
            .min_w_0()
            .px(page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .when(!direct, |page| {
                page.child(states::notice(
                    NoticeTone::Info,
                    tr("Messages require NameServer Direct scope; Proxy forwarding is unavailable."),
                    cx,
                ))
            })
            .children(self.render_consumed(cx))
            .child(self.render_query(direct, cx))
            .child(detail_host::split(&self.detail_host, results, window, cx))
    }
}
