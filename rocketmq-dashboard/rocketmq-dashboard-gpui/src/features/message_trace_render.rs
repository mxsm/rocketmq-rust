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

//! Layout of the Message Trace page: the search, the messages found and the records of one of them.

use gpui::{
    Context, Div, InteractiveElement as _, IntoElement, ParentElement as _, Pixels, Render, Styled as _, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _, button::Button, input::Input,
    scroll::ScrollableElement as _, tab::TabBar,
};
use rocketmq_dashboard_common::MessagePageExtent;

use super::{CandidateMode, MessageTraceView};
use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        focus_button::{MainAction as _, focus_button, focus_tab},
        list_panel::{self, field},
        states::{self, NoAction, NoticeTone},
        table_columns::{self, CompactList},
        topic_picker, trace_timeline,
    },
    i18n::{tr, tr_format},
    state::Loadable,
    theme::{ActivePalette as _, NumericText as _},
};

const MODES: [(CandidateMode, &str, &str); 2] = [
    (CandidateMode::MessageId, "By Message ID", "trace-mode-id"),
    (CandidateMode::Key, "By Key", "trace-mode-key"),
];
/// Content width from which the messages and the records are side by side.
const SIDE_BY_SIDE: Pixels = px(900.);
/// Space of the messages next to the records.
const LIST: Pixels = px(470.);
/// Rows that the messages show without a scroll area of their own.
const FREE_ROWS: usize = 4;

impl MessageTraceView {
    fn render_query(&self, direct: bool, cx: &mut Context<Self>) -> Div {
        let selected = MODES.iter().position(|(mode, ..)| *mode == self.mode);
        let tabs = TabBar::new("trace-modes")
            .underline()
            .selected_index(selected.unwrap_or_default())
            .children(MODES.map(|(_, label, id)| focus_tab().label(tr(label)).debug_selector(move || id.into())))
            .on_click(cx.listener(|view, index: &usize, _, cx| {
                if let Some((mode, ..)) = MODES.get(*index) {
                    view.set_mode(*mode, cx);
                }
            }));
        let picker = topic_picker::with_refresh(
            "trace",
            &self.topic_picker,
            &self.topics.state,
            direct,
            cx.listener(|view, _, window, cx| view.load_topics(window, cx)),
        );
        let (identifier, hint) = match self.mode {
            CandidateMode::MessageId => (
                "Message ID",
                "Use the physical ID or the ID that the producer assigned.",
            ),
            CandidateMode::Key => ("Message Key", "A Key search returns at most 64 messages."),
        };
        let fields = div()
            .child(field("Listed Topics", picker, cx).min_w(px(240.)))
            .child(
                field("Topic", Input::new(&self.topic).disabled(!direct), cx)
                    .debug_selector(|| "trace-message-topic-field".into())
                    .min_w(px(240.)),
            )
            .child(
                field(identifier, Input::new(&self.identifier).disabled(!direct), cx)
                    .debug_selector(|| "trace-identifier-field".into())
                    .min_w(px(260.))
                    .max_w(px(460.)),
            )
            .child(
                field("Trace Topic", Input::new(&self.trace_topic).disabled(!direct), cx)
                    .debug_selector(|| "trace-topic-field".into())
                    .min_w(px(240.)),
            )
            .child(
                focus_button("trace-find")
                    .debug_selector(|| "trace-find".into())
                    .label(tr("Find messages"))
                    .icon(IconName::Search)
                    .main_action()
                    .disabled(!direct)
                    .loading(matches!(
                        self.store.candidates.rows,
                        Loadable::InitialLoading | Loadable::Refreshing(_)
                    ))
                    .on_click(cx.listener(|view, _, window, cx| view.find(window, cx))),
            );
        let hint = topic_picker::hint(&self.topics.state).unwrap_or(hint);
        let footer = div().child(list_panel::query_hint("trace", self.validation.as_ref(), hint, cx));
        list_panel::query_card(tabs, "NameServer Direct", fields, footer, cx)
    }

    /// Explains a search without rows.
    fn render_message(&self, cx: &mut Context<Self>) -> Option<Div> {
        let candidates = &self.store.candidates;
        match &candidates.rows {
            Loadable::Idle if candidates.draft_changed && candidates.applied.is_some() => Some(states::empty_state(
                tr("The search was changed"),
                tr("Select “Find messages” to apply the changes."),
                cx,
            )),
            Loadable::Idle if candidates.applied.is_some() => Some(states::empty_state(
                tr("The results are no longer shown"),
                tr("Leaving the page removes them. “Find messages” repeats the search."),
                cx,
            )),
            Loadable::Idle => Some(states::empty_state(
                tr("No search yet"),
                tr("Enter a Topic and a Message ID or Key first."),
                cx,
            )),
            Loadable::Failed { error, .. } => Some(
                states::error_state(
                    tr("The messages could not be loaded"),
                    error.localized_summary(),
                    Some(cx.listener(|view: &mut Self, _: &gpui::ClickEvent, window, cx| view.find(window, cx))),
                    None::<NoAction>,
                    cx,
                )
                .debug_selector(|| "trace-candidates-error".into()),
            ),
            state if state.value().is_some_and(|page| page.rows.is_empty()) => {
                let (title, description) = match self.mode {
                    CandidateMode::Key => (
                        "No message with this Key",
                        "The Brokers of the Topic returned no match. Keys are case sensitive.",
                    ),
                    CandidateMode::MessageId => (
                        "No message with this ID",
                        "The Topic has no message with this physical or producer ID. It can have expired.",
                    ),
                };
                Some(
                    states::empty_state(tr(title), tr(description), cx)
                        .debug_selector(|| "trace-candidates-empty".into()),
                )
            }
            _ => None,
        }
    }

    fn render_header(title: &'static str, detail: Option<Div>, action: Option<Button>, cx: &Context<Self>) -> Div {
        div()
            .w_full()
            .flex()
            .items_center()
            .gap_3()
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .child(div().font_semibold().text_color(cx.palette().heading).child(tr(title)))
                    .children(detail),
            )
            .children(action)
    }

    fn render_candidates(&self, stacked: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let page = self.store.candidates.rows.value();
        let rows = page.map_or(0, |page| page.rows.len());
        let limited = page.is_some_and(|page| page.extent != MessagePageExtent::End);
        let count = page.map(|_| {
            div()
                .text_xs()
                .numeric()
                .text_color(palette.auxiliary_text)
                .child(tr_format!("%{count} found", count = rows))
        });
        let owner = cx.weak_entity();
        let table = table_columns::frame(&self.table, move |row, window, cx| {
            let _ = owner.update(cx, |view, cx| view.select(row, window, cx));
        });
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .when(limited, |body| {
                body.child(
                    div().p_3().child(
                        states::notice(
                            NoticeTone::Warning,
                            tr("The search reached its limit (64 for a Key, 1 for an ID). There can be more messages."),
                            cx,
                        )
                        .debug_selector(|| "trace-candidates-truncated".into()),
                    ),
                )
            })
            .child(match self.render_message(cx) {
                Some(message) => div().flex_1().min_h_0().overflow_hidden().child(message),
                None => div()
                    .flex_1()
                    .min_h_0()
                    // The page scrolls too when the parts are stacked.
                    .when(stacked && rows > FREE_ROWS, |area| {
                        area.on_scroll_wheel(|_, _, cx| cx.stop_propagation())
                    })
                    .child(table),
            });
        let header = Self::render_header("Messages found", count, None, cx);
        let panel = list_panel::panel(Some(header), body, None, cx).debug_selector(|| "trace-candidates".into());
        if stacked {
            panel.flex_none().h(px(if limited { 340. } else { 270. }))
        } else {
            panel
        }
    }

    fn render_records(&self, direct: bool, stacked: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let selected = self.store.candidates.selected.as_ref();
        let identity = selected.map(|row| {
            div()
                .debug_selector(|| "trace-selected-message".into())
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.secondary_text)
                .child(tr_format!(
                    "%{topic} · Message ID %{id}",
                    topic = row.identity.topic,
                    id = row.identity.message_id
                ))
        });
        let reload = focus_button("trace-reload")
            .debug_selector(|| "trace-reload".into())
            .label(tr("Reload Trace"))
            .small()
            .outline()
            .disabled(!direct || selected.is_none())
            .on_click(cx.listener(|view, _, window, cx| view.reload_trace(window, cx)));
        let idle = if selected.is_some() {
            (
                "The Trace Topic was changed",
                "Select “Reload Trace” to read the records from it.",
            )
        } else {
            ("No message selected", "Find a message and load its Trace.")
        };
        let timeline = trace_timeline::render(
            &self.store.trace.state,
            idle,
            cx.listener(|view, _, window, cx| view.reload_trace(window, cx)),
            cx,
        );
        let content = div().w_full().min_w_0().p_4().child(timeline);
        let header = Self::render_header("Trace records", identity, Some(reload), cx);
        if stacked {
            list_panel::surface(Some(header), content, None, cx)
        } else {
            list_panel::panel(
                Some(header),
                div().size_full().overflow_y_scrollbar().child(content),
                None,
                cx,
            )
        }
    }
}

impl Render for MessageTraceView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let gutter = page_gutter(window);
        let width = ShellLayout::for_window(window).content_width(window, cx);
        // Low windows have no room for two scroll areas below the search.
        let stacked = width < SIDE_BY_SIDE || window.viewport_size().height < px(700.);
        let list = (!stacked).then_some(CompactList {
            width: LIST,
            wide: false,
        });
        table_columns::fit(&self.table, list, cx);
        let direct = self.is_direct();
        let page = div()
            .px(gutter)
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .child(self.render_query(direct, cx));
        let candidates = self.render_candidates(stacked, cx);
        let records = self.render_records(direct, stacked, cx);
        let workspace = div()
            .id("message-trace-workspace")
            .debug_selector(|| "message-trace-workspace".into())
            .size_full()
            .min_w_0();
        if stacked {
            workspace.child(
                div()
                    .size_full()
                    .overflow_y_scrollbar()
                    // A scrolled column shrinks to its content without a definite width.
                    .child(page.w(width + gutter * 2.).child(candidates).child(records)),
            )
        } else {
            workspace.child(
                page.size_full().child(
                    div()
                        .flex_1()
                        .min_h_0()
                        .w_full()
                        .flex()
                        .gap_3()
                        .child(div().flex_none().w(LIST).h_full().flex().flex_col().child(candidates))
                        .child(div().flex_1().min_w_0().h_full().flex().flex_col().child(records)),
                ),
            )
        }
    }
}
