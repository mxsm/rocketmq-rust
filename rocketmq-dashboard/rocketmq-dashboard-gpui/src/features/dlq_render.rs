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

//! Layout of the DLQ page: the query, the messages of one page and the results of a recovery.

use gpui::ClickEvent;
use gpui_component::{IconName, Sizable as _, StyledExt as _, button::ButtonVariants as _, tab::TabBar};

use super::*;
use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        focus_button::{MainAction as _, focus_button, focus_tab},
        list_panel::{self, Paging, field},
        states::{self, NoAction},
        topic_picker,
    },
    features::dlq_dialogs::{state_tone, summary},
    i18n::tr_format,
    theme::{ActivePalette as _, NumericText as _},
};

/// Rows that fit into the results of a page that scrolls.
const FREE_ROWS: usize = 5;

impl DlqView {
    fn hint(&self) -> &'static str {
        match &self.groups.state {
            Loadable::InitialLoading | Loadable::Refreshing(_) => {
                "Loading the consumer groups. You can already enter one."
            }
            Loadable::Failed { .. } => "Consumer groups could not be listed. Enter the group.",
            Loadable::Ready(inventory) if inventory.group_observation != ConsumerObservationState::Complete => {
                "Some consumer groups could not be listed. Enter a group that is missing."
            }
            _ => "Each page is a scan of the Broker queues. The total is not known.",
        }
    }

    fn render_query(&self, direct: bool, cx: &mut Context<Self>) -> Div {
        let refresh = focus_button("dlq-groups-refresh")
            .debug_selector(|| "dlq-groups-refresh".into())
            .tooltip(tr("Refresh consumer groups"))
            .disabled(!direct)
            .loading(matches!(
                self.groups.state,
                Loadable::InitialLoading | Loadable::Refreshing(_)
            ))
            .on_click(cx.listener(|view, _, window, cx| view.load_groups(window, cx)));
        let picker = div()
            .id("dlq-group-picker")
            .debug_selector(|| "dlq-group-picker".into())
            .child(
                Select::new(&self.group_picker)
                    .search_placeholder(tr("Search..."))
                    .placeholder(tr("Choose a discovered Group")),
            );
        let fields = div()
            .child(field(
                "Listed consumer groups",
                topic_picker::refreshable(picker, refresh),
                cx,
            ))
            .child(
                field("Consumer group", Input::new(&self.group).disabled(!direct), cx)
                    .debug_selector(|| "dlq-group-field".into()),
            )
            .child(
                field("Begin (UTC)", Input::new(&self.begin).disabled(!direct), cx)
                    .debug_selector(|| "dlq-begin-field".into())
                    .min_w(px(176.)),
            )
            .child(
                field("End (UTC, inclusive)", Input::new(&self.end).disabled(!direct), cx)
                    .debug_selector(|| "dlq-end-field".into())
                    .min_w(px(176.)),
            )
            .child(
                field(
                    "Dead-letter Message ID",
                    Input::new(&self.message_id).disabled(!direct),
                    cx,
                )
                .debug_selector(|| "dlq-id-field".into())
                .min_w(px(260.))
                .max_w(px(460.)),
            )
            .child(
                field("Rows per page", Input::new(&self.page_size).disabled(!direct), cx)
                    .min_w(px(96.))
                    .max_w(px(96.)),
            )
            .child(
                focus_button("dlq-search")
                    .debug_selector(|| "dlq-search".into())
                    .label(tr("Search"))
                    .icon(IconName::Search)
                    .main_action()
                    .disabled(!direct)
                    .loading(matches!(self.store.rows, Loadable::InitialLoading))
                    .on_click(cx.listener(|view, _, window, cx| view.search(window, cx))),
            );
        let footer = div().child(
            div()
                .debug_selector(|| "dlq-groups-status".into())
                .flex_1()
                .flex()
                .child(list_panel::query_hint(
                    "dlq",
                    self.draft_error.as_ref(),
                    self.hint(),
                    cx,
                )),
        );
        let title = div()
            .py_2()
            .text_sm()
            .font_medium()
            .text_color(cx.palette().heading)
            .child(tr("Dead-letter queue of a consumer group"));
        list_panel::query_card(title, "NameServer Direct", fields, footer, cx)
    }

    /// Explains a result without rows.
    fn render_message(&self, cx: &mut Context<Self>) -> Option<Div> {
        let retry = cx.listener(|view: &mut Self, _: &ClickEvent, window, cx| view.refresh(window, cx));
        match &self.store.rows {
            Loadable::Idle if self.store.draft_changed && self.store.applied.is_some() => Some(states::empty_state(
                tr("The query was changed"),
                tr("“Search” applies the changes. “Refresh” repeats the earlier query."),
                cx,
            )),
            Loadable::Idle if self.store.applied.is_some() => Some(states::empty_state(
                tr("The results are no longer shown"),
                tr("Leaving the page removes them. “Refresh” repeats the last query."),
                cx,
            )),
            Loadable::Idle => Some(states::empty_state(
                tr("No query yet"),
                tr("Choose or enter a consumer group, then select “Search”."),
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
                .debug_selector(|| "dlq-query-failed".to_owned()),
            ),
            state if state.value().is_some_and(|page| page.rows.is_empty()) => {
                let (title, description) = match &self.store.applied {
                    Some(query) if query.page > 1 => (
                        "This page is empty",
                        "The earlier page was full, so another one was possible. There are no more messages.",
                    ),
                    Some(query) if query.message_id.is_some() => (
                        "No dead-letter message with this ID",
                        "The queue has no such message in this time range. It can have expired.",
                    ),
                    _ => (
                        "No dead-letter messages in this time range",
                        "Check the consumer group and the range. Times are in UTC.",
                    ),
                };
                Some(states::empty_state(tr(title), tr(description), cx).debug_selector(|| "dlq-empty".to_owned()))
            }
            _ => None,
        }
    }

    fn render_header(&self, direct: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let applied = self.store.applied.as_ref();
        let ready = direct && matches!(self.store.rows, Loadable::Ready(_));
        let idle = ready && self.batch_task.is_none();
        let selected = self.store.selected.len();
        let rows = self.store.rows.value().map_or(0, |page| page.rows.len());
        let attempted = self.store.results.as_ref();
        let tabs = TabBar::new("dlq-views")
            .segmented()
            .small()
            .selected_index(usize::from(self.outcomes_shown))
            .child(
                focus_tab()
                    .label(tr_format!("Messages (%{count})", count = rows))
                    .debug_selector(|| "dlq-view-messages".into()),
            )
            .children(attempted.map(|result| {
                focus_tab()
                    .label(tr_format!("Recovery results (%{count})", count = result.entries.len()))
                    .debug_selector(|| "dlq-view-results".into())
            }))
            .on_click(cx.listener(|view, index: &usize, _, cx| {
                view.outcomes_shown = *index == 1;
                cx.notify();
            }));
        let description = applied.map(|query| {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.secondary_text)
                .child(tr_format!(
                    "%{group} · %{begin} to %{end} UTC",
                    group = query.consumer_group,
                    begin = format_time(query.begin),
                    end = format_time(query.end),
                ))
        });
        let recover = match (self.outcomes_shown, attempted) {
            (true, Some(result)) => div().flex().child(
                focus_button("dlq-retry-failed")
                    .debug_selector(|| "dlq-retry-failed".into())
                    .label(tr("Retry failed…"))
                    .small()
                    .main_action()
                    .disabled(!idle || result.retryable_targets().is_empty())
                    .on_click(cx.listener(|view, _, window, cx| view.review_recovery(true, window, cx))),
            ),
            _ => div()
                .flex()
                .items_center()
                .gap_2()
                .child(if selected == 0 {
                    focus_button("dlq-select-all")
                        .debug_selector(|| "dlq-select-all".into())
                        .label(tr("Select all"))
                        .small()
                        .ghost()
                        .disabled(!idle || self.store.selectable_rows().is_empty())
                        .on_click(cx.listener(|view, _, _, cx| view.select_all(cx)))
                } else {
                    focus_button("dlq-select-none")
                        .debug_selector(|| "dlq-select-none".into())
                        .label(tr("Clear selection"))
                        .small()
                        .ghost()
                        .on_click(cx.listener(|view, _, _, cx| view.clear_selection(cx)))
                })
                .child(
                    focus_button("dlq-recover")
                        .debug_selector(|| "dlq-recover".into())
                        .label(if selected == 0 {
                            tr("Recover…").to_owned()
                        } else {
                            tr_format!("Recover %{count}…", count = selected)
                        })
                        .small()
                        .main_action()
                        .loading(self.batch_task.is_some())
                        .disabled(!idle || selected == 0)
                        .on_click(cx.listener(|view, _, window, cx| view.review_recovery(false, window, cx))),
                ),
        };
        let actions = div()
            .child(recover)
            .child(
                focus_button("dlq-export")
                    .debug_selector(|| "dlq-export".into())
                    .label(tr("Export page…"))
                    .tooltip(tr("Saves this page as CSV with all values"))
                    .small()
                    .outline()
                    .disabled(!ready)
                    .loading(self.export_task.is_some())
                    .on_click(cx.listener(|view, _, window, cx| view.export_page(window, cx))),
            )
            .child(
                focus_button("dlq-refresh")
                    .debug_selector(|| "dlq-refresh".into())
                    .label(tr("Refresh"))
                    .small()
                    .outline()
                    .disabled(!direct || applied.is_none() || matches!(self.store.rows, Loadable::InitialLoading))
                    .loading(matches!(self.store.rows, Loadable::Refreshing(_)))
                    .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
            );
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap_1()
            .child(list_panel::toolbar(div().child(tabs), actions))
            .children(description)
    }

    fn render_outcomes(&self, result: &DlqBatchResult, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let entry = |index: usize, entry: &DlqEntryResult| {
            let answer = entry.attempt.receipt.map(|receipt| receipt.code.label());
            div()
                .debug_selector(move || format!("dlq-result-{index}"))
                .w_full()
                .min_w_0()
                .px_3()
                .py_2()
                .flex()
                .items_start()
                .gap_3()
                .border_b_1()
                .border_color(palette.rule)
                .text_sm()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .child(
                            div()
                                .w_full()
                                .whitespace_normal()
                                .child(entry.target.original().message_id.clone()),
                        )
                        .child(
                            div()
                                .w_full()
                                .whitespace_normal()
                                .text_xs()
                                .text_color(palette.auxiliary_text)
                                .child(entry.target.original().topic.clone()),
                        ),
                )
                .child(
                    div()
                        .flex_none()
                        .w(px(210.))
                        .child(status_badge::dot(
                            tr(entry.attempt.state.label()),
                            state_tone(entry.attempt.state),
                            cx,
                        ))
                        .children(answer.map(|answer| {
                            div()
                                .text_xs()
                                .text_color(palette.auxiliary_text)
                                .child(tr_format!("Client answer: %{code}", code = answer))
                        })),
                )
        };
        let list = div()
            .size_full()
            .overflow_y_scrollbar()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .child(
                        div()
                            .w_full()
                            .p_3()
                            .whitespace_normal()
                            .text_sm()
                            .numeric()
                            .text_color(palette.secondary_text)
                            .border_b_1()
                            .border_color(palette.rule)
                            .child(summary(result)),
                    )
                    .children(
                        result
                            .entries
                            .iter()
                            .enumerate()
                            .map(|(index, result)| entry(index, result)),
                    )
                    .child(
                        div()
                            .w_full()
                            .p_3()
                            .whitespace_normal()
                            .text_xs()
                            .text_color(palette.auxiliary_text)
                            .child(tr("Only failed messages can be retried here. Check an unconfirmed message at its consumer first.")),
                    ),
            );
        div().size_full().child(list)
    }

    fn render_results(&self, direct: bool, scrolled: bool, cx: &mut Context<Self>) -> Div {
        let applied = self.store.applied.as_ref();
        let rows = self.store.rows.value().map_or(0, |page| page.rows.len());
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
        let outcomes = self.store.results.as_ref().filter(|_| self.outcomes_shown);
        let content = if let Some(result) = outcomes {
            self.render_outcomes(result, cx)
        } else if let Some(message) = self.render_message(cx) {
            div().size_full().overflow_hidden().child(message)
        } else {
            let owner = cx.weak_entity();
            table_columns::frame(&self.table, move |row, window, cx| {
                let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
            })
        };
        let own_scroll = scrolled && (outcomes.is_some() || rows > FREE_ROWS);
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .children(retained.map(|text| div().p_3().child(states::notice(NoticeTone::Warning, text, cx))))
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    // The page scrolls too in a low window.
                    .when(own_scroll, |area| {
                        area.on_scroll_wheel(|_, _, cx| cx.stop_propagation())
                    })
                    .child(content),
            );
        let paged = outcomes.is_none() && applied.is_some_and(|query| query.message_id.is_none());
        let pager = paged.then(|| {
            let owner = cx.weak_entity();
            Paging::Scan {
                page: applied.map_or(1, |query| query.page),
                rows,
                next: self
                    .store
                    .rows
                    .value()
                    .is_some_and(|page| page.extent == MessagePageExtent::MoreMayExist),
            }
            .render(
                ["dlq-previous", "dlq-next"],
                matches!(self.store.rows, Loadable::InitialLoading | Loadable::Refreshing(_)),
                move |next, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.page(next, window, cx));
                },
                cx,
            )
        });
        list_panel::panel(Some(self.render_header(direct, cx)), body, pager, cx)
            .debug_selector(|| "dlq-results-table".into())
    }

    fn render_status(&self, cx: &mut Context<Self>) -> Option<Div> {
        let (tone, message) = self.status.as_ref()?;
        let running = self.batch_task.is_some() || self.export_task.is_some();
        Some(
            states::notice(*tone, message.to_string(), cx)
                .debug_selector(|| "dlq-status".into())
                .when(!running, |notice| {
                    notice.child(
                        focus_button("dlq-status-dismiss")
                            .debug_selector(|| "dlq-status-dismiss".into())
                            .icon(IconName::Close)
                            .tooltip(tr("Close"))
                            .xsmall()
                            .ghost()
                            .on_click(cx.listener(|view, _, _, cx| {
                                view.status = None;
                                cx.notify();
                            })),
                    )
                }),
        )
    }
}

impl Render for DlqView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let direct = self.is_direct();
        let gutter = page_gutter(window);
        // Below the query, a low window has no room for the messages. The page scrolls there.
        let scrolled = window.viewport_size().height < px(760.);
        let results = self.render_results(direct, scrolled, cx);
        let results = detail_host::split(&self.detail_host, results, window, cx);
        let page = div()
            .px(gutter)
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .children(self.render_status(cx))
            .child(self.render_query(direct, cx));
        let workspace = div()
            .id("dlq-workspace")
            .debug_selector(|| "dlq-workspace".into())
            .size_full()
            .min_w_0();
        if scrolled {
            let width = ShellLayout::for_window(window).content_width(window, cx);
            workspace.child(
                div()
                    .size_full()
                    .overflow_y_scrollbar()
                    // A scrolled column shrinks to its content without a definite width.
                    .child(
                        page.w(width + gutter * 2.)
                            .child(div().flex_none().w_full().h(px(400.)).flex().flex_col().child(results)),
                    ),
            )
        } else {
            workspace.child(page.size_full().child(results))
        }
    }
}
