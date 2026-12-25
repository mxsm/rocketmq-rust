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

//! Layout of the Audit page: the filters, the records of one page and the operations without a result.

use gpui::{
    App, AppContext as _, ClickEvent, Context, Div, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, WeakEntity, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    input::Input,
    scroll::ScrollableElement as _,
    select::Select,
    tab::{Tab, TabBar},
    table::{Column, TableDelegate, TableState},
};

use super::{super::audit_presentation::*, *};
use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        list_panel::{self, Paging, field},
        states::{self, NoAction, NoticeTone},
        status_badge::{self, BadgeTone},
        table_columns::{OPEN, ResourceTable, text},
    },
    i18n::tr_format,
    theme::ActivePalette as _,
};

fn seconds(epoch_ms: u64) -> String {
    let time = timestamp(epoch_ms);
    time.split_once('.')
        .map_or_else(|| time.clone(), |(seconds, _)| seconds.to_owned())
}

const PAGE_ROWS: usize = 25;
/// Rows that fit into the results of a page that scrolls.
const FREE_ROWS: usize = 5;

pub(super) struct AuditTable {
    columns: TableColumns,
    records: Vec<AuditRecord>,
    /// Names of the known environments.
    environments: Vec<(EnvironmentId, String)>,
    owner: WeakEntity<AuditView>,
}

impl AuditTable {
    pub fn record(&self, row: usize) -> Option<&AuditRecord> {
        self.records.get(row)
    }
}

impl ResourceTable for AuditTable {
    type Key = (Option<u64>, String);

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.records.get(row).map(AuditRecord::key)
    }
}

impl TableDelegate for AuditTable {
    fn columns_count(&self, _: &App) -> usize {
        self.columns.len()
    }

    fn rows_count(&self, _: &App) -> usize {
        self.records.len()
    }

    fn column(&self, index: usize, _: &App) -> &Column {
        self.columns.column(index)
    }

    fn move_column(&mut self, from: usize, to: usize, _: &mut Window, _: &mut Context<TableState<Self>>) {
        self.columns.move_column(from, to);
    }

    fn render_th(&mut self, index: usize, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        self.columns.header(index)
    }

    fn render_td(
        &mut self,
        row: usize,
        column: usize,
        _: &mut Window,
        cx: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let record = &self.records[row];
        let operation = record.operation();
        let context = &operation.context;
        let value = match self.columns.key(column) {
            // The detail has the milliseconds.
            "time" => seconds(match record {
                AuditRecord::Terminal(event) => event.timestamp_epoch_ms,
                AuditRecord::Pending(operation) => operation.accepted_at_epoch_ms,
            }),
            "action" => tr(action_key(operation.action)).to_owned(),
            "outcome" => {
                let badge = match record {
                    AuditRecord::Terminal(event) => outcome_badge(event.outcome, cx),
                    AuditRecord::Pending(_) => status_badge::dot(tr("Unconfirmed"), BadgeTone::Warning, cx),
                };
                return self.columns.cell_with(column, badge);
            }
            "actor" => actor_label(&context.actor),
            "target" => resource_label(&context.resource),
            "environment" => self
                .environments
                .iter()
                .find(|(id, _)| id == &context.environment_id)
                .map_or_else(|| context.environment_id.as_str().to_owned(), |(_, name)| name.clone()),
            _ => {
                let owner = self.owner.clone();
                let pending = matches!(record, AuditRecord::Pending(_));
                return self.columns.cell_with(
                    column,
                    table_columns::open_button(&self.columns, ("audit-open", row))
                        .debug_selector(move || format!("audit-{}-{row}", if pending { "pending" } else { "open" }))
                        .on_click(move |_, window, cx| {
                            let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
                        }),
                );
            }
        };
        self.columns.cell(column, value)
    }

    fn render_empty(&mut self, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        // The page explains an empty result.
        div()
    }
}

pub(super) fn table(window: &mut Window, cx: &mut Context<AuditView>) -> Entity<TableState<AuditTable>> {
    let owner = cx.entity().downgrade();
    cx.new(|cx| {
        TableState::new(
            AuditTable {
                columns: TableColumns::new(
                    [
                        text("time", "Time (UTC)", 170.),
                        text("action", "Action type", 172.),
                        text("outcome", "Outcome", 122.),
                        text("target", "Target", 144.),
                        text("actor", "Actor", 120.),
                        text("environment", "Environment", 112.),
                        text("actions", "Actions", 78.),
                    ],
                    cx,
                )
                .with_compact([
                    text("action", "Action type", 150.),
                    text("outcome", "Outcome", 122.),
                    text("time", "Time (UTC)", 170.),
                    OPEN,
                ]),
                records: Vec::new(),
                environments: Vec::new(),
                owner,
            },
            window,
            cx,
        )
        .col_selectable(false)
    })
}

impl AuditView {
    pub(super) fn sync_table(&mut self, cx: &mut Context<Self>) {
        let records = if self.pending_shown {
            self.store.pending.iter().cloned().map(AuditRecord::Pending).collect()
        } else {
            self.store
                .page()
                .map(|page| page.events.iter().cloned().map(AuditRecord::Terminal).collect())
                .unwrap_or_default()
        };
        let environments = self
            .services
            .connection_state()
            .environments
            .map(|catalog| {
                catalog
                    .profiles
                    .into_iter()
                    .map(|profile| (profile.id, profile.name))
                    .collect()
            })
            .unwrap_or_default();
        table_columns::update_rows(&self.table, cx, |table| {
            table.records = records;
            table.environments = environments;
        });
    }

    fn render_query(&self, cx: &mut Context<Self>) -> Div {
        let operator = self.actor.read(cx).selected_value() == Some(&ActorKind::Operator);
        let busy = self.store.loading;
        let select = |name: &'static str, field: Div| {
            field
                .debug_selector(move || name.to_owned())
                .min_w(px(150.))
                .max_w(px(240.))
        };
        let fields = div()
            .child(field("Start (UTC, inclusive)", Input::new(&self.start), cx).min_w(px(190.)))
            .child(field("End (UTC, exclusive)", Input::new(&self.end), cx).min_w(px(190.)))
            .child(select(
                "audit-action-filter",
                field("Action type", Select::new(&self.action), cx),
            ))
            .child(select(
                "audit-outcome-filter",
                field("Outcome", Select::new(&self.outcome), cx),
            ))
            .child(select(
                "audit-actor-filter",
                field("Actor", Select::new(&self.actor), cx),
            ))
            .when(operator, |fields| {
                fields.child(
                    field("Username", Input::new(&self.username), cx)
                        .debug_selector(|| "audit-username-filter".to_owned())
                        .min_w(px(150.))
                        .max_w(px(240.)),
                )
            })
            .child(select(
                "audit-environment-filter",
                field("Environment", Select::new(&self.environment), cx),
            ));
        let quick = div()
            .flex()
            .gap_2()
            .child(
                Button::new("audit-reset")
                    .debug_selector(|| "audit-reset".into())
                    .label(tr("Reset filters"))
                    .small()
                    .ghost()
                    .disabled(busy)
                    .on_click(cx.listener(|view, _, window, cx| {
                        view.reset_inputs(window, cx);
                        view.apply(window, cx);
                    })),
            )
            .child(
                Button::new("audit-recent")
                    .debug_selector(|| "audit-recent".into())
                    .label(tr("Last 24 hours"))
                    .small()
                    .outline()
                    .disabled(busy)
                    .on_click(cx.listener(|view, _, window, cx| {
                        view.set_recent_times(window, cx);
                        view.apply(window, cx);
                    })),
            )
            .child(
                Button::new("audit-apply")
                    .debug_selector(|| "audit-apply".into())
                    .label(tr("Search"))
                    .icon(IconName::Search)
                    .small()
                    .primary()
                    .disabled(busy)
                    .on_click(cx.listener(|view, _, window, cx| view.apply(window, cx))),
            );
        let footer = div()
            .child(list_panel::query_hint(
                "audit",
                self.validation.as_ref(),
                "A search covers at most 31 days. The storage keeps the newest 10,000 records of the last 31 days.",
                cx,
            ))
            .child(quick);
        let title = div()
            .py_2()
            .text_sm()
            .font_medium()
            .text_color(cx.palette().heading)
            .child(tr("Operations recorded in this storage"));
        let scope = if self.services.connection_state().config.auth.enabled {
            "Local storage · for signed-in operators"
        } else {
            "Local storage · sign-in is off"
        };
        list_panel::query_card(title, scope, fields, footer, cx).debug_selector(|| "audit-filters".into())
    }

    fn render_header(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let pending = self.store.pending.len();
        let records = self.store.page().map_or(0, |page| page.events.len());
        let tabs = TabBar::new("audit-views")
            .segmented()
            .small()
            .selected_index(usize::from(self.pending_shown))
            .child(
                Tab::new()
                    .label(tr_format!("Records (%{count})", count = records))
                    .debug_selector(|| "audit-view-records".into()),
            )
            .child(
                Tab::new()
                    .label(tr_format!("Unconfirmed (%{count})", count = pending))
                    .debug_selector(|| "audit-view-pending".into()),
            )
            .on_click(cx.listener(|view, index: &usize, window, cx| {
                if view.pending_shown != (*index == 1) {
                    view.pending_shown = *index == 1;
                    view.close_detail(window, cx);
                    view.sync_table(cx);
                    cx.notify();
                }
            }));
        let actions = div().child(
            Button::new("audit-restart")
                .debug_selector(|| "audit-restart".into())
                .label(tr("Refresh"))
                .tooltip(tr("Repeats the last search. The last 24 hours then end now."))
                .small()
                .outline()
                .loading(self.store.loading && !self.store.pages.is_empty())
                .disabled(self.store.loading || self.store.applied.is_none())
                .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
        );
        let applied = self.store.applied.as_ref().map(|filter| {
            div()
                .debug_selector(|| "audit-applied".into())
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(palette.secondary_text)
                .child(tr_format!(
                    "%{start} to %{end} UTC, without the end",
                    start = input_time(filter.start_epoch_ms),
                    end = input_time(filter.end_epoch_ms),
                ))
        });
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap_1()
            .child(list_panel::toolbar(div().child(tabs), actions))
            .children(applied)
            .when(self.draft_changed && self.store.applied.is_some(), |header| {
                header.child(
                    div()
                        .debug_selector(|| "audit-draft-changed".into())
                        .w_full()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(palette.warning.base)
                        .child(tr(
                            "The filters were changed. “Search” applies them. This result belongs to the earlier filters.",
                        )),
                )
            })
    }

    /// Explains a result without rows.
    fn render_message(&self, cx: &mut Context<Self>) -> Option<Div> {
        let retry = cx.listener(|view: &mut Self, _: &ClickEvent, window, cx| {
            if view.store.applied.is_some() {
                view.restart(window, cx);
            } else {
                view.apply(window, cx);
            }
        });
        let page = self.store.page();
        match (&self.store.error, page) {
            (Some(error), None) => {
                return Some(
                    states::error_state(
                        tr("The records could not be loaded"),
                        error.localized_summary(),
                        Some(retry),
                        None::<NoAction>,
                        cx,
                    )
                    .debug_selector(|| "audit-query-error".into()),
                );
            }
            (None, None) if self.store.loading => {
                return Some(states::loading_state(cx));
            }
            _ => {}
        }
        if self.pending_shown {
            return self.store.pending.is_empty().then(|| {
                let filtered = self
                    .store
                    .applied
                    .as_ref()
                    .is_some_and(|filter| filter.outcome.is_some());
                let text = if filtered {
                    "An operation without a result has no outcome. Remove the outcome filter to see it here."
                } else {
                    "Each accepted operation that matches the filters has a recorded result."
                };
                states::empty_state(tr("No unconfirmed operation"), tr(text), cx)
                    .debug_selector(|| "audit-empty".into())
            });
        }
        page.filter(|page| page.events.is_empty()).map(|_| {
            states::empty_state(
                tr("No matching record"),
                tr("Change the filters or the time range. Older records can have been removed from the storage."),
                cx,
            )
            .debug_selector(|| "audit-empty".into())
        })
    }

    fn render_results(&self, scrolled: bool, cx: &mut Context<Self>) -> Div {
        let rows = self.table.read(cx).delegate().records.len();
        // A failed page leaves the earlier one. The most likely reason is that its snapshot expired.
        let failed = self.store.error.as_ref().filter(|_| self.store.page().is_some());
        let retained = failed.map(|error| {
            div().p_3().child(
                states::notice(
                    NoticeTone::Warning,
                    tr_format!(
                        "%{error} The earlier page is still shown and your filters are kept.",
                        error = error.localized_summary()
                    ),
                    cx,
                )
                .debug_selector(|| "audit-query-error".into())
                .child(
                    Button::new("audit-restart-expired")
                        .debug_selector(|| "audit-restart-expired".into())
                        .label(tr("Start again"))
                        .small()
                        .outline()
                        .disabled(self.store.loading)
                        .on_click(cx.listener(|view, _, window, cx| view.restart(window, cx))),
                ),
            )
        });
        let explained = (self.pending_shown && rows > 0).then(|| {
            div().p_3().child(states::notice(
                NoticeTone::Warning,
                tr("These operations were accepted, but no result was recorded. Check each target on the server. Nothing is repeated from here."),
                cx,
            ))
        });
        let content = match self.render_message(cx) {
            Some(message) => div().size_full().overflow_hidden().child(message),
            None => {
                let owner = cx.weak_entity();
                table_columns::frame(&self.table, move |row, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
                })
            }
        };
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .children(retained)
            .children(explained)
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    // The page scrolls too in a low window.
                    .when(scrolled && rows > FREE_ROWS, |area| {
                        area.on_scroll_wheel(|_, _, cx| cx.stop_propagation())
                    })
                    .child(content),
            );
        let pager = (!self.pending_shown).then(|| {
            let owner = cx.weak_entity();
            Paging::Cursor {
                page: self.store.page_index + 1,
                size: PAGE_ROWS,
                previous: self.store.page_index > 0,
                next: self.store.next().is_some(),
            }
            .render(
                ["audit-previous", "audit-next"],
                self.store.loading,
                move |next, window, cx| {
                    let _ = owner.update(cx, |view, cx| {
                        if next {
                            view.next(window, cx);
                        } else {
                            view.previous(window, cx);
                        }
                    });
                },
                cx,
            )
        });
        list_panel::panel(Some(self.render_header(cx)), body, pager, cx).debug_selector(|| "audit-results".into())
    }
}

impl Render for AuditView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let _ = self.read_access(window, cx);
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let gutter = page_gutter(window);
        // Below the filters, a low window has no room for the records. The page scrolls there.
        let scrolled = window.viewport_size().height < px(760.);
        let results = self.render_results(scrolled, cx);
        let results = detail_host::split(&self.detail_host, results, window, cx);
        let page = div()
            .px(gutter)
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .child(self.render_query(cx));
        let workspace = div()
            .id("audit-workspace")
            .debug_selector(|| "audit-workspace".into())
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
