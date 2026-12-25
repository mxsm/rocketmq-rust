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

//! The list of persistent sessions and the reasons for an empty list.

use gpui::{
    App, AppContext as _, ClickEvent, Context, Div, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, WeakEntity, Window, div,
};
use gpui_component::{
    Disableable as _, Sizable as _,
    button::ButtonVariants as _,
    table::{Column, TableDelegate, TableState},
};

use super::{
    super::{audit_presentation::seconds, storage_setup::engine_label},
    SessionsIntent, SessionsView,
};
use crate::{
    components::{
        app_shell::page_gutter,
        focus_button::focus_button,
        list_panel::{self, Paging},
        states::{self, NoAction, NoticeTone},
        status_badge::{self, BadgeTone},
        table_columns::{self, ResourceTable, TableColumns, text},
    },
    i18n::{tr, tr_context, tr_format},
    services::sessions::{SessionPageView, SessionRow},
    theme::ActivePalette as _,
};

pub(super) struct SessionTable {
    columns: TableColumns,
    rows: Vec<SessionRow>,
    observed_at: u64,
    enabled: bool,
    owner: WeakEntity<SessionsView>,
}

impl SessionTable {
    pub fn show(&mut self, page: Option<&SessionPageView>, enabled: bool) {
        self.rows = page.map_or_else(Vec::new, |page| page.rows.clone());
        self.observed_at = page.map_or(0, |page| page.observed_at_epoch_ms);
        self.enabled = enabled;
    }
}

impl ResourceTable for SessionTable {
    type Key = (String, u64);

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows
            .get(row)
            .map(|row| (row.username.clone(), row.created_at_epoch_ms))
    }
}

/// The state at the time of the read. A session that ended is never shown as the current one.
fn state(session: &SessionRow, observed_at: u64) -> (&'static str, BadgeTone) {
    if session.revoked_at_epoch_ms.is_some() {
        (tr("Revoked"), BadgeTone::Neutral)
    } else if session.expires_at_epoch_ms <= observed_at {
        (tr("Expired"), BadgeTone::Neutral)
    } else if session.current {
        (tr("This session"), BadgeTone::Info)
    } else {
        (tr_context("sessions.active", "Active"), BadgeTone::Success)
    }
}

impl TableDelegate for SessionTable {
    fn columns_count(&self, _: &App) -> usize {
        self.columns.len()
    }

    fn rows_count(&self, _: &App) -> usize {
        self.rows.len()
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
        let session = &self.rows[row];
        let value = match self.columns.key(column) {
            "username" => session.username.clone(),
            "created" => seconds(session.created_at_epoch_ms),
            "expires" => seconds(session.expires_at_epoch_ms),
            "accessed" => seconds(session.last_seen_at_epoch_ms),
            "state" => {
                let (label, tone) = state(session, self.observed_at);
                return self
                    .columns
                    .cell_with(column, status_badge::dot(label.to_owned(), tone, cx));
            }
            _ => {
                let owner = self.owner.clone();
                let username = session.username.clone();
                let revoke = focus_button(("session-revoke", row))
                    .debug_selector(move || format!("session-revoke-{row}"))
                    .small()
                    .outline()
                    .danger()
                    .label(tr("Revoke…"))
                    .disabled(!self.enabled)
                    .on_click(move |_, window, cx| {
                        let _ = owner.update(cx, |view, cx| view.open_revoke_all(username.clone(), window, cx));
                    });
                return self.columns.cell_with(column, div().flex().child(revoke));
            }
        };
        self.columns.cell(column, value)
    }

    fn render_empty(&mut self, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        // The page explains an empty result.
        div()
    }
}

pub(super) fn table(window: &mut Window, cx: &mut Context<SessionsView>) -> Entity<TableState<SessionTable>> {
    let owner = cx.entity().downgrade();
    cx.new(|cx| {
        TableState::new(
            SessionTable {
                columns: TableColumns::new(
                    [
                        text("username", "Username", 146.).fixed(),
                        text("state", "State", 132.),
                        text("created", "Signed in (UTC)", 176.),
                        text("accessed", "Last access (UTC)", 176.),
                        text("expires", "Expires (UTC)", 176.),
                        text("actions", "Actions", 116.),
                    ],
                    cx,
                ),
                rows: Vec::new(),
                observed_at: 0,
                enabled: false,
                owner,
            },
            window,
            cx,
        )
        .col_resizable(true)
        .col_selectable(false)
    })
}

impl SessionsView {
    fn render_header(&self, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let busy = self.store.loading;
        let username = self.store.applied.as_ref().and_then(|filter| filter.username.as_ref());
        let filters = div()
            .child(list_panel::search_field(&self.username, cx).debug_selector(|| "sessions-username-filter".into()))
            .child(
                focus_button("sessions-apply")
                    .debug_selector(|| "sessions-apply".into())
                    .label(tr("Search"))
                    .outline()
                    .disabled(busy)
                    .on_click(cx.listener(|view, _, window, cx| view.apply(window, cx))),
            )
            .children(username.map(|_| {
                focus_button("sessions-all")
                    .debug_selector(|| "sessions-all".into())
                    .label(tr("Show all users"))
                    .ghost()
                    .disabled(busy)
                    .on_click(cx.listener(|view, _, window, cx| view.show_all(window, cx)))
            }));
        let actions = div().child(
            focus_button("sessions-refresh")
                .debug_selector(|| "sessions-refresh".into())
                .label(tr("Refresh"))
                .outline()
                .loading(busy && self.store.page.is_some())
                .disabled(busy)
                .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
        );
        let applied = username.map(|username| tr_format!("Sessions for username: %{username}", username = username));
        let read = self.store.page.as_ref().map(|page| {
            tr_format!(
                "Storage: %{engine} · read %{time} UTC",
                engine = engine_label(page.engine),
                time = seconds(page.observed_at_epoch_ms)
            )
        });
        let facts = applied
            .into_iter()
            .chain(read)
            .chain([tr("A session ends 8 hours after sign-in. Using the Dashboard does not extend it.").to_owned()])
            .collect::<Vec<_>>()
            .join(" · ");
        let invalid = self.filter_error.as_ref().map(|error| {
            div()
                .debug_selector(|| "sessions-filter-error".into())
                .w_full()
                .whitespace_normal()
                .text_sm()
                .text_color(palette.danger.base)
                .child(error.localized_summary())
        });
        div()
            .w_full()
            .flex()
            .flex_col()
            .gap_1()
            .child(list_panel::toolbar(filters, actions))
            .children(invalid)
            .child(
                div()
                    .debug_selector(|| "sessions-applied".into())
                    .w_full()
                    .min_w_0()
                    .whitespace_normal()
                    .text_xs()
                    .text_color(palette.secondary_text)
                    .child(facts),
            )
    }

    /// Explains a list without rows.
    fn render_message(&self, cx: &mut Context<Self>) -> Option<Div> {
        match (&self.store.error, &self.store.page) {
            (Some(error), None) => Some(
                states::error_state(
                    tr("The sessions could not be loaded"),
                    error.localized_summary(),
                    Some(cx.listener(|view: &mut Self, _: &ClickEvent, window, cx| view.refresh(window, cx))),
                    None::<NoAction>,
                    cx,
                )
                .debug_selector(|| "sessions-error".into()),
            ),
            (None, None) => Some(states::loading_state(cx)),
            (_, Some(page)) if page.rows.is_empty() => Some(
                states::empty_state(
                    tr("No matching session"),
                    tr("The filter needs the complete username. A part of it finds nothing."),
                    cx,
                )
                .debug_selector(|| "sessions-empty".into()),
            ),
            _ => None,
        }
    }

    fn render_sessions(&self, cx: &mut Context<Self>) -> Div {
        // A failed page leaves the earlier one.
        let failed = self.store.error.as_ref().filter(|_| self.store.page.is_some());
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
                .debug_selector(|| "sessions-error".into())
                .child(
                    focus_button("sessions-restart")
                        .debug_selector(|| "sessions-restart".into())
                        .label(tr("Start again"))
                        .small()
                        .outline()
                        .disabled(self.store.loading)
                        .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
                ),
            )
        });
        let content = match self.render_message(cx) {
            Some(message) => div().size_full().overflow_hidden().child(message),
            None => table_columns::frame(&self.table, |_, _, _| {}),
        };
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .children(retained)
            .child(div().flex_1().min_h_0().child(content));
        let owner = cx.weak_entity();
        let pager = Paging::Cursor {
            page: self.store.page_index + 1,
            size: super::super::sessions_store::PAGE_SIZE,
            previous: self.store.previous().is_some(),
            next: self.store.next().is_some(),
        }
        .render(
            ["sessions-previous", "sessions-next"],
            self.store.loading,
            move |next, window, cx| {
                let _ = owner.update(cx, |view, cx| view.turn_page(next, window, cx));
            },
            cx,
        );
        list_panel::panel(Some(self.render_header(cx)), body, Some(pager), cx)
    }

    /// Without a sign-in nobody owns a session here, so the list would only show an error.
    fn render_login_off(&self, cx: &mut Context<Self>) -> Div {
        let state = states::empty_state(
            tr("Local login is off"),
            tr(
                "Sessions exist only while this Dashboard asks for a sign-in. Turn on local login in the security settings.",
            ),
            cx,
        );
        let open = focus_button("sessions-open-security")
            .debug_selector(|| "sessions-open-security".into())
            .label(tr("Open security settings"))
            .outline()
            .on_click(cx.listener(|_, _, _, cx| cx.emit(SessionsIntent::OpenSecurity)));
        let body = div()
            .debug_selector(|| "sessions-login-off".into())
            .size_full()
            .flex()
            .flex_col()
            .items_center()
            .child(div().flex_none().child(state))
            .child(open);
        list_panel::panel(None, body, None, cx)
    }
}

impl Render for SessionsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let content = if self.is_login_off() {
            self.render_login_off(cx)
        } else {
            self.render_sessions(cx)
        };
        div()
            .debug_selector(|| "sessions-page".into())
            .size_full()
            .min_w_0()
            .flex()
            .flex_col()
            .px(page_gutter(window))
            .pb_6()
            .child(content)
    }
}
