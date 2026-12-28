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

//! Layout of the ACL page: the scope, what could not be read or written, and the records.

use gpui::{
    App, AppContext as _, ClickEvent, Context, Div, Entity, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, StatefulInteractiveElement as _, Styled as _, WeakEntity, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, StyledExt as _,
    button::ButtonVariants as _,
    scroll::ScrollableElement as _,
    select::Select,
    tab::TabBar,
    table::{Column, TableDelegate, TableState},
};

use super::{
    super::acl_form::{render_steps, status_label, target_label, user_type_label},
    *,
};
use crate::{
    components::{
        app_shell::{ShellLayout, page_gutter},
        figures::grouped,
        focus_button::{MainAction as _, focus_button, focus_tab},
        list_panel::{self, Paging, field},
        states::{self, NoAction, NoticeTone},
        status_badge::{self, BadgeTone},
        table_columns::{ResourceTable, text},
    },
    i18n::tr_format,
    theme::{ActivePalette as _, NumericText as _},
};

/// Rows that fit into the records of a page that scrolls.
const FREE_ROWS: usize = 5;
/// Targets named in the scope line. A form lists all of them.
const NAMED_TARGETS: usize = 3;

pub(super) struct AclTable {
    columns: TableColumns,
    rows: Vec<AclRow>,
    show_passwords: bool,
    secrets_cleared: bool,
    enabled: bool,
    owner: WeakEntity<AclView>,
}

fn columns(tab: AclTab, cx: &App) -> TableColumns {
    match tab {
        AclTab::Users => TableColumns::new(
            [
                text("username", "Username", 190.).fixed(),
                text("user-type", "User type", 116.),
                text("status", "Status", 112.),
                text("password", "Password", 146.),
                text("broker", "Broker", 150.),
                text("actions", "Actions", 197.),
            ],
            cx,
        ),
        AclTab::Policies => TableColumns::new(
            [
                text("subject", "Subject", 118.).fixed(),
                text("policy-type", "Type", 82.),
                text("resource", "Resource", 140.),
                text("permission", "Permission", 154.),
                text("sources", "Sources", 116.),
                text("broker", "Broker", 116.),
                text("actions", "Actions", 197.),
            ],
            cx,
        ),
    }
}

impl AclTable {
    pub fn show(&mut self, store: &AclStore, show_passwords: bool, enabled: bool) {
        self.rows.clone_from(&store.visible);
        self.secrets_cleared = store.secrets_cleared;
        self.show_passwords = show_passwords;
        self.enabled = enabled;
    }

    pub fn set_tab(&mut self, tab: AclTab, cx: &App) {
        self.rows.clear();
        self.columns = columns(tab, cx);
    }

    fn password(&self, user: &AclUser) -> String {
        match &user.password {
            Some(password) if self.show_passwords => password.expose().to_owned(),
            Some(_) => "••••••••".to_owned(),
            None if self.secrets_cleared => tr("Cleared").to_owned(),
            None => tr("Not returned").to_owned(),
        }
    }

    fn render_actions(&self, row: usize, record: &AclRow) -> Div {
        let name = match record {
            AclRow::User(_) => "user",
            AclRow::Policy(_) => "policy",
        };
        let open = |deleting: bool| {
            let owner = self.owner.clone();
            let record = without_secret(record);
            move |_: &ClickEvent, window: &mut Window, cx: &mut App| {
                let _ = owner.update(cx, |view, cx| view.open_row(record.clone(), deleting, window, cx));
            }
        };
        let actions = div().flex().gap_2();
        if record.is_read_only() {
            return actions.child(
                focus_button(("acl-view", row))
                    .debug_selector(move || format!("acl-{name}-view-{row}"))
                    .small()
                    .outline()
                    .label(tr("View…"))
                    .tooltip(tr("Read-only: this version does not know all of its values."))
                    .disabled(!self.enabled)
                    .on_click(open(false)),
            );
        }
        actions
            .child(
                focus_button(("acl-edit", row))
                    .debug_selector(move || format!("acl-{name}-edit-{row}"))
                    .small()
                    .outline()
                    .label(tr("Edit…"))
                    .disabled(!self.enabled)
                    .on_click(open(false)),
            )
            .child(
                focus_button(("acl-delete", row))
                    .debug_selector(move || format!("acl-{name}-delete-{row}"))
                    .small()
                    .outline()
                    .danger()
                    .label(tr("Delete…"))
                    .disabled(!self.enabled)
                    .on_click(open(true)),
            )
    }
}

/// A form never receives a returned password.
fn without_secret(record: &AclRow) -> AclRow {
    match record {
        AclRow::User(user) => {
            let mut user = user.clone();
            user.clear_secret();
            AclRow::User(user)
        }
        AclRow::Policy(entry) => AclRow::Policy(entry.clone()),
    }
}

impl ResourceTable for AclTable {
    type Key = (String, String, BrokerIdentity, String);

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        Some(match self.rows.get(row)? {
            AclRow::User(user) => (user.username.clone(), String::new(), user.target.clone(), String::new()),
            AclRow::Policy(row) => (
                row.subject.clone(),
                row.policy_type.clone(),
                row.target.clone(),
                row.entry
                    .as_ref()
                    .map_or_else(String::new, |entry| entry.resource.clone()),
            ),
        })
    }
}

impl TableDelegate for AclTable {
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
        let record = &self.rows[row];
        let key = self.columns.key(column);
        if key == "actions" {
            return self.columns.cell_with(column, self.render_actions(row, record));
        }
        let identifier = |value: &str| {
            let owner = self.owner.clone();
            let cell = table_columns::identifier(("acl-copy", row), value.to_owned(), move |value, window, cx| {
                let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
            });
            self.columns.cell_with(column, cell)
        };
        let unknown = || tr("Unknown").to_owned();
        let value = match record {
            AclRow::User(user) => match key {
                "username" => return identifier(&user.username),
                "user-type" => user
                    .user_type
                    .as_deref()
                    .map_or_else(unknown, |value| user_type_label(value).to_owned()),
                "status" => {
                    let tone = match user.status.as_deref() {
                        Some("enable") => BadgeTone::Success,
                        Some("disable") => BadgeTone::Neutral,
                        _ => BadgeTone::Warning,
                    };
                    let label = user.status.as_deref().map_or_else(|| tr("Unknown"), status_label);
                    return self
                        .columns
                        .cell_with(column, status_badge::dot(label.to_owned(), tone, cx));
                }
                "password" => {
                    let secret = div()
                        .debug_selector(move || format!("acl-user-secret-{row}"))
                        .one_line()
                        .child(self.password(user));
                    return self.columns.cell_with(column, secret);
                }
                _ => broker_label(&user.target),
            },
            AclRow::Policy(policy) => match (key, &policy.entry) {
                ("subject", _) => policy.subject.clone(),
                ("policy-type", _) => tr(&policy.policy_type).to_owned(),
                ("broker", _) => broker_label(&policy.target),
                (_, None) => "—".to_owned(),
                ("resource", Some(entry)) => entry.resource.clone(),
                ("permission", Some(entry)) => {
                    let tone = match entry.decision.as_str() {
                        "Allow" => BadgeTone::Success,
                        "Deny" => BadgeTone::Danger,
                        _ => BadgeTone::Warning,
                    };
                    // The form translates the actions. Here the names of the Broker have more room.
                    let label = format!("{} · {}", tr(&entry.decision), entry.actions.join(", "));
                    return self.columns.cell_with(column, status_badge::dot(label, tone, cx));
                }
                (_, Some(entry)) => match entry.source_ips.as_slice() {
                    [] => tr("Any source").to_owned(),
                    [only] => only.clone(),
                    [first, rest @ ..] => format!("{first} +{}", rest.len()),
                },
            },
        };
        self.columns.cell(column, value)
    }

    fn render_empty(&mut self, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        // The page explains an empty result.
        div()
    }
}

fn broker_label(target: &BrokerIdentity) -> String {
    format!("{} · {}", target.broker_name, target.broker_id)
}

pub(super) fn table(window: &mut Window, cx: &mut Context<AclView>) -> Entity<TableState<AclTable>> {
    let owner = cx.entity().downgrade();
    cx.new(|cx| {
        TableState::new(
            AclTable {
                columns: columns(AclTab::Users, cx),
                rows: Vec::new(),
                show_passwords: false,
                secrets_cleared: false,
                enabled: true,
                owner,
            },
            window,
            cx,
        )
        .col_resizable(true)
        .col_selectable(false)
    })
}

/// Targets below their notice. Many of them scroll, so that the records stay reachable.
fn target_list(id: &'static str, targets: Div, cx: &App) -> impl IntoElement {
    let palette = cx.palette();
    div()
        .id(id)
        .debug_selector(|| "acl-result-notices".into())
        .w_full()
        .min_w_0()
        .flex_none()
        .max_h(px(112.))
        .overflow_y_scroll()
        .on_scroll_wheel(|_, _, cx| cx.stop_propagation())
        .px_3()
        .rounded_lg()
        .border_1()
        .border_color(palette.rule)
        .bg(palette.panel)
        .text_color(palette.text)
        // The scroll area cuts off a last line that touches its border.
        .child(targets.w_full().py_1())
}

/// What a read returned besides its records.
struct ReadState {
    /// The error and whether earlier records are still shown.
    error: Option<(String, bool)>,
    initial: bool,
    busy: bool,
    failures: Vec<AclTargetFailure>,
    truncated: bool,
}

fn read_state<T>(state: &Loadable<AclRead<T>>) -> ReadState {
    let value = state.value();
    ReadState {
        error: match state {
            Loadable::Failed { error, previous } => Some((error.localized_summary().into(), previous.is_some())),
            _ => None,
        },
        initial: value.is_none(),
        busy: matches!(state, Loadable::InitialLoading | Loadable::Refreshing(_)),
        failures: value.map_or_else(Vec::new, |value| value.failures.clone()),
        truncated: value.is_some_and(|value| value.truncated),
    }
}

impl AclView {
    fn read_state(&self) -> ReadState {
        match self.store.tab {
            AclTab::Users => read_state(&self.store.users.state),
            AclTab::Policies => read_state(&self.store.policies.state),
        }
    }

    /// Says what the drafted scope covers, or why it cannot be confirmed.
    fn scope_line(&self) -> (String, bool) {
        let inventory = &self.store.inventory.state;
        if let Loadable::Failed { error, previous: None } = inventory {
            return (error.localized_summary().into(), true);
        }
        if inventory.value().is_none() {
            return (tr("Loading the Brokers of this environment…").into(), false);
        }
        if self.store.draft_cluster.is_empty() {
            return (
                tr("Choose a Cluster. Nothing is read before you confirm the scope.").into(),
                false,
            );
        }
        match self.store.draft_scope() {
            Ok(scope) => {
                let targets = scope.targets();
                let mut names = targets
                    .iter()
                    .take(NAMED_TARGETS)
                    .map(target_label)
                    .collect::<Vec<_>>()
                    .join(", ");
                if targets.len() > NAMED_TARGETS {
                    names.push_str(", …");
                }
                (
                    tr_format!("Brokers: %{count} (%{names})", count = targets.len(), names = names),
                    false,
                )
            }
            Err(_) => (
                tr_format!(
                    "This selection cannot be confirmed. It needs 1 to %{limit} Brokers with different addresses. Choose one Broker or refresh the list.",
                    limit = ACL_TARGET_LIMIT
                ),
                true,
            ),
        }
    }

    fn render_scope(&self, direct: bool, cx: &mut Context<Self>) -> Div {
        let palette = cx.palette();
        let inventory = &self.store.inventory.state;
        let loading = matches!(inventory, Loadable::InitialLoading | Loadable::Refreshing(_));
        let reload = focus_button("acl-inventory")
            .debug_selector(|| "acl-inventory".into())
            .tooltip(tr("Refresh the Brokers. This also clears the confirmed scope."))
            .loading(loading)
            .on_click(cx.listener(|view, _, window, cx| view.reload_inventory(window, cx)));
        let cluster = div().id("acl-cluster").debug_selector(|| "acl-cluster".into()).child(
            Select::new(&self.cluster)
                .search_placeholder(tr("Search..."))
                .placeholder(tr("Choose a Cluster")),
        );
        let fields = div()
            .child(field("Cluster", topic_picker::refreshable(cluster, reload), cx))
            .child(field("Broker", Select::new(&self.broker), cx).debug_selector(|| "acl-broker".into()));
        let confirmed = self.store.confirmed.is_some();
        let (text, wrong) = self.scope_line();
        let ready = direct && !confirmed && self.store.draft_scope().is_ok();
        let footer = div()
            .child(
                div()
                    .debug_selector(|| "acl-scope-line".into())
                    .flex_1()
                    .min_w(px(260.))
                    .whitespace_normal()
                    .text_xs()
                    .text_color(if wrong {
                        palette.danger.base
                    } else {
                        palette.auxiliary_text
                    })
                    .child(text),
            )
            .children(confirmed.then(|| {
                status_badge::dot(tr("Scope confirmed"), BadgeTone::Success, cx)
                    .debug_selector(|| "acl-scope-confirmed".into())
            }))
            .child(
                focus_button("acl-confirm")
                    .debug_selector(|| "acl-confirm".into())
                    .label(tr("Confirm scope"))
                    .small()
                    .main_action()
                    .disabled(!ready)
                    .on_click(cx.listener(|view, _, window, cx| view.confirm(window, cx))),
            );
        let title = div()
            .py_2()
            .text_sm()
            .font_medium()
            .text_color(palette.heading)
            .child(tr("Brokers to read and change"));
        list_panel::query_card(title, "NameServer Direct", fields, footer, cx).debug_selector(|| "acl-scope".into())
    }

    /// The Brokers that did not answer and the results of a write that did not succeed everywhere.
    fn render_notices(&self, failures: &[AclTargetFailure], cx: &mut Context<Self>) -> Option<Div> {
        let failed = (!failures.is_empty()).then(|| {
            states::notice(
                NoticeTone::Warning,
                tr_format!("Brokers whose records are missing: %{count}", count = failures.len()),
                cx,
            )
        });
        // The dialog shows the result while it is open.
        let unfinished = self.unfinished.as_ref().filter(|_| self.form.is_none());
        let write = unfinished.map(|write| {
            states::notice(NoticeTone::Danger, write.summary.to_string(), cx)
                .debug_selector(|| "acl-unfinished-write".into())
                .child(
                    focus_button("acl-unfinished-dismiss")
                        .debug_selector(|| "acl-unfinished-dismiss".into())
                        .label(tr("Dismiss"))
                        .small()
                        .outline()
                        .on_click(cx.listener(|view, _, _, cx| {
                            view.unfinished = None;
                            cx.notify();
                        })),
                )
        });
        if failed.is_none() && write.is_none() {
            return None;
        }
        let steps = unfinished.and_then(|write| {
            let result = write.result.as_ref()?;
            Some(target_list(
                "acl-write-targets",
                render_steps(result, write.created, cx),
                cx,
            ))
        });
        let reasons = failures.iter().enumerate().map(|(index, failure)| {
            div()
                .debug_selector(move || format!("acl-read-failure-{index}"))
                .w_full()
                .py_1()
                .whitespace_normal()
                .text_sm()
                .child(format!(
                    "{}: {}",
                    target_label(&failure.target),
                    tr(failure.failure.summary())
                ))
        });
        let reasons = failed
            .is_some()
            .then(|| target_list("acl-read-failures", div().children(reasons), cx));
        Some(
            div()
                .w_full()
                .flex_none()
                .flex()
                .flex_col()
                .gap_2()
                .children(write)
                .children(steps)
                .children(failed)
                .children(reasons),
        )
    }

    fn render_header(&self, read: &ReadState, cx: &mut Context<Self>) -> Div {
        let users = self.store.tab == AclTab::Users;
        let confirmed = self.store.confirmed.is_some();
        let tabs = TabBar::new("acl-tabs")
            .segmented()
            .small()
            .selected_index(usize::from(!users))
            .child(focus_tab().label(tr("Users")).debug_selector(|| "acl-users".into()))
            .child(
                focus_tab()
                    .label(tr("Policies"))
                    .debug_selector(|| "acl-policies".into()),
            )
            .on_click(cx.listener(|view, index: &usize, window, cx| {
                let tab = if *index == 0 { AclTab::Users } else { AclTab::Policies };
                view.change_tab(tab, window, cx);
            }));
        let search = if users {
            &self.users_search
        } else {
            &self.policies_search
        };
        let passwords = users.then(|| {
            focus_button("acl-show-passwords")
                .debug_selector(|| "acl-show-passwords".into())
                .label(tr(if self.show_passwords {
                    "Hide passwords"
                } else {
                    "Show passwords"
                }))
                .tooltip(tr("Only passwords that the Broker returned. Refresh reads them again."))
                .outline()
                .disabled(!self.store.has_secrets())
                .on_click(cx.listener(|view, _, window, cx| view.toggle_passwords(window, cx)))
        });
        list_panel::toolbar(
            div()
                .child(tabs)
                .child(list_panel::search_field(search, cx).debug_selector(|| "acl-search".into())),
            div()
                .children(passwords)
                .child(
                    focus_button("acl-refresh")
                        .debug_selector(|| "acl-refresh".into())
                        .label(tr("Refresh"))
                        .outline()
                        .loading(read.busy)
                        .disabled(!confirmed)
                        .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                )
                .child(
                    focus_button("acl-create")
                        .debug_selector(|| "acl-create".into())
                        .main_action()
                        .icon(IconName::Plus)
                        .label(tr(if users { "Create user…" } else { "Create entry…" }))
                        .disabled(!confirmed || self.mutation_task.is_some())
                        .on_click(cx.listener(|view, _, window, cx| match view.store.tab {
                            AclTab::Users => view.open_user(None, AclFormMode::Create, window, cx),
                            AclTab::Policies => view.open_policy(None, AclFormMode::Create, window, cx),
                        })),
                ),
        )
    }

    /// Explains a table without rows.
    fn render_message(&self, direct: bool, read: &ReadState, cx: &mut Context<Self>) -> Option<Div> {
        let empty = |title: &'static str, text: &'static str| {
            Some(states::empty_state(tr(title), tr(text), cx).debug_selector(|| "acl-empty".into()))
        };
        if !direct {
            return empty(
                "Not available with this query scope",
                "Users and policies are read from Brokers. Switch the query scope to the NameServer on the Proxy page.",
            );
        }
        if self.store.confirmed.is_none() {
            return empty(
                "The scope is not confirmed",
                "Check the Brokers above and confirm the scope. Users and policies are read after that.",
            );
        }
        if let Some((error, false)) = &read.error {
            let retry = cx.listener(|view: &mut Self, _: &ClickEvent, _, cx| view.refresh(cx));
            let title = tr("The records could not be loaded");
            return Some(
                states::error_state(title, error, Some(retry), None::<NoAction>, cx)
                    .debug_selector(|| "acl-query-error".into()),
            );
        }
        if read.initial {
            return Some(states::loading_state(cx));
        }
        if !self.store.visible.is_empty() {
            return None;
        }
        if self.store.is_filtered() {
            return empty(
                "No matching record",
                "Change the search to see the other records of this scope.",
            );
        }
        if !read.failures.is_empty() {
            return empty(
                "No Broker returned a record",
                "The reasons are listed above. The Brokers can still have users and policies.",
            );
        }
        match self.store.tab {
            AclTab::Users => empty("No user", "The confirmed Brokers have no ACL user."),
            AclTab::Policies => empty("No policy", "The confirmed Brokers have no ACL policy."),
        }
    }

    fn render_records(&self, direct: bool, scrolled: bool, read: &ReadState, cx: &mut Context<Self>) -> Div {
        let retained = read.error.as_ref().filter(|(_, retained)| *retained).map(|(error, _)| {
            div().p_3().child(
                states::notice(
                    NoticeTone::Danger,
                    tr_format!(
                        "The refresh failed. The table shows the earlier records. %{error}",
                        error = error
                    ),
                    cx,
                )
                .debug_selector(|| "acl-query-error".into()),
            )
        });
        let truncated = read.truncated.then(|| {
            div().p_3().child(states::notice(
                NoticeTone::Warning,
                tr_format!(
                    "Only the first %{limit} records were read. Choose one Broker to read fewer.",
                    limit = grouped(ACL_ROW_LIMIT as u64)
                ),
                cx,
            ))
        });
        let content = match self.render_message(direct, read, cx) {
            Some(message) => div().size_full().overflow_hidden().child(message),
            None => {
                let owner = cx.weak_entity();
                table_columns::frame(&self.table, move |row, window, cx| {
                    let _ = owner.update(cx, |view, cx| {
                        if let Some(record) = view.store.visible.get(row) {
                            view.open_row(without_secret(record), false, window, cx);
                        }
                    });
                })
            }
        };
        let rows = self.store.visible.len();
        let body = div()
            .size_full()
            .flex()
            .flex_col()
            .children(retained)
            .children(truncated)
            .child(
                div()
                    .debug_selector(|| "acl-records".into())
                    .flex_1()
                    .min_h_0()
                    // The page scrolls too in a low window.
                    .when(scrolled && rows > FREE_ROWS, |area| {
                        area.on_scroll_wheel(|_, _, cx| cx.stop_propagation())
                    })
                    .relative()
                    .child(content)
                    .child(list_panel::fitting_table_rows(self.store.page_size(), {
                        let owner = cx.weak_entity();
                        move |rows, cx| {
                            let _ = owner.update(cx, |view, cx| {
                                view.store.set_page_size(rows);
                                view.sync_table(cx);
                            });
                        }
                    })),
            );
        let owner = cx.weak_entity();
        let pager = self.store.confirmed.is_some().then(|| {
            Paging::Counted {
                page: self.store.page() + 1,
                pages: self.store.filtered_count.div_ceil(self.store.page_size()).max(1),
                matches: self.store.filtered_count,
            }
            .render(
                ["acl-prev", "acl-next"],
                false,
                move |next, _, cx| {
                    let _ = owner.update(cx, |view, cx| {
                        view.store.move_page(next);
                        view.sync_table(cx);
                    });
                },
                cx,
            )
            .debug_selector(|| "acl-pagination".into())
        });
        list_panel::panel(Some(self.render_header(read, cx)), body, pager, cx)
    }
}

impl Render for AclView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let direct = self.is_direct();
        let read = self.read_state();
        let gutter = page_gutter(window);
        // Below the scope, a low window has no room for the records. The page scrolls there.
        let scrolled = window.viewport_size().height < px(760.);
        let page = div()
            .px(gutter)
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .child(self.render_scope(direct, cx))
            .children(self.render_notices(&read.failures, cx));
        let records = self.render_records(direct, scrolled, &read, cx);
        let workspace = div()
            .id("acl-workspace")
            .debug_selector(|| "acl-workspace".into())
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
                            .child(div().flex_none().w_full().h(px(400.)).flex().flex_col().child(records)),
                    ),
            )
        } else {
            workspace.child(page.size_full().child(records))
        }
    }
}
