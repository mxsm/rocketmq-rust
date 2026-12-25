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

//! Environment-scoped rule configuration, with independent query and accepted-write ownership.

use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Div, Entity, InteractiveElement as _, IntoElement, ParentElement as _, Render,
    Styled as _, Subscription, Task, WeakEntity, Window, div,
};
use gpui_component::{
    Disableable as _, IconName, Sizable as _, WindowExt as _,
    button::ButtonVariants as _,
    input::{InputEvent, InputState},
    table::{Column, TableDelegate, TableState},
};
use rocketmq_dashboard_common::{EnvironmentId, MonitorRuleCommitResult, MonitorRuleStatus, MonitorRuleView};

use super::{
    monitor_dialog::{MonitorDialog, write_time},
    monitors_store::MonitorsStore,
};
use crate::{
    components::{
        app_shell::page_gutter,
        figures::grouped,
        focus_button::{MainAction as _, focus_button},
        form_dialog::form_dialog,
        list_panel, protected_action,
        states::{self, NoticeTone},
        status_badge::{self, BadgeTone},
        table_columns::{self, ResourceTable, TableColumns, number, text},
        toast::ToastHost,
    },
    i18n::{Message, placeholder, tr, tr_format},
    services::{AppServices, SessionState},
    state::Loadable,
    theme::ActivePalette as _,
};

struct MonitorTable {
    columns: TableColumns,
    rows: Vec<MonitorRuleView>,
    owner: Option<WeakEntity<MonitorsView>>,
    enabled: bool,
    loading: bool,
    filtered: bool,
}

impl ResourceTable for MonitorTable {
    type Key = (Option<EnvironmentId>, String);

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows
            .get(row)
            .map(|row| (row.environment_id.clone(), row.consumer_group.clone()))
    }
}

impl TableDelegate for MonitorTable {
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
    fn loading(&self, _: &App) -> bool {
        self.loading
    }

    fn render_td(
        &mut self,
        row: usize,
        column: usize,
        _: &mut Window,
        cx: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let rule = &self.rows[row];
        let not_set = || tr("Not set").to_owned();
        let value = match self.columns.key(column) {
            "group" => {
                let owner = self.owner.clone();
                let copy = table_columns::identifier(
                    ("monitor-copy-group", row),
                    rule.consumer_group.clone(),
                    move |value, window, cx| {
                        if let Some(owner) = &owner {
                            let _ = owner.update(cx, |view, cx| view.copy_group(value, window, cx));
                        }
                    },
                );
                return self.columns.cell_with(column, copy);
            }
            "min" => rule
                .thresholds
                .map_or_else(not_set, |thresholds| grouped(thresholds.min_count)),
            "max" => rule
                .thresholds
                .map_or_else(not_set, |thresholds| grouped(thresholds.max_diff_total)),
            "state" => {
                let (label, tone) = match rule.status {
                    MonitorRuleStatus::Ready if rule.enabled => ("Enabled", BadgeTone::Success),
                    MonitorRuleStatus::Ready => ("Disabled", BadgeTone::Neutral),
                    MonitorRuleStatus::NeedsThresholds => ("No thresholds", BadgeTone::Warning),
                    MonitorRuleStatus::NeedsEnvironmentAndThresholds => ("No environment", BadgeTone::Warning),
                };
                return self.columns.cell_with(column, status_badge::dot(tr(label), tone, cx));
            }
            "written" => write_time(rule.updated_at_epoch_ms),
            _ => {
                let open = |deleting: bool| {
                    let owner = self.owner.clone();
                    let rule = rule.clone();
                    move |_: &gpui::ClickEvent, window: &mut Window, cx: &mut App| {
                        if let Some(owner) = &owner {
                            let _ = owner.update(cx, |view, cx| {
                                view.open_editor(Some(rule.clone()), deleting, window, cx);
                            });
                        }
                    }
                };
                let incomplete = rule.status != MonitorRuleStatus::Ready;
                let actions = div()
                    .flex()
                    .gap_2()
                    .child(
                        focus_button(("monitor-edit", row))
                            .debug_selector(move || format!("monitor-edit-{row}"))
                            .small()
                            .outline()
                            .label(tr(if incomplete { "Fill in…" } else { "Edit…" }))
                            .disabled(!self.enabled)
                            .on_click(open(false)),
                    )
                    .child(
                        focus_button(("monitor-delete", row))
                            .debug_selector(move || format!("monitor-delete-{row}"))
                            .small()
                            .outline()
                            .danger()
                            .label(tr("Delete…"))
                            .when(rule.environment_id.is_none(), |button| {
                                button.tooltip(tr("Assign the rule to this environment first."))
                            })
                            .disabled(!self.enabled || rule.environment_id.is_none())
                            .on_click(open(true)),
                    );
                return self.columns.cell_with(column, actions);
            }
        };
        self.columns.cell(column, value)
    }
    fn render_empty(&mut self, _: &mut Window, cx: &mut Context<TableState<Self>>) -> impl IntoElement {
        if self.filtered {
            states::empty_state(
                tr("No matching rule"),
                tr("Change the search to see the other rules of this environment."),
                cx,
            )
        } else {
            states::empty_state(
                tr("No rule in this environment"),
                tr("Create a rule to store the thresholds of a consumer group."),
                cx,
            )
        }
    }
}

pub struct MonitorsView {
    session_owner: Option<SessionState>,
    services: AppServices,
    revision: u64,
    active: bool,
    store: MonitorsStore,
    keyword: Entity<InputState>,
    table: Entity<TableState<MonitorTable>>,
    _columns: [Subscription; 2],
    form: Option<Entity<MonitorDialog>>,
    query_task: Option<Task<()>>,
    mutation_task: Option<Task<()>>,
    access_task: Option<Task<()>>,
    /// A command that did not succeed after its dialog was closed.
    unseen: Option<Message>,
    _search: Subscription,
}

impl MonitorsView {
    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let keyword =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Search consumer groups", window, cx)));
        let search = cx.subscribe(&keyword, |view, keyword, event, cx| {
            if matches!(event, InputEvent::Change) {
                view.store.search(&keyword.read(cx).value());
                view.sync_table(cx);
            }
        });
        let owner = cx.entity().downgrade();
        let table = cx.new(|cx| {
            TableState::new(
                MonitorTable {
                    columns: TableColumns::new(
                        [
                            text("group", "Consumer group", 170.).fixed(),
                            text("state", "Status", 138.),
                            number("min", "Min consumers", 132.),
                            number("max", "Max backlog", 120.),
                            text("written", "Written (UTC)", 172.),
                            text("actions", "Actions", 197.),
                        ],
                        cx,
                    ),
                    rows: Vec::new(),
                    owner: Some(owner),
                    enabled: false,
                    loading: false,
                    filtered: false,
                },
                window,
                cx,
            )
            .col_resizable(true)
            .col_selectable(false)
        });
        Self {
            _columns: TableColumns::observe(&table, cx),
            session_owner: services.current_session(),
            services,
            revision,
            active: false,
            store: MonitorsStore::default(),
            keyword,
            table,
            form: None,
            query_task: None,
            mutation_task: None,
            access_task: None,
            unseen: None,
            _search: search,
        }
    }

    pub fn set_active(&mut self, active: bool, window: &mut Window, cx: &mut Context<Self>) {
        if active == self.active {
            return;
        }
        self.active = active;
        if active {
            self.refresh(cx);
        } else {
            self.query_task = None;
            self.store.rules.invalidate();
            if self.form.take().is_some() {
                window.close_all_dialogs(cx);
            }
        }
    }

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        if revision == self.revision {
            return;
        }
        self.revision = revision;
        self.store.rules.invalidate();
        self.sync_table(cx);
        if self.active {
            self.refresh(cx);
        }
    }

    pub fn clear_for_environment(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.revision = revision;
        self.query_task = None;
        self.form = None;
        self.unseen = None;
        self.access_task = None;
        self.store.clear();
        self.keyword.update(cx, |input, cx| input.set_value("", window, cx));
        self.sync_table(cx);
        if self.active {
            self.refresh(cx);
        }
    }

    fn verified(&self) -> bool {
        self.store
            .rules
            .state
            .value()
            .is_some_and(|snapshot| snapshot.configuration_revision == self.revision)
    }

    fn sync_table(&mut self, cx: &mut Context<Self>) {
        self.store.rebuild();
        let enabled = self.verified() && self.mutation_task.is_none();
        let filtered = self.store.is_filtered();
        table_columns::update_rows(&self.table, cx, |table| {
            table.rows = self.store.visible.clone();
            table.enabled = enabled;
            table.filtered = filtered;
            table.loading = matches!(self.store.rules.state, Loadable::InitialLoading);
        });
        cx.notify();
    }

    fn refresh(&mut self, cx: &mut Context<Self>) {
        if !self.active {
            return;
        }
        let Some(request) = self.store.rules.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.query_task = Some(cx.spawn(async move |this, cx| {
            let result = services.monitor_rules(request.revision()).await;
            let _ = this.update(cx, |view, cx| {
                if view.store.rules.finish(request, view.revision, result.map(Some)) {
                    view.sync_table(cx);
                }
            });
        }));
        self.sync_table(cx);
    }

    fn open_editor(
        &mut self,
        rule: Option<MonitorRuleView>,
        deleting: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.form.is_some() || self.mutation_task.is_some() || !self.verified() {
            return;
        }
        let Some(snapshot) = self.store.rules.state.value() else {
            return;
        };
        let environment = snapshot.environment_id.clone();
        let name = self
            .services
            .connection_state()
            .environments
            .and_then(|catalog| catalog.profiles.into_iter().find(|profile| profile.id == environment))
            .map_or_else(|| environment.as_str().to_owned(), |profile| profile.name);
        self.unseen = None;
        let form = cx.new(|cx| MonitorDialog::new(environment, name, self.revision, rule, deleting, window, cx));
        self.form = Some(form.clone());
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog, window, cx| {
            let submit_owner = owner.clone();
            let close_owner = owner.clone();
            form_dialog(
                "monitor-dialog",
                dialog,
                &form,
                move |_, window, cx| {
                    let _ = submit_owner.update(cx, |view, cx| view.submit(window, cx));
                },
                move |_, _, cx| {
                    let _ = close_owner.update(cx, |view, cx| {
                        view.form = None;
                        cx.notify();
                    });
                },
                window,
                cx,
            )
        });
        cx.notify();
    }

    fn copy_group(&mut self, group: String, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(protected_action::copy(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            group,
            window,
            cx,
        ));
    }

    fn submit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() {
            return;
        }
        let Some(form) = self.form.clone() else {
            return;
        };
        // The dialog waits for a decision about the newer version.
        if form.read(cx).conflict.is_some() {
            return;
        }
        let revision = form.read(cx).configuration_revision;
        let request = match form.read(cx).prepare(cx) {
            Ok(request) if revision == self.revision => request,
            Ok(_) => {
                form.update(cx, |form, cx| {
                    form.fail(
                        "The connection changed. Close and reopen the rule after refreshing.",
                        cx,
                    );
                });
                return;
            }
            Err(error) => {
                form.update(cx, |form, cx| form.fail(error.summary(), cx));
                return;
            }
        };
        form.update(cx, |form, cx| {
            form.busy = true;
            form.error = None;
            cx.notify();
        });
        let services = self.services.clone();
        let form_id = form.entity_id();
        let group = request.consumer_group.clone();
        let deleting = form.read(cx).deleting;
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.mutate_monitor_rule(revision, request).await;
            let _ = this.update_in(cx, |view, window, cx| {
                view.mutation_task = None;
                view.sync_table(cx);
                if view.revision != revision {
                    return;
                }
                if result.is_ok() {
                    view.refresh(cx);
                }
                let open = view.form.as_ref().map(Entity::entity_id) == Some(form_id);
                match result {
                    Ok(MonitorRuleCommitResult::Saved(_) | MonitorRuleCommitResult::Deleted) => {
                        if open {
                            view.form = None;
                            window.close_all_dialogs(cx);
                        }
                        let done = if deleting { "Rule deleted" } else { "Rule saved" };
                        ToastHost::success(done, window, cx);
                    }
                    Ok(MonitorRuleCommitResult::Conflict { latest }) if open => {
                        form.update(cx, |form, cx| form.show_conflict(latest, cx));
                    }
                    Err(error) if open => form.update(cx, |form, cx| {
                        form.busy = false;
                        form.fail(error.summary(), cx);
                    }),
                    // Nobody sees the form any more, so the page tells what happened.
                    Ok(MonitorRuleCommitResult::Conflict { .. }) => {
                        view.unseen = Some(Message::formatted(
                            "The rule of %{group} was not changed, because its saved version is newer.",
                            [("group", group)],
                        ));
                    }
                    Err(error) => {
                        view.unseen = Some(Message::with_messages(
                            "The change of the rule of %{group} failed: %{reason}",
                            [
                                ("group", Message::raw(group)),
                                ("reason", Message::text(error.summary())),
                            ],
                        ));
                    }
                }
                cx.notify();
            });
        }));
        self.sync_table(cx);
    }

    fn render_toolbar(&self, cx: &mut Context<Self>) -> Div {
        let state = &self.store.rules.state;
        let count = state.value().map(|_| {
            div()
                .text_sm()
                .text_color(cx.palette().auxiliary_text)
                .child(tr_format!("Rules: %{count}", count = self.store.visible.len()))
        });
        list_panel::toolbar(
            div()
                .child(list_panel::search_field(&self.keyword, cx).debug_selector(|| "monitor-search-input".into()))
                .children(count),
            div()
                .child(
                    focus_button("monitor-refresh")
                        .debug_selector(|| "monitor-refresh".into())
                        .label(tr("Refresh"))
                        .outline()
                        .loading(matches!(state, Loadable::InitialLoading | Loadable::Refreshing(_)))
                        .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                )
                .child(
                    focus_button("monitor-create")
                        .debug_selector(|| "monitor-create".into())
                        .main_action()
                        .icon(IconName::Plus)
                        .label(tr("Create rule…"))
                        .disabled(!self.verified() || self.mutation_task.is_some())
                        .on_click(cx.listener(|view, _, window, cx| view.open_editor(None, false, window, cx))),
                ),
        )
    }
}

impl Render for MonitorsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let retry = |name: &'static str, cx: &mut Context<Self>| {
            focus_button(name)
                .debug_selector(move || name.to_owned())
                .label(tr("Retry"))
                .small()
                .outline()
                .on_click(cx.listener(|view, _, _, cx| view.refresh(cx)))
        };
        let (retained, body) = match &self.store.rules.state {
            Loadable::Failed { previous: None, error } => (
                None,
                states::error_state(
                    tr("The rules could not be loaded"),
                    error.localized_summary(),
                    Some(cx.listener(|view, _, _, cx| view.refresh(cx))),
                    None::<states::NoAction>,
                    cx,
                ),
            ),
            Loadable::Failed { error, .. } => {
                let text = tr_format!(
                    "The refresh failed. The table shows the earlier rules. %{error}",
                    error = error.localized_summary()
                );
                let button = retry("monitor-retry", cx);
                (
                    Some(states::notice(NoticeTone::Danger, text, cx).child(button)),
                    self.render_table(cx),
                )
            }
            _ => (None, self.render_table(cx)),
        };
        let incomplete = self.store.incomplete();
        div()
            .debug_selector(|| "monitor-rules-page".into())
            .size_full()
            .min_w_0()
            .px(page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .children(self.unseen.as_ref().map(|message| {
                states::notice(NoticeTone::Danger, message.to_string(), cx)
                    .debug_selector(|| "monitor-unseen-result".into())
                    .child(
                        focus_button("monitor-unseen-dismiss")
                            .debug_selector(|| "monitor-unseen-dismiss".into())
                            .label(tr("Dismiss"))
                            .small()
                            .outline()
                            .on_click(cx.listener(|view, _, _, cx| {
                                view.unseen = None;
                                cx.notify();
                            })),
                    )
            }))
            .children(retained)
            .when(incomplete > 0, |page| {
                page.child(
                    states::notice(
                        NoticeTone::Warning,
                        tr_format!(
                            "Rules of an earlier version that need your input: %{count}. Missing thresholds are not guessed.",
                            count = incomplete
                        ),
                        cx,
                    )
                    .debug_selector(|| "monitor-incomplete".into()),
                )
            })
            .child(list_panel::panel(Some(self.render_toolbar(cx)), body, None, cx))
    }
}

impl MonitorsView {
    fn render_table(&self, cx: &mut Context<Self>) -> Div {
        let owner = cx.entity().downgrade();
        table_columns::frame(&self.table, move |row, window, cx| {
            let _ = owner.update(cx, |view, cx| {
                let rule = view.table.read(cx).delegate().rows.get(row).cloned();
                if rule.is_some() {
                    view.open_editor(rule, false, window, cx);
                }
            });
        })
    }
}

#[cfg(test)]
#[path = "monitors_tests.rs"]
mod tests;
