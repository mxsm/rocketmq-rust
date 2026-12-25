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

//! Confirmed-scope ACL workspace. Queries follow the page; admitted writes follow the application.

use super::{
    acl_form::{self, AclFormMode},
    acl_policy_dialog::AclPolicyDialog,
    acl_store::{AclEntryRow, AclRow, AclStore, AclTab},
    acl_user_dialog::AclUserDialog,
};
use crate::{
    components::{
        choice::{Picker, choice, picker},
        form_dialog::{CommandForm, form_dialog},
        protected_action,
        table_columns::{self, TableColumns},
        toast::ToastHost,
        topic_picker,
    },
    i18n::{Message, placeholder, tr},
    services::{AppServices, SessionState, acl::AclRequest},
    state::Loadable,
};
use gpui::{App, AppContext as _, Context, Entity, EntityId, Subscription, Task, Window};
use gpui_component::{
    IndexPath, WindowExt as _,
    input::{InputEvent, InputState},
    select::SelectEvent,
    table::TableState,
};
use rocketmq_dashboard_common::*;

#[path = "acl_render.rs"]
mod render;
use render::AclTable;

#[derive(Clone)]
enum AclForm {
    User(Entity<AclUserDialog>),
    Policy(Entity<AclPolicyDialog>),
}
impl AclForm {
    fn id(&self) -> EntityId {
        match self {
            Self::User(form) => form.entity_id(),
            Self::Policy(form) => form.entity_id(),
        }
    }
    fn prepare(&self, cx: &App) -> Result<AclCommand, &'static str> {
        match self {
            Self::User(form) => form.read(cx).prepare(cx),
            Self::Policy(form) => form.read(cx).prepare(cx),
        }
    }
    fn clear(&self, window: &mut Window, cx: &mut App) {
        if let Self::User(form) = self {
            form.update(cx, |form, cx| form.clear_secret(window, cx));
        }
    }
    fn update_attempt(&self, cx: &mut App, update: impl FnOnce(&mut acl_form::AclAttempt)) {
        match self {
            Self::User(form) => form.update(cx, |form, cx| {
                update(&mut form.attempt);
                cx.notify();
            }),
            Self::Policy(form) => form.update(cx, |form, cx| {
                update(&mut form.attempt);
                cx.notify();
            }),
        }
    }
}

/// A write that did not succeed everywhere.
struct UnfinishedWrite {
    summary: Message,
    result: Option<AclWriteResult>,
    created: bool,
}

pub struct AclView {
    services: AppServices,
    session_owner: Option<SessionState>,
    access_task: Option<Task<()>>,
    revision: u64,
    active: bool,
    pub(super) store: AclStore,
    cluster: Entity<topic_picker::TopicPickerState>,
    /// `None` selects every Broker of the Cluster.
    broker: Entity<Picker<Option<String>>>,
    pub(super) users_search: Entity<InputState>,
    pub(super) policies_search: Entity<InputState>,
    form: Option<AclForm>,
    form_revision: u64,
    show_passwords: bool,
    unfinished: Option<UnfinishedWrite>,
    table: Entity<TableState<AclTable>>,
    _columns: [Subscription; 2],
    inventory_task: Option<Task<()>>,
    users_task: Option<Task<()>>,
    policies_task: Option<Task<()>>,
    mutation_task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
}
impl AclView {
    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let cluster = topic_picker::state(window, cx);
        let broker = picker(broker_choices(Vec::new()), &None, window, cx);
        let users_search =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Search users", window, cx)));
        let policies_search =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Search policy entries", window, cx)));
        let subscriptions = vec![
            cx.subscribe_in(&cluster, window, |view, _, event, window, cx| {
                let SelectEvent::Confirm(value) = event;
                view.choose_cluster(value.clone().unwrap_or_default(), window, cx);
            }),
            cx.subscribe_in(&broker, window, |view, _, event, window, cx| {
                let SelectEvent::Confirm(value) = event;
                let broker = value.clone().flatten();
                // The select also confirms the value that it already has.
                if view.store.draft_broker != broker {
                    view.store.draft_broker = broker;
                    view.draft_changed(window, cx);
                }
            }),
            cx.subscribe(&users_search, |view, input, event, cx| {
                view.search(AclTab::Users, &input, event, cx);
            }),
            cx.subscribe(&policies_search, |view, input, event, cx| {
                view.search(AclTab::Policies, &input, event, cx);
            }),
        ];
        let session_owner = services.current_session();
        let table = render::table(window, cx);
        Self {
            _columns: TableColumns::observe(&table, cx),
            table,
            services,
            session_owner,
            access_task: None,
            revision,
            active: false,
            store: AclStore::default(),
            cluster,
            broker,
            users_search,
            policies_search,
            form: None,
            form_revision: revision,
            show_passwords: false,
            unfinished: None,
            inventory_task: None,
            users_task: None,
            policies_task: None,
            mutation_task: None,
            _subscriptions: subscriptions,
        }
    }
    pub fn set_active(&mut self, active: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.active == active {
            return;
        }
        self.active = active;
        if active {
            self.load_inventory(window, cx);
        } else {
            self.leave(window, cx);
        }
    }
    pub fn leave(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.active = false;
        self.inventory_task = None;
        self.draft_changed(window, cx);
    }
    pub fn set_revision(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        if revision == self.revision {
            return;
        }
        self.revision = revision;
        self.inventory_task = None;
        self.store.inventory.clear();
        self.store.draft_cluster.clear();
        self.store.draft_broker = None;
        self.draft_changed(window, cx);
        self.unfinished = None;
        topic_picker::set_topics(&self.cluster, Vec::new(), window, cx);
        self.set_brokers(window, cx);
        if self.active {
            self.load_inventory(window, cx);
        }
    }
    fn close_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = None;
        self.show_passwords = false;
        self.store.clear_secrets();
        if let Some(form) = self.form.take() {
            form.clear(window, cx);
            window.close_all_dialogs(cx);
        }
        self.sync_table(cx);
    }
    fn draft_changed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = None;
        self.users_task = None;
        self.policies_task = None;
        self.close_form(window, cx);
        self.store.invalidate_scope();
        self.sync_table(cx);
    }
    fn choose_cluster(&mut self, cluster: String, window: &mut Window, cx: &mut Context<Self>) {
        // The select also confirms the value that it already has.
        if self.store.draft_cluster != cluster {
            self.store.draft_cluster = cluster;
            self.store.draft_broker = None;
            self.draft_changed(window, cx);
            self.set_brokers(window, cx);
        }
    }
    /// Offers the Brokers of the drafted Cluster and selects the drafted one.
    fn set_brokers(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let mut brokers = self
            .store
            .identities()
            .into_iter()
            .filter(|target| target.cluster == self.store.draft_cluster)
            .map(|target| target.broker_name)
            .collect::<Vec<_>>();
        brokers.sort();
        brokers.dedup();
        let selected = self
            .store
            .draft_broker
            .as_ref()
            .and_then(|broker| brokers.iter().position(|name| name == broker));
        self.broker.update(cx, |picker, cx| {
            picker.set_items(broker_choices(brokers), window, cx);
            let row = selected.map_or(0, |position| position + 1);
            picker.set_selected_index(Some(IndexPath::default().row(row)), window, cx);
        });
    }
    fn is_direct(&self) -> bool {
        self.services.connection_state().config.scope == ConnectionScope::NameServer
    }
    fn search(&mut self, tab: AclTab, input: &Entity<InputState>, event: &InputEvent, cx: &mut Context<Self>) {
        if matches!(event, InputEvent::Change) && self.store.tab == tab {
            self.store.search(&input.read(cx).value());
            self.sync_table(cx);
        }
    }
    fn sync_table(&mut self, cx: &mut Context<Self>) {
        let enabled = self.mutation_task.is_none();
        table_columns::update_rows(&self.table, cx, |table| {
            table.show(&self.store, self.show_passwords, enabled);
        });
        cx.notify();
    }
    fn reload_inventory(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.draft_changed(window, cx);
        self.load_inventory(window, cx);
    }
    fn load_inventory(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.active {
            return;
        }
        let Some(request) = self.store.inventory.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.inventory_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.broker_inventory(request.revision()).await;
            let _ = this.update_in(cx, |view, window, cx| {
                if view.store.inventory.finish(request, view.revision, result.map(Some)) {
                    view.show_inventory(window, cx);
                }
            });
        }));
        cx.notify();
    }
    /// Keeps the drafted scope while it still exists. The only Cluster needs no choice.
    fn show_inventory(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let identities = self.store.identities();
        let mut clusters = identities
            .iter()
            .map(|target| target.cluster.clone())
            .collect::<Vec<_>>();
        clusters.sort();
        clusters.dedup();
        if !clusters.contains(&self.store.draft_cluster) {
            self.store.draft_cluster = match clusters.as_slice() {
                [only] => only.clone(),
                _ => String::new(),
            };
        }
        if !identities.iter().any(|target| {
            target.cluster == self.store.draft_cluster && Some(&target.broker_name) == self.store.draft_broker.as_ref()
        }) {
            self.store.draft_broker = None;
        }
        topic_picker::set_topics(&self.cluster, clusters, window, cx);
        let cluster = self.store.draft_cluster.clone();
        self.cluster
            .update(cx, |picker, cx| picker.set_selected_value(&cluster, window, cx));
        self.set_brokers(window, cx);
        cx.notify();
    }
    fn confirm(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.close_form(window, cx);
        // The page says why a scope cannot be confirmed.
        if self.is_direct() && self.store.confirm().is_ok() {
            self.refresh(cx);
        }
        self.sync_table(cx);
    }
    fn change_tab(&mut self, tab: AclTab, window: &mut Window, cx: &mut Context<Self>) {
        if tab == self.store.tab {
            return;
        }
        self.close_form(window, cx);
        self.users_task = None;
        self.policies_task = None;
        self.store.change_tab(tab);
        self.table.update(cx, |table, cx| table.delegate_mut().set_tab(tab, cx));
        self.table.update(cx, |table, cx| table.refresh(cx));
        self.refresh(cx);
        self.sync_table(cx);
    }
    fn refresh(&mut self, cx: &mut Context<Self>) {
        if !self.active {
            return;
        }
        let Some(scope) = self.store.confirmed.clone() else {
            return;
        };
        let services = self.services.clone();
        match self.store.tab {
            AclTab::Users => {
                let Some(token) = self.store.users.begin(self.revision) else {
                    return;
                };
                let request = AclRequest {
                    revision: self.revision,
                    epoch: token.epoch(),
                    scope: scope.clone(),
                };
                self.users_task = Some(cx.spawn(async move |this, cx| {
                    let result = services.acl_users(request).await;
                    let _ = this.update(cx, |view, cx| {
                        if view.store.confirmed.as_ref() == Some(&scope)
                            && view.store.users.finish(token, view.revision, result.map(Some))
                        {
                            view.store.secrets_cleared = false;
                            view.store.rebuild();
                            view.sync_table(cx);
                        }
                    });
                }));
            }
            AclTab::Policies => {
                let Some(token) = self.store.policies.begin(self.revision) else {
                    return;
                };
                let request = AclRequest {
                    revision: self.revision,
                    epoch: token.epoch(),
                    scope: scope.clone(),
                };
                self.policies_task = Some(cx.spawn(async move |this, cx| {
                    let result = services.acl_policies(request).await;
                    let _ = this.update(cx, |view, cx| {
                        if view.store.confirmed.as_ref() == Some(&scope)
                            && view.store.policies.finish(token, view.revision, result.map(Some))
                        {
                            view.store.rebuild();
                            view.sync_table(cx);
                        }
                    });
                }));
            }
        }
        cx.notify();
    }
    /// Opens a row for a change. A record that cannot be written back opens for reading.
    fn open_row(&mut self, row: AclRow, deleting: bool, window: &mut Window, cx: &mut Context<Self>) {
        let mode = match (row.is_read_only(), deleting) {
            (true, _) => AclFormMode::View,
            (false, true) => AclFormMode::Delete,
            (false, false) => AclFormMode::Edit,
        };
        match row {
            AclRow::User(user) => self.open_user(Some(user), mode, window, cx),
            AclRow::Policy(entry) => self.open_policy(Some(entry), mode, window, cx),
        }
    }
    fn open_user(&mut self, user: Option<AclUser>, mode: AclFormMode, window: &mut Window, cx: &mut Context<Self>) {
        let Some(scope) = self.form_scope() else {
            return;
        };
        let form = cx.new(|cx| AclUserDialog::new(scope, user, mode, window, cx));
        self.show_form(AclForm::User(form.clone()), form, window, cx);
    }
    fn open_policy(
        &mut self,
        entry: Option<AclEntryRow>,
        mode: AclFormMode,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(scope) = self.form_scope() else {
            return;
        };
        let form = cx.new(|cx| AclPolicyDialog::new(scope, entry, mode, window, cx));
        self.show_form(AclForm::Policy(form.clone()), form, window, cx);
    }
    /// The scope that a new form freezes, while no other form or write is open.
    fn form_scope(&self) -> Option<AclScope> {
        if self.mutation_task.is_some() || self.form.is_some() {
            return None;
        }
        self.store.confirmed.clone()
    }
    fn show_form<F: CommandForm>(
        &mut self,
        form: AclForm,
        content: Entity<F>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.show_passwords = false;
        self.store.clear_secrets();
        self.form = Some(form);
        self.form_revision = self.revision;
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog, window, cx| {
            let submit_owner = owner.clone();
            let close_owner = owner.clone();
            form_dialog(
                acl_form::DIALOG,
                dialog,
                &content,
                move |_, window, cx| {
                    let _ = submit_owner.update(cx, |view, cx| view.submit(window, cx));
                },
                move |_, window, cx| {
                    let _ = close_owner.update(cx, |view, cx| {
                        view.show_passwords = false;
                        view.store.clear_secrets();
                        if let Some(form) = view.form.take() {
                            form.clear(window, cx);
                        }
                        view.sync_table(cx);
                    });
                },
                window,
                cx,
            )
        });
        self.sync_table(cx);
    }
    fn toggle_passwords(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.show_passwords {
            self.access_task = None;
            self.show_passwords = false;
            self.sync_table(cx);
            return;
        }
        self.access_task = Some(protected_action::run(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            window,
            cx,
            |view, _, cx| {
                view.show_passwords = true;
                view.sync_table(cx);
            },
        ));
    }
    fn copy(&mut self, value: String, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(protected_action::copy(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            value,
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
        let command = match form.prepare(cx) {
            Ok(command)
                if self.form_revision == self.revision && self.store.confirmed.as_ref() == Some(&command.scope) =>
            {
                command
            }
            Ok(_) => {
                form.update_attempt(cx, |attempt| attempt.fail(acl_form::SCOPE_CHANGED));
                return;
            }
            Err(error) => {
                form.update_attempt(cx, |attempt| attempt.fail(error));
                return;
            }
        };
        let revision = self.revision;
        let form_id = form.id();
        let subject = command.change.subject().to_owned();
        let created = matches!(
            command.change,
            AclChange::SaveUser { create: true, .. } | AclChange::SavePolicy { create: true, .. }
        );
        self.unfinished = None;
        form.clear(window, cx);
        form.update_attempt(cx, |attempt| attempt.start());
        let services = self.services.clone();
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.mutate_acl(revision, command).await;
            let _ = this.update_in(cx, |view, window, cx| {
                view.mutation_task = None;
                view.sync_table(cx);
                // The audit log keeps the result of a write in an earlier environment or session.
                if view.revision != revision {
                    return;
                }
                let open = view.form.as_ref().map(AclForm::id) == Some(form_id);
                match result {
                    Ok(result) => {
                        // Another scope only reads after it is confirmed, so this repeats the current one.
                        view.show_passwords = false;
                        view.refresh(cx);
                        if result.targets.iter().all(|target| target.state == AclWriteState::Applied) {
                            if open {
                                view.close_form(window, cx);
                            }
                            ToastHost::success("Every selected Broker confirmed the change.", window, cx);
                        } else {
                            if open {
                                form.update_attempt(cx, |attempt| attempt.finish(result.clone()));
                            }
                            view.unfinished = Some(UnfinishedWrite {
                                summary: Message::formatted(
                                    "Not every Broker confirmed the change of %{subject}. Check the records before you try again.",
                                    [("subject", subject)],
                                ),
                                result: Some(result),
                                created,
                            });
                        }
                    }
                    Err(error) => {
                        if open {
                            form.update_attempt(cx, |attempt| attempt.fail(error.summary()));
                        }
                        view.unfinished = Some(UnfinishedWrite {
                            summary: Message::with_messages(
                                "The change of %{subject} failed: %{reason}",
                                [
                                    ("subject", Message::raw(subject)),
                                    ("reason", Message::text(error.summary())),
                                ],
                            ),
                            result: None,
                            created,
                        });
                    }
                }
                cx.notify();
            });
        }));
        self.sync_table(cx);
    }
}

/// Every Broker of the Cluster comes first.
fn broker_choices(brokers: Vec<String>) -> Vec<crate::components::choice::Choice<Option<String>>> {
    let all = choice("All Brokers in the Cluster", None);
    let brokers = brokers
        .into_iter()
        .map(|name| choice(Message::raw(name.clone()), Some(name)));
    std::iter::once(all).chain(brokers).collect()
}

#[cfg(test)]
#[path = "acl_tests.rs"]
mod tests;
