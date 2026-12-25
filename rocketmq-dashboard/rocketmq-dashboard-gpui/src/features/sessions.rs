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

//! Persistent native session governance. The UI never receives session capabilities.

use gpui::{AppContext as _, Context, Entity, EventEmitter, Subscription, Task, Window};
use gpui_component::{
    WindowExt as _,
    input::{InputEvent, InputState},
    table::TableState,
};

use super::sessions_store::{SessionPageRequest, SessionsStore};
use crate::{
    components::{
        form_dialog::{form_dialog, single_line},
        table_columns::{self, TableColumns},
        toast::ToastHost,
    },
    i18n::{Message, placeholder},
    services::{AppServices, SessionState, sessions::validate_username},
    state::{RequestEpoch, UiError},
};

#[path = "sessions_form.rs"]
mod form;
#[path = "sessions_render.rs"]
mod render;

use form::RevokeDialog;
use render::SessionTable;

/// Navigation that the application root performs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SessionsIntent {
    OpenSecurity,
}

impl EventEmitter<SessionsIntent> for SessionsView {}

fn username_input(window: &mut Window, cx: &mut Context<InputState>) -> InputState {
    InputState::new(window, cx)
        .validate(single_line)
        .placeholder(placeholder("Complete username", window, cx))
}

pub(crate) struct SessionsView {
    services: AppServices,
    store: SessionsStore,
    username: Entity<InputState>,
    _username: Subscription,
    /// A filter that was not applied. The list still belongs to the earlier one.
    filter_error: Option<UiError>,
    table: Entity<TableState<SessionTable>>,
    _columns: [Subscription; 2],
    form: Option<Entity<RevokeDialog>>,
    active: bool,
    owner: Option<SessionState>,
    epoch: RequestEpoch,
    query_task: Option<Task<()>>,
    mutation_task: Option<Task<()>>,
}

impl SessionsView {
    pub fn new(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let username = cx.new(|cx| username_input(window, cx));
        let table = render::table(window, cx);
        Self {
            _columns: TableColumns::observe(&table, cx),
            _username: cx.subscribe_in(&username, window, |view, _, event, window, cx| match event {
                InputEvent::PressEnter { .. } if !view.store.loading => view.apply(window, cx),
                InputEvent::Change if view.filter_error.take().is_some() => cx.notify(),
                _ => {}
            }),
            services,
            store: SessionsStore::default(),
            username,
            filter_error: None,
            table,
            form: None,
            active: false,
            owner: None,
            epoch: RequestEpoch::initial(),
            query_task: None,
            mutation_task: None,
        }
    }

    pub fn set_active(&mut self, active: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.active == active {
            return;
        }
        self.active = active;
        if active {
            // A query that the operator left has no result.
            if self.store.page.is_none() {
                self.refresh(window, cx);
            }
        } else {
            self.query_task = None;
            self.store.loading = false;
            let _ = self.epoch.advance();
            self.close_form(window, cx);
            self.sync_table(cx);
        }
    }

    pub fn clear_context(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.query_task = None;
        self.mutation_task = None;
        let _ = self.epoch.advance();
        self.owner = None;
        self.store.clear();
        self.close_form(window, cx);
        self.filter_error = None;
        self.username
            .update(cx, |input, cx| *input = username_input(window, cx));
        self.sync_table(cx);
        cx.notify();
    }

    fn local_access_is_current(&self) -> bool {
        self.owner
            .as_ref()
            .is_some_and(|owner| owner.is_authenticated() && self.services.current_session().as_ref() == Some(owner))
    }

    /// Whether this Dashboard works without a sign-in, so that no session can be managed.
    fn is_login_off(&self) -> bool {
        self.services
            .current_session()
            .is_some_and(|session| !session.is_authenticated())
    }

    fn apply(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let username = self.username.read(cx).value().to_string();
        let username = (!username.is_empty()).then_some(username);
        self.filter_error = username
            .as_deref()
            .and_then(|username| validate_username(username).err());
        if self.filter_error.is_some() {
            cx.notify();
            return;
        }
        self.read(username, window, cx);
    }

    fn show_all(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.username.update(cx, |input, cx| input.set_value("", window, cx));
        self.apply(window, cx);
    }

    /// Reads the applied filter again from its first page. A changed input is not applied.
    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let username = self.store.applied.as_ref().and_then(|filter| filter.username.clone());
        self.read(username, window, cx);
    }

    fn read(&mut self, username: Option<String>, window: &mut Window, cx: &mut Context<Self>) {
        self.close_form(window, cx);
        if self.is_login_off() {
            self.store.clear();
            cx.notify();
            return;
        }
        let request = self.store.apply(username);
        self.query(request, window, cx);
    }

    fn turn_page(&mut self, forward: bool, window: &mut Window, cx: &mut Context<Self>) {
        let request = if forward {
            self.store.next()
        } else {
            self.store.previous()
        };
        if let Some(request) = request {
            self.query(request, window, cx);
        }
    }

    fn query(&mut self, request: SessionPageRequest, window: &mut Window, cx: &mut Context<Self>) {
        self.query_task = None;
        let Ok(epoch) = self.epoch.advance() else {
            return;
        };
        let owner = self.services.current_session();
        self.owner = owner.clone();
        self.store.loading = true;
        self.store.error = None;
        self.sync_table(cx);
        let services = self.services.clone();
        self.query_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = match request.cached.clone() {
                Some(page) => services.revalidate_session_page(page).await,
                None => services.query_sessions(request.query.clone()).await,
            };
            let _ = this.update_in(cx, |view, window, cx| {
                if !view.epoch.accepts(epoch) || !view.active {
                    return;
                }
                if view.services.current_session() != owner {
                    view.clear_context(window, cx);
                    return;
                }
                view.query_task = None;
                view.store.finish(request, result);
                view.sync_table(cx);
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn sync_table(&self, cx: &mut Context<Self>) {
        let enabled = !self.store.loading && self.mutation_task.is_none();
        table_columns::update_rows(&self.table, cx, |table| table.show(self.store.page.as_ref(), enabled));
    }

    fn open_revoke_all(&mut self, username: String, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() {
            return;
        }
        if !self.local_access_is_current() {
            self.clear_context(window, cx);
            return;
        }
        self.close_form(window, cx);
        let own = self.owner.as_ref().and_then(SessionState::username) == Some(username.as_str());
        let form = cx.new(|cx| RevokeDialog::new(username, own, window, cx));
        self.form = Some(form.clone());
        let form_id = form.entity_id();
        let confirmation = form.read(cx).confirmation.clone();
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog, window, cx| {
            let submit_owner = owner.clone();
            let close_owner = owner.clone();
            let closed_form = form.clone();
            form_dialog(
                form::DIALOG,
                dialog,
                &form,
                move |_, window, cx| {
                    let _ = submit_owner.update(cx, |view, cx| {
                        if view.form.as_ref().map(Entity::entity_id) == Some(form_id) {
                            view.submit_revoke(window, cx);
                        }
                    });
                },
                move |_, window, cx| {
                    closed_form.update(cx, |form, cx| form.clear(window, cx));
                    let _ = close_owner.update(cx, |view, cx| {
                        if view.form.as_ref().map(Entity::entity_id) == Some(form_id) {
                            view.form = None;
                            cx.notify();
                        }
                    });
                },
                window,
                cx,
            )
        });
        // The dialog took the focus.
        confirmation.update(cx, |input, cx| input.focus(window, cx));
        cx.notify();
    }

    fn submit_revoke(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() {
            return;
        }
        if !self.local_access_is_current() {
            self.clear_context(window, cx);
            return;
        }
        let Some(form) = self.form.clone() else {
            return;
        };
        let Some(request) = form.update(cx, RevokeDialog::start) else {
            return;
        };
        let form_id = form.entity_id();
        let services = self.services.clone();
        let owner = self.owner.clone();
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.revoke_all_sessions(request).await;
            let _ = this.update_in(cx, |view, window, cx| {
                view.mutation_task = None;
                if result.as_ref().is_ok_and(|outcome| outcome.current_ended)
                    || view.services.current_session() != owner
                {
                    view.clear_context(window, cx);
                    return;
                }
                let open = view.form.as_ref().map(Entity::entity_id) == Some(form_id);
                match result {
                    Ok(outcome) => {
                        ToastHost::success(
                            Message::formatted("Ended sessions: %{count}", [("count", outcome.revoked.to_string())]),
                            window,
                            cx,
                        );
                        if view.active {
                            // The rows of the other pages changed too.
                            view.refresh(window, cx);
                        } else {
                            view.store.clear();
                        }
                    }
                    Err(error) if open => form.update(cx, |form, cx| form.fail(error, cx)),
                    // The operator closed the form while the command ran.
                    Err(error) => ToastHost::error(error.summary(), window, cx),
                }
                view.sync_table(cx);
                cx.notify();
            });
        }));
        self.sync_table(cx);
        cx.notify();
    }

    fn close_form(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(form) = self.form.take() {
            form.update(cx, |form, cx| form.clear(window, cx));
            window.close_dialog(cx);
        }
    }
}

#[cfg(test)]
impl SessionsView {
    pub(crate) fn confirmation_input_for_test(&self, cx: &gpui::App) -> Option<Entity<InputState>> {
        self.form.as_ref().map(|form| form.read(cx).confirmation.clone())
    }
}

#[cfg(test)]
#[path = "sessions_tests.rs"]
mod tests;
