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

//! Read-only local Audit filters, stable pages and bounded record details.

use gpui::{AppContext as _, Context, Entity, Subscription, Task, Window, px};
use gpui_component::{
    input::{InputEvent, InputState},
    select::SelectEvent,
    table::TableState,
};
use rocketmq_dashboard_common::{AuditAction, AuditFilter, AuditOutcome, AuditQuery, EnvironmentId, OperationActor};

use super::{
    audit_detail::{AuditDetail, AuditRecord},
    audit_presentation::{ACTIONS, OUTCOMES, action_key, outcome_key, timestamp},
    audit_query_store::AuditQueryStore,
};
use crate::{
    components::{
        choice::{Choice, Picker, choice, picker},
        detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
        form_dialog::single_line,
        table_columns::{self, TableColumns},
    },
    i18n::{placeholder, tr},
    services::{AppServices, audit::AuditReadAccess},
    state::{RequestEpoch, UiError, UiErrorCode},
};

#[path = "audit_render.rs"]
mod render;
use render::AuditTable;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ActorKind {
    Any,
    Desktop,
    System,
    Operator,
}

pub(crate) struct AuditView {
    services: AppServices,
    store: AuditQueryStore,
    start: Entity<InputState>,
    end: Entity<InputState>,
    username: Entity<InputState>,
    action: Entity<Picker<Option<AuditAction>>>,
    outcome: Entity<Picker<Option<AuditOutcome>>>,
    actor: Entity<Picker<ActorKind>>,
    environment: Entity<Picker<Option<EnvironmentId>>>,
    draft_changed: bool,
    /// The last 24 hours as they were last entered. A refresh moves this range to the present.
    recent: (u64, u64),
    validation: Option<UiError>,
    active: bool,
    epoch: RequestEpoch,
    query_task: Option<Task<()>>,
    detail_access_task: Option<Task<()>>,
    session_owner: Option<crate::services::SessionState>,
    read_access: Option<AuditReadAccess>,
    #[cfg(test)]
    query_gate: Option<(tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>)>,
    detail: Option<Entity<AuditDetail>>,
    detail_host: DetailHost,
    table: Entity<TableState<AuditTable>>,
    /// The panel shows the operations without a result in place of the records.
    pending_shown: bool,
    _subscriptions: Vec<Subscription>,
}

impl DetailPage for AuditView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, _: DetailClose, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(detail) = self.detail.take() {
            detail.update(cx, |detail, cx| {
                detail.record = None;
                cx.notify();
            });
        }
        cx.notify();
    }
}

impl AuditView {
    pub fn new(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let recent = recent_range(now());
        let time = |value: u64, window: &mut Window, cx: &mut Context<Self>| {
            cx.new(|cx| {
                InputState::new(window, cx)
                    .validate(single_line)
                    .default_value(input_time(value))
            })
        };
        let start = time(recent.0, window, cx);
        let end = time(recent.1, window, cx);
        let username = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(single_line)
                .placeholder(placeholder("Exact username", window, cx))
        });
        let mut actions = vec![choice("Any action", None)];
        actions.extend(
            ACTIONS
                .into_iter()
                .map(|action| choice(action_key(action), Some(action))),
        );
        let action = picker(actions, &None, window, cx);
        let mut outcomes = vec![choice("Any outcome", None)];
        outcomes.extend(
            OUTCOMES
                .into_iter()
                .map(|outcome| choice(outcome_key(outcome), Some(outcome))),
        );
        let outcome = picker(outcomes, &None, window, cx);
        let actor = picker(
            vec![
                choice("Any actor", ActorKind::Any),
                choice("Local desktop", ActorKind::Desktop),
                choice("System", ActorKind::System),
                choice("Local operator", ActorKind::Operator),
            ],
            &ActorKind::Any,
            window,
            cx,
        );
        let (environments, selected) = environment_choices(&services);
        let environment = picker(environments, &selected, window, cx);
        let mut subscriptions = [&start, &end, &username]
            .into_iter()
            .map(|input| {
                cx.subscribe_in(input, window, |view, _, event, window, cx| {
                    if matches!(event, InputEvent::Change) {
                        view.edit_draft(cx);
                    }
                    if matches!(event, InputEvent::PressEnter { .. }) {
                        view.apply(window, cx);
                    }
                })
            })
            .collect::<Vec<_>>();
        subscriptions.push(cx.subscribe_in(
            &action,
            window,
            |view, _, _: &SelectEvent<Vec<Choice<Option<AuditAction>>>>, _, cx| view.edit_draft(cx),
        ));
        subscriptions.push(cx.subscribe_in(
            &outcome,
            window,
            |view, _, _: &SelectEvent<Vec<Choice<Option<AuditOutcome>>>>, _, cx| view.edit_draft(cx),
        ));
        subscriptions.push(cx.subscribe_in(
            &actor,
            window,
            |view, _, _: &SelectEvent<Vec<Choice<ActorKind>>>, _, cx| view.edit_draft(cx),
        ));
        subscriptions.push(cx.subscribe_in(
            &environment,
            window,
            |view, _, _: &SelectEvent<Vec<Choice<Option<EnvironmentId>>>>, _, cx| view.edit_draft(cx),
        ));
        let table = render::table(window, cx);
        subscriptions.extend(TableColumns::observe(&table, cx));
        Self {
            table,
            pending_shown: false,
            detail_host: DetailHost::default(),
            services,
            store: AuditQueryStore::default(),
            start,
            end,
            username,
            action,
            outcome,
            actor,
            environment,
            draft_changed: false,
            recent,
            validation: None,
            active: false,
            epoch: RequestEpoch::initial(),
            query_task: None,
            detail_access_task: None,
            session_owner: None,
            read_access: None,
            #[cfg(test)]
            query_gate: None,
            detail: None,
            _subscriptions: subscriptions,
        }
    }

    pub fn set_active(&mut self, active: bool, window: &mut Window, cx: &mut Context<Self>) {
        if self.active == active {
            return;
        }
        self.active = active;
        if active && self.store.applied.is_none() {
            self.set_recent_times(window, cx);
            let (items, selected) = environment_choices(&self.services);
            self.environment.update(cx, |picker, cx| {
                picker.set_items(items, window, cx);
                picker.set_selected_value(&selected, window, cx);
            });
            self.apply(window, cx);
        }
        if !active {
            self.close_detail(window, cx);
        }
    }

    pub fn clear_context(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.clear_records(window, cx);
        self.validation = None;
        self.active = false;
        self.reset_inputs(window, cx);
        cx.notify();
    }

    fn clear_records(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.session_owner = None;
        self.query_task = None;
        let _ = self.epoch.advance();
        self.store.clear();
        self.read_access = None;
        self.pending_shown = false;
        self.close_detail(window, cx);
        self.sync_table(cx);
    }

    /// Shows the operations of the last 31 days that have no result, in every environment.
    pub fn show_unconfirmed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.reset_inputs(window, cx);
        self.environment
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        let (_, end) = recent_range(now());
        self.set_times((end.saturating_sub(AuditFilter::MAX_WINDOW_MS), end), window, cx);
        self.apply(window, cx);
        self.pending_shown = true;
        self.sync_table(cx);
    }

    fn read_access(&mut self, window: &mut Window, cx: &mut Context<Self>) -> Option<AuditReadAccess> {
        let live = self.services.audit_read_access();
        let changed = self
            .read_access
            .as_ref()
            .is_some_and(|previous| !live.as_ref().is_ok_and(|current| current == previous));
        match live {
            Ok(access) if !changed => Some(access),
            result => {
                if self.read_access.is_some() || self.store.applied.is_some() || self.query_task.is_some() {
                    self.clear_records(window, cx);
                }
                self.store.error = Some(result.err().unwrap_or_else(|| {
                    UiError::new(
                        "Local audit access changed. Apply the query again for the current session.",
                        UiErrorCode::Authentication,
                        false,
                    )
                }));
                None
            }
        }
    }

    fn reset_inputs(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.set_recent_times(window, cx);
        self.username.update(cx, |input, cx| input.set_value("", window, cx));
        self.action
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.outcome
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.actor
            .update(cx, |picker, cx| picker.set_selected_value(&ActorKind::Any, window, cx));
        let (items, selected) = environment_choices(&self.services);
        self.environment.update(cx, |picker, cx| {
            picker.set_items(items, window, cx);
            picker.set_selected_value(&selected, window, cx);
        });
        self.draft_changed = false;
    }

    fn set_recent_times(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.recent = recent_range(now());
        self.set_times(self.recent, window, cx);
    }

    fn set_times(&self, (start, end): (u64, u64), window: &mut Window, cx: &mut Context<Self>) {
        for (input, time) in [(&self.start, start), (&self.end, end)] {
            input.update(cx, |input, cx| input.set_value(input_time(time), window, cx));
        }
    }

    fn draft_times(&self, cx: &Context<Self>) -> Result<(u64, u64), UiError> {
        Ok((
            parse_time(self.start.read(cx).value().as_str())?,
            parse_time(self.end.read(cx).value().as_str())?,
        ))
    }

    fn edit_draft(&mut self, cx: &mut Context<Self>) {
        self.draft_changed = self
            .draft(cx)
            .map_or(true, |filter| self.store.applied.as_ref() != Some(&filter));
        self.validation = None;
        cx.notify();
    }

    fn draft(&self, cx: &Context<Self>) -> Result<AuditFilter, UiError> {
        let actor = match self.actor.read(cx).selected_value().copied().unwrap_or(ActorKind::Any) {
            ActorKind::Any => None,
            ActorKind::Desktop => Some(OperationActor::LocalDesktop),
            ActorKind::System => Some(OperationActor::System),
            ActorKind::Operator => {
                let username = self.username.read(cx).value().trim().to_owned();
                if username.is_empty() || username.len() > 512 || username.chars().any(char::is_control) {
                    return Err(validation("Enter an exact local operator username (1–512 characters)."));
                }
                Some(OperationActor::LocalOperator { username })
            }
        };
        let (start_epoch_ms, end_epoch_ms) = self.draft_times(cx)?;
        let filter = AuditFilter {
            start_epoch_ms,
            end_epoch_ms,
            actor,
            action: self.action.read(cx).selected_value().copied().flatten(),
            outcome: self.outcome.read(cx).selected_value().copied().flatten(),
            environment_id: self.environment.read(cx).selected_value().cloned().flatten(),
        };
        filter
            .validate()
            .map_err(|_| validation("Choose a nonempty UTC window no longer than 31 days; the end is exclusive."))?;
        Ok(filter)
    }

    fn apply(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.read_access(window, cx).is_none() {
            cx.notify();
            return;
        }
        match self.draft(cx) {
            Ok(filter) => {
                self.validation = None;
                self.draft_changed = false;
                self.close_detail(window, cx);
                let query = self.store.apply(filter);
                self.query(query, window, cx);
            }
            Err(error) => {
                self.validation = Some(error);
                cx.notify();
            }
        }
    }

    /// Repeats the applied query. The last 24 hours then end now.
    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let shown = self.recent;
        if let Some(applied) = &mut self.store.applied
            && (applied.start_epoch_ms, applied.end_epoch_ms) == shown
        {
            let next = recent_range(now());
            (applied.start_epoch_ms, applied.end_epoch_ms) = next;
            self.recent = next;
            if self.draft_times(cx).is_ok_and(|draft| draft == shown) {
                self.set_times(next, window, cx);
            }
        }
        self.restart(window, cx);
    }

    fn restart(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.read_access(window, cx).is_none() {
            cx.notify();
            return;
        }
        if let Some(filter) = self.store.applied.clone() {
            self.close_detail(window, cx);
            let query = self.store.apply(filter);
            self.query(query, window, cx);
        }
    }

    fn next(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.read_access(window, cx).is_none() {
            cx.notify();
            return;
        }
        self.close_detail(window, cx);
        if self.store.page_index + 1 < self.store.pages.len() {
            self.store.page_index += 1;
            self.sync_table(cx);
            cx.notify();
        } else if let Some(query) = self.store.next() {
            self.query(query, window, cx);
        }
    }

    fn previous(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.read_access(window, cx).is_some() {
            self.close_detail(window, cx);
            self.store.page_index = self.store.page_index.saturating_sub(1);
            self.sync_table(cx);
        }
        cx.notify();
    }

    fn query(&mut self, query: AuditQuery, window: &mut Window, cx: &mut Context<Self>) {
        let Some(access) = self.read_access(window, cx) else {
            cx.notify();
            return;
        };
        self.read_access = Some(access.clone());
        self.session_owner = self.services.current_session();
        self.query_task = None;
        let Ok(epoch) = self.epoch.advance() else {
            return;
        };
        self.store.loading = true;
        self.store.error = None;
        self.sync_table(cx);
        let services = self.services.clone();
        #[cfg(test)]
        let gate = self.query_gate.take();
        self.query_task = Some(cx.spawn_in(window, async move |this, cx| {
            // The entity owns the waiter; the existing runtime owns these authoritative reads.
            let result = match services.query_audit(query.clone()).await {
                Ok(page) => services.audit_pending().await.map(|pending| (page, pending)),
                Err(error) => Err(error),
            };
            #[cfg(test)]
            if let Some((started, release)) = gate {
                let _ = started.send(());
                let _ = release.await;
            }
            let _ = this.update_in(cx, |view, window, cx| {
                if !view.epoch.accepts(epoch) {
                    return;
                }
                if !view.read_access(window, cx).is_some_and(|current| current == access) {
                    cx.notify();
                    return;
                }
                view.query_task = None;
                if result
                    .as_ref()
                    .is_err_and(|error| error.code() == UiErrorCode::Authentication)
                {
                    view.store.clear();
                    view.close_detail(window, cx);
                }
                view.store.finish(&query, result);
                view.sync_table(cx);
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn close_detail(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.detail_access_task = None;
        detail_host::close(self, DetailClose::Superseded, window, cx);
    }

    fn open_row(&mut self, row: usize, window: &mut Window, cx: &mut Context<Self>) {
        if self.read_access(window, cx).is_none() {
            cx.notify();
            return;
        }
        let Some(record) = self.table.read(cx).delegate().record(row).cloned() else {
            return;
        };
        let epoch = self.epoch;
        self.detail_access_task = Some(crate::components::protected_action::run(
            self.services.clone(),
            self.session_owner.clone(),
            self.services.connection_state().config.revision,
            window,
            cx,
            move |view, window, cx| view.open_authorized_detail(record, epoch, window, cx),
        ));
    }

    fn open_authorized_detail(
        &mut self,
        record: AuditRecord,
        epoch: RequestEpoch,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(access) = self.read_access(window, cx) else {
            cx.notify();
            return;
        };
        if !self.epoch.accepts(epoch) || self.read_access.is_none() {
            return;
        }
        // This runs inside the access task, which `close_detail` would drop.
        detail_host::close(self, DetailClose::Superseded, window, cx);
        table_columns::select(&self.table, &record.key(), cx);
        let title = action_key(record.operation().action);
        let detail = cx.new(|_| AuditDetail::new(record, self.services.clone(), access));
        self.detail = Some(detail.clone());
        detail_host::open(
            self,
            DetailView::new(move || tr(title).into(), px(600.), move |_, _| detail.clone()).filling(),
            window,
            cx,
        );
    }
}

#[cfg(test)]
impl AuditView {
    pub(crate) fn hold_next_query(&mut self) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
        let (started, observed) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        self.query_gate = Some((started, wait));
        (observed, release)
    }
    pub(crate) fn retained_record_count(&self) -> usize {
        self.store.pages.iter().map(|page| page.events.len()).sum::<usize>() + self.store.pending.len()
    }
    pub(crate) fn has_detail(&self) -> bool {
        self.detail.is_some()
    }
}

#[cfg(test)]
#[path = "audit_tests.rs"]
pub(crate) mod tests;

fn environment_choices(services: &AppServices) -> (Vec<Choice<Option<EnvironmentId>>>, Option<EnvironmentId>) {
    let mut items = vec![choice("All environments", None)];
    let active = services.connection_state().environments.map(|catalog| {
        items.extend(
            catalog
                .profiles
                .into_iter()
                .map(|profile| choice(profile.name, Some(profile.id))),
        );
        catalog.active_id
    });
    (items, active)
}
fn now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}
/// The last 24 hours up to the end of this second, so that the entered times need no fractions.
fn recent_range(now_epoch_ms: u64) -> (u64, u64) {
    const DAY_MS: u64 = 24 * 60 * 60 * 1_000;
    let end = (now_epoch_ms / 1_000 + 1) * 1_000;
    (end.saturating_sub(DAY_MS), end)
}
fn input_time(value: u64) -> String {
    let time = timestamp(value);
    let time = time.trim_end_matches(" UTC");
    time.strip_suffix(".000").unwrap_or(time).to_owned()
}
fn validation(summary: &'static str) -> UiError {
    UiError::new(summary, UiErrorCode::Validation, false)
}
fn parse_time(value: &str) -> Result<u64, UiError> {
    chrono::NaiveDateTime::parse_from_str(value.trim(), "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .and_then(|time| u64::try_from(time.and_utc().timestamp_millis()).ok())
        .ok_or_else(|| validation("Use YYYY-MM-DD HH:MM:SS[.mmm] for UTC times on or after 1970-01-01."))
}
