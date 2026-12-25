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

//! Real Message search, lazy inspector, and one explicitly confirmed consume attempt.

use crate::components::{
    figures::grouped,
    form_dialog::{CommandForm as _, form_dialog, single_line},
    table_columns::{self, OPEN, ResourceTable, TableColumns, text},
    trace_timeline::format_time,
};
use crate::i18n::{placeholder, tr};
use crate::{
    components::{
        detail_host::{self, DetailHost, DetailPage, DetailView},
        topic_picker,
    },
    features::dashboard_store::ResourceSlot,
    features::{
        message_detail::{MessageDetail, MessageDetailIntent, MessageLink},
        message_dialogs::{ConsumeOutcome, ConsumeState, MessageConsumeForm},
        messages_store::{MessageQueryRequest, MessageSearchMode, MessagesStore},
    },
    services::{AppServices, messages::MessageRequestScope},
    state::{Loadable, UiError, UiErrorCode},
};
use gpui::{
    App, AppContext as _, Context, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _,
    Subscription, Task, WeakEntity, Window, div, px,
};
use gpui_component::{
    Disableable as _, WindowExt as _,
    dialog::Dialog,
    input::{InputEvent, InputState},
    select::SelectEvent,
    table::{Column, TableDelegate, TableState},
};
use rocketmq_dashboard_common::{
    ConnectionScope, MessageIdentity, MessageMetadataRow, MessageSearchQuery, TopicInventory,
};

struct MessageTable {
    columns: TableColumns,
    rows: Vec<MessageMetadataRow>,
    loading: bool,
    owner: WeakEntity<MessagesView>,
}
impl MessageTable {
    fn cell_value(&self, row: usize, column: usize) -> Option<String> {
        let item = &self.rows[row];
        Some(match self.columns.column(column).key.as_ref() {
            "actions" => return None,
            "id" => item.identity.message_id.clone(),
            "stored" => format_time(item.store_timestamp),
            "queue" => format!("{} / {}", item.queue_id, grouped(item.queue_offset)),
            "tags" => item
                .tags
                .as_ref()
                .map_or_else(|| tr("None").into(), |value| value.display()),
            "keys" => item
                .keys
                .as_ref()
                .map_or_else(|| tr("None").into(), |value| value.display()),
            _ => String::new(),
        })
    }
}

impl ResourceTable for MessageTable {
    type Key = MessageIdentity;

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(|row| row.identity.clone())
    }
}

impl TableDelegate for MessageTable {
    fn columns_count(&self, _: &App) -> usize {
        self.columns.len()
    }
    fn rows_count(&self, _: &App) -> usize {
        self.rows.len()
    }
    fn column(&self, index: usize, _: &App) -> &Column {
        self.columns.column(index)
    }

    fn render_th(&mut self, index: usize, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        self.columns.header(index)
    }

    fn move_column(&mut self, from: usize, to: usize, _: &mut Window, _: &mut Context<TableState<Self>>) {
        self.columns.move_column(from, to);
    }
    fn loading(&self, _: &App) -> bool {
        self.loading
    }
    fn render_td(
        &mut self,
        row: usize,
        column: usize,
        _: &mut Window,
        _: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        if let Some(value) = self.cell_value(row, column) {
            if self.columns.key(column) == "id" {
                let owner = self.owner.clone();
                // Messages of one Broker differ only at the end of their IDs.
                let (start, end) = if self.columns.is_compact() { (8, 10) } else { (12, 12) };
                let shown = table_columns::short_id(&value, start, end);
                return table_columns::shortened(
                    ("message-copy-row", row),
                    shown,
                    value.into(),
                    move |value, window, cx| {
                        let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
                    },
                );
            }
            return self.columns.cell(column, value);
        }
        let owner = self.owner.clone();
        div()
            .child(
                table_columns::open_button(&self.columns, ("message-open-row", row))
                    .disabled(self.loading)
                    .debug_selector(move || format!("message-open-row-{row}"))
                    .on_click(move |_, window, cx| {
                        let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
                    }),
            )
            .into_any_element()
    }
    fn render_empty(&mut self, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        // The page explains an empty result.
        div()
    }
}

pub struct MessagesView {
    services: AppServices,
    revision: u64,
    pub(super) store: MessagesStore,
    mode: MessageSearchMode,
    topic: Entity<InputState>,
    topic_picker: Entity<topic_picker::TopicPickerState>,
    topic_candidates: ResourceSlot<TopicInventory>,
    topic_task: Option<Task<()>>,
    key: Entity<InputState>,
    message_id: Entity<InputState>,
    begin: Entity<InputState>,
    end: Entity<InputState>,
    page_size: Entity<InputState>,
    table: Entity<TableState<MessageTable>>,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    detail: Option<Entity<MessageDetail>>,
    detail_host: DetailHost,
    detail_subscription: Option<Subscription>,
    consume_form: Option<Entity<MessageConsumeForm>>,
    _subscriptions: Vec<Subscription>,
    query_task: Option<Task<()>>,
    // The receiver remains owned by this page when its inspector closes. P11 also owns admitted
    // execution and audit completion if sign-out destroys this page and drops the receiver.
    mutation_task: Option<Task<()>>,
    mutation_epoch: u64,
    /// State of the last direct consumption. It stays until the operator closes it.
    consumed: Option<(MessageIdentity, ConsumeOutcome)>,
    /// Messages that a client can have consumed without a known result.
    unknown_attempts: Vec<MessageIdentity>,
    /// Why the draft cannot be searched.
    draft_error: Option<UiError>,
}

impl EventEmitter<MessageLink> for MessagesView {}
impl DetailPage for MessagesView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, _: detail_host::DetailClose, window: &mut Window, cx: &mut Context<Self>) {
        self.clear_detail(window, cx);
        cx.notify();
    }
}

impl MessagesView {
    #[cfg(test)]
    pub(crate) fn search_is_idle(&self) -> bool {
        matches!(self.store.rows, Loadable::Idle)
    }
    #[cfg(test)]
    pub(crate) fn topic_input(&self) -> Entity<InputState> {
        self.topic.clone()
    }
    #[cfg(test)]
    pub(crate) fn detail_for_test(&self) -> Option<Entity<MessageDetail>> {
        self.detail.clone()
    }

    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let now = chrono::Utc::now();
        let input = |hint: Option<&'static str>, value: String, window: &mut Window, cx: &mut Context<Self>| {
            cx.new(|cx| {
                let input = InputState::new(window, cx).validate(single_line).default_value(value);
                match hint {
                    Some(hint) => input.placeholder(placeholder(hint, window, cx)),
                    None => input,
                }
            })
        };
        let empty = String::new;
        let topic_picker = topic_picker::state(window, cx);
        let topic = input(Some("Topic name"), empty(), window, cx);
        let key = input(Some("Message Key"), empty(), window, cx);
        let message_id = input(Some("Physical or producer Message ID"), empty(), window, cx);
        let begin = input(None, input_time(now - chrono::TimeDelta::hours(1)), window, cx);
        let end = input(None, input_time(now), window, cx);
        let page_size = input(None, "25".to_owned(), window, cx);
        let owner = cx.entity().downgrade();
        let table = cx.new(|cx| {
            TableState::new(
                MessageTable {
                    columns: TableColumns::new(
                        [
                            text("id", "Message ID", 310.),
                            text("stored", "Stored (UTC)", 180.),
                            text("queue", "Queue / Offset", 135.),
                            text("tags", "Tags", 80.),
                            text("keys", "Keys", 104.),
                            // The open action stays visible in the narrowest window.
                            text("actions", "Actions", 80.),
                        ],
                        cx,
                    )
                    .with_compact([
                        text("id", "Message ID", 220.),
                        text("stored", "Stored (UTC)", 180.),
                        OPEN,
                    ]),
                    rows: Vec::new(),
                    loading: false,
                    owner,
                },
                window,
                cx,
            )
            .col_selectable(false)
        });
        let mut subscriptions: Vec<Subscription> = [&topic, &key, &message_id, &begin, &end, &page_size]
            .into_iter()
            .map(|input| {
                cx.subscribe_in(input, window, |view, _, event, window, cx| match event {
                    InputEvent::Change => view.draft_changed(window, cx),
                    InputEvent::PressEnter { .. } if view.is_direct() => view.search(window, cx),
                    _ => {}
                })
            })
            .collect();
        subscriptions.extend(TableColumns::observe(&table, cx));
        subscriptions.push(cx.subscribe_in(&topic_picker, window, |view, _, event, window, cx| {
            if let SelectEvent::Confirm(Some(topic)) = event {
                view.topic
                    .update(cx, |input, cx| input.set_value(topic.clone(), window, cx));
                view.draft_changed(window, cx);
            }
        }));
        Self {
            session_owner: services.current_session(),
            access_task: None,
            services,
            revision,
            store: MessagesStore::default(),
            mode: MessageSearchMode::TopicRange,
            topic,
            topic_picker,
            topic_candidates: ResourceSlot::default(),
            topic_task: None,
            key,
            message_id,
            begin,
            end,
            page_size,
            table,
            detail: None,
            detail_host: DetailHost::default(),
            detail_subscription: None,
            consume_form: None,
            _subscriptions: subscriptions,
            query_task: None,
            mutation_task: None,
            mutation_epoch: 0,
            consumed: None,
            unknown_attempts: Vec::new(),
            draft_error: None,
        }
    }
    pub fn set_revision(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        if self.revision == revision {
            return;
        }
        self.revision = revision;
        self.clear_topics(window, cx);
        self.query_task = None;
        self.store.clear_context();
        self.close_sensitive(window, cx);
        self.consumed = None;
        self.unknown_attempts.clear();
        self.draft_error = None;
        for input in [&self.topic, &self.key, &self.message_id] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        self.sync_table(cx);
        cx.notify();
    }
    pub fn leave(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.clear_topics(window, cx);
        self.query_task = None;
        self.store.cancel_reads();
        self.close_sensitive(window, cx);
        self.sync_table(cx);
        cx.notify();
    }
    /// Fills in the Topic of the next search. The other fields keep their values.
    pub fn choose_topic(&mut self, topic: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.topic
            .update(cx, |input, cx| input.set_value(topic.to_owned(), window, cx));
        self.draft_changed(window, cx);
    }
    pub fn ensure_topics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.topic_candidates.state, Loadable::Idle) {
            self.load_topics(window, cx);
        }
    }
    fn clear_topics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.topic_task = None;
        self.topic_candidates.clear();
        topic_picker::set_topics(&self.topic_picker, Vec::new(), window, cx);
    }
    fn load_topics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.services.connection_state().config.scope != ConnectionScope::NameServer {
            return;
        }
        let Some(request) = self.topic_candidates.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.topic_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services
                .topic_inventory(crate::services::topics::TopicRequestScope {
                    revision: request.revision(),
                    epoch: request.epoch(),
                })
                .await
                .map(Some);
            let _ = this.update_in(cx, |view, window, cx| {
                if !view.topic_candidates.finish(request, view.revision, result) {
                    return;
                }
                let topics = view.topic_candidates.state.value().map_or_else(Vec::new, |inventory| {
                    inventory
                        .items
                        .iter()
                        .map(|item| item.identity.as_str().to_string())
                        .collect()
                });
                topic_picker::set_topics(&view.topic_picker, topics, window, cx);
                cx.notify();
            });
        }));
        cx.notify();
    }
    fn is_direct(&self) -> bool {
        self.services.connection_state().config.scope == ConnectionScope::NameServer
    }
    fn set_mode(&mut self, mode: MessageSearchMode, window: &mut Window, cx: &mut Context<Self>) {
        if self.mode != mode {
            self.mode = mode;
            self.draft_changed(window, cx);
        }
    }
    /// Fills in a time range that ends now. Nothing is searched yet.
    fn choose_range(&mut self, minutes: i64, window: &mut Window, cx: &mut Context<Self>) {
        let now = chrono::Utc::now();
        for (input, time) in [
            (&self.begin, now - chrono::TimeDelta::minutes(minutes)),
            (&self.end, now),
        ] {
            input.update(cx, |input, cx| input.set_value(input_time(time), window, cx));
        }
        self.draft_changed(window, cx);
    }
    fn draft_changed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.query_task = None;
        self.store.edit_draft();
        self.close_sensitive(window, cx);
        self.draft_error = None;
        self.sync_table(cx);
        cx.notify();
    }
    fn close_sensitive(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.detail_host.clear(window, cx);
        self.clear_detail(window, cx);
    }
    fn clear_detail(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(detail) = self.detail.take() {
            detail.update(cx, |detail, cx| detail.clear_sensitive(cx));
        }
        self.detail_subscription = None;
        if let Some(form) = self.consume_form.take() {
            form.update(cx, |form, cx| form.clear(window, cx));
            window.close_all_dialogs(cx);
        }
        self.store.selected = None;
    }
    fn draft_query(&self, cx: &Context<Self>) -> Result<MessageSearchQuery, UiError> {
        let topic = self.topic.read(cx).value().trim().to_string();
        let query = match self.mode {
            MessageSearchMode::TopicRange => MessageSearchQuery::TopicRange {
                topic,
                begin: parse_time(self.begin.read(cx).value().as_str())?,
                end: parse_time(self.end.read(cx).value().as_str())?,
                page: 1,
                page_size: self
                    .page_size
                    .read(cx)
                    .value()
                    .parse()
                    .map_err(|_| validation("Page size must be an integer from 1 to 50."))?,
            },
            MessageSearchMode::Key => MessageSearchQuery::Key {
                topic,
                key: self.key.read(cx).value().trim().to_string(),
            },
            MessageSearchMode::MessageId => MessageSearchQuery::MessageId {
                topic,
                message_id: self.message_id.read(cx).value().trim().to_string(),
            },
        };
        query.validate().map_err(crate::services::messages::validation_error)?;
        Ok(query)
    }
    fn search(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let query = match self.draft_query(cx) {
            Ok(query) => query,
            Err(error) => {
                self.draft_error = Some(error);
                cx.notify();
                return;
            }
        };
        self.close_sensitive(window, cx);
        if let Some(request) = self.store.apply(query, self.revision) {
            self.start_query(request, window, cx);
        }
    }
    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.close_sensitive(window, cx);
        if let Some(request) = self.store.begin(self.revision) {
            self.start_query(request, window, cx);
        }
    }
    fn page(&mut self, next: bool, window: &mut Window, cx: &mut Context<Self>) {
        let Some(query) = self.store.applied.as_ref() else {
            return;
        };
        let Some(number) = (if next {
            query.page().checked_add(1)
        } else {
            query.page().checked_sub(1)
        }) else {
            return;
        };
        let Ok(query) = query.with_page(number) else {
            return;
        };
        self.close_sensitive(window, cx);
        if let Some(request) = self.store.apply(query, self.revision) {
            self.start_query(request, window, cx);
        }
    }
    fn start_query(&mut self, request: MessageQueryRequest, window: &mut Window, cx: &mut Context<Self>) {
        let services = self.services.clone();
        self.draft_error = None;
        self.sync_table(cx);
        self.query_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.query_messages(request.scope, request.query.clone()).await;
            let _ = this.update_in(cx, |view, _, cx| {
                if view.store.finish(&request, view.revision, result) {
                    view.sync_table(cx);
                    cx.notify();
                }
            });
        }));
    }
    fn sync_table(&self, cx: &mut Context<Self>) {
        let rows = self.store.rows.value().map_or_else(Vec::new, |page| page.rows.clone());
        let loading = matches!(self.store.rows, Loadable::InitialLoading | Loadable::Refreshing(_));
        table_columns::update_rows(&self.table, cx, |table| {
            table.rows = rows;
            table.loading = loading;
        });
    }

    fn copy(&mut self, value: String, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(crate::components::protected_action::copy(
            self.services.clone(),
            self.session_owner.clone(),
            self.revision,
            value,
            window,
            cx,
        ));
    }
    fn open_row(&mut self, index: usize, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.store.rows, Loadable::InitialLoading | Loadable::Refreshing(_)) {
            return;
        }
        let Some(row) = self.store.rows.value().and_then(|page| page.rows.get(index)).cloned() else {
            return;
        };
        self.close_sensitive(window, cx);
        if self.store.select(&row.identity).is_none() {
            return;
        }
        table_columns::select(&self.table, &row.identity, cx);
        let detail = cx.new(|_| MessageDetail::new(self.services.clone(), self.revision, row));
        self.detail_subscription = Some(
            cx.subscribe_in(&detail, window, |view, _, event, window, cx| match event {
                MessageDetailIntent::Consume => view.open_consume(window, cx),
                MessageDetailIntent::Open(link) => cx.emit(link.clone()),
            }),
        );
        self.detail = Some(detail.clone());
        self.sync_consume_action(cx);
        detail_host::open(
            self,
            DetailView::new(|| tr("Message details").into(), px(680.), move |_, _| detail.clone()).filling(),
            window,
            cx,
        );
        cx.notify();
    }
    fn open_consume(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.consume_form.is_some() || self.mutation_task.is_some() {
            return;
        }
        let Some(row) = self.store.selected.as_ref() else {
            return;
        };
        // The dialog keeps the identity that the Broker verified. A later selection cannot change it.
        let identity = row.identity.clone();
        let state = self.services.connection_state();
        let unknown_before = self.unknown_attempts.contains(&identity);
        let form = cx.new(|cx| MessageConsumeForm::new(identity, state, unknown_before, window, cx));
        self.consume_form = Some(form.clone());
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog: Dialog, window, cx| {
            let submit = owner.clone();
            let close = owner.clone();
            let clear = form.clone();
            form_dialog(
                "message-consume",
                dialog,
                &form,
                move |_, window, cx| {
                    let _ = submit.update(cx, |view, cx| view.submit_consume(window, cx));
                },
                move |_, window, cx| {
                    clear.update(cx, |form, cx| form.clear(window, cx));
                    let _ = close.update(cx, |view, cx| {
                        view.consume_form = None;
                        cx.notify();
                    });
                },
                window,
                cx,
            )
        });
        cx.notify();
    }
    /// A running attempt blocks another one, also for a message that is opened later.
    fn sync_consume_action(&self, cx: &mut Context<Self>) {
        let reason = self
            .mutation_task
            .is_some()
            .then_some("Another direct consumption is still running.");
        if let Some(detail) = &self.detail {
            detail.update(cx, |detail, cx| detail.set_consume_disabled(reason, cx));
        }
    }
    fn submit_consume(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() {
            return;
        }
        let Some(form) = self.consume_form.clone() else {
            return;
        };
        if form.read(cx).is_submitted() {
            return;
        }
        let command = match form.read(cx).command(cx) {
            Ok(command) => command,
            Err(error) => {
                form.update(cx, |form, cx| form.reject(&error, cx));
                return;
            }
        };
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        let scope = MessageRequestScope {
            revision: self.revision,
            epoch: self.mutation_epoch,
        };
        form.update(cx, |form, cx| form.submitted(cx));
        let identity = command.identity.clone();
        self.consumed = Some((identity.clone(), ConsumeOutcome::running()));
        let services = self.services.clone();
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let outcome = ConsumeOutcome::new(&services.consume_message(scope, command).await);
            let _ = this.update_in(cx, |view, _, cx| {
                view.mutation_task = None;
                view.sync_consume_action(cx);
                cx.notify();
                if view.revision != scope.revision {
                    return;
                }
                if outcome.state == ConsumeState::Unknown && !view.unknown_attempts.contains(&identity) {
                    view.unknown_attempts.push(identity.clone());
                }
                view.consumed = Some((identity, outcome.clone()));
                form.update(cx, |form, cx| form.finish(outcome, cx));
            });
        }));
        self.sync_consume_action(cx);
        cx.notify();
    }
}

fn validation(summary: &'static str) -> UiError {
    UiError::new(summary, UiErrorCode::Validation, false)
}
/// Writes a time the way the inputs read it.
pub(super) fn input_time(time: chrono::DateTime<chrono::Utc>) -> String {
    time.format("%Y-%m-%d %H:%M:%S").to_string()
}
pub(super) fn parse_time(value: &str) -> Result<i64, UiError> {
    chrono::NaiveDateTime::parse_from_str(value.trim(), "%Y-%m-%d %H:%M:%S")
        .map(|time| time.and_utc().timestamp_millis())
        .map_err(|_| validation("Use YYYY-MM-DD HH:MM:SS for UTC timestamps."))
}
#[path = "messages_render.rs"]
mod render;

#[cfg(test)]
#[path = "messages_tests.rs"]
mod tests;
