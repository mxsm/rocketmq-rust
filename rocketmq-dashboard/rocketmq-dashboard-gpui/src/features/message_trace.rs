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

//! Candidate discovery and real Trace observations in a native read-only workspace.

use crate::{
    components::{
        focus_button::focus_button,
        form_dialog::single_line,
        table_columns::{self, ResourceTable, TableColumns, text},
        topic_picker,
        trace_timeline::format_time,
    },
    features::{
        dashboard_store::ResourceSlot,
        message_trace_store::{MessageTraceStore, TraceRequest},
        messages_store::MessageQueryRequest,
    },
    i18n::{placeholder, tr},
    services::{AppServices, topics::TopicRequestScope},
    state::{Loadable, UiError, UiErrorCode},
};
use gpui::{
    App, AppContext as _, Context, Entity, InteractiveElement as _, IntoElement, ParentElement as _, Subscription,
    Task, WeakEntity, Window, div,
};
use gpui_component::{
    IconName, Sizable as _,
    button::ButtonVariants as _,
    input::{InputEvent, InputState},
    select::SelectEvent,
    table::{Column, TableDelegate, TableState},
};
use rocketmq_dashboard_common::{
    ConnectionScope, DEFAULT_TRACE_TOPIC, MessageMetadataRow, MessageSearchQuery, TopicIdentity, TopicInventory,
};

#[derive(Clone, Copy, PartialEq, Eq, Default)]
enum CandidateMode {
    #[default]
    MessageId,
    Key,
}

struct CandidateTable {
    columns: TableColumns,
    rows: Vec<MessageMetadataRow>,
    owner: WeakEntity<MessageTraceView>,
}
impl ResourceTable for CandidateTable {
    type Key = rocketmq_dashboard_common::MessageIdentity;

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(|row| row.identity.clone())
    }
}

impl TableDelegate for CandidateTable {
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
    fn render_td(
        &mut self,
        row: usize,
        column: usize,
        _: &mut Window,
        _: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let item = &self.rows[row];
        let value = match self.columns.key(column) {
            "id" => {
                let owner = self.owner.clone();
                let id = item.identity.message_id.clone();
                let (start, end) = if self.columns.is_compact() { (8, 10) } else { (12, 12) };
                return table_columns::shortened(
                    ("trace-copy-row", row),
                    table_columns::short_id(&id, start, end),
                    id.into(),
                    move |value, window, cx| {
                        let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
                    },
                );
            }
            "stored" => format_time(item.store_timestamp),
            "keys" => item
                .keys
                .as_ref()
                .map_or_else(|| tr("None").into(), |key| key.display()),
            _ => {
                let owner = self.owner.clone();
                let button = focus_button(("trace-select-row", row)).small();
                let button = if self.columns.is_compact() {
                    button.icon(IconName::ChevronRight).ghost().tooltip(tr("Load Trace"))
                } else {
                    button.label(tr("Load Trace")).outline()
                };
                return div()
                    .child(
                        button
                            .debug_selector(move || format!("trace-select-row-{row}"))
                            .on_click(move |_, window, cx| {
                                let _ = owner.update(cx, |view, cx| view.select(row, window, cx));
                            }),
                    )
                    .into_any_element();
            }
        };
        self.columns.cell(column, value)
    }
    fn render_empty(&mut self, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        // The page explains an empty result.
        div()
    }
}

pub(crate) struct MessageTraceView {
    services: AppServices,
    revision: u64,
    store: MessageTraceStore,
    mode: CandidateMode,
    topic: Entity<InputState>,
    identifier: Entity<InputState>,
    trace_topic: Entity<InputState>,
    topic_picker: Entity<topic_picker::TopicPickerState>,
    topics: ResourceSlot<TopicInventory>,
    table: Entity<TableState<CandidateTable>>,
    candidate_task: Option<Task<()>>,
    trace_task: Option<Task<()>>,
    topic_task: Option<Task<()>>,
    access_task: Option<Task<()>>,
    _subscriptions: Vec<Subscription>,
    validation: Option<UiError>,
}

impl MessageTraceView {
    #[cfg(test)]
    pub(crate) fn query_is_idle(&self) -> bool {
        matches!(self.store.candidates.rows, Loadable::Idle) && matches!(self.store.trace.state, Loadable::Idle)
    }
    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let mut input = |hint| {
            cx.new(|cx| {
                InputState::new(window, cx)
                    .validate(single_line)
                    .placeholder(placeholder(hint, window, cx))
            })
        };
        let topic = input("Topic name");
        let identifier = input("Message ID or Key");
        let trace_topic = input("Trace Topic");
        trace_topic.update(cx, |input, cx| input.set_value(DEFAULT_TRACE_TOPIC, window, cx));
        let topic_picker = topic_picker::state(window, cx);
        let owner = cx.entity().downgrade();
        let table = cx.new(|cx| {
            TableState::new(
                CandidateTable {
                    columns: TableColumns::new(
                        [
                            text("id", "Message ID", 300.),
                            text("stored", "Stored (UTC)", 176.),
                            text("keys", "Keys", 180.),
                            text("select", "Actions", 140.),
                        ],
                        cx,
                    )
                    .with_compact([
                        text("id", "Message ID", 230.),
                        text("stored", "Stored (UTC)", 176.),
                        text("select", "", 44.),
                    ]),
                    rows: Vec::new(),
                    owner,
                },
                window,
                cx,
            )
            .col_selectable(false)
        });
        let mut subscriptions = [&topic, &identifier]
            .into_iter()
            .map(|input| {
                cx.subscribe_in(input, window, |view, _, event, window, cx| match event {
                    InputEvent::Change => view.invalidate_candidates(cx),
                    InputEvent::PressEnter { .. } => view.find(window, cx),
                    _ => {}
                })
            })
            .collect::<Vec<_>>();
        subscriptions.extend(TableColumns::observe(&table, cx));
        subscriptions.push(
            cx.subscribe_in(&trace_topic, window, |view, _, event, window, cx| match event {
                InputEvent::Change => {
                    view.trace_task = None;
                    view.store.trace.clear();
                    view.validation = None;
                    cx.notify();
                }
                // The candidates do not depend on the Trace Topic.
                InputEvent::PressEnter { .. } if view.store.candidates.selected.is_some() => {
                    view.reload_trace(window, cx)
                }
                InputEvent::PressEnter { .. } => view.find(window, cx),
                _ => {}
            }),
        );
        subscriptions.push(cx.subscribe_in(&topic_picker, window, |view, _, event, window, cx| {
            if let SelectEvent::Confirm(Some(topic)) = event {
                view.topic
                    .update(cx, |input, cx| input.set_value(topic.clone(), window, cx));
                view.invalidate_candidates(cx);
            }
        }));
        Self {
            services,
            revision,
            store: MessageTraceStore::default(),
            mode: CandidateMode::MessageId,
            topic,
            identifier,
            trace_topic,
            topic_picker,
            topics: ResourceSlot::default(),
            table,
            candidate_task: None,
            trace_task: None,
            topic_task: None,
            access_task: None,
            _subscriptions: subscriptions,
            validation: None,
        }
    }
    pub fn set_revision(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        if self.revision == revision {
            return;
        }
        self.revision = revision;
        self.clear_context(window, cx);
    }

    pub(crate) fn clear_context(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.leave(window, cx);
        self.store.clear_context();
        for input in [&self.topic, &self.identifier] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        self.trace_topic
            .update(cx, |input, cx| input.set_value(DEFAULT_TRACE_TOPIC, window, cx));
        self.validation = None;
        self.sync_table(cx);
        cx.notify();
    }
    pub fn leave(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.candidate_task = None;
        self.trace_task = None;
        self.topic_task = None;
        self.access_task = None;
        self.store.leave();
        self.topics.clear();
        topic_picker::set_topics(&self.topic_picker, Vec::new(), window, cx);
        self.sync_table(cx);
        cx.notify();
    }
    pub fn ensure_topics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.topics.state, Loadable::Idle) {
            self.load_topics(window, cx)
        }
    }
    fn load_topics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.is_direct() {
            return;
        }
        let Some(request) = self.topics.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.topic_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services
                .topic_inventory(TopicRequestScope {
                    revision: request.revision(),
                    epoch: request.epoch(),
                })
                .await
                .map(Some);
            let _ = this.update_in(cx, |view, window, cx| {
                if !view.topics.finish(request, view.revision, result) {
                    return;
                }
                let topics = view.topics.state.value().map_or_else(Vec::new, |inventory| {
                    inventory
                        .items
                        .iter()
                        .map(|item| item.identity.as_str().to_owned())
                        .collect()
                });
                topic_picker::set_topics(&view.topic_picker, topics, window, cx);
                cx.notify();
            });
        }));
        cx.notify();
    }
    fn invalidate_candidates(&mut self, cx: &mut Context<Self>) {
        self.candidate_task = None;
        self.trace_task = None;
        self.store.edit_candidates();
        self.validation = None;
        self.sync_table(cx);
        cx.notify();
    }
    fn query(&self, cx: &Context<Self>) -> Result<MessageSearchQuery, UiError> {
        let topic = self.topic.read(cx).value().trim().to_owned();
        let identifier = self.identifier.read(cx).value().trim().to_owned();
        let query = match self.mode {
            CandidateMode::MessageId => MessageSearchQuery::MessageId {
                topic,
                message_id: identifier,
            },
            CandidateMode::Key => MessageSearchQuery::Key { topic, key: identifier },
        };
        query.validate().map_err(crate::services::messages::validation_error)?;
        TopicIdentity::parse(self.trace_topic.read(cx).value().trim())
            .map_err(|_| UiError::new("A valid Trace Topic is required.", UiErrorCode::Validation, false))?;
        Ok(query)
    }
    fn is_direct(&self) -> bool {
        self.services.connection_state().config.scope == ConnectionScope::NameServer
    }
    fn set_mode(&mut self, mode: CandidateMode, cx: &mut Context<Self>) {
        if self.mode != mode {
            self.mode = mode;
            self.invalidate_candidates(cx);
        }
    }
    fn copy(&mut self, value: String, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = Some(crate::components::protected_action::copy(
            self.services.clone(),
            self.services.current_session(),
            self.revision,
            value,
            window,
            cx,
        ));
    }
    fn find(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.query(cx) {
            Ok(query) => {
                self.trace_task = None;
                self.validation = None;
                if let Some(request) = self.store.apply(query, self.revision) {
                    self.start_candidates(request, window, cx);
                }
            }
            Err(error) => {
                self.validation = Some(error);
                cx.notify();
            }
        }
    }
    fn start_candidates(&mut self, request: MessageQueryRequest, window: &mut Window, cx: &mut Context<Self>) {
        let services = self.services.clone();
        self.candidate_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.query_messages(request.scope, request.query.clone()).await;
            let _ = this.update_in(cx, |view, _, cx| {
                if view.store.finish_candidates(&request, view.revision, result) {
                    view.candidate_task = None;
                    view.sync_table(cx);
                    cx.notify();
                }
            });
        }));
        self.sync_table(cx);
        cx.notify();
    }
    fn select(&mut self, index: usize, window: &mut Window, cx: &mut Context<Self>) {
        let Some(row) = self.store.candidates.rows.value().and_then(|page| page.rows.get(index)) else {
            return;
        };
        let identity = row.identity.clone();
        table_columns::select(&self.table, &identity, cx);
        let topic = self.trace_topic.read(cx).value().trim().to_owned();
        if let Some(request) = self.store.select(&identity, topic, self.revision) {
            self.start_trace(request, window, cx);
        }
    }
    fn reload_trace(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(identity) = self.store.candidates.selected.as_ref().map(|row| row.identity.clone()) else {
            return;
        };
        let topic = self.trace_topic.read(cx).value().trim().to_owned();
        if let Some(request) = self.store.trace.begin(identity, topic, self.revision) {
            self.start_trace(request, window, cx);
        }
    }
    fn start_trace(&mut self, request: TraceRequest, window: &mut Window, cx: &mut Context<Self>) {
        let services = self.services.clone();
        self.trace_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.message_trace(request.scope, request.query.clone()).await;
            let _ = this.update_in(cx, |view, _, cx| {
                if view.store.trace.finish(&request, view.revision, result) {
                    view.trace_task = None;
                    cx.notify();
                }
            });
        }));
        cx.notify();
    }
    fn sync_table(&self, cx: &mut Context<Self>) {
        let rows = self
            .store
            .candidates
            .rows
            .value()
            .map_or_else(Vec::new, |page| page.rows.clone());
        table_columns::update_rows(&self.table, cx, |table| table.rows = rows);
    }
}

#[path = "message_trace_render.rs"]
mod render;

#[cfg(test)]
#[path = "message_trace_tests.rs"]
mod tests;
