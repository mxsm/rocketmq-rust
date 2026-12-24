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
    list_panel::{self, Paging},
    table_columns::{self, OPEN, ResourceTable, TableColumns, text},
};
use crate::i18n::{Message, editable_dialog_title, placeholder, tr};
use crate::{
    components::{
        detail_host::{self, DetailHost, DetailPage, DetailView},
        topic_picker,
    },
    features::dashboard_store::ResourceSlot,
    features::{
        message_detail::{MessageDetail, MessageDetailIntent, format_time},
        message_dialogs::{MessageConsumeForm, connection_message, receipt_message},
        messages_store::{MessageQueryRequest, MessageSearchMode, MessagesStore},
    },
    services::{AppServices, messages::MessageRequestScope},
    state::{Loadable, UiError, UiErrorCode},
};
use gpui::{
    App, AppContext as _, Context, Entity, InteractiveElement as _, IntoElement, ParentElement as _, Render,
    Styled as _, Subscription, Task, WeakEntity, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _, WindowExt as _,
    button::Button,
    dialog::{Dialog, DialogButtonProps},
    input::{Input, InputEvent, InputState},
    select::SelectEvent,
    table::{Column, TableDelegate, TableState},
};
use rocketmq_dashboard_common::{
    ConnectionScope, MessageMetadataRow, MessagePageExtent, MessageSearchQuery, TopicInventory,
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
            "topic" => item.identity.topic.clone(),
            "stored" => format_time(item.store_timestamp),
            "queue" => format!("{} / {}", item.queue_id, item.queue_offset),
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
    type Key = rocketmq_dashboard_common::MessageIdentity;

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
                return table_columns::identifier(("message-copy-row", row), value, move |value, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
                });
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
    fn render_empty(&mut self, _: &mut Window, cx: &mut Context<TableState<Self>>) -> impl IntoElement {
        table_columns::empty(tr("No messages returned for the applied query."), cx)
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
    status: Option<Message>,
}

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
        let topic = cx.new(|cx| {
            InputState::new(window, cx).placeholder(placeholder("Topic (required in every mode)", window, cx))
        });
        let topic_picker = topic_picker::state(window, cx);
        let key = cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Message Key", window, cx)));
        let message_id = cx.new(|cx| {
            InputState::new(window, cx).placeholder(placeholder("Physical or producer Message ID", window, cx))
        });
        let begin = cx.new(|cx| {
            InputState::new(window, cx).default_value(
                (now - chrono::TimeDelta::hours(1))
                    .format("%Y-%m-%d %H:%M:%S")
                    .to_string(),
            )
        });
        let end = cx.new(|cx| InputState::new(window, cx).default_value(now.format("%Y-%m-%d %H:%M:%S").to_string()));
        let page_size = cx.new(|cx| InputState::new(window, cx).default_value("25"));
        let owner = cx.entity().downgrade();
        let table = cx.new(|cx| {
            TableState::new(
                MessageTable {
                    columns: TableColumns::new(
                        [
                            text("actions", "Actions", 80.),
                            text("id", "Message ID", 260.),
                            text("topic", "Topic", 130.),
                            text("stored", "Stored (UTC)", 180.),
                            text("queue", "Queue / Offset", 135.),
                            text("tags", "Tags", 90.),
                            text("keys", "Keys", 110.),
                        ],
                        cx,
                    )
                    .with_compact([
                        text("id", "Message ID", 200.),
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
        });
        let mut subscriptions: Vec<Subscription> = [&topic, &key, &message_id, &begin, &end, &page_size]
            .into_iter()
            .map(|input| {
                cx.subscribe_in(input, window, |view, _, event, window, cx| {
                    if matches!(event, InputEvent::Change) {
                        view.draft_changed(window, cx);
                    }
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
            status: None,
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
        self.status = None;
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
    fn draft_changed(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.query_task = None;
        self.store.edit_draft();
        self.close_sensitive(window, cx);
        self.status = None;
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
                self.status = Some(error.summary().into());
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
        self.status = None;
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
            }),
        );
        self.detail = Some(detail.clone());
        detail_host::open(
            self,
            DetailView::new(|| tr("Message details").into(), px(680.), move |_, _| detail.clone()),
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
        let state = self.services.connection_state();
        let scope = state.config.scope;
        let connection = connection_message(state, self.revision);
        let form = cx.new(|cx| MessageConsumeForm::new(row.identity.clone(), scope, connection, window, cx));
        self.consume_form = Some(form.clone());
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog: Dialog, _, _| {
            let submit = owner.clone();
            let close = owner.clone();
            let footer = form.clone();
            let clear = form.clone();
            dialog
                .title(editable_dialog_title("Confirm direct consume"))
                .confirm()
                .button_props(
                    DialogButtonProps::default()
                        .ok_text(tr("Consume once"))
                        .cancel_text(tr("Close")),
                )
                .child(form.clone())
                .footer(move |ok, cancel, window, cx| {
                    vec![
                        div()
                            .debug_selector(|| "message-consume-cancel".into())
                            .child(cancel(window, cx)),
                        div()
                            .debug_selector(|| "message-consume-confirm".into())
                            .child(if footer.read(cx).submitted {
                                Button::new("message-consume-submitted")
                                    .label(tr("Submitted"))
                                    .disabled(true)
                                    .into_any_element()
                            } else {
                                ok(window, cx)
                            }),
                    ]
                })
                .on_ok(move |_, window, cx| {
                    let _ = submit.update(cx, |view, cx| view.submit_consume(window, cx));
                    false
                })
                .on_close(move |_, window, cx| {
                    clear.update(cx, |form, cx| form.clear(window, cx));
                    let _ = close.update(cx, |view, cx| {
                        view.consume_form = None;
                        cx.notify();
                    });
                })
        });
        cx.notify();
    }
    fn submit_consume(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() {
            return;
        }
        let Some(form) = self.consume_form.clone() else {
            return;
        };
        if form.read(cx).submitted {
            return;
        }
        let command = match form.read(cx).command(cx) {
            Ok(command) => command,
            Err(error) => {
                form.update(cx, |form, cx| {
                    form.status = Some(error.summary().into());
                    cx.notify();
                });
                return;
            }
        };
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        let scope = MessageRequestScope {
            revision: self.revision,
            epoch: self.mutation_epoch,
        };
        form.update(cx, |form, cx| {
            form.submitted = true;
            form.status = Some("Direct consume is executing…".into());
            cx.notify();
        });
        let services = self.services.clone();
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.consume_message(scope, command).await;
            let _ = this.update_in(cx, |view, _, cx| {
                view.mutation_task = None;
                cx.notify();
                if view.revision != scope.revision {
                    return;
                }
                let status = match result {
                    Ok(receipt) => receipt_message(receipt),
                    Err(error) => error.summary().into(),
                };
                view.status = Some(status.clone());
                if view
                    .consume_form
                    .as_ref()
                    .is_some_and(|current| current.entity_id() == form.entity_id())
                {
                    form.update(cx, |form, cx| {
                        form.status = Some(status);
                        cx.notify();
                    });
                }
            });
        }));
        cx.notify();
    }
}

impl Render for MessagesView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let direct = self.services.connection_state().config.scope == ConnectionScope::NameServer;
        let page = self.store.applied.as_ref().map_or(1, MessageSearchQuery::page);
        let is_range = matches!(self.store.applied, Some(MessageSearchQuery::TopicRange { .. }));
        let next = self
            .store
            .rows
            .value()
            .is_some_and(|page| page.extent == MessagePageExtent::MoreMayExist);
        let loading = matches!(self.store.rows, Loadable::InitialLoading | Loadable::Refreshing(_));
        let modes = div().flex().flex_wrap().gap_2().children(
            [
                ("message-mode-range", tr("Topic / Time"), MessageSearchMode::TopicRange),
                ("message-mode-key", tr("Key"), MessageSearchMode::Key),
                ("message-mode-id", tr("Message ID"), MessageSearchMode::MessageId),
            ]
            .into_iter()
            .map(|(id, label, mode)| {
                Button::new(id)
                    .label(label)
                    .outline()
                    .disabled(self.mode == mode)
                    .debug_selector(move || id.into())
                    .on_click(cx.listener(move |view, _, window, cx| {
                        view.mode = mode;
                        view.draft_changed(window, cx);
                    }))
            }),
        );
        let range = div()
            .w_full()
            .flex_shrink_0()
            .flex()
            .flex_wrap()
            .gap_2()
            .child(
                div()
                    .debug_selector(|| "message-begin-field".into())
                    .flex_1()
                    .min_w(px(240.))
                    .child(tr("Begin UTC (YYYY-MM-DD HH:MM:SS)"))
                    .child(Input::new(&self.begin)),
            )
            .child(
                div()
                    .debug_selector(|| "message-end-field".into())
                    .flex_1()
                    .min_w(px(240.))
                    .child(tr("End UTC (inclusive)"))
                    .child(Input::new(&self.end)),
            )
            .child(
                div()
                    .debug_selector(|| "message-page-size-field".into())
                    .w(px(100.))
                    .flex_shrink_0()
                    .child(tr("Rows / page"))
                    .child(Input::new(&self.page_size)),
            );
        let controls = div()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_2()
            .child(
                Button::new("message-search")
                    .label(tr("Search"))
                    .outline()
                    .disabled(!direct)
                    .debug_selector(|| "message-search".into())
                    .on_click(cx.listener(|view, _, window, cx| view.search(window, cx))),
            )
            .child(
                Button::new("message-refresh")
                    .label(tr("Refresh applied query"))
                    .outline()
                    .disabled(self.store.applied.is_none() || !direct)
                    .debug_selector(|| "message-refresh".into())
                    .on_click(cx.listener(|view, _, window, cx| view.refresh(window, cx))),
            );
        let owner = cx.weak_entity();
        let pager = Paging::Scan {
            page,
            rows: self.store.rows.value().map_or(0, |page| page.rows.len()),
            next,
        }
        .render(
            ["message-previous-page", "message-next-page"],
            !is_range || loading,
            move |next, window, cx| {
                let _ = owner.update(cx, |view, cx| view.page(next, window, cx));
            },
            cx,
        );
        let error = match &self.store.rows {
            Loadable::Failed { error, .. } => Some(
                div()
                    .text_sm()
                    .text_color(cx.theme().danger)
                    .child(error.localized_summary()),
            ),
            Loadable::Idle => Some(div().child(tr("Choose a query mode, enter a Topic and Search."))),
            _ => None,
        };
        let limit = self.store.rows.value().and_then(|page| match page.extent {
            MessagePageExtent::KeyLimitReached => Some(tr(
                "Key results reached the 64-match limit; additional matches may exist.",
            )),
            MessagePageExtent::End | MessagePageExtent::MoreMayExist => None,
        });
        div().id("messages-workspace").debug_selector(|| "messages-workspace".into())
            .size_full().p_4().flex().flex_col().gap_3()
            .child(modes)
            .child(div().flex().flex_wrap().gap_2().items_center()
                .child(div().id("message-topic-picker").debug_selector(||"message-topic-picker".into()).w(px(280.)).child(topic_picker::render(&self.topic_picker)))
                .child(div().flex_1().min_w(px(180.)).child(Input::new(&self.topic)))
                .child(Button::new("message-topics-refresh").label(tr("Refresh Topics")).outline().disabled(!direct)
                    .debug_selector(||"message-topics-refresh".into()).on_click(cx.listener(|view,_,window,cx|view.load_topics(window,cx)))))
            .child(div().text_xs().child(match &self.topic_candidates.state {
                Loadable::InitialLoading|Loadable::Refreshing(_)=>tr("Loading Topic candidates… Manual Topic entry is available."),
                Loadable::Failed{..}=>tr("Topic discovery failed. Enter a valid Topic manually or refresh the candidates."),
                Loadable::Ready(inventory) if !inventory.completeness.is_complete()=>tr("Topic discovery is partial. Additional Topics can be entered manually."),
                Loadable::Ready(_)|Loadable::Empty=>tr("Choose a discovered Topic or enter one manually."),
                Loadable::Idle=>tr("Refresh Topics to discover candidates, or enter a Topic manually."),
            }))
            .when(self.mode == MessageSearchMode::Key, |this| this.child(
                div().debug_selector(|| "message-key-field".into()).w_full().min_w_0().flex_shrink_0()
                    .child(Input::new(&self.key).w_full())))
            .when(self.mode == MessageSearchMode::MessageId, |this| this.child(
                div().debug_selector(|| "message-id-field".into()).w_full().min_w_0().flex_shrink_0()
                    .child(Input::new(&self.message_id).w_full())))
            .when(self.mode == MessageSearchMode::TopicRange, |this| this.child(range))
            .child(controls)
            .child(div().text_xs().text_color(cx.theme().muted_foreground).child(if direct {
                tr("NameServer Direct · Range pages scan Broker queues; only each returned page is sorted by time. No exact total is inferred. Key queries return at most 64 matches.")
            } else {
                tr("Messages require NameServer Direct scope; Proxy forwarding is unavailable.")
            }))
            .when(self.store.draft_changed, |this| this.child(tr("Draft changed. Search applies it; Refresh replays the previous applied query.")))
            .children(self.status.as_ref().map(|status| div().text_sm().child(status.to_string())))
            .children(error)
            .children(limit.map(|text| div().text_sm().child(text)))
            .child(detail_host::split(&self.detail_host, list_panel::panel(
                None,
                table_columns::frame(&self.table, {
                    let owner = cx.weak_entity();
                    move |row, window, cx| {
                        let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
                    }
                }),
                Some(pager),
                cx,
            ).debug_selector(|| "messages-panel".to_owned()), window, cx))
    }
}

fn validation(summary: &'static str) -> UiError {
    UiError::new(summary, UiErrorCode::Validation, false)
}
pub(super) fn parse_time(value: &str) -> Result<i64, UiError> {
    chrono::NaiveDateTime::parse_from_str(value.trim(), "%Y-%m-%d %H:%M:%S")
        .map(|time| time.and_utc().timestamp_millis())
        .map_err(|_| validation("Use YYYY-MM-DD HH:MM:SS for UTC timestamps."))
}
#[cfg(test)]
#[path = "messages_tests.rs"]
mod tests;
