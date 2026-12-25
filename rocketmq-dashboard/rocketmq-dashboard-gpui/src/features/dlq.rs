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

//! Group-scoped DLQ pages with body-free selection and a shared bounded inspector.

use crate::components::{
    detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
    figures::grouped,
    form_dialog::{CommandForm as _, single_line},
    states::NoticeTone,
    status_badge::{self, BadgeTone},
    table_columns::{self, OPEN, ResourceTable, TableColumns, text},
    trace_timeline::format_time,
};
use crate::i18n::{Message, placeholder, tr};
#[path = "dlq_actions.rs"]
mod actions;
#[path = "dlq_render.rs"]
mod render;

use crate::{
    components::focus_button::FocusBorder as _,
    features::{
        dashboard_store::ResourceSlot,
        dlq_dialogs::DlqConfirmation,
        dlq_store::{DlqRequest, DlqStore},
        message_detail::{DLQ_TOPIC_PREFIX, DlqEntry, MessageDetail, MessageDetailIntent, MessageLink},
    },
    services::{AppServices, consumers::ConsumerRequestScope, messages::MessageRequestScope},
    state::{Loadable, UiError, UiErrorCode},
};
use gpui::{
    App, AppContext as _, Context, Div, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, Subscription, Task, WeakEntity, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, WindowExt as _,
    checkbox::Checkbox,
    dialog::Dialog,
    input::{Input, InputEvent, InputState},
    scroll::ScrollableElement as _,
    select::{SearchableVec, Select, SelectEvent, SelectState},
    table::{Column, TableDelegate, TableState},
};
use rocketmq_dashboard_common::{
    ConnectionScope, ConsumerInventory, ConsumerObservationState, DlqBatchResult, DlqEntryResult, DlqQuery, DlqRow,
    MessageIdentity, MessagePageExtent,
};
use std::collections::BTreeSet;

struct DlqTable {
    columns: TableColumns,
    rows: Vec<DlqRow>,
    selected: BTreeSet<MessageIdentity>,
    selectable: BTreeSet<MessageIdentity>,
    loading: bool,
    owner: WeakEntity<DlqView>,
}
impl ResourceTable for DlqTable {
    type Key = MessageIdentity;

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(|row| row.metadata.identity.clone())
    }
}

impl TableDelegate for DlqTable {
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
        cx: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let item = &self.rows[row];
        let key = self.columns.column(column).key.as_ref();
        if key == "select" {
            let owner = self.owner.clone();
            let identity = item.metadata.identity.clone();
            return div()
                .h_full()
                .flex()
                .items_center()
                .child(
                    Checkbox::new(("dlq-select", row))
                        .focus_border()
                        .checked(self.selected.contains(&identity))
                        .disabled(self.loading || !self.selectable.contains(&identity))
                        .debug_selector(move || format!("dlq-select-{row}"))
                        .on_click(move |checked, _, cx| {
                            let _ = owner.update(cx, |view, cx| {
                                view.store.toggle(identity.clone(), *checked);
                                view.sync_table(cx);
                                cx.notify();
                            });
                        }),
                )
                .into_any_element();
        }
        if key == "actions" {
            let owner = self.owner.clone();
            return div()
                .child(
                    table_columns::open_button(&self.columns, ("dlq-open", row))
                        .disabled(self.loading)
                        .debug_selector(move || format!("dlq-open-{row}"))
                        .on_click(move |_, window, cx| {
                            let _ = owner.update(cx, |view, cx| view.open_row(row, window, cx));
                        }),
                )
                .into_any_element();
        }
        let value = match key {
            "id" => {
                let owner = self.owner.clone();
                let id = item.metadata.identity.message_id.clone();
                let (start, end) = if self.columns.is_compact() { (8, 10) } else { (12, 12) };
                return table_columns::shortened(
                    ("dlq-copy-row", row),
                    table_columns::short_id(&id, start, end),
                    id.into(),
                    move |value, window, cx| {
                        let _ = owner.update(cx, |view, cx| {
                            view.access_task = Some(crate::components::protected_action::copy(
                                view.services.clone(),
                                view.session_owner.clone(),
                                view.revision,
                                value,
                                window,
                                cx,
                            ));
                        });
                    },
                );
            }
            "topic" => match &item.target {
                Ok(target) => target.original().topic.clone(),
                // The detail gives the reason.
                Err(_) => {
                    return self
                        .columns
                        .cell_with(column, status_badge::dot(tr("Not recoverable"), BadgeTone::Warning, cx));
                }
            },
            "keys" => item
                .metadata
                .keys
                .as_ref()
                .map_or_else(|| tr("None").into(), |value| value.display()),
            "stored" => format_time(item.metadata.store_timestamp),
            _ => String::new(),
        };
        self.columns.cell(column, value)
    }
    fn render_empty(&mut self, _: &mut Window, _: &mut Context<TableState<Self>>) -> impl IntoElement {
        // The page explains an empty result.
        div()
    }
}

pub(crate) struct DlqView {
    services: AppServices,
    revision: u64,
    store: DlqStore,
    group: Entity<InputState>,
    group_picker: Entity<SelectState<SearchableVec<String>>>,
    groups: ResourceSlot<ConsumerInventory>,
    begin: Entity<InputState>,
    end: Entity<InputState>,
    message_id: Entity<InputState>,
    page_size: Entity<InputState>,
    table: Entity<TableState<DlqTable>>,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    detail: Option<Entity<MessageDetail>>,
    detail_subscription: Option<Subscription>,
    detail_host: DetailHost,
    confirmation: Option<Entity<DlqConfirmation>>,
    query_task: Option<Task<()>>,
    group_task: Option<Task<()>>,
    batch_task: Option<Task<()>>,
    export_task: Option<Task<()>>,
    export_epoch: u64,
    /// The last recovery or export. It stays until the operator closes it or changes the page.
    status: Option<(NoticeTone, Message)>,
    /// Why the draft cannot be searched.
    draft_error: Option<UiError>,
    /// The panel shows the results of the recovery in place of the messages.
    outcomes_shown: bool,
    _subscriptions: Vec<Subscription>,
}
impl EventEmitter<MessageLink> for DlqView {}
impl DetailPage for DlqView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, _: DetailClose, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(detail) = self.detail.take() {
            detail.update(cx, |detail, cx| detail.clear_sensitive(cx));
        }
        self.detail_subscription = None;
        cx.notify();
    }
}

impl DlqView {
    #[cfg(test)]
    pub(crate) fn query_is_idle(&self) -> bool {
        matches!(self.store.rows, Loadable::Idle)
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
        let group_picker =
            cx.new(|cx| SelectState::new(SearchableVec::new(Vec::<String>::new()), None, window, cx).searchable(true));
        let group = input(Some("Consumer group"), String::new(), window, cx);
        let begin = input(
            None,
            super::messages::input_time(now - chrono::TimeDelta::hours(3)),
            window,
            cx,
        );
        let end = input(None, super::messages::input_time(now), window, cx);
        let message_id = input(Some("Optional"), String::new(), window, cx);
        let page_size = input(None, "20".to_owned(), window, cx);
        let owner = cx.entity().downgrade();
        let table = cx.new(|cx| {
            TableState::new(
                DlqTable {
                    columns: TableColumns::new(
                        [
                            text("select", "", 48.),
                            text("id", "Message ID", 286.),
                            text("topic", "Original Topic", 176.),
                            text("stored", "Stored (UTC)", 176.),
                            text("keys", "Keys", 120.),
                            text("actions", "Actions", 90.),
                        ],
                        cx,
                    )
                    .with_compact([
                        text("select", "", 48.),
                        text("id", "Message ID", 210.),
                        text("stored", "Stored (UTC)", 176.),
                        OPEN,
                    ]),
                    rows: Vec::new(),
                    selected: BTreeSet::new(),
                    selectable: BTreeSet::new(),
                    loading: false,
                    owner,
                },
                window,
                cx,
            )
            .col_selectable(false)
        });
        let mut subscriptions = [&group, &begin, &end, &message_id, &page_size]
            .into_iter()
            .map(|input| {
                cx.subscribe_in(input, window, |view, _, event, window, cx| match event {
                    InputEvent::Change => view.edit(window, cx),
                    InputEvent::PressEnter { .. } => view.search(window, cx),
                    _ => {}
                })
            })
            .collect::<Vec<_>>();
        subscriptions.extend(TableColumns::observe(&table, cx));
        subscriptions.push(cx.subscribe_in(&group_picker, window, |view, _, event, window, cx| {
            if let SelectEvent::Confirm(Some(group)) = event {
                view.group
                    .update(cx, |input, cx| input.set_value(group.clone(), window, cx));
                view.edit(window, cx);
            }
        }));
        Self {
            session_owner: services.current_session(),
            access_task: None,
            services,
            revision,
            store: DlqStore::default(),
            group,
            group_picker,
            groups: ResourceSlot::default(),
            begin,
            end,
            message_id,
            page_size,
            table,
            detail: None,
            detail_subscription: None,
            detail_host: DetailHost::default(),
            confirmation: None,
            query_task: None,
            group_task: None,
            batch_task: None,
            export_task: None,
            export_epoch: 0,
            status: None,
            draft_error: None,
            outcomes_shown: false,
            _subscriptions: subscriptions,
        }
    }
    pub fn set_revision(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        if self.revision == revision {
            return;
        }
        self.revision = revision;
        self.leave(window, cx);
        self.store.clear_context();
        for input in [&self.group, &self.message_id] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        self.sync_table(cx);
        cx.notify();
    }
    pub fn leave(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.query_task = None;
        self.group_task = None;
        self.groups.clear();
        self.set_groups(Vec::new(), window, cx);
        self.store.clear_reads();
        self.cancel_export();
        self.close_sensitive(window, cx);
        self.reset_feedback();
        self.sync_table(cx);
        cx.notify();
    }
    /// Fills in the next search. Without an entry the ID is cleared, because it belongs to an earlier group.
    pub fn choose_group(&mut self, group: &str, entry: Option<&DlqEntry>, window: &mut Window, cx: &mut Context<Self>) {
        let mut fill = |input: &Entity<InputState>, value: String| {
            input.update(cx, |input, cx| input.set_value(value, window, cx));
        };
        fill(&self.group, group.to_owned());
        fill(
            &self.message_id,
            entry.map_or_else(String::new, |entry| entry.message_id.clone()),
        );
        if let Some(stored) = entry.and_then(|entry| chrono::DateTime::from_timestamp_millis(entry.store_timestamp)) {
            let hour = chrono::TimeDelta::hours(1);
            fill(
                &self.begin,
                super::messages::input_time((stored - hour).max(chrono::DateTime::UNIX_EPOCH)),
            );
            fill(&self.end, super::messages::input_time(stored + hour));
        }
        self.edit(window, cx);
    }
    fn edit(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.query_task = None;
        self.store.edit();
        self.cancel_export();
        self.close_sensitive(window, cx);
        self.reset_feedback();
        self.sync_table(cx);
        cx.notify();
    }
    fn reset_feedback(&mut self) {
        self.outcomes_shown = false;
        self.draft_error = None;
        // A running recovery does not depend on the page.
        if self.batch_task.is_none() {
            self.status = None;
        }
    }
    fn cancel_export(&mut self) {
        self.export_epoch = self.export_epoch.saturating_add(1);
        self.export_task = None;
    }
    fn close_sensitive(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        detail_host::close(self, DetailClose::Superseded, window, cx);
        if self.confirmation.take().is_some() {
            window.close_all_dialogs(cx);
        }
    }
    pub fn ensure_groups(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.require_group_scope(window, cx) && matches!(self.groups.state, Loadable::Idle) {
            self.load_groups(window, cx);
        }
    }
    fn is_direct(&self) -> bool {
        self.services.connection_state().config.scope == ConnectionScope::NameServer
    }
    fn require_group_scope(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        if self.is_direct() {
            return true;
        }
        self.group_task = None;
        self.groups.clear_with_error(UiError::new(
            "DLQ Group discovery requires NameServer Direct scope.",
            UiErrorCode::CapabilityUnavailable,
            false,
        ));
        self.set_groups(Vec::new(), window, cx);
        cx.notify();
        false
    }
    fn set_groups(&self, mut groups: Vec<String>, window: &mut Window, cx: &mut Context<Self>) {
        groups.sort();
        groups.dedup();
        self.group_picker.update(cx, |picker, cx| {
            picker.set_items(SearchableVec::new(groups), window, cx);
            picker.set_selected_index(None, window, cx);
        });
    }
    fn load_groups(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.require_group_scope(window, cx) {
            return;
        }
        let Some(request) = self.groups.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.group_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services
                .dlq_group_inventory(ConsumerRequestScope {
                    revision: request.revision(),
                    epoch: request.epoch(),
                    query_scope: Default::default(),
                })
                .await
                .map(Some);
            let _ = this.update_in(cx, |view, window, cx| {
                if request.revision() != view.revision || !view.require_group_scope(window, cx) {
                    return;
                }
                if !view.groups.finish(request, view.revision, result) {
                    return;
                }
                let groups = view.groups.state.value().map_or_else(Vec::new, |inventory| {
                    inventory
                        .groups
                        .iter()
                        .map(|group| group.identity.as_str().to_string())
                        .filter(|group| !group.starts_with("CID_RMQ_SYS_"))
                        .collect()
                });
                view.set_groups(groups, window, cx);
                cx.notify();
            });
        }));
        cx.notify();
    }
    fn draft(&self, cx: &App) -> Result<DlqQuery, UiError> {
        let id = self.message_id.read(cx).value().trim().to_string();
        let query = DlqQuery {
            consumer_group: self.group.read(cx).value().trim().to_string(),
            begin: super::messages::parse_time(&self.begin.read(cx).value())?,
            end: super::messages::parse_time(&self.end.read(cx).value())?,
            message_id: (!id.is_empty()).then_some(id),
            page: 1,
            page_size: self
                .page_size
                .read(cx)
                .value()
                .trim()
                .parse()
                .map_err(|_| UiError::new("Rows per page must be from 1 to 50.", UiErrorCode::Validation, false))?,
        };
        query.validate().map_err(crate::services::dlq::validation)?;
        Ok(query)
    }
    fn search(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.draft(cx) {
            Ok(query) => {
                self.close_sensitive(window, cx);
                self.cancel_export();
                if let Some(request) = self.store.apply(query, self.revision) {
                    self.start_query(request, window, cx);
                }
            }
            Err(error) => {
                self.draft_error = Some(error);
                cx.notify();
            }
        }
    }
    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.close_sensitive(window, cx);
        self.cancel_export();
        if let Some(request) = self.store.begin(self.revision) {
            self.start_query(request, window, cx);
        }
    }
    fn page(&mut self, next: bool, window: &mut Window, cx: &mut Context<Self>) {
        let Some(query) = self.store.applied.as_ref() else {
            return;
        };
        let Some(number) = (if next {
            query.page.checked_add(1)
        } else {
            query.page.checked_sub(1)
        }) else {
            return;
        };
        let Ok(query) = query.with_page(number) else {
            return;
        };
        self.close_sensitive(window, cx);
        self.cancel_export();
        if let Some(request) = self.store.apply(query, self.revision) {
            self.start_query(request, window, cx);
        }
    }
    fn start_query(&mut self, request: DlqRequest, window: &mut Window, cx: &mut Context<Self>) {
        self.reset_feedback();
        self.sync_table(cx);
        let services = self.services.clone();
        self.query_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.query_dlq(request.scope, request.query.clone()).await;
            let _ = this.update_in(cx, |view, _, cx| {
                if view.store.finish(&request, view.revision, result) {
                    view.sync_table(cx);
                    cx.notify();
                }
            });
        }));
        cx.notify();
    }
    /// Rows that a failed refresh kept are not selectable, because their page is not confirmed.
    fn can_select(&self) -> bool {
        self.batch_task.is_none() && matches!(self.store.rows, Loadable::Ready(_))
    }
    fn sync_table(&self, cx: &mut Context<Self>) {
        let rows = self.store.rows.value().map_or_else(Vec::new, |page| page.rows.clone());
        let selectable = rows
            .iter()
            .filter(|row| self.can_select() && self.store.selectable(&row.metadata.identity))
            .map(|row| row.metadata.identity.clone())
            .collect();
        table_columns::update_rows(&self.table, cx, |table| {
            table.rows = rows;
            table.selected = self.store.selected.clone();
            table.selectable = selectable;
            table.loading = matches!(self.store.rows, Loadable::InitialLoading | Loadable::Refreshing(_));
        });
    }
    fn open_row(&mut self, index: usize, window: &mut Window, cx: &mut Context<Self>) {
        let Some(row) = self.store.rows.value().and_then(|page| page.rows.get(index)).cloned() else {
            return;
        };
        self.close_sensitive(window, cx);
        table_columns::select(&self.table, &row.metadata.identity, cx);
        let reason = row.target.as_ref().map_or_else(
            |error| error.summary(),
            |_| "Select the message in the list and choose “Recover…” to send its original to the group again.",
        );
        let original = row
            .target
            .as_ref()
            .ok()
            .and_then(|target| MessageLink::topic(&target.original().topic));
        let group = row.metadata.identity.topic.strip_prefix(DLQ_TOPIC_PREFIX);
        let links = [
            original.map(|link| ("Open original Topic", link)),
            group
                .and_then(MessageLink::group)
                .map(|link| ("Open Consumer group", link)),
        ]
        .into_iter()
        .flatten()
        .collect();
        let detail =
            cx.new(|_| MessageDetail::read_only(self.services.clone(), self.revision, row.metadata, links, reason));
        self.detail_subscription = Some(cx.subscribe(&detail, |_, _, event, cx| {
            if let MessageDetailIntent::Open(link) = event {
                cx.emit(link.clone());
            }
        }));
        self.detail = Some(detail.clone());
        detail_host::open(
            self,
            DetailView::new(
                || tr("Dead-letter message details").into(),
                px(680.),
                move |_, _| detail.clone(),
            )
            .filling(),
            window,
            cx,
        );
        cx.notify();
    }
}

#[cfg(test)]
#[path = "dlq_tests.rs"]
mod tests;
