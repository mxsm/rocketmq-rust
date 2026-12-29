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

//! Truthful Consumer inventory table and one bounded route-driven Sheet.

#[path = "consumers_mutations.rs"]
mod mutations;

use crate::i18n::{Language, Message, tr, tr_context, tr_format};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Div, Entity, EventEmitter, Focusable as _, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, StatefulInteractiveElement as _, Styled as _, Subscription, Task, WeakEntity, Window,
    div, px,
};
use gpui_component::{
    Disableable as _, Sizable as _, StyledExt as _,
    input::{InputEvent, InputState},
    select::{Select, SelectEvent},
    table::{Column, TableDelegate, TableEvent, TableState},
};
use rocketmq_dashboard_common::{
    CapabilityAvailability, ConsumerCategory, ConsumerConnectionFilter, ConsumerConnectionState, ConsumerFailureCode,
    ConsumerFailureStage, ConsumerGroupObservation, ConsumerIdentity, ConsumerMutationReport, ConsumerObservation,
    ConsumerObservationState, ConsumerSortDirection, ConsumerSortKey,
};

use crate::{
    components::{
        choice::{Choice, Picker, choice, picker},
        detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
        figures::grouped,
        focus_button::{MainAction as _, focus_button},
        list_panel::{self, Paging},
        outcome::{self, StepResult},
        states,
        status_badge::{self, BadgeTone},
        table_columns::{self, OPEN, ResourceTable, SortOrder, TableColumns, number, text},
    },
    features::{
        consumer_detail::{ConsumerDetail, ConsumerDetailIntent, ProgressView},
        consumers_store::ConsumersStore,
    },
    route::{AppRoute, ConsumerTab, RouteKey},
    services::AppServices,
    state::Loadable,
    theme::{ActivePalette as _, NumericText as _, metrics},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsumersIntent {
    Navigate(AppRoute),
    /// Opens the message search with this Topic. Nothing is searched yet.
    QueryMessages(String),
    /// Opens the dead-letter search with this group. Nothing is searched yet.
    QueryDlq(ConsumerIdentity),
    ReplaceRoute(AppRoute),
    SheetClosed,
}

struct ConsumerTableDelegate {
    columns: TableColumns,
    rows: Vec<ConsumerGroupObservation>,
    loading: bool,
    owner: Option<WeakEntity<ConsumersView>>,
}

impl ConsumerTableDelegate {
    fn new(cx: &App) -> Self {
        Self {
            columns: TableColumns::new(
                [
                    text("group", "Consumer group", 300.).sortable(),
                    text("category", "Category", 112.).optional(1),
                    text("connection", "Connection", 128.),
                    number("clients", "Clients", 110.).sortable(),
                    number("lag", "Lag", 120.).sortable(),
                    text("consume-type", "Consume type", 150.).sortable().optional(3),
                    text("message-model", "Message model", 150.).optional(2),
                    text("actions", "Actions", 90.),
                ],
                cx,
            )
            .with_compact([
                text("group", "Consumer group", 160.).sortable(),
                text("connection", "Connection", 120.),
                number("clients", "Clients", 100.).wide().sortable(),
                number("lag", "Lag", 110.).sortable(),
                OPEN,
            ]),
            rows: Vec::new(),
            loading: true,
            owner: None,
        }
    }
}

impl ResourceTable for ConsumerTableDelegate {
    type Key = ConsumerIdentity;

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(|row| row.identity.clone())
    }
}

impl TableDelegate for ConsumerTableDelegate {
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
        let item = &self.rows[row];
        let value = match self.columns.key(column) {
            "group" => {
                let owner = self.owner.clone();
                return table_columns::identifier(
                    ("consumer-copy-row", row),
                    item.identity.as_str().to_owned(),
                    move |value, window, cx| {
                        if let Some(owner) = &owner {
                            let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
                        }
                    },
                );
            }
            "category" => category_label(item.category).into(),
            "connection" => {
                return self
                    .columns
                    .cell_with(column, connection_status(&item.connection_state, cx));
            }
            "clients" => observed_value(&item.client_count),
            "lag" => {
                let behind = item.lag.value().is_some_and(|lag| *lag > 0);
                let lag = div()
                    .numeric()
                    .when(behind, |lag| lag.font_medium().text_color(cx.palette().warning.base));
                return self.columns.cell_with(column, lag.child(observed_count(&item.lag)));
            }
            "consume-type" => observed_value(&item.consume_type),
            "message-model" => observed_value(&item.message_model),
            _ => {
                return div()
                    .child(
                        table_columns::open_button(&self.columns, ("open-consumer-row", row))
                            .debug_selector(move || format!("open-consumer-row-{row}"))
                            .on_click({
                                let owner = self.owner.clone();
                                move |_, window, cx| {
                                    if let Some(owner) = &owner {
                                        let _ = owner.update(cx, |view, cx| {
                                            view.open_row(row, ConsumerTab::Overview, true, window, cx);
                                        });
                                    }
                                }
                            }),
                    )
                    .into_any_element();
            }
        };
        self.columns.cell(column, value)
    }

    fn render_empty(&mut self, _: &mut Window, cx: &mut Context<TableState<Self>>) -> impl IntoElement {
        table_columns::empty(tr("No Consumer groups match the applied filters."), cx)
    }
}

pub struct ConsumersView {
    services: AppServices,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    revision: u64,
    pub store: ConsumersStore,
    /// Filtering and sorting a large list takes longer than a frame, so `sync_table` keeps the result.
    paging: Paging,
    keyword: Entity<InputState>,
    connection: Entity<Picker<Option<ConsumerConnectionFilter>>>,
    category: Entity<Picker<Option<ConsumerCategory>>>,
    create_group: Entity<InputState>,
    create_dialog: Option<Entity<crate::features::consumer_dialogs::ConsumerDialogForm>>,
    query_scope: rocketmq_dashboard_common::ConsumerQueryScope,
    table: Entity<TableState<ConsumerTableDelegate>>,
    _columns: [Subscription; 2],
    detail: Option<Entity<ConsumerDetail>>,
    // Retain accepted writes after removing the old environment's visible detail.
    pending_details: Vec<(Entity<ConsumerDetail>, Subscription)>,
    detail_subscription: Option<Subscription>,
    _subscriptions: Vec<Subscription>,
    inventory_task: Option<Task<()>>,
    mutation_task: Option<Task<()>>,
    mutation_epoch: u64,
    mutation_status: Option<Message>,
    mutation_outcome: Option<ConsumerMutationReport>,
    mutation_replay_blocked: bool,
    pending_route: Option<(String, ConsumerTab)>,
    detail_host: DetailHost,
    /// What the operator chose to see in the progress of the group that a link left.
    left_progress: Option<(ConsumerIdentity, ProgressView)>,
}

impl EventEmitter<ConsumersIntent> for ConsumersView {}

impl DetailPage for ConsumersView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, close: DetailClose, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(detail) = self.detail.take() {
            detail.update(cx, |detail, cx| detail.discard_queries(cx));
            // Following a link leaves the group, and Back returns to it.
            self.left_progress =
                (close == DetailClose::Superseded).then(|| detail.update(cx, |detail, _| detail.take_progress_view()));
        }
        self.detail_subscription = None;
        self.store.close_detail();
        if self.store.take_focus_restore() {
            self.table.focus_handle(cx).focus(window);
        }
        if close == DetailClose::Dismissed {
            cx.emit(ConsumersIntent::SheetClosed);
        }
        cx.notify();
    }
}

impl ConsumersView {
    #[cfg(test)]
    pub(crate) fn has_inline_detail(&self) -> bool {
        self.detail_host.is_inline()
    }

    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let keyword = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(crate::components::form_dialog::single_line)
                .placeholder(crate::i18n::placeholder("Search Consumer group", window, cx))
        });
        let create_group = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(crate::components::form_dialog::single_line)
                .placeholder(crate::i18n::placeholder("New Consumer group", window, cx))
        });
        let connection = picker(
            vec![
                choice("All connections", None),
                choice("Connected", Some(ConsumerConnectionFilter::Connected)),
                choice("Disconnected", Some(ConsumerConnectionFilter::Disconnected)),
                choice("Unknown or partial", Some(ConsumerConnectionFilter::Unknown)),
            ],
            &None,
            window,
            cx,
        );
        let category = picker(
            vec![
                choice("All categories", None),
                choice("Application", Some(ConsumerCategory::Application)),
                choice("System", Some(ConsumerCategory::System)),
                choice("Unknown", Some(ConsumerCategory::Unknown)),
            ],
            &None,
            window,
            cx,
        );
        let table = cx.new(|cx| {
            TableState::new(ConsumerTableDelegate::new(cx), window, cx)
                .col_resizable(true)
                .sortable(false)
                .col_selectable(false)
                .row_selectable(true)
        });
        let subscriptions = vec![
            cx.subscribe_in(&keyword, window, |view, input, event: &InputEvent, _, cx| {
                if matches!(event, InputEvent::Change) {
                    let keyword = input.read(cx).value().to_string();
                    view.update_filter(|filter| filter.keyword = keyword, cx);
                }
            }),
            cx.subscribe_in(
                &connection,
                window,
                |view, _, event: &SelectEvent<Vec<Choice<Option<ConsumerConnectionFilter>>>>, _, cx| {
                    let SelectEvent::Confirm(value) = event;
                    let connection = value.flatten();
                    view.update_filter(|filter| filter.connection = connection, cx);
                },
            ),
            cx.subscribe_in(
                &category,
                window,
                |view, _, event: &SelectEvent<Vec<Choice<Option<ConsumerCategory>>>>, _, cx| {
                    let SelectEvent::Confirm(value) = event;
                    let category = value.flatten();
                    view.update_filter(|filter| filter.category = category, cx);
                },
            ),
            cx.subscribe_in(&table, window, |view, _, event: &TableEvent, window, cx| {
                if let TableEvent::DoubleClickedRow(row) = event {
                    view.open_row(*row, ConsumerTab::Overview, true, window, cx);
                }
            }),
            cx.subscribe_in(&create_group, window, |view, _, event: &InputEvent, _, cx| {
                if matches!(event, InputEvent::Change) {
                    view.mutation_replay_blocked = false;
                    view.mutation_outcome = None;
                    cx.notify();
                }
            }),
        ];
        let session_owner = services.current_session();
        let columns = TableColumns::observe(&table, cx);
        let mut view = Self {
            _columns: columns,
            services,
            session_owner,
            access_task: None,
            revision,
            store: ConsumersStore::default(),
            paging: Paging::EMPTY,
            keyword,
            connection,
            category,
            create_group,
            create_dialog: None,
            query_scope: Default::default(),
            table,
            detail: None,
            pending_details: Vec::new(),
            detail_subscription: None,
            _subscriptions: subscriptions,
            inventory_task: None,
            mutation_task: None,
            mutation_epoch: 0,
            mutation_status: None,
            mutation_outcome: None,
            mutation_replay_blocked: false,
            pending_route: None,
            detail_host: DetailHost::default(),
            left_progress: None,
        };
        let owner = cx.entity().downgrade();
        view.table.update(cx, |table, _| {
            let delegate = table.delegate_mut();
            delegate.owner = Some(owner.clone());
            delegate.columns.on_sort(move |key, _, cx| {
                let key = match key {
                    "group" => ConsumerSortKey::Group,
                    "clients" => ConsumerSortKey::Clients,
                    "consume-type" => ConsumerSortKey::ConsumeType,
                    _ => ConsumerSortKey::Lag,
                };
                let _ = owner.update(cx, |view, cx| {
                    view.store.sort_by(key);
                    view.sync_table(cx);
                    cx.notify();
                });
            });
        });
        view.sync_table(cx);
        view
    }

    #[cfg(test)]
    pub(crate) fn create_group_for_test(&self) -> Entity<InputState> {
        self.create_group.clone()
    }

    #[cfg(test)]
    pub(crate) fn create_dialog_for_test(
        &self,
    ) -> Option<Entity<crate::features::consumer_dialogs::ConsumerDialogForm>> {
        self.create_dialog.clone()
    }

    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    pub(crate) fn filters_for_test(
        &self,
    ) -> (
        Entity<InputState>,
        Entity<Picker<Option<ConsumerConnectionFilter>>>,
        Entity<Picker<Option<ConsumerCategory>>>,
    ) {
        (self.keyword.clone(), self.connection.clone(), self.category.clone())
    }

    #[cfg(test)]
    pub(crate) fn detail_for_test(&self) -> Option<Entity<ConsumerDetail>> {
        self.detail.clone()
    }

    #[cfg(test)]
    pub(crate) fn mutation_status_for_test(&self) -> Option<String> {
        self.mutation_status.as_ref().map(ToString::to_string)
    }

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        let loaded = !matches!(self.store.inventory.state, Loadable::Idle);
        if revision != self.revision {
            self.revision = revision;
            self.left_progress = None;
            self.store.clear_for_revision();
            if let Some(detail) = &self.detail {
                detail.update(cx, |detail, cx| detail.set_revision(revision, cx));
            }
        }
        if loaded {
            self.refresh(cx);
        }
    }

    pub fn clear_for_environment(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = None;
        self.revision = revision;
        self.left_progress = None;
        self.inventory_task = None;
        self.create_dialog = None;
        self.query_scope = Default::default();
        self.pending_route = None;
        self.detail_subscription = None;
        self.pending_details
            .retain(|(detail, _)| detail.read(cx).has_pending_mutation());
        if let Some(detail) = self.detail.take() {
            detail.update(cx, |detail, cx| detail.clear_for_environment(revision, window, cx));
            if detail.read(cx).has_pending_mutation() {
                let completion = cx.observe(&detail, |view, _, cx| {
                    view.pending_details
                        .retain(|(detail, _)| detail.read(cx).has_pending_mutation());
                });
                self.pending_details.push((detail, completion));
            }
        }
        self.detail_host.clear(window, cx);
        self.store.clear_for_revision();
        self.store.update_filter(|filter| *filter = Default::default());
        self.connection
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.category
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.mutation_status = None;
        self.mutation_outcome = None;
        self.mutation_replay_blocked = false;
        self.keyword.update(cx, |input, cx| input.set_value("", window, cx));
        self.create_group
            .update(cx, |input, cx| input.set_value("", window, cx));
        self.table.update(cx, |table, cx| table.clear_selection(cx));
        self.sync_table(cx);
    }

    pub fn ensure_loaded(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.store.inventory.state, Loadable::Idle) {
            self.refresh_in(window, cx);
        }
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        let Some(mut request) = self.store.begin_inventory(self.revision) else {
            return;
        };
        request.scope.query_scope = self.query_scope;
        self.sync_table(cx);
        let services = self.services.clone();
        self.inventory_task = Some(cx.spawn(async move |this, cx| {
            let result = services.consumer_inventory(request.scope).await;
            let _ = this.update(cx, |view, cx| {
                view.store.finish_inventory(request, view.revision, result);
                view.sync_table(cx);
                cx.notify();
            });
        }));
    }

    fn refresh_in(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(mut request) = self.store.begin_inventory(self.revision) else {
            return;
        };
        request.scope.query_scope = self.query_scope;
        self.sync_table(cx);
        let services = self.services.clone();
        self.inventory_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.consumer_inventory(request.scope).await;
            let _ = this.update_in(cx, |view, window, cx| {
                view.store.finish_inventory(request, view.revision, result);
                view.sync_table(cx);
                view.open_pending_route(window, cx);
                cx.notify();
            });
        }));
    }

    /// The groups in memory. This starts no request.
    pub(crate) fn loaded(&self) -> Option<&[ConsumerGroupObservation]> {
        self.store
            .inventory
            .state
            .value()
            .map(|inventory| inventory.groups.as_slice())
    }

    /// Fills in the search field of the list.
    pub(crate) fn search_for(&mut self, text: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.keyword
            .update(cx, |input, cx| input.set_value(text.to_owned(), window, cx));
    }

    pub fn open_route(&mut self, group: &str, tab: ConsumerTab, window: &mut Window, cx: &mut Context<Self>) {
        let Ok(identity) = ConsumerIdentity::parse(group.to_owned()) else {
            return;
        };
        if self.find(&identity).is_some() {
            self.open_group(identity, tab, false, window, cx);
        } else {
            self.pending_route = Some((group.to_owned(), tab));
            if matches!(self.store.inventory.state, Loadable::Idle | Loadable::InitialLoading) {
                self.refresh_in(window, cx);
            }
        }
    }

    pub fn close_detail(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending_route = None;
        detail_host::close(self, DetailClose::Superseded, window, cx);
    }

    fn open_pending_route(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some((group, tab)) = self.pending_route.take() else {
            return;
        };
        let Ok(identity) = ConsumerIdentity::parse(group) else {
            return;
        };
        if self.find(&identity).is_some() {
            self.open_group(identity, tab, false, window, cx);
        }
    }

    fn find(&self, identity: &ConsumerIdentity) -> Option<&ConsumerGroupObservation> {
        self.store
            .inventory
            .state
            .value()
            .and_then(|inventory| inventory.groups.iter().find(|item| &item.identity == identity))
    }

    fn open_row(
        &mut self,
        row: usize,
        tab: ConsumerTab,
        emit_route: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(group) = self.store.page().items.get(row).map(|item| item.identity.clone()) else {
            return;
        };
        self.open_group(group, tab, emit_route, window, cx);
    }

    fn open_group(
        &mut self,
        group: ConsumerIdentity,
        tab: ConsumerTab,
        emit_route: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(group_observation) = self.find(&group) else {
            return;
        };
        let targets = group_observation.targets.clone();
        let listed_clients = group_observation.client_count.clone();
        let Some(capabilities) = self
            .store
            .inventory
            .state
            .value()
            .map(|inventory| inventory.capabilities)
        else {
            return;
        };
        detail_host::close(self, DetailClose::Superseded, window, cx);
        self.store.open_route(group.clone(), tab);
        table_columns::select(&self.table, &group, cx);
        self.table.focus_handle(cx).focus(window);
        let detail = cx.new(|cx| {
            let mut detail = ConsumerDetail::new(
                self.services.clone(),
                self.revision,
                group.clone(),
                tab,
                targets,
                capabilities,
                self.query_scope,
                cx,
            );
            detail.set_listed_clients(listed_clients, cx);
            if let Some((_, progress)) = self.left_progress.take().filter(|(left, _)| *left == group) {
                detail.restore_progress_view(progress);
            }
            detail
        });
        let source = group.clone();
        self.detail_subscription = Some(cx.subscribe_in(
            &detail,
            window,
            move |view, _, event: &ConsumerDetailIntent, window, cx| match event {
                ConsumerDetailIntent::QueryScopeChanged(scope) => view.apply_query_scope(*scope, window, cx),
                ConsumerDetailIntent::Navigate(route) => cx.emit(ConsumersIntent::Navigate(route.clone())),
                ConsumerDetailIntent::QueryMessages(topic) => cx.emit(ConsumersIntent::QueryMessages(topic.clone())),
                ConsumerDetailIntent::QueryDlq => cx.emit(ConsumersIntent::QueryDlq(source.clone())),
                ConsumerDetailIntent::ReplaceRoute(route) => cx.emit(ConsumersIntent::ReplaceRoute(route.clone())),
                ConsumerDetailIntent::InventoryReloaded(inventory) => {
                    view.store.inventory.replace(inventory.clone());
                    view.sync_table(cx);
                    cx.notify();
                }
                ConsumerDetailIntent::OffsetsChanged => view.refresh(cx),
                ConsumerDetailIntent::Deleted(inventory) => {
                    view.store.inventory.replace(inventory.clone());
                    view.sync_table(cx);
                    detail_host::close(view, DetailClose::Dismissed, window, cx);
                }
            },
        ));
        self.detail = Some(detail.clone());
        detail_host::open(
            self,
            DetailView::new(
                || tr("Consumer group details").into(),
                px(800.),
                move |_, _| detail.clone(),
            )
            .filling(),
            window,
            cx,
        );
        if emit_route && let Ok(group) = RouteKey::parse(group.as_str()) {
            cx.emit(ConsumersIntent::Navigate(AppRoute::ConsumerDetail { group, tab }));
        }
    }

    fn observe_invalidations(&mut self, invalidations: &[crate::services::consumers::ConsumerCacheInvalidation]) {
        for invalidation in invalidations {
            match invalidation {
                crate::services::consumers::ConsumerCacheInvalidation::Inventory
                | crate::services::consumers::ConsumerCacheInvalidation::Dashboard
                | crate::services::consumers::ConsumerCacheInvalidation::TopicConsumers => {}
                crate::services::consumers::ConsumerCacheInvalidation::Overview(group)
                | crate::services::consumers::ConsumerCacheInvalidation::Progress(group) => {
                    if self.store.detail.as_ref().is_some_and(|detail| &detail.group == group) {
                        self.store.detail = None;
                    }
                }
            }
        }
    }

    fn sync_table(&mut self, cx: &mut Context<Self>) {
        let page = self.store.page();
        self.paging = Paging::Counted {
            page: page.page,
            pages: page.page_count,
            matches: page.total,
        };
        let loading = matches!(self.store.inventory.state, Loadable::InitialLoading);
        let sorted = match self.store.sort.key {
            ConsumerSortKey::Group => "group",
            ConsumerSortKey::Clients => "clients",
            ConsumerSortKey::Lag => "lag",
            ConsumerSortKey::ConsumeType => "consume-type",
        };
        let order = match self.store.sort.direction {
            ConsumerSortDirection::Ascending => SortOrder::Ascending,
            ConsumerSortDirection::Descending => SortOrder::Descending,
        };
        table_columns::update_rows(&self.table, cx, |table| {
            table.columns.set_sort(sorted, order);
            table.rows = page.items;
            table.loading = loading;
        });
        if let Some(detail) = &self.detail
            && let Some(clients) = self
                .find(&detail.read(cx).store.group)
                .map(|item| item.client_count.clone())
        {
            detail.update(cx, |detail, cx| detail.set_listed_clients(clients, cx));
        }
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

    fn update_filter(
        &mut self,
        change: impl FnOnce(&mut rocketmq_dashboard_common::ConsumerFilterDraft),
        cx: &mut Context<Self>,
    ) {
        self.store.update_filter(change);
        self.sync_table(cx);
        cx.notify();
    }

    fn apply_query_scope(
        &mut self,
        scope: rocketmq_dashboard_common::ConsumerQueryScope,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if scope == self.query_scope {
            return;
        }
        let reopen = self.detail.as_ref().map(|detail| {
            let detail = detail.read(cx);
            (detail.store.group.as_str().to_owned(), detail.store.active_tab)
        });
        self.query_scope = scope;
        self.inventory_task = None;
        self.detail_subscription = None;
        if let Some(detail) = self.detail.take() {
            detail.update(cx, |detail, cx| detail.clear_for_environment(self.revision, window, cx));
        }
        self.detail_host.clear(window, cx);
        self.store.clear_for_revision();
        self.pending_route = reopen;
        self.create_dialog = None;
        self.refresh_in(window, cx);
        cx.notify();
    }
}

impl Render for ConsumersView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let connection = self.services.connection_state().config.connection_snapshot();
        let partial = self
            .store
            .inventory
            .state
            .value()
            .is_some_and(|inventory| inventory.observation == ConsumerObservationState::Partial);
        let initial_error = match &self.store.inventory.state {
            Loadable::Failed { previous: None, error } => Some(error.localized_summary().to_owned()),
            _ => None,
        };
        let can_create = self
            .store
            .inventory
            .state
            .value()
            .is_some_and(|inventory| inventory.capabilities.create == CapabilityAvailability::Available);
        let owner = cx.weak_entity();
        let table = table_columns::frame(&self.table, move |row, window, cx| {
            let _ = owner.update(cx, |view, cx| {
                view.open_row(row, ConsumerTab::Overview, true, window, cx)
            });
        });
        // An open detail keeps the page, so that its row stays in the list.
        let fitting = (!self.detail_host.is_inline()).then(|| {
            let owner = cx.weak_entity();
            list_panel::fitting_table_rows(self.store.page_size, move |rows, cx| {
                let _ = owner.update(cx, |view, cx| {
                    view.store.set_page_size(rows);
                    view.sync_table(cx);
                    cx.notify();
                });
            })
        });
        let body = div().relative().size_full().child(table).children(fitting);
        let toolbar = list_panel::toolbar(
            div()
                .child(list_panel::search_field(&self.keyword, cx))
                .child(div().w(px(160.)).child(Select::new(&self.connection)))
                .child(div().w(px(140.)).child(Select::new(&self.category))),
            div()
                .child(
                    focus_button("consumer-refresh")
                        .debug_selector(|| "consumer-refresh".to_owned())
                        .label(tr("Refresh"))
                        .outline()
                        .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                )
                .when(can_create, |this| {
                    this.child(
                        focus_button("consumer-create")
                            .label(tr("Create Consumer…"))
                            .main_action()
                            .disabled(!self.create_ready())
                            .debug_selector(|| "consumer-create".to_owned())
                            .on_click(cx.listener(|view, _, window, cx| view.open_create_dialog(window, cx))),
                    )
                }),
        );
        let owner = cx.weak_entity();
        let pager = self.paging.render(
            ["consumer-prev-page", "consumer-next-page"],
            false,
            move |next, _, cx| {
                let _ = owner.update(cx, |view, cx| {
                    let page = view.store.page;
                    view.store.set_page(if next {
                        page.saturating_add(1)
                    } else {
                        page.saturating_sub(1)
                    });
                    view.sync_table(cx);
                });
            },
            cx,
        );
        div()
            .id("consumers-page")
            .size_full()
            .min_w_0()
            .whitespace_normal()
            .px(crate::components::app_shell::page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .when(partial, |this| {
                this.child(
                    states::notice(states::NoticeTone::Warning, tr("Partial Consumer inventory — failed targets are not inferred as zero or offline."), cx),
                )
            })
            .when(self.mutation_status.is_some() || self.mutation_outcome.is_some(), |this| {
                this.child(
                    div()
                        .id("consumer-result-notices")
                        .debug_selector(|| "consumer-result-notices".to_owned())
                        .w_full()
                        .min_w_0()
                        .flex_shrink_0()
                        .max_h(window.viewport_size().height / 4.)
                        .overflow_y_scroll()
                        .child(
                            div().flex().flex_col().gap_3()
                                .when_some(self.mutation_status.as_ref(), |body, status| {
                                    body.child(states::notice(states::NoticeTone::for_command(self.mutation_replay_blocked), status.to_string(), cx))
                                })
                                .when_some(self.mutation_outcome.clone(), |body, outcome| {
                                    body.child(render_consumer_outcome(&outcome, div().p_3(), |index, _| format!("consumer-mutation-target-{index}"), cx))
                                }),
                        ),
                )
            })
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .text_sm()
                    .text_color(cx.palette().secondary_text)
                    .child(
                        div()
                            .flex()
                            .flex_wrap()
                            .items_center()
                            .gap_2()
                            .child(div().min_w_0().whitespace_normal().child(tr_format!(
                                "Consumer reads: %{scope}",
                                scope = query_scope_description(self.query_scope, &connection),
                            )))
                            .children(query_scope_switch(self.query_scope, connection.scope).map(|(label, scope)| {
                                focus_button("consumer-query-scope")
                                    .debug_selector(|| "consumer-query-scope".to_owned())
                                    .label(tr(label))
                                    .small()
                                    .outline()
                                    .on_click(cx.listener(move |view, _, window, cx| {
                                        view.apply_query_scope(scope, window, cx);
                                    }))
                            })),
                    )
                    .child(
                        div()
                            .mt_1()
                            .w_full()
                            .min_w_0()
                            .whitespace_normal()
                            .text_xs()
                            .text_color(cx.palette().auxiliary_text)
                            .debug_selector(|| "consumer-read-description".to_owned())
                            .child(tr("Configuration and diagnostics use verified Broker Direct targets. Mutation capability follows the configured connection.")),
                    ),
            )
            .when_some(initial_error, |this, error| {
                this.child(
                    div().p_3().child(error).child(
                        focus_button("consumer-retry-inventory")
                            .label(tr("Retry"))
                            .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                    ),
                )
            })
            .child(detail_host::split(&self.detail_host, list_panel::panel(
                Some(toolbar),
                body,
                Some(pager),
                cx,
            ).debug_selector(|| "consumer-inventory-table".to_owned()), window, cx))
    }
}

/// Shows the result of each Broker. The cleanup of internal Topics is a separate list, because a
/// deleted group can still leave them behind.
pub(super) fn render_consumer_outcome(
    outcome: &ConsumerMutationReport,
    container: gpui::Div,
    target_id: fn(usize, bool) -> String,
    cx: &gpui::App,
) -> impl IntoElement {
    let palette = cx.palette();
    let rows = |cleanup: bool| {
        outcome
            .targets
            .iter()
            .enumerate()
            .filter(move |(_, target)| (target.stage == ConsumerFailureStage::Cleanup) == cleanup)
            .map(|(index, target)| {
                let applied = target.applied;
                let result = if applied {
                    StepResult::Applied
                } else if target.is_unconfirmed() {
                    StepResult::Unconfirmed
                } else {
                    StepResult::NotApplied
                };
                let reason = (!applied).then(|| {
                    let stage = failure_stage_label(target.stage);
                    match target.failure {
                        Some(code) => format!("{stage} · {}", failure_code_label(code)),
                        None => stage.to_owned(),
                    }
                });
                outcome::step(target.target.clone(), result, reason, cx)
                    .debug_selector(move || target_id(index, applied))
            })
            .collect::<Vec<_>>()
    };
    let cleanup = rows(true);
    container
        .w_full()
        .min_w_0()
        .rounded(metrics::CONTROL_RADIUS)
        .bg(palette.faint)
        .flex()
        .flex_col()
        .child(
            div()
                .text_sm()
                .font_semibold()
                .text_color(palette.heading)
                .child(tr_format!(
                    "%{status}: %{applied}/%{total} Broker targets applied",
                    status = if outcome.is_complete_success() {
                        tr_context("consumer.mutation.complete", "Complete")
                    } else if !outcome.has_applied_effects() && outcome.has_unconfirmed_effects() {
                        tr("Unconfirmed")
                    } else if !outcome.has_applied_effects() {
                        tr("Rejected")
                    } else {
                        tr("Partial")
                    },
                    applied = outcome.applied_count(),
                    total = outcome.target_count(),
                )),
        )
        .children(rows(false))
        .when(!cleanup.is_empty(), |list| {
            list.child(
                div()
                    .mt_2()
                    .text_sm()
                    .font_semibold()
                    .text_color(palette.heading)
                    .child(tr("Cleanup of internal Topics")),
            )
            .children(cleanup)
        })
}

pub(super) fn failure_stage_label(stage: ConsumerFailureStage) -> &'static str {
    match stage {
        ConsumerFailureStage::Inventory => tr("Group list"),
        ConsumerFailureStage::Clients => tr("Clients"),
        ConsumerFailureStage::Progress => tr("Progress"),
        ConsumerFailureStage::Configuration => tr("Configuration"),
        ConsumerFailureStage::ConnectionObservation => tr("Connection check"),
        ConsumerFailureStage::PreflightAborted => tr("Not started, because a check failed"),
        ConsumerFailureStage::Mutation => tr("Change"),
        ConsumerFailureStage::Cleanup => tr("Cleanup"),
        ConsumerFailureStage::Reload => tr("Reload"),
    }
}

pub(super) fn failure_code_label(code: ConsumerFailureCode) -> &'static str {
    match code {
        ConsumerFailureCode::NotFound => tr("not found"),
        ConsumerFailureCode::Unavailable => tr("not available"),
        ConsumerFailureCode::Unsupported => tr("not supported by the Broker"),
        ConsumerFailureCode::Conflict => tr("refused because of a conflict"),
        ConsumerFailureCode::InvalidData => tr("invalid answer"),
        ConsumerFailureCode::Authorization => tr("permission denied"),
        ConsumerFailureCode::NotApplied => tr("not run"),
    }
}

/// The other source for consumer reads. A connection without a Proxy has one source only.
pub(super) fn query_scope_switch(
    scope: rocketmq_dashboard_common::ConsumerQueryScope,
    connection: rocketmq_dashboard_common::ConnectionScope,
) -> Option<(&'static str, rocketmq_dashboard_common::ConsumerQueryScope)> {
    use rocketmq_dashboard_common::{ConnectionScope, ConsumerQueryScope};
    match (connection, scope) {
        (ConnectionScope::NameServer, _) => None,
        (ConnectionScope::Proxy, ConsumerQueryScope::Configured) => {
            Some(("Read from the Brokers", ConsumerQueryScope::BrokerDirect))
        }
        (ConnectionScope::Proxy, ConsumerQueryScope::BrokerDirect) => {
            Some(("Read through the Proxy", ConsumerQueryScope::Configured))
        }
    }
}

pub(super) fn query_scope_description(
    scope: rocketmq_dashboard_common::ConsumerQueryScope,
    snapshot: &rocketmq_dashboard_common::ConnectionSnapshot,
) -> String {
    use rocketmq_dashboard_common::{ConnectionScope, ConsumerQueryScope};
    match (scope, snapshot.scope) {
        (ConsumerQueryScope::Configured, ConnectionScope::Proxy) => tr_format!(
            "Proxy · %{address}",
            address = snapshot.proxy.as_deref().unwrap_or_else(|| tr("no Proxy selected"))
        ),
        (ConsumerQueryScope::Configured, ConnectionScope::NameServer) | (ConsumerQueryScope::BrokerDirect, _) => {
            tr_format!(
                "Broker Direct · NameServer %{address}",
                address = snapshot.nameserver.as_deref().unwrap_or_else(|| tr("not selected"))
            )
        }
    }
}

pub(super) fn category_label(category: ConsumerCategory) -> &'static str {
    match category {
        ConsumerCategory::Application => tr("Application"),
        ConsumerCategory::System => tr("System"),
        ConsumerCategory::Unknown => tr("Unknown"),
    }
}

pub(super) fn connection_label(
    observation: &ConsumerObservation<ConsumerConnectionState>,
    language: Language,
) -> &'static str {
    match observation {
        ConsumerObservation::Complete(ConsumerConnectionState::Connected) => language.translate("Connected"),
        ConsumerObservation::Complete(ConsumerConnectionState::Disconnected) => language.translate("Disconnected"),
        ConsumerObservation::Partial { .. } => language.partial_observation(),
        ConsumerObservation::Unknown { .. } => language.translate("Unknown"),
    }
}

pub(super) fn connection_status(observation: &ConsumerObservation<ConsumerConnectionState>, cx: &App) -> Div {
    let tone = match observation {
        ConsumerObservation::Complete(ConsumerConnectionState::Connected) => BadgeTone::Success,
        ConsumerObservation::Partial { .. } => BadgeTone::Warning,
        ConsumerObservation::Complete(ConsumerConnectionState::Disconnected) | ConsumerObservation::Unknown { .. } => {
            BadgeTone::Neutral
        }
    };
    status_badge::dot(connection_label(observation, Language::current()), tone, cx)
}

/// An observed amount with separators between thousands.
pub(super) fn observed_count<T: Copy + Into<i128>>(observation: &ConsumerObservation<T>) -> String {
    match observation {
        ConsumerObservation::Complete(value) => grouped(*value),
        ConsumerObservation::Partial { value, .. } => tr_format!("Partial (%{value})", value = grouped(*value)),
        ConsumerObservation::Unknown { .. } => tr("Unknown").into(),
    }
}

pub(super) fn observed_value<T: std::fmt::Display>(observation: &ConsumerObservation<T>) -> String {
    match observation {
        ConsumerObservation::Complete(value) => value.to_string(),
        ConsumerObservation::Partial { value, .. } => tr_format!("Partial (%{value})", value = value,),
        ConsumerObservation::Unknown { .. } => tr("Unknown").into(),
    }
}

#[cfg(test)]
mod environment_tests {
    use super::*;
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[test]
    fn partial_connection_is_an_observation_in_both_languages() {
        let observation = ConsumerObservation::Partial {
            value: ConsumerConnectionState::Connected,
            successful_target_count: 1,
            failures: vec![],
        };
        assert_eq!(connection_label(&observation, Language::English), "Partial");
        assert_eq!(connection_label(&observation, Language::SimplifiedChinese), "不完整");
    }

    #[gpui::test]
    fn environment_clear_retains_consumer_write_owners_and_clears_detail_data(cx: &mut gpui::TestAppContext) {
        cx.update(gpui_component::init);
        let (view, cx) = cx.add_window_view(|window, cx| ConsumersView::new(window, AppServices::default(), 10, cx));
        let (complete_create, create_completion) = tokio::sync::oneshot::channel::<()>();
        let (complete_detail, detail_completion) = tokio::sync::oneshot::channel::<()>();
        let completed = Arc::new(AtomicUsize::new(0));
        let create_completed = completed.clone();
        let detail_completed = completed.clone();
        cx.update(|window, app| {
            view.update(app, |view, cx| {
                view.mutation_task = Some(cx.spawn(async move |_, _| {
                    create_completion.await.unwrap();
                    create_completed.fetch_add(1, Ordering::SeqCst);
                }));
                let group = ConsumerIdentity::parse("same-group").unwrap();
                let detail = cx.new(|cx| {
                    ConsumerDetail::new(
                        AppServices::default(),
                        10,
                        group.clone(),
                        ConsumerTab::Progress,
                        Vec::new(),
                        rocketmq_dashboard_common::ConsumerCapabilities::for_scope(
                            rocketmq_dashboard_common::ConnectionScope::NameServer,
                        ),
                        Default::default(),
                        cx,
                    )
                });
                detail.update(cx, |detail, cx| {
                    detail.store.progress.replace(ConsumerObservation::Complete(
                        rocketmq_dashboard_common::ConsumerProgress::from_rows(group, Vec::new()),
                    ));
                    detail.set_mutation_task_for_test(Some(cx.spawn(async move |owner, cx| {
                        detail_completion.await.unwrap();
                        detail_completed.fetch_add(1, Ordering::SeqCst);
                        let _ = owner.update(cx, |detail, cx| {
                            detail.set_mutation_task_for_test(None);
                            cx.notify();
                        });
                    })));
                });
                view.detail = Some(detail);
                view.clear_for_environment(11, window, cx);
                assert!(view.mutation_task.is_some());
                assert!(view.detail.is_none());
                assert_eq!(view.pending_details.len(), 1);
                assert!(
                    view.pending_details[0]
                        .0
                        .read(cx)
                        .store
                        .progress
                        .state
                        .value()
                        .is_none()
                );
                assert!(
                    view.pending_details[0]
                        .0
                        .read(cx)
                        .store
                        .diagnostic
                        .state
                        .value()
                        .is_none()
                );
            })
        });
        complete_create.send(()).unwrap();
        complete_detail.send(()).unwrap();
        cx.run_until_parked();
        assert_eq!(completed.load(Ordering::SeqCst), 2);
        cx.update(|_, app| assert!(view.read(app).pending_details.is_empty()));
    }
}
