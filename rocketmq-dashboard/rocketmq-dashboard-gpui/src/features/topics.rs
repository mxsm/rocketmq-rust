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

//! Real Topic inventory Table, applied filters, and bounded typed Sheet.

use std::collections::BTreeMap;

use crate::i18n::tr;
use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Entity, EventEmitter, Focusable as _, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, Styled as _, Subscription, Task, WeakEntity, Window, div, px,
};
use gpui_component::{
    Disableable as _, StyledExt as _,
    button::ButtonVariants as _,
    input::{InputEvent, InputState},
    select::{Select, SelectEvent},
    table::{Column, TableDelegate, TableEvent, TableState},
};
use rocketmq_dashboard_common::{
    SortDirection, TopicCategory, TopicCompleteness, TopicFailureCode, TopicFailureStage, TopicIdentity,
    TopicInventoryItem, TopicMessageType, TopicPermission, TopicSortKey, TopicTargetFailure,
};

use crate::{
    components::{
        choice::{Choice, Picker, choice, picker},
        detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
        figures::grouped,
        focus_button::{MainAction as _, focus_button},
        list_panel::{self, Paging},
        states,
        status_badge::{self, BadgeTone},
        table_columns::{self, OPEN, ResourceTable, SortOrder, TableColumns, number, text},
    },
    features::{
        topic_detail::{TopicDetail, TopicDetailIntent},
        topic_dialogs::{TopicDialogForm, TopicDialogKind, TopicEditDraft, TopicSendDraft, current_epoch_millis},
        topics_store::{TopicCountEvidence, TopicsStore},
    },
    route::{AppRoute, TopicTab},
    services::AppServices,
    state::Loadable,
    theme::{ActivePalette as _, NumericText as _},
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TopicsIntent {
    Navigate(AppRoute),
    ReplaceRoute(AppRoute),
    /// Opens the message search with this Topic. Nothing is searched yet.
    QueryMessages(TopicIdentity),
    /// Opens the dead-letter search with this consumer group. Nothing is searched yet.
    QueryDlq(String),
    SheetClosed,
}

struct TopicTableDelegate {
    columns: TableColumns,
    rows: Vec<TopicInventoryItem>,
    loading: bool,
    owner: Option<WeakEntity<TopicsView>>,
}

impl TopicTableDelegate {
    fn new(cx: &App) -> Self {
        Self {
            columns: TableColumns::new(
                [
                    text("topic", "Topic", 254.).sortable(),
                    text("category", "Category", 112.).sortable(),
                    text("message-type", "Message type", 140.).sortable(),
                    text("clusters", "Clusters", 120.).optional(4),
                    text("brokers", "Brokers", 106.).optional(2),
                    number("read-queues", "Read", 84.).sortable(),
                    number("write-queues", "Write", 84.).sortable(),
                    text("permission", "Permission", 108.).optional(3),
                    text("ordered", "Ordered", 82.).optional(1),
                    text("actions", "Actions", 78.),
                ],
                cx,
            )
            .with_compact([
                text("topic", "Topic", 190.).sortable(),
                text("message-type", "Message type", 142.).sortable(),
                number("read-queues", "Read", 88.).sortable(),
                number("write-queues", "Write", 88.).sortable(),
                OPEN,
            ]),
            rows: Vec::new(),
            loading: true,
            owner: None,
        }
    }
}

impl ResourceTable for TopicTableDelegate {
    type Key = rocketmq_dashboard_common::TopicIdentity;

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(|row| row.identity.clone())
    }
}

impl TableDelegate for TopicTableDelegate {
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
            "topic" => {
                let owner = self.owner.clone();
                return table_columns::identifier(
                    ("copy-topic-row", row),
                    item.identity.as_str().to_owned(),
                    move |value, window, cx| {
                        if let Some(owner) = &owner {
                            let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
                        }
                    },
                );
            }
            "category" => category_label(item.category).into(),
            "message-type" => {
                return self
                    .columns
                    .cell_with(column, div().flex().child(message_type_badge(item.message_type, cx)));
            }
            "clusters" => compact_names(&item.clusters),
            "brokers" => compact_names(&item.brokers),
            "read-queues" => optional_number(item.read_queue_count),
            "write-queues" => optional_number(item.write_queue_count),
            "permission" => permission_label(item.permission),
            "ordered" => item.ordered.map_or_else(
                || tr("Unknown").into(),
                |value| if value { tr("Yes") } else { tr("No") }.into(),
            ),
            _ => {
                return div()
                    .child(
                        table_columns::open_button(&self.columns, ("open-topic-row", row))
                            .debug_selector(move || format!("open-topic-row-{row}"))
                            .on_click({
                                let owner = self.owner.clone();
                                move |_, window, cx| {
                                    if let Some(owner) = &owner {
                                        let _ = owner.update(cx, |view, cx| {
                                            view.open_row(row, TopicTab::Overview, true, window, cx);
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
        table_columns::empty(tr("No Topics match the applied filters."), cx)
    }
}

pub struct TopicsView {
    pub(super) services: AppServices,
    pub(super) revision: u64,
    pub store: TopicsStore,
    /// Filtering and sorting a large list takes longer than a frame, so `sync_table` keeps the result.
    paging: Paging,
    counts: BTreeMap<TopicCategory, TopicCountEvidence>,
    keyword: Entity<InputState>,
    category: Entity<Picker<Option<TopicCategory>>>,
    message_type: Entity<Picker<Option<TopicMessageType>>>,
    table: Entity<TableState<TopicTableDelegate>>,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    _columns: [Subscription; 2],
    pub(super) detail: Option<Entity<TopicDetail>>,
    detail_subscription: Option<Subscription>,
    _subscriptions: [Subscription; 4],
    inventory_task: Option<Task<()>>,
    pub(super) mutation_task: Option<Task<()>>,
    pub(super) dialog_form: Option<Entity<TopicDialogForm>>,
    pending_route: Option<(String, TopicTab)>,
    detail_host: DetailHost,
}

impl EventEmitter<TopicsIntent> for TopicsView {}

impl DetailPage for TopicsView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, close: DetailClose, window: &mut Window, cx: &mut Context<Self>) {
        self.detail = None;
        self.detail_subscription = None;
        self.store.close_detail();
        if self.store.take_focus_restore() {
            self.table.focus_handle(cx).focus(window);
        }
        if close == DetailClose::Dismissed {
            cx.emit(TopicsIntent::SheetClosed);
        }
        cx.notify();
    }
}

impl TopicsView {
    #[cfg(test)]
    #[allow(clippy::type_complexity)]
    pub(crate) fn filters_for_test(
        &self,
    ) -> (
        Entity<InputState>,
        Entity<Picker<Option<TopicCategory>>>,
        Entity<Picker<Option<TopicMessageType>>>,
    ) {
        (self.keyword.clone(), self.category.clone(), self.message_type.clone())
    }

    #[cfg(test)]
    pub(crate) fn detail_for_test(&self) -> Option<Entity<TopicDetail>> {
        self.detail.clone()
    }

    #[cfg(test)]
    pub(crate) fn has_inline_detail(&self) -> bool {
        self.detail_host.is_inline()
    }

    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let keyword = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder(crate::i18n::placeholder("Search Topic name", window, cx))
                // Enter searches. It must not reach the text as a line break.
                .validate(|text, _| !text.contains(['\r', '\n']))
        });
        let table = cx.new(|cx| {
            TableState::new(TopicTableDelegate::new(cx), window, cx)
                .col_resizable(true)
                .sortable(false)
                .col_selectable(false)
                .row_selectable(true)
        });
        let category = picker(
            [
                TopicCategory::Application,
                TopicCategory::Retry,
                TopicCategory::Dlq,
                TopicCategory::System,
                TopicCategory::Unknown,
            ]
            .into_iter()
            .fold(vec![choice("All categories", None)], |mut choices, category| {
                choices.push(choice(category_key(category), Some(category)));
                choices
            }),
            &None,
            window,
            cx,
        );
        let message_type = picker(
            [
                TopicMessageType::Normal,
                TopicMessageType::Delay,
                TopicMessageType::Fifo,
                TopicMessageType::Transaction,
                TopicMessageType::Unspecified,
                TopicMessageType::Unknown,
            ]
            .into_iter()
            .fold(vec![choice("All message types", None)], |mut choices, message_type| {
                choices.push(choice(message_type_key(message_type), Some(message_type)));
                choices
            }),
            &None,
            window,
            cx,
        );
        let subscriptions = [
            cx.subscribe_in(
                &category,
                window,
                |view, _, event: &SelectEvent<Vec<Choice<Option<TopicCategory>>>>, _, cx| {
                    let SelectEvent::Confirm(value) = event;
                    view.store.draft_filter.category = value.flatten();
                    cx.notify();
                },
            ),
            cx.subscribe_in(
                &message_type,
                window,
                |view, _, event: &SelectEvent<Vec<Choice<Option<TopicMessageType>>>>, _, cx| {
                    let SelectEvent::Confirm(value) = event;
                    view.store.draft_filter.message_type = value.flatten();
                    cx.notify();
                },
            ),
            cx.subscribe_in(&keyword, window, |view, input, event: &InputEvent, _, cx| match event {
                InputEvent::Change => {
                    view.store.draft_filter.keyword = input.read(cx).value().to_string();
                    cx.notify();
                }
                InputEvent::PressEnter { .. } => view.search(cx),
                InputEvent::Focus | InputEvent::Blur => {}
            }),
            cx.subscribe_in(&table, window, |view, _, event: &TableEvent, window, cx| {
                if let TableEvent::DoubleClickedRow(row) = event {
                    view.open_row(*row, TopicTab::Overview, true, window, cx);
                }
            }),
        ];
        let columns = TableColumns::observe(&table, cx);
        let view = Self {
            session_owner: services.current_session(),
            access_task: None,
            _columns: columns,
            services,
            revision,
            store: TopicsStore::default(),
            paging: Paging::EMPTY,
            counts: TopicsStore::default().category_counts(),
            keyword,
            category,
            message_type,
            table,
            detail: None,
            detail_subscription: None,
            _subscriptions: subscriptions,
            inventory_task: None,
            mutation_task: None,
            dialog_form: None,
            pending_route: None,
            detail_host: DetailHost::default(),
        };
        let owner = cx.entity().downgrade();
        view.table.update(cx, |table, _| {
            let delegate = table.delegate_mut();
            delegate.owner = Some(owner.clone());
            delegate.columns.on_sort(move |key, _, cx| {
                let key = match key {
                    "category" => TopicSortKey::Category,
                    "message-type" => TopicSortKey::MessageType,
                    "read-queues" => TopicSortKey::ReadQueues,
                    "write-queues" => TopicSortKey::WriteQueues,
                    _ => TopicSortKey::Name,
                };
                let _ = owner.update(cx, |view, cx| {
                    view.store.sort_by(key);
                    view.sync_table(cx);
                    cx.notify();
                });
            });
        });
        view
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

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        let loaded = !matches!(self.store.inventory.state, Loadable::Idle);
        if revision != self.revision {
            self.revision = revision;
            self.store.invalidate();
            if let Some(detail) = &self.detail {
                detail.update(cx, |detail, cx| detail.set_revision(revision, cx));
            }
        }
        if loaded {
            self.refresh(cx);
        }
    }

    pub fn clear_for_environment(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.revision = revision;
        self.inventory_task = None;
        self.pending_route = None;
        self.detail_subscription = None;
        self.detail = None;
        self.detail_host.clear(window, cx);
        if let Some(form) = self.dialog_form.take() {
            form.update(cx, |form, cx| form.clear_sensitive(window, cx));
        }
        self.store.inventory.clear();
        self.store.close_detail();
        self.reset(window, cx);
        self.table.update(cx, |table, cx| table.clear_selection(cx));
    }

    pub fn ensure_loaded(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.store.inventory.state, Loadable::Idle) {
            self.refresh_in(window, cx);
        }
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.begin_inventory(self.revision) else {
            return;
        };
        self.sync_table(cx);
        let services = self.services.clone();
        self.inventory_task = Some(cx.spawn(async move |this, cx| {
            let result = services.topic_inventory(request.scope).await;
            let _ = this.update(cx, |view, cx| {
                view.store.finish_inventory(request, view.revision, result);
                view.sync_table(cx);
                view.sync_detail_stale(cx);
                cx.notify();
            });
        }));
    }

    pub(super) fn refresh_in(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(request) = self.store.begin_inventory(self.revision) else {
            return;
        };
        self.sync_table(cx);
        let services = self.services.clone();
        self.inventory_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.topic_inventory(request.scope).await;
            let _ = this.update_in(cx, |view, window, cx| {
                view.store.finish_inventory(request, view.revision, result);
                view.sync_table(cx);
                view.sync_detail_stale(cx);
                view.open_pending_route(window, cx);
                cx.notify();
            });
        }));
    }

    /// The Topics in memory. This starts no request.
    pub(crate) fn loaded(&self) -> Option<&[TopicInventoryItem]> {
        self.store
            .inventory
            .state
            .value()
            .map(|inventory| inventory.items.as_slice())
    }

    /// Fills in the search field of the list and applies it.
    pub(crate) fn search_for(&mut self, text: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.keyword
            .update(cx, |input, cx| input.set_value(text.to_owned(), window, cx));
        self.store.draft_filter.keyword = text.to_owned();
        self.search(cx);
    }

    pub fn open_route(&mut self, topic: &str, tab: TopicTab, window: &mut Window, cx: &mut Context<Self>) {
        let Ok(identity) = rocketmq_dashboard_common::TopicIdentity::parse(topic.to_owned()) else {
            return;
        };
        if let Some(item) = self.store.find(&identity) {
            self.open_item(item, tab, false, window, cx);
        } else if matches!(
            self.store.inventory.state,
            Loadable::Idle | Loadable::InitialLoading | Loadable::Refreshing(_)
        ) {
            self.pending_route = Some((topic.to_owned(), tab));
            self.refresh_in(window, cx);
        }
    }

    pub fn close_detail(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending_route = None;
        detail_host::close(self, DetailClose::Superseded, window, cx);
    }

    #[cfg(test)]
    pub fn row_focus_is_focused(&self, window: &Window, cx: &App) -> bool {
        self.table.focus_handle(cx).is_focused(window)
    }

    #[cfg(test)]
    pub(crate) fn dialog_form_for_test(&self) -> Option<Entity<TopicDialogForm>> {
        self.dialog_form.clone()
    }

    fn open_pending_route(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some((topic, tab)) = self.pending_route.take() else {
            return;
        };
        let Ok(identity) = rocketmq_dashboard_common::TopicIdentity::parse(topic) else {
            return;
        };
        if let Some(item) = self.store.find(&identity) {
            self.open_item(item, tab, false, window, cx);
        }
    }

    fn open_row(&mut self, row: usize, tab: TopicTab, emit_route: bool, window: &mut Window, cx: &mut Context<Self>) {
        let Some(item) = self.store.visible_page().items.get(row).cloned() else {
            return;
        };
        self.open_item(item, tab, emit_route, window, cx);
    }

    fn open_item(
        &mut self,
        item: TopicInventoryItem,
        tab: TopicTab,
        emit_route: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        detail_host::close(self, DetailClose::Superseded, window, cx);
        let Ok(route) = self.store.open(item.clone(), tab) else {
            return;
        };
        let Some(selected) = self.store.detail.as_ref().map(|detail| detail.selected.clone()) else {
            return;
        };
        table_columns::select(&self.table, &item.identity, cx);
        self.table.focus_handle(cx).focus(window);
        let detail =
            cx.new(|cx| TopicDetail::new_with_selection(self.services.clone(), self.revision, selected, tab, cx));
        let detail_topic = item.identity.clone();
        self.detail_subscription = Some(cx.subscribe_in(
            &detail,
            window,
            move |view, _, event: &TopicDetailIntent, window, cx| match event {
                TopicDetailIntent::SelectionEvidenceUpdated {
                    revision,
                    topic,
                    selected,
                } => {
                    if *revision == view.revision
                        && topic == &detail_topic
                        && view.store.sync_detail_selection_evidence(topic, selected.clone())
                    {
                        cx.notify();
                    }
                }
                TopicDetailIntent::ReplaceRoute(route) => cx.emit(TopicsIntent::ReplaceRoute(route.clone())),
                TopicDetailIntent::QueryMessages(topic) => cx.emit(TopicsIntent::QueryMessages(topic.clone())),
                TopicDetailIntent::QueryDlq(group) => cx.emit(TopicsIntent::QueryDlq(group.clone())),
                TopicDetailIntent::NavigateConsumer(route) => cx.emit(TopicsIntent::Navigate(route.clone())),
                TopicDetailIntent::EditTarget { target, targets } => {
                    let topic = detail_topic.clone();
                    let Some(draft) = TopicEditDraft::new(topic, target, targets.clone()) else {
                        return;
                    };
                    view.open_topic_dialog(TopicDialogKind::Edit(draft), window, cx);
                }
                TopicDetailIntent::Send(topic) => {
                    view.open_topic_dialog(TopicDialogKind::Send(TopicSendDraft::new(topic.clone())), window, cx)
                }
                TopicDetailIntent::DeleteTopic { topic, clusters } => view.open_topic_dialog(
                    TopicDialogKind::DeleteTopic {
                        topic: topic.clone(),
                        clusters: clusters.clone(),
                    },
                    window,
                    cx,
                ),
                TopicDetailIntent::DeleteBroker { topic, target } => view.open_topic_dialog(
                    TopicDialogKind::DeleteBroker {
                        topic: topic.clone(),
                        target: target.clone(),
                    },
                    window,
                    cx,
                ),
                TopicDetailIntent::ResetOffset {
                    topic,
                    consumer_group,
                    clusters,
                } => view.open_topic_dialog(
                    TopicDialogKind::ResetOffset {
                        topic: topic.clone(),
                        consumer_group: consumer_group.clone(),
                        clusters: clusters.clone(),
                        timestamp: current_epoch_millis(),
                        force: false,
                    },
                    window,
                    cx,
                ),
                TopicDetailIntent::SkipAccumulated {
                    topic,
                    consumer_group,
                    clusters,
                } => view.open_topic_dialog(
                    TopicDialogKind::SkipAccumulated {
                        topic: topic.clone(),
                        consumer_group: consumer_group.clone(),
                        clusters: clusters.clone(),
                    },
                    window,
                    cx,
                ),
            },
        ));
        self.detail = Some(detail.clone());
        detail_host::open(
            self,
            DetailView::new(|| tr("Topic details").into(), px(760.), move |_, _| detail.clone()).filling(),
            window,
            cx,
        );
        if emit_route {
            cx.emit(TopicsIntent::Navigate(route));
        }
    }

    pub(super) fn sync_detail_stale(&mut self, cx: &mut Context<Self>) {
        let selection = self.store.detail.as_ref().map(|detail| detail.selected.clone());
        if let (Some(detail), Some(selected)) = (&self.detail, selection) {
            detail.update(cx, |detail, cx| detail.sync_inventory_selection(selected, cx));
        }
    }

    pub(super) fn sync_table(&mut self, cx: &mut Context<Self>) {
        let page = self.store.visible_page();
        self.paging = Paging::Counted {
            page: page.page,
            pages: page.page_count,
            matches: page.total,
        };
        self.counts = self.store.category_counts();
        let loading = matches!(self.store.inventory.state, Loadable::InitialLoading);
        let sorted = match self.store.sort.key {
            TopicSortKey::Name => "topic",
            TopicSortKey::Category => "category",
            TopicSortKey::MessageType => "message-type",
            TopicSortKey::ReadQueues => "read-queues",
            TopicSortKey::WriteQueues => "write-queues",
        };
        let order = match self.store.sort.direction {
            SortDirection::Ascending => SortOrder::Ascending,
            SortDirection::Descending => SortOrder::Descending,
        };
        table_columns::update_rows(&self.table, cx, |table| {
            table.columns.set_sort(sorted, order);
            table.rows = page.items;
            table.loading = loading;
        });
    }

    fn search(&mut self, cx: &mut Context<Self>) {
        self.store.search();
        self.sync_table(cx);
        cx.notify();
    }

    fn reset(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.store.reset_filters();
        self.keyword.update(cx, |input, cx| input.set_value("", window, cx));
        self.category
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.message_type
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.sync_table(cx);
        cx.notify();
    }
}

impl Render for TopicsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let refreshing = matches!(self.store.inventory.state, Loadable::Refreshing(_));
        let initial_error = match &self.store.inventory.state {
            Loadable::Failed { previous: None, error } => Some(error.localized_summary().to_owned()),
            _ => None,
        };
        let refresh_error = match &self.store.inventory.state {
            Loadable::Failed {
                previous: Some(_),
                error,
            } => Some((error.localized_summary().to_owned(), error.is_retryable())),
            _ => None,
        };
        let partial = self
            .store
            .inventory
            .state
            .value()
            .is_some_and(|inventory| matches!(inventory.completeness, TopicCompleteness::Partial { .. }));
        let partial_failures = self
            .store
            .inventory
            .state
            .value()
            .map(|inventory| inventory.failures.iter().map(failure_text).collect::<Vec<_>>())
            .unwrap_or_default();
        let unapplied = self.store.has_unapplied_filters();
        let create_enabled = self.store.inventory.state.value().is_some_and(|inventory| {
            matches!(inventory.completeness, TopicCompleteness::Complete) && !inventory.targets.is_empty()
        });
        let body = if let Some(error) = initial_error {
            states::error_state(
                tr("Topic inventory unavailable"),
                &error,
                Some(cx.listener(|view, _, _, cx| view.refresh(cx))),
                None::<states::NoAction>,
                cx,
            )
        } else {
            table_columns::frame(&self.table, {
                let owner = cx.weak_entity();
                move |row, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.open_row(row, TopicTab::Overview, true, window, cx));
                }
            })
        };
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
        let body = div().relative().size_full().child(body).children(fitting);
        let toolbar = list_panel::toolbar(
            div()
                .child(list_panel::search_field(&self.keyword, cx))
                .child(div().w(px(140.)).child(Select::new(&self.category)))
                .child(div().w(px(180.)).child(Select::new(&self.message_type)))
                .child(
                    focus_button("topic-search")
                        .label(tr("Search"))
                        .debug_selector(|| "topic-search".to_owned())
                        .map(|button| {
                            if unapplied {
                                button.main_action()
                            } else {
                                button.outline()
                            }
                        })
                        .on_click(cx.listener(|view, _, _, cx| view.search(cx))),
                )
                .child(
                    focus_button("topic-reset")
                        .label(tr("Reset"))
                        .ghost()
                        .debug_selector(|| "topic-reset".to_owned())
                        .on_click(cx.listener(|view, _, window, cx| view.reset(window, cx))),
                )
                .when(unapplied, |filters| {
                    filters.child(
                        div()
                            .debug_selector(|| "topic-filters-unapplied".to_owned())
                            .text_xs()
                            .text_color(cx.palette().warning.base)
                            .child(tr("Press Search to apply the filters.")),
                    )
                }),
            div()
                .child(
                    focus_button("topic-refresh")
                        .label(if refreshing { tr("Refreshing…") } else { tr("Refresh") })
                        .outline()
                        .disabled(refreshing)
                        .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                )
                .child(
                    focus_button("topic-create")
                        .label(tr("Create Topic"))
                        .main_action()
                        .disabled(!create_enabled)
                        .debug_selector(|| "topic-create".to_owned())
                        .on_click(cx.listener(|view, _, window, cx| view.open_create_dialog(window, cx))),
                ),
        );
        let owner = cx.weak_entity();
        let pager = self.paging.render(
            ["topics-previous", "topics-next"],
            false,
            move |next, _, cx| {
                let _ = owner.update(cx, |view, cx| {
                    let page = view.store.page;
                    view.store.page = if next {
                        page.saturating_add(1)
                    } else {
                        page.saturating_sub(1).max(1)
                    };
                    view.sync_table(cx);
                });
            },
            cx,
        );
        div()
            .id("topics-page")
            .size_full()
            .px(crate::components::app_shell::page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .when(partial, |this| {
                this.child(
                    states::notice(
                        states::NoticeTone::Warning,
                        tr("Partial inventory — counts are lower bounds and missing targets are not assumed empty."),
                        cx,
                    )
                    .children(
                        partial_failures
                            .iter()
                            .map(|line| div().w_full().pl_7().text_xs().child(line.clone())),
                    ),
                )
            })
            .child(render_counts(&self.counts, cx))
            .when_some(refresh_error, |this, (summary, retryable)| {
                this.child(
                    states::notice(states::NoticeTone::Warning, summary, cx).when(retryable, |this| {
                        this.child(
                            focus_button("retry-topic-refresh")
                                .label(tr("Retry"))
                                .outline()
                                .on_click(cx.listener(|view, _, _, cx| view.refresh(cx))),
                        )
                    }),
                )
            })
            .child(detail_host::split(
                &self.detail_host,
                list_panel::panel(Some(toolbar), body, Some(pager), cx).debug_selector(|| "topics-panel".to_owned()),
                window,
                cx,
            ))
    }
}

/// Counts of the whole inventory, whatever the filters are.
fn render_counts(counts: &BTreeMap<TopicCategory, TopicCountEvidence>, cx: &App) -> gpui::Div {
    let palette = cx.palette();
    div()
        .debug_selector(|| "topic-category-counts".to_owned())
        .flex()
        .flex_wrap()
        .gap_x_5()
        .gap_y_1()
        .text_sm()
        .children(counts.iter().map(|(&category, &evidence)| {
            let value = match evidence {
                TopicCountEvidence::Exact(value) => grouped(value as u64),
                TopicCountEvidence::LowerBound(value) => format!("≥ {}", grouped(value as u64)),
                TopicCountEvidence::Unknown => tr("Unknown").into(),
            };
            div()
                .flex()
                .gap_2()
                .child(div().text_color(palette.secondary_text).child(category_label(category)))
                .child(div().numeric().font_semibold().text_color(palette.heading).child(value))
        }))
}

fn compact_names(values: &[String]) -> String {
    match values {
        [] => tr("Unknown").into(),
        [only] => only.clone(),
        [first, ..] => format!("{first} +{}", values.len() - 1),
    }
}

fn optional_number(value: Option<u32>) -> String {
    value.map_or_else(|| tr("Unknown").into(), |value| value.to_string())
}

pub(super) fn permission_label(permission: Option<TopicPermission>) -> String {
    let Some(permission) = permission else {
        return tr("Unknown").into();
    };
    let access = match (permission.can_read(), permission.can_write()) {
        (true, true) => tr("Read, write"),
        (true, false) => tr("Read only"),
        (false, true) => tr("Write only"),
        (false, false) => tr("No access"),
    };
    if permission.inherits() {
        format!("{access} · {}", tr("inherited"))
    } else {
        access.into()
    }
}

const fn category_key(category: TopicCategory) -> &'static str {
    match category {
        TopicCategory::Application => "Application",
        TopicCategory::Retry => "Retry",
        TopicCategory::Dlq => "DLQ",
        TopicCategory::System => "System",
        TopicCategory::Unknown => "Unknown",
    }
}

pub(super) fn category_label(category: TopicCategory) -> &'static str {
    tr(category_key(category))
}

const fn message_type_key(message_type: TopicMessageType) -> &'static str {
    match message_type {
        TopicMessageType::Normal => "Normal",
        TopicMessageType::Delay => "Delay",
        TopicMessageType::Fifo => "FIFO",
        TopicMessageType::Transaction => "Transaction",
        TopicMessageType::Retry => "Retry",
        TopicMessageType::Dlq => "DLQ",
        TopicMessageType::System => "System",
        TopicMessageType::Unspecified => "Unspecified",
        TopicMessageType::Unknown => "Unknown",
    }
}

pub(super) fn message_type_label(message_type: TopicMessageType) -> &'static str {
    tr(message_type_key(message_type))
}

pub(super) fn message_type_badge(message_type: TopicMessageType, cx: &App) -> gpui::Div {
    let tone = match message_type {
        TopicMessageType::Fifo => BadgeTone::Accent,
        TopicMessageType::Transaction => BadgeTone::Info,
        TopicMessageType::Delay => BadgeTone::Warning,
        TopicMessageType::Normal
        | TopicMessageType::Retry
        | TopicMessageType::Dlq
        | TopicMessageType::System
        | TopicMessageType::Unspecified
        | TopicMessageType::Unknown => BadgeTone::Neutral,
    };
    status_badge::render(message_type_label(message_type), tone, cx)
}

/// Names the target of a failed read, what was read and why it failed.
pub(super) fn failure_text(failure: &TopicTargetFailure) -> String {
    format!(
        "{} · {} · {}",
        failure.target,
        topic_failure_stage_label(failure.stage),
        topic_failure_code_label(failure.code)
    )
}

pub(super) fn topic_failure_stage_label(stage: TopicFailureStage) -> &'static str {
    match stage {
        TopicFailureStage::CatalogConfig => tr("Topic list"),
        TopicFailureStage::CatalogRoute => tr("Topic routes"),
        TopicFailureStage::Stats => tr("Queue statistics"),
        TopicFailureStage::Configuration => tr("Configuration"),
        TopicFailureStage::Consumer => tr("Consumers"),
        TopicFailureStage::Mutation => tr("Change"),
        TopicFailureStage::Reload => tr("Reload"),
    }
}

pub(super) fn topic_failure_code_label(code: TopicFailureCode) -> &'static str {
    match code {
        TopicFailureCode::NotFound => tr("Not found"),
        TopicFailureCode::InvalidData => tr("Invalid data"),
        TopicFailureCode::Unavailable => tr("Unavailable"),
        TopicFailureCode::Conflict => tr("Version conflict"),
        TopicFailureCode::Unconfirmed => tr("Unconfirmed; refresh before another attempt"),
    }
}
