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

//! Real Broker inventory Table and typed Sheet navigation.

use crate::i18n::{Message, placeholder, tr};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Div, Entity, EventEmitter, Focusable as _, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, Styled as _, Subscription, Task, WeakEntity, Window, div, px,
};
use gpui_component::{
    Disableable as _,
    input::{InputEvent, InputState},
    select::{Select, SelectEvent},
    table::{Column, TableDelegate, TableEvent, TableState},
};

use rocketmq_dashboard_common::{
    BrokerInventoryFilter, BrokerInventoryItem, BrokerInventorySort, BrokerRole, EndpointAvailability, Observed,
};

use crate::{
    components::{
        choice::{Choice, Picker, choice, picker},
        detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
        figures::rate,
        focus_button::focus_button,
        list_panel::{self, Paging},
        states,
        status_badge::{self, BadgeTone},
        table_columns::{self, OPEN, ResourceTable, SortOrder, TableColumns, number, text},
    },
    features::{
        broker_inspector::{BrokerInspector, BrokerInspectorIntent},
        brokers_store::{BrokerOpenIntent, BrokersStore},
    },
    route::{AppRoute, BrokerTab},
    services::{AppServices, brokers::BrokerCacheInvalidation},
    state::Loadable,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BrokersIntent {
    Navigate(AppRoute),
    ReplaceRoute(AppRoute),
    SheetClosed,
    ConfigApplied(Vec<BrokerCacheInvalidation>),
}

struct BrokerTableDelegate {
    columns: TableColumns,
    rows: Vec<BrokerInventoryItem>,
    loading: bool,
    owner: Option<WeakEntity<BrokersView>>,
}

impl BrokerTableDelegate {
    fn new(cx: &App) -> Self {
        Self {
            columns: TableColumns::new(
                [
                    text("cluster", "Cluster", 116.).sortable(),
                    text("broker", "Broker", 122.).sortable(),
                    number("id", "ID", 42.),
                    text("address", "Address", 166.),
                    text("role", "Role", 80.).sortable(),
                    text("version", "Version", 148.).optional(1),
                    text("availability", "Availability", 120.).sortable(),
                    number("produce-tps", "Produce TPS", 134.).sortable().optional(3),
                    number("consume-tps", "Consume TPS", 146.).sortable().optional(2),
                    text("actions", "Actions", 78.),
                ],
                cx,
            )
            .with_compact([
                text("broker", "Broker", 110.).sortable(),
                number("id", "ID", 50.),
                text("role", "Role", 90.).sortable(),
                text("availability", "Availability", 125.).sortable(),
                number("produce-tps", "Produce TPS", 130.).wide().sortable(),
                OPEN,
            ]),
            rows: Vec::new(),
            loading: true,
            owner: None,
        }
    }
}

impl ResourceTable for BrokerTableDelegate {
    type Key = rocketmq_dashboard_common::BrokerIdentity;

    fn columns_mut(&mut self) -> &mut TableColumns {
        &mut self.columns
    }

    fn row_key(&self, row: usize) -> Option<Self::Key> {
        self.rows.get(row).map(|row| row.identity.clone())
    }
}

impl TableDelegate for BrokerTableDelegate {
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
        row_ix: usize,
        col_ix: usize,
        _: &mut Window,
        cx: &mut Context<TableState<Self>>,
    ) -> impl IntoElement {
        let item = &self.rows[row_ix];
        let value: String = match self.columns.key(col_ix) {
            "cluster" => item.identity.cluster.clone(),
            "broker" => item.identity.broker_name.clone(),
            "id" => item.identity.broker_id.to_string(),
            "address" => {
                let owner = self.owner.clone();
                return table_columns::identifier(
                    ("copy-broker-address", row_ix),
                    item.identity.address.clone(),
                    move |value, window, cx| {
                        if let Some(owner) = &owner {
                            let _ = owner.update(cx, |view, cx| view.copy(value, window, cx));
                        }
                    },
                );
            }
            "role" => role_label(item.role).into(),
            "version" => observed_string(&item.version),
            "availability" => {
                return self.columns.cell_with(col_ix, availability(item.availability, cx));
            }
            "produce-tps" => observed_rate(&item.produce_tps),
            "consume-tps" => observed_rate(&item.consume_tps),
            _ => {
                return div()
                    .child(
                        table_columns::open_button(&self.columns, ("open-broker-row", row_ix))
                            .debug_selector(move || format!("open-broker-row-{row_ix}"))
                            .on_click({
                                let owner = self.owner.clone();
                                move |_, window, cx| {
                                    if let Some(owner) = &owner {
                                        let _ = owner.update(cx, |view, cx| {
                                            view.open_row(row_ix, BrokerTab::Overview, window, cx);
                                        });
                                    }
                                }
                            }),
                    )
                    .into_any_element();
            }
        };
        self.columns.cell(col_ix, value)
    }

    fn render_empty(&mut self, _: &mut Window, cx: &mut Context<TableState<Self>>) -> impl IntoElement {
        table_columns::empty(tr("No Brokers match the current inventory filters."), cx)
    }
}

pub struct BrokersView {
    services: AppServices,
    revision: u64,
    store: BrokersStore,
    keyword: Entity<InputState>,
    cluster: Entity<Picker<Option<String>>>,
    cluster_options: Vec<String>,
    role: Entity<Picker<Option<BrokerRole>>>,
    table: Entity<TableState<BrokerTableDelegate>>,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    _columns: [Subscription; 2],
    inspector: Option<Entity<BrokerInspector>>,
    // A hidden inspector keeps an already accepted write alive until its result arrives.
    pending_inspectors: Vec<(Entity<BrokerInspector>, Subscription)>,
    _subscriptions: [Subscription; 4],
    inspector_subscription: Option<Subscription>,
    pending_route: Option<(String, BrokerTab)>,
    detail_host: DetailHost,
    inventory_task: Option<Task<()>>,
}

impl EventEmitter<BrokersIntent> for BrokersView {}

impl DetailPage for BrokersView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, close: DetailClose, window: &mut Window, cx: &mut Context<Self>) {
        self.store.close_sheet();
        self.inspector = None;
        self.inspector_subscription = None;
        if self.store.take_focus_restore() {
            self.table.focus_handle(cx).focus(window);
        }
        if close == DetailClose::Dismissed {
            cx.emit(BrokersIntent::SheetClosed);
        }
        cx.notify();
    }
}

impl BrokersView {
    #[cfg(test)]
    pub(crate) fn inspector_for_test(&self) -> Option<Entity<BrokerInspector>> {
        self.inspector.clone()
    }

    #[cfg(test)]
    pub(crate) fn table_for_test(&self) -> Entity<TableState<impl ResourceTable + use<>>> {
        self.table.clone()
    }

    #[cfg(test)]
    pub(crate) fn cluster_filter_for_test(&self) -> Entity<Picker<Option<String>>> {
        self.cluster.clone()
    }

    #[cfg(test)]
    pub(crate) fn has_inline_detail(&self) -> bool {
        self.detail_host.is_inline()
    }

    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let keyword = cx.new(|cx| {
            InputState::new(window, cx).placeholder(placeholder("Search cluster, Broker, or address", window, cx))
        });
        let table = cx.new(|cx| {
            TableState::new(BrokerTableDelegate::new(cx), window, cx)
                .col_resizable(true)
                .sortable(false)
                .col_selectable(false)
                .row_selectable(true)
        });
        let cluster = picker(cluster_choices(&[]), &None, window, cx);
        let role = picker(
            vec![
                choice("All roles", None),
                choice("Master", Some(BrokerRole::Master)),
                choice("Slave", Some(BrokerRole::Slave)),
                choice("Unknown", Some(BrokerRole::Unknown)),
            ],
            &None,
            window,
            cx,
        );
        let subscriptions = [
            cx.subscribe_in(
                &cluster,
                window,
                |view, _, event: &SelectEvent<Vec<Choice<Option<String>>>>, _, cx| {
                    let SelectEvent::Confirm(value) = event;
                    let cluster = value.clone().flatten();
                    view.update_filter(|filter| filter.cluster = cluster, cx);
                },
            ),
            cx.subscribe_in(
                &role,
                window,
                |view, _, event: &SelectEvent<Vec<Choice<Option<BrokerRole>>>>, _, cx| {
                    let SelectEvent::Confirm(value) = event;
                    let role = value.flatten();
                    view.update_filter(|filter| filter.role = role, cx);
                },
            ),
            cx.subscribe_in(&keyword, window, |view, input, event: &InputEvent, _, cx| {
                if matches!(event, InputEvent::Change) {
                    let keyword = input.read(cx).value().to_string();
                    view.update_filter(|filter| filter.keyword = keyword, cx);
                }
            }),
            cx.subscribe_in(&table, window, |view, _, event: &TableEvent, window, cx| {
                if let TableEvent::DoubleClickedRow(row) = event {
                    view.open_row(*row, BrokerTab::Overview, window, cx);
                }
            }),
        ];
        let columns = TableColumns::observe(&table, cx);
        let mut view = Self {
            session_owner: services.current_session(),
            access_task: None,
            _columns: columns,
            services,
            revision,
            store: BrokersStore::default(),
            keyword,
            cluster,
            cluster_options: Vec::new(),
            role,
            table,
            inspector: None,
            pending_inspectors: Vec::new(),
            _subscriptions: subscriptions,
            inspector_subscription: None,
            pending_route: None,
            detail_host: DetailHost::default(),
            inventory_task: None,
        };
        let owner = cx.entity().downgrade();
        view.table.update(cx, |table, _| {
            let delegate = table.delegate_mut();
            delegate.owner = Some(owner.clone());
            delegate.columns.on_sort(move |key, _, cx| {
                let key = match key {
                    "broker" => BrokerInventorySort::BrokerName,
                    "role" => BrokerInventorySort::Role,
                    "availability" => BrokerInventorySort::Availability,
                    "produce-tps" => BrokerInventorySort::ProduceTps,
                    "consume-tps" => BrokerInventorySort::ConsumeTps,
                    _ => BrokerInventorySort::Identity,
                };
                let _ = owner.update(cx, |view, cx| {
                    view.store.sort_by(key);
                    view.sync_table(cx);
                    cx.notify();
                });
            });
        });
        view.refresh_in(window, cx);
        view
    }

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        let changed = revision != self.revision;
        self.revision = revision;
        if changed {
            self.store.invalidate();
            if let Some(inspector) = &self.inspector {
                inspector.update(cx, |inspector, cx| inspector.set_revision(revision, cx));
            }
        }
        self.refresh(cx);
    }

    pub fn clear_for_environment(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.revision = revision;
        self.inventory_task = None;
        self.pending_route = None;
        self.inspector_subscription = None;
        self.pending_inspectors
            .retain(|(inspector, _)| inspector.read(cx).has_pending_mutation());
        if let Some(inspector) = self.inspector.take() {
            inspector.update(cx, |inspector, cx| inspector.clear_for_environment(revision, cx));
            if inspector.read(cx).has_pending_mutation() {
                let completion = cx.observe(&inspector, |view, _, cx| {
                    view.pending_inspectors
                        .retain(|(inspector, _)| inspector.read(cx).has_pending_mutation());
                });
                self.pending_inspectors.push((inspector, completion));
            }
        }
        self.detail_host.clear(window, cx);
        self.store.inventory.clear();
        self.store.selected = None;
        self.store.update_filter(|filter| *filter = Default::default());
        self.cluster
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.role
            .update(cx, |picker, cx| picker.set_selected_value(&None, window, cx));
        self.keyword.update(cx, |input, cx| input.set_value("", window, cx));
        self.table.update(cx, |table, cx| table.clear_selection(cx));
        self.sync_table(cx);
    }

    pub fn refresh(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.begin_refresh(self.revision) else {
            return;
        };
        self.sync_table(cx);
        let services = self.services.clone();
        let revision = self.revision;
        self.inventory_task = Some(cx.spawn(async move |this, cx| {
            let result = services.broker_inventory(revision).await;
            let _ = this.update(cx, |view, cx| {
                view.store.finish_refresh(request, view.revision, result);
                view.sync_table(cx);
                if let (Some(selected), Some(inspector)) = (&view.store.selected, &view.inspector) {
                    inspector.update(cx, |inspector, cx| inspector.set_stale(selected.stale, cx));
                }
                cx.notify();
            });
        }));
    }

    fn refresh_in(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(request) = self.store.begin_refresh(self.revision) else {
            return;
        };
        self.sync_table(cx);
        let services = self.services.clone();
        let revision = self.revision;
        self.inventory_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.broker_inventory(revision).await;
            let _ = this.update_in(cx, |view, window, cx| {
                view.store.finish_refresh(request, view.revision, result);
                view.sync_table(cx);
                if let (Some(selected), Some(inspector)) = (&view.store.selected, &view.inspector) {
                    inspector.update(cx, |inspector, cx| {
                        inspector.set_inventory_stale(selected.stale, window, cx);
                    });
                }
                view.open_pending_route(window, cx);
                cx.notify();
            });
        }));
    }

    /// The Brokers in memory. This starts no request.
    pub(crate) fn loaded(&self) -> Option<&[BrokerInventoryItem]> {
        self.store.inventory.state.value().map(Vec::as_slice)
    }

    /// Fills in the search field of the list.
    pub(crate) fn search_for(&mut self, text: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.keyword
            .update(cx, |input, cx| input.set_value(text.to_owned(), window, cx));
    }

    pub fn open_route(&mut self, address: &str, tab: BrokerTab, window: &mut Window, cx: &mut Context<Self>) {
        if let Some(item) = self.store.find_by_address(address) {
            self.open_identity(item, tab, false, window, cx);
        } else if matches!(
            self.store.inventory.state,
            Loadable::Idle | Loadable::InitialLoading | Loadable::Refreshing(_)
        ) {
            self.pending_route = Some((address.to_owned(), tab));
            self.refresh_in(window, cx);
        }
    }

    pub fn close_detail(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.pending_route = None;
        detail_host::close(self, DetailClose::Superseded, window, cx);
    }

    fn open_pending_route(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some((address, tab)) = self.pending_route.take() else {
            return;
        };
        if let Some(item) = self.store.find_by_address(&address) {
            self.open_identity(item, tab, false, window, cx);
        }
    }

    fn sync_table(&mut self, cx: &mut Context<Self>) {
        let rows = self.store.visible_page();
        let loading = matches!(self.store.inventory.state, Loadable::InitialLoading);
        let sorted = match self.store.order.key {
            BrokerInventorySort::Identity => "cluster",
            BrokerInventorySort::BrokerName => "broker",
            BrokerInventorySort::Role => "role",
            BrokerInventorySort::Availability => "availability",
            BrokerInventorySort::ProduceTps => "produce-tps",
            BrokerInventorySort::ConsumeTps => "consume-tps",
        };
        let order = if self.store.order.descending {
            SortOrder::Descending
        } else {
            SortOrder::Ascending
        };
        table_columns::update_rows(&self.table, cx, |table| {
            table.columns.set_sort(sorted, order);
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

    fn open_row(&mut self, row: usize, tab: BrokerTab, window: &mut Window, cx: &mut Context<Self>) {
        self.open_row_with_route(row, tab, true, window, cx);
    }

    fn open_row_with_route(
        &mut self,
        row: usize,
        tab: BrokerTab,
        emit_route: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let Some(item) = self.store.visible_page().get(row).cloned() else {
            return;
        };
        self.open_identity(item, tab, emit_route, window, cx);
    }

    fn open_identity(
        &mut self,
        item: BrokerInventoryItem,
        tab: BrokerTab,
        emit_route: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        detail_host::close(self, DetailClose::Superseded, window, cx);
        let Ok(intent) = self.store.select(item.identity, tab) else {
            return;
        };
        self.open_sheet(intent, emit_route, window, cx);
    }

    fn open_sheet(&mut self, intent: BrokerOpenIntent, emit_route: bool, window: &mut Window, cx: &mut Context<Self>) {
        table_columns::select(&self.table, &intent.identity, cx);
        self.table.focus_handle(cx).focus(window);
        let inspector = cx.new(|cx| {
            BrokerInspector::new(
                window,
                self.services.clone(),
                self.revision,
                intent.identity.clone(),
                intent.tab,
                cx,
            )
        });
        self.inspector_subscription = Some(cx.subscribe_in(
            &inspector,
            window,
            |view, _, event: &BrokerInspectorIntent, window, cx| match event {
                BrokerInspectorIntent::ConfigApplied(invalidations) => {
                    cx.emit(BrokersIntent::ConfigApplied(invalidations.clone()));
                    if invalidations.contains(&BrokerCacheInvalidation::BrokerInventory) {
                        view.refresh_in(window, cx);
                    }
                    if let Some(inspector) = &view.inspector {
                        inspector.update(cx, |inspector, cx| inspector.consume_invalidations(invalidations, cx));
                    }
                }
                BrokerInspectorIntent::NavigateTab(route) => cx.emit(BrokersIntent::ReplaceRoute(route.clone())),
            },
        ));
        self.inspector = Some(inspector.clone());
        detail_host::open(
            self,
            DetailView::new(|| tr("Broker details").into(), px(720.), move |_, _| inspector.clone()).filling(),
            window,
            cx,
        );
        if emit_route {
            cx.emit(BrokersIntent::Navigate(intent.route));
        }
    }

    fn update_filter(&mut self, change: impl FnOnce(&mut BrokerInventoryFilter), cx: &mut Context<Self>) {
        self.store.update_filter(change);
        self.sync_table(cx);
        cx.notify();
    }

    /// Offers the clusters of the current inventory and keeps the selected one.
    fn sync_clusters(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let clusters = self.store.clusters();
        if clusters == self.cluster_options {
            return;
        }
        let selected = self.store.filter.cluster.clone();
        self.cluster.update(cx, |picker, cx| {
            picker.set_items(cluster_choices(&clusters), window, cx);
            picker.set_selected_value(&selected, window, cx);
        });
        self.cluster_options = clusters;
    }
}

impl Render for BrokersView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        self.sync_clusters(window, cx);
        let refreshing = matches!(self.store.inventory.state, Loadable::Refreshing(_));
        let initial_failure = match &self.store.inventory.state {
            Loadable::Failed { previous: None, error } => Some(error.localized_summary().to_owned()),
            _ => None,
        };
        let refresh_failure = match &self.store.inventory.state {
            Loadable::Failed {
                previous: Some(_),
                error,
            } => Some((error.localized_summary().to_owned(), error.is_retryable())),
            _ => None,
        };
        let inventory_body = if let Some(error) = initial_failure {
            states::error_state(
                tr("Broker inventory unavailable"),
                &error,
                Some(cx.listener(|view, _, window, cx| view.refresh_in(window, cx))),
                None::<states::NoAction>,
                cx,
            )
        } else {
            table_columns::frame(&self.table, {
                let owner = cx.weak_entity();
                move |row, window, cx| {
                    let _ = owner.update(cx, |view, cx| view.open_row(row, BrokerTab::Overview, window, cx));
                }
            })
        };
        let toolbar = list_panel::toolbar(
            div()
                .child(list_panel::search_field(&self.keyword, cx))
                .child(div().w(px(160.)).child(Select::new(&self.cluster)))
                .child(div().w(px(130.)).child(Select::new(&self.role))),
            div().child(
                focus_button("refresh-brokers")
                    .label(if refreshing { tr("Refreshing…") } else { tr("Refresh") })
                    .outline()
                    .disabled(refreshing)
                    .on_click(cx.listener(|view, _, window, cx| view.refresh_in(window, cx))),
            ),
        );
        let owner = cx.weak_entity();
        let pager = Paging::Counted {
            page: self.store.page + 1,
            pages: self.store.page_count(),
            matches: self.store.filtered_count(),
        }
        .render(
            ["brokers-previous-page", "brokers-next-page"],
            false,
            move |next, _, cx| {
                let _ = owner.update(cx, |view, cx| {
                    let page = view.store.page;
                    view.store.page = if next {
                        page.saturating_add(1)
                    } else {
                        page.saturating_sub(1)
                    };
                    view.sync_table(cx);
                });
            },
            cx,
        );
        div()
            .id("brokers-page")
            .size_full()
            .px(crate::components::app_shell::page_gutter(window))
            .pb_6()
            .flex()
            .flex_col()
            .gap_3()
            .when_some(refresh_failure, |this, (summary, retryable)| {
                this.child(
                    states::notice(states::NoticeTone::Warning, summary, cx).when(retryable, |this| {
                        this.child(
                            focus_button("retry-broker-refresh")
                                .label(tr("Retry"))
                                .outline()
                                .on_click(cx.listener(|view, _, window, cx| view.refresh_in(window, cx))),
                        )
                    }),
                )
            })
            .child(detail_host::split(
                &self.detail_host,
                list_panel::panel(Some(toolbar), inventory_body, Some(pager), cx)
                    .debug_selector(|| "brokers-panel".to_owned()),
                window,
                cx,
            ))
    }
}

fn cluster_choices(clusters: &[String]) -> Vec<Choice<Option<String>>> {
    std::iter::once(choice("All clusters", None))
        .chain(
            clusters
                .iter()
                .map(|cluster| choice(Message::raw(cluster), Some(cluster.clone()))),
        )
        .collect()
}

pub(super) fn role_label(role: BrokerRole) -> &'static str {
    match role {
        BrokerRole::Master => tr("Master"),
        BrokerRole::Slave => tr("Slave"),
        BrokerRole::Unknown => tr("Unknown"),
    }
}

pub(super) fn availability(availability: EndpointAvailability, cx: &App) -> Div {
    let (label, tone) = match availability {
        EndpointAvailability::Available => (tr("Available"), BadgeTone::Success),
        EndpointAvailability::Unavailable => (tr("Unavailable"), BadgeTone::Danger),
        EndpointAvailability::Unknown => (tr("Unknown"), BadgeTone::Neutral),
    };
    status_badge::dot(label, tone, cx)
}

pub(super) fn observed_string(value: &Observed<String>) -> String {
    match value {
        Observed::Observed(value) => value.clone(),
        Observed::Unknown => tr("Unknown").into(),
    }
}

pub(super) fn observed_rate(value: &Observed<f64>) -> String {
    match value {
        Observed::Observed(value) => rate(*value),
        Observed::Unknown => tr("Unknown").into(),
    }
}

#[cfg(test)]
#[path = "brokers_tests.rs"]
mod tests;
