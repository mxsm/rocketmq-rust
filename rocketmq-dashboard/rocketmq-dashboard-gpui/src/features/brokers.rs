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

use crate::i18n::{placeholder, tr};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    App, AppContext as _, Context, Entity, EventEmitter, Focusable as _, InteractiveElement as _, IntoElement,
    ParentElement as _, Render, Styled as _, Subscription, Task, WeakEntity, Window, div, px,
};
use gpui_component::{
    Disableable as _,
    button::Button,
    input::{InputEvent, InputState},
    table::{Column, TableDelegate, TableEvent, TableState},
};

use rocketmq_dashboard_common::{BrokerInventoryItem, BrokerInventorySort, BrokerRole, EndpointAvailability, Observed};

use crate::{
    components::{
        detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
        list_panel::{self, Paging},
        states,
        table_columns::{self, OPEN, ResourceTable, TableColumns, number, text},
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
                    text("cluster", "Cluster", 150.),
                    text("broker", "Broker", 170.),
                    number("id", "ID", 60.),
                    text("address", "Address", 200.),
                    text("role", "Role", 90.),
                    text("version", "Version", 100.),
                    text("availability", "Availability", 120.),
                    number("produce-tps", "Produce TPS", 120.),
                    number("consume-tps", "Consume TPS", 120.),
                    text("actions", "Actions", 90.),
                ],
                cx,
            )
            .with_compact([
                text("broker", "Broker", 140.),
                text("role", "Role", 90.),
                text("availability", "Availability", 120.),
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
        _: &mut Context<TableState<Self>>,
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
            "role" => match item.role {
                BrokerRole::Master => tr("Master").into(),
                BrokerRole::Slave => tr("Slave").into(),
                BrokerRole::Unknown => tr("Unknown").into(),
            },
            "version" => observed_string(&item.version),
            "availability" => match item.availability {
                EndpointAvailability::Available => tr("Available").into(),
                EndpointAvailability::Unavailable => tr("Unavailable").into(),
                EndpointAvailability::Unknown => tr("Unknown").into(),
            },
            "produce-tps" => observed_number(&item.produce_tps),
            "consume-tps" => observed_number(&item.consume_tps),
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
    table: Entity<TableState<BrokerTableDelegate>>,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    _columns: [Subscription; 2],
    inspector: Option<Entity<BrokerInspector>>,
    // A hidden inspector keeps an already accepted write alive until its result arrives.
    pending_inspectors: Vec<(Entity<BrokerInspector>, Subscription)>,
    _subscriptions: [Subscription; 2],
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
        let subscriptions = [
            cx.subscribe_in(&keyword, window, |view, input, event: &InputEvent, _, cx| {
                if matches!(event, InputEvent::Change) {
                    view.store.filter.keyword = input.read(cx).value().to_string();
                    view.store.page = 0;
                    view.sync_table(cx);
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
        view.table
            .update(cx, |table, _| table.delegate_mut().owner = Some(owner));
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
        self.store.filter = Default::default();
        self.store.page = 0;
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
        let title = format!("{} · {}", intent.identity.broker_name, intent.identity.address);
        detail_host::open(
            self,
            DetailView::new(move || title.clone().into(), px(720.), move |_, _| inspector.clone()),
            window,
            cx,
        );
        if emit_route {
            cx.emit(BrokersIntent::Navigate(intent.route));
        }
    }

    fn cycle_cluster(&mut self, cx: &mut Context<Self>) {
        let clusters = self
            .store
            .inventory
            .state
            .value()
            .into_iter()
            .flat_map(|items| items.iter().map(|item| item.identity.cluster.clone()))
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        self.store.filter.cluster = match &self.store.filter.cluster {
            None => clusters.first().cloned(),
            Some(current) => clusters
                .iter()
                .position(|cluster| cluster == current)
                .and_then(|index| clusters.get(index + 1).cloned()),
        };
        self.store.page = 0;
        self.sync_table(cx);
    }

    fn cycle_role(&mut self, cx: &mut Context<Self>) {
        self.store.filter.role = match self.store.filter.role {
            None => Some(BrokerRole::Master),
            Some(BrokerRole::Master) => Some(BrokerRole::Slave),
            Some(BrokerRole::Slave) | Some(BrokerRole::Unknown) => None,
        };
        self.store.page = 0;
        self.sync_table(cx);
    }

    fn cycle_sort(&mut self, cx: &mut Context<Self>) {
        self.store.sort = match self.store.sort {
            BrokerInventorySort::Identity => BrokerInventorySort::BrokerName,
            BrokerInventorySort::BrokerName => BrokerInventorySort::Role,
            BrokerInventorySort::Role => BrokerInventorySort::Availability,
            BrokerInventorySort::Availability => BrokerInventorySort::Identity,
        };
        self.sync_table(cx);
    }
}

impl Render for BrokersView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        table_columns::fit(&self.table, self.detail_host.compact_list(window, cx), cx);
        let cluster = self
            .store
            .filter
            .cluster
            .clone()
            .unwrap_or_else(|| tr("All clusters").into());
        let role = match self.store.filter.role {
            None => tr("All roles"),
            Some(BrokerRole::Master) => tr("Master"),
            Some(BrokerRole::Slave) => tr("Slave"),
            Some(BrokerRole::Unknown) => tr("Unknown"),
        };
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
                .child(
                    Button::new("filter-broker-cluster")
                        .label(cluster)
                        .outline()
                        .on_click(cx.listener(|view, _, _, cx| view.cycle_cluster(cx))),
                )
                .child(
                    Button::new("filter-broker-role")
                        .label(role)
                        .outline()
                        .on_click(cx.listener(|view, _, _, cx| view.cycle_role(cx))),
                )
                .child(
                    Button::new("sort-brokers")
                        .label(tr("Sort"))
                        .outline()
                        .on_click(cx.listener(|view, _, _, cx| view.cycle_sort(cx))),
                ),
            div().child(
                Button::new("refresh-brokers")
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
                            Button::new("retry-broker-refresh")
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

fn observed_string(value: &Observed<String>) -> String {
    match value {
        Observed::Observed(value) => value.clone(),
        Observed::Unknown => tr("Unknown").into(),
    }
}

fn observed_number(value: &Observed<f64>) -> String {
    match value {
        Observed::Observed(value) => format!("{value:.2}"),
        Observed::Unknown => tr("Unknown").into(),
    }
}

#[cfg(test)]
#[path = "brokers_tests.rs"]
mod tests;
