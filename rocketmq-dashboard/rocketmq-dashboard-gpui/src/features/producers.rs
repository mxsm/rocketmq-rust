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

//! Read-only Producer observations and explicit Topic + Group connection query.

#[path = "producer_clients.rs"]
mod clients;
#[path = "producers_render.rs"]
mod render;

use gpui::{AppContext as _, Context, Entity, Focusable as _, Subscription, Task, WeakEntity, Window, px};
use gpui_component::{
    input::{InputEvent, InputState},
    select::SelectEvent,
    table::{TableEvent, TableState},
};
use rocketmq_dashboard_common::{
    ConnectionScope, ConsumerClientObservation, ConsumerObservationState, ProducerGroupObservation,
    ProducerTopicCandidates, ProducerValidationError, TopicCompleteness,
};

use self::clients::ClientTableDelegate;
use crate::{
    components::{
        detail_host::{self, DetailClose, DetailHost, DetailPage, DetailView},
        form_dialog,
        table_columns::{self, TableColumns},
        topic_picker,
    },
    features::producers_store::ProducersStore,
    i18n::tr,
    services::{AppServices, topics::TopicRequestScope},
    state::Loadable,
};

pub struct ProducersView {
    services: AppServices,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    revision: u64,
    pub store: ProducersStore,
    keyword: Entity<InputState>,
    topic: Entity<InputState>,
    group: Entity<InputState>,
    topic_picker: Entity<topic_picker::TopicPickerState>,
    clients: Entity<TableState<ClientTableDelegate>>,
    _subscriptions: Vec<Subscription>,
    _columns: [Subscription; 2],
    inventory_task: Option<Task<()>>,
    topics_task: Option<Task<()>>,
    connections_task: Option<Task<()>>,
    validation_error: Option<&'static str>,
    detail_host: DetailHost,
}

impl DetailPage for ProducersView {
    fn detail_host(&mut self) -> &mut DetailHost {
        &mut self.detail_host
    }

    fn release_detail(&mut self, close: DetailClose, window: &mut Window, cx: &mut Context<Self>) {
        self.store.close_client();
        if close == DetailClose::Dismissed {
            self.clients.focus_handle(cx).focus(window);
        }
        cx.notify();
    }
}

impl ProducersView {
    pub fn new(window: &mut Window, services: AppServices, revision: u64, cx: &mut Context<Self>) -> Self {
        let input = |placeholder: &'static str, window: &mut Window, cx: &mut Context<Self>| {
            cx.new(|cx| {
                InputState::new(window, cx)
                    .validate(form_dialog::single_line)
                    .placeholder(crate::i18n::placeholder(placeholder, window, cx))
            })
        };
        let keyword = input("Search Producer group", window, cx);
        let topic = input("Topic", window, cx);
        let group = input("Producer group", window, cx);
        let topic_picker = topic_picker::state(window, cx);
        let owner = cx.entity().downgrade();
        let clients = cx.new(|cx| {
            TableState::new(ClientTableDelegate::new(owner, cx), window, cx)
                .col_resizable(true)
                .sortable(false)
                .col_selectable(false)
                .row_selectable(true)
        });
        let subscriptions = vec![
            cx.subscribe_in(&topic_picker, window, |view, _, event, window, cx| {
                let SelectEvent::Confirm(topic) = event;
                if let Some(topic) = topic {
                    view.topic
                        .update(cx, |input, cx| input.set_value(topic.clone(), window, cx));
                }
            }),
            cx.subscribe_in(&keyword, window, |view, input, event: &InputEvent, _, cx| {
                if matches!(event, InputEvent::Change) {
                    view.store.search(input.read(cx).value().to_string());
                    cx.notify();
                }
            }),
            cx.subscribe_in(
                &topic,
                window,
                |view, input, event: &InputEvent, window, cx| match event {
                    InputEvent::Change => {
                        let topic = input.read(cx).value().to_string();
                        view.topic_picker.update(cx, |picker, cx| {
                            // The picker must not keep the name of a Topic that is no longer entered.
                            if picker.selected_value().is_some_and(|selected| *selected != topic) {
                                picker.set_selected_index(None, window, cx);
                            }
                        });
                        view.edit_query(|draft| draft.topic = topic, cx);
                    }
                    InputEvent::PressEnter { .. } => view.apply_query(window, cx),
                    _ => {}
                },
            ),
            cx.subscribe_in(
                &group,
                window,
                |view, input, event: &InputEvent, window, cx| match event {
                    InputEvent::Change => {
                        let group = input.read(cx).value().to_string();
                        view.edit_query(|draft| draft.group = group, cx);
                    }
                    InputEvent::PressEnter { .. } => view.apply_query(window, cx),
                    _ => {}
                },
            ),
            cx.subscribe_in(&clients, window, |view, _, event: &TableEvent, window, cx| {
                if let TableEvent::DoubleClickedRow(row) = event {
                    view.open_client(*row, window, cx);
                }
            }),
        ];
        let session_owner = services.current_session();
        Self {
            _columns: TableColumns::observe(&clients, cx),
            services,
            session_owner,
            access_task: None,
            revision,
            store: ProducersStore::default(),
            keyword,
            topic,
            group,
            topic_picker,
            clients,
            _subscriptions: subscriptions,
            inventory_task: None,
            topics_task: None,
            connections_task: None,
            validation_error: None,
            detail_host: DetailHost::default(),
        }
    }

    #[cfg(test)]
    pub(crate) fn query_inputs_for_test(&self) -> (Entity<InputState>, Entity<InputState>) {
        (self.topic.clone(), self.group.clone())
    }

    pub fn set_revision(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        let loaded = !matches!(self.store.inventory.state, Loadable::Idle);
        if revision != self.revision {
            self.revision = revision;
            self.connections_task = None;
            self.store.clear_for_revision();
            self.close_client(window, cx);
            self.sync_clients(cx);
        }
        if loaded {
            self.refresh(window, cx);
        }
    }

    pub fn clear_for_environment(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.access_task = None;
        self.revision = revision;
        self.inventory_task = None;
        self.topics_task = None;
        self.connections_task = None;
        self.store.clear_for_revision();
        self.store.search(String::new());
        self.store.draft_query = Default::default();
        self.validation_error = None;
        self.detail_host.clear(window, cx);
        topic_picker::set_topics(&self.topic_picker, Vec::new(), window, cx);
        for input in [&self.keyword, &self.topic, &self.group] {
            input.update(cx, |input, cx| input.set_value("", window, cx));
        }
        self.sync_clients(cx);
        cx.notify();
    }

    pub fn ensure_loaded(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.store.topics.state, Loadable::Idle) {
            self.refresh_topics(window, cx);
        }
        if matches!(self.store.inventory.state, Loadable::Idle) {
            self.refresh_groups(cx);
        }
    }

    fn refresh(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.refresh_groups(cx);
        self.refresh_topics(window, cx);
    }

    fn refresh_groups(&mut self, cx: &mut Context<Self>) {
        let Some(request) = self.store.begin_inventory(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.inventory_task = Some(cx.spawn(async move |this, cx| {
            let result = services.producer_inventory(request.scope).await;
            let _ = this.update(cx, |view, cx| {
                view.store.finish_inventory(request, view.revision, result);
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn refresh_topics(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(request) = self.store.topics.begin(self.revision) else {
            return;
        };
        let services = self.services.clone();
        self.topics_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services
                .topic_inventory(TopicRequestScope {
                    revision: request.revision(),
                    epoch: request.epoch(),
                })
                .await;
            let _ = this.update_in(cx, |view, window, cx| {
                let candidates = result.map(|inventory| {
                    Some(ProducerTopicCandidates {
                        topics: inventory
                            .items
                            .into_iter()
                            .map(|item| item.identity.as_str().to_owned())
                            .collect(),
                        observation: match inventory.completeness {
                            TopicCompleteness::Complete => ConsumerObservationState::Complete,
                            TopicCompleteness::Partial { .. } => ConsumerObservationState::Partial,
                        },
                        failed_targets: inventory.failures.len(),
                    })
                });
                if view.store.topics.finish(request, view.revision, candidates) {
                    let topics = view.store.topics.state.value();
                    let topics = topics.map(|found| found.topics.clone()).unwrap_or_default();
                    topic_picker::set_topics(&view.topic_picker, topics, window, cx);
                }
                cx.notify();
            });
        }));
    }

    fn edit_query(
        &mut self,
        edit: impl FnOnce(&mut rocketmq_dashboard_common::ProducerConnectionQueryDraft),
        cx: &mut Context<Self>,
    ) {
        self.store.edit_query(edit);
        self.validation_error = None;
        self.sync_clients(cx);
        cx.notify();
    }

    fn use_group(&mut self, group: String, window: &mut Window, cx: &mut Context<Self>) {
        self.group.update(cx, |input, cx| input.set_value(group, window, cx));
    }

    /// The groups in memory. This starts no request.
    pub(crate) fn loaded(&self) -> Option<&[ProducerGroupObservation]> {
        self.store
            .inventory
            .state
            .value()
            .map(|inventory| inventory.groups.as_slice())
    }

    /// Fills in the search field of the groups.
    pub(crate) fn search_for(&mut self, text: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.keyword
            .update(cx, |input, cx| input.set_value(text.to_owned(), window, cx));
    }

    /// Enters the group only. The person still selects a Topic and starts the query.
    pub(crate) fn select_topology_group(&mut self, group: String, window: &mut Window, cx: &mut Context<Self>) {
        self.connections_task = None;
        self.store.clear_query();
        self.close_client(window, cx);
        self.use_group(group, window, cx);
        self.sync_clients(cx);
    }

    /// Producer groups can be inspected only through the NameServers.
    fn is_supported(&self) -> bool {
        self.services.connection_state().config.scope == ConnectionScope::NameServer
    }

    fn apply_query(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.is_supported() {
            return;
        }
        let query = match self.store.apply_query() {
            Ok(query) => query,
            Err(error) => {
                self.validation_error = Some(match error {
                    ProducerValidationError::InvalidTopic => {
                        "Enter a Topic with 1 to 127 letters, digits, %, |, _ or -."
                    }
                    ProducerValidationError::InvalidGroup => {
                        "Enter a producer group with 1 to 255 letters, digits, %, |, _ or -."
                    }
                });
                cx.notify();
                return;
            }
        };
        self.validation_error = None;
        let Some(request) = self.store.begin_connections(self.revision) else {
            return;
        };
        self.close_client(window, cx);
        self.sync_clients(cx);
        let services = self.services.clone();
        self.connections_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.producer_connections(request.scope, query).await;
            let _ = this.update(cx, |view, cx| {
                view.store.finish_connections(request, view.revision, result);
                view.sync_clients(cx);
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn loaded_clients(&self) -> &[ConsumerClientObservation] {
        self.store
            .connections
            .state
            .value()
            .and_then(|observation| observation.value())
            .map_or(&[], |connections| connections.clients.as_slice())
    }

    fn sync_clients(&mut self, cx: &mut Context<Self>) {
        let rows = self.loaded_clients().to_vec();
        let loading = matches!(self.store.connections.state, Loadable::InitialLoading);
        table_columns::update_rows(&self.clients, cx, |table| table.set_rows(rows, loading));
    }

    fn open_client(&mut self, row: usize, window: &mut Window, cx: &mut Context<Self>) {
        let Some(client) = self.clients.read(cx).delegate().row(row).cloned() else {
            return;
        };
        self.close_client(window, cx);
        self.store.select_client(client.identity.clone());
        table_columns::select(&self.clients, &clients::connection_key(&client), cx);
        self.clients.focus_handle(cx).focus(window);
        let owner: WeakEntity<Self> = cx.entity().downgrade();
        detail_host::open(
            self,
            DetailView::new(
                || tr("Producer client").into(),
                px(520.),
                move |_, cx| clients::render_detail(&client, &owner, cx),
            ),
            window,
            cx,
        );
    }

    pub fn close_client(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        detail_host::close(self, DetailClose::Superseded, window, cx);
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
}
