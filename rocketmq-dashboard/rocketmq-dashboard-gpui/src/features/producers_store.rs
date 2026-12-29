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

//! Pure read-only Producer catalog and applied-query state.

use rocketmq_dashboard_common::{
    ConsumerClientIdentity, ConsumerObservation, PRODUCER_PAGE_SIZE, ProducerConnectionQuery,
    ProducerConnectionQueryDraft, ProducerConnections, ProducerFilterDraft, ProducerInventory, ProducerPage,
    filter_page_producers,
};

use crate::{
    components::list_panel::page_after_resize,
    features::dashboard_store::{ResourceRequest, ResourceSlot},
    services::consumers::ConsumerRequestScope,
    state::{Loadable, UiError},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProducerLoadRequest {
    resource: ResourceRequest,
    pub scope: ConsumerRequestScope,
}

impl ProducerLoadRequest {
    fn new(resource: ResourceRequest) -> Self {
        Self {
            scope: ConsumerRequestScope {
                revision: resource.revision(),
                epoch: resource.epoch(),
                query_scope: Default::default(),
            },
            resource,
        }
    }
}

pub struct ProducersStore {
    pub inventory: ResourceSlot<ProducerInventory>,
    pub topics: ResourceSlot<rocketmq_dashboard_common::ProducerTopicCandidates>,
    pub filter: ProducerFilterDraft,
    pub page: usize,
    pub page_size: usize,
    /// The filtered and sorted page. Computing it for each frame is too slow for a large list.
    listed: ProducerPage,
    pub draft_query: ProducerConnectionQueryDraft,
    /// The Topic and group that `connections` belongs to.
    pub applied_query: Option<ProducerConnectionQuery>,
    pub connections: ResourceSlot<ConsumerObservation<ProducerConnections>>,
    pub selected_client: Option<ConsumerClientIdentity>,
}

impl Default for ProducersStore {
    fn default() -> Self {
        Self {
            inventory: ResourceSlot::default(),
            topics: ResourceSlot::default(),
            filter: ProducerFilterDraft::default(),
            page: 1,
            page_size: PRODUCER_PAGE_SIZE,
            listed: filter_page_producers(&[], &ProducerFilterDraft::default(), 1, PRODUCER_PAGE_SIZE),
            draft_query: ProducerConnectionQueryDraft::default(),
            applied_query: None,
            connections: ResourceSlot::default(),
            selected_client: None,
        }
    }
}

impl ProducersStore {
    pub fn begin_inventory(&mut self, revision: u64) -> Option<ProducerLoadRequest> {
        self.inventory.begin(revision).map(ProducerLoadRequest::new)
    }

    pub fn finish_inventory(
        &mut self,
        request: ProducerLoadRequest,
        revision: u64,
        result: Result<ProducerInventory, UiError>,
    ) -> bool {
        let accepted = self.inventory.finish(
            request.resource,
            revision,
            result.map(|inventory| {
                (!inventory.groups.is_empty()
                    || inventory.observation != rocketmq_dashboard_common::ConsumerObservationState::Complete
                    || !inventory.failures.is_empty())
                .then_some(inventory)
            }),
        );
        if accepted {
            self.list();
        }
        accepted
    }

    pub fn page(&self) -> &ProducerPage {
        &self.listed
    }

    fn list(&mut self) {
        let groups = self
            .inventory
            .state
            .value()
            .map_or(&[][..], |inventory| inventory.groups.as_slice());
        self.listed = filter_page_producers(groups, &self.filter, self.page, self.page_size);
        self.page = self.listed.page;
    }

    /// Shows `rows` on a page and keeps the first row of the current page visible.
    pub fn set_page_size(&mut self, rows: usize) {
        let page = page_after_resize(self.page, self.page_size, rows);
        self.page_size = rows;
        self.set_page(page);
    }

    pub fn search(&mut self, keyword: String) {
        self.filter.keyword = keyword;
        self.page = 1;
        self.list();
    }

    pub fn set_page(&mut self, page: usize) {
        self.page = page.max(1);
        self.list();
    }

    /// Freezes the entered Topic and group as one identity. A repeated query keeps its clients
    /// until the new answer arrives.
    pub fn apply_query(
        &mut self,
    ) -> Result<ProducerConnectionQuery, rocketmq_dashboard_common::ProducerValidationError> {
        let query = ProducerConnectionQuery::try_from_draft(&self.draft_query)?;
        if self.applied_query.as_ref() != Some(&query) {
            self.connections.clear();
        }
        self.applied_query = Some(query.clone());
        self.selected_client = None;
        Ok(query)
    }

    /// Changes the entered pair and drops an answer that is still on its way to the previous one.
    /// Clients that are already loaded stay with the pair that they belong to.
    pub fn edit_query(&mut self, edit: impl FnOnce(&mut ProducerConnectionQueryDraft)) {
        edit(&mut self.draft_query);
        if !self.is_draft_changed() {
            return;
        }
        match std::mem::replace(&mut self.connections.state, Loadable::Idle) {
            Loadable::InitialLoading => {
                self.connections.clear();
                self.applied_query = None;
            }
            Loadable::Refreshing(clients) => {
                self.connections.invalidate();
                self.connections.state = Loadable::Ready(clients);
            }
            state => self.connections.state = state,
        }
    }

    /// Returns whether the entered pair is not the one that was queried.
    pub fn is_draft_changed(&self) -> bool {
        self.applied_query.as_ref().is_some_and(|query| {
            query.topic() != self.draft_query.topic.trim() || query.group().as_str() != self.draft_query.group.trim()
        })
    }

    pub fn clear_query(&mut self) {
        self.connections.clear();
        self.applied_query = None;
        self.selected_client = None;
    }

    pub fn begin_connections(&mut self, revision: u64) -> Option<ProducerLoadRequest> {
        self.connections.begin(revision).map(ProducerLoadRequest::new)
    }

    pub fn finish_connections(
        &mut self,
        request: ProducerLoadRequest,
        revision: u64,
        result: Result<ConsumerObservation<ProducerConnections>, UiError>,
    ) -> bool {
        self.connections.finish(request.resource, revision, result.map(Some))
    }

    pub fn select_client(&mut self, client: ConsumerClientIdentity) {
        self.selected_client = Some(client);
    }

    pub fn close_client(&mut self) {
        self.selected_client = None;
    }

    pub fn clear_for_revision(&mut self) {
        self.inventory.clear();
        self.list();
        self.topics.clear();
        self.clear_query();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn topic_and_group_are_both_required_before_apply_changes_identity() {
        let mut store = ProducersStore::default();
        store.draft_query.group = "orders-producer".into();
        assert!(store.apply_query().is_err());
        assert!(store.applied_query.is_none());
        store.draft_query.topic = "orders".into();
        let query = store.apply_query().expect("query");
        assert_eq!(query.topic(), "orders");
        assert_eq!(query.group().as_str(), "orders-producer");
    }

    #[test]
    fn a_changed_pair_drops_the_pending_answer_and_keeps_loaded_clients() {
        let mut store = ProducersStore::default();
        store.edit_query(|draft| {
            draft.topic = "orders".into();
            draft.group = "orders-producer".into();
        });
        let query = store.apply_query().expect("query");
        let clients = || {
            ConsumerObservation::Complete(ProducerConnections {
                query: query.clone(),
                clients: Vec::new(),
            })
        };
        let first = store.begin_connections(1).expect("request");
        store.edit_query(|draft| draft.topic = "payments".into());
        assert!(!store.finish_connections(first, 1, Ok(clients())));
        assert!(matches!(store.connections.state, Loadable::Idle) && store.applied_query.is_none());

        store.edit_query(|draft| draft.topic = "orders".into());
        store.apply_query().expect("query");
        let request = store.begin_connections(1).expect("request");
        assert!(store.finish_connections(request, 1, Ok(clients())));
        store.apply_query().expect("same query");
        let refresh = store.begin_connections(1).expect("request");
        assert!(matches!(store.connections.state, Loadable::Refreshing(_)));
        // Spaces around the name do not make another pair.
        store.edit_query(|draft| draft.topic = " orders ".into());
        assert!(matches!(store.connections.state, Loadable::Refreshing(_)));
        store.edit_query(|draft| draft.group = "other".into());
        assert!(!store.finish_connections(refresh, 1, Ok(clients())));
        assert!(matches!(store.connections.state, Loadable::Ready(_)));
        assert!(store.is_draft_changed());
        assert_eq!(store.applied_query, Some(query.clone()));
    }

    #[test]
    fn groups_stay_listed_while_they_are_loaded_again() {
        let mut store = ProducersStore::default();
        let inventory = ProducerInventory {
            groups: vec![rocketmq_dashboard_common::ProducerGroupObservation {
                identity: rocketmq_dashboard_common::ProducerIdentity::parse("orders-producer").expect("group"),
                client_count: ConsumerObservation::Complete(1),
            }],
            observation: rocketmq_dashboard_common::ConsumerObservationState::Complete,
            failures: Vec::new(),
            capabilities: rocketmq_dashboard_common::ProducerCapabilities::for_scope(
                rocketmq_dashboard_common::ConnectionScope::NameServer,
            ),
        };
        let request = store.begin_inventory(1).expect("request");
        assert!(store.finish_inventory(request, 1, Ok(inventory)));
        let request = store.begin_inventory(1).expect("request");
        assert_eq!(store.page().total, 1);
        let failure = UiError::new("Unavailable", crate::state::UiErrorCode::Connection, true);
        assert!(store.finish_inventory(request, 1, Err(failure)));
        assert_eq!(store.page().total, 1);
        store.search("payments".into());
        assert_eq!(store.page().total, 0);
        store.search(String::new());
        assert_eq!(store.page().total, 1);
        store.clear_for_revision();
        assert_eq!(store.page().total, 0);
    }
}
