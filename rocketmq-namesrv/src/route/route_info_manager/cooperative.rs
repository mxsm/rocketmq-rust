// Copyright 2023 The RocketMQ Rust Authors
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

//! Route mutations for request handlers that must not hold a Tokio worker for long.
//!
//! A registration or unregistration still changes the source tables in one hold of the mutation
//! gate, so every mutation stays atomic for management reads and for other mutations. The work
//! around that hold is split up:
//!
//! - Before it, an unchanged registration looks up which of its topics have no queue for the
//!   broker, without the gate and yielding between chunks. The hold then touches only those
//!   topics, unless a mutation completed in the meantime.
//! - After it, the changed topics are republished a chunk per hold, yielding in between. Each
//!   snapshot is rebuilt from the tables as they are when it is published, so a mutation that
//!   runs between two chunks cannot leave a stale route behind.

use std::collections::HashSet;

use rocketmq_model::common::mix_all;
use rocketmq_protocol::protocol::namesrv::RegisterBrokerResult;
use tracing::Instrument;

use super::BrokerRegistration;
use super::RegistrationOutcome;
use super::RouteInfoManager;
use crate::route::batch_unregistration_service::BrokerUnregistrationRequest;
use crate::route::error::RouteResult;
use crate::route::topic_route_snapshot::RouteMutationCoordinator;
use crate::route::types::TopicName;

/// Topics looked up per turn of the presence check, about half a millisecond of lookups.
const PRESENCE_CHECK_CHUNK: usize = 1024;

/// Topics republished per hold of the mutation gate, about half a millisecond of rebuilds.
pub(super) const ROUTE_PUBLISH_CHUNK: usize = 128;

/// The topics of an unchanged registration that have no queue for the broker, as found by an
/// unlocked lookup.
pub(super) struct TopicQueuePresence {
    epoch: u64,
    missing_topics: Vec<TopicName>,
}

impl TopicQueuePresence {
    /// Whether no mutation completed or overlapped the lookup, so its result still holds.
    pub(super) fn is_current(&self, coordinator: &RouteMutationCoordinator) -> bool {
        self.epoch == coordinator.mutation_epoch()
    }

    pub(super) fn missing_topics(&self) -> &[TopicName] {
        &self.missing_topics
    }
}

impl RouteInfoManager {
    /// Registers a broker like `register_broker_session`, holding the mutation gate only to change
    /// the tables and to publish each chunk of routes.
    ///
    /// The response is ready only after every changed route is published. If this future is
    /// dropped after the tables changed, the routes not yet published are published before the
    /// drop returns.
    pub(crate) async fn register_broker_cooperatively(
        &self,
        registration: BrokerRegistration,
    ) -> RouteResult<Option<RegisterBrokerResult>> {
        let registration_span = rocketmq_observability::trace::namesrv::broker_registration_span();
        async {
            let presence = self.topic_queue_presence(&registration).await;
            let outcome = {
                let route_mutation = self.route_mutations.begin_mutation();
                self.apply_broker_registration(&route_mutation, &registration_span, registration, presence.as_ref())?
            };
            match outcome {
                RegistrationOutcome::Refused(result) => Ok(result),
                RegistrationOutcome::Applied(mut applied) => {
                    self.publish_route_snapshots_in_chunks(std::mem::take(&mut applied.dirty_topics))
                        .await;
                    Ok(Some(self.finish_broker_registration(applied, &registration_span)))
                }
            }
        }
        .instrument(registration_span.clone())
        .await
    }

    /// Applies a batch of unregistrations like `un_register_broker_requests`, publishing the
    /// affected routes in chunks.
    pub(crate) async fn un_register_broker_requests_cooperatively(&self, requests: Vec<BrokerUnregistrationRequest>) {
        let applied = {
            let route_mutation = self.route_mutations.begin_mutation();
            self.apply_unregistrations(&route_mutation, requests)
        };
        let Some(applied) = applied else {
            return;
        };
        self.publish_route_snapshots_in_chunks(applied.affected_topics).await;
        self.notify_unregistrations(applied.need_notify_broker_map);
    }

    /// Finds the topics of an unchanged registration that have no queue for the broker.
    ///
    /// Returns `None` when the registration updates every topic anyway (a new data version) or
    /// none (a broker that is neither master nor acting-master candidate).
    pub(super) async fn topic_queue_presence(&self, registration: &BrokerRegistration) -> Option<TopicQueuePresence> {
        if registration.broker_id != mix_all::MASTER_ID && registration.enable_acting_master.is_none() {
            return None;
        }
        let topic_config = registration.topic_config_wrapper.topic_config_serialize_wrapper();
        if self.is_broker_topic_config_changed(
            &registration.cluster_name,
            &registration.broker_addr,
            topic_config.data_version(),
        ) {
            return None;
        }
        let epoch = self.route_mutations.mutation_epoch();
        let broker_name = registration.broker_name.as_str();
        let mut missing_topics = Vec::new();
        for (checked, topic) in topic_config.topic_config_table().keys().enumerate() {
            if checked > 0 && checked % PRESENCE_CHECK_CHUNK == 0 {
                tokio::task::yield_now().await;
            }
            if !self.topic_queue_table.contains_queue(topic, broker_name) {
                missing_topics.push(topic.clone());
            }
        }
        Some(TopicQueuePresence { epoch, missing_topics })
    }

    /// Republishes `topics`, one chunk per hold of the mutation gate.
    pub(super) async fn publish_route_snapshots_in_chunks(&self, topics: HashSet<TopicName>) {
        let mut pending = PendingRoutePublication {
            manager: self,
            topics: topics.into_iter().collect(),
        };
        while !pending.topics.is_empty() {
            pending.publish_next_chunk();
            if !pending.topics.is_empty() {
                tokio::task::yield_now().await;
            }
        }
    }
}

/// Routes changed in the tables but not yet republished.
struct PendingRoutePublication<'a> {
    manager: &'a RouteInfoManager,
    topics: Vec<TopicName>,
}

impl PendingRoutePublication<'_> {
    fn publish_next_chunk(&mut self) {
        let chunk_start = self.topics.len().saturating_sub(ROUTE_PUBLISH_CHUNK);
        let chunk = self.topics.split_off(chunk_start);
        let route_mutation = self.manager.route_mutations.begin_mutation();
        self.manager.publish_topic_route_snapshots(&route_mutation, chunk);
    }
}

impl Drop for PendingRoutePublication<'_> {
    fn drop(&mut self) {
        if self.topics.is_empty() {
            return;
        }
        // The request was cancelled between chunks. The tables already hold the change, so
        // publish the rest now rather than leave routes behind them until a later mutation.
        let route_mutation = self.manager.route_mutations.begin_mutation();
        self.manager
            .publish_topic_route_snapshots(&route_mutation, std::mem::take(&mut self.topics));
    }
}
