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
//! A registration or the unregistration of one broker still changes the source tables in one hold of the mutation
//! gate, so every mutation stays atomic for management reads and for other mutations. The work
//! around that hold is split up:
//!
//! - Before it, an unchanged registration looks up which of its topics have no queue for the
//!   broker, without the gate and yielding between chunks. The hold then touches only those
//!   topics, unless a mutation completed in the meantime. A broker that sends the same topic set
//!   again skips the lookups when no queue was removed since its last registration, see
//!   [`VerifiedTopicSets`].
//! - After it, the changed topics are republished a chunk per hold, yielding in between. Each
//!   snapshot is rebuilt from the tables as they are when it is published, so a mutation that
//!   runs between two chunks cannot leave a stale route behind.

use std::collections::HashMap;
use std::collections::HashSet;
use std::hash::BuildHasher;
use std::hash::RandomState;

use cheetah_string::CheetahString;
use dashmap::DashMap;
use rocketmq_model::common::mix_all;
use rocketmq_protocol::protocol::namesrv::RegisterBrokerResult;
use tracing::Instrument;

use super::deduplicate_unregistrations;
use super::log_unregistrations;
use super::BrokerRegistration;
use super::BrokerRegistrationApplyResult;
use super::BrokerUnregistration;
use super::MinBrokerIdNotice;
use super::RouteInfoManager;
use crate::route::batch_unregistration_service::BrokerUnregistrationRequest;
use crate::route::error::RouteResult;
use crate::route::topic_route_snapshot::RouteMutationCoordinator;
use crate::route::types::TopicName;

/// Topics looked up per turn of the presence check, about half a millisecond of lookups.
const PRESENCE_CHECK_CHUNK: usize = 1024;

/// Topic names hashed per turn of the fingerprint, a few hundred microseconds of hashing.
const FINGERPRINT_CHUNK: usize = 16 * 1024;

/// Topics republished per hold of the mutation gate, about half a millisecond of rebuilds.
pub(super) const ROUTE_PUBLISH_CHUNK: usize = 128;

/// The topics of an unchanged registration that have no queue for the broker, as found by an
/// unlocked lookup.
pub(super) struct TopicQueuePresence {
    epoch: u64,
    missing_topics: Vec<TopicName>,
    topic_set: TopicSetFingerprint,
}

/// Input-only work for the common first-registration path. The tables are still checked
/// under the mutation gate even when a competing registration arrives during preparation.
pub(super) struct FirstRegistrationTopics {
    pub(super) names: HashSet<TopicName>,
    pub(super) fingerprint: TopicSetFingerprint,
}

impl TopicQueuePresence {
    /// Whether no mutation completed or overlapped the lookup, so its result still holds.
    pub(super) fn is_current(&self, coordinator: &RouteMutationCoordinator) -> bool {
        self.epoch == coordinator.mutation_epoch()
    }

    pub(super) fn missing_topics(&self) -> &[TopicName] {
        &self.missing_topics
    }

    /// The fingerprint of the registration's topic names, whether or not the lookup is current.
    pub(super) fn topic_set(&self) -> TopicSetFingerprint {
        self.topic_set
    }
}

/// An order-independent fingerprint of a set of topic names: the count and two wrapping sums
/// over a per-process keyed hash of each name.
///
/// Different sets share a fingerprint only by a hash collision, which a broker cannot aim for
/// because it does not know the key.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct TopicSetFingerprint {
    count: usize,
    sum: u64,
    mixed_sum: u64,
}

impl TopicSetFingerprint {
    fn add(&mut self, hash: u64) {
        self.count += 1;
        self.sum = self.sum.wrapping_add(hash);
        // A non-linear mix, so sets whose hashes add up the same still differ here.
        let mut mixed = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.mixed_sum = self.mixed_sum.wrapping_add(mixed ^ (mixed >> 31));
    }
}

/// For each broker name, the topic set of the last registration after which every topic of that
/// set had a queue for the broker, and the topic table's queue removal epoch read before that
/// registration changed the table.
///
/// Queues are only taken away by removals, which raise the epoch. So while the epoch is
/// unchanged, a registration with the same topic set has a queue for every topic and needs no
/// lookups. Any removal, of any broker's queue, makes the next registration look again.
pub(super) struct VerifiedTopicSets {
    hasher: RandomState,
    by_broker: DashMap<CheetahString, VerifiedTopicSet>,
}

#[derive(Clone, Copy)]
struct VerifiedTopicSet {
    topic_set: TopicSetFingerprint,
    queue_removal_epoch: u64,
}

impl VerifiedTopicSets {
    pub(super) fn new() -> Self {
        Self {
            hasher: RandomState::new(),
            by_broker: DashMap::new(),
        }
    }

    /// Fingerprints `topics` without yielding; for callers that hold the mutation gate anyway.
    pub(super) fn fingerprint<'a>(&self, topics: impl IntoIterator<Item = &'a TopicName>) -> TopicSetFingerprint {
        let mut fingerprint = TopicSetFingerprint::default();
        for topic in topics {
            fingerprint.add(self.hasher.hash_one(topic.as_str()));
        }
        fingerprint
    }

    async fn fingerprint_yielding<'a>(&self, topics: impl IntoIterator<Item = &'a TopicName>) -> TopicSetFingerprint {
        let mut fingerprint = TopicSetFingerprint::default();
        for (hashed, topic) in topics.into_iter().enumerate() {
            if hashed > 0 && hashed % FINGERPRINT_CHUNK == 0 {
                tokio::task::yield_now().await;
            }
            fingerprint.add(self.hasher.hash_one(topic.as_str()));
        }
        fingerprint
    }

    pub(super) fn is_verified(
        &self,
        broker_name: &str,
        topic_set: TopicSetFingerprint,
        queue_removal_epoch: u64,
    ) -> bool {
        self.by_broker.get(broker_name).is_some_and(|verified| {
            verified.topic_set == topic_set && verified.queue_removal_epoch == queue_removal_epoch
        })
    }

    /// Records that every topic of `topic_set` has a queue for `broker_name`, with no removal
    /// after the topic table's removal epoch was `queue_removal_epoch`. Call it under the
    /// mutation gate, after the registration's table changes.
    pub(super) fn record(&self, broker_name: &CheetahString, topic_set: TopicSetFingerprint, queue_removal_epoch: u64) {
        let verified = VerifiedTopicSet {
            topic_set,
            queue_removal_epoch,
        };
        match self.by_broker.get_mut(broker_name.as_str()) {
            Some(mut entry) => *entry = verified,
            None => {
                self.by_broker.insert(broker_name.clone(), verified);
            }
        }
    }

    /// Drops the entry of a broker name that left the broker table.
    pub(super) fn forget(&self, broker_name: &str) {
        self.by_broker.remove(broker_name);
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
        mut registration: BrokerRegistration,
    ) -> RouteResult<Option<RegisterBrokerResult>> {
        let registration_span = rocketmq_observability::trace::namesrv::broker_registration_span();
        async {
            let presence = self.topic_queue_presence(&registration).await;
            let first_topics = if presence.is_none()
                && registration.broker_id == mix_all::MASTER_ID
                && !self.broker_addr_table.contains(registration.broker_name.as_str())
            {
                let topics = registration
                    .topic_config_wrapper
                    .topic_config_serialize_wrapper()
                    .topic_config_table();
                let mut names = HashSet::with_capacity(topics.len());
                let mut fingerprint = TopicSetFingerprint::default();
                for (index, name) in topics.keys().enumerate() {
                    if index > 0 && index % PRESENCE_CHECK_CHUNK == 0 {
                        tokio::task::yield_now().await;
                    }
                    fingerprint.add(self.verified_topic_sets.hasher.hash_one(name.as_str()));
                    names.insert(name.clone());
                }
                Some(FirstRegistrationTopics { names, fingerprint })
            } else {
                None
            };
            let apply_result = {
                let route_mutation = self.route_mutations.begin_mutation();
                self.apply_broker_registration(
                    &route_mutation,
                    &registration_span,
                    &mut registration,
                    presence.as_ref(),
                    first_topics,
                )?
            };
            drop(registration);
            match apply_result {
                BrokerRegistrationApplyResult::Refused(result) => Ok(result),
                BrokerRegistrationApplyResult::Applied(mut applied) => {
                    self.publish_route_snapshots_in_chunks(
                        std::mem::take(&mut applied.dirty_topics),
                        std::mem::take(&mut applied.notices),
                    )
                    .await;
                    Ok(Some(self.finish_broker_registration(applied, &registration_span)))
                }
            }
        }
        .instrument(registration_span.clone())
        .await
    }

    /// Removes each broker atomically, publishing shared topics once per batch when possible.
    pub(crate) async fn un_register_broker_requests_cooperatively(&self, requests: Vec<BrokerUnregistrationRequest>) {
        let turn = self.mutation_request_turn().await;
        let retain_turn = requests.iter().any(|request| request.expected_generation.is_none());
        let mut pending = PendingUnregistrations::new(self, requests, turn);
        while let Some(group) = pending.groups.next() {
            pending.apply(group);
            if !pending.notices.is_empty() {
                pending.take_publication().publish().await;
            }
            if !pending.groups.as_slice().is_empty() {
                if retain_turn {
                    // An explicit unregister has no generation guard. Keep later registrations
                    // behind it so it cannot remove a newly registered broker.
                    tokio::task::yield_now().await;
                } else {
                    drop(pending.turn.take());
                    tokio::task::yield_now().await;
                    pending.turn = self.mutation_request_turn().await;
                }
            }
        }
        pending.take_publication().publish().await;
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
        let queue_removal_epoch = self.topic_queue_table.queue_removal_epoch();
        let broker_name = registration.broker_name.as_str();
        let topic_set = self
            .verified_topic_sets
            .fingerprint_yielding(topic_config.topic_config_table().keys())
            .await;
        if self
            .verified_topic_sets
            .is_verified(broker_name, topic_set, queue_removal_epoch)
        {
            return Some(TopicQueuePresence {
                epoch,
                missing_topics: Vec::new(),
                topic_set,
            });
        }
        let mut missing_topics = Vec::new();
        for (checked, topic) in topic_config.topic_config_table().keys().enumerate() {
            if checked > 0 && checked % PRESENCE_CHECK_CHUNK == 0 {
                tokio::task::yield_now().await;
            }
            if !self.topic_queue_table.contains_queue(topic, broker_name) {
                missing_topics.push(topic.clone());
            }
        }
        Some(TopicQueuePresence {
            epoch,
            missing_topics,
            topic_set,
        })
    }

    pub(super) async fn publish_route_snapshots_in_chunks(
        &self,
        topics: HashSet<TopicName>,
        notices: Vec<MinBrokerIdNotice>,
    ) {
        PendingRoutePublication::new(self, topics, notices).publish().await;
    }
}

/// Owns the accepted work across yields, including source changes awaiting route publication.
struct PendingUnregistrations<'a> {
    manager: &'a RouteInfoManager,
    turn: Option<tokio::sync::SemaphorePermit<'a>>,
    groups: std::vec::IntoIter<Vec<BrokerUnregistrationRequest>>,
    affected_topics: HashSet<TopicName>,
    notices: Vec<MinBrokerIdNotice>,
    removals: Vec<BrokerUnregistration>,
}

impl<'a> PendingUnregistrations<'a> {
    fn new(
        manager: &'a RouteInfoManager,
        requests: Vec<BrokerUnregistrationRequest>,
        turn: Option<tokio::sync::SemaphorePermit<'a>>,
    ) -> Self {
        let mut groups = Vec::<Vec<BrokerUnregistrationRequest>>::new();
        let mut by_name = HashMap::new();
        for request in deduplicate_unregistrations(requests) {
            let index = by_name.entry(request.header.broker_name.clone()).or_insert_with(|| {
                groups.push(Vec::new());
                groups.len() - 1
            });
            groups[*index].push(request);
        }
        Self {
            manager,
            turn,
            groups: groups.into_iter(),
            affected_topics: HashSet::new(),
            notices: Vec::new(),
            removals: Vec::new(),
        }
    }

    fn apply(&mut self, requests: Vec<BrokerUnregistrationRequest>) {
        let applied = {
            let mutation = self.manager.route_mutations.begin_mutation();
            self.manager.apply_unregistrations(&mutation, requests)
        };
        if self.affected_topics.is_empty() {
            self.affected_topics = applied.affected_topics;
        } else {
            self.affected_topics.extend(applied.affected_topics);
        }
        self.notices.extend(applied.notices);
        self.removals.extend(applied.removals);
    }

    fn take_publication(&mut self) -> PendingRoutePublication<'a> {
        PendingRoutePublication::new(
            self.manager,
            std::mem::take(&mut self.affected_topics),
            std::mem::take(&mut self.notices),
        )
    }
}

impl Drop for PendingUnregistrations<'_> {
    fn drop(&mut self) {
        // Cancellation can happen between brokers or during publication. Complete the accepted
        // requests before the batch service releases their pending keys.
        while let Some(group) = self.groups.next() {
            self.apply(group);
        }
        drop(self.take_publication());
        drop(self.turn.take());
        log_unregistrations(std::mem::take(&mut self.removals));
    }
}

/// Sends already-versioned election notices once every changed route is published, including on cancellation.
struct PendingRoutePublication<'a> {
    manager: &'a RouteInfoManager,
    topics: Vec<TopicName>,
    notices: Vec<MinBrokerIdNotice>,
}

impl<'a> PendingRoutePublication<'a> {
    fn new(manager: &'a RouteInfoManager, topics: HashSet<TopicName>, notices: Vec<MinBrokerIdNotice>) -> Self {
        Self {
            manager,
            topics: topics.into_iter().collect(),
            notices,
        }
    }

    async fn publish(mut self) {
        while !self.topics.is_empty() {
            self.publish_next_chunk();
            if !self.topics.is_empty() {
                tokio::task::yield_now().await;
            }
        }
    }

    fn publish_next_chunk(&mut self) {
        let chunk_start = self.topics.len().saturating_sub(ROUTE_PUBLISH_CHUNK);
        let chunk = self.topics.split_off(chunk_start);
        let route_mutation = self.manager.route_mutations.begin_mutation();
        self.manager.publish_topic_route_snapshots(&route_mutation, chunk);
    }
}

impl Drop for PendingRoutePublication<'_> {
    fn drop(&mut self) {
        // Finish publication synchronously on cancellation, still bounding each gate hold.
        while !self.topics.is_empty() {
            self.publish_next_chunk();
        }
        for notice in self.notices.drain(..) {
            self.manager.send_min_broker_id_notice(notice);
        }
    }
}
