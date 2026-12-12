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

//! Bind both routes to the same selected-cluster, ID-zero discovery snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::hash::{BuildHasher, RandomState};
use std::sync::OnceLock;

use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;

use super::source::Read;
use crate::core::broker::canonical_remoting_endpoint;
use crate::core::consumer_observation::{QueueRouteId, SampleFailureKind as Failure, MAX_CONSUMER_OBSERVATION_TARGETS};
use crate::read_client_adapter::DoctorRequest;

#[derive(Hash)]
pub(super) struct Queues {
    pub read: u32,
    write: u32,
    permissions: u32,
    flags: u32,
}

pub(super) type Route = BTreeMap<String, Queues>;

pub(super) fn verify(pins: &DoctorRequest, cluster: &ClusterInfo, route: TopicRouteData) -> Read<Route> {
    if route.topic_queue_mapping_by_broker.is_some_and(|m| !m.is_empty()) {
        return Err(Failure::StaticTopic);
    }
    let discovery = cluster.broker_addr_table.as_ref().ok_or(Failure::Mismatch)?;
    let mut names = BTreeSet::new();
    let mut endpoints = BTreeSet::new();
    for broker in &route.broker_datas {
        let name = broker.broker_name().as_str();
        let known = discovery.get(name).ok_or(Failure::Mismatch)?;
        // Shared routes may list a replica-only broker outside our scope.
        // Require an ID-zero master only for selected, pinned members.
        let selected = broker.cluster() == pins.cluster();
        if !names.insert(name)
            || known.broker_name() != name
            || known.cluster() != broker.cluster()
            || selected != pins.pins().contains_key(name)
            || broker.broker_addrs().is_empty()
            || (selected && !broker.broker_addrs().contains_key(&0))
        {
            return Err(Failure::Mismatch);
        }
        for (id, address) in broker.broker_addrs() {
            let exact = canonical_remoting_endpoint(address).ok_or(Failure::Malformed)?;
            if !endpoints.insert(exact.clone())
                || known
                    .broker_addrs()
                    .get(id)
                    .and_then(|a| canonical_remoting_endpoint(a))
                    .as_ref()
                    != Some(&exact)
            {
                return Err(Failure::Mismatch);
            }
        }
    }

    let mut selected = Route::new();
    for queue in route.queue_datas {
        let name = queue.broker_name().as_str();
        if !names.remove(name) || queue.read_queue_nums() == 0 || queue.read_queue_nums() > i32::MAX as u32 {
            return Err(Failure::Mismatch);
        }
        if pins.pins().contains_key(name) {
            selected.insert(
                name.to_owned(),
                Queues {
                    read: queue.read_queue_nums(),
                    write: queue.write_queue_nums(),
                    permissions: queue.perm(),
                    flags: queue.topic_sys_flag(),
                },
            );
        }
    }
    if !names.is_empty() || selected.is_empty() || selected.len() > MAX_CONSUMER_OBSERVATION_TARGETS {
        return Err(Failure::Mismatch);
    }
    Ok(selected)
}

pub(super) fn identity(pins: &DoctorRequest, retry: &Route, business: &Route) -> QueueRouteId {
    // Keep a process-specific key so public evidence cannot be used as a
    // stable endpoint fingerprint. The actual endpoints never leave this layer.
    static HASH: OnceLock<RandomState> = OnceLock::new();
    let shape = (pins.nameserver(), pins.cluster(), pins.pins(), retry, business);
    QueueRouteId(HASH.get_or_init(RandomState::new).hash_one(shape))
}
