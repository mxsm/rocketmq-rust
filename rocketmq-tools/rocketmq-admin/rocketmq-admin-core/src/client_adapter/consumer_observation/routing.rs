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

use hmac::{digest::KeyInit, Hmac, Mac};
use sha2::Sha256;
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
pub(crate) struct Queues {
    pub read: u32,
    pub write: u32,
    pub permissions: u32,
    flags: u32,
}

pub(crate) type Route = BTreeMap<String, Queues>;

pub(crate) fn verify(pins: &DoctorRequest, cluster: &ClusterInfo, route: TopicRouteData) -> Read<Route> {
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

/// Keyed, domain-separated redaction for one handoff. The mapping key must
/// be independent of client credentials and shared only by trusted writers.
pub struct SnapshotMapping(Hmac<Sha256>);

/// Identity domains are disjoint even if their original names coincide.
pub enum SnapshotField {
    Cluster,
    Group,
    Topic,
    Broker,
}

impl SnapshotMapping {
    /// Initialize from 32 random bytes. No raw key is included in the handoff.
    ///
    /// # Errors
    /// Returns an invalid argument if the MAC cannot accept the supplied key.
    pub fn try_new(key: &[u8; 32]) -> crate::core::AdminResult<Self> {
        Hmac::<Sha256>::new_from_slice(key)
            .map(Self)
            .map_err(|_| crate::core::AdminError::invalid_argument("mapping", "invalid snapshot key"))
    }

    fn tag(&self, domain: &str) -> Hmac<Sha256> {
        let mut mac = self.0.clone();
        mac.update(b"rocketmq.admin.snapshot/v1/");
        mac.update(domain.as_bytes());
        mac.update(&[0]);
        mac
    }

    fn finish(label: &str, mac: Hmac<Sha256>) -> String {
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut tag = format!("{label}-");
        for byte in mac.finalize().into_bytes() {
            tag.push(char::from(HEX[(byte >> 4) as usize]));
            tag.push(char::from(HEX[(byte & 15) as usize]));
        }
        tag
    }

    /// A stable label, not a proof of snapshot authenticity.
    pub fn mapping_id(&self) -> String {
        Self::finish("map", self.tag("map"))
    }

    pub fn pseudonym(&self, field: SnapshotField, name: &str) -> String {
        let domain = match field {
            SnapshotField::Cluster => "cluster",
            SnapshotField::Group => "group",
            SnapshotField::Topic => "topic",
            SnapshotField::Broker => "brk",
        };
        let mut mac = self.tag(domain);
        mac.update(name.as_bytes());
        Self::finish(domain, mac)
    }

    pub(super) fn route(&self, pins: &DoctorRequest, retry: &Route, business: &Route) -> String {
        fn text(mac: &mut Hmac<Sha256>, value: &str) {
            mac.update(&(value.len() as u64).to_be_bytes());
            mac.update(value.as_bytes());
        }
        let mut mac = self.tag("verified-route");
        text(&mut mac, pins.cluster());
        text(&mut mac, pins.nameserver());
        mac.update(&(pins.pins().len() as u64).to_be_bytes());
        for (name, endpoint) in pins.pins() {
            text(&mut mac, name);
            text(&mut mac, endpoint);
        }
        // Both route maps are sorted and have explicit lengths. Only
        // verified ID-zero endpoints in the selected cluster are eligible.
        for layout in [retry, business] {
            mac.update(&(layout.len() as u64).to_be_bytes());
            for (name, q) in layout {
                text(&mut mac, name);
                for value in [q.read, q.write, q.permissions, q.flags] {
                    mac.update(&value.to_be_bytes());
                }
            }
        }
        Self::finish("route", mac)
    }
}
