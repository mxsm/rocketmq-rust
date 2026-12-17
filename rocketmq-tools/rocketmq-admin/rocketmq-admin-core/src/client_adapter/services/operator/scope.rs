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

//! Resolve names against complete discovery and compare the same concrete
//! endpoints again immediately before the reviewed commands run.

use super::OperatorTarget;
use crate::client_adapter::services::cluster::verify_cluster;
use crate::client_adapter::AdminBuilder;
use crate::core::broker::canonical_remoting_endpoint;
use crate::read_client_adapter::DoctorRequest;
use rocketmq_client_rust::MQAdminMutationExt;
use rocketmq_protocol::common::wire_constants::MASTER_ID;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;
use std::collections::BTreeMap;
use std::net::SocketAddr;

/// A client-side observation, with no credentials or live SDK handles.
#[derive(Clone, PartialEq, Eq)]
pub struct OperatorScope {
    pub(super) endpoints: BTreeMap<SocketAddr, OperatorTarget>,
    pub(super) masters: BTreeMap<String, String>,
    replicas: BTreeMap<String, String>,
    route: BTreeMap<String, QueueCounts>,
}

#[derive(Default, Clone, PartialEq, Eq)]
struct QueueCounts {
    read: u32,
    write: u32,
    permissions: u32,
}

impl AdminBuilder {
    /// Verify full membership, master endpoints, optional business route and
    /// operator-provided controller addresses. Refuse ambiguous destinations.
    /// No Broker is contacted by this check. A missing route is represented
    /// by an empty iterator, to distinguish new static topics from updates.
    pub async fn operator_scope(
        self,
        pins: &DoctorRequest,
        topic: Option<&str>,
        controllers: &[String],
    ) -> Option<OperatorScope> {
        let mut session = self
            .namesrv_addr(pins.nameserver())
            .vip_channel_enabled(false)
            .build_and_start()
            .await
            .ok()?;
        let observed = async {
            let info = session.inner.mutation_cluster_info().await.ok()?;
            verify_cluster(pins, &info).ok()?;
            let route = if let Some(topic) = topic {
                session.inner.mutation_topic_route(topic.into()).await.ok()?
            } else {
                None
            };
            Some((info, route))
        }
        .await;
        session.shutdown().await;
        let (info, route) = observed?;
        OperatorScope::from_verified(pins, &info, route, controllers).await
    }
}

impl OperatorScope {
    async fn from_verified(
        pins: &DoctorRequest,
        info: &ClusterInfo,
        route: Option<TopicRouteData>,
        controllers: &[String],
    ) -> Option<Self> {
        let mut scope = Self {
            endpoints: BTreeMap::new(),
            masters: pins.pins().clone(),
            replicas: BTreeMap::new(),
            route: BTreeMap::new(),
        };
        scope.add(pins.nameserver(), OperatorTarget::NameServer).await?;
        for (name, address) in pins.pins() {
            scope.add(address, OperatorTarget::Master(name.clone())).await?;
            let broker = info.broker_addr_table.as_ref()?.get(name.as_str())?;
            for (&id, replica) in broker.broker_addrs() {
                if id != MASTER_ID {
                    let endpoint = canonical_remoting_endpoint(replica)?;
                    scope.replicas.insert(endpoint.clone(), name.clone());
                    scope.add(&endpoint, OperatorTarget::Replica(endpoint.clone())).await?;
                }
            }
        }
        for (index, controller) in controllers.iter().enumerate() {
            scope
                .add(
                    &canonical_remoting_endpoint(controller)?,
                    OperatorTarget::Controller(index),
                )
                .await?;
        }
        if let Some(route) = route {
            // A shared NameServer may advertise queues in several clusters.
            // Commands that let the SDK choose the Broker need a closed route.
            if route.broker_datas.is_empty() || route.broker_datas.iter().any(|b| b.cluster() != pins.cluster()) {
                return None;
            }
            for broker in &route.broker_datas {
                let name = broker.broker_name().as_str();
                let address = broker.broker_addrs().get(&MASTER_ID)?;
                if canonical_remoting_endpoint(address).as_deref() != pins.master_address(name)
                    || scope.route.insert(name.to_owned(), QueueCounts::default()).is_some()
                {
                    return None;
                }
            }
            let mut seen = std::collections::BTreeSet::new();
            for queue in route.queue_datas {
                let name = queue.broker_name().to_string();
                if !seen.insert(name.clone()) {
                    return None;
                }
                *scope.route.get_mut(&name)? = QueueCounts {
                    read: queue.read_queue_nums(),
                    write: queue.write_queue_nums(),
                    permissions: queue.perm(),
                };
            }
            if seen.len() != scope.route.len() {
                return None;
            }
        }
        Some(scope)
    }

    async fn add(&mut self, address: &str, target: OperatorTarget) -> Option<()> {
        let mut added = false;
        for socket in tokio::net::lookup_host(address).await.ok()? {
            let socket = canonical(socket);
            if self
                .endpoints
                .insert(socket, target.clone())
                .is_some_and(|old| old != target)
            {
                return None;
            }
            added = true;
        }
        added.then_some(())
    }

    pub fn route(&self) -> impl Iterator<Item = &str> {
        self.route.keys().map(String::as_str)
    }

    /// Returns the read and write queue counts from the checked route.
    pub fn queue_counts(&self, broker: &str) -> Option<(u32, u32)> {
        self.route.get(broker).map(|q| (q.read, q.write))
    }

    pub fn replica_name(&self, endpoint: &str) -> Option<&str> {
        self.replicas
            .get(&canonical_remoting_endpoint(endpoint)?)
            .map(String::as_str)
    }

    pub(super) fn label(&self, target: &OperatorTarget) -> Option<String> {
        if !matches!(target, OperatorTarget::Local) && !self.endpoints.values().any(|t| t == target) {
            return None;
        }
        Some(match target {
            OperatorTarget::Master(name) => name.clone(),
            OperatorTarget::NameServer => "nameserver".into(),
            OperatorTarget::Controller(index) => format!("controller-{}", index + 1),
            OperatorTarget::Replica(endpoint) => self.replica_name(endpoint)?.to_owned(),
            OperatorTarget::Local => "local".into(),
        })
    }
}

pub(super) fn canonical(address: SocketAddr) -> SocketAddr {
    SocketAddr::new(address.ip().to_canonical(), address.port())
}
