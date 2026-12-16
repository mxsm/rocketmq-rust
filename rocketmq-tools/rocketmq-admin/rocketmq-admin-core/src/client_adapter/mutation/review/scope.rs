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

//! Resolve the operator's selection once, then verify the same identities
//! against fresh discovery before any confirmed execution.

use super::super::{master_targets_by_cluster_name, require_topic_route, supervised};
use super::{ChangeReviewError as Error, ReviewChange, ReviewTarget};
use crate::client_adapter::services::cluster::{endpoint_key, verify_cluster};
use crate::consumer_observation::sample::routing;
use crate::core::broker::canonical_remoting_endpoint;
use crate::read_client_adapter::DoctorRequest;
use rocketmq_client_rust::MQAdminMutationExt;
use rocketmq_model::common::constant::PermName;
use rocketmq_protocol::common::wire_constants::MASTER_ID;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;

pub(super) struct Scope {
    pub pins: DoctorRequest,
    pub masters: Vec<Master>,
}

pub(super) struct Master {
    pub name: String,
    pub address: String,
    pub queues: Option<u32>,
}

impl ReviewTarget {
    pub(super) fn validate(&self, context: Option<&DoctorRequest>, change: &ReviewChange) -> Result<(), Error> {
        match self {
            Self::Cluster(cluster) if cluster.trim().is_empty() => Err(Error::Invalid),
            Self::Cluster(cluster) if context.is_some_and(|scope| scope.cluster() != cluster) => Err(Error::OutOfScope),
            Self::Broker(broker) if context.is_some_and(|scope| !selected(scope, broker)) => Err(Error::OutOfScope),
            Self::Broker(broker) if context.is_none() && endpoint_key(broker).is_none() => Err(Error::Invalid),
            Self::TopicRoute if !matches!(change, ReviewChange::Offset { .. }) => Err(Error::Invalid),
            Self::TopicRoute | Self::Broker(_) | Self::Cluster(_) => Ok(()),
        }
    }

    fn cluster(&self, info: &ClusterInfo, route: Option<&TopicRouteData>) -> Result<String, Error> {
        match self {
            Self::Cluster(cluster) => Ok(cluster.clone()),
            Self::Broker(address) => {
                let key = endpoint_key(address).ok_or(Error::Invalid)?;
                let mut matches = info
                    .broker_addr_table
                    .as_ref()
                    .ok_or(Error::OutOfScope)?
                    .values()
                    .filter(|broker| {
                        broker
                            .broker_addrs()
                            .get(&MASTER_ID)
                            .and_then(|addr| endpoint_key(addr))
                            .as_ref()
                            == Some(&key)
                    });
                let found = matches.next().ok_or(Error::OutOfScope)?;
                if matches.next().is_some() {
                    return Err(Error::OutOfScope);
                }
                Ok(found.cluster().to_string())
            }
            Self::TopicRoute => {
                let brokers = &route.ok_or(Error::Invalid)?.broker_datas;
                let cluster = brokers.first().ok_or(Error::OutOfScope)?.cluster();
                if brokers.iter().any(|b| b.cluster() != cluster) {
                    return Err(Error::OutOfScope);
                }
                Ok(cluster.to_string())
            }
        }
    }
}

fn selected(scope: &DoctorRequest, value: &str) -> bool {
    scope
        .pins()
        .iter()
        .any(|(name, address)| matches_target(value, name, address))
}

fn matches_target(value: &str, name: &str, address: &str) -> bool {
    value == name || endpoint_key(value).is_some_and(|key| endpoint_key(address) == Some(key))
}

pub(super) fn nameservers(context: Option<&DoctorRequest>, configured: Option<&str>) -> Result<Vec<String>, Error> {
    if let Some(context) = context {
        return Ok(vec![context.nameserver().to_owned()]);
    }
    configured
        .ok_or(Error::Invalid)?
        .split(';')
        .map(|value| canonical_remoting_endpoint(value.trim()).ok_or(Error::Invalid))
        .collect()
}

impl Scope {
    pub(super) async fn discover(
        admin: &impl MQAdminMutationExt,
        context: Option<&DoctorRequest>,
        nameservers: &[String],
        target: &ReviewTarget,
        change: &ReviewChange,
    ) -> Result<Self, Error> {
        let info = admin.mutation_cluster_info().await.map_err(|_| Error::Unavailable)?;
        let route = if let ReviewChange::Offset { topic, .. } = change {
            Some(
                require_topic_route(admin, topic)
                    .await
                    .map_err(|_| Error::Unavailable)?,
            )
        } else {
            None
        };
        Self::resolve(&info, route, context, nameservers, target)
    }

    fn resolve(
        info: &ClusterInfo,
        route: Option<TopicRouteData>,
        context: Option<&DoctorRequest>,
        nameservers: &[String],
        target: &ReviewTarget,
    ) -> Result<Self, Error> {
        let pins = if let Some(context) = context {
            context.clone()
        } else {
            let cluster = target.cluster(info, route.as_ref())?;
            let masters = master_targets_by_cluster_name(info, &cluster)
                .map_err(|_| Error::OutOfScope)?
                .into_iter()
                .map(|(name, address)| (name, address.to_string()))
                .collect();
            // Only use the identity validator. No passive Topic probe is issued.
            DoctorRequest::try_new(
                nameservers.first().ok_or(Error::Invalid)?.clone(),
                cluster,
                "Review".to_owned(),
                masters,
            )
            .map_err(|_| Error::OutOfScope)?
        };
        verify_cluster(&pins, info).map_err(|_| Error::OutOfScope)?;
        for nameserver in nameservers.iter().skip(1) {
            let key = endpoint_key(nameserver).ok_or(Error::Invalid)?;
            if pins
                .pins()
                .values()
                .any(|address| endpoint_key(address).as_ref() == Some(&key))
            {
                return Err(Error::OutOfScope);
            }
        }
        let queues = route
            .map(|data| routing::verify(&pins, info, data))
            .transpose()
            .map_err(|_| Error::OutOfScope)?;
        let mut masters = Vec::new();
        for (name, address) in pins.pins() {
            if matches!(target, ReviewTarget::Broker(value) if !matches_target(value, name, address)) {
                continue;
            }
            let count = if let Some(route) = &queues {
                let Some(queue) = route.get(name) else { continue };
                if !PermName::is_readable(queue.permissions) {
                    return Err(Error::OutOfScope);
                }
                Some(queue.read)
            } else {
                None
            };
            masters.push(Master {
                name: name.clone(),
                address: address.clone(),
                queues: count,
            });
        }
        if masters.is_empty() {
            return Err(Error::OutOfScope);
        }
        supervised::checked_offset_target_budget(masters.iter().filter_map(|master| master.queues))
            .map_err(|_| Error::Invalid)?;
        Ok(Self { pins, masters })
    }

    pub(super) fn same_masters(&self, other: &Self) -> bool {
        self.pins.cluster() == other.pins.cluster()
            && self.pins.pins() == other.pins.pins()
            && self
                .masters
                .iter()
                .map(|m| &m.name)
                .eq(other.masters.iter().map(|m| &m.name))
    }
}
