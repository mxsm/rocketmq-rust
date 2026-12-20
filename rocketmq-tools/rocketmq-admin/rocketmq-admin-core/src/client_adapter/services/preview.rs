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

//! Read operations and completeness checks shared by remote previews.

use std::collections::HashMap;
use std::collections::HashSet;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{BrokerAdmin, ClientResult, DefaultMQAdminExt, RouteAdmin, TopicAdmin};
use rocketmq_error::Result;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;

pub(super) use self::current::{lookup_subscription_group, read_brokers, CurrentConfig};
use super::errors;
use super::resolver::BrokerAddressResolver;

pub(super) mod current;
#[cfg(test)]
mod tests;

/// Mutation callbacks are supplied separately so target resolution can only read.
pub(super) trait BrokerReads {
    async fn cluster_info(&self) -> ClientResult<ClusterInfo>;
    async fn topic_route(&self, topic: CheetahString) -> ClientResult<Option<TopicRouteData>>;
    async fn broker_config(&self, addr: CheetahString) -> ClientResult<HashMap<CheetahString, CheetahString>>;
}

impl BrokerReads for DefaultMQAdminExt {
    async fn cluster_info(&self) -> ClientResult<ClusterInfo> {
        self.examine_broker_cluster_info().await
    }

    async fn topic_route(&self, topic: CheetahString) -> ClientResult<Option<TopicRouteData>> {
        self.examine_topic_route_info(topic).await
    }

    async fn broker_config(&self, addr: CheetahString) -> ClientResult<HashMap<CheetahString, CheetahString>> {
        self.get_broker_config(addr).await
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ConfigPlanMode {
    Standard,
    Preview,
}

fn register_broker<'a>(broker: &'a BrokerData, addresses: &mut HashSet<&'a str>) -> bool {
    !broker.broker_name().trim().is_empty()
        && !broker.broker_addrs().is_empty()
        && broker.broker_addrs().values().all(|addr| {
            !addr.trim().is_empty()
                && addr.as_str() != BrokerAddressResolver::NO_MASTER_PLACEHOLDER
                && addresses.insert(addr.as_str())
        })
}

/// Legacy target resolvers skip missing entries. Check both tables before
/// projecting a preview, including when the selection covers all clusters.
pub(super) fn validate_cluster(info: &ClusterInfo, selected: Option<&str>) -> Result<()> {
    let clusters = info
        .cluster_addr_table
        .as_ref()
        .ok_or_else(|| errors::cluster_metadata_unavailable("missing cluster membership"))?;
    let brokers = info
        .broker_addr_table
        .as_ref()
        .ok_or_else(|| errors::broker_metadata_unavailable("missing broker addresses"))?;
    let mut seen = HashSet::new();
    let mut addresses = HashSet::new();
    for (cluster, members) in clusters {
        if selected.is_some_and(|name| name != cluster.as_str()) {
            continue;
        }
        if cluster.trim().is_empty() || members.is_empty() {
            return Err(errors::cluster_metadata_unavailable("empty cluster membership"));
        }
        for name in members {
            let broker = brokers
                .get(name)
                .ok_or_else(|| errors::broker_not_found(name.as_str()))?;
            if !register_broker(broker, &mut addresses)
                || broker.broker_name() != name
                || broker.cluster() != cluster.as_str()
            {
                return Err(errors::broker_metadata_unavailable("incomplete cluster member"));
            }
            seen.insert(name);
        }
    }
    if seen.is_empty() {
        return Err(errors::cluster_not_found(selected.unwrap_or_default()));
    }
    for (name, broker) in brokers {
        if selected.is_none_or(|cluster| cluster == broker.cluster()) && !seen.contains(name) {
            return Err(errors::cluster_metadata_unavailable(
                "broker missing from cluster membership",
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_route(topic: &str, route: &TopicRouteData) -> Result<()> {
    let mut names = HashSet::new();
    let mut addresses = HashSet::new();
    for broker in &route.broker_datas {
        if !register_broker(broker, &mut addresses) || !names.insert(broker.broker_name()) {
            return Err(errors::topic_route_inconsistent(topic, "incomplete broker data"));
        }
    }
    for queue in &route.queue_datas {
        if !names.remove(queue.broker_name()) {
            return Err(errors::topic_route_inconsistent(
                topic,
                "missing or duplicate queue owner",
            ));
        }
    }
    if route.queue_datas.is_empty() || !names.is_empty() {
        return Err(errors::topic_route_inconsistent(
            topic,
            "empty route or broker missing queue ownership",
        ));
    }
    Ok(())
}

/// The masters registered in one cluster, and the Brokers that have none.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ClusterMasters {
    pub(super) addresses: Vec<CheetahString>,
    pub(super) without_master: Vec<String>,
}

/// Losing one master must not block an update on the others. The caller has
/// to show the Brokers that it leaves out.
pub(super) fn registered_cluster_masters(info: &ClusterInfo, cluster: &str) -> Result<ClusterMasters> {
    validate_cluster(info, Some(cluster))?;
    let mut addresses = BrokerAddressResolver::fetch_master_addr_by_cluster_name(info, cluster)?;
    if addresses.is_empty() {
        return Err(errors::broker_metadata_unavailable("missing master"));
    }
    let mut endpoints = HashSet::new();
    for addr in &addresses {
        let key =
            super::cluster::endpoint_key(addr).ok_or_else(|| errors::broker_metadata_unavailable("invalid master"))?;
        if !endpoints.insert(key) {
            return Err(errors::broker_metadata_unavailable("duplicate master"));
        }
    }
    addresses.sort_unstable();
    let members = info.cluster_addr_table.as_ref().and_then(|table| table.get(cluster));
    let mut without_master: Vec<_> = members
        .into_iter()
        .flatten()
        .filter(|name| BrokerAddressResolver::fetch_master_addr_by_broker_name(info, name).is_err())
        .map(ToString::to_string)
        .collect();
    without_master.sort_unstable();
    Ok(ClusterMasters {
        addresses,
        without_master,
    })
}

/// A partial master list is unsafe when the change also replaces shared
/// state, such as the whole NameServer order map of an ordered topic.
pub(super) fn preview_cluster_masters(info: &ClusterInfo, cluster: &str) -> Result<Vec<CheetahString>> {
    let masters = registered_cluster_masters(info, cluster)?;
    if masters.without_master.is_empty() {
        Ok(masters.addresses)
    } else {
        Err(errors::broker_metadata_unavailable("missing master"))
    }
}

pub(super) fn current_topic(result: ClientResult<TopicConfig>, topic: &CheetahString) -> CurrentConfig<TopicConfig> {
    match result {
        Ok(config) if config.topic_name.as_ref() == Some(topic) => CurrentConfig::Present(config),
        Err(error) if errors::mutation_response_code(&error) == Some(ResponseCode::TopicNotExist) => {
            CurrentConfig::Missing
        }
        Ok(_) | Err(_) => CurrentConfig::Unknown,
    }
}
