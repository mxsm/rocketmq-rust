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

//! Distinguish an empty query from a missing group without looking up a
//! configuration by name. Some Brokers create the group on that read.

use std::collections::HashMap;
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientRuntime, ConsumerAdmin, DefaultMQAdminExt, RouteAdmin};
use rocketmq_error::Result;
use rocketmq_model::common::mix_all::MASTER_ID;
use rocketmq_protocol::code::response_code::ResponseCode;

use super::admin::{AdminBuilder, ServiceAdminSession};
use super::cluster::endpoint_key;
use super::connection::{ConnectionService, ConsumerConnectionQueryRequest, ConsumerConnectionQueryResult};
use super::consumer::{ConsumerProgressRequest, ConsumerProgressResult, ConsumerService};
use super::errors::mutation_response_code;
use super::preview::current::{lookup_subscription_group, read_brokers, CurrentConfig};
use super::preview::validate_cluster;
use crate::core::security::AdminCredentials;

/// The initial query is authoritative for non-empty results. Only an empty
/// single-group query needs a separate membership check.
pub enum GroupQuery<T> {
    Data(T),
    Empty {
        group: CheetahString,
        presence: GroupPresence,
    },
}

/// Missing or present requires a complete set of successful master reads.
#[derive(Debug, PartialEq, Eq)]
pub enum GroupPresence {
    Present,
    Missing { masters: usize },
    Incomplete { broker: Option<CheetahString> },
}

async fn session(
    builder: AdminBuilder,
    credentials: Option<AdminCredentials>,
    runtime: Arc<ClientRuntime>,
) -> Result<ServiceAdminSession> {
    let builder = builder.client_runtime(runtime);
    match credentials {
        Some(credentials) => builder.credentials(credentials),
        None => builder,
    }
    .build_and_start()
    .await
}

impl ConsumerService {
    /// Query progress, checking global group membership only for an empty single-group result.
    ///
    /// # Errors
    /// Returns the original startup or progress query error. Missing evidence
    /// during the secondary check is represented by [GroupPresence::Incomplete].
    pub async fn query_progress_with_group_state(
        request: ConsumerProgressRequest,
        credentials: Option<AdminCredentials>,
        runtime: Arc<ClientRuntime>,
    ) -> Result<GroupQuery<ConsumerProgressResult>> {
        let mut admin = session(request.admin_builder(), credentials, runtime).await?;
        let progress = Self::query_consumer_progress_with_admin(&admin, &request).await;
        let result = match (progress, request.consumer_group()) {
            (Ok(ConsumerProgressResult::Group(progress)), Some(group)) if progress.rows.is_empty() => {
                Ok(empty_group(&admin, group, None).await)
            }
            (other, _) => other.map(GroupQuery::Data),
        };
        admin.shutdown().await;
        result
    }
}

impl ConnectionService {
    /// Check membership only on the typed consumer-offline response, including
    /// an absent retry route. Other connection failures retain their original error.
    ///
    /// # Errors
    /// Returns startup and non-offline connection query errors.
    pub async fn query_connection_with_group_state(
        request: ConsumerConnectionQueryRequest,
        credentials: Option<AdminCredentials>,
        runtime: Arc<ClientRuntime>,
    ) -> Result<GroupQuery<ConsumerConnectionQueryResult>> {
        let mut admin = session(request.admin_builder(), credentials, runtime).await?;
        let result = match admin
            .examine_consumer_connection_info(request.consumer_group().clone(), request.broker_addr().map(Into::into))
            .await
        {
            Ok(connection) => Ok(GroupQuery::Data(ConsumerConnectionQueryResult { connection })),
            Err(error) if mutation_response_code(&error) == Some(ResponseCode::ConsumerNotOnline) => {
                Ok(empty_group(&admin, request.consumer_group(), request.broker_addr()).await)
            }
            Err(error) => Err(error.into_error()),
        };
        admin.shutdown().await;
        result
    }
}

async fn empty_group<T>(
    admin: &DefaultMQAdminExt,
    group: &CheetahString,
    queried_broker: Option<&str>,
) -> GroupQuery<T> {
    GroupQuery::Empty {
        group: group.clone(),
        presence: presence(admin, group, queried_broker).await,
    }
}

async fn presence(admin: &DefaultMQAdminExt, group: &CheetahString, queried_broker: Option<&str>) -> GroupPresence {
    let unknown = GroupPresence::Incomplete { broker: None };
    let Ok(info) = admin.examine_broker_cluster_info().await else {
        return unknown;
    };
    if validate_cluster(&info, None).is_err() {
        return unknown;
    }
    let Some(brokers) = info.broker_addr_table else {
        return unknown;
    };
    // An explicit Broker can belong to a different cluster than the
    // configured NameServer. Its offline reply needs matching discovery.
    if let Some(address) = queried_broker {
        let Some(target) = endpoint_key(address) else {
            return unknown;
        };
        if !brokers
            .values()
            .flat_map(|broker| broker.broker_addrs().values())
            .any(|addr| endpoint_key(addr).as_ref() == Some(&target))
        {
            return unknown;
        }
    }
    // Retry routes omit Brokers where the group has no traffic. Check all
    // masters in a stable order and reject aliases for the same endpoint.
    let mut brokers: Vec<_> = brokers.into_iter().collect();
    brokers.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    let mut names = HashMap::new();
    let mut addresses = Vec::with_capacity(brokers.len());
    for (name, broker) in brokers {
        let Some(addr) = broker.broker_addrs().get(&MASTER_ID) else {
            return GroupPresence::Incomplete { broker: Some(name) };
        };
        let Some(key) = endpoint_key(addr) else {
            return GroupPresence::Incomplete { broker: Some(name) };
        };
        if names.insert(key, name).is_some() {
            return unknown;
        }
        addresses.push(addr.clone());
    }
    let reads = read_brokers(&addresses, |addr| lookup_subscription_group(admin, addr, group)).await;
    let mut present = false;
    for read in reads {
        match read.current {
            CurrentConfig::Present(_) => present = true,
            CurrentConfig::Missing => {}
            CurrentConfig::Unknown => {
                return GroupPresence::Incomplete {
                    broker: endpoint_key(&read.broker_addr).and_then(|key| names.remove(&key)),
                };
            }
        }
    }
    if present {
        GroupPresence::Present
    } else {
        GroupPresence::Missing {
            masters: addresses.len(),
        }
    }
}
