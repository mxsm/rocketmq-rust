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

//! Manual Topic updates retain a row for every target. The legacy CLI
//! entrypoint still stops at its first failure.
mod tracker;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientError, ClientRuntime, DefaultMQAdminExt, RouteAdmin as _, TopicAdmin as _};
use rocketmq_error::Result;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;

use super::operations::{broker_config, build_order_conf};
use super::{
    TopicBrokerResult, TopicService, TopicTarget, TopicUpdateOutcome, TopicUpdateReport, TopicUpdateStep,
    UpdateTopicRequest,
};
use crate::client_adapter::services::cluster::endpoint_key;
use crate::client_adapter::services::errors::{admin_validation_failed, cluster_not_found, mutation_response_code};
use crate::client_adapter::services::resolver::BrokerAddressResolver;
use crate::core::security::AdminCredentials;
use crate::core::topic::write_outcome_unknown;
use crate::IntoCanonicalError;
pub(crate) use tracker::Destination;
pub use tracker::TopicUpdateTracker;

pub(crate) const NOT_SENT: TopicUpdateStep = failed("Not sent");
pub(crate) const ACKNOWLEDGED: TopicUpdateStep = TopicUpdateStep {
    outcome: TopicUpdateOutcome::Applied,
    detail: "Write acknowledged",
};
pub(crate) const UNCONFIRMED: TopicUpdateStep = TopicUpdateStep {
    outcome: TopicUpdateOutcome::Unknown,
    detail: "Write unconfirmed",
};

pub(crate) const fn failed(detail: &'static str) -> TopicUpdateStep {
    TopicUpdateStep {
        outcome: TopicUpdateOutcome::Failed,
        detail,
    }
}

impl TopicService {
    /// Submit a confirmed full-config update once per target, in broker name order.
    /// Independent broker writes continue after an error. Only a complete broker
    /// update permits the separate NameServer order-map write.
    ///
    /// Supply a fresh tracker for every execution. This entrypoint neither
    /// retries uncertain writes nor attempts to roll back successful writes.
    ///
    /// # Errors
    /// Returns setup, target resolution and tracker reuse errors before dispatch.
    /// Inspect the report for individual rejections and indeterminate outcomes.
    pub async fn update_topic_with_report(
        request: UpdateTopicRequest,
        credentials: Option<AdminCredentials>,
        runtime: Arc<ClientRuntime>,
        tracker: TopicUpdateTracker,
    ) -> Result<TopicUpdateReport> {
        let mut admin = request
            .admin_builder()
            .client_runtime(runtime)
            .rpc_hook(tracker.hook(credentials.as_ref()))
            .build_and_start()
            .await?;
        let result = update(&mut admin, &request, &tracker).await;
        admin.shutdown().await;
        result
    }
}

struct Target {
    broker: String,
    address: Option<CheetahString>,
}

fn validate_name(name: &str) -> Result<()> {
    if name.trim().is_empty() || name.chars().any(|ch| ch.is_control() || matches!(ch, ':' | ';')) {
        return Err(admin_validation_failed("broker", "invalid broker name"));
    }
    Ok(())
}

// A socket can appear in the table as both IPv4 and mapped IPv6. Never
// send two writes or select an arbitrary order-map owner for such a socket.
fn endpoint_owners(info: &ClusterInfo) -> HashMap<String, Option<&str>> {
    let mut owners = HashMap::new();
    if let Some(table) = &info.broker_addr_table {
        for (name, broker) in table {
            let owner = (broker.broker_name() == name).then_some(name.as_str());
            for addr in broker.broker_addrs().values() {
                if let Some(endpoint) = endpoint_key(addr) {
                    owners
                        .entry(endpoint)
                        .and_modify(|owner| *owner = None)
                        .or_insert(owner);
                }
            }
        }
    }
    owners
}

fn cluster_targets(info: &ClusterInfo, cluster: &str) -> Result<Vec<Target>> {
    let mut names = BrokerAddressResolver::fetch_broker_name_by_cluster_name(info, cluster)?;
    if names.is_empty() {
        return Err(cluster_not_found(cluster));
    }
    // Never replace a cluster order map from a truncated membership list.
    if let Some(table) = &info.broker_addr_table {
        let members: HashSet<_> = names.iter().map(String::as_str).collect();
        if table
            .iter()
            .any(|(name, row)| row.cluster() == cluster && !members.contains(name.as_str()))
        {
            return Err(admin_validation_failed("cluster", "incomplete broker membership"));
        }
    }
    names.sort_unstable();
    // Never pair the resolver's separate name and address lists by index.
    // A missing master would otherwise attribute another broker's write to it.
    let owners = endpoint_owners(info);
    let other_members: HashSet<_> = info
        .cluster_addr_table
        .iter()
        .flat_map(|table| table.iter())
        .filter(|(name, _)| name.as_str() != cluster)
        .flat_map(|(_, members)| members.iter().map(|member| member.as_str()))
        .collect();
    names
        .into_iter()
        .map(|broker| {
            validate_name(&broker)?;
            let address = info
                .broker_addr_table
                .as_ref()
                .and_then(|table| table.get(broker.as_str()))
                .filter(|row| {
                    row.broker_name() == broker.as_str()
                        && row.cluster() == cluster
                        && !other_members.contains(broker.as_str())
                })
                .and_then(|row| row.broker_addrs().get(&0))
                .filter(|addr| endpoint_key(addr).is_some_and(|key| owners.get(&key) == Some(&Some(broker.as_str()))))
                .cloned();
            Ok(Target { broker, address })
        })
        .collect()
}

async fn targets(admin: &mut DefaultMQAdminExt, request: &UpdateTopicRequest) -> Result<Vec<Target>> {
    if let TopicTarget::Broker(address) = request.target() {
        if endpoint_key(address).is_none() {
            return Err(admin_validation_failed("broker", "expected one broker endpoint"));
        }
        if !request.config().order {
            return Ok(vec![Target {
                broker: address.to_string(),
                address: Some(address.clone()),
            }]);
        }
    }
    let info = admin
        .examine_broker_cluster_info()
        .await
        .map_err(IntoCanonicalError::into_canonical_error)?;
    match request.target() {
        TopicTarget::Cluster(cluster) => cluster_targets(&info, cluster),
        TopicTarget::Broker(addr) => {
            let owners = endpoint_owners(&info);
            let broker = endpoint_key(addr)
                .and_then(|key| owners.get(&key).copied().flatten())
                .ok_or_else(|| admin_validation_failed("broker", "missing or ambiguous owner"))?;
            validate_name(broker)?;
            Ok(vec![Target {
                broker: broker.to_owned(),
                address: Some(addr.clone()),
            }])
        }
    }
}

async fn update(
    admin: &mut DefaultMQAdminExt,
    request: &UpdateTopicRequest,
    tracker: &TopicUpdateTracker,
) -> Result<TopicUpdateReport> {
    let targets = targets(admin, request).await?;
    let config = broker_config(request.config().clone());
    let topic = &request.config().topic_name;
    let brokers = targets
        .iter()
        .map(|target| TopicBrokerResult {
            broker: target.broker.clone(),
            result: if target.address.is_some() {
                NOT_SENT
            } else {
                failed("No unambiguous master. Not sent.")
            },
        })
        .collect();
    tracker.install(TopicUpdateReport {
        topic: topic.to_string(),
        brokers,
        order: config.order.then_some(NOT_SENT),
    })?;

    let mut complete = true;
    for (index, target) in targets.iter().enumerate() {
        let Some(addr) = &target.address else {
            complete = false;
            continue;
        };
        let key = Destination::Broker(index);
        if !tracker.start(key) {
            return tracker.finish();
        }
        let step = tracker.outcome(admin.create_and_update_topic_config(addr.clone(), config.clone()).await);
        tracker.record(key, step);
        complete &= step.outcome == TopicUpdateOutcome::Applied;
    }
    // A cluster order write replaces the entire map. A partial map would
    // silently remove failed or unconfirmed brokers.
    if config.order && !complete {
        tracker.record(Destination::Order, failed("Not sent. Broker updates incomplete."));
    } else if config.order && tracker.start(Destination::Order) {
        let names: HashSet<_> = targets.into_iter().map(|t| t.broker).collect();
        let order = build_order_conf(&names, config.write_queue_nums);
        let cluster_wide = matches!(request.target(), TopicTarget::Cluster(_));
        let step = tracker.outcome(
            admin
                .create_or_update_order_conf(topic.clone(), order.into(), cluster_wide)
                .await,
        );
        tracker.record(Destination::Order, step);
    }
    tracker.finish()
}

pub(crate) fn classify(error: &ClientError) -> TopicUpdateStep {
    // MQClientException also wraps generic server failures as invalid
    // arguments. Check the typed wire code before the canonical condition.
    match mutation_response_code(error) {
        Some(code) => rejection(code),
        None if error.is(&rocketmq_error::TRANSPORT_ADMISSION_QUEUE_SATURATED)
            || error.is(&rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED) =>
        {
            NOT_SENT
        }
        None if write_outcome_unknown(error.shared_error().condition()) => UNCONFIRMED,
        None => failed("Request rejected"),
    }
}

pub(crate) fn rejection(code: ResponseCode) -> TopicUpdateStep {
    match code {
        ResponseCode::NoPermission => failed("Permission denied"),
        ResponseCode::InvalidParameter
        | ResponseCode::IllegalOperation
        | ResponseCode::RequestCodeNotSupported
        | ResponseCode::VersionNotSupported
        | ResponseCode::TopicNotExist
        | ResponseCode::BrokerNotExist
        | ResponseCode::SystemBusy => failed("Request rejected"),
        _ => UNCONFIRMED,
    }
}

#[cfg(test)]
mod tests;
