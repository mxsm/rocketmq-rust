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

//! Topic membership and route details from one verified NameServer snapshot.

use std::collections::HashMap;
use std::sync::Arc;

use rocketmq_client_rust::{ClientRuntime, DefaultMQAdminExt};
use rocketmq_error::{Error, Result as CanonicalResult};
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;

use super::TopicService;
use crate::client_adapter::services::cluster::{out_of_scope, scoped_session, verify_cluster};
use crate::client_adapter::services::errors::admin_validation_failed;
use crate::consumer_observation::sample::{routing, source::Source};
use crate::core::consumer_observation::SampleFailureKind as Failure;
use crate::core::security::AdminCredentials;
use crate::read_client_adapter::DoctorRequest;

/// A single topic. Only the verified environment supplies the cluster and NameServer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedTopicRequest(String);

impl ScopedTopicRequest {
    /// Trim surrounding spaces as in the CLI, before opening a client session.
    ///
    /// # Errors
    /// Rejects control characters and names that fail RocketMQ topic validation.
    pub fn try_new(topic: &str) -> CanonicalResult<Self> {
        let name = topic.trim();
        if topic.contains(char::is_control) || !TopicValidator::validate_topic(name).valid() {
            return Err(admin_validation_failed("topic", "expected one exact topic"));
        }
        Ok(Self(name.to_owned()))
    }

    pub fn topic(&self) -> &str {
        &self.0
    }
}

/// Only the queue data for a verified logical broker. No network destinations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedTopicBroker {
    pub name: String,
    pub read_queues: u32,
    pub write_queues: u32,
    pub permissions: u32,
}

/// The selected cluster's nonempty part of a topic route, ordered by broker name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedTopicRoute {
    pub cluster: String,
    pub topic: String,
    pub brokers: Vec<ScopedTopicBroker>,
}

impl TopicService {
    /// Read discovery and the exact topic route from the pinned NameServer.
    /// A shared route must verify in full before selecting this cluster's brokers.
    /// Neither lookup contacts a broker.
    ///
    /// # Errors
    /// Returns `OUT_OF_SCOPE` for ambiguous membership, a static or inconsistent
    /// route, or no matching broker in the selected cluster. A missing topic
    /// returns `ROUTE_TOPIC_NOT_FOUND`. Discovery and route failures never
    /// expose remote remarks or a partial result.
    pub async fn query_scoped_topic_route(
        request: ScopedTopicRequest,
        pins: &DoctorRequest,
        credentials: Option<AdminCredentials>,
        runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<ScopedTopicRoute> {
        let mut admin = scoped_session(pins, credentials, runtime).await?;
        let result = read_route(&admin, request, pins).await;
        admin.shutdown().await;
        result
    }
}

async fn read_route(
    admin: &DefaultMQAdminExt,
    request: ScopedTopicRequest,
    pins: &DoctorRequest,
) -> CanonicalResult<ScopedTopicRoute> {
    // Read the pinned endpoint directly. The observation decoder rejects duplicate
    // memberships and numeric ID aliases before they can collapse into sets or maps.
    let discovery = admin.cluster(pins.nameserver()).await.map_err(source_error)?;
    verify_cluster(pins, &discovery)?;
    let route = admin
        .route(pins.nameserver(), request.topic())
        .await
        .map_err(source_error)?;
    if foreign_only(pins, &route) {
        // Nothing on this route belongs to the context. Answer exactly as for a
        // missing topic, so a scoped caller cannot learn which topic names exist
        // in other clusters on a shared NameServer.
        return Err(Error::new(&rocketmq_error::ROUTE_TOPIC_NOT_FOUND));
    }
    verify_route_owners(&discovery, &route)?;
    // The shared verifier checks read counts. Route output also exposes write counts.
    if route
        .queue_datas
        .iter()
        .any(|queue| queue.write_queue_nums() > i32::MAX as u32)
    {
        return Err(out_of_scope());
    }
    let selected = routing::verify(pins, &discovery, route).map_err(source_error)?;
    let brokers = selected
        .into_iter()
        .map(|(name, queues)| ScopedTopicBroker {
            name,
            read_queues: queues.read,
            write_queues: queues.write,
            permissions: queues.permissions,
        })
        .collect();
    Ok(ScopedTopicRoute {
        cluster: pins.cluster().to_owned(),
        topic: request.0,
        brokers,
    })
}

fn foreign_only(pins: &DoctorRequest, route: &TopicRouteData) -> bool {
    let pinned = |name: &str| pins.pins().contains_key(name);
    !route
        .broker_datas
        .iter()
        .any(|broker| pinned(broker.broker_name().as_str()))
        && !route
            .queue_datas
            .iter()
            .any(|queue| pinned(queue.broker_name().as_str()))
}

// Pinned discovery checks the selected cluster. A shared topic must also
// agree with the membership table for every other broker on this route.
fn verify_route_owners(discovery: &ClusterInfo, route: &TopicRouteData) -> CanonicalResult<()> {
    let clusters = discovery.cluster_addr_table.as_ref().ok_or_else(out_of_scope)?;
    let mut expected = HashMap::with_capacity(route.broker_datas.len());
    for broker in &route.broker_datas {
        let name = broker.broker_name().as_str();
        if name.is_empty() || broker.cluster().is_empty() || expected.insert(name, Some(broker.cluster())).is_some() {
            return Err(out_of_scope());
        }
    }
    for (cluster, members) in clusters {
        for name in members {
            if let Some(owner) = expected.get_mut(name.as_str()) {
                // Consume the expected membership once, rejecting a second claim.
                if owner.take() != Some(cluster.as_str()) {
                    return Err(out_of_scope());
                }
            }
        }
    }
    if expected.values().any(Option::is_some) {
        return Err(out_of_scope());
    }
    Ok(())
}

fn source_error(failure: Failure) -> Error {
    match failure {
        Failure::MissingRoute => Error::new(&rocketmq_error::ROUTE_TOPIC_NOT_FOUND),
        Failure::Denied => Error::new(&rocketmq_error::AUTH_PERMISSION_DENIED),
        Failure::Timeout => Error::new(&rocketmq_error::TRANSPORT_RESPONSE_TIMEOUT),
        Failure::Malformed
        | Failure::Mismatch
        | Failure::StaticTopic
        | Failure::RowLimit
        | Failure::VerificationLimit => out_of_scope(),
        Failure::Unavailable
        | Failure::Unsupported
        | Failure::OutsideRetryRoute
        | Failure::GroupMissing
        | Failure::Uncommitted
        | Failure::InvalidOffset
        | Failure::OffsetChanged
        | Failure::Cancelled => Error::new(&rocketmq_error::PROTOCOL_RESPONSE_FAILED),
    }
}

#[cfg(test)]
mod tests;
