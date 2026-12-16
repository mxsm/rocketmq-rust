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

//! A scoped query reads each group from verified masters without client-IP discovery.

use std::collections::BTreeMap;
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_client_rust::{ClientRuntime, ConsumerAdmin as _, DefaultMQAdminExt, RouteAdmin as _, TopicAdmin as _};
use rocketmq_error::Result as CanonicalResult;
use rocketmq_model::common::mix_all::get_retry_topic;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::subscription::subscription_group_config::validate_subscription_group_name;

use super::{admin_builder_with_credentials, AdminBuilder, ConsumerService};
use crate::client_adapter::services::admin::ServiceAdminSession;
use crate::client_adapter::services::cluster::{out_of_scope, verify_cluster};
use crate::client_adapter::services::errors::admin_validation_failed;
use crate::consumer_observation::sample::routing;
use crate::core::security::AdminCredentials;
use crate::read_client_adapter::DoctorRequest;
use crate::IntoCanonicalError;

mod monitoring;
pub use monitoring::ScopedMonitoringRequest;

/// A normalized group and optional exact topic. Omitting the topic never
/// broadens the query to other groups or causes a client list lookup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedConsumerProgressRequest {
    consumer_group: CheetahString,
    topic_name: Option<CheetahString>,
}

impl ScopedConsumerProgressRequest {
    /// The normalized group used for discovery and every broker read.
    pub fn consumer_group(&self) -> &str {
        &self.consumer_group
    }

    /// Validate before constructing any admin client or sending a request.
    ///
    /// # Errors
    /// Rejects a blank name, control characters, wildcards, names longer
    /// than 128 UTF-8 bytes after trimming, or invalid RocketMQ identifiers.
    pub fn try_new(consumer_group: &str, topic_name: Option<&str>) -> CanonicalResult<Self> {
        fn name(value: &str, field: &'static str) -> CanonicalResult<CheetahString> {
            let trimmed = value.trim();
            if value.contains(char::is_control) || value.contains(['*', '?']) || !(1..=128).contains(&trimmed.len()) {
                return Err(admin_validation_failed(field, "expected one exact name"));
            }
            Ok(trimmed.into())
        }

        let consumer_group = name(consumer_group, "consumer_group")?;
        validate_subscription_group_name(&consumer_group)
            .map_err(|_| admin_validation_failed("consumer_group", "invalid consumer group"))?;
        let topic_name = topic_name.map(|topic| name(topic, "topic_name")).transpose()?;
        if topic_name
            .as_ref()
            .is_some_and(|topic| !TopicValidator::validate_topic(topic).valid())
        {
            return Err(admin_validation_failed("topic_name", "invalid topic"));
        }
        Ok(Self {
            consumer_group,
            topic_name,
        })
    }
}

/// One queue from the queried master. Negative offset sentinels are missing
/// observations. A reported zero is a real observation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScopedConsumerProgressRow {
    pub topic: CheetahString,
    pub broker_name: CheetahString,
    pub queue_id: i32,
    pub broker_offset: Option<i64>,
    pub consumer_offset: Option<i64>,
    pub pull_offset: Option<i64>,
    pub last_timestamp: i64,
}

impl ScopedConsumerProgressRow {
    fn from_offsets((queue, offsets): (MessageQueue, OffsetWrapper)) -> Self {
        let observed = |offset: i64| (offset >= 0).then_some(offset);
        Self {
            topic: queue.topic().clone(),
            broker_name: queue.broker_name().clone(),
            queue_id: queue.queue_id(),
            broker_offset: observed(offsets.get_broker_offset()),
            consumer_offset: observed(offsets.get_consumer_offset()),
            pull_offset: observed(offsets.get_pull_offset()),
            last_timestamp: offsets.get_last_timestamp(),
        }
    }

    /// Signed broker minus committed offset. Missing inputs yield no lag.
    pub fn diff(&self) -> Option<i64> {
        self.broker_offset?.checked_sub(self.consumer_offset?)
    }

    /// Signed pulled minus committed offset, when both were observed.
    pub fn inflight(&self) -> Option<i64> {
        self.pull_offset?.checked_sub(self.consumer_offset?)
    }
}

impl ConsumerService {
    /// Read one group's queues from the verified retry-route masters.
    /// Results are ordered by topic, broker name and queue ID. An absent
    /// retry route or empty stats produces no rows.
    ///
    /// # Errors
    /// Returns `OUT_OF_SCOPE` for conflicting membership, routing or queue
    /// identity. Propagates client and transport failures without returning
    /// partial stats from the other brokers.
    pub async fn query_scoped_consumer_progress(
        request: ScopedConsumerProgressRequest,
        scope: &DoctorRequest,
        credentials: Option<AdminCredentials>,
        client_runtime: Arc<ClientRuntime>,
    ) -> CanonicalResult<Vec<ScopedConsumerProgressRow>> {
        let mut admin = scoped_session(scope, credentials, client_runtime).await?;
        let result = read_progress(&admin, scope, &request).await;
        admin.shutdown().await;
        result
    }
}

async fn scoped_session(
    scope: &DoctorRequest,
    credentials: Option<AdminCredentials>,
    client_runtime: Arc<ClientRuntime>,
) -> CanonicalResult<ServiceAdminSession> {
    // A VIP port rewrite would change the pinned endpoint after validation.
    let builder = AdminBuilder::new()
        .namesrv_addr(scope.nameserver())
        .vip_channel_enabled(false);
    admin_builder_with_credentials(builder, credentials, client_runtime)
        .build_and_start()
        .await
}

async fn verified_discovery(admin: &DefaultMQAdminExt, scope: &DoctorRequest) -> CanonicalResult<ClusterInfo> {
    let discovery = admin
        .examine_broker_cluster_info()
        .await
        .map_err(IntoCanonicalError::into_canonical_error)?;
    verify_cluster(scope, &discovery)?;
    Ok(discovery)
}

async fn read_progress(
    admin: &DefaultMQAdminExt,
    scope: &DoctorRequest,
    request: &ScopedConsumerProgressRequest,
) -> CanonicalResult<Vec<ScopedConsumerProgressRow>> {
    let discovery = verified_discovery(admin, scope).await?;
    read_verified_progress(admin, scope, &discovery, request).await
}

async fn read_verified_progress(
    admin: &DefaultMQAdminExt,
    scope: &DoctorRequest,
    discovery: &ClusterInfo,
    request: &ScopedConsumerProgressRequest,
) -> CanonicalResult<Vec<ScopedConsumerProgressRow>> {
    let retry = get_retry_topic(request.consumer_group());
    let Some(route) = admin
        .examine_topic_route_info(retry.into())
        .await
        .map_err(IntoCanonicalError::into_canonical_error)?
    else {
        return Ok(Vec::new());
    };
    // Validate the entire route before the first broker read. A route may
    // select a pinned master but may never supply a new destination.
    let selected = routing::verify(scope, discovery, route).map_err(|_| out_of_scope())?;
    let mut rows = BTreeMap::new();
    for broker in selected.keys() {
        let address = scope.pins().get(broker).ok_or_else(out_of_scope)?;
        let stats = admin
            .examine_consume_stats(
                request.consumer_group.clone(),
                request.topic_name.clone(),
                None,
                Some(address.as_str().into()),
                None,
            )
            .await
            .map_err(IntoCanonicalError::into_canonical_error)?;
        for (queue, offsets) in stats.offset_table {
            if queue.broker_name().as_str() != broker
                || queue.queue_id() < 0
                || !TopicValidator::validate_topic(queue.topic()).valid()
                || request.topic_name.as_ref().is_some_and(|topic| topic != queue.topic())
            {
                return Err(out_of_scope());
            }
            // MessageQueue identity includes all three components, even for
            // equal queue IDs in different topics or on different brokers.
            rows.insert(queue, offsets);
        }
    }
    Ok(rows.into_iter().map(ScopedConsumerProgressRow::from_offsets).collect())
}

#[cfg(test)]
mod tests;
