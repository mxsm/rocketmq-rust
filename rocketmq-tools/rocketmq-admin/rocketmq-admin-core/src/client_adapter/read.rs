// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! RocketMQ Client-backed adapter with no mutation traits in its public API.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use std::time::Duration;

use cheetah_string::CheetahString;
use rocketmq_client_rust::AclClientRPCHook;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_client_rust::MQAdminMessageReadExt;
use rocketmq_client_rust::MQAdminReadExt;
use rocketmq_client_rust::MQAdminTopicInventoryReadExt;
use rocketmq_client_rust::ReadFailureCode;
use rocketmq_client_rust::SessionCredentials;
use rocketmq_client_rust::SigningAlgorithm;
use rocketmq_error::Error as CanonicalError;
use rocketmq_model::common::key_builder::KeyBuilder;
use rocketmq_model::common::mix_all;
use rocketmq_model::topic::DLQ_GROUP_TOPIC_PREFIX;
use rocketmq_model::topic::RETRY_GROUP_TOPIC_PREFIX;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::body::consumer_connection::ConsumerConnection;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_protocol::protocol::body::producer_table_info::ProducerTableInfo;
use rocketmq_protocol::protocol::heartbeat::consume_type::ConsumeType;
use rocketmq_protocol::protocol::heartbeat::message_model::MessageModel;
use rocketmq_protocol::protocol::route::topic_route_data::TopicRouteData;

use crate::core::broker::project_broker_diagnostics;
use crate::core::broker::project_broker_log_filter_state;
use crate::core::broker::BrokerAllowlistedConfig;
use crate::core::broker::BrokerAllowlistedConfigTarget;
use crate::core::broker::BrokerLogFilterState;
use crate::core::broker::BrokerLogFilterStateTarget;
use crate::core::broker::BrokerQueryAdmin;
use crate::core::broker::BrokerRuntimeTargetStatus;
use crate::core::broker::BrokerSummary;
use crate::core::broker::ListBrokersRequest;
use crate::core::broker::ListBrokersResult;
use crate::core::broker::ProbeBrokerRuntimeRequest;
use crate::core::broker::ProbeBrokerRuntimeResult;
use crate::core::broker::ProbeBrokerRuntimeTargetRequest;
use crate::core::broker::QueryBrokerAllowlistedConfigRequest;
use crate::core::broker::QueryBrokerAllowlistedConfigTargetRequest;
use crate::core::broker::QueryBrokerDiagnosticsRequest;
use crate::core::broker::QueryBrokerDiagnosticsResult;
use crate::core::broker::QueryBrokerDiagnosticsTargetRequest;
use crate::core::broker::QueryBrokerLogFilterStateRequest;
use crate::core::broker::QueryBrokerLogFilterStateTargetRequest;
use crate::core::broker::{HealthBroker, HealthInstance, HealthRuntime};
use crate::core::broker_lag::{BrokerLagQueryAdmin, GroupLagRow, QueryBrokerLagRequest};
use crate::core::client_connection::ClientConnectionObservation;
use crate::core::client_connection::ClientConnectionQueryAdmin;
use crate::core::client_connection::ListProducerConnectionsRequest;
use crate::core::client_connection::ListProducerConnectionsResult;
use crate::core::client_connection::ProducerConnectionObservation;
use crate::core::client_connection::QueryConsumerConnectionsRequest;
use crate::core::client_connection::QueryConsumerConnectionsResult;
use crate::core::client_connection::QueryTopicProducerConnectionsRequest;
use crate::core::client_connection::QueryTopicProducerConnectionsResult;
use crate::core::clock::Clock;
use crate::core::config_state::ConfigStateQueryAdmin;
use crate::core::config_state::ConsumerGroupConfigStateRequest;
use crate::core::config_state::ConsumerGroupConfigStateResult;
use crate::core::config_state::TopicConfigStateRequest;
use crate::core::config_state::TopicConfigStateResult;
use crate::core::config_state::{ConditionalObject, ConditionalReview, ConditionalState};
use crate::core::consumer;
use crate::core::consumer::ConsumerQueryAdmin;
use crate::core::consumer_observation::ConsumerObservationQueryAdmin;
use crate::core::consumer_observation::QueryConsumerGroupDetailsRequest;
use crate::core::consumer_observation::QueryConsumerGroupDetailsResult;
use crate::core::consumer_observation::QueryConsumerProgressRequest;
use crate::core::consumer_observation::QueryConsumerProgressResult;
use crate::core::infrastructure_observation::InfrastructureObservationQueryAdmin;
use crate::core::infrastructure_observation::QueryControllerMetadataRequest;
use crate::core::infrastructure_observation::QueryControllerMetadataResult;
use crate::core::infrastructure_observation::QueryHaStatusRequest;
use crate::core::infrastructure_observation::QueryHaStatusResult;
use crate::core::infrastructure_observation::QueryNameserverConfigSummaryRequest;
use crate::core::infrastructure_observation::QueryNameserverConfigSummaryResult;
use crate::core::message::MessageMetadataQueryAdmin;
use crate::core::message::MessageMetadataRequest;
use crate::core::proxy::ProxyDrainPending;
use crate::core::proxy::ProxyDrainState;
use crate::core::proxy::ProxyQueryAdmin;
use crate::core::proxy::QueryProxyDrainStateRequest;
use crate::core::query::AdminQueryFailureCode;
use crate::core::query::AdminQueryResult;
use crate::core::query::AdminQuerySource;
use crate::core::query::AdminSourceFailure;
use crate::core::security::AdminCredentials;
use crate::core::topic::GetTopicRouteRequest;
use crate::core::topic::ListTopicsRequest;
use crate::core::topic::ListTopicsResult;
use crate::core::topic::QueryTopicConfigCasRequest;
use crate::core::topic::TopicBroker;
use crate::core::topic::TopicConfigCasState;
use crate::core::topic::TopicInventoryAdmin;
use crate::core::topic::TopicInventoryRequest;
use crate::core::topic::TopicInventoryResult;
use crate::core::topic::TopicQueryAdmin;
use crate::core::topic::TopicQueue;
use crate::core::topic::TopicRoute;
use crate::core::topic::TopicSummary;
use crate::core::topic_observation::QueryTopicConfigRequest;
use crate::core::topic_observation::QueryTopicConfigResult;
use crate::core::topic_observation::QueryTopicStatsRequest;
use crate::core::topic_observation::QueryTopicStatsResult;
use crate::core::topic_observation::QueryTopicSubscribersRequest;
use crate::core::topic_observation::QueryTopicSubscribersResult;
use crate::core::topic_observation::TopicObservationQueryAdmin;
use crate::core::topic_observation::TopicSubscriberQueryAdmin;
use crate::core::AdminError;
use crate::core::AdminFuture;
use crate::core::AdminResult;

#[path = "read/offset_plan.rs"]
pub mod offset_plan;

#[path = "read/inspect.rs"]
pub mod inspect;

#[path = "read/tail.rs"]
mod tail;

#[path = "read/lag.rs"]
mod lag;

#[path = "read/health.rs"]
mod health;

#[path = "read/pinned.rs"]
pub(crate) mod pinned;

#[path = "read/bulk.rs"]
mod bulk;

#[cfg(feature = "client-adapter")]
#[path = "read/log_level.rs"]
pub(crate) mod log_level;

#[cfg(feature = "client-adapter")]
#[path = "read/order.rs"]
mod order;

#[path = "read/conditional.rs"]
mod conditional;

#[path = "read/doctor.rs"]
mod doctor;
pub use crate::consumer_observation::sample::{SnapshotField, SnapshotMapping};
pub use doctor::{DoctorReport, DoctorRequest, DoctorStatus};

pub use rocketmq_client_rust::ClientRuntime;
pub use rocketmq_client_rust::ClientRuntimeConfig;
pub use rocketmq_client_rust::TelemetryHandle;

/// Configured logical Controller target used only inside the read adapter.
#[derive(Clone, PartialEq, Eq)]
pub struct ControllerObservationTarget {
    name: String,
    endpoint: String,
}

impl ControllerObservationTarget {
    pub fn new(name: impl Into<String>, endpoint: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            endpoint: endpoint.into(),
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }
}

impl std::fmt::Debug for ControllerObservationTarget {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ControllerObservationTarget")
            .field("name", &self.name)
            .field("endpoint", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone)]
pub struct ReadAdminBuilder {
    client_runtime: Arc<ClientRuntime>,
    config: crate::core::admin::AdminBuilder,
    credentials: Option<AdminCredentials>,
    require_verified_tls: bool,
    controller_targets: Vec<ControllerObservationTarget>,
}

impl ReadAdminBuilder {
    pub fn new(client_runtime: Arc<ClientRuntime>) -> Self {
        Self {
            client_runtime,
            config: crate::core::admin::AdminBuilder::new(),
            credentials: None,
            require_verified_tls: false,
            controller_targets: Vec::new(),
        }
    }

    pub fn namesrv_addr(mut self, addr: impl Into<String>) -> Self {
        self.config = self.config.namesrv_addr(addr);
        self
    }

    pub fn admin_group(mut self, group: impl Into<String>) -> Self {
        self.config = self.config.admin_group(group);
        self
    }

    pub fn instance_name(mut self, name: impl Into<String>) -> Self {
        self.config = self.config.instance_name(name);
        self
    }

    pub fn timeout_millis(mut self, timeout_millis: u64) -> Self {
        self.config = self.config.timeout_millis(timeout_millis);
        self
    }

    pub fn unit_name(mut self, name: impl Into<String>) -> Self {
        self.config = self.config.unit_name(name);
        self
    }

    pub fn vip_channel_enabled(mut self, enabled: bool) -> Self {
        self.config = self.config.vip_channel_enabled(enabled);
        self
    }

    pub fn use_tls(mut self, use_tls: bool) -> Self {
        self.config = self.config.use_tls(use_tls);
        self
    }

    /// Require TLS with server certificate verification and no implicit
    /// properties file. Startup fails if this build lacks TLS support or
    /// another builder call disables TLS.
    pub fn require_verified_tls(mut self) -> Self {
        self.require_verified_tls = true;
        self.use_tls(true)
    }

    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.config = self.config.clock(clock);
        self
    }

    /// Configures request signing for a normal read-only RocketMQ identity.
    ///
    /// Callers should obtain credential values from an environment or mounted
    /// secret reference. Credential values are redacted by both this crate and
    /// the underlying client hook.
    pub fn credentials(mut self, credentials: AdminCredentials) -> Self {
        self.credentials = Some(credentials);
        self
    }

    pub fn controller_targets(mut self, targets: Vec<ControllerObservationTarget>) -> Self {
        self.controller_targets = targets;
        self
    }

    pub async fn build_and_start(self) -> AdminResult<ReadAdminSession> {
        if self.require_verified_tls && (!cfg!(feature = "tls") || !self.config.configured_use_tls()) {
            return Err(AdminError::invalid_argument("tls", "verified TLS is required"));
        }
        let client_runtime = self.client_runtime;
        let config = self.config;
        let credentials = self.credentials;
        let controller_targets =
            crate::infrastructure_observation::validate_controller_targets(self.controller_targets)?;
        let clock = config.configured_clock();
        let now_millis = clock.now_millis();
        let admin_group = config
            .configured_admin_group()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("sre-read-admin-{now_millis}"));
        let timeout = Duration::from_millis(config.configured_timeout_millis());
        let mut admin = match credentials {
            Some(credentials) => DefaultMQAdminExt::with_admin_ext_group_rpc_hook_and_timeout(
                client_runtime.clone(),
                admin_group,
                Arc::new(read_acl_rpc_hook(&credentials)),
                timeout,
            ),
            None => DefaultMQAdminExt::with_admin_ext_group_and_timeout(client_runtime.clone(), admin_group, timeout),
        };
        let nameserver_endpoints = crate::infrastructure_observation::parse_nameserver_endpoints(
            config.configured_namesrv_addr().unwrap_or_default(),
        )?;
        if let Some(namesrv_addr) = config.configured_namesrv_addr() {
            admin.set_namesrv_addr(namesrv_addr);
        }
        let instance_name = config
            .configured_instance_name()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("sre-read-{now_millis}"));
        let client_config = admin.client_config_mut();
        client_config.set_instance_name(instance_name.into());
        client_config.set_vip_channel_enabled(config.configured_vip_channel_enabled());
        if let Some(unit_name) = config.configured_unit_name() {
            client_config.set_unit_name(unit_name.into());
        }
        if self.require_verified_tls || crate::admin_transport::verified_tls_required() {
            crate::admin_transport::require_verified_tls(client_config)?;
        } else {
            admin.set_use_tls(config.configured_use_tls());
        }
        MQAdminReadExt::start(&mut admin)
            .await
            .map_err(|source| promote_to_admin_error("start_read_admin_session", source))?;
        Ok(ReadAdminSession {
            inner: admin,
            client_runtime,
            clock,
            closed: false,
            controller_targets,
            nameserver_endpoints,
        })
    }

    pub async fn build_with_guard(self) -> AdminResult<ReadAdminGuard> {
        self.build_and_start().await.map(ReadAdminGuard::new)
    }
}

impl std::fmt::Debug for ReadAdminBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("ReadAdminBuilder")
            .field("client_runtime", &"explicit")
            .field("config", &self.config)
            .field("credentials", &self.credentials.as_ref().map(|_| "<redacted>"))
            .field("controller_targets", &self.controller_targets)
            .finish()
    }
}

fn read_acl_rpc_hook(credentials: &AdminCredentials) -> AclClientRPCHook {
    let credentials = match credentials.security_token() {
        Some(security_token) => {
            SessionCredentials::with_token(credentials.access_key(), credentials.secret_key(), security_token)
        }
        None => SessionCredentials::with_keys(credentials.access_key(), credentials.secret_key()),
    };
    AclClientRPCHook::with_signature_algorithm(credentials, SigningAlgorithm::HmacSha256)
}

#[must_use = "a started read admin session must be explicitly shut down"]
pub struct ReadAdminSession {
    inner: DefaultMQAdminExt,
    client_runtime: Arc<ClientRuntime>,
    clock: Arc<dyn Clock>,
    closed: bool,
    controller_targets: Vec<ControllerObservationTarget>,
    nameserver_endpoints: Vec<CheetahString>,
}

impl InfrastructureObservationQueryAdmin for ReadAdminSession {
    fn query_ha_pinned<'a>(
        &'a mut self,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<BTreeMap<String, bool>>> {
        Box::pin(async move {
            self.ensure_open()?;
            pinned::ha(&self.inner, masters).await
        })
    }

    fn query_ha_status<'a>(
        &'a mut self,
        request: &'a QueryHaStatusRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryHaStatusResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::infrastructure_observation::query_ha_status(&self.inner, &self.controller_targets, request).await
        })
    }

    fn query_controller_metadata<'a>(
        &'a mut self,
        request: &'a QueryControllerMetadataRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryControllerMetadataResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::infrastructure_observation::query_controller_metadata(&self.inner, &self.controller_targets, request)
                .await
        })
    }

    fn query_nameserver_config_summary<'a>(
        &'a mut self,
        request: &'a QueryNameserverConfigSummaryRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryNameserverConfigSummaryResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::infrastructure_observation::query_nameserver_config_summary(
                &self.inner,
                &self.nameserver_endpoints,
                request,
            )
            .await
        })
    }
}

fn nameserver_observation_target_configured(endpoints: &[CheetahString], requested: &str) -> bool {
    endpoints.iter().any(|endpoint| {
        crate::core::broker::canonical_remoting_endpoint(endpoint.as_str()).as_deref() == Some(requested)
    })
}

impl ReadAdminSession {
    /// Read sorted logical cluster names from the NameServer in one discovery
    /// request. No Broker endpoint from the response is contacted or returned.
    ///
    /// # Errors
    /// Rejects a closed session, a failed read, or any malformed cluster name.
    /// Discarding an invalid name could make an ambiguous selection look unique.
    pub async fn cluster_names(&mut self) -> AdminResult<Vec<String>> {
        self.ensure_open()?;
        let info = self
            .inner
            .examine_broker_cluster_info()
            .await
            .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
        let mut names = Vec::new();
        for name in info.cluster_addr_table.unwrap_or_default().into_keys() {
            if !crate::core::consumer_observation::QueueSampleRequest::valid_identifier(name.as_str()) {
                return Err(AdminError::operation_failed(
                    "examine_broker_cluster_info",
                    "invalid cluster name",
                ));
            }
            names.push(name.to_string());
        }
        names.sort_unstable();
        Ok(names)
    }

    /// Discover cluster membership and master addresses in one NameServer read.
    /// Never probe runtime statistics or substitute a replica for a missing
    /// master. The caller decides whether a Broker without one is acceptable.
    ///
    /// # Errors
    /// Returns an error for failed discovery, conflicting memberships, invalid
    /// names or duplicate endpoints.
    pub async fn cluster_master_inventory(&mut self) -> AdminResult<BTreeMap<String, MasterInventory>> {
        self.ensure_open()?;
        let info = self
            .inner
            .examine_broker_cluster_info()
            .await
            .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
        project_masters(info)
    }

    /// One uncached native NameServer read to a member of this session's
    /// configured allowlist. The request cannot select an arbitrary request code.
    ///
    /// # Errors
    /// Rejects a closed session, invalid bounds, or an unconfigured target before
    /// network dispatch. Source failures are closed typed reply outcomes.
    pub async fn observe_nameserver(
        &mut self,
        request: &crate::core::nameserver_route::NameserverObservationRequest,
    ) -> AdminResult<crate::core::nameserver_route::NameserverObservationReply> {
        use crate::core::nameserver_route::{NameserverObservationReply, NameserverObservationStatus as Status};
        use rocketmq_client_rust::{
            InfrastructureObservationReadErrorCode as Code, MQAdminNameserverRouteReadExt, NameserverReadOperation,
            NameserverReplyStatus as Native,
        };
        self.ensure_open()?;
        request.bounds.validate()?;
        if !nameserver_observation_target_configured(&self.nameserver_endpoints, request.endpoint()) {
            return Err(AdminError::invalid_argument(
                "nameserver",
                "observation target is not configured",
            ));
        }
        let operation = request
            .topic
            .as_ref()
            .map_or(NameserverReadOperation::ViewConfiguration, |topic| {
                NameserverReadOperation::TopicRoute { topic: topic.clone() }
            });
        let raw = match self
            .inner
            .nameserver_observation_at(
                CheetahString::from(request.endpoint()),
                operation,
                request.bounds.timeout_millis,
                request.bounds.max_body_bytes,
            )
            .await
        {
            Ok(reply) => reply,
            Err(error) => {
                return Ok(NameserverObservationReply {
                    status: match error.code() {
                        Code::PermissionDenied => Status::PermissionDenied,
                        Code::InvalidResponse => Status::Invalid,
                        Code::NotFound => Status::Unavailable,
                        Code::SourceUnavailable | Code::Timeout | Code::RateLimited => Status::Unavailable,
                    },
                    received_body_bytes: None,
                    rows: None,
                    view: None,
                    route: None,
                })
            }
        };
        let mut reply = NameserverObservationReply {
            status: match raw.status {
                Native::Success => Status::Available,
                Native::TopicAbsent => Status::TopicAbsent,
                Native::PermissionDenied => Status::PermissionDenied,
                Native::Unsupported => Status::Unsupported,
                Native::Unavailable => Status::Unavailable,
                Native::Invalid => Status::Invalid,
                Native::TooLarge => Status::TooLarge,
            },
            received_body_bytes: Some(raw.received_body_bytes),
            rows: None,
            view: None,
            route: None,
        };
        if raw.status != Native::Success {
            if raw.received_body_bytes == 0 {
                reply.rows = Some(0);
            }
            return Ok(reply);
        }
        match (&request.topic, &request.cluster) {
            (None, None) => {
                reply.rows = crate::core::nameserver_route::view_row_work(raw.body());
                match crate::core::nameserver_route::decode_nameserver_view(raw.body(), request.bounds.max_rows) {
                    Ok((view, rows)) => {
                        reply.view = Some(view);
                        reply.rows = Some(rows);
                    }
                    Err(status) => reply.status = status,
                }
            }
            (Some(topic), Some(cluster)) => {
                reply.rows = crate::core::nameserver_route::route_row_work(raw.body());
                match crate::core::nameserver_route::decode_nameserver_route(
                    raw.body(),
                    cluster,
                    topic,
                    request.bounds.max_rows,
                ) {
                    Ok(mut route) => {
                        route.origin = raw.route_origin;
                        reply.rows = Some(route.rows);
                        reply.route = Some(route);
                    }
                    Err(status) => reply.status = status,
                }
            }
            _ => reply.status = Status::Invalid,
        }
        Ok(reply)
    }

    pub async fn shutdown(&mut self) {
        if !self.closed {
            MQAdminReadExt::shutdown(&mut self.inner).await;
            self.closed = true;
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn client_runtime(&self) -> Arc<ClientRuntime> {
        Arc::clone(&self.client_runtime)
    }

    fn ensure_open(&self) -> AdminResult<()> {
        if self.closed {
            Err(AdminError::session_closed())
        } else {
            Ok(())
        }
    }

    /// Take one bounded, read-only sample for the selected business topic.
    /// Uses the context's cluster and pinned masters, independently of its
    /// doctor probe topic. Supply `std::future::pending()` for no cancellation.
    /// Cancellation retains completed observations and drops the pending read.
    /// The caller still owns session shutdown.
    ///
    /// # Errors
    /// Rejects a closed session, VIP rewriting, a different cluster or any
    /// NameServer selection other than the one pinned endpoint before dispatch.
    /// Remote failures remain typed evidence in the sample.
    pub async fn sample_queues(
        &mut self,
        pins: &DoctorRequest,
        request: &crate::core::consumer_observation::QueueSampleRequest,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> AdminResult<crate::core::consumer_observation::QueueSample> {
        self.check_queue_targets(pins, request)?;
        Ok(
            crate::consumer_observation::sample::run(&self.inner, pins, request, self.clock.now_millis(), cancelled)
                .await,
        )
    }

    /// Reads one sample and, only after both routes are verified, returns
    /// a keyed layout fingerprint for offline handoff. The raw sample stays
    /// process-local and must be redacted by the caller before serialization.
    ///
    /// # Errors
    /// Rejects a closed session, VIP rewriting, or mismatched target pins.
    pub async fn sample_queues_for_snapshot(
        &mut self,
        pins: &DoctorRequest,
        request: &crate::core::consumer_observation::QueueSampleRequest,
        mapping: &SnapshotMapping,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> AdminResult<(crate::core::consumer_observation::QueueSample, Option<String>)> {
        self.check_queue_targets(pins, request)?;
        Ok(crate::consumer_observation::sample::snapshot(
            &self.inner,
            pins,
            request,
            self.clock.now_millis(),
            mapping,
            cancelled,
        )
        .await)
    }

    /// Reads one watch slot on this session. Checks cancellation before
    /// each RPC and lets the one admitted RPC drain until its own cutoff,
    /// the eight-second sample limit, or the watch deadline, whichever is first.
    /// The caller owns scheduling, the stop signal and session shutdown.
    ///
    /// # Errors
    /// Rejects a closed session, VIP rewriting or mismatched cluster or
    /// NameServer pins. Remote failures stay in the returned evidence.
    pub async fn watch_queues_until(
        &mut self,
        pins: &DoctorRequest,
        request: &crate::core::consumer_observation::QueueSampleRequest,
        deadline: std::time::Instant,
        cancelled: impl std::future::Future<Output = ()>,
    ) -> AdminResult<crate::core::consumer_observation::QueueSample> {
        self.check_queue_targets(pins, request)?;
        Ok(crate::consumer_observation::sample::watch(
            &self.inner,
            pins,
            request,
            self.clock.now_millis(),
            deadline,
            cancelled,
        )
        .await)
    }

    fn check_queue_targets(
        &self,
        pins: &DoctorRequest,
        request: &crate::core::consumer_observation::QueueSampleRequest,
    ) -> AdminResult<()> {
        self.ensure_open()?;
        if self.inner.client_config().is_vip_channel_enabled()
            || pins.cluster() != request.cluster()
            || self.nameserver_endpoints.len() != 1
            || self.nameserver_endpoints[0].as_str() != pins.nameserver()
        {
            return Err(AdminError::invalid_argument(
                "sample",
                "session does not match the exact read targets",
            ));
        }
        Ok(())
    }

    /// Reads one message through the compile-time read-only client and returns
    /// only the fixed body-free metadata contract.
    pub async fn query_message_metadata(
        &self,
        topic: &str,
        message_id: &str,
    ) -> AdminResult<crate::core::message::MessageMetadata> {
        self.ensure_open()?;
        let metadata = MQAdminMessageReadExt::query_message_metadata(
            &self.inner,
            CheetahString::from(topic),
            CheetahString::from(message_id),
        )
        .await
        .map_err(|source| promote_to_admin_error("query_message_metadata", source))?;
        Ok(crate::core::message::MessageMetadata {
            topic: metadata.topic,
            message_id: metadata.message_id,
            unique_message_id: metadata.unique_message_id,
            born_timestamp: metadata.born_timestamp,
            store_timestamp: metadata.store_timestamp,
            queue_id: metadata.queue_id,
            queue_offset: metadata.queue_offset,
            store_size: metadata.store_size,
            reconsume_times: metadata.reconsume_times,
            sys_flag: metadata.sys_flag,
            flag: metadata.flag,
            prepared_transaction_offset: metadata.prepared_transaction_offset,
        })
    }
}

impl Drop for ReadAdminSession {
    fn drop(&mut self) {
        if !self.closed {
            tracing::warn!("read admin session dropped before explicit shutdown");
        }
    }
}

impl ProxyQueryAdmin for ReadAdminSession {
    fn query_drain_state<'a>(
        &'a mut self,
        request: &'a QueryProxyDrainStateRequest,
    ) -> AdminFuture<'a, ProxyDrainState> {
        Box::pin(async move {
            self.ensure_open()?;
            let proxy_addr = request.proxy_addr.trim();
            if proxy_addr.is_empty() {
                return Err(AdminError::invalid_argument("proxyAddr", "must not be empty"));
            }
            let state = self
                .inner
                .proxy_drain_state(CheetahString::from(proxy_addr))
                .await
                .map_err(|source| promote_to_admin_error("proxy_drain_state", source))?;
            map_proxy_drain_state(state)
        })
    }
}

#[must_use = "the guard owns a live read admin session; call shutdown when complete"]
pub struct ReadAdminGuard {
    session: ReadAdminSession,
}

impl ReadAdminGuard {
    fn new(session: ReadAdminSession) -> Self {
        Self { session }
    }

    pub async fn shutdown(mut self) {
        self.session.shutdown().await;
    }

    pub fn inner(&self) -> &ReadAdminSession {
        &self.session
    }

    pub fn inner_mut(&mut self) -> &mut ReadAdminSession {
        &mut self.session
    }
}

impl Deref for ReadAdminGuard {
    type Target = ReadAdminSession;

    fn deref(&self) -> &Self::Target {
        self.inner()
    }
}

impl DerefMut for ReadAdminGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.inner_mut()
    }
}

impl BrokerQueryAdmin for ReadAdminSession {
    fn query_health_inventory<'a>(&'a mut self, cluster: &'a str) -> AdminFuture<'a, Vec<HealthBroker>> {
        Box::pin(health::inventory(self, cluster))
    }

    fn query_health_runtime<'a>(&'a mut self, instance: &'a HealthInstance) -> AdminFuture<'a, HealthRuntime> {
        Box::pin(health::runtime(self, instance))
    }

    fn query_health_config<'a>(
        &'a mut self,
        instance: &'a HealthInstance,
    ) -> AdminFuture<'a, crate::core::diagnosis::broker::Config> {
        Box::pin(health::config(self, instance))
    }

    fn query_health_ha<'a>(
        &'a mut self,
        cluster: &'a str,
        broker: &'a HealthBroker,
    ) -> AdminFuture<'a, crate::core::infrastructure_observation::BrokerHaObservation> {
        Box::pin(health::ha(self, cluster, broker))
    }

    fn query_slow_consumer_protection_pinned<'a>(
        &'a mut self,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<BTreeMap<String, Option<bool>>>> {
        Box::pin(async move {
            self.ensure_open()?;
            pinned::slow_consumer_protection(&self.inner, masters).await
        })
    }

    fn query_broker_runtime_pinned<'a>(
        &'a mut self,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<crate::core::broker::BrokerRuntimeRow>>> {
        Box::pin(async move {
            self.ensure_open()?;
            pinned::runtime(&self.inner, masters).await
        })
    }

    fn list_brokers<'a>(&'a mut self, request: &'a ListBrokersRequest) -> AdminFuture<'a, ListBrokersResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let cluster_info = self
                .inner
                .examine_broker_cluster_info()
                .await
                .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
            let broker_names = cluster_info
                .cluster_addr_table
                .as_ref()
                .and_then(|table| table.get(request.cluster.as_str()))
                .cloned()
                .unwrap_or_default();
            let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
            let now_millis = self.clock.now_millis();
            let mut brokers = Vec::new();
            for broker_name in broker_names {
                let Some(broker_data) = broker_table.get(&broker_name) else {
                    continue;
                };
                for (broker_id, broker_addr) in broker_data.broker_addrs() {
                    let runtime = self.inner.fetch_broker_runtime_stats(broker_addr.clone()).await.ok();
                    brokers.push(build_broker_summary(
                        request.cluster.clone(),
                        broker_name.to_string(),
                        *broker_id,
                        broker_addr.to_string(),
                        runtime.as_ref(),
                        now_millis,
                    ));
                }
            }
            brokers.sort_by(|left, right| {
                left.broker_name
                    .cmp(&right.broker_name)
                    .then(left.broker_id.cmp(&right.broker_id))
            });
            Ok(ListBrokersResult { brokers })
        })
    }

    fn list_brokers_with_evidence<'a>(
        &'a mut self,
        request: &'a ListBrokersRequest,
    ) -> AdminFuture<'a, AdminQueryResult<ListBrokersResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let cluster_info = self
                .inner
                .examine_broker_cluster_info()
                .await
                .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
            let broker_names = cluster_info
                .cluster_addr_table
                .as_ref()
                .and_then(|table| table.get(request.cluster.as_str()))
                .cloned()
                .unwrap_or_default();
            let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
            let now_millis = self.clock.now_millis();
            let mut brokers = Vec::new();
            let mut successful_sources = 0usize;
            let mut failures = Vec::new();
            for broker_name in broker_names {
                let Some(broker_data) = broker_table.get(&broker_name) else {
                    failures.push(AdminSourceFailure::new(
                        AdminQuerySource::BrokerRuntime,
                        AdminQueryFailureCode::InvalidResponse,
                        false,
                        broker_name.as_str(),
                    ));
                    continue;
                };
                if broker_data.broker_addrs().is_empty() {
                    failures.push(AdminSourceFailure::new(
                        AdminQuerySource::BrokerRuntime,
                        AdminQueryFailureCode::InvalidResponse,
                        false,
                        broker_name.as_str(),
                    ));
                    continue;
                }
                for (broker_id, broker_addr) in broker_data.broker_addrs() {
                    match self.inner.fetch_broker_runtime_stats(broker_addr.clone()).await {
                        Ok(runtime) => {
                            successful_sources += 1;
                            brokers.push(build_broker_summary(
                                request.cluster.clone(),
                                broker_name.to_string(),
                                *broker_id,
                                broker_addr.to_string(),
                                Some(&runtime),
                                now_millis,
                            ));
                        }
                        Err(error) => failures.push(source_failure_from_error(
                            AdminQuerySource::BrokerRuntime,
                            broker_name.as_str(),
                            &error,
                        )),
                    }
                }
            }
            brokers.sort_by(|left, right| {
                left.broker_name
                    .cmp(&right.broker_name)
                    .then(left.broker_id.cmp(&right.broker_id))
            });
            AdminQueryResult::from_sources(ListBrokersResult { brokers }, successful_sources, failures)
        })
    }

    fn probe_broker_runtime<'a>(
        &'a mut self,
        request: &'a ProbeBrokerRuntimeRequest,
    ) -> AdminFuture<'a, AdminQueryResult<ProbeBrokerRuntimeResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let cluster_info = self
                .inner
                .examine_broker_cluster_info()
                .await
                .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
            let broker_names = cluster_info
                .cluster_addr_table
                .as_ref()
                .and_then(|table| table.get(request.cluster.as_str()))
                .cloned()
                .unwrap_or_default();
            let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
            let mut result = ProbeBrokerRuntimeResult::default();
            let mut successful_sources = 0usize;
            let mut failures = Vec::new();
            for broker_name in broker_names {
                let Some(broker_data) = broker_table.get(&broker_name) else {
                    result.attempted += 1;
                    failures.push(AdminSourceFailure::new(
                        AdminQuerySource::BrokerRuntime,
                        AdminQueryFailureCode::InvalidResponse,
                        false,
                        broker_name.as_str(),
                    ));
                    continue;
                };
                if broker_data.broker_addrs().is_empty() {
                    result.attempted += 1;
                    failures.push(AdminSourceFailure::new(
                        AdminQuerySource::BrokerRuntime,
                        AdminQueryFailureCode::InvalidResponse,
                        false,
                        broker_name.as_str(),
                    ));
                    continue;
                }
                for broker_addr in broker_data.broker_addrs().values() {
                    result.attempted += 1;
                    match self.inner.fetch_broker_runtime_stats(broker_addr.clone()).await {
                        Ok(_) => successful_sources += 1,
                        Err(error) => failures.push(source_failure_from_error(
                            AdminQuerySource::BrokerRuntime,
                            broker_name.as_str(),
                            &error,
                        )),
                    }
                }
            }
            AdminQueryResult::from_sources(result, successful_sources, failures)
        })
    }

    fn probe_broker_runtime_target<'a>(
        &'a mut self,
        request: &'a ProbeBrokerRuntimeTargetRequest,
    ) -> AdminFuture<'a, BrokerRuntimeTargetStatus> {
        Box::pin(async move {
            self.ensure_open()?;
            let cluster_info = self
                .inner
                .examine_broker_cluster_info()
                .await
                .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
            let broker_names = cluster_info
                .cluster_addr_table
                .as_ref()
                .and_then(|table| table.get(request.cluster.as_str()))
                .cloned()
                .unwrap_or_default();
            if !broker_names
                .iter()
                .any(|broker_name| broker_name.as_str() == request.broker_name)
            {
                return Ok(BrokerRuntimeTargetStatus::NotFound);
            }
            let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
            let Some(broker_data) = broker_table.get(request.broker_name.as_str()) else {
                return Ok(BrokerRuntimeTargetStatus::SourceUnavailable);
            };
            for broker_addr in broker_data
                .broker_addrs()
                .values()
                .filter(|broker_addr| !broker_addr.as_str().trim().is_empty())
            {
                if self.inner.fetch_broker_runtime_stats(broker_addr.clone()).await.is_ok() {
                    return Ok(BrokerRuntimeTargetStatus::Available);
                }
            }
            Ok(BrokerRuntimeTargetStatus::SourceUnavailable)
        })
    }

    fn query_broker_diagnostics<'a>(
        &'a mut self,
        request: &'a QueryBrokerDiagnosticsRequest,
    ) -> AdminFuture<'a, QueryBrokerDiagnosticsResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let cluster_info = self
                .inner
                .examine_broker_cluster_info()
                .await
                .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
            let broker_names = cluster_info
                .cluster_addr_table
                .as_ref()
                .and_then(|table| table.get(request.cluster.as_str()))
                .cloned()
                .unwrap_or_default();
            let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
            let observed_at_millis = self.clock.now_millis();
            let mut brokers = Vec::new();
            let mut unavailable_brokers = 0usize;
            for broker_name in broker_names {
                let Some(broker_data) = broker_table.get(&broker_name) else {
                    continue;
                };
                for (broker_id, broker_addr) in broker_data.broker_addrs() {
                    match self.inner.fetch_broker_runtime_stats(broker_addr.clone()).await {
                        Ok(runtime) => brokers.push(project_broker_diagnostics(
                            broker_name.to_string(),
                            *broker_id,
                            &runtime,
                        )),
                        Err(_) => unavailable_brokers = unavailable_brokers.saturating_add(1),
                    }
                }
            }
            brokers.sort_by(|left, right| {
                left.broker_name
                    .cmp(&right.broker_name)
                    .then(left.broker_id.cmp(&right.broker_id))
            });
            Ok(QueryBrokerDiagnosticsResult {
                schema_version: crate::core::broker::BROKER_DIAGNOSTICS_SCHEMA_VERSION.to_owned(),
                observed_at_millis,
                partial: unavailable_brokers > 0
                    || brokers
                        .iter()
                        .any(|broker| broker.coverage != crate::core::broker::BrokerDiagnosticsCoverage::Available),
                brokers,
                unavailable_brokers,
            })
        })
    }

    fn query_broker_diagnostics_target_with_evidence<'a>(
        &'a mut self,
        request: &'a QueryBrokerDiagnosticsTargetRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryBrokerDiagnosticsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let (targets, mut failures) = exact_broker_targets(
                &self.inner,
                request.cluster(),
                request.broker_name(),
                AdminQuerySource::BrokerRuntime,
            )
            .await?;
            let observed_at_millis = self.clock.now_millis();
            let mut brokers = Vec::new();
            let mut successful_sources = 0usize;
            for (broker_id, broker_addr) in targets {
                let logical_target = broker_instance_target(request.broker_name(), broker_id);
                match self.inner.fetch_broker_runtime_stats(broker_addr).await {
                    Ok(runtime) => {
                        successful_sources += 1;
                        brokers.push(project_broker_diagnostics(
                            request.broker_name().to_string(),
                            broker_id,
                            &runtime,
                        ));
                    }
                    Err(error) => failures.push(source_failure_from_error(
                        AdminQuerySource::BrokerRuntime,
                        &logical_target,
                        &error,
                    )),
                }
            }
            brokers.sort_by_key(|broker| broker.broker_id);
            let unavailable_brokers = failures.len();
            let partial_diagnostics = brokers
                .iter()
                .any(|broker| broker.coverage != crate::core::broker::BrokerDiagnosticsCoverage::Available);
            let data = QueryBrokerDiagnosticsResult {
                schema_version: crate::core::broker::BROKER_DIAGNOSTICS_SCHEMA_VERSION.to_owned(),
                observed_at_millis,
                brokers,
                unavailable_brokers,
                partial: unavailable_brokers > 0 || partial_diagnostics,
            };
            let mut result = AdminQueryResult::from_sources(data, successful_sources, failures)?;
            if partial_diagnostics {
                result.partial = true;
                result.warnings.push("broker_diagnostics_incomplete".to_string());
                result.warnings.sort();
                result.warnings.dedup();
            }
            Ok(result)
        })
    }

    fn query_allowlisted_config<'a>(
        &'a mut self,
        request: &'a QueryBrokerAllowlistedConfigRequest,
    ) -> AdminFuture<'a, BrokerAllowlistedConfig> {
        Box::pin(async move {
            self.ensure_open()?;
            self.inner
                .get_broker_config_allowlisted(CheetahString::from(request.broker_addr.as_str()))
                .await
                .map(project_allowlisted_config)
                .map_err(|source| promote_to_admin_error("get_broker_config_allowlisted", source))
        })
    }

    fn query_allowlisted_config_target_with_evidence<'a>(
        &'a mut self,
        request: &'a QueryBrokerAllowlistedConfigTargetRequest,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<BrokerAllowlistedConfigTarget>>> {
        Box::pin(async move {
            self.ensure_open()?;
            let (targets, mut failures) = exact_broker_targets(
                &self.inner,
                request.cluster(),
                request.broker_name(),
                AdminQuerySource::BrokerConfig,
            )
            .await?;
            let mut rows = Vec::new();
            let mut successful_sources = 0usize;
            for (broker_id, broker_addr) in targets {
                let logical_target = broker_instance_target(request.broker_name(), broker_id);
                match self.inner.get_broker_config_allowlisted(broker_addr).await {
                    Ok(config) => {
                        successful_sources += 1;
                        rows.push(BrokerAllowlistedConfigTarget {
                            broker_name: request.broker_name().to_string(),
                            broker_id,
                            config: project_allowlisted_config(config),
                        });
                    }
                    Err(error) => failures.push(source_failure_from_error(
                        AdminQuerySource::BrokerConfig,
                        &logical_target,
                        &error,
                    )),
                }
            }
            rows.sort_by_key(|row| row.broker_id);
            AdminQueryResult::from_sources(rows, successful_sources, failures)
        })
    }

    fn query_log_filter_state<'a>(
        &'a mut self,
        request: &'a QueryBrokerLogFilterStateRequest,
    ) -> AdminFuture<'a, BrokerLogFilterState> {
        Box::pin(async move {
            self.ensure_open()?;
            let runtime = self
                .inner
                .fetch_broker_runtime_stats(CheetahString::from(request.broker_addr.as_str()))
                .await
                .map_err(|source| promote_to_admin_error("fetch_broker_runtime_stats", source))?;
            Ok(project_broker_log_filter_state(request.logger.clone(), &runtime))
        })
    }

    fn query_log_filter_state_target_with_evidence<'a>(
        &'a mut self,
        request: &'a QueryBrokerLogFilterStateTargetRequest,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<BrokerLogFilterStateTarget>>> {
        Box::pin(async move {
            self.ensure_open()?;
            let (targets, mut failures) = exact_broker_targets(
                &self.inner,
                request.cluster(),
                request.broker_name(),
                AdminQuerySource::BrokerLogFilter,
            )
            .await?;
            let mut rows = Vec::new();
            let mut successful_sources = 0usize;
            for (broker_id, broker_addr) in targets {
                let logical_target = broker_instance_target(request.broker_name(), broker_id);
                match self.inner.fetch_broker_runtime_stats(broker_addr).await {
                    Ok(runtime) => {
                        successful_sources += 1;
                        rows.push(BrokerLogFilterStateTarget {
                            broker_name: request.broker_name().to_string(),
                            broker_id,
                            state: project_broker_log_filter_state(request.logger().to_string(), &runtime),
                        });
                    }
                    Err(error) => failures.push(source_failure_from_error(
                        AdminQuerySource::BrokerLogFilter,
                        &logical_target,
                        &error,
                    )),
                }
            }
            rows.sort_by_key(|row| row.broker_id);
            AdminQueryResult::from_sources(rows, successful_sources, failures)
        })
    }
}

impl ClientConnectionQueryAdmin for ReadAdminSession {
    fn query_consumer_connections_pinned<'a>(
        &'a mut self,
        request: &'a QueryConsumerConnectionsRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<crate::core::client_connection::PinnedConsumerConnections>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_runtime::pinned::connections(&self.inner, request, masters).await
        })
    }

    fn query_consumer_connections<'a>(
        &'a mut self,
        request: &'a QueryConsumerConnectionsRequest,
    ) -> AdminFuture<'a, QueryConsumerConnectionsResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let targets = cluster_broker_targets(&self.inner, &request.cluster).await?;
            let mut connections = BTreeMap::new();
            let mut failed_brokers = BTreeSet::new();
            let mut queried_brokers = BTreeSet::new();
            let mut truncated = false;
            for (broker_name, broker_addr) in targets {
                if request
                    .broker_name
                    .as_ref()
                    .is_some_and(|expected| expected != &broker_name)
                {
                    continue;
                }
                queried_brokers.insert(broker_name.clone());
                match self
                    .inner
                    .examine_consumer_connection_info(
                        CheetahString::from(request.consumer_group.as_str()),
                        Some(broker_addr),
                    )
                    .await
                {
                    Ok(connection) => {
                        for row in consumer_connection_rows(&broker_name, connection) {
                            let identity = client_connection_identity(&row);
                            connections.entry(identity).or_insert(row);
                            if connections.len() > request.max_connections {
                                truncated = true;
                                break;
                            }
                        }
                    }
                    Err(_) => {
                        failed_brokers.insert(broker_name);
                    }
                }
                if truncated {
                    break;
                }
            }
            let connections = connections
                .into_values()
                .take(request.max_connections)
                .collect::<Vec<_>>();
            Ok(QueryConsumerConnectionsResult {
                consumer_group: request.consumer_group.clone(),
                connections,
                queried_broker_count: queried_brokers.len(),
                failed_brokers: failed_brokers.into_iter().collect(),
                truncated,
            })
        })
    }

    fn query_consumer_connections_with_evidence<'a>(
        &'a mut self,
        request: &'a QueryConsumerConnectionsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryConsumerConnectionsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let (targets, mut failures) = cluster_broker_targets_with_evidence(
                &self.inner,
                &request.cluster,
                AdminQuerySource::ConsumerConnection,
            )
            .await?;
            failures.retain(|failure| {
                request
                    .broker_name
                    .as_ref()
                    .is_none_or(|expected| expected == failure.logical_target())
            });
            let mut connections = BTreeMap::new();
            let mut queried_brokers = failures
                .iter()
                .map(|failure| failure.logical_target().to_string())
                .collect::<BTreeSet<_>>();
            let mut successful_sources = 0usize;
            let mut truncated = false;
            for (broker_name, broker_addr) in targets {
                if request
                    .broker_name
                    .as_ref()
                    .is_some_and(|expected| expected != &broker_name)
                {
                    continue;
                }
                queried_brokers.insert(broker_name.clone());
                match self
                    .inner
                    .observe_consumer_connection_at(CheetahString::from(request.consumer_group.as_str()), broker_addr)
                    .await
                {
                    Ok(connection) => {
                        successful_sources += 1;
                        for row in consumer_connection_rows(&broker_name, connection) {
                            let identity = client_connection_identity(&row);
                            connections.entry(identity).or_insert(row);
                            if connections.len() > request.max_connections {
                                truncated = true;
                                break;
                            }
                        }
                    }
                    Err(error) => failures.push(source_failure_from_error(
                        AdminQuerySource::ConsumerConnection,
                        &broker_name,
                        &error,
                    )),
                }
                if truncated {
                    break;
                }
            }
            let connections = connections
                .into_values()
                .take(request.max_connections)
                .collect::<Vec<_>>();
            let failed_brokers = failures
                .iter()
                .map(|failure| failure.logical_target().to_string())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            AdminQueryResult::from_sources(
                QueryConsumerConnectionsResult {
                    consumer_group: request.consumer_group.clone(),
                    connections,
                    queried_broker_count: queried_brokers.len(),
                    failed_brokers,
                    truncated,
                },
                successful_sources,
                failures,
            )
        })
    }

    fn list_producer_connections<'a>(
        &'a mut self,
        request: &'a ListProducerConnectionsRequest,
    ) -> AdminFuture<'a, ListProducerConnectionsResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let targets = cluster_broker_targets(&self.inner, &request.cluster).await?;
            let mut connections = BTreeMap::new();
            let mut failed_brokers = BTreeSet::new();
            let mut queried_brokers = BTreeSet::new();
            let mut truncated = false;
            for (broker_name, broker_addr) in targets {
                if request
                    .broker_name
                    .as_ref()
                    .is_some_and(|expected| expected != &broker_name)
                {
                    continue;
                }
                queried_brokers.insert(broker_name.clone());
                match self.inner.get_all_producer_info(broker_addr).await {
                    Ok(table) => {
                        for row in producer_connection_rows(&broker_name, table, request.producer_group.as_deref()) {
                            let identity = (row.producer_group.clone(), client_connection_identity(&row.connection));
                            connections.entry(identity).or_insert(row);
                            if connections.len() > request.max_connections {
                                truncated = true;
                                break;
                            }
                        }
                    }
                    Err(_) => {
                        failed_brokers.insert(broker_name);
                    }
                }
                if truncated {
                    break;
                }
            }
            let connections = connections
                .into_values()
                .take(request.max_connections)
                .collect::<Vec<_>>();
            Ok(ListProducerConnectionsResult {
                connections,
                queried_broker_count: queried_brokers.len(),
                failed_brokers: failed_brokers.into_iter().collect(),
                truncated,
            })
        })
    }

    fn list_producer_connections_with_evidence<'a>(
        &'a mut self,
        request: &'a ListProducerConnectionsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<ListProducerConnectionsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let (targets, mut failures) = cluster_broker_targets_with_evidence(
                &self.inner,
                &request.cluster,
                AdminQuerySource::ProducerConnection,
            )
            .await?;
            failures.retain(|failure| {
                request
                    .broker_name
                    .as_ref()
                    .is_none_or(|expected| expected == failure.logical_target())
            });
            let mut connections = BTreeMap::new();
            let mut queried_brokers = failures
                .iter()
                .map(|failure| failure.logical_target().to_string())
                .collect::<BTreeSet<_>>();
            let mut successful_sources = 0usize;
            let mut truncated = false;
            for (broker_name, broker_addr) in targets {
                if request
                    .broker_name
                    .as_ref()
                    .is_some_and(|expected| expected != &broker_name)
                {
                    continue;
                }
                queried_brokers.insert(broker_name.clone());
                match self.inner.get_all_producer_info(broker_addr).await {
                    Ok(table) => {
                        successful_sources += 1;
                        for row in producer_connection_rows(&broker_name, table, request.producer_group.as_deref()) {
                            let identity = (row.producer_group.clone(), client_connection_identity(&row.connection));
                            connections.entry(identity).or_insert(row);
                            if connections.len() > request.max_connections {
                                truncated = true;
                                break;
                            }
                        }
                    }
                    Err(error) => failures.push(source_failure_from_error(
                        AdminQuerySource::ProducerConnection,
                        &broker_name,
                        &error,
                    )),
                }
                if truncated {
                    break;
                }
            }
            let connections = connections
                .into_values()
                .take(request.max_connections)
                .collect::<Vec<_>>();
            let failed_brokers = failures
                .iter()
                .map(|failure| failure.logical_target().to_string())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            AdminQueryResult::from_sources(
                ListProducerConnectionsResult {
                    connections,
                    queried_broker_count: queried_brokers.len(),
                    failed_brokers,
                    truncated,
                },
                successful_sources,
                failures,
            )
        })
    }

    fn query_topic_producer_connections<'a>(
        &'a mut self,
        request: &'a QueryTopicProducerConnectionsRequest,
    ) -> AdminFuture<'a, QueryTopicProducerConnectionsResult> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::read_queries::query_topic_producer_connections(&self.inner, request)
                .await
                .map(|result| result.data)
        })
    }

    fn query_topic_producer_connections_with_evidence<'a>(
        &'a mut self,
        request: &'a QueryTopicProducerConnectionsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryTopicProducerConnectionsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::read_queries::query_topic_producer_connections(&self.inner, request).await
        })
    }
}

impl MessageMetadataQueryAdmin for ReadAdminSession {
    fn query_message_metadata<'a>(
        &'a mut self,
        request: &'a MessageMetadataRequest,
    ) -> AdminFuture<'a, crate::core::message::MessageMetadata> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::read_queries::query_message_metadata(&self.inner, request).await
        })
    }

    fn query_message_metadata_pinned<'a>(
        &'a mut self,
        request: &'a MessageMetadataRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, crate::core::message::MessageMetadata> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::core::broker::validate_pinned_masters(masters)?;
            let source = crate::read_queries::decode_message_endpoint(&request.message_id)?;
            let endpoint = masters
                .values()
                .find(|endpoint| endpoint.parse().ok() == Some(source))
                .ok_or_else(|| AdminError::invalid_argument("message_id", "unregistered master"))?;
            self.inner
                .inspect_physical_id_at(endpoint, &request.message_id)
                .await
                .map(crate::message_index::metadata)
                .map_err(|source| pinned::metadata_error("query_message_metadata_pinned", source))
        })
    }

    fn query_queue_message_metadata<'a>(
        &'a mut self,
        queue: &'a crate::core::queue::QueueRef,
        offset: i64,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, Option<crate::core::message::MessageMetadata>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::core::broker::validate_pinned_masters(masters)?;
            let endpoint = masters
                .get(&queue.broker_name)
                .ok_or_else(|| AdminError::invalid_argument("broker", "unregistered master"))?;
            let metadata = self
                .inner
                .inspect_queue_position_at(endpoint, &queue.topic, queue.queue_id, offset)
                .await
                .map_err(|source| pinned::metadata_error("query_queue_message_metadata", source))?;
            Ok(metadata.map(crate::message_index::metadata))
        })
    }
}

impl ConfigStateQueryAdmin for ReadAdminSession {
    fn query_conditional_state_at<'a>(
        &'a mut self,
        endpoint: &'a str,
        object: &'a ConditionalObject,
    ) -> AdminFuture<'a, ConditionalState> {
        Box::pin(async move { Ok(self.query_conditional_review_at(endpoint, object).await?.state) })
    }

    fn query_conditional_review_at<'a>(
        &'a mut self,
        endpoint: &'a str,
        object: &'a ConditionalObject,
    ) -> AdminFuture<'a, ConditionalReview> {
        Box::pin(async move {
            self.ensure_open()?;
            conditional::read(&self.inner, endpoint, object).await
        })
    }

    fn query_topic_config_state<'a>(
        &'a mut self,
        request: &'a TopicConfigStateRequest,
    ) -> AdminFuture<'a, AdminQueryResult<TopicConfigStateResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::read_queries::query_topic_config_state(&self.inner, request).await
        })
    }

    fn query_consumer_group_config_state<'a>(
        &'a mut self,
        request: &'a ConsumerGroupConfigStateRequest,
    ) -> AdminFuture<'a, AdminQueryResult<ConsumerGroupConfigStateResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::read_queries::query_consumer_group_config_state(&self.inner, request).await
        })
    }

    fn get_all_subscription_group<'a>(
        &'a mut self,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<consumer::GroupConfigTables>> {
        Box::pin(async move {
            self.ensure_open()?;
            bulk::groups(&self.inner, masters).await
        })
    }
}

impl TopicObservationQueryAdmin for ReadAdminSession {
    fn query_topic_stats_pinned<'a>(
        &'a mut self,
        request: &'a QueryTopicStatsRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<QueryTopicStatsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            pinned::stats(&self.inner, request, masters).await
        })
    }

    fn query_topic_stats<'a>(
        &'a mut self,
        request: &'a QueryTopicStatsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryTopicStatsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::topic_observation::query_topic_stats(&self.inner, request).await
        })
    }

    fn query_topic_config<'a>(
        &'a mut self,
        request: &'a QueryTopicConfigRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryTopicConfigResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::topic_observation::query_topic_config(&self.inner, request).await
        })
    }
}

impl crate::core::consumer_runtime::ConsumerRuntimeQueryAdmin for ReadAdminSession {
    fn query_consumer_client_runtime_pinned<'a>(
        &'a mut self,
        request: &'a crate::core::consumer_runtime::QueryConsumerClientRuntimeRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, crate::core::consumer_runtime::ConsumerClientRuntime> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_runtime::pinned::runtime(&self.inner, request, masters).await
        })
    }

    fn query_consumer_client_runtime<'a>(
        &'a mut self,
        request: &'a crate::core::consumer_runtime::QueryConsumerClientRuntimeRequest,
    ) -> AdminFuture<'a, crate::core::consumer_runtime::ConsumerClientRuntime> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_runtime::query_consumer_client_runtime(&self.inner, request).await
        })
    }
}

impl crate::core::security::AclUserQueryAdmin for ReadAdminSession {
    fn query_acl_users<'a>(
        &'a mut self,
        request: &'a crate::core::security::AclUserQueryRequest,
    ) -> AdminFuture<'a, crate::core::security::AclUserQueryResult> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::acl_users::query_acl_users(&self.inner, request).await
        })
    }
}

impl crate::core::lite::LiteBrokerQueryAdmin for ReadAdminSession {
    fn query_lite_broker_info<'a>(
        &'a mut self,
        request: &'a crate::core::lite::LiteBrokerQueryRequest,
    ) -> AdminFuture<'a, crate::core::lite::LiteBrokerObservation> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::lite_observation::query_lite_broker_info(&self.inner, request).await
        })
    }
}

impl crate::core::message_index::MessageIndexQueryAdmin for ReadAdminSession {
    fn find_messages_by_key<'a>(
        &'a mut self,
        request: &'a crate::core::message_index::FindMessagesByKeyRequest,
    ) -> AdminFuture<'a, crate::core::message_index::FindMessagesByKeyResult> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::message_index::find_messages_by_key(&self.inner, request).await
        })
    }

    fn query_message_trace<'a>(
        &'a mut self,
        request: &'a crate::core::message_index::QueryMessageTraceRequest,
    ) -> AdminFuture<'a, crate::core::message_index::MessageTraceResult> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::message_index::query_message_trace(&self.inner, request).await
        })
    }
}

impl TopicSubscriberQueryAdmin for ReadAdminSession {
    fn query_topic_subscribers_pinned<'a>(
        &'a mut self,
        request: &'a QueryTopicSubscribersRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<QueryTopicSubscribersResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            pinned::subscribers(&self.inner, request, masters).await
        })
    }

    fn query_topic_subscribers<'a>(
        &'a mut self,
        request: &'a QueryTopicSubscribersRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryTopicSubscribersResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::topic_subscribers::query_topic_subscribers(&self.inner, request).await
        })
    }
}

impl BrokerLagQueryAdmin for ReadAdminSession {
    fn query_broker_lag<'a>(
        &'a mut self,
        request: &'a QueryBrokerLagRequest,
        remaining_calls: &'a mut usize,
    ) -> AdminFuture<'a, AdminQueryResult<Vec<GroupLagRow>>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_observation::broker_lag::query(&self.inner, request, remaining_calls).await
        })
    }
}

impl ConsumerObservationQueryAdmin for ReadAdminSession {
    fn query_group_enablement_pinned<'a>(
        &'a mut self,
        request: &'a QueryConsumerGroupDetailsRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<BTreeMap<String, Option<bool>>>> {
        Box::pin(async move {
            self.ensure_open()?;
            pinned::group_enablement(&self.inner, request, masters).await
        })
    }

    fn query_group_connections_pinned<'a>(
        &'a mut self,
        request: &'a QueryConsumerGroupDetailsRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<BTreeMap<String, crate::core::consumer_observation::ConsumerConnectionSummary>>>
    {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_observation::query_group_connections_pinned(&self.inner, request, masters).await
        })
    }

    fn query_consumer_group_details<'a>(
        &'a mut self,
        request: &'a QueryConsumerGroupDetailsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryConsumerGroupDetailsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_observation::query_consumer_group_details(&self.inner, request).await
        })
    }

    fn query_consumer_progress<'a>(
        &'a mut self,
        request: &'a QueryConsumerProgressRequest,
    ) -> AdminFuture<'a, AdminQueryResult<QueryConsumerProgressResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            crate::consumer_observation::query_consumer_progress(&self.inner, request).await
        })
    }

    fn query_pinned_consumer_progress<'a>(
        &'a mut self,
        request: &'a QueryConsumerProgressRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<QueryConsumerProgressResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            if self.inner.client_config().is_vip_channel_enabled() {
                return Err(AdminError::invalid_argument(
                    "vip_channel_enabled",
                    "progress requires exact Broker targets",
                ));
            }
            crate::consumer_observation::query_pinned_consumer_progress(&self.inner, request, masters).await
        })
    }
}

impl TopicQueryAdmin for ReadAdminSession {
    fn get_all_topic_config<'a>(
        &'a mut self,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<crate::core::topic::TopicConfigTables>> {
        Box::pin(async move {
            self.ensure_open()?;
            bulk::topics(&self.inner, masters).await
        })
    }

    fn list_topics<'a>(&'a mut self, request: &'a ListTopicsRequest) -> AdminFuture<'a, ListTopicsResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let topic_list = self
                .inner
                .fetch_all_topic_list()
                .await
                .map_err(|source| promote_to_admin_error("fetch_all_topic_list", source))?;
            let Some(cluster_name) = request.cluster.as_deref() else {
                return Ok(ListTopicsResult {
                    topics: topic_list
                        .topic_list
                        .into_iter()
                        .map(|topic| TopicSummary {
                            topic: topic.to_string(),
                            cluster: None,
                            consumer_group: None,
                        })
                        .collect(),
                });
            };
            let cluster_info = self
                .inner
                .examine_broker_cluster_info()
                .await
                .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
            let cluster_brokers = cluster_info
                .cluster_addr_table
                .as_ref()
                .and_then(|table| table.get(cluster_name))
                .cloned()
                .unwrap_or_default();
            let mut topics = Vec::new();
            for topic in topic_list.topic_list {
                if topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) || topic.starts_with(DLQ_GROUP_TOPIC_PREFIX) {
                    continue;
                }
                let route = self
                    .inner
                    .examine_topic_route_info(topic.clone())
                    .await
                    .map_err(|source| promote_to_admin_error("examine_topic_route_info", source))?;
                let Some(route) = route else {
                    continue;
                };
                if !route
                    .broker_datas
                    .iter()
                    .any(|broker| cluster_brokers.contains(broker.broker_name()))
                {
                    continue;
                }
                let group_list = self
                    .inner
                    .query_topic_consume_by_who(topic.clone())
                    .await
                    .map_err(|source| promote_to_admin_error("query_topic_consume_by_who", source))?;
                if group_list.get_group_list().is_empty() {
                    topics.push(TopicSummary {
                        topic: topic.to_string(),
                        cluster: Some(cluster_name.to_string()),
                        consumer_group: None,
                    });
                } else {
                    topics.extend(group_list.get_group_list().iter().map(|group| TopicSummary {
                        topic: topic.to_string(),
                        cluster: Some(cluster_name.to_string()),
                        consumer_group: Some(group.to_string()),
                    }));
                }
            }
            topics.sort_by(|left, right| {
                left.topic
                    .cmp(&right.topic)
                    .then(left.consumer_group.cmp(&right.consumer_group))
            });
            Ok(ListTopicsResult { topics })
        })
    }

    fn get_topic_route<'a>(&'a mut self, request: &'a GetTopicRouteRequest) -> AdminFuture<'a, Option<TopicRoute>> {
        Box::pin(async move {
            self.ensure_open()?;
            self.inner
                .examine_topic_route_info(CheetahString::from(request.topic.as_str()))
                .await
                .map(|route| route.map(map_topic_route))
                .map_err(|source| promote_to_admin_error("examine_topic_route_info", source))
        })
    }

    fn get_topic_catalog<'a>(
        &'a mut self,
        _request: &'a crate::core::topic::TopicCatalogRequest,
    ) -> AdminFuture<'a, crate::core::topic::TopicCatalog> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_topic_catalog",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn get_topic_current_stats(&mut self) -> AdminFuture<'_, crate::core::topic::TopicCurrentStats> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_topic_current_stats",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn get_topic_stats<'a>(&'a mut self, _topic: &'a str) -> AdminFuture<'a, crate::core::topic::TopicStats> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_topic_stats",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn get_topic_config<'a>(
        &'a mut self,
        _request: &'a crate::core::topic::GetTopicConfigRequest,
    ) -> AdminFuture<'a, crate::core::topic::TopicConfigDetail> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_topic_config",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn query_config_cas_state<'a>(
        &'a mut self,
        request: &'a QueryTopicConfigCasRequest,
    ) -> AdminFuture<'a, TopicConfigCasState> {
        Box::pin(async move {
            self.ensure_open()?;
            let state = self
                .inner
                .topic_config_with_version(
                    CheetahString::from(request.broker_addr.as_str()),
                    CheetahString::from(request.topic.as_str()),
                )
                .await
                .map_err(|source| promote_to_admin_error("query_topic_config_cas_state", source))?;
            Ok(TopicConfigCasState {
                version: state.version,
                read_queue_nums: state.config.read_queue_nums,
                write_queue_nums: state.config.write_queue_nums,
                order: state.config.order,
            })
        })
    }

    fn get_topic_consumer_groups<'a>(
        &'a mut self,
        _topic: &'a str,
    ) -> AdminFuture<'a, crate::core::topic::TopicConsumerGroups> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_topic_consumer_groups",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn get_topic_consumers<'a>(&'a mut self, _topic: &'a str) -> AdminFuture<'a, crate::core::topic::TopicConsumers> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_topic_consumers",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }
}

impl TopicInventoryAdmin for ReadAdminSession {
    fn get_topic_inventory<'a>(
        &'a mut self,
        request: &'a TopicInventoryRequest,
    ) -> AdminFuture<'a, TopicInventoryResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let topic_list = MQAdminTopicInventoryReadExt::fetch_topic_inventory(
                &self.inner,
                request.cluster.as_deref().map(CheetahString::from),
            )
            .await
            .map_err(|source| promote_to_admin_error("fetch_topic_inventory", source))?;
            Ok(normalize_topic_inventory(
                topic_list.topic_list,
                request.cluster.is_some(),
            ))
        })
    }
}

fn normalize_topic_inventory(topics: Vec<CheetahString>, cluster_scoped: bool) -> TopicInventoryResult {
    TopicInventoryResult {
        topics: topics
            .into_iter()
            .filter(|topic| {
                !cluster_scoped
                    || !(topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) || topic.starts_with(DLQ_GROUP_TOPIC_PREFIX))
            })
            .map(|topic| topic.to_string())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect(),
    }
}

impl ConsumerQueryAdmin for ReadAdminSession {
    fn query_consumer_lag_pinned<'a>(
        &'a mut self,
        request: &'a consumer::QueryConsumerLagRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, AdminQueryResult<BTreeMap<String, consumer::QueryConsumerLagResult>>> {
        Box::pin(async move {
            self.ensure_open()?;
            lag::sample(&self.inner, request, masters).await
        })
    }

    fn cluster_consumer_inventory<'a>(
        &'a mut self,
        cluster: &'a str,
    ) -> AdminFuture<'a, consumer::ClusterConsumerInventory> {
        Box::pin(async move {
            self.ensure_open()?;
            if !crate::core::consumer_observation::QueueSampleRequest::valid_identifier(cluster) {
                return Err(AdminError::operation_failed(
                    "cluster_consumer_inventory",
                    "invalid cluster",
                ));
            }
            let raw = MQAdminTopicInventoryReadExt::fetch_topic_inventory(&self.inner, Some(cluster.into()))
                .await
                .map_err(|source| promote_to_admin_error("fetch_topic_inventory", source))?;
            let mut inventory = consumer::ClusterConsumerInventory::default();
            for topic in raw.topic_list {
                if topic.starts_with(RETRY_GROUP_TOPIC_PREFIX) {
                    inventory.groups.insert(KeyBuilder::parse_group(topic.as_str()));
                }
                inventory.topics.insert(topic.to_string());
            }
            Ok(inventory)
        })
    }

    fn query_config_cas_state<'a>(
        &'a mut self,
        request: &'a consumer::QuerySubscriptionGroupConfigCasRequest,
    ) -> AdminFuture<'a, consumer::SubscriptionGroupConfigCasState> {
        Box::pin(async move {
            self.ensure_open()?;
            let snapshot = self
                .inner
                .subscription_group_config_with_version(
                    CheetahString::from(request.broker_addr.as_str()),
                    CheetahString::from(request.group.as_str()),
                )
                .await
                .map_err(|source| promote_to_admin_error("query_subscription_group_config_cas_state", source))?;
            let config = snapshot.config;
            Ok(consumer::SubscriptionGroupConfigCasState {
                version: snapshot.version,
                retry_max_times: bounded_subscription_group_value("retryMaxTimes", config.retry_max_times(), 16)?,
                retry_queue_nums: bounded_subscription_group_value("retryQueueNums", config.retry_queue_nums(), 8)?,
                consume_timeout_minutes: bounded_subscription_group_value(
                    "consumeTimeoutMinutes",
                    config.consume_timeout_minute(),
                    1_440,
                )?,
                consume_enable: config.consume_enable(),
                consume_from_min_enable: config.consume_from_min_enable(),
                consume_broadcast_enable: config.consume_broadcast_enable(),
                consume_message_orderly: config.consume_message_orderly(),
                broker_id: config.broker_id(),
                which_broker_when_consume_slowly: config.which_broker_when_consume_slowly(),
                notify_consumer_ids_changed_enable: config.notify_consumer_ids_changed_enable(),
                group_sys_flag: config.group_sys_flag(),
            })
        })
    }

    fn list_consumer_groups<'a>(
        &'a mut self,
        _request: &'a consumer::ListConsumerGroupsRequest,
    ) -> AdminFuture<'a, consumer::ListConsumerGroupsResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let topic_list = self
                .inner
                .fetch_all_topic_list()
                .await
                .map_err(|source| promote_to_admin_error("fetch_all_topic_list", source))?;
            let mut groups = Vec::new();
            for retry_topic in topic_list
                .topic_list
                .into_iter()
                .filter(|topic| topic.starts_with(RETRY_GROUP_TOPIC_PREFIX))
            {
                let group = KeyBuilder::parse_group(retry_topic.as_str());
                let mut summary = consumer::ConsumerGroupSummary {
                    group: group.clone(),
                    version: 0,
                    client_count: 0,
                    consume_type: format!("{:?}", ConsumeType::ConsumePassively),
                    message_model: format!("{:?}", MessageModel::Clustering),
                    consume_tps: 0.0,
                    diff_total: 0,
                };
                if let Ok(stats) = self
                    .inner
                    .examine_consume_stats(CheetahString::from(group.as_str()), None, None, None, None)
                    .await
                {
                    summary.consume_tps = stats.get_consume_tps();
                    summary.diff_total = stats.compute_total_diff();
                }
                if let Ok(connection) = self
                    .inner
                    .examine_consumer_connection_info(CheetahString::from(group.as_str()), None)
                    .await
                {
                    summary.client_count = connection.get_connection_set().len() as i32;
                    summary.consume_type = format!(
                        "{:?}",
                        connection.get_consume_type().unwrap_or(ConsumeType::ConsumePassively)
                    );
                    summary.message_model = format!(
                        "{:?}",
                        connection.get_message_model().unwrap_or(MessageModel::Clustering)
                    );
                    summary.version = connection.compute_min_version();
                }
                groups.push(summary);
            }
            groups.sort_by(|left, right| left.group.cmp(&right.group));
            Ok(consumer::ListConsumerGroupsResult { groups })
        })
    }

    fn list_consumer_groups_with_evidence<'a>(
        &'a mut self,
        _request: &'a consumer::ListConsumerGroupsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<consumer::ListConsumerGroupsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let topic_list = self
                .inner
                .fetch_all_topic_list()
                .await
                .map_err(|source| promote_to_admin_error("fetch_all_topic_list", source))?;
            let mut groups = Vec::new();
            let mut failures = Vec::new();
            // The inventory is itself a successful required source. It makes
            // an empty inventory authoritative and keeps enrichment failures
            // partial rather than converting known group rows into a total error.
            let mut successful_sources = 1usize;
            for retry_topic in topic_list
                .topic_list
                .into_iter()
                .filter(|topic| topic.starts_with(RETRY_GROUP_TOPIC_PREFIX))
            {
                let group = KeyBuilder::parse_group(retry_topic.as_str());
                let mut summary = default_consumer_group_summary(&group);
                let stats = self
                    .inner
                    .examine_consume_stats_with_evidence(CheetahString::from(group.as_str()), None, None, None)
                    .await;
                match stats {
                    Ok(stats) => {
                        successful_sources += stats.successful_brokers;
                        summary.consume_tps = stats.stats.get_consume_tps();
                        summary.diff_total = stats.stats.compute_total_diff();
                        failures.extend(stats.failures.into_iter().map(|failure| {
                            source_failure_from_client(
                                AdminQuerySource::ConsumerStatistics,
                                failure.broker_name(),
                                failure.code(),
                                failure.retryable(),
                            )
                        }));
                    }
                    Err(error) => failures.push(source_failure_from_error(
                        AdminQuerySource::ConsumerStatistics,
                        &group,
                        &error,
                    )),
                }

                let connection_evidence = collect_group_connection_summary(&self.inner, &group).await?;
                successful_sources += connection_evidence.successful_sources;
                failures.extend(connection_evidence.failures);
                if let Some(connection) = connection_evidence.summary {
                    summary.client_count = connection.client_count;
                    summary.consume_type = connection.consume_type;
                    summary.message_model = connection.message_model;
                    summary.version = connection.version;
                }
                groups.push(summary);
            }
            groups.sort_by(|left, right| left.group.cmp(&right.group));
            AdminQueryResult::from_sources(
                consumer::ListConsumerGroupsResult { groups },
                successful_sources,
                failures,
            )
        })
    }

    fn list_consumer_group_inventory_with_evidence<'a>(
        &'a mut self,
        _request: &'a consumer::ListConsumerGroupsRequest,
    ) -> AdminFuture<'a, AdminQueryResult<consumer::ConsumerGroupInventoryResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            consumer_group_inventory(&mut self.inner).await
        })
    }

    fn enrich_consumer_groups_exact_with_evidence<'a>(
        &'a mut self,
        request: &'a consumer::ExactConsumerGroupEnrichmentRequest,
    ) -> AdminFuture<'a, AdminQueryResult<consumer::ListConsumerGroupsResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            enrich_consumer_groups_exact(&mut self.inner, request).await
        })
    }

    fn query_consumer_lag<'a>(
        &'a mut self,
        request: &'a consumer::QueryConsumerLagRequest,
    ) -> AdminFuture<'a, consumer::QueryConsumerLagResult> {
        Box::pin(async move {
            self.ensure_open()?;
            let stats = self
                .inner
                .examine_consume_stats(
                    CheetahString::from(request.consumer_group.as_str()),
                    Some(CheetahString::from(request.topic.as_str())),
                    None,
                    None,
                    None,
                )
                .await
                .map_err(|source| promote_to_admin_error("examine_consume_stats", source))?;
            let mut queues = stats.get_offset_table().keys().cloned().collect::<Vec<_>>();
            queues.sort();
            let mut result = consumer::QueryConsumerLagResult {
                consume_tps: stats.get_consume_tps(),
                ..consumer::QueryConsumerLagResult::default()
            };
            for queue in queues {
                let Some(offset) = stats.get_offset_table().get(&queue) else {
                    continue;
                };
                let lag = offset.get_broker_offset() - offset.get_consumer_offset();
                let inflight = offset.get_pull_offset() - offset.get_consumer_offset();
                result.total_lag += lag;
                result.inflight_total += inflight;
                result.rows.push(consumer::ConsumerLagRow {
                    topic: queue.topic().to_string(),
                    broker_name: queue.broker_name().to_string(),
                    queue_id: queue.queue_id(),
                    broker_offset: offset.get_broker_offset(),
                    consumer_offset: offset.get_consumer_offset(),
                    lag,
                    inflight,
                    last_timestamp: offset.get_last_timestamp(),
                    client_ip: None,
                });
            }
            Ok(result)
        })
    }

    fn query_consumer_lag_with_evidence<'a>(
        &'a mut self,
        request: &'a consumer::QueryConsumerLagRequest,
    ) -> AdminFuture<'a, AdminQueryResult<consumer::QueryConsumerLagResult>> {
        Box::pin(async move {
            self.ensure_open()?;
            let stats = self
                .inner
                .examine_consume_stats_with_evidence(
                    CheetahString::from(request.consumer_group.as_str()),
                    Some(CheetahString::from(request.topic.as_str())),
                    None,
                    None,
                )
                .await;
            let stats = match stats {
                Ok(stats) => stats,
                Err(error) => {
                    return AdminQueryResult::from_sources(
                        consumer::QueryConsumerLagResult::default(),
                        0,
                        vec![source_failure_from_error(
                            AdminQuerySource::ConsumerStatistics,
                            &request.consumer_group,
                            &error,
                        )],
                    );
                }
            };
            let failures = stats
                .failures
                .into_iter()
                .map(|failure| {
                    source_failure_from_client(
                        AdminQuerySource::ConsumerStatistics,
                        failure.broker_name(),
                        failure.code(),
                        failure.retryable(),
                    )
                })
                .collect();
            let result = map_consumer_lag_result(stats.stats);
            AdminQueryResult::from_sources(result, stats.successful_brokers, failures)
        })
    }

    fn query_dashboard_consumer_groups<'a>(
        &'a mut self,
        _request: &'a consumer::DashboardConsumerGroupListRequest,
    ) -> AdminFuture<'a, consumer::DashboardConsumerGroupListResult> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_dashboard_consumer_groups",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn query_dashboard_consumer_connection<'a>(
        &'a mut self,
        _request: &'a consumer::DashboardConsumerConnectionRequest,
    ) -> AdminFuture<'a, consumer::DashboardConsumerConnection> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_dashboard_consumer_connection",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn query_dashboard_consumer_progress<'a>(
        &'a mut self,
        _request: &'a consumer::DashboardConsumerProgressRequest,
    ) -> AdminFuture<'a, consumer::DashboardConsumerProgress> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_dashboard_consumer_progress",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }

    fn query_dashboard_consumer_config<'a>(
        &'a mut self,
        _request: &'a consumer::DashboardConsumerConfigRequest,
    ) -> AdminFuture<'a, consumer::DashboardConsumerConfig> {
        Box::pin(async {
            Err(AdminError::operation_failed(
                "read_dashboard_consumer_config",
                "query is not enabled by the Phase 00 read adapter",
            ))
        })
    }
}

fn map_topic_route(route: TopicRouteData) -> TopicRoute {
    let mut brokers = route
        .broker_datas
        .iter()
        .map(|broker| TopicBroker {
            cluster: broker.cluster().to_string(),
            broker_name: broker.broker_name().to_string(),
            broker_addrs: broker
                .broker_addrs()
                .iter()
                .map(|(broker_id, address)| (*broker_id, address.to_string()))
                .collect::<BTreeMap<_, _>>(),
            zone_name: broker.zone_name().map(ToString::to_string),
            enable_acting_master: broker.enable_acting_master(),
        })
        .collect::<Vec<_>>();
    brokers.sort_by(|left, right| left.broker_name.cmp(&right.broker_name));
    let mut queues = route
        .queue_datas
        .iter()
        .map(|queue| TopicQueue {
            broker_name: queue.broker_name().to_string(),
            read_queue_nums: queue.read_queue_nums(),
            write_queue_nums: queue.write_queue_nums(),
            perm: queue.perm(),
            topic_sys_flag: queue.topic_sys_flag(),
        })
        .collect::<Vec<_>>();
    queues.sort_by(|left, right| left.broker_name.cmp(&right.broker_name));
    TopicRoute { brokers, queues }
}

async fn cluster_broker_targets(admin: &DefaultMQAdminExt, cluster: &str) -> AdminResult<Vec<(String, CheetahString)>> {
    let cluster_info = admin
        .examine_broker_cluster_info()
        .await
        .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
    let broker_names = cluster_info
        .cluster_addr_table
        .as_ref()
        .and_then(|table| table.get(cluster))
        .cloned()
        .unwrap_or_default();
    let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
    let mut targets = Vec::new();
    for broker_name in broker_names {
        let Some(broker) = broker_table.get(&broker_name) else {
            continue;
        };
        targets.extend(
            broker
                .broker_addrs()
                .iter()
                .map(|(broker_id, address)| (broker_name.to_string(), *broker_id, address.clone())),
        );
    }
    targets.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then(left.1.cmp(&right.1))
            .then(left.2.cmp(&right.2))
    });
    Ok(targets
        .into_iter()
        .map(|(broker_name, _, address)| (broker_name, address))
        .collect())
}

async fn exact_broker_targets(
    admin: &DefaultMQAdminExt,
    cluster: &str,
    broker_name: &str,
    source: AdminQuerySource,
) -> AdminResult<(Vec<(u64, CheetahString)>, Vec<AdminSourceFailure>)> {
    let cluster_info = admin
        .examine_broker_cluster_info()
        .await
        .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
    crate::exact_broker::resolve_exact_broker_targets(cluster_info, cluster, broker_name, source)
}

fn broker_instance_target(broker_name: &str, broker_id: u64) -> String {
    format!("{broker_name}.{broker_id}")
}

async fn cluster_broker_targets_with_evidence(
    admin: &DefaultMQAdminExt,
    cluster: &str,
    source: AdminQuerySource,
) -> AdminResult<(Vec<(String, CheetahString)>, Vec<AdminSourceFailure>)> {
    let cluster_info = admin
        .examine_broker_cluster_info()
        .await
        .map_err(|source| promote_to_admin_error("examine_broker_cluster_info", source))?;
    let broker_names = cluster_info
        .cluster_addr_table
        .as_ref()
        .and_then(|table| table.get(cluster))
        .cloned()
        .unwrap_or_default();
    let broker_table = cluster_info.broker_addr_table.unwrap_or_default();
    let mut targets = Vec::new();
    let mut failures = Vec::new();
    for broker_name in broker_names {
        let Some(broker) = broker_table.get(&broker_name) else {
            failures.push(AdminSourceFailure::new(
                source,
                AdminQueryFailureCode::InvalidResponse,
                false,
                broker_name.as_str(),
            ));
            continue;
        };
        if broker.broker_addrs().is_empty() {
            failures.push(AdminSourceFailure::new(
                source,
                AdminQueryFailureCode::InvalidResponse,
                false,
                broker_name.as_str(),
            ));
            continue;
        }
        targets.extend(
            broker
                .broker_addrs()
                .iter()
                .map(|(broker_id, address)| (broker_name.to_string(), *broker_id, address.clone())),
        );
    }
    targets.sort_by(|left, right| {
        left.0
            .cmp(&right.0)
            .then(left.1.cmp(&right.1))
            .then(left.2.cmp(&right.2))
    });
    Ok((
        targets
            .into_iter()
            .map(|(broker_name, _, address)| (broker_name, address))
            .collect(),
        failures,
    ))
}

fn producer_connection_rows(
    broker_name: &str,
    table: ProducerTableInfo,
    producer_group: Option<&str>,
) -> Vec<ProducerConnectionObservation> {
    let mut groups = table.data().iter().collect::<Vec<_>>();
    groups.sort_by(|left, right| left.0.cmp(right.0));
    let mut rows = Vec::new();
    for (group, producers) in groups {
        if producer_group.is_some_and(|expected| expected != group.as_str()) {
            continue;
        }
        let mut producers = producers.iter().collect::<Vec<_>>();
        producers.sort_by(|left, right| {
            left.client_id()
                .cmp(right.client_id())
                .then(left.remote_ip().cmp(right.remote_ip()))
                .then(left.version().cmp(&right.version()))
                .then(left.last_update_timestamp().cmp(&right.last_update_timestamp()))
        });
        rows.extend(producers.into_iter().map(|producer| ProducerConnectionObservation {
            producer_group: group.clone(),
            connection: ClientConnectionObservation {
                broker_name: broker_name.to_owned(),
                client_id: producer.client_id().to_owned(),
                client_addr: producer.remote_ip().to_owned(),
                language: producer.language().to_string(),
                version: producer.version(),
                last_update_timestamp: Some(producer.last_update_timestamp()),
            },
        }));
    }
    rows
}

fn consumer_connection_rows(broker_name: &str, connection: ConsumerConnection) -> Vec<ClientConnectionObservation> {
    let mut rows = connection
        .get_connection_set()
        .iter()
        .map(|item| ClientConnectionObservation {
            broker_name: broker_name.to_owned(),
            client_id: item.get_client_id().to_string(),
            client_addr: item.get_client_addr().to_string(),
            language: item.get_language().to_string(),
            version: item.get_version(),
            last_update_timestamp: None,
        })
        .collect::<Vec<_>>();
    sort_client_connections(&mut rows);
    rows
}

fn sort_client_connections(rows: &mut [ClientConnectionObservation]) {
    rows.sort_by_key(client_connection_identity);
}

fn client_connection_identity(connection: &ClientConnectionObservation) -> (String, String, String, String, i32) {
    (
        connection.broker_name.clone(),
        connection.client_id.clone(),
        connection.client_addr.clone(),
        connection.language.clone(),
        connection.version,
    )
}

fn build_broker_summary(
    cluster: String,
    broker_name: String,
    broker_id: u64,
    broker_addr: String,
    runtime: Option<&KVTable>,
    now_millis: u64,
) -> BrokerSummary {
    let in_tps = runtime_f64(runtime, "putTps");
    let out_tps = runtime_f64(runtime, "getTransferredTps");
    let hour = runtime_value(runtime, "earliestMessageTimeStamp")
        .and_then(|value| value.parse::<u64>().ok())
        .map(|timestamp| now_millis.saturating_sub(timestamp) as f64 / 3_600_000.0)
        .unwrap_or(0.0);
    BrokerSummary {
        cluster,
        broker_name,
        broker_id,
        broker_addr,
        version: runtime_value(runtime, "brokerVersionDesc")
            .unwrap_or_default()
            .to_string(),
        in_tps: format!("{in_tps:.2}"),
        out_tps: format!("{out_tps:.2}"),
        timer_progress: format!(
            "{}-{}",
            runtime_i64(runtime, "timerReadBehind"),
            runtime_i64(runtime, "timerOffsetBehind")
        ),
        page_cache_lock_time_millis: runtime_value(runtime, "pageCacheLockTimeMills")
            .unwrap_or_default()
            .to_string(),
        hour: format!("{hour:.2}"),
        space: format!("{:.4}", runtime_f64(runtime, "commitLogDiskRatio")),
        broker_active: runtime_value(runtime, "brokerActive").is_some_and(|value| value == "true"),
    }
}

fn default_consumer_group_summary(group: &str) -> consumer::ConsumerGroupSummary {
    consumer::ConsumerGroupSummary {
        group: group.to_string(),
        version: 0,
        client_count: 0,
        consume_type: format!("{:?}", ConsumeType::ConsumePassively),
        message_model: format!("{:?}", MessageModel::Clustering),
        consume_tps: 0.0,
        diff_total: 0,
    }
}

#[derive(Clone)]
struct ExactGroupObservation {
    summary: consumer::ConsumerGroupSummary,
    successful_sources: usize,
    failures: Vec<AdminSourceFailure>,
}

trait ConsumerGroupSnapshotSource {
    fn fetch_retry_topics(&mut self) -> AdminFuture<'_, Vec<CheetahString>>;

    fn observe_exact_group<'a>(&'a mut self, group: &'a str) -> AdminFuture<'a, ExactGroupObservation>;
}

impl ConsumerGroupSnapshotSource for DefaultMQAdminExt {
    fn fetch_retry_topics(&mut self) -> AdminFuture<'_, Vec<CheetahString>> {
        Box::pin(async move {
            self.fetch_all_topic_list()
                .await
                .map(|topics| topics.topic_list)
                .map_err(|source| promote_to_admin_error("fetch_all_topic_list", source))
        })
    }

    fn observe_exact_group<'a>(&'a mut self, group: &'a str) -> AdminFuture<'a, ExactGroupObservation> {
        Box::pin(async move {
            let mut summary = default_consumer_group_summary(group);
            let mut successful_sources = 0usize;
            let mut failures = Vec::new();
            match self
                .examine_consume_stats_with_evidence(CheetahString::from(group), None, None, None)
                .await
            {
                Ok(stats) => {
                    successful_sources += stats.successful_brokers;
                    summary.consume_tps = stats.stats.get_consume_tps();
                    summary.diff_total = stats.stats.compute_total_diff();
                    failures.extend(stats.failures.into_iter().map(|failure| {
                        source_failure_from_client(
                            AdminQuerySource::ConsumerStatistics,
                            failure.broker_name(),
                            failure.code(),
                            failure.retryable(),
                        )
                    }));
                }
                Err(error) => failures.push(source_failure_from_error(
                    AdminQuerySource::ConsumerStatistics,
                    group,
                    &error,
                )),
            }
            let connection_evidence = collect_group_connection_summary(self, group).await?;
            successful_sources += connection_evidence.successful_sources;
            if connection_evidence.successful_sources == 0
                && connection_evidence.failures.is_empty()
                && connection_evidence.summary.is_some()
            {
                successful_sources += 1;
            }
            failures.extend(connection_evidence.failures);
            if let Some(connection) = connection_evidence.summary {
                summary.client_count = connection.client_count;
                summary.consume_type = connection.consume_type;
                summary.message_model = connection.message_model;
                summary.version = connection.version;
            }
            Ok(ExactGroupObservation {
                summary,
                successful_sources,
                failures,
            })
        })
    }
}

async fn consumer_group_inventory(
    source: &mut impl ConsumerGroupSnapshotSource,
) -> AdminResult<AdminQueryResult<consumer::ConsumerGroupInventoryResult>> {
    let topics = source.fetch_retry_topics().await?;
    Ok(AdminQueryResult::complete(consumer::ConsumerGroupInventoryResult {
        groups: retry_consumer_groups(topics),
    }))
}

async fn enrich_consumer_groups_exact(
    source: &mut impl ConsumerGroupSnapshotSource,
    request: &consumer::ExactConsumerGroupEnrichmentRequest,
) -> AdminResult<AdminQueryResult<consumer::ListConsumerGroupsResult>> {
    if request.groups().is_empty() {
        return Ok(AdminQueryResult::complete(consumer::ListConsumerGroupsResult::default()));
    }
    let mut groups = Vec::with_capacity(request.groups().len());
    let mut failures = Vec::new();
    let mut successful_sources = 0usize;
    for group in request.groups() {
        let observation = source.observe_exact_group(group).await?;
        successful_sources += observation.successful_sources;
        failures.extend(observation.failures);
        groups.push(observation.summary);
    }
    AdminQueryResult::from_sources(
        consumer::ListConsumerGroupsResult { groups },
        successful_sources,
        failures,
    )
}

fn retry_consumer_groups(topics: impl IntoIterator<Item = CheetahString>) -> Vec<String> {
    let mut groups = topics
        .into_iter()
        .filter(|topic| topic.starts_with(RETRY_GROUP_TOPIC_PREFIX))
        .map(|topic| KeyBuilder::parse_group(topic.as_str()))
        .collect::<Vec<_>>();
    groups.sort();
    groups.dedup();
    groups
}

struct ConsumerConnectionSummary {
    client_count: i32,
    consume_type: String,
    message_model: String,
    version: i32,
}

struct ConsumerConnectionEvidence {
    successful_sources: usize,
    failures: Vec<AdminSourceFailure>,
    summary: Option<ConsumerConnectionSummary>,
}

async fn collect_group_connection_summary(
    admin: &DefaultMQAdminExt,
    group: &str,
) -> AdminResult<ConsumerConnectionEvidence> {
    let retry_topic = CheetahString::from_string(mix_all::get_retry_topic(group));
    let route = match admin.examine_topic_route_info(retry_topic).await {
        Ok(route) => route,
        Err(error) => {
            return Ok(ConsumerConnectionEvidence {
                successful_sources: 0,
                failures: vec![source_failure_from_error(
                    AdminQuerySource::ConsumerConnection,
                    group,
                    &error,
                )],
                summary: None,
            });
        }
    };
    let Some(route) = route else {
        return Ok(ConsumerConnectionEvidence {
            successful_sources: 0,
            failures: Vec::new(),
            summary: Some(ConsumerConnectionSummary {
                client_count: 0,
                consume_type: format!("{:?}", ConsumeType::ConsumePassively),
                message_model: format!("{:?}", MessageModel::Clustering),
                version: 0,
            }),
        });
    };

    let mut successful_sources = 0usize;
    let mut failures = Vec::new();
    let mut clients = BTreeSet::new();
    let mut consume_type = None;
    let mut message_model = None;
    let mut version = None;
    for broker in route.broker_datas {
        let Some(address) = broker.broker_addrs().get(&mix_all::MASTER_ID).cloned() else {
            continue;
        };
        let broker_name = broker.broker_name().to_string();
        match admin
            .observe_consumer_connection_at(CheetahString::from(group), address)
            .await
        {
            Ok(connection) => {
                successful_sources += 1;
                clients.extend(connection.get_connection_set().iter().map(|connection| {
                    (
                        connection.get_client_id().to_string(),
                        connection.get_language().to_string(),
                        connection.get_version(),
                    )
                }));
                consume_type = consume_type.or_else(|| connection.get_consume_type());
                message_model = message_model.or_else(|| connection.get_message_model());
                let candidate = connection.compute_min_version();
                if candidate != i32::MAX {
                    version = Some(version.map_or(candidate, |current: i32| current.min(candidate)));
                }
            }
            Err(error) => failures.push(source_failure_from_error(
                AdminQuerySource::ConsumerConnection,
                &broker_name,
                &error,
            )),
        }
    }
    let client_count = i32::try_from(clients.len()).unwrap_or(i32::MAX);
    Ok(ConsumerConnectionEvidence {
        successful_sources,
        failures,
        summary: Some(ConsumerConnectionSummary {
            client_count,
            consume_type: format!("{:?}", consume_type.unwrap_or(ConsumeType::ConsumePassively)),
            message_model: format!("{:?}", message_model.unwrap_or(MessageModel::Clustering)),
            version: version.unwrap_or_default(),
        }),
    })
}

fn map_consumer_lag_result(stats: ConsumeStats) -> consumer::QueryConsumerLagResult {
    let mut queues = stats.get_offset_table().keys().cloned().collect::<Vec<_>>();
    queues.sort();
    let mut result = consumer::QueryConsumerLagResult {
        consume_tps: stats.get_consume_tps(),
        ..consumer::QueryConsumerLagResult::default()
    };
    for queue in queues {
        let Some(offset) = stats.get_offset_table().get(&queue) else {
            continue;
        };
        let lag = offset.get_broker_offset() - offset.get_consumer_offset();
        let inflight = offset.get_pull_offset() - offset.get_consumer_offset();
        result.total_lag += lag;
        result.inflight_total += inflight;
        result.rows.push(consumer::ConsumerLagRow {
            topic: queue.topic().to_string(),
            broker_name: queue.broker_name().to_string(),
            queue_id: queue.queue_id(),
            broker_offset: offset.get_broker_offset(),
            consumer_offset: offset.get_consumer_offset(),
            lag,
            inflight,
            last_timestamp: offset.get_last_timestamp(),
            client_ip: None,
        });
    }
    result
}

fn runtime_value<'a>(runtime: Option<&'a KVTable>, key: &str) -> Option<&'a str> {
    runtime
        .and_then(|runtime| runtime.table.get(&CheetahString::from(key)))
        .map(CheetahString::as_str)
}

fn runtime_i64(runtime: Option<&KVTable>, key: &str) -> i64 {
    runtime_value(runtime, key)
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
}

fn runtime_f64(runtime: Option<&KVTable>, key: &str) -> f64 {
    runtime_value(runtime, key)
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or(0.0)
}

/// Promotes a failure while preserving canonical metadata and typed sources.
///
/// The operation name labels the Admin error without replacing canonical context.
fn promote_to_admin_error(operation_name: &'static str, source: impl crate::IntoCanonicalError) -> AdminError {
    AdminError::from_error(operation_name, source.into_canonical_error())
}

fn source_failure_from_error(
    source: AdminQuerySource,
    logical_target: &str,
    error: &CanonicalError,
) -> AdminSourceFailure {
    AdminSourceFailure::new(
        source,
        query_failure_code(crate::canonical_http_status(error)),
        crate::canonical_is_retryable(error),
        logical_target,
    )
}

fn source_failure_from_client(
    source: AdminQuerySource,
    logical_target: &str,
    code: ReadFailureCode,
    retryable: bool,
) -> AdminSourceFailure {
    let code = match code {
        ReadFailureCode::SourceUnavailable => AdminQueryFailureCode::SourceUnavailable,
        ReadFailureCode::Timeout => AdminQueryFailureCode::Timeout,
        ReadFailureCode::PermissionDenied => AdminQueryFailureCode::PermissionDenied,
        ReadFailureCode::NotFound => AdminQueryFailureCode::NotFound,
        ReadFailureCode::RateLimited => AdminQueryFailureCode::RateLimited,
        ReadFailureCode::InvalidResponse => AdminQueryFailureCode::InvalidResponse,
    };
    AdminSourceFailure::new(source, code, retryable, logical_target)
}

fn query_failure_code(http_status: u16) -> AdminQueryFailureCode {
    match http_status {
        401 | 403 => AdminQueryFailureCode::PermissionDenied,
        404 => AdminQueryFailureCode::NotFound,
        408 | 504 => AdminQueryFailureCode::Timeout,
        429 => AdminQueryFailureCode::RateLimited,
        400 | 413 | 422 => AdminQueryFailureCode::InvalidResponse,
        _ => AdminQueryFailureCode::SourceUnavailable,
    }
}

fn bounded_subscription_group_value(field: &'static str, value: i32, maximum: u32) -> AdminResult<u32> {
    let value = u32::try_from(value).map_err(|_| {
        AdminError::operation_failed(
            "query_subscription_group_config_cas_state",
            format!("{field} is negative"),
        )
    })?;
    if !(1..=maximum).contains(&value) {
        return Err(AdminError::operation_failed(
            "query_subscription_group_config_cas_state",
            format!("{field} is outside the supervised range 1..={maximum}"),
        ));
    }
    Ok(value)
}

/// The masters of one cluster, and its Brokers that have none registered.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MasterInventory {
    pub masters: BTreeMap<String, String>,
    pub without_master: BTreeSet<String>,
}

fn project_masters(info: ClusterInfo) -> AdminResult<BTreeMap<String, MasterInventory>> {
    let invalid = || AdminError::operation_failed("examine_broker_cluster_info", "invalid master inventory");
    let brokers = info.broker_addr_table.ok_or_else(invalid)?;
    let mut result = BTreeMap::new();
    for (cluster, names) in info.cluster_addr_table.ok_or_else(invalid)? {
        if !crate::core::consumer_observation::QueueSampleRequest::valid_identifier(&cluster) {
            return Err(invalid());
        }
        let mut found = MasterInventory::default();
        for name in names {
            let data = brokers.get(&name).ok_or_else(invalid)?;
            if data.cluster() != cluster || data.broker_name() != &name {
                return Err(invalid());
            }
            let Some(master) = data.broker_addrs().get(&0) else {
                if !crate::core::broker::is_logical_broker_name(&name) {
                    return Err(invalid());
                }
                found.without_master.insert(name.to_string());
                continue;
            };
            let endpoint = crate::core::broker::canonical_remoting_endpoint(master).ok_or_else(invalid)?;
            found.masters.insert(name.to_string(), endpoint);
        }
        if !found.masters.is_empty() {
            crate::core::broker::validate_pinned_masters(&found.masters)?;
        }
        result.insert(cluster.to_string(), found);
    }
    Ok(result)
}

fn project_allowlisted_config(config: rocketmq_client_rust::BrokerConfigAllowlisted) -> BrokerAllowlistedConfig {
    BrokerAllowlistedConfig {
        generation: config.generation,
        send_message_thread_pool_nums: config.send_message_thread_pool_nums,
        pull_message_thread_pool_nums: config.pull_message_thread_pool_nums,
        flush_delay_offset_interval_ms: config.flush_delay_offset_interval_ms,
        max_client_event_count: config.max_client_event_count,
        max_client_event_count_runtime_version: config.max_client_event_count_runtime_version,
    }
}

fn map_proxy_drain_state(
    state: rocketmq_protocol::protocol::body::proxy_drain::ProxyDrainStateResponseBody,
) -> AdminResult<ProxyDrainState> {
    ProxyDrainState::try_from_wire_parts(
        state.schema_version,
        state.phase.as_str(),
        state.operation_id,
        state.admission_open,
        state.routing_open,
        state.readiness_published,
        state.zero_pending,
        ProxyDrainPending {
            active_connections: state.pending.active_connections,
            sessions: state.pending.sessions,
            receipt_handles: state.pending.receipt_handles,
            prepared_transactions: state.pending.prepared_transactions,
            telemetry_links: state.pending.telemetry_links,
            remoting_channels: state.pending.remoting_channels,
            telemetry_commands: state.pending.telemetry_commands,
            rpc_in_flight: state.pending.rpc_in_flight,
        },
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn nameserver_route_target_accepts_equivalent_configured_spelling_only() {
        let endpoints = vec![
            cheetah_string::CheetahString::from("HOST-A:09876"),
            cheetah_string::CheetahString::from("[0:0:0:0:0:0:0:1]:9886"),
        ];
        assert!(super::nameserver_observation_target_configured(
            &endpoints,
            "host-a:9876"
        ));
        assert!(super::nameserver_observation_target_configured(
            &endpoints,
            "[::1]:9886"
        ));
        assert!(!super::nameserver_observation_target_configured(
            &endpoints,
            "host-b:9876"
        ));
        assert!(!super::nameserver_observation_target_configured(
            &endpoints,
            "[::1]:9876"
        ));
    }

    use std::collections::{HashMap, HashSet};

    use rocketmq_protocol::protocol::body::connection::Connection;
    use rocketmq_protocol::protocol::body::producer_info::ProducerInfo;
    use rocketmq_protocol::protocol::route::route_data_view::BrokerData;
    use rocketmq_protocol::protocol::LanguageCode;

    use super::*;

    #[test]
    fn a_broker_without_a_master_is_named_and_never_replaced_by_its_replica() {
        let broker = |cluster: &str, name: &str, id, address: &str| {
            let data = BrokerData::new(cluster.into(), name.into(), HashMap::from([(id, address.into())]), None);
            (CheetahString::from(name), data)
        };
        let info = || {
            ClusterInfo::new(
                Some(HashMap::from([
                    broker("east", "a", 0, "A:10911"),
                    broker("east", "b", 1, "b:10921"),
                    broker("west", "c", 0, "c:10911"),
                ])),
                Some(HashMap::from([
                    ("east".into(), HashSet::from(["a".into(), "b".into()])),
                    ("west".into(), HashSet::from(["c".into()])),
                ])),
            )
        };
        let found = project_masters(info()).unwrap();
        assert_eq!(found["east"].masters, BTreeMap::from([("a".into(), "a:10911".into())]));
        assert_eq!(found["east"].without_master, BTreeSet::from(["b".into()]));
        assert!(found["west"].without_master.is_empty());

        let mut conflicting = info();
        conflicting.broker_addr_table.as_mut().unwrap().remove("b");
        assert!(project_masters(conflicting).is_err());
    }

    mod consumer_snapshot_tests {
        use std::collections::HashSet;

        use super::*;

        #[derive(Default)]
        struct FakeSource {
            inventory_calls: usize,
            observed_groups: Vec<String>,
            topics: Vec<CheetahString>,
            partial_groups: HashSet<String>,
            failed_groups: HashSet<String>,
        }

        impl ConsumerGroupSnapshotSource for FakeSource {
            fn fetch_retry_topics(&mut self) -> AdminFuture<'_, Vec<CheetahString>> {
                Box::pin(async move {
                    self.inventory_calls += 1;
                    Ok(self.topics.clone())
                })
            }

            fn observe_exact_group<'a>(&'a mut self, group: &'a str) -> AdminFuture<'a, ExactGroupObservation> {
                Box::pin(async move {
                    self.observed_groups.push(group.to_string());
                    let failed = self.failed_groups.contains(group);
                    let partial = self.partial_groups.contains(group);
                    let failures = (failed || partial)
                        .then(|| {
                            AdminSourceFailure::new(
                                AdminQuerySource::ConsumerStatistics,
                                AdminQueryFailureCode::SourceUnavailable,
                                true,
                                "10.0.0.1:10911",
                            )
                        })
                        .into_iter()
                        .collect();
                    Ok(ExactGroupObservation {
                        summary: default_consumer_group_summary(group),
                        successful_sources: usize::from(!failed),
                        failures,
                    })
                })
            }
        }

        #[tokio::test]
        async fn inventory_is_one_rpc_and_never_enriches() {
            let mut source = FakeSource {
                topics: vec![
                    "%RETRY%group-b".into(),
                    "orders".into(),
                    "%RETRY%group-a".into(),
                    "%RETRY%group-b".into(),
                ],
                ..Default::default()
            };
            let result = consumer_group_inventory(&mut source).await.unwrap();
            assert_eq!(result.data.groups, ["group-a", "group-b"]);
            assert_eq!(source.inventory_calls, 1);
            assert!(source.observed_groups.is_empty());
        }

        #[tokio::test]
        async fn exact_enrichment_is_bounded_sorted_and_skips_inventory() {
            let request =
                consumer::ExactConsumerGroupEnrichmentRequest::try_new(["group-b", "group-a", "group-b"]).unwrap();
            let mut source = FakeSource::default();
            let result = enrich_consumer_groups_exact(&mut source, &request).await.unwrap();
            assert_eq!(source.inventory_calls, 0);
            assert_eq!(source.observed_groups, ["group-a", "group-b"]);
            assert_eq!(
                result
                    .data
                    .groups
                    .iter()
                    .map(|group| group.group.as_str())
                    .collect::<Vec<_>>(),
                ["group-a", "group-b"]
            );

            let empty = consumer::ExactConsumerGroupEnrichmentRequest::try_new(Vec::<String>::new()).unwrap();
            enrich_consumer_groups_exact(&mut source, &empty).await.unwrap();
            assert_eq!(source.observed_groups, ["group-a", "group-b"]);
            assert!(consumer::ExactConsumerGroupEnrichmentRequest::try_new(["invalid.group"]).is_err());
            assert!(consumer::ExactConsumerGroupEnrichmentRequest::try_new(
                (0..consumer::ExactConsumerGroupEnrichmentRequest::MAX_GROUPS).map(|index| format!("group-{index}"))
            )
            .is_ok());
            assert!(consumer::ExactConsumerGroupEnrichmentRequest::try_new(
                (0..=consumer::ExactConsumerGroupEnrichmentRequest::MAX_GROUPS).map(|index| format!("group-{index}"))
            )
            .is_err());
        }

        #[tokio::test]
        async fn exact_enrichment_preserves_partial_total_and_safe_evidence() {
            let request = consumer::ExactConsumerGroupEnrichmentRequest::try_new(["group-a"]).unwrap();
            let mut partial = FakeSource {
                partial_groups: HashSet::from(["group-a".to_string()]),
                ..Default::default()
            };
            let result = enrich_consumer_groups_exact(&mut partial, &request).await.unwrap();
            assert!(result.partial);
            assert_eq!(result.source_failures[0].logical_target(), "unknown");

            let mut failed = FakeSource {
                failed_groups: HashSet::from(["group-a".to_string()]),
                ..Default::default()
            };
            assert!(enrich_consumer_groups_exact(&mut failed, &request).await.is_err());
        }
    }

    #[test]
    fn cluster_topic_inventory_filters_retry_and_dlq_then_sorts_and_deduplicates() {
        let result = normalize_topic_inventory(
            vec![
                CheetahString::from("topic-b"),
                CheetahString::from(format!("{RETRY_GROUP_TOPIC_PREFIX}group-a")),
                CheetahString::from("topic-a"),
                CheetahString::from(format!("{DLQ_GROUP_TOPIC_PREFIX}group-a")),
                CheetahString::from("topic-b"),
            ],
            true,
        );

        assert_eq!(result.topics, ["topic-a", "topic-b"]);
    }

    #[test]
    fn global_topic_inventory_preserves_retry_and_dlq_names() {
        let retry_topic = format!("{RETRY_GROUP_TOPIC_PREFIX}group-a");
        let dlq_topic = format!("{DLQ_GROUP_TOPIC_PREFIX}group-a");
        let result = normalize_topic_inventory(
            vec![
                CheetahString::from("topic-a"),
                CheetahString::from(retry_topic.clone()),
                CheetahString::from(dlq_topic.clone()),
                CheetahString::from("topic-a"),
            ],
            false,
        );

        assert_eq!(result.topics, [dlq_topic, retry_topic, "topic-a".to_string()]);
    }

    #[test]
    fn producer_rows_are_deterministic_and_filter_exact_groups() {
        let table = ProducerTableInfo::new(HashMap::from([
            (
                "producer-z".to_owned(),
                vec![ProducerInfo::new(
                    "client-z",
                    "10.0.0.9:12000",
                    LanguageCode::RUST,
                    2,
                    20,
                )],
            ),
            (
                "producer-a".to_owned(),
                vec![
                    ProducerInfo::new("client-b", "10.0.0.2:12000", LanguageCode::JAVA, 2, 12),
                    ProducerInfo::new("client-a", "10.0.0.1:12000", LanguageCode::RUST, 1, 11),
                ],
            ),
        ]));

        let rows = producer_connection_rows("broker-a", table, Some("producer-a"));

        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row.producer_group == "producer-a"));
        assert_eq!(rows[0].connection.client_id, "client-a");
        assert_eq!(rows[1].connection.client_id, "client-b");
        assert_eq!(rows[0].connection.broker_name, "broker-a");
    }

    #[test]
    fn consumer_rows_are_sorted_and_keep_only_observed_protocol_fields() {
        let mut connection = ConsumerConnection::new();
        connection.insert_connection(protocol_connection("client-z", "10.0.0.9:12000", LanguageCode::JAVA, 2));
        connection.insert_connection(protocol_connection("client-a", "10.0.0.1:12000", LanguageCode::RUST, 1));

        let rows = consumer_connection_rows("broker-a", connection);

        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].client_id, "client-a");
        assert_eq!(rows[1].client_id, "client-z");
        assert!(rows.iter().all(|row| row.last_update_timestamp.is_none()));
    }

    #[test]
    fn allowlisted_config_projection_has_no_arbitrary_property_surface() {
        let projected = project_allowlisted_config(rocketmq_client_rust::BrokerConfigAllowlisted {
            generation: 7,
            send_message_thread_pool_nums: Some(32),
            pull_message_thread_pool_nums: Some(16),
            flush_delay_offset_interval_ms: Some(10_000),
            max_client_event_count: Some(100),
            max_client_event_count_runtime_version: None,
        });

        assert_eq!(
            projected,
            BrokerAllowlistedConfig {
                generation: 7,
                send_message_thread_pool_nums: Some(32),
                pull_message_thread_pool_nums: Some(16),
                flush_delay_offset_interval_ms: Some(10_000),
                max_client_event_count: Some(100),
                max_client_event_count_runtime_version: None,
            }
        );
        assert_eq!(serde_json::to_value(projected).unwrap().as_object().unwrap().len(), 5);
    }

    #[test]
    fn allowlisted_config_runtime_capability_is_optional_and_old_serialized_shape_is_preserved() {
        let old = project_allowlisted_config(rocketmq_client_rust::BrokerConfigAllowlisted::default());
        let encoded = serde_json::to_value(&old).unwrap();
        assert!(!encoded
            .as_object()
            .unwrap()
            .contains_key("max_client_event_count_runtime_version"));
        let decoded: BrokerAllowlistedConfig = serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded.max_client_event_count_runtime_version, None);
        let current = project_allowlisted_config(rocketmq_client_rust::BrokerConfigAllowlisted {
            generation: 3,
            max_client_event_count: Some(100),
            max_client_event_count_runtime_version: Some(1),
            ..Default::default()
        });
        assert_eq!(current.generation, 3);
        assert_eq!(current.max_client_event_count_runtime_version, Some(1));
    }

    fn protocol_connection(client_id: &str, client_addr: &str, language: LanguageCode, version: i32) -> Connection {
        let mut connection = Connection::new();
        connection.set_client_id(CheetahString::from(client_id));
        connection.set_client_addr(CheetahString::from(client_addr));
        connection.set_language(language);
        connection.set_version(version);
        connection
    }
}
