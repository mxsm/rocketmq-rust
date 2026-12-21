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

//! Broker operations - core business logic.

use cheetah_string::CheetahString;
use regex::Regex;
use rocketmq_client_rust::{BrokerAdmin as _, ConsumerAdmin as _, OffsetAdmin as _, RouteAdmin as _, TopicAdmin as _};
use rocketmq_protocol::protocol::admin::consume_stats_list::ConsumeStatsList;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use std::collections::HashMap;

use super::types::validate_update_value;
use super::types::AppliedBrokerConfigUpdate;
use super::types::BrokerBooleanOperationResult;
use super::types::BrokerConfigEntry;
use super::types::BrokerConfigQueryRequest;
use super::types::BrokerConfigQueryResult;
use super::types::BrokerConfigSection;
use super::types::BrokerConfigSectionTarget;
use super::types::BrokerConfigUpdateApplyResult;
use super::types::BrokerConfigUpdatePlan;
use super::types::BrokerConfigUpdatePlanResult;
use super::types::BrokerConfigUpdateRequest;
use super::types::BrokerConsumeStatsQueryRequest;
use super::types::BrokerConsumeStatsResult;
use super::types::BrokerConsumeStatsRow;
use super::types::BrokerEpochEntry;
use super::types::BrokerEpochQueryRequest;
use super::types::BrokerEpochQueryResult;
use super::types::BrokerEpochQueryTarget;
use super::types::BrokerEpochSection;
use super::types::BrokerOperationFailure;
use super::types::BrokerOperationResult;
use super::types::BrokerOptionalTarget;
use super::types::BrokerRuntimeStatsEntry;
use super::types::BrokerRuntimeStatsFailure;
use super::types::BrokerRuntimeStatsQueryRequest;
use super::types::BrokerRuntimeStatsResult;
use super::types::BrokerRuntimeStatsSection;
use super::types::BrokerTarget;
use super::types::CleanExpiredConsumeQueueReport;
use super::types::CleanExpiredConsumeQueueRequest;
use super::types::CleanExpiredConsumeQueueTargetResult;
use super::types::ColdDataFlowCtrGroupConfigRemoveRequest;
use super::types::ColdDataFlowCtrGroupConfigUpdateRequest;
use super::types::ColdDataFlowCtrInfoQueryRequest;
use super::types::ColdDataFlowCtrInfoQueryResult;
use super::types::ColdDataFlowCtrInfoSection;
use super::types::CommitLogReadAheadRequest;
use super::types::CommitLogReadAheadResult;
use super::types::CommitLogReadAheadSection;
use super::types::ResetMasterFlushOffsetRequest;
use super::types::SwitchTimerEngineRequest;
use crate::client_adapter::services::admin::AdminBuilder;
use crate::client_adapter::services::admin::ServiceAdminSession;
use crate::client_adapter::services::cluster::endpoint_key;
use crate::client_adapter::services::errors;
use crate::client_adapter::services::preview::{self, BrokerReads, ConfigPlanMode};
use crate::client_adapter::services::resolver::BrokerAddressResolver;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_error::Result as CanonicalResult;

pub struct BrokerService;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ConfigTargets {
    Masters,
    All,
}

const COMMIT_LOG_READ_AHEAD_MODE_KEY: &str = "commitLogReadAheadMode";
const DATA_READ_AHEAD_ENABLE_KEY: &str = "dataReadAheadEnable";
const DEFAULT_READ_AHEAD_SIZE_KEY: &str = "dataReadAheadSize";
const KNOWN_READ_AHEAD_SIZE_KEYS: [&str; 3] = [DEFAULT_READ_AHEAD_SIZE_KEY, "commitLogReadAheadSize", "readAheadSize"];

impl CleanExpiredConsumeQueueRequest {
    /// Lists the supplied broker without checking reachability or starting a session.
    /// Returns `None` for live operations and any scope requiring remote metadata.
    pub fn local_preview(&self) -> Option<CleanExpiredConsumeQueueReport> {
        match (self.dry_run(), self.broker_addr(), self.cluster_name(), self.topic()) {
            (true, Some(addr), None, None) if !addr.trim().is_empty() => {
                Some(BrokerService::cleanup_report(self, vec![addr.clone()]))
            }
            _ => None,
        }
    }
}

impl BrokerService {
    pub async fn query_broker_config_by_request(
        request: BrokerConfigQueryRequest,
    ) -> CanonicalResult<BrokerConfigQueryResult> {
        let mut admin = request.admin_builder().build_and_start().await?;
        let result = Self::query_broker_config_with_admin(&mut admin, &request).await;
        admin.shutdown().await;
        result
    }

    /// Query broker configuration using the caller-owned runtime and optional credentials.
    pub async fn query_broker_config_by_request_with_credentials(
        request: BrokerConfigQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConfigQueryResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime)
            .build_and_start()
            .await?;
        let result = Self::query_broker_config_with_admin(&mut admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub async fn delete_expired_commit_log_by_request_with_credentials(
        request: BrokerOptionalTarget,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerBooleanOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = admin
            .delete_expired_commit_log(request.cluster_name().cloned(), request.broker_addr().cloned())
            .await
            .map(|success| BrokerBooleanOperationResult { success })
            .map_err(|error| errors::broker_operation_failed_by("delete_expired_commit_log", error));
        admin.shutdown().await;
        result
    }

    pub async fn clean_unused_topic_by_request_with_credentials(
        request: BrokerOptionalTarget,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerBooleanOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = admin
            .clean_unused_topic(request.cluster_name().cloned(), request.broker_addr().cloned())
            .await
            .map(|success| BrokerBooleanOperationResult { success })
            .map_err(|error| errors::broker_operation_failed_by("clean_unused_topic", error));
        admin.shutdown().await;
        result
    }

    pub async fn reset_master_flush_offset_by_request_with_credentials(
        request: ResetMasterFlushOffsetRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<()> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = admin
            .reset_master_flush_offset(request.broker_addr().clone(), request.master_flush_offset())
            .await
            .map_err(|error| {
                errors::broker_operation_failed(
                    "reset_master_flush_offset",
                    format!(
                        "BrokerService: failed to reset master flush offset for {}: {}",
                        request.broker_addr(),
                        error
                    ),
                )
            });
        admin.shutdown().await;
        result
    }

    pub async fn switch_timer_engine_by_request_with_credentials(
        request: SwitchTimerEngineRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::switch_timer_engine_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn switch_timer_engine_with_admin(
        admin: &DefaultMQAdminExt,
        request: &SwitchTimerEngineRequest,
    ) -> CanonicalResult<BrokerOperationResult> {
        let broker_addrs = Self::resolve_master_targets(admin, request.target()).await?;
        let mut successes = Vec::new();
        let mut failures = Vec::new();

        crate::client_adapter::security::record_aggregate_size(broker_addrs.len());
        for broker_addr in broker_addrs {
            match admin
                .switch_timer_engine(broker_addr.clone(), request.engine_type().clone())
                .await
            {
                Ok(()) => successes.push(broker_addr),
                Err(error) => failures.push(BrokerOperationFailure::from_error(broker_addr, &error)),
            }
        }

        Ok(BrokerOperationResult {
            broker_addrs: successes,
            failures,
        })
    }

    pub async fn update_cold_data_flow_ctr_group_config_by_request_with_credentials(
        request: ColdDataFlowCtrGroupConfigUpdateRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::update_cold_data_flow_ctr_group_config_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn update_cold_data_flow_ctr_group_config_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ColdDataFlowCtrGroupConfigUpdateRequest,
    ) -> CanonicalResult<BrokerOperationResult> {
        let broker_addrs = Self::resolve_master_targets(admin, request.target()).await?;
        let mut successes = Vec::new();
        let mut failures = Vec::new();

        crate::client_adapter::security::record_aggregate_size(broker_addrs.len());
        for broker_addr in broker_addrs {
            let mut properties = HashMap::new();
            properties.insert(request.consumer_group().clone(), request.threshold().clone());
            match admin
                .update_cold_data_flow_ctr_group_config(broker_addr.clone(), properties)
                .await
            {
                Ok(()) => successes.push(broker_addr),
                Err(error) => failures.push(BrokerOperationFailure::from_error(broker_addr, &error)),
            }
        }

        Ok(BrokerOperationResult {
            broker_addrs: successes,
            failures,
        })
    }

    pub async fn remove_cold_data_flow_ctr_group_config_by_request_with_credentials(
        request: ColdDataFlowCtrGroupConfigRemoveRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerOperationResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::remove_cold_data_flow_ctr_group_config_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn remove_cold_data_flow_ctr_group_config_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ColdDataFlowCtrGroupConfigRemoveRequest,
    ) -> CanonicalResult<BrokerOperationResult> {
        let broker_addrs = Self::resolve_master_targets(admin, request.target()).await?;
        let mut successes = Vec::new();
        let mut failures = Vec::new();

        crate::client_adapter::security::record_aggregate_size(broker_addrs.len());
        for broker_addr in broker_addrs {
            match admin
                .remove_cold_data_flow_ctr_group_config(broker_addr.clone(), request.consumer_group().clone())
                .await
            {
                Ok(()) => successes.push(broker_addr),
                Err(error) => failures.push(BrokerOperationFailure::from_error(broker_addr, &error)),
            }
        }

        Ok(BrokerOperationResult {
            broker_addrs: successes,
            failures,
        })
    }

    pub async fn query_cold_data_flow_ctr_info_by_request_with_credentials(
        request: ColdDataFlowCtrInfoQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ColdDataFlowCtrInfoQueryResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::query_cold_data_flow_ctr_info_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_cold_data_flow_ctr_info_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ColdDataFlowCtrInfoQueryRequest,
    ) -> CanonicalResult<ColdDataFlowCtrInfoQueryResult> {
        let mut sections = Vec::new();

        match request.target() {
            BrokerTarget::BrokerAddr(addr) => {
                sections.push(
                    Self::get_cold_data_flow_ctr_info_section(
                        admin,
                        BrokerConfigSectionTarget::Broker(addr.clone()),
                        addr.clone(),
                    )
                    .await?,
                );
            }
            BrokerTarget::ClusterName(cluster_name) => {
                let cluster_info = admin
                    .examine_broker_cluster_info()
                    .await
                    .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
                let master_and_slave_map =
                    BrokerAddressResolver::fetch_master_and_slave_distinguish(&cluster_info, cluster_name.as_str())?;
                let mut sorted_masters: Vec<_> = master_and_slave_map.keys().cloned().collect();
                sorted_masters.sort();

                for master_addr in sorted_masters {
                    let slave_addrs = master_and_slave_map.get(&master_addr).cloned().unwrap_or_default();
                    if master_addr.as_str() != BrokerAddressResolver::NO_MASTER_PLACEHOLDER {
                        sections.push(
                            Self::get_cold_data_flow_ctr_info_section(
                                admin,
                                BrokerConfigSectionTarget::Master(master_addr.clone()),
                                master_addr.clone(),
                            )
                            .await?,
                        );
                    }

                    let mut sorted_slaves = slave_addrs;
                    sorted_slaves.sort();
                    for slave_addr in sorted_slaves {
                        sections.push(
                            Self::get_cold_data_flow_ctr_info_section(
                                admin,
                                BrokerConfigSectionTarget::Slave {
                                    master_addr: master_addr.clone(),
                                    slave_addr: slave_addr.clone(),
                                },
                                slave_addr,
                            )
                            .await?,
                        );
                    }
                }
            }
        }

        Ok(ColdDataFlowCtrInfoQueryResult { sections })
    }

    pub async fn query_broker_epoch_by_request_with_credentials(
        request: BrokerEpochQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerEpochQueryResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::query_broker_epoch_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_broker_epoch_with_admin(
        admin: &DefaultMQAdminExt,
        request: &BrokerEpochQueryRequest,
    ) -> CanonicalResult<BrokerEpochQueryResult> {
        let cluster_info = admin
            .examine_broker_cluster_info()
            .await
            .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
        let mut broker_addrs = match request.target() {
            BrokerEpochQueryTarget::BrokerName(broker_name) => {
                BrokerAddressResolver::fetch_master_and_slave_addr_by_broker_name(&cluster_info, broker_name.as_str())?
            }
            BrokerEpochQueryTarget::ClusterName(cluster_name) => {
                BrokerAddressResolver::fetch_master_and_slave_addr_by_cluster_name(
                    &cluster_info,
                    cluster_name.as_str(),
                )?
            }
        };
        broker_addrs.sort();
        broker_addrs.dedup();

        let mut sections = Vec::new();
        for broker_addr in broker_addrs {
            sections.push(Self::get_broker_epoch_section(admin, broker_addr).await?);
        }

        Ok(BrokerEpochQueryResult { sections })
    }

    pub async fn clean_expired_consume_queue_by_request_with_credentials(
        request: CleanExpiredConsumeQueueRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<CleanExpiredConsumeQueueReport> {
        Self::clean_expired_consume_queue_with_start(&request, || {
            admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime).build_and_start()
        })
        .await
    }

    async fn clean_expired_consume_queue_with_start<F>(
        request: &CleanExpiredConsumeQueueRequest,
        start: impl FnOnce() -> F,
    ) -> CanonicalResult<CleanExpiredConsumeQueueReport>
    where
        F: std::future::Future<Output = CanonicalResult<ServiceAdminSession>>,
    {
        // Even starting an admin session can trigger NameServer address discovery.
        if let Some(report) = request.local_preview() {
            return Ok(report);
        }

        let mut admin = start().await?;
        let result = Self::clean_expired_consume_queue_with_admin(&*admin, request, |target| {
            admin.clean_expired_consumer_queue(None, target)
        })
        .await;
        admin.shutdown().await;
        result
    }

    fn cleanup_report(
        request: &CleanExpiredConsumeQueueRequest,
        targets: Vec<CheetahString>,
    ) -> CleanExpiredConsumeQueueReport {
        CleanExpiredConsumeQueueReport {
            scanned_brokers: targets.len(),
            targets,
            target_results: Vec::new(),
            dry_run: request.dry_run(),
            is_global_mode: request.is_global_mode(),
            cleanup_invocations: 0,
            cleanup_successes: 0,
            cleanup_false_results: 0,
            failures: Vec::new(),
        }
    }

    pub(in crate::client_adapter::services) async fn clean_expired_consume_queue_with_admin<F>(
        admin: &impl BrokerReads,
        request: &CleanExpiredConsumeQueueRequest,
        cleanup: impl Fn(Option<CheetahString>) -> F,
    ) -> CanonicalResult<CleanExpiredConsumeQueueReport>
    where
        F: std::future::Future<Output = rocketmq_client_rust::ClientResult<bool>>,
    {
        let targets = if request.is_global_mode() {
            Self::fetch_all_broker_targets(admin, request).await?
        } else {
            Self::resolve_clean_expired_cq_targets(admin, request).await?
        };

        if targets.is_empty() && (request.dry_run() || !request.is_global_mode()) {
            return Err(errors::admin_validation_failed(
                "cleanExpiredCQTarget",
                "no broker targets matched the cleanExpiredCQ scope",
            ));
        }

        let mut report = Self::cleanup_report(request, targets);

        if request.dry_run() {
            return Ok(report);
        }

        if request.is_global_mode() {
            report.cleanup_invocations = 1;
            match cleanup(None).await {
                Ok(success) => {
                    report.target_results.push(CleanExpiredConsumeQueueTargetResult {
                        broker_addr: CheetahString::from("global"),
                        success,
                    });
                    if success {
                        report.cleanup_successes = 1;
                    } else {
                        report.cleanup_false_results = 1;
                    }
                }
                Err(error) => {
                    report.failures.push(BrokerOperationFailure::from_error(
                        CheetahString::from("global"),
                        &error,
                    ));
                }
            }
            return Ok(report);
        }

        crate::client_adapter::security::record_aggregate_size(report.targets.len());
        for target in report.targets.clone() {
            report.cleanup_invocations += 1;
            match cleanup(Some(target.clone())).await {
                Ok(success) => {
                    report.target_results.push(CleanExpiredConsumeQueueTargetResult {
                        broker_addr: target,
                        success,
                    });
                    if success {
                        report.cleanup_successes += 1;
                    } else {
                        report.cleanup_false_results += 1;
                    }
                }
                Err(error) => report.failures.push(BrokerOperationFailure::from_error(target, &error)),
            }
        }

        Ok(report)
    }

    pub async fn set_commit_log_read_ahead_by_request_with_credentials(
        request: CommitLogReadAheadRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<CommitLogReadAheadResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::set_commit_log_read_ahead_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn set_commit_log_read_ahead_with_admin(
        admin: &DefaultMQAdminExt,
        request: &CommitLogReadAheadRequest,
    ) -> CanonicalResult<CommitLogReadAheadResult> {
        let targets = Self::resolve_commit_log_read_ahead_targets(admin, request).await?;
        let mut sections = Vec::new();
        let mut failures = Vec::new();

        crate::client_adapter::security::record_aggregate_size(targets.len());
        for (target, broker_addr) in targets {
            match Self::apply_commit_log_read_ahead_to_target(admin, request, target, broker_addr.clone()).await {
                Ok(section) => sections.push(section),
                Err(error) => failures.push(BrokerOperationFailure::from_error(broker_addr, &error)),
            }
        }

        Ok(CommitLogReadAheadResult { sections, failures })
    }

    pub async fn query_broker_runtime_stats_by_request(
        request: BrokerRuntimeStatsQueryRequest,
    ) -> CanonicalResult<BrokerRuntimeStatsResult> {
        let mut admin = request.admin_builder().build_and_start().await?;
        let result = Self::query_broker_runtime_stats_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub async fn query_broker_consume_stats_by_request(
        request: BrokerConsumeStatsQueryRequest,
    ) -> CanonicalResult<BrokerConsumeStatsResult> {
        let mut admin = request.admin_builder().build_and_start().await?;
        let result = Self::query_broker_consume_stats_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub async fn query_broker_consume_stats_by_request_with_credentials(
        request: BrokerConsumeStatsQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConsumeStatsResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::query_broker_consume_stats_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_broker_consume_stats_with_admin(
        admin: &DefaultMQAdminExt,
        request: &BrokerConsumeStatsQueryRequest,
    ) -> CanonicalResult<BrokerConsumeStatsResult> {
        let consume_stats_list = admin
            .fetch_consume_stats_in_broker(
                request.broker_addr().clone(),
                request.is_order(),
                request.timeout_millis(),
            )
            .await
            .map_err(|error| {
                errors::broker_operation_failed(
                    "fetch_consume_stats_in_broker",
                    format!(
                        "BrokerService: failed to fetch consume stats from {}: {}",
                        request.broker_addr(),
                        error
                    ),
                )
            })?;

        Ok(build_broker_consume_stats_result(
            consume_stats_list,
            request.diff_level(),
        ))
    }

    pub async fn query_broker_runtime_stats_by_request_with_credentials(
        request: BrokerRuntimeStatsQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerRuntimeStatsResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::query_broker_runtime_stats_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_broker_runtime_stats_with_admin(
        admin: &DefaultMQAdminExt,
        request: &BrokerRuntimeStatsQueryRequest,
    ) -> CanonicalResult<BrokerRuntimeStatsResult> {
        match request.target() {
            BrokerTarget::BrokerAddr(addr) => {
                let entries = Self::get_broker_runtime_stats_entries(admin, addr).await?;
                Ok(BrokerRuntimeStatsResult {
                    sections: vec![BrokerRuntimeStatsSection {
                        broker_addr: addr.clone(),
                        entries,
                    }],
                    failures: Vec::new(),
                })
            }
            BrokerTarget::ClusterName(cluster_name) => {
                let cluster_info = admin
                    .examine_broker_cluster_info()
                    .await
                    .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
                let mut broker_addrs =
                    BrokerAddressResolver::fetch_master_and_slave_addr_by_cluster_name(&cluster_info, cluster_name)?
                        .into_iter()
                        .filter(|addr| addr.as_str() != BrokerAddressResolver::NO_MASTER_PLACEHOLDER)
                        .collect::<Vec<_>>();
                broker_addrs.sort();
                broker_addrs.dedup();

                let mut sections = Vec::new();
                let mut failures = Vec::new();
                crate::client_adapter::security::record_aggregate_size(broker_addrs.len());
                for broker_addr in broker_addrs {
                    match Self::get_broker_runtime_stats_entries(admin, &broker_addr).await {
                        Ok(entries) => sections.push(BrokerRuntimeStatsSection { broker_addr, entries }),
                        Err(error) => failures.push(BrokerRuntimeStatsFailure::from_error(broker_addr, &error)),
                    }
                }

                Ok(BrokerRuntimeStatsResult { sections, failures })
            }
        }
    }

    pub(crate) async fn query_broker_config_with_admin(
        admin: &mut DefaultMQAdminExt,
        request: &BrokerConfigQueryRequest,
    ) -> CanonicalResult<BrokerConfigQueryResult> {
        let key_pattern = request.key_pattern_regex()?;
        let mut sections = Vec::new();

        match request.target() {
            BrokerTarget::BrokerAddr(addr) => {
                let entries = Self::get_broker_config_entries(admin, addr, key_pattern.as_ref()).await?;
                sections.push(BrokerConfigSection {
                    target: BrokerConfigSectionTarget::Broker(addr.clone()),
                    entries,
                });
            }
            BrokerTarget::ClusterName(cluster_name) => {
                let cluster_info = admin
                    .examine_broker_cluster_info()
                    .await
                    .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
                let master_and_slave_map =
                    BrokerAddressResolver::fetch_master_and_slave_distinguish(&cluster_info, cluster_name.as_str())?;

                let mut sorted_masters: Vec<_> = master_and_slave_map.keys().cloned().collect();
                sorted_masters.sort();

                for master_addr in sorted_masters {
                    let slave_addrs = master_and_slave_map.get(&master_addr).cloned().unwrap_or_default();
                    if master_addr.as_str() == BrokerAddressResolver::NO_MASTER_PLACEHOLDER {
                        sections.push(BrokerConfigSection {
                            target: BrokerConfigSectionTarget::NoMaster,
                            entries: Vec::new(),
                        });
                    } else {
                        let entries =
                            Self::get_broker_config_entries(admin, &master_addr, key_pattern.as_ref()).await?;
                        sections.push(BrokerConfigSection {
                            target: BrokerConfigSectionTarget::Master(master_addr.clone()),
                            entries,
                        });
                    }

                    let mut sorted_slaves = slave_addrs;
                    sorted_slaves.sort();
                    for slave_addr in sorted_slaves {
                        let entries = Self::get_broker_config_entries(admin, &slave_addr, key_pattern.as_ref()).await?;
                        sections.push(BrokerConfigSection {
                            target: BrokerConfigSectionTarget::Slave {
                                master_addr: master_addr.clone(),
                                slave_addr,
                            },
                            entries,
                        });
                    }
                }
            }
        }

        Ok(BrokerConfigQueryResult {
            sections,
            key_pattern: request.key_pattern().map(ToOwned::to_owned),
        })
    }

    pub async fn build_broker_config_update_plan_by_request(
        request: BrokerConfigUpdateRequest,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        let mut admin = request.admin_builder().build_and_start().await?;
        let result =
            Self::build_broker_config_update_plan_with_admin(&*admin, &request, ConfigPlanMode::Standard).await;
        admin.shutdown().await;
        result
    }

    pub async fn build_broker_config_update_plan_by_request_with_credentials(
        request: BrokerConfigUpdateRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        Self::config_plan_in_session(
            request,
            credentials,
            client_runtime,
            ConfigPlanMode::Standard,
            ConfigTargets::All,
        )
        .await
    }

    /// Reads every selected Broker's configuration without applying changes.
    /// Returned values are required for comparison and must be redacted before display.
    ///
    /// # Errors
    ///
    /// Returns an error for incomplete cluster membership, missing snapshots,
    /// failed reads, or invalid configuration changes.
    pub async fn preview_broker_config_update_by_request_with_credentials(
        request: BrokerConfigUpdateRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        Self::config_plan_in_session(
            request,
            credentials,
            client_runtime,
            ConfigPlanMode::Preview,
            ConfigTargets::All,
        )
        .await
    }

    /// Builds a read-only plan for cluster masters. A direct broker address stays a single target.
    /// Redact configuration values before displaying the plan.
    ///
    /// # Errors
    ///
    /// Returns an error if any cluster member lacks a master, discovery is incomplete,
    /// configuration snapshots cannot be read, or a requested change is invalid.
    pub async fn preview_broker_config_update_on_masters_with_credentials(
        request: BrokerConfigUpdateRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        Self::config_plan_in_session(
            request,
            credentials,
            client_runtime,
            ConfigPlanMode::Preview,
            ConfigTargets::Masters,
        )
        .await
    }

    async fn config_plan_in_session(
        request: BrokerConfigUpdateRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
        mode: ConfigPlanMode,
        targets: ConfigTargets,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = Self::build_config_plan(&*admin, &request, mode, targets).await;
        admin.shutdown().await;
        result
    }

    pub(in crate::client_adapter::services) async fn build_broker_config_update_plan_with_admin(
        admin: &impl BrokerReads,
        request: &BrokerConfigUpdateRequest,
        mode: ConfigPlanMode,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        Self::build_config_plan(admin, request, mode, ConfigTargets::All).await
    }

    async fn build_config_plan(
        admin: &impl BrokerReads,
        request: &BrokerConfigUpdateRequest,
        mode: ConfigPlanMode,
        scope: ConfigTargets,
    ) -> CanonicalResult<BrokerConfigUpdatePlanResult> {
        let targets = Self::resolve_update_targets(admin, request, mode, scope).await?;
        let configs =
            futures::future::try_join_all(targets.iter().map(|target| fetch_broker_config_snapshot(admin, target)))
                .await?;
        if mode == ConfigPlanMode::Preview && configs.iter().any(HashMap::is_empty) {
            return Err(errors::broker_metadata_unavailable("empty broker config snapshot"));
        }

        let plans = targets
            .into_iter()
            .zip(configs)
            .map(|(broker_addr, current)| build_update_plan_for_snapshot(broker_addr, current, request))
            .collect::<CanonicalResult<Vec<_>>>()?;

        Ok(BrokerConfigUpdatePlanResult { plans })
    }

    pub async fn apply_broker_config_update_by_request(
        request: BrokerConfigUpdateRequest,
    ) -> CanonicalResult<BrokerConfigUpdateApplyResult> {
        let mut admin = request.admin_builder().build_and_start().await?;
        let result = async {
            let plan =
                Self::build_broker_config_update_plan_with_admin(&*admin, &request, ConfigPlanMode::Standard).await?;
            Self::apply_broker_config_update_plan_with_admin(&admin, &plan, request.rollback_enabled()).await
        }
        .await;
        admin.shutdown().await;
        result
    }

    /// Build and apply a broker config update using the caller-owned runtime and optional credentials.
    pub async fn apply_broker_config_update_by_request_with_credentials(
        request: BrokerConfigUpdateRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConfigUpdateApplyResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result = async {
            let plan =
                Self::build_broker_config_update_plan_with_admin(&*admin, &request, ConfigPlanMode::Standard).await?;
            Self::apply_broker_config_update_plan_with_admin(&admin, &plan, request.rollback_enabled()).await
        }
        .await;
        admin.shutdown().await;
        result
    }

    pub async fn apply_broker_config_update_plan_by_request(
        request: &BrokerConfigUpdateRequest,
        plan_result: &BrokerConfigUpdatePlanResult,
    ) -> CanonicalResult<BrokerConfigUpdateApplyResult> {
        let mut admin = request.admin_builder().build_and_start().await?;
        let result =
            Self::apply_broker_config_update_plan_with_admin(&admin, plan_result, request.rollback_enabled()).await;
        admin.shutdown().await;
        result
    }

    pub async fn apply_broker_config_update_plan_by_request_with_credentials(
        request: &BrokerConfigUpdateRequest,
        plan_result: &BrokerConfigUpdatePlanResult,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<BrokerConfigUpdateApplyResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await?;
        let result =
            Self::apply_broker_config_update_plan_with_admin(&admin, plan_result, request.rollback_enabled()).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn apply_broker_config_update_plan_with_admin(
        admin: &DefaultMQAdminExt,
        plan_result: &BrokerConfigUpdatePlanResult,
        rollback_enabled: bool,
    ) -> CanonicalResult<BrokerConfigUpdateApplyResult> {
        let mut applied_updates = Vec::new();
        let mut skipped_brokers = Vec::new();

        for plan in &plan_result.plans {
            if plan.changes.is_empty() {
                skipped_brokers.push(plan.broker_addr.clone());
                continue;
            }

            let rollback_properties = plan.rollback_properties();
            let non_rollbackable_keys = plan.non_rollbackable_keys();
            match admin
                .update_broker_config(plan.broker_addr.clone(), plan.update_properties())
                .await
            {
                Ok(_) => applied_updates.push(AppliedBrokerConfigUpdate {
                    broker_addr: plan.broker_addr.clone(),
                    rollback_properties,
                    non_rollbackable_keys,
                }),
                Err(error) => {
                    let base_error = format!("BrokerService: failed to update broker {}: {}", plan.broker_addr, error);

                    if !rollback_enabled {
                        return Err(errors::admin_operation_failed(
                            "update_broker_config",
                            format!(
                                "{}. Automatic rollback is disabled, previous successful updates are retained.",
                                base_error
                            ),
                        ));
                    }

                    let rollback_failures = rollback_applied_updates(admin, &applied_updates).await;
                    if rollback_failures.is_empty() {
                        return Err(errors::admin_operation_failed(
                            "update_broker_config",
                            format!(
                                "{}. Automatic rollback succeeded for {} previously updated broker(s).",
                                base_error,
                                applied_updates.len()
                            ),
                        ));
                    }

                    return Err(errors::admin_operation_failed(
                        "update_broker_config",
                        format!(
                            "{}. Rollback encountered issues: {}",
                            base_error,
                            rollback_failures.join("; ")
                        ),
                    ));
                }
            }
        }

        Ok(BrokerConfigUpdateApplyResult {
            applied_updates,
            skipped_brokers,
        })
    }

    async fn resolve_update_targets(
        admin: &impl BrokerReads,
        request: &BrokerConfigUpdateRequest,
        mode: ConfigPlanMode,
        scope: ConfigTargets,
    ) -> CanonicalResult<Vec<CheetahString>> {
        match request.target() {
            BrokerTarget::BrokerAddr(addr) => Ok(vec![addr.clone()]),
            BrokerTarget::ClusterName(cluster_name) => {
                let cluster_info = admin
                    .cluster_info()
                    .await
                    .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
                let mut broker_addrs = match scope {
                    ConfigTargets::Masters => preview::preview_cluster_masters(&cluster_info, cluster_name)?,
                    ConfigTargets::All => {
                        if mode == ConfigPlanMode::Preview {
                            preview::validate_cluster(&cluster_info, Some(cluster_name))?;
                        }
                        BrokerAddressResolver::fetch_master_and_slave_addr_by_cluster_name(&cluster_info, cluster_name)?
                    }
                };
                if mode == ConfigPlanMode::Preview {
                    validate_config_ownership(&cluster_info, cluster_name, &broker_addrs)?;
                }
                broker_addrs.retain(|addr| addr.as_str() != BrokerAddressResolver::NO_MASTER_PLACEHOLDER);
                broker_addrs.sort();
                broker_addrs.dedup();

                if broker_addrs.is_empty() {
                    return Err(errors::broker_not_found(format!(
                        "cluster {cluster_name} broker address"
                    )));
                }

                Ok(broker_addrs)
            }
        }
    }

    async fn resolve_master_targets(
        admin: &DefaultMQAdminExt,
        target: &BrokerTarget,
    ) -> CanonicalResult<Vec<CheetahString>> {
        match target {
            BrokerTarget::BrokerAddr(addr) => Ok(vec![addr.clone()]),
            BrokerTarget::ClusterName(cluster_name) => {
                let cluster_info = admin
                    .examine_broker_cluster_info()
                    .await
                    .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
                let mut broker_addrs =
                    BrokerAddressResolver::fetch_master_addr_by_cluster_name(&cluster_info, cluster_name.as_str())?;
                broker_addrs.sort();
                broker_addrs.dedup();
                Ok(broker_addrs)
            }
        }
    }

    async fn get_broker_config_entries(
        admin: &DefaultMQAdminExt,
        broker_addr: &CheetahString,
        key_pattern: Option<&Regex>,
    ) -> CanonicalResult<Vec<BrokerConfigEntry>> {
        let properties = admin
            .get_broker_config(broker_addr.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("get_broker_config", error))?;

        Ok(filter_and_sort_properties(properties, key_pattern))
    }

    async fn get_cold_data_flow_ctr_info_section(
        admin: &DefaultMQAdminExt,
        target: BrokerConfigSectionTarget,
        broker_addr: CheetahString,
    ) -> CanonicalResult<ColdDataFlowCtrInfoSection> {
        let raw_info = admin
            .get_cold_data_flow_ctr_info(broker_addr.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("get_cold_data_flow_ctr_info", error))?;

        Ok(ColdDataFlowCtrInfoSection {
            target,
            broker_addr,
            raw_info,
        })
    }

    async fn get_broker_epoch_section(
        admin: &DefaultMQAdminExt,
        broker_addr: CheetahString,
    ) -> CanonicalResult<BrokerEpochSection> {
        let mut epoch_cache = admin
            .get_broker_epoch_cache(broker_addr.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("get_broker_epoch_cache", error))?;

        let max_offset = epoch_cache.get_max_offset();
        let epoch_list = epoch_cache.get_epoch_list_mut();
        let len = epoch_list.len();
        let mut epochs = Vec::with_capacity(len);
        for (index, epoch_entry) in epoch_list.iter_mut().enumerate() {
            if index == len.saturating_sub(1) {
                epoch_entry.set_end_offset(max_offset as i64);
            }
            epochs.push(BrokerEpochEntry {
                epoch: epoch_entry.get_epoch(),
                start_offset: epoch_entry.get_start_offset(),
                end_offset: epoch_entry.get_end_offset(),
            });
        }

        Ok(BrokerEpochSection {
            cluster_name: epoch_cache.get_cluster_name().clone(),
            broker_name: epoch_cache.get_broker_name().clone(),
            broker_addr,
            broker_id: epoch_cache.get_broker_id(),
            epochs,
        })
    }

    async fn resolve_clean_expired_cq_targets(
        admin: &impl BrokerReads,
        request: &CleanExpiredConsumeQueueRequest,
    ) -> CanonicalResult<Vec<CheetahString>> {
        if let Some(broker_addr) = request.broker_addr() {
            if let Some(topic) = request.topic() {
                let topic_targets = Self::fetch_topic_broker_targets(admin, topic, request).await?;
                if !topic_targets.iter().any(|target| target == broker_addr) {
                    return Err(errors::broker_not_found(format!("{broker_addr} for topic {topic}")));
                }
            }
            return Ok(vec![broker_addr.clone()]);
        }

        let cluster_targets = if let Some(cluster_name) = request.cluster_name() {
            let cluster_info = admin
                .cluster_info()
                .await
                .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
            if request.dry_run() {
                preview::validate_cluster(&cluster_info, Some(cluster_name))?;
            }
            Some(BrokerAddressResolver::fetch_master_and_slave_addr_by_cluster_name(
                &cluster_info,
                cluster_name.as_str(),
            )?)
        } else {
            None
        };

        let topic_targets = if let Some(topic) = request.topic() {
            Some(Self::fetch_topic_broker_targets(admin, topic, request).await?)
        } else {
            None
        };

        let mut targets = match (cluster_targets, topic_targets) {
            (Some(mut cluster_targets), Some(topic_targets)) => {
                cluster_targets.retain(|addr| topic_targets.iter().any(|topic_addr| topic_addr == addr));
                cluster_targets
            }
            (Some(cluster_targets), None) => cluster_targets,
            (None, Some(topic_targets)) => topic_targets,
            (None, None) => Vec::new(),
        };
        targets.sort();
        targets.dedup();
        Ok(targets)
    }

    async fn fetch_all_broker_targets(
        admin: &impl BrokerReads,
        request: &CleanExpiredConsumeQueueRequest,
    ) -> CanonicalResult<Vec<CheetahString>> {
        let cluster_info = admin
            .cluster_info()
            .await
            .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
        if request.dry_run() {
            preview::validate_cluster(&cluster_info, None)?;
        }
        let mut targets = Vec::new();
        if let Some(broker_addr_table) = cluster_info.broker_addr_table {
            for broker_data in broker_addr_table.values() {
                targets.extend(broker_data.broker_addrs().values().cloned());
            }
        }
        targets.sort();
        targets.dedup();
        Ok(targets)
    }

    async fn fetch_topic_broker_targets(
        admin: &impl BrokerReads,
        topic: &CheetahString,
        request: &CleanExpiredConsumeQueueRequest,
    ) -> CanonicalResult<Vec<CheetahString>> {
        let route_data = admin
            .topic_route(topic.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("examine_topic_route_info", error))?
            .ok_or_else(|| errors::topic_route_not_found(topic.to_string()))?;
        if request.dry_run() {
            preview::validate_route(topic, &route_data)?;
        }

        let mut targets = Vec::new();
        for broker_data in route_data.broker_datas {
            targets.extend(broker_data.broker_addrs().values().cloned());
        }
        targets.sort();
        targets.dedup();
        if targets.is_empty() {
            return Err(errors::topic_route_inconsistent(
                topic.to_string(),
                "topic has no broker targets",
            ));
        }
        Ok(targets)
    }

    async fn resolve_commit_log_read_ahead_targets(
        admin: &DefaultMQAdminExt,
        request: &CommitLogReadAheadRequest,
    ) -> CanonicalResult<Vec<(BrokerConfigSectionTarget, CheetahString)>> {
        match request.target() {
            BrokerTarget::BrokerAddr(addr) => Ok(vec![(BrokerConfigSectionTarget::Broker(addr.clone()), addr.clone())]),
            BrokerTarget::ClusterName(cluster_name) => {
                let cluster_info = admin
                    .examine_broker_cluster_info()
                    .await
                    .map_err(|error| errors::broker_operation_failed_by("examine_broker_cluster_info", error))?;
                let master_and_slave_map =
                    BrokerAddressResolver::fetch_master_and_slave_distinguish(&cluster_info, cluster_name.as_str())?;
                let mut sorted_masters: Vec<_> = master_and_slave_map.keys().cloned().collect();
                sorted_masters.sort();

                let mut targets = Vec::new();
                for master_addr in sorted_masters {
                    let slave_addrs = master_and_slave_map.get(&master_addr).cloned().unwrap_or_default();
                    if master_addr.as_str() != BrokerAddressResolver::NO_MASTER_PLACEHOLDER {
                        targets.push((
                            BrokerConfigSectionTarget::Master(master_addr.clone()),
                            master_addr.clone(),
                        ));
                    }
                    let mut sorted_slaves = slave_addrs;
                    sorted_slaves.sort();
                    for slave_addr in sorted_slaves {
                        targets.push((
                            BrokerConfigSectionTarget::Slave {
                                master_addr: master_addr.clone(),
                                slave_addr: slave_addr.clone(),
                            },
                            slave_addr,
                        ));
                    }
                }

                if targets.is_empty() {
                    return Err(errors::broker_not_found(format!(
                        "cluster {cluster_name} broker address"
                    )));
                }
                Ok(targets)
            }
        }
    }

    async fn apply_commit_log_read_ahead_to_target(
        admin: &DefaultMQAdminExt,
        request: &CommitLogReadAheadRequest,
        target: BrokerConfigSectionTarget,
        broker_addr: CheetahString,
    ) -> CanonicalResult<CommitLogReadAheadSection> {
        let current_config = admin
            .get_broker_config(broker_addr.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("get_broker_config", error))?;
        let size_key_for_update = resolve_read_ahead_size_key(request, &current_config)?;

        if request.show_only() || !request.has_updates() {
            return Ok(CommitLogReadAheadSection {
                target,
                broker_addr,
                current_config,
                updated_config: None,
                size_key_for_update,
                applied: false,
            });
        }

        let mut properties = HashMap::new();
        if let Some(mode) = request.mode() {
            properties.insert(
                CheetahString::from_static_str(COMMIT_LOG_READ_AHEAD_MODE_KEY),
                CheetahString::from_static_str(mode.config_value()),
            );
            properties.insert(
                CheetahString::from_static_str(DATA_READ_AHEAD_ENABLE_KEY),
                CheetahString::from(mode.read_ahead_enabled().to_string()),
            );
        }
        if let Some(read_ahead_size) = request.read_ahead_size() {
            let size_key = size_key_for_update
                .as_ref()
                .cloned()
                .unwrap_or_else(|| CheetahString::from_static_str(DEFAULT_READ_AHEAD_SIZE_KEY));
            properties.insert(size_key, CheetahString::from(read_ahead_size.to_string()));
        }

        admin
            .update_broker_config(broker_addr.clone(), properties)
            .await
            .map_err(|error| errors::broker_operation_failed_by("update_broker_config", error))?;
        let updated_config = admin
            .get_broker_config(broker_addr.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("get_broker_config", error))?;

        Ok(CommitLogReadAheadSection {
            target,
            broker_addr,
            current_config,
            updated_config: Some(updated_config),
            size_key_for_update,
            applied: true,
        })
    }

    async fn get_broker_runtime_stats_entries(
        admin: &DefaultMQAdminExt,
        broker_addr: &CheetahString,
    ) -> CanonicalResult<Vec<BrokerRuntimeStatsEntry>> {
        let kv_table = admin
            .fetch_broker_runtime_stats(broker_addr.clone())
            .await
            .map_err(|error| errors::broker_operation_failed_by("fetch_broker_runtime_stats", error))?;

        Ok(sort_runtime_stats_entries(kv_table.table))
    }
}

fn filter_and_sort_properties(
    properties: HashMap<CheetahString, CheetahString>,
    key_pattern: Option<&Regex>,
) -> Vec<BrokerConfigEntry> {
    let mut entries = properties
        .into_iter()
        .filter(|(key, _)| key_pattern.is_none_or(|regex| regex.is_match(key.as_str())))
        .map(|(key, value)| BrokerConfigEntry { key, value })
        .collect::<Vec<_>>();
    entries.sort_by(|left, right| left.key.cmp(&right.key));
    entries
}

fn sort_runtime_stats_entries(properties: HashMap<CheetahString, CheetahString>) -> Vec<BrokerRuntimeStatsEntry> {
    let mut entries = properties
        .into_iter()
        .map(|(key, value)| BrokerRuntimeStatsEntry { key, value })
        .collect::<Vec<_>>();
    entries.sort_by(|left, right| left.key.cmp(&right.key));
    entries
}

fn resolve_read_ahead_size_key(
    request: &CommitLogReadAheadRequest,
    config: &HashMap<CheetahString, CheetahString>,
) -> CanonicalResult<Option<CheetahString>> {
    if let Some(size_key) = request.read_ahead_size_key() {
        return Ok(Some(size_key.clone()));
    }
    if request.read_ahead_size().is_none() {
        return Ok(None);
    }
    for candidate in KNOWN_READ_AHEAD_SIZE_KEYS {
        if config.keys().any(|key| key.as_str() == candidate) {
            return Ok(Some(CheetahString::from(candidate)));
        }
    }
    Ok(Some(CheetahString::from_static_str(DEFAULT_READ_AHEAD_SIZE_KEY)))
}

fn build_broker_consume_stats_result(source: ConsumeStatsList, diff_level: i64) -> BrokerConsumeStatsResult {
    let mut rows = Vec::new();
    for group_map in &source.consume_stats_list {
        for (group, consume_stats_array) in group_map {
            for consume_stats in consume_stats_array {
                for (mq, offset_wrapper) in &consume_stats.offset_table {
                    let diff = offset_wrapper.get_broker_offset() - offset_wrapper.get_consumer_offset();
                    if diff < diff_level {
                        continue;
                    }

                    rows.push(BrokerConsumeStatsRow {
                        topic: mq.topic().clone(),
                        group: group.clone(),
                        broker_name: mq.broker_name().clone(),
                        queue_id: mq.queue_id(),
                        broker_offset: offset_wrapper.get_broker_offset(),
                        consumer_offset: offset_wrapper.get_consumer_offset(),
                        diff,
                        last_timestamp: offset_wrapper.get_last_timestamp(),
                    });
                }
            }
        }
    }
    rows.sort_by(|left, right| {
        left.topic
            .cmp(&right.topic)
            .then_with(|| left.group.cmp(&right.group))
            .then_with(|| left.broker_name.cmp(&right.broker_name))
            .then_with(|| left.queue_id.cmp(&right.queue_id))
    });

    BrokerConsumeStatsResult {
        broker_addr: source.broker_addr,
        total_diff: source.total_diff,
        total_inflight_diff: source.total_inflight_diff,
        rows,
    }
}

// An address advertised under two roles or clusters cannot be safely targeted.
// Compare normalized endpoints while retaining the advertised names for transport.
fn validate_config_ownership(info: &ClusterInfo, cluster: &str, targets: &[CheetahString]) -> CanonicalResult<()> {
    let clusters = info
        .cluster_addr_table
        .as_ref()
        .ok_or_else(|| errors::cluster_metadata_unavailable("missing cluster membership"))?;
    let members = clusters
        .get(cluster)
        .ok_or_else(|| errors::cluster_not_found(cluster))?;
    if clusters
        .iter()
        .any(|(name, others)| name.as_str() != cluster && !members.is_disjoint(others))
    {
        return Err(errors::cluster_metadata_unavailable("ambiguous broker membership"));
    }

    let brokers = info
        .broker_addr_table
        .as_ref()
        .ok_or_else(|| errors::broker_metadata_unavailable("missing broker addresses"))?;
    let mut owners = HashMap::with_capacity(targets.len());
    for addr in targets {
        let key = endpoint_key(addr).ok_or_else(|| errors::broker_metadata_unavailable("invalid broker endpoint"))?;
        owners.insert(key, 0usize);
    }
    for addr in brokers.values().flat_map(|broker| broker.broker_addrs().values()) {
        if let Some(count) = endpoint_key(addr).and_then(|key| owners.get_mut(&key)) {
            *count += 1;
        }
    }
    if owners.values().any(|&count| count != 1) {
        return Err(errors::broker_metadata_unavailable("ambiguous broker endpoint"));
    }
    Ok(())
}

async fn fetch_broker_config_snapshot(
    admin: &impl BrokerReads,
    broker_addr: &CheetahString,
) -> CanonicalResult<HashMap<CheetahString, CheetahString>> {
    admin
        .broker_config(broker_addr.clone())
        .await
        .map_err(|error| errors::broker_operation_failed_by("get_broker_config", error))
}

fn build_update_plan_for_snapshot(
    broker_addr: CheetahString,
    current: HashMap<CheetahString, CheetahString>,
    request: &BrokerConfigUpdateRequest,
) -> CanonicalResult<BrokerConfigUpdatePlan> {
    let mut changes = Vec::new();
    for (key, new_value) in request.update_entries() {
        let old_value = current.get(key).cloned();
        validate_update_value(
            key.as_str(),
            new_value.as_str(),
            old_value.as_ref().map(|value| value.as_str()),
        )
        .map_err(|error| {
            errors::admin_validation_failed("brokerConfig", format!("Broker {}: {}", broker_addr, error))
        })?;
        if old_value.as_ref().map(|value| value.as_str()) != Some(new_value.as_str()) {
            changes.push(super::types::BrokerConfigChange {
                key: key.clone(),
                old_value,
                new_value: new_value.clone(),
            });
        }
    }

    Ok(BrokerConfigUpdatePlan { broker_addr, changes })
}

async fn rollback_applied_updates(
    admin: &DefaultMQAdminExt,
    applied_updates: &[AppliedBrokerConfigUpdate],
) -> Vec<String> {
    let mut failures = Vec::new();
    for applied in applied_updates.iter().rev() {
        if applied.rollback_properties.is_empty() {
            if !applied.non_rollbackable_keys.is_empty() {
                failures.push(format!(
                    "broker {} has only newly added keys [{}], cannot rollback to non-existent state",
                    applied.broker_addr,
                    join_cheetah_strings(&applied.non_rollbackable_keys)
                ));
            }
            continue;
        }

        match admin
            .update_broker_config(applied.broker_addr.clone(), applied.rollback_properties.clone())
            .await
        {
            Ok(_) => {
                if !applied.non_rollbackable_keys.is_empty() {
                    failures.push(format!(
                        "broker {} has newly added keys [{}], removal is not supported by rollback",
                        applied.broker_addr,
                        join_cheetah_strings(&applied.non_rollbackable_keys)
                    ));
                }
            }
            Err(error) => {
                failures.push(format!("failed to rollback broker {}: {}", applied.broker_addr, error));
            }
        }
    }

    failures
}

fn join_cheetah_strings(values: &[CheetahString]) -> String {
    values.iter().map(|value| value.as_str()).collect::<Vec<_>>().join(", ")
}

fn admin_builder_with_credentials(
    builder: AdminBuilder,
    credentials: Option<crate::core::security::AdminCredentials>,
    client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
) -> AdminBuilder {
    let builder = builder.client_runtime(client_runtime);
    match credentials {
        Some(hook) => builder.credentials(hook),
        None => builder,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn cleanup_skips_session_start_only_for_address_only_previews() {
        for (dry_run, topic, expected_starts) in [
            (true, None, 0),
            (true, Some("Orders"), 1),
            (false, None, 1),
            (false, Some("Orders"), 1),
        ] {
            let request = CleanExpiredConsumeQueueRequest::try_new(
                Some(" broker-a:10911 ".into()),
                None,
                topic.map(String::from),
                dry_run,
            )
            .unwrap();
            let mut starts = 0;
            let result = BrokerService::clean_expired_consume_queue_with_start(&request, || {
                starts += 1;
                std::future::ready(Err(errors::broker_operation_failed(
                    "start",
                    "test session unavailable",
                )))
            })
            .await;
            assert_eq!(starts, expected_starts);
            if expected_starts == 0 {
                let report = result.unwrap();
                assert!(report.dry_run && !report.is_global_mode);
                assert_eq!(report.targets, [CheetahString::from("broker-a:10911")]);
                assert_eq!(report.scanned_brokers, 1);
                assert_eq!(report.cleanup_invocations, 0);
            } else {
                assert!(result.is_err());
            }
        }
    }

    #[test]
    fn filter_and_sort_properties_applies_key_pattern() {
        let mut properties = HashMap::new();
        properties.insert(CheetahString::from("brokerRole"), CheetahString::from("ASYNC_MASTER"));
        properties.insert(CheetahString::from("flushDiskType"), CheetahString::from("ASYNC_FLUSH"));
        properties.insert(CheetahString::from("flushInterval"), CheetahString::from("500"));

        let pattern = Regex::new("^flush").unwrap();
        let entries = filter_and_sort_properties(properties, Some(&pattern));

        assert_eq!(
            entries.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>(),
            vec!["flushDiskType", "flushInterval"]
        );
    }

    #[test]
    fn build_update_plan_for_snapshot_tracks_old_and_missing_values() {
        let mut update_entries = std::collections::BTreeMap::new();
        update_entries.insert("flushDiskType".to_string(), "SYNC_FLUSH".to_string());
        update_entries.insert("maxTransferCount".to_string(), "1024".to_string());
        update_entries.insert("newKey".to_string(), "newValue".to_string());

        let request = BrokerConfigUpdateRequest::try_new(Some("127.0.0.1:10911".into()), None, update_entries).unwrap();
        let mut current = HashMap::new();
        current.insert(CheetahString::from("flushDiskType"), CheetahString::from("SYNC_FLUSH"));
        current.insert(CheetahString::from("maxTransferCount"), CheetahString::from("512"));

        let plan = build_update_plan_for_snapshot(CheetahString::from("127.0.0.1:10911"), current, &request).unwrap();

        assert_eq!(plan.broker_addr.as_str(), "127.0.0.1:10911");
        assert_eq!(plan.changes.len(), 2);
        assert!(plan.changes.iter().any(|change| {
            change.key.as_str() == "maxTransferCount"
                && change.old_value.as_ref().map(|value| value.as_str()) == Some("512")
                && change.new_value.as_str() == "1024"
        }));
        assert!(plan.changes.iter().any(|change| {
            change.key.as_str() == "newKey" && change.old_value.is_none() && change.new_value.as_str() == "newValue"
        }));

        let rollback = plan.rollback_properties();
        assert_eq!(rollback.get(&CheetahString::from("maxTransferCount")).unwrap(), "512");
        assert_eq!(plan.non_rollbackable_keys(), vec![CheetahString::from("newKey")]);
    }

    #[test]
    fn build_update_plan_for_snapshot_validates_value_compatibility() {
        let mut update_entries = std::collections::BTreeMap::new();
        update_entries.insert("maxTransferCount".to_string(), "not_numeric".to_string());
        let request = BrokerConfigUpdateRequest::try_new(Some("127.0.0.1:10911".into()), None, update_entries).unwrap();
        let mut current = HashMap::new();
        current.insert(CheetahString::from("maxTransferCount"), CheetahString::from("512"));

        let result = build_update_plan_for_snapshot(CheetahString::from("127.0.0.1:10911"), current, &request);

        assert!(result.is_err());
    }

    #[test]
    fn sort_runtime_stats_entries_orders_by_key() {
        let mut table = HashMap::new();
        table.insert(CheetahString::from("putTps"), CheetahString::from("1.0"));
        table.insert(CheetahString::from("brokerVersion"), CheetahString::from("5.0"));

        let entries = sort_runtime_stats_entries(table);

        assert_eq!(
            entries.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>(),
            vec!["brokerVersion", "putTps"]
        );
    }

    #[test]
    fn build_broker_consume_stats_result_filters_and_sorts_rows() {
        use rocketmq_model::common::message::message_queue::MessageQueue;
        use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
        use rocketmq_protocol::protocol::admin::consume_stats_list::ConsumeStatsList;
        use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;

        let mut included = OffsetWrapper::new();
        included.set_broker_offset(120);
        included.set_consumer_offset(80);
        included.set_last_timestamp(1_700_000_000_000);

        let mut below_threshold = OffsetWrapper::new();
        below_threshold.set_broker_offset(95);
        below_threshold.set_consumer_offset(90);
        below_threshold.set_last_timestamp(1_700_000_000_000);

        let mut offset_table = HashMap::new();
        offset_table.insert(MessageQueue::from_parts("TopicB", "broker-b", 1), included);
        offset_table.insert(MessageQueue::from_parts("TopicA", "broker-a", 0), below_threshold);

        let mut group_stats = HashMap::new();
        group_stats.insert(
            CheetahString::from("GroupA"),
            vec![ConsumeStats {
                offset_table,
                consume_tps: 0.0,
            }],
        );

        let source = ConsumeStatsList {
            consume_stats_list: vec![group_stats],
            broker_addr: Some(CheetahString::from("127.0.0.1:10911")),
            total_diff: 45,
            total_inflight_diff: 0,
        };

        let result = build_broker_consume_stats_result(source, 10);

        assert_eq!(result.total_diff, 45);
        assert_eq!(result.rows.len(), 1);
        let row = &result.rows[0];
        assert_eq!(row.topic.as_str(), "TopicB");
        assert_eq!(row.group.as_str(), "GroupA");
        assert_eq!(row.broker_name.as_str(), "broker-b");
        assert_eq!(row.queue_id, 1);
        assert_eq!(row.broker_offset, 120);
        assert_eq!(row.consumer_offset, 80);
        assert_eq!(row.diff, 40);
        assert_eq!(row.last_timestamp, 1_700_000_000_000);
    }
}
