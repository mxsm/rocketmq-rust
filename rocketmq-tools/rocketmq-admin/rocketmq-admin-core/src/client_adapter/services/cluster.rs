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

//! Cluster admin service models and operations.

use cheetah_string::CheetahString;
use rocketmq_client_rust::ClientConfig;
use rocketmq_client_rust::ClientResult;
use rocketmq_client_rust::DefaultMQProducer;
use rocketmq_client_rust::{BrokerAdmin as _, RouteAdmin as _};
use rocketmq_model::common::message::message_single::Message;
use rocketmq_protocol::protocol::body::broker_body::cluster_info::ClusterInfo;
use rocketmq_protocol::protocol::body::kv_table::KVTable;
use rocketmq_runtime::common::time_utils::current_millis;
use serde::Deserialize;
use serde::Serialize;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::client_adapter::services::admin::AdminBuilder;
use crate::client_adapter::services::errors;
use crate::read_client_adapter::DoctorRequest;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_error::Result as CanonicalResult;

mod scoped;
pub(crate) use scoped::{endpoint_key, verify_cluster};
pub(super) use scoped::{out_of_scope, scoped_session};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClusterListMode {
    Base,
    MoreStats,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterListQueryRequest {
    mode: ClusterListMode,
    cluster_name: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBrokerNameQueryRequest {
    cluster_name: Option<CheetahString>,
    namesrv_addr: Option<String>,
}

impl ClusterBrokerNameQueryRequest {
    pub fn new(cluster_name: Option<String>) -> Self {
        Self {
            cluster_name: trim_optional_string(cluster_name).map(CheetahString::from),
            namesrv_addr: None,
        }
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn cluster_name(&self) -> Option<&CheetahString> {
        self.cluster_name.as_ref()
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterSendMessageRtRequest {
    amount: u64,
    size: u64,
    cluster_name: Option<CheetahString>,
    namesrv_addr: Option<String>,
    #[serde(skip)]
    bind_producer_to_selected_namesrv: bool,
}

impl ClusterSendMessageRtRequest {
    pub fn try_new(amount: u64, size: u64, cluster_name: Option<String>) -> CanonicalResult<Self> {
        if amount == 0 {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "amount",
                "amount must be greater than 0",
            ));
        }
        Ok(Self {
            bind_producer_to_selected_namesrv: false,
            amount,
            size,
            cluster_name: trim_optional_string(cluster_name).map(CheetahString::from),
            namesrv_addr: None,
        })
    }

    /// Bind the diagnostic producer to the same NameServer used for broker discovery.
    /// This connection choice is local and never serialized.
    #[must_use]
    pub fn bind_producer_to_discovery(mut self) -> Self {
        self.bind_producer_to_selected_namesrv = true;
        self
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn amount(&self) -> u64 {
        self.amount
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    pub fn cluster_name(&self) -> Option<&CheetahString> {
        self.cluster_name.as_ref()
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    fn producer_namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr().filter(|_| self.bind_producer_to_selected_namesrv)
    }

    fn broker_name_query_request(&self) -> ClusterBrokerNameQueryRequest {
        ClusterBrokerNameQueryRequest {
            cluster_name: self.cluster_name.clone(),
            namesrv_addr: self.namesrv_addr.clone(),
        }
    }
}

impl ClusterListQueryRequest {
    pub fn new(more_stats: bool, cluster_name: Option<String>) -> Self {
        Self {
            mode: if more_stats {
                ClusterListMode::MoreStats
            } else {
                ClusterListMode::Base
            },
            cluster_name: trim_optional_string(cluster_name).map(CheetahString::from),
            namesrv_addr: None,
        }
    }

    pub fn with_optional_namesrv_addr(mut self, namesrv_addr: Option<String>) -> Self {
        self.namesrv_addr = trim_optional_string(namesrv_addr);
        self
    }

    pub fn mode(&self) -> ClusterListMode {
        self.mode
    }

    pub fn cluster_name(&self) -> Option<&CheetahString> {
        self.cluster_name.as_ref()
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    pub(crate) fn admin_builder(&self) -> AdminBuilder {
        builder_with_namesrv(self.namesrv_addr())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterBaseInfoRow {
    pub cluster_name: String,
    pub broker_name: String,
    pub broker_id: u64,
    pub broker_addr: CheetahString,
    pub version: String,
    pub in_tps: String,
    pub out_tps: String,
    pub timer_progress: String,
    pub page_cache_lock_time_millis: String,
    pub hour: String,
    pub space: String,
    pub broker_active: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterMoreStatsRow {
    pub cluster_name: String,
    pub broker_name: String,
    pub in_total_yesterday: i64,
    pub out_total_yesterday: i64,
    pub in_total_today: i64,
    pub out_total_today: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterListQueryResult {
    pub mode: ClusterListMode,
    pub base_rows: Vec<ClusterBaseInfoRow>,
    pub more_stats_rows: Vec<ClusterMoreStatsRow>,
}

/// Outcome of reading one instance's runtime statistics. A successful reply
/// can omit the version or any other metric. Neither outcome conveys health.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClusterStatsRead {
    Available,
    Missing,
}

/// One cluster discovery and its per-instance reads. Keep read outcomes next
/// to the result without changing the public rows or their serialized shape.
#[derive(Debug, Clone, PartialEq)]
pub struct ClusterListSnapshot {
    result: ClusterListQueryResult,
    reads: Vec<ClusterStatsRead>,
}

impl ClusterListSnapshot {
    /// Pair each base row with the outcome of its own statistics request.
    pub fn from_base_rows(rows: impl IntoIterator<Item = (ClusterBaseInfoRow, ClusterStatsRead)>) -> Self {
        let (base_rows, reads) = rows.into_iter().unzip();
        Self {
            result: ClusterListQueryResult {
                mode: ClusterListMode::Base,
                base_rows,
                more_stats_rows: Vec::new(),
            },
            reads,
        }
    }

    fn push_base_row(&mut self, (row, read): (ClusterBaseInfoRow, ClusterStatsRead)) {
        self.result.base_rows.push(row);
        self.reads.push(read);
    }

    pub fn result(&self) -> &ClusterListQueryResult {
        &self.result
    }

    /// Rows in display order, empty in [`ClusterListMode::MoreStats`] mode.
    pub fn base_rows(&self) -> impl ExactSizeIterator<Item = (&ClusterBaseInfoRow, ClusterStatsRead)> {
        self.result.base_rows.iter().zip(self.reads.iter().copied())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterBrokerNameQueryResult {
    pub broker_names_by_cluster: BTreeMap<String, Vec<String>>,
    pub missing_clusters: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterSendMessageRtRow {
    pub cluster_name: String,
    pub broker_name: String,
    pub rt: f64,
    pub success_count: u64,
    pub fail_count: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClusterSendMessageRtResult {
    pub missing_clusters: Vec<String>,
    pub rows: Vec<ClusterSendMessageRtRow>,
}

pub struct ClusterService;

enum ClusterListTarget<'a> {
    Requested(Option<&'a CheetahString>),
    Scoped(&'a DoctorRequest),
}

trait ClusterListReads {
    async fn discovery(&self) -> CanonicalResult<ClusterInfo>;
    async fn runtime_stats(&self, address: CheetahString) -> ClientResult<KVTable>;
}

impl ClusterListReads for DefaultMQAdminExt {
    async fn discovery(&self) -> CanonicalResult<ClusterInfo> {
        self.examine_broker_cluster_info()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)
    }

    async fn runtime_stats(&self, address: CheetahString) -> ClientResult<KVTable> {
        self.fetch_broker_runtime_stats(address).await
    }
}

fn runtime_sample(result: ClientResult<KVTable>) -> CanonicalResult<Option<KVTable>> {
    match result {
        Ok(stats) => Ok(Some(stats)),
        // Only a Broker reply or a reply-body decode failure establishes that
        // the verified channel worked. Keep missing samples for those replies.
        Err(error)
            if crate::admin_transport::verified_tls_required()
                && errors::mutation_response_code(&error).is_none()
                && !error.is(&rocketmq_error::CORE_SERIALIZATION_FAILED) =>
        {
            // Keep the stable failure classification without endpoint or TLS details.
            Err(rocketmq_error::Error::new(error.descriptor()))
        }
        Err(_) => Ok(None),
    }
}

impl ClusterService {
    pub async fn query_cluster_list_by_request_with_credentials(
        request: ClusterListQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ClusterListQueryResult> {
        let builder = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime);
        let target = ClusterListTarget::Requested(request.cluster_name());
        Self::query_cluster_list(builder, request.mode(), target)
            .await
            .map(|snapshot| snapshot.result)
    }

    async fn query_cluster_list(
        builder: AdminBuilder,
        mode: ClusterListMode,
        target: ClusterListTarget<'_>,
    ) -> CanonicalResult<ClusterListSnapshot> {
        let mut admin = builder.build_and_start().await?;
        let result = Self::query_cluster_list_with_admin(&*admin, mode, target).await;
        admin.shutdown().await;
        result
    }

    async fn query_cluster_list_with_admin(
        admin: &impl ClusterListReads,
        mode: ClusterListMode,
        target: ClusterListTarget<'_>,
    ) -> CanonicalResult<ClusterListSnapshot> {
        let cluster_info = admin.discovery().await?;
        let cluster_names = match target {
            ClusterListTarget::Requested(name) => target_cluster_names(name, &cluster_info),
            ClusterListTarget::Scoped(scope) => {
                verify_cluster(scope, &cluster_info)?;
                BTreeSet::from([scope.cluster().to_owned()])
            }
        };

        let snapshot = match mode {
            ClusterListMode::Base => collect_cluster_base_rows(&cluster_names, admin, &cluster_info).await?,
            ClusterListMode::MoreStats => ClusterListSnapshot {
                result: ClusterListQueryResult {
                    mode,
                    base_rows: Vec::new(),
                    more_stats_rows: collect_cluster_more_stats_rows(&cluster_names, admin, &cluster_info).await?,
                },
                reads: Vec::new(),
            },
        };

        let result = snapshot.result();
        crate::client_adapter::security::record_aggregate_size(result.base_rows.len() + result.more_stats_rows.len());
        Ok(snapshot)
    }

    pub async fn query_cluster_broker_names_by_request_with_credentials(
        request: ClusterBrokerNameQueryRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ClusterBrokerNameQueryResult> {
        let mut admin = admin_builder_with_credentials(request.admin_builder(), credentials, client_runtime.clone())
            .build_and_start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let result = Self::query_cluster_broker_names_with_admin(&admin, &request).await;
        admin.shutdown().await;
        result
    }

    pub(crate) async fn query_cluster_broker_names_with_admin(
        admin: &DefaultMQAdminExt,
        request: &ClusterBrokerNameQueryRequest,
    ) -> CanonicalResult<ClusterBrokerNameQueryResult> {
        let cluster_info = admin
            .examine_broker_cluster_info()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        Ok(collect_cluster_broker_names(request.cluster_name(), &cluster_info))
    }

    pub async fn send_message_rt_by_request_with_credentials(
        request: ClusterSendMessageRtRequest,
        credentials: Option<crate::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_client_rust::ClientRuntime>,
    ) -> CanonicalResult<ClusterSendMessageRtResult> {
        let broker_names = Self::query_cluster_broker_names_by_request_with_credentials(
            request.broker_name_query_request(),
            credentials.clone(),
            client_runtime.clone(),
        )
        .await
        .map_err(crate::IntoCanonicalError::into_canonical_error)?;

        let instance_name = format!("PID_ClusterRTCommand_{}", current_millis());
        let mut client_config = ClientConfig::default();
        client_config.set_instance_name(instance_name.into());
        let mut builder = DefaultMQProducer::builder(client_runtime)
            .producer_group(current_millis().to_string())
            .client_config(super::producer::diagnostic_client_config(
                client_config,
                request.producer_namesrv_addr(),
            )?);
        if let Some(credentials) = credentials {
            builder = builder.rpc_hook(crate::client_adapter::security::rpc_hook_from_credentials(&credentials));
        }
        let mut producer = builder.build();

        let result = Self::send_message_rt_with_producer(&mut producer, &request, &broker_names).await;
        producer.shutdown().await;
        result
    }

    pub async fn send_message_rt_with_producer(
        producer: &mut DefaultMQProducer,
        request: &ClusterSendMessageRtRequest,
        broker_names: &ClusterBrokerNameQueryResult,
    ) -> CanonicalResult<ClusterSendMessageRtResult> {
        producer
            .start()
            .await
            .map_err(|error| errors::admin_response_failed_by("start_cluster_rt_producer", error))?;

        let mut rows = Vec::new();
        for (cluster_name, broker_names) in &broker_names.broker_names_by_cluster {
            for broker_name in broker_names {
                rows.push(send_cluster_rt_to_broker(producer, cluster_name, broker_name, request).await);
            }
        }

        Ok(ClusterSendMessageRtResult {
            missing_clusters: broker_names.missing_clusters.clone(),
            rows,
        })
    }
}

async fn send_cluster_rt_to_broker(
    producer: &mut DefaultMQProducer,
    cluster_name: &str,
    broker_name: &str,
    request: &ClusterSendMessageRtRequest,
) -> ClusterSendMessageRtRow {
    let msg_body = vec![b'a'; request.size() as usize];
    let msg = Message::builder()
        .topic(broker_name)
        .body_slice(&msg_body)
        .build_unchecked();
    let mut elapsed = 0;
    let mut success_count = 0;
    let mut fail_count = 0;

    for index in 0..request.amount() {
        let start = current_millis();
        match producer.send(msg.clone()).await {
            Ok(_) => {
                success_count += 1;
            }
            Err(_) => {
                fail_count += 1;
            }
        }
        let end = current_millis();
        if index != 0 {
            elapsed += end - start;
        }
    }

    let rt = if request.amount() > 1 {
        elapsed as f64 / (request.amount() - 1) as f64
    } else {
        elapsed as f64
    };

    ClusterSendMessageRtRow {
        cluster_name: cluster_name.to_string(),
        broker_name: broker_name.to_string(),
        rt,
        success_count,
        fail_count,
    }
}

fn collect_cluster_broker_names(
    cluster_name: Option<&CheetahString>,
    cluster_info: &ClusterInfo,
) -> ClusterBrokerNameQueryResult {
    let target_cluster_names = target_cluster_names(cluster_name, cluster_info);
    let Some(cluster_addr_table) = cluster_info.cluster_addr_table.as_ref() else {
        return ClusterBrokerNameQueryResult {
            broker_names_by_cluster: BTreeMap::new(),
            missing_clusters: target_cluster_names.into_iter().collect(),
        };
    };

    let mut broker_names_by_cluster = BTreeMap::new();
    let mut missing_clusters = Vec::new();
    for cluster_name in target_cluster_names {
        if let Some(broker_names) = cluster_addr_table.get(cluster_name.as_str()) {
            let mut broker_names: Vec<String> = broker_names.iter().map(ToString::to_string).collect();
            broker_names.sort();
            broker_names_by_cluster.insert(cluster_name, broker_names);
        } else {
            missing_clusters.push(cluster_name);
        }
    }

    ClusterBrokerNameQueryResult {
        broker_names_by_cluster,
        missing_clusters,
    }
}

fn target_cluster_names(cluster_name: Option<&CheetahString>, cluster_info: &ClusterInfo) -> BTreeSet<String> {
    if let Some(cluster_name) = cluster_name {
        let mut set = BTreeSet::new();
        set.insert(cluster_name.to_string());
        return set;
    }

    cluster_info
        .cluster_addr_table
        .as_ref()
        .map(|table| table.keys().map(ToString::to_string).collect())
        .unwrap_or_default()
}

async fn collect_cluster_more_stats_rows(
    cluster_names: &BTreeSet<String>,
    admin: &impl ClusterListReads,
    cluster_info: &ClusterInfo,
) -> CanonicalResult<Vec<ClusterMoreStatsRow>> {
    let Some(cluster_addr_table) = cluster_info.cluster_addr_table.as_ref() else {
        return Ok(Vec::new());
    };
    let Some(broker_addr_table) = cluster_info.broker_addr_table.as_ref() else {
        return Ok(Vec::new());
    };

    let mut rows = Vec::new();
    for cluster_name in cluster_names {
        let broker_names: BTreeSet<String> = match cluster_addr_table.get(cluster_name.as_str()) {
            Some(names) => names.iter().map(ToString::to_string).collect(),
            None => continue,
        };

        for broker_name in &broker_names {
            let Some(broker_data) = broker_addr_table.get(broker_name.as_str()) else {
                continue;
            };

            for addr in broker_data.broker_addrs().values() {
                let mut row = ClusterMoreStatsRow {
                    cluster_name: cluster_name.clone(),
                    broker_name: broker_name.clone(),
                    in_total_yesterday: 0,
                    out_total_yesterday: 0,
                    in_total_today: 0,
                    out_total_today: 0,
                };

                if let Some(kv_table) = runtime_sample(admin.runtime_stats(addr.clone()).await)? {
                    if let (Some(put_yest_morning), Some(put_today_morning), Some(put_today_now)) = (
                        get_kv_value(&kv_table, "msgPutTotalYesterdayMorning"),
                        get_kv_value(&kv_table, "msgPutTotalTodayMorning"),
                        get_kv_value(&kv_table, "msgPutTotalTodayNow"),
                    ) {
                        row.in_total_yesterday = put_today_morning - put_yest_morning;
                        row.in_total_today = put_today_now - put_today_morning;
                    }

                    if let (Some(get_yest_morning), Some(get_today_morning), Some(get_today_now)) = (
                        get_kv_value(&kv_table, "msgGetTotalYesterdayMorning"),
                        get_kv_value(&kv_table, "msgGetTotalTodayMorning"),
                        get_kv_value(&kv_table, "msgGetTotalTodayNow"),
                    ) {
                        row.out_total_yesterday = get_today_morning - get_yest_morning;
                        row.out_total_today = get_today_now - get_today_morning;
                    }
                }

                rows.push(row);
            }
        }
    }

    Ok(rows)
}

async fn collect_cluster_base_rows(
    cluster_names: &BTreeSet<String>,
    admin: &impl ClusterListReads,
    cluster_info: &ClusterInfo,
) -> CanonicalResult<ClusterListSnapshot> {
    let mut snapshot = ClusterListSnapshot::from_base_rows([]);
    let Some(cluster_addr_table) = cluster_info.cluster_addr_table.as_ref() else {
        return Ok(snapshot);
    };
    let Some(broker_addr_table) = cluster_info.broker_addr_table.as_ref() else {
        return Ok(snapshot);
    };

    for cluster_name in cluster_names {
        let broker_names: BTreeSet<String> = match cluster_addr_table.get(cluster_name.as_str()) {
            Some(names) => names.iter().map(ToString::to_string).collect(),
            None => continue,
        };

        for broker_name in &broker_names {
            let Some(broker_data) = broker_addr_table.get(broker_name.as_str()) else {
                continue;
            };

            for (broker_id, addr) in broker_data.broker_addrs() {
                snapshot.push_base_row(build_cluster_base_row(
                    cluster_name.clone(),
                    broker_name.clone(),
                    *broker_id,
                    addr.clone(),
                    runtime_sample(admin.runtime_stats(addr.clone()).await)?,
                ));
            }
        }
    }

    Ok(snapshot)
}

fn build_cluster_base_row(
    cluster_name: String,
    broker_name: String,
    broker_id: u64,
    broker_addr: CheetahString,
    kv_table: Option<KVTable>,
) -> (ClusterBaseInfoRow, ClusterStatsRead) {
    let mut in_tps: f64 = 0.0;
    let mut out_tps: f64 = 0.0;
    let mut version = String::new();
    let mut send_thread_pool_queue_size = String::new();
    let mut pull_thread_pool_queue_size = String::new();
    let mut ack_thread_pool_queue_size = String::from("N");
    let mut send_thread_pool_queue_head_wait_time_mills = String::new();
    let mut pull_thread_pool_queue_head_wait_time_mills = String::new();
    let mut ack_thread_pool_queue_head_wait_time_mills = String::from("N");
    let mut page_cache_lock_time_millis = String::new();
    let mut earliest_message_time_stamp = String::new();
    let mut commit_log_disk_ratio = String::new();
    let mut timer_read_behind: i64 = 0;
    let mut timer_offset_behind: i64 = 0;
    let mut timer_congest_num: i64 = 0;
    let mut timer_enqueue_tps: f32 = 0.0;
    let mut timer_dequeue_tps: f32 = 0.0;
    let mut broker_active = false;

    let read = if let Some(kv_table) = kv_table.as_ref() {
        broker_active = get_kv_str(kv_table, "brokerActive")
            .map(|value| value == "true")
            .unwrap_or(false);

        if let Some(put_tps) = get_kv_str(kv_table, "putTps") {
            if let Some(first) = put_tps.split_whitespace().next() {
                in_tps = first.parse::<f64>().unwrap_or(0.0);
            }
        }

        if let Some(get_transferred_tps) = get_kv_str(kv_table, "getTransferredTps") {
            if let Some(first) = get_transferred_tps.split_whitespace().next() {
                out_tps = first.parse::<f64>().unwrap_or(0.0);
            }
        }

        send_thread_pool_queue_size = get_kv_str(kv_table, "sendThreadPoolQueueSize")
            .unwrap_or_default()
            .to_string();
        pull_thread_pool_queue_size = get_kv_str(kv_table, "pullThreadPoolQueueSize")
            .unwrap_or_default()
            .to_string();
        ack_thread_pool_queue_size = get_kv_str(kv_table, "ackThreadPoolQueueSize")
            .unwrap_or("N")
            .to_string();

        send_thread_pool_queue_head_wait_time_mills = get_kv_str(kv_table, "sendThreadPoolQueueHeadWaitTimeMills")
            .unwrap_or_default()
            .to_string();
        pull_thread_pool_queue_head_wait_time_mills = get_kv_str(kv_table, "pullThreadPoolQueueHeadWaitTimeMills")
            .unwrap_or_default()
            .to_string();
        ack_thread_pool_queue_head_wait_time_mills = get_kv_str(kv_table, "ackThreadPoolQueueHeadWaitTimeMills")
            .unwrap_or("N")
            .to_string();

        page_cache_lock_time_millis = get_kv_str(kv_table, "pageCacheLockTimeMills")
            .unwrap_or_default()
            .to_string();
        earliest_message_time_stamp = get_kv_str(kv_table, "earliestMessageTimeStamp")
            .unwrap_or_default()
            .to_string();
        commit_log_disk_ratio = get_kv_str(kv_table, "commitLogDiskRatio")
            .unwrap_or_default()
            .to_string();

        timer_read_behind = parse_i64(kv_table, "timerReadBehind");
        timer_offset_behind = parse_i64(kv_table, "timerOffsetBehind");
        timer_congest_num = parse_i64(kv_table, "timerCongestNum");
        timer_enqueue_tps = parse_f32(kv_table, "timerEnqueueTps");
        timer_dequeue_tps = parse_f32(kv_table, "timerDequeueTps");

        version = get_kv_str(kv_table, "brokerVersionDesc")
            .unwrap_or_default()
            .to_string();
        ClusterStatsRead::Available
    } else {
        ClusterStatsRead::Missing
    };

    let mut hour: f64 = 0.0;
    let mut space: f64 = 0.0;

    if !earliest_message_time_stamp.is_empty() {
        if let Ok(ts) = earliest_message_time_stamp.parse::<u64>() {
            let mills = current_millis().saturating_sub(ts);
            hour = mills as f64 / 1000.0 / 60.0 / 60.0;
        }
    }

    if !commit_log_disk_ratio.is_empty() {
        space = commit_log_disk_ratio.parse::<f64>().unwrap_or(0.0);
    }

    let row = ClusterBaseInfoRow {
        cluster_name,
        broker_name,
        broker_id,
        broker_addr,
        version,
        in_tps: format!(
            "{:>9.2}({},{}ms)",
            in_tps, send_thread_pool_queue_size, send_thread_pool_queue_head_wait_time_mills
        ),
        out_tps: format!(
            "{:>9.2}({},{}ms|{},{}ms)",
            out_tps,
            pull_thread_pool_queue_size,
            pull_thread_pool_queue_head_wait_time_mills,
            ack_thread_pool_queue_size,
            ack_thread_pool_queue_head_wait_time_mills
        ),
        timer_progress: format!(
            "{}-{}({:.1}w, {:.1}, {:.1})",
            timer_read_behind,
            timer_offset_behind,
            timer_congest_num as f32 / 10000.0,
            timer_enqueue_tps,
            timer_dequeue_tps
        ),
        page_cache_lock_time_millis,
        hour: format!("{:.2}", hour),
        space: format!("{:.4}", space),
        broker_active,
    };
    (row, read)
}

fn parse_i64(kv_table: &KVTable, key: &str) -> i64 {
    get_kv_str(kv_table, key)
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0)
}

fn parse_f32(kv_table: &KVTable, key: &str) -> f32 {
    get_kv_str(kv_table, key)
        .and_then(|value| value.parse::<f32>().ok())
        .unwrap_or(0.0)
}

fn get_kv_str<'a>(kv_table: &'a KVTable, key: &str) -> Option<&'a str> {
    kv_table
        .table
        .get(&CheetahString::from(key))
        .map(|value| value.as_str())
}

fn get_kv_value(kv_table: &KVTable, key: &str) -> Option<i64> {
    kv_table
        .table
        .get(&CheetahString::from(key))
        .and_then(|value| value.parse::<i64>().ok())
}

fn trim_optional_string(value: Option<String>) -> Option<String> {
    value
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty())
}

fn builder_with_namesrv(namesrv_addr: Option<&str>) -> AdminBuilder {
    let builder = AdminBuilder::new();
    match namesrv_addr {
        Some(addr) => builder.namesrv_addr(addr),
        None => builder,
    }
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

#[test]
fn diagnostic_producer_binding_follows_discovery_without_changing_the_wire_request() {
    let legacy = ClusterSendMessageRtRequest::try_new(1, 32, None)
        .unwrap()
        .with_optional_namesrv_addr(Some("selected.example.test".into()));
    assert_eq!(legacy.producer_namesrv_addr(), None);
    let selected = legacy.clone().bind_producer_to_discovery();
    assert_eq!(
        serde_json::to_value(&selected).unwrap(),
        serde_json::to_value(&legacy).unwrap()
    );
    let updated = selected.with_optional_namesrv_addr(Some("changed.example.test".into()));
    assert_eq!(updated.producer_namesrv_addr(), Some("changed.example.test"));
    assert_eq!(
        updated.producer_namesrv_addr(),
        updated.broker_name_query_request().namesrv_addr()
    );
}
