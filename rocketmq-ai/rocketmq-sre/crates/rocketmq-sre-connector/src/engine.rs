// Copyright 2023 The RocketMQ Rust Authors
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

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use chrono::DateTime;
use chrono::Utc;
use rocketmq_runtime::ChildServiceContext;
use rocketmq_sre_contracts::ConnectorCapabilityState;
use rocketmq_sre_contracts::ConnectorSourceCapability;
use rocketmq_sre_contracts::EvidenceQuery;
use rocketmq_sre_contracts::EvidenceSnapshot;
use serde::Deserialize;
use serde::Serialize;
use subtle::ConstantTimeEq;
use tokio::sync::RwLock;

use crate::CapabilityManifest;
use crate::ConnectorAdmissionRejection;
use crate::ConnectorConfig;
use crate::ConnectorDecision;
use crate::ConnectorError;
use crate::ConnectorFailure;
use crate::EvidenceOperation;
use crate::MCP_BUSINESS_SCHEMA;
use crate::MCP_PROTOCOL_VERSION;
use crate::VerifiedCapability;
use crate::mcp::McpGateway;
use crate::sources::CancelSignal;
use crate::sources::InventoryUpload;
use crate::sources::SourceManager;
use crate::sources::bounded_future;

/// Request accepted by the protected evidence endpoint.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct EvidenceQueryRequest {
    pub query: EvidenceQuery,
    pub mcp_cluster: String,
    pub operation: EvidenceOperation,
}

/// Sanitized connector compatibility view.
#[derive(Clone, Debug, Serialize)]
pub struct ConnectorCapabilitiesView {
    pub schema_version: &'static str,
    pub ready: bool,
    pub mcp_protocol_version: &'static str,
    pub mcp_business_schema: &'static str,
    pub mutation_supported: bool,
    pub observed_at: Option<DateTime<Utc>>,
    pub clusters: BTreeMap<String, CapabilityManifest>,
    pub sources: Vec<ConnectorSourceCapability>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error_code: Option<&'static str>,
}

#[derive(Clone, Debug, Default)]
struct HandshakeState {
    ready: bool,
    observed_at: Option<DateTime<Utc>>,
    capabilities: BTreeMap<String, VerifiedCapability>,
    last_error_code: Option<ConnectorFailure>,
}

/// Coordinates verified MCP handshakes and canonical evidence conversion.
pub(crate) struct ConnectorEngine<G> {
    config: Arc<ConnectorConfig>,
    gateway: Arc<G>,
    sources: SourceManager<G>,
    handshake: RwLock<HandshakeState>,
    channel_ready: AtomicBool,
}

impl<G> ConnectorEngine<G>
where
    G: McpGateway,
{
    pub(crate) fn new(config: Arc<ConnectorConfig>, gateway: Arc<G>) -> Result<Self, ConnectorError> {
        let sources = SourceManager::new(config.clone(), gateway.clone())?;
        let channel_ready = config.control_plane.is_none();
        Ok(Self {
            config,
            gateway,
            sources,
            handshake: RwLock::new(HandshakeState::default()),
            channel_ready: AtomicBool::new(channel_ready),
        })
    }

    pub(crate) async fn initialize_sources(&self, context: ChildServiceContext) {
        self.sources.initialize(context).await;
    }

    pub(crate) fn authorize(&self, authorization_header: Option<&str>) -> Result<(), ConnectorAdmissionRejection> {
        let provided = authorization_header
            .and_then(|value| value.strip_prefix("Bearer "))
            .ok_or(ConnectorAdmissionRejection::UnauthorizedScope)?;
        let expected = self.config.internal_token();
        let matches = provided.len() == expected.len() && bool::from(provided.as_bytes().ct_eq(expected.as_bytes()));
        if !matches {
            return Err(ConnectorAdmissionRejection::UnauthorizedScope);
        }
        Ok(())
    }

    pub(crate) fn reverse_channel_enabled(&self) -> bool {
        self.config.control_plane.is_some()
    }

    pub(crate) async fn reconcile(&self) -> Result<ConnectorDecision<()>, ConnectorError> {
        match self.gateway.handshake().await {
            Ok(capabilities)
                if capabilities.len() == self.config.cluster_allowlist.len()
                    && capabilities
                        .keys()
                        .all(|cluster| self.config.cluster_allowlist.contains(cluster)) =>
            {
                for cluster in capabilities.keys() {
                    match self.gateway.ensure_cluster_active(cluster).await {
                        Ok(ConnectorDecision::Accepted(())) => {}
                        Ok(ConnectorDecision::Rejected(rejection)) => {
                            self.record_collection_block(rejection.failure()).await;
                            return Ok(ConnectorDecision::Rejected(rejection));
                        }
                        Err(error) => {
                            self.record_collection_block(error.failure()).await;
                            return Err(error);
                        }
                    }
                }
                *self.handshake.write().await = HandshakeState {
                    ready: true,
                    observed_at: Some(Utc::now()),
                    capabilities,
                    last_error_code: None,
                };
                Ok(ConnectorDecision::Accepted(()))
            }
            Ok(_) => {
                let rejection = ConnectorAdmissionRejection::CapabilityMismatch;
                self.record_error(rejection.failure()).await;
                Ok(ConnectorDecision::Rejected(rejection))
            }
            Err(error) => {
                self.record_error(error.failure()).await;
                Err(error)
            }
        }
    }

    async fn record_error(&self, code: ConnectorFailure) {
        let mut state = self.handshake.write().await;
        state.ready = false;
        state.last_error_code = Some(code);
    }

    async fn record_collection_block(&self, code: ConnectorFailure) {
        let mut state = self.handshake.write().await;
        state.ready = false;
        state.capabilities.clear();
        state.last_error_code = Some(code);
    }

    pub(crate) async fn is_ready(&self) -> bool {
        self.handshake.read().await.ready && self.channel_ready.load(Ordering::Acquire)
    }

    async fn is_mcp_ready(&self) -> bool {
        self.handshake.read().await.ready
    }

    pub(crate) fn set_channel_ready(&self, ready: bool) {
        self.channel_ready.store(ready, Ordering::Release);
    }

    pub(crate) async fn capabilities(&self) -> ConnectorCapabilitiesView {
        let state = self.handshake.read().await;
        let source_capability = self.sources.capabilities().await;
        ConnectorCapabilitiesView {
            schema_version: "rocketmq-sre.connector-capabilities.v1",
            ready: state.ready && self.channel_ready.load(Ordering::Acquire),
            mcp_protocol_version: MCP_PROTOCOL_VERSION,
            mcp_business_schema: MCP_BUSINESS_SCHEMA,
            mutation_supported: false,
            observed_at: state.observed_at,
            clusters: state
                .capabilities
                .iter()
                .map(|(cluster, capability)| (cluster.clone(), capability.manifest.clone()))
                .collect(),
            sources: source_capability.sources,
            last_error_code: state.last_error_code.map(ConnectorFailure::as_str),
        }
    }

    pub(crate) async fn sources_capability(&self) -> ConnectorCapabilityState {
        self.sources.capabilities().await
    }

    pub(crate) async fn evidence(
        &self,
        request: EvidenceQueryRequest,
        subject: &str,
    ) -> Result<ConnectorDecision<EvidenceSnapshot>, ConnectorError> {
        if let Err(rejection) = self.validate_request(&request) {
            return Ok(ConnectorDecision::Rejected(rejection));
        }
        let deadline = Utc::now()
            + chrono::Duration::from_std(self.config.request_timeout).unwrap_or_else(|_| chrono::Duration::seconds(15));
        self.collect(
            request.query,
            &request.mcp_cluster,
            subject,
            Some(&request.operation),
            deadline,
            &CancelSignal::default(),
        )
        .await
    }

    pub(crate) async fn collect_contract_query(
        &self,
        query: EvidenceQuery,
        subject: &str,
        deadline: DateTime<Utc>,
        cancel: &CancelSignal,
    ) -> Result<ConnectorDecision<EvidenceSnapshot>, ConnectorError> {
        let external_cluster = self
            .config
            .cluster_ids
            .iter()
            .find_map(|(cluster, id)| (*id == query.cluster_id).then_some(cluster.clone()))
            .ok_or(ConnectorAdmissionRejection::ClusterNotAllowed);
        let external_cluster = match external_cluster {
            Ok(cluster) => cluster,
            Err(rejection) => return Ok(ConnectorDecision::Rejected(rejection)),
        };
        if let Err(rejection) = self.validate_query_boundary(&query, &external_cluster) {
            return Ok(ConnectorDecision::Rejected(rejection));
        }
        self.collect(query, &external_cluster, subject, None, deadline, cancel)
            .await
    }

    pub(crate) async fn inventory(
        &self,
        cluster_id: rocketmq_sre_contracts::ClusterId,
        subject: &str,
        deadline: DateTime<Utc>,
        cancel: &CancelSignal,
    ) -> Result<ConnectorDecision<InventoryUpload>, ConnectorError> {
        let external_cluster = self
            .config
            .cluster_ids
            .iter()
            .find_map(|(cluster, id)| (*id == cluster_id).then_some(cluster.as_str()))
            .ok_or(ConnectorAdmissionRejection::ClusterNotAllowed);
        let external_cluster = match external_cluster {
            Ok(cluster) => cluster,
            Err(rejection) => return Ok(ConnectorDecision::Rejected(rejection)),
        };
        if !bounded_future(deadline, cancel, async { Ok(self.is_mcp_ready().await) }).await? {
            match bounded_future(deadline, cancel, Box::pin(self.reconcile())).await? {
                ConnectorDecision::Accepted(()) => {}
                ConnectorDecision::Rejected(rejection) => {
                    return Ok(ConnectorDecision::Rejected(rejection));
                }
            }
        }
        match bounded_future(deadline, cancel, self.gateway.ensure_cluster_active(external_cluster)).await {
            Ok(ConnectorDecision::Accepted(())) => {}
            Ok(ConnectorDecision::Rejected(rejection)) => {
                self.record_collection_block(rejection.failure()).await;
                return Ok(ConnectorDecision::Rejected(rejection));
            }
            Err(error) => {
                self.record_collection_block(error.failure()).await;
                return Err(error);
            }
        }
        self.sources
            // Admitted reads observe the same budget and settle their audit on
            // timeout/cancel; do not drop the whole collect future around them.
            .inventory(cluster_id, external_cluster, subject, deadline, cancel)
            .await
    }

    async fn collect(
        &self,
        query: EvidenceQuery,
        external_cluster: &str,
        subject: &str,
        operation: Option<&EvidenceOperation>,
        deadline: DateTime<Utc>,
        cancel: &CancelSignal,
    ) -> Result<ConnectorDecision<EvidenceSnapshot>, ConnectorError> {
        let requires_mcp = match query.source.as_str() {
            "runtime" | "runtime-diagnostics" => {
                !matches!(query.resource.as_str(), "proxy/diagnostics" | "remoting/diagnostics")
            }
            "rocketmq-mcp" | "mcp" | "rocketmq_mcp" | "topology" => true,
            _ => false,
        };
        if requires_mcp && !self.is_mcp_ready().await {
            match self
                .reconcile()
                .await
                .map_err(|error| error.with_correlation_id(query.correlation_id))?
            {
                ConnectorDecision::Accepted(()) => {}
                ConnectorDecision::Rejected(rejection) => {
                    return Ok(ConnectorDecision::Rejected(rejection));
                }
            }
        }
        match self.gateway.ensure_cluster_active(external_cluster).await {
            Ok(ConnectorDecision::Accepted(())) => {}
            Ok(ConnectorDecision::Rejected(rejection)) => {
                self.record_collection_block(rejection.failure()).await;
                return Ok(ConnectorDecision::Rejected(rejection));
            }
            Err(error) => {
                self.record_collection_block(error.failure()).await;
                return Err(error.with_correlation_id(query.correlation_id));
            }
        }
        self.sources
            .query(query, external_cluster, subject, operation, deadline, cancel)
            .await
    }

    fn validate_request(&self, request: &EvidenceQueryRequest) -> Result<(), ConnectorAdmissionRejection> {
        if request.query.tenant_id != self.config.tenant_id {
            return Err(ConnectorAdmissionRejection::TenantMismatch);
        }
        let configured_cluster_id = self
            .config
            .cluster_ids
            .get(&request.mcp_cluster)
            .copied()
            .ok_or(ConnectorAdmissionRejection::ClusterNotAllowed)?;
        if configured_cluster_id != request.query.cluster_id {
            return Err(ConnectorAdmissionRejection::ClusterNotAllowed);
        }
        if !self.config.cluster_allowlist.contains(&request.mcp_cluster) {
            return Err(ConnectorAdmissionRejection::ClusterNotAllowed);
        }
        if matches!(request.query.source.as_str(), "rocketmq-mcp" | "mcp" | "rocketmq_mcp") {
            request
                .operation
                .validate()
                .map_err(|_| ConnectorAdmissionRejection::InvalidEvidenceQuery)?;
        }
        if matches!(request.query.source.as_str(), "rocketmq-mcp" | "mcp" | "rocketmq_mcp")
            && request.query.resource != request.operation.resource()
        {
            return Err(ConnectorAdmissionRejection::InvalidEvidenceQuery);
        }
        if request.query.time_range.start > request.query.time_range.end {
            return Err(ConnectorAdmissionRejection::InvalidEvidenceQuery);
        }
        Ok(())
    }

    fn validate_query_boundary(
        &self,
        query: &EvidenceQuery,
        external_cluster: &str,
    ) -> Result<(), ConnectorAdmissionRejection> {
        if query.tenant_id != self.config.tenant_id {
            return Err(ConnectorAdmissionRejection::TenantMismatch);
        }
        if self.config.cluster_ids.get(external_cluster) != Some(&query.cluster_id)
            || !self.config.cluster_allowlist.contains(external_cluster)
        {
            return Err(ConnectorAdmissionRejection::ClusterNotAllowed);
        }
        Ok(())
    }

    pub(crate) async fn close(&self) {
        self.sources.shutdown().await;
        self.gateway.close().await;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::path::PathBuf;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use chrono::TimeZone;
    use rocketmq_sre_contracts::ClusterId;
    use rocketmq_sre_contracts::CorrelationId;
    use rocketmq_sre_contracts::CoverageStatus;
    use rocketmq_sre_contracts::EvidenceContent;
    use rocketmq_sre_contracts::QueryId;
    use rocketmq_sre_contracts::TenantId;
    use rocketmq_sre_contracts::TimeRange;
    use serde_json::json;
    use url::Url;

    use super::*;
    use crate::WireEvidenceEnvelope;
    use crate::config::ConnectorAuth;
    use crate::config::SecretValue;

    struct FakeGateway {
        capability: VerifiedCapability,
        wire: WireEvidenceEnvelope,
        active: AtomicBool,
        query_count: AtomicUsize,
        pending_handshake: AtomicBool,
        handshake_entered: tokio::sync::Notify,
    }

    impl McpGateway for FakeGateway {
        async fn handshake(&self) -> Result<BTreeMap<String, VerifiedCapability>, ConnectorError> {
            if self.pending_handshake.load(Ordering::SeqCst) {
                self.handshake_entered.notify_one();
                return std::future::pending().await;
            }
            Ok(BTreeMap::from([("local".to_owned(), self.capability.clone())]))
        }

        async fn query(
            &self,
            _cluster: &str,
            _operation: &EvidenceOperation,
        ) -> Result<WireEvidenceEnvelope, ConnectorError> {
            self.query_count.fetch_add(1, Ordering::SeqCst);
            Ok(self.wire.clone())
        }

        async fn ensure_cluster_active(&self, _cluster: &str) -> Result<ConnectorDecision<()>, ConnectorError> {
            if self.active.load(Ordering::SeqCst) {
                Ok(ConnectorDecision::Accepted(()))
            } else {
                Ok(ConnectorDecision::Rejected(
                    ConnectorAdmissionRejection::ClusterNotAllowed,
                ))
            }
        }

        async fn close(&self) {}
    }

    fn config(tenant_id: rocketmq_sre_contracts::TenantId, cluster_id: ClusterId) -> Arc<ConnectorConfig> {
        Arc::new(ConnectorConfig {
            bind_addr: "127.0.0.1:8091".parse().expect("socket"),
            mcp_url: Url::parse("http://127.0.0.1:8089/mcp").expect("URL"),
            mcp_ca_path: Some(PathBuf::from("ca.pem")),
            mcp_ca_pem: Vec::new(),
            auth: ConnectorAuth::DevelopmentToken {
                token_env: "TEST_MCP_TOKEN".to_owned(),
                token: SecretValue::new("mcp-token".to_owned()),
            },
            tenant_id,
            cluster_allowlist: BTreeSet::from(["local".to_owned()]),
            cluster_ids: BTreeMap::from([("local".to_owned(), cluster_id)]),
            request_timeout: Duration::from_secs(1),
            handshake_interval: Duration::from_secs(1),
            shutdown_timeout: Duration::from_secs(1),
            max_concurrency: 1,
            max_response_bytes: 4096,
            expected_tool_surface_digest: None,
            prometheus_url: None,
            send_latency_policies: Vec::new(),
            namesrv_routes: std::collections::BTreeMap::new(),
            alertmanager_url: None,
            loki_url: None,
            tempo_url: None,
            admin_source: None,
            kubernetes_source: None,
            runtime_diagnostics_source: None,
            source_limits: crate::config::test_source_limits(1, 4096),
            internal_token_env: "TEST_INTERNAL_TOKEN".to_owned(),
            internal_token: SecretValue::new("internal-token".to_owned()),
            control_plane: None,
        })
    }

    fn gateway() -> Arc<FakeGateway> {
        let observed_at = Utc.with_ymd_and_hms(2026, 7, 26, 8, 0, 0).single().expect("time");
        Arc::new(FakeGateway {
            capability: VerifiedCapability {
                manifest: CapabilityManifest {
                    mcp_protocol_version: MCP_PROTOCOL_VERSION.to_owned(),
                    business_schema_version: MCP_BUSINESS_SCHEMA.to_owned(),
                    server_version: "1.0.0".to_owned(),
                    cluster: "local".to_owned(),
                    tools: Vec::new(),
                    resources: Vec::new(),
                    tool_surface_digest: format!("sha256:{}", "0".repeat(64)),
                    mutation_supported: false,
                },
                observed_at,
            },
            wire: crate::WireEvidenceEnvelope {
                schema_version: MCP_BUSINESS_SCHEMA.to_owned(),
                request_id: "request-1".to_owned(),
                cluster: "local".to_owned(),
                observed_at,
                freshness_ms: 1_500,
                cache_status: "miss".to_owned(),
                partial: true,
                warnings: vec!["bounded".to_owned()],
                data: json!({"consumer_group": "billing", "topic": "orders", "total_lag": 42}),
            },
            active: AtomicBool::new(true),
            query_count: AtomicUsize::new(0),
            pending_handshake: AtomicBool::new(false),
            handshake_entered: tokio::sync::Notify::new(),
        })
    }

    fn lag_query(tenant_id: TenantId, cluster_id: ClusterId, resource: &str) -> EvidenceQuery {
        let at = Utc::now();
        EvidenceQuery {
            query_id: QueryId::new(),
            correlation_id: CorrelationId::new(),
            tenant_id,
            cluster_id,
            source: "rocketmq-mcp".to_owned(),
            resource: resource.to_owned(),
            time_range: TimeRange::new(at, at).unwrap(),
        }
    }

    #[tokio::test]
    async fn consumer_lag_reads_exact_pairs_and_never_shares_rate_history() {
        struct LagGateway(Arc<FakeGateway>);

        impl McpGateway for LagGateway {
            async fn handshake(&self) -> Result<BTreeMap<String, VerifiedCapability>, ConnectorError> {
                self.0.handshake().await
            }

            async fn query(
                &self,
                cluster: &str,
                operation: &EvidenceOperation,
            ) -> Result<WireEvidenceEnvelope, ConnectorError> {
                let index = self.0.query_count.fetch_add(1, Ordering::SeqCst);
                let (group, observed_ms) =
                    [("billing", 0), ("billing", 2000), ("search", 5000), ("billing", 2500)][index];
                assert_eq!(cluster, "local");
                assert_eq!(
                    operation,
                    &EvidenceOperation::ConsumerLag {
                        consumer_group: group.to_owned(),
                        topic: "orders".to_owned(),
                        limit: Some(200),
                        cursor: None,
                    }
                );
                let mut wire = self.0.wire.clone();
                wire.observed_at += chrono::Duration::milliseconds(observed_ms);
                wire.partial = false;
                wire.warnings.clear();
                wire.data = json!({
                    "consumer_group": if index == 0 { "search" } else { group },
                    "topic": "orders", "total_lag": 42, "consume_tps": 12.5,
                    "items": [{"lag": 42}], "total_count": 1, "has_more": false,
                });
                Ok(wire)
            }

            async fn close(&self) {}
        }

        let tenant_id = TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        let engine =
            ConnectorEngine::new(config(tenant_id, cluster_id), Arc::new(LagGateway(gateway.clone()))).unwrap();
        let cancel = CancelSignal::default();
        let deadline = Utc::now() + chrono::Duration::seconds(4);
        let billing = lag_query(tenant_id, cluster_id, "consumer-lag/billing/orders");
        let mismatch = engine
            .collect_contract_query(billing.clone(), "operator", deadline, &cancel)
            .await;
        assert!(matches!(mismatch, Err(error) if error.failure() == ConnectorFailure::CapabilityMismatch));

        let search = EvidenceQuery {
            resource: "consumer-lag/search/orders".to_owned(),
            ..billing.clone()
        };
        let later = billing.time_range.end + chrono::Duration::milliseconds(500);
        let too_close = EvidenceQuery {
            time_range: TimeRange::new(later, later).unwrap(),
            ..billing.clone()
        };
        for query in [billing, search, too_close] {
            let resource = query.resource.clone();
            let result = engine
                .collect_contract_query(query, "operator", deadline, &cancel)
                .await;
            let snapshot = accepted_evidence(result.unwrap());
            assert_eq!(snapshot.resource, resource);
            assert_eq!(snapshot.coverage, CoverageStatus::Partial);
            assert!(snapshot.partial);
            assert_eq!(snapshot.warnings, ["consumer_lag_rate_history_unavailable"]);
            let EvidenceContent::Inline(content) = snapshot.content else {
                panic!("expected inline lag projection");
            };
            assert!(content.get("lag_slope_per_min").is_none());
            assert!(content.get("produce_rate_per_sec").is_none());
        }
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn consumer_lag_missing_ambiguous_or_unauthorized_target_never_dispatches() {
        let tenant_id = TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway.clone()).unwrap();
        let cancel = CancelSignal::default();
        let deadline = Utc::now() + chrono::Duration::seconds(4);
        for resource in [
            "consumer-lag/orders",
            "consumer-lag//orders",
            "consumer-lag/billing,search/orders",
            "consumer-lag/billing/orders/extra",
        ] {
            let query = lag_query(tenant_id, cluster_id, resource);
            let result = engine
                .collect_contract_query(query, "operator", deadline, &cancel)
                .await;
            let snapshot = accepted_evidence(result.unwrap());
            assert_eq!(snapshot.coverage, CoverageStatus::NotProductionVerified);
            assert!(snapshot.partial);
        }
        let resource = "consumer-lag/billing/orders";
        for (tenant, cluster, subject, denial) in [
            (
                TenantId::new(),
                cluster_id,
                "operator",
                ConnectorAdmissionRejection::TenantMismatch,
            ),
            (
                tenant_id,
                ClusterId::new(),
                "operator",
                ConnectorAdmissionRejection::ClusterNotAllowed,
            ),
            (
                tenant_id,
                cluster_id,
                " ",
                ConnectorAdmissionRejection::UnauthorizedScope,
            ),
        ] {
            let query = lag_query(tenant, cluster, resource);
            let result = engine.collect_contract_query(query, subject, deadline, &cancel).await;
            assert!(matches!(result, Ok(ConnectorDecision::Rejected(reason)) if reason == denial));
        }
        for (group, resource) in [
            ("search", "consumer-groups/billing/lag/orders"),
            ("billing/extra", "consumer-groups/billing/extra/lag/orders"),
        ] {
            let request = EvidenceQueryRequest {
                query: lag_query(tenant_id, cluster_id, resource),
                mcp_cluster: "local".to_owned(),
                operation: EvidenceOperation::ConsumerLag {
                    consumer_group: group.to_owned(),
                    topic: "orders".to_owned(),
                    limit: None,
                    cursor: None,
                },
            };
            assert!(matches!(
                engine.evidence(request, "operator").await,
                Ok(ConnectorDecision::Rejected(
                    ConnectorAdmissionRejection::InvalidEvidenceQuery
                ))
            ));
        }
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn mock_gateway_becomes_ready_and_emits_canonical_evidence() {
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway.clone()).expect("engine");
        let at = Utc.with_ymd_and_hms(2026, 7, 26, 7, 55, 0).single().expect("time");
        let request = EvidenceQueryRequest {
            query: EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id,
                cluster_id,
                source: "rocketmq-mcp".to_owned(),
                resource: "consumer-groups/billing/lag/orders".to_owned(),
                time_range: TimeRange::new(at, at).expect("range"),
            },
            mcp_cluster: "local".to_owned(),
            operation: EvidenceOperation::ConsumerLag {
                topic: "orders".to_owned(),
                consumer_group: "billing".to_owned(),
                limit: Some(50),
                cursor: None,
            },
        };

        let evidence = accepted_evidence(
            engine
                .evidence(request.clone(), "test-subject")
                .await
                .expect("evidence"),
        );
        let cached = accepted_evidence(engine.evidence(request, "test-subject").await.expect("cached evidence"));
        assert!(engine.is_ready().await);
        assert_eq!(evidence.freshness_seconds, 2);
        assert!(evidence.partial);
        assert_eq!(evidence.coverage, CoverageStatus::Partial);
        evidence.verify_content_hash().expect("content hash");
        cached.verify_content_hash().expect("cached content hash");
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn tenant_and_internal_token_mismatches_fail_closed() {
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway()).expect("engine");
        assert!(engine.authorize(Some("Bearer internal-token")).is_ok());
        assert_eq!(
            engine
                .authorize(Some("Bearer different-token"))
                .expect_err("wrong token"),
            ConnectorAdmissionRejection::UnauthorizedScope
        );

        let at = Utc::now();
        let mut request = EvidenceQueryRequest {
            query: EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id: rocketmq_sre_contracts::TenantId::new(),
                cluster_id,
                source: "rocketmq-mcp".to_owned(),
                resource: "cluster/overview".to_owned(),
                time_range: TimeRange::new(at, at).expect("range"),
            },
            mcp_cluster: "local".to_owned(),
            operation: EvidenceOperation::ClusterOverview,
        };
        assert!(matches!(
            engine
                .evidence(request.clone(), "test-subject")
                .await
                .expect("admission outcome"),
            ConnectorDecision::Rejected(ConnectorAdmissionRejection::TenantMismatch)
        ));
        request.query.tenant_id = tenant_id;
        assert!(matches!(
            engine.evidence(request, " ").await.expect("source admission outcome"),
            ConnectorDecision::Rejected(ConnectorAdmissionRejection::UnauthorizedScope)
        ));
    }

    #[tokio::test]
    async fn offboarded_cluster_clears_readiness_and_blocks_new_collection() {
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway.clone()).expect("engine");
        let at = Utc::now();
        let request = EvidenceQueryRequest {
            query: EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id,
                cluster_id,
                source: "rocketmq-mcp".to_owned(),
                resource: "cluster/overview".to_owned(),
                time_range: TimeRange::new(at, at).expect("range"),
            },
            mcp_cluster: "local".to_owned(),
            operation: EvidenceOperation::ClusterOverview,
        };

        accepted_evidence(
            engine
                .evidence(request.clone(), "test-subject")
                .await
                .expect("active cluster should collect"),
        );
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 1);

        gateway.active.store(false, Ordering::SeqCst);
        assert!(matches!(
            engine
                .evidence(request, "test-subject")
                .await
                .expect("admission outcome"),
            ConnectorDecision::Rejected(ConnectorAdmissionRejection::ClusterNotAllowed)
        ));
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 1);
        assert!(!engine.is_ready().await);
        assert!(engine.capabilities().await.clusters.is_empty());
    }

    #[tokio::test]
    async fn protected_component_reads_run_without_mcp_and_still_check_cluster_admission() {
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        gateway.pending_handshake.store(true, Ordering::SeqCst);
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway.clone()).unwrap();
        let at = Utc::now();
        for (source, resource) in [
            ("runtime", "proxy/diagnostics"),
            ("runtime-diagnostics", "remoting/diagnostics"),
        ] {
            let query = EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id,
                cluster_id,
                source: source.into(),
                resource: resource.into(),
                time_range: TimeRange::new(at, at).unwrap(),
            };
            let cancel = CancelSignal::default();
            let read = |q| engine.collect_contract_query(q, "reader", at + chrono::Duration::seconds(2), &cancel);
            gateway.active.store(true, Ordering::SeqCst);
            let result = tokio::select! {
                result=read(query.clone())=>result.unwrap(),
                _=gateway.handshake_entered.notified()=>panic!("direct component read tried to negotiate MCP"),
            };
            assert_eq!(accepted_evidence(result).coverage, CoverageStatus::Missing);
            gateway.active.store(false, Ordering::SeqCst);
            assert!(matches!(
                read(query).await.unwrap(),
                ConnectorDecision::Rejected(ConnectorAdmissionRejection::ClusterNotAllowed)
            ));
        }
        assert!(!engine.is_mcp_ready().await);
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn unavailable_optional_source_returns_explicit_missing_evidence() {
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway()).expect("engine");
        let at = Utc::now();
        let request = EvidenceQueryRequest {
            query: EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id,
                cluster_id,
                source: "prometheus".to_owned(),
                resource: "metrics/rocketmq_broker_up".to_owned(),
                time_range: TimeRange::new(at, at).expect("range"),
            },
            mcp_cluster: "local".to_owned(),
            operation: EvidenceOperation::ClusterOverview,
        };

        let evidence = accepted_evidence(
            engine
                .evidence(request, "test-subject")
                .await
                .expect("missing evidence"),
        );
        assert!(evidence.partial);
        assert_eq!(evidence.coverage, CoverageStatus::Missing);
        assert_eq!(
            evidence.content,
            rocketmq_sre_contracts::EvidenceContent::Inline(serde_json::json!({
                "status": "missing",
                "source": "prometheus",
                "error_code": "source_unavailable"
            }))
        );
    }

    fn accepted_evidence(outcome: ConnectorDecision<EvidenceSnapshot>) -> EvidenceSnapshot {
        match outcome {
            ConnectorDecision::Accepted(snapshot) => snapshot,
            ConnectorDecision::Rejected(rejection) => {
                panic!("expected evidence admission, got {rejection:?}");
            }
        }
    }

    #[tokio::test]
    async fn inventory_uses_callers_deadline_before_readiness_or_source_dispatch() {
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        gateway.pending_handshake.store(true, Ordering::SeqCst);
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway.clone()).unwrap();
        let error = engine
            .inventory(
                cluster_id,
                "operator",
                Utc::now() - chrono::Duration::seconds(1),
                &CancelSignal::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(error.failure(), ConnectorFailure::DeadlineExceeded);
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn inventory_parent_cancel_ends_pending_readiness_without_dispatching_inventory() {
        let context = rocketmq_runtime::RuntimeContext::from_current("inventory-owner-test");
        let tenant_id = rocketmq_sre_contracts::TenantId::new();
        let cluster_id = ClusterId::new();
        let gateway = gateway();
        gateway.pending_handshake.store(true, Ordering::SeqCst);
        let engine = ConnectorEngine::new(config(tenant_id, cluster_id), gateway.clone()).unwrap();
        let cancel = CancelSignal::for_owner(context.root_group());
        let read = engine.inventory(
            cluster_id,
            "operator",
            Utc::now() + chrono::Duration::seconds(1),
            &cancel,
        );
        let (result, ()) = tokio::join!(read, async {
            gateway.handshake_entered.notified().await;
            context.root_group().cancel();
        });
        assert_eq!(result.unwrap_err().failure(), ConnectorFailure::QueryCancelled);
        assert_eq!(gateway.query_count.load(Ordering::SeqCst), 0);
        assert!(!engine.is_ready().await);
        assert!(context.shutdown_tasks(Duration::from_secs(1)).await.is_healthy());
    }
}
