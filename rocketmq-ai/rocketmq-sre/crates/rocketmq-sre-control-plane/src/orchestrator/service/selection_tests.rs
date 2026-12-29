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

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use chrono::Utc;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::ConnectorCapabilityState;
use rocketmq_sre_contracts::ConnectorRegister;
use rocketmq_sre_contracts::ConnectorSessionId;
use rocketmq_sre_contracts::ConnectorSourceCapability;
use rocketmq_sre_contracts::ConnectorSourceStatus;
use rocketmq_sre_contracts::EvidenceContent;
use rocketmq_sre_contracts::EvidenceSnapshot;
use rocketmq_sre_contracts::TenantId;
use rocketmq_sre_contracts::current_evidence_schema;
use rocketmq_sre_model_gateway::AsyncModelTransport;
use rocketmq_sre_model_gateway::ProviderError;
use rocketmq_sre_model_gateway::ProviderOperationalFailure;
use rocketmq_sre_model_gateway::TransportFuture;
use rocketmq_sre_model_gateway::TransportRequest;
use rocketmq_sre_model_gateway::builtin_provider_profiles;
use uuid::Uuid;

use super::*;

mod evidence;
use crate::ControlPlaneFailure;
use crate::PostgresRepository;
use crate::connector_channel::ConnectorPrincipal;
use crate::connector_channel::channel_schema;
use crate::evidence::EvidenceBlobStore;
use crate::observability::SreMetrics;
use crate::workflow::WorkflowEventBus;

#[derive(Default)]
struct CountingTransport(AtomicUsize);

impl AsyncModelTransport for CountingTransport {
    fn invoke(&self, _: TransportRequest) -> TransportFuture<'_> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Err(ProviderError::from_operational_failure(ProviderOperationalFailure::ServiceUnavailable).into())
        })
    }
}

async fn register_connector(
    repo: &PostgresRepository,
    tenant: TenantId,
    cluster: ClusterId,
) -> PostgresConnectorChannelService {
    sqlx::query(
        "INSERT INTO clusters (id, tenant_id, external_cluster_key, environment, region,
            rocketmq_version, deployment_mode, owner_name, requested_access_profile,
            effective_access_profile, onboarding_state)
         VALUES ($1, $2, $3, 'test', 'local', 'test', 'test', 'selection',
                 'read_only', 'read_only', 'ready_read_only')",
    )
    .bind(cluster.as_uuid())
    .bind(tenant.to_string())
    .bind(format!("selection-{cluster}"))
    .execute(&repo.pool)
    .await
    .unwrap();

    let principal = ConnectorPrincipal {
        subject: format!("selection-{cluster}"),
        issuer: "selection-fixture".into(),
    };
    sqlx::query("INSERT INTO connector_identities (id, cluster_id, subject, issuer) VALUES ($1, $2, $3, $4)")
        .bind(Uuid::new_v4())
        .bind(cluster.as_uuid())
        .bind(&principal.subject)
        .bind(&principal.issuer)
        .execute(&repo.pool)
        .await
        .unwrap();
    let channel = PostgresConnectorChannelService::postgres(repo.clone(), "selection-fixture").unwrap();
    let registration = ConnectorRegister {
        schema: channel_schema(),
        session_id: ConnectorSessionId::new(),
        tenant_id: tenant,
        cluster_id: cluster,
        subject: principal.subject.clone(),
        capability: ConnectorCapabilityState {
            mutation_supported: false,
            sources: vec![ConnectorSourceCapability {
                source: "rocketmq-mcp".into(),
                schema_major: 1,
                status: ConnectorSourceStatus::Queryable,
                max_rows: 100,
                max_bytes: 65_536,
                max_time_range_seconds: 3_600,
                last_success_at: None,
                freshness_seconds: Some(15),
            }],
        },
        observed_at: Utc::now(),
    };
    assert!(channel.register(&principal, &registration).await.unwrap().accepted);
    channel
}

struct Fixture {
    repo: PostgresRepository,
    auth: AuthContext,
    cluster: ClusterId,
    service: OrchestratorService,
    transport: Arc<CountingTransport>,
    metrics: Arc<SreMetrics>,
}

impl Fixture {
    async fn new() -> Self {
        let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
        let repo = PostgresRepository::connect(&url, 4).await.unwrap();
        let cluster = ClusterId::new();
        let auth = AuthContext {
            tenant_id: TenantId::new(),
            subject: "selection-test".into(),
            clusters: [cluster].into(),
            roles: ["operator".to_owned(), "model-governance".to_owned()].into(),
        };
        let channel = register_connector(&repo, auth.tenant_id, cluster).await;
        let mut profile = builtin_provider_profiles()
            .into_iter()
            .find(|p| p.id == "deepseek")
            .unwrap();
        profile.id = format!("selection-{}", Uuid::new_v4());
        profile.credential_ref = None;
        let transport = Arc::new(CountingTransport::default());
        let gateway = ModelGatewayService::for_tests(repo.clone(), vec![profile.clone()], transport.clone());
        gateway
            .certify_profile_for_tests(&auth, &profile.id, CorrelationId::new())
            .await
            .unwrap();
        let metrics = Arc::new(SreMetrics::new());
        let workflow = WorkflowService::new(repo.clone(), WorkflowEventBus::new(16));
        let store = EvidenceService::new(repo.clone(), EvidenceBlobStore::in_memory(65_536));
        let service = OrchestratorService::new(workflow, store, SreObservability::new(metrics.clone()))
            .unwrap()
            .with_connector_channel(channel)
            .with_model_gateway(gateway);
        Self {
            repo,
            auth,
            cluster,
            service,
            transport,
            metrics,
        }
    }

    async fn seed_incident(&self, status: &str, symptom: &str, title: &str, resource: &str) -> IncidentId {
        let repo = &self.repo;
        let auth = &self.auth;
        let cluster = self.cluster;
        let id = IncidentId::new();
        sqlx::query(
            "INSERT INTO sre_incidents (id, tenant_id, cluster_id, title, resource, symptom_family,
                fingerprint, status, created_by_subject, created_at, updated_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'selection', NOW(), NOW())",
        )
        .bind(id.as_uuid())
        .bind(auth.tenant_id.as_uuid())
        .bind(cluster.as_uuid())
        .bind(title)
        .bind(resource)
        .bind(symptom)
        .bind(format!("fixture-{id}"))
        .bind(status)
        .execute(&repo.pool)
        .await
        .unwrap();

        // A gateway with no evidence would bypass its transport independently of selection.
        let now = Utc::now();
        let evidence = EvidenceSnapshot::capture(
            EvidenceQuery {
                query_id: QueryId::new(),
                correlation_id: CorrelationId::new(),
                tenant_id: auth.tenant_id,
                cluster_id: cluster,
                source: "rocketmq-mcp".into(),
                resource: "consumer-lag/billing/orders".into(),
                time_range: TimeRange::new(now, now).unwrap(),
            },
            current_evidence_schema(),
            now,
            EvidenceContent::Inline(json!({"total_lag": 10})),
        )
        .unwrap();
        self.service
            .evidence
            .persist(
                auth,
                PersistEvidenceRequest {
                    investigation_id: None,
                    incident_id: Some(id),
                    evidence,
                },
            )
            .await
            .unwrap();
        id
    }

    async fn assert_no_collection(&self, seeded: i64, failed: usize, transitions: i64) {
        assert_eq!(self.transport.0.load(Ordering::SeqCst), 0);
        let report = self.metrics.render_prometheus();
        assert!(report.contains(&format!("rocketmq_sre_incidents_total{{outcome=\"failed\"}} {failed}")));
        for metric in [
            "rocketmq_sre_evidence_queries_total{",
            "rocketmq_sre_diagnostic_evaluations_total{",
        ] {
            let mut samples = report.lines().filter(|line| line.starts_with(metric)).peekable();
            assert!(samples.peek().is_some());
            assert!(samples.all(|line| line.ends_with(" 0")), "{metric}");
        }

        let counts: (i64, i64, i64, i64, i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM evidence_snapshots WHERE cluster_id = $1),
                    (SELECT count(*) FROM connector_channel_commands JOIN connector_channel_sessions USING (session_id)
                      WHERE cluster_id = $1),
                    (SELECT count(*) FROM model_invocations WHERE cluster_id = $1),
                    (SELECT count(*) FROM workflow_events WHERE cluster_id = $1),
                    (SELECT count(*) FROM action_plans WHERE cluster_id = $1),
                    (SELECT count(*) FROM executions WHERE cluster_id = $1)",
        )
        .bind(self.cluster.as_uuid())
        .fetch_one(&self.repo.pool)
        .await
        .unwrap();
        assert_eq!(counts, (seeded, 0, 0, transitions, 0, 0));
    }
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_pack_selection_rejects_before_collection_or_side_effects() {
    let fix = Fixture::new().await;
    let cases = [
        (
            "new",
            "no_known_family",
            "Unclassified alert",
            "cluster:alpha",
            "diagnostic_pack_unknown",
        ),
        (
            "monitoring",
            "no_known_family",
            "consumer lag",
            "consumer_group:billing/orders",
            "diagnostic_pack_unknown",
        ),
        (
            "new",
            "",
            "consumer lag and broker HA lag",
            "consumer_group:billing/orders",
            "diagnostic_pack_ambiguous",
        ),
        (
            "new",
            "consumer_lag",
            "Lag",
            "broker:broker-a",
            "diagnostic_target_mismatch",
        ),
        (
            "new",
            "consumer_lag",
            "Lag",
            "consumer_group:billing",
            "diagnostic_target_mismatch",
        ),
    ];
    for (status, symptom, title, resource, expected) in cases {
        let id = fix.seed_incident(status, symptom, title, resource).await;
        let before = fix.service.workflow.incident(&fix.auth, id).await.unwrap();
        assert_eq!(serde_json::to_value(before.incident.status).unwrap(), status);
        let failure = fix
            .service
            .diagnose(&fix.auth, id, CorrelationId::new())
            .await
            .unwrap_err();
        assert_eq!(failure.failure(), ControlPlaneFailure::Validation);
        assert_eq!(failure.code(), expected, "{symptom} / {title} / {resource}");
        let after = fix.service.workflow.incident(&fix.auth, id).await.unwrap();
        assert_eq!(
            serde_json::to_value(after).unwrap(),
            serde_json::to_value(before).unwrap()
        );
    }

    fix.assert_no_collection(cases.len() as i64, cases.len(), 0).await;
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_pack_selection_ends_stale_collection_once_without_remote_calls() {
    let fix = Fixture::new().await;
    let id = fix
        .seed_incident("collecting", "no_known_family", "Unclassified alert", "cluster:alpha")
        .await;
    let first = CorrelationId::new();
    for correlation in [first, CorrelationId::new()] {
        let error = fix.service.diagnose(&fix.auth, id, correlation).await.unwrap_err();
        assert_eq!(error.failure(), ControlPlaneFailure::Validation);
        assert_eq!(error.code(), "diagnostic_pack_unknown");
        let recovered = fix.service.workflow.incident(&fix.auth, id).await.unwrap();
        assert_eq!(recovered.incident.status, IncidentStatus::NeedsEvidence);
        assert!(recovered.diagnosis_revisions.is_empty());
        assert_eq!(recovered.timeline.len(), 1);
        let event = &recovered.timeline[0];
        assert_eq!(event.event_type, "incident_status_changed");
        assert_eq!(event.summary, "diagnostic_pack_selection_required");
        assert_eq!(event.correlation_id, first);
        assert_eq!(event.details["from"], "collecting");
        assert_eq!(event.details["to"], "needs_evidence");
    }
    fix.assert_no_collection(1, 2, 1).await;
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_pack_selection_recovery_cannot_overwrite_a_newer_diagnosis() {
    let fix = Fixture::new().await;
    let id = fix
        .seed_incident("collecting", "no_known_family", "Unclassified alert", "cluster:alpha")
        .await;
    let workflow = &fix.service.workflow;
    let before = workflow.incident(&fix.auth, id).await.unwrap().incident;
    let newer = workflow
        .transition_incident(
            &fix.auth,
            &before,
            IncidentStatus::Diagnosing,
            "deterministic_diagnosis_started",
            CorrelationId::new(),
        )
        .await
        .unwrap();
    let error = workflow
        .transition_incident(
            &fix.auth,
            &before,
            IncidentStatus::NeedsEvidence,
            "diagnostic_pack_selection_required",
            CorrelationId::new(),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code(), "capability_mismatch");
    let after = workflow.incident(&fix.auth, id).await.unwrap();
    assert_eq!(after.incident.status, IncidentStatus::Diagnosing);
    assert_eq!(
        serde_json::to_value(after).unwrap(),
        serde_json::to_value(newer).unwrap()
    );
}
