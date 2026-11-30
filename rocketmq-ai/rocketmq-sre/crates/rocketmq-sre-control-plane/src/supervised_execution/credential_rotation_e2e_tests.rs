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

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration as StdDuration;

use chrono::Duration;
use chrono::Utc;
use reqwest::Url;
use rocketmq_sre_contracts::CorrelationId;
use rocketmq_sre_contracts::CriticGateState;
use rocketmq_sre_contracts::CriticReviewStatus;
use rocketmq_sre_contracts::ExecutionAction;
use rocketmq_sre_contracts::ExecutionState;
use rocketmq_sre_contracts::PlanStatus;
use rocketmq_sre_model_gateway::AsyncModelTransport;
use rocketmq_sre_model_gateway::ProviderOperationFailure;
use rocketmq_sre_model_gateway::TransportFuture;
use rocketmq_sre_model_gateway::TransportRequest;
use rocketmq_sre_model_gateway::TransportResponse;
use serde::Serialize;
use serde_json::json;
use uuid::Uuid;

use super::ExecutorSubmissionClient;
use super::model::ApprovalDecisionRequest;
use super::model::CandidatePlanStep;
use super::model::CreatePlanRequest;
use super::model::CreatePlanResponse;
use super::model::CriticReviewRequest;
use super::model::SubmitExecutionRequest;
use super::proxy_restart_e2e_tests::auth;
use super::proxy_restart_e2e_tests::fetch_agent_state;
use super::proxy_restart_e2e_tests::persist_agent_evidence;
use super::proxy_restart_e2e_tests::seed_complete_slo_evidence;
use super::proxy_restart_e2e_tests::seed_execution_fixture;
use super::service::SupervisedExecutionService;
use crate::PostgresRepository;
use crate::models::ModelGatewayService;
use crate::repository::ClusterRepository;
use crate::workflow::WorkflowEventBus;
use crate::workflow::WorkflowService;

const DEFAULT_TENANT_ID: &str = "00000000-0000-4000-8000-000000000002";
const DEFAULT_CLUSTER_ID: &str = "00000000-0000-4000-8000-000000000001";

#[derive(Serialize)]
struct CredentialLiveOutcome {
    id: &'static str,
    state: &'static str,
    execution_id: String,
    correlation_id: String,
    critic_reviews: i64,
    approval_events: i64,
    intent_records: i64,
    result_records: i64,
    confirmed_agent_effects: i64,
    successful_verifications: i64,
    verification_evidence_records: i64,
    target_mutations: i64,
    actor_separation: bool,
    critic_transport: &'static str,
    primary_model_family: String,
    critic_model_family: String,
    safety_invariants: BTreeMap<String, bool>,
}

#[derive(Serialize)]
struct CredentialLiveFragment<'a> {
    schema_version: &'static str,
    model_provider_network_calls: u8,
    critic_transport: &'static str,
    actions: [&'a CredentialLiveOutcome; 1],
}

#[tokio::test]
#[ignore = "requires live Kind PostgreSQL, Executor, Agent, credential fixtures, and authenticated Broker"]
async fn real_kind_supervised_credential_overlap_passes_critic_and_verification() {
    let Some(database_url) = required_env("ROCKETMQ_SRE_PHASE3_DATABASE_URL") else {
        return;
    };
    let Some(executor_url) = required_env("ROCKETMQ_SRE_PHASE3_EXECUTOR_URL") else {
        return;
    };
    let Some(agent_url) = required_env("ROCKETMQ_SRE_PHASE3_AGENT_URL") else {
        return;
    };
    let Some(workload_token) = required_env("ROCKETMQ_SRE_PHASE3_WORKLOAD_TOKEN") else {
        return;
    };
    let Some(signing_key) = required_env("ROCKETMQ_SRE_PHASE3_SIGNING_KEY") else {
        return;
    };
    let tenant_id = optional_id("ROCKETMQ_SRE_PHASE3_TENANT_ID", DEFAULT_TENANT_ID);
    let cluster_id = optional_id("ROCKETMQ_SRE_PHASE3_CLUSTER_ID", DEFAULT_CLUSTER_ID);
    let target = "credential-set/broker-admin".to_owned();
    let parameters = json!({
        "credential_set": "broker-admin",
        "active_version": "v1",
        "candidate_version": "v2",
        "candidate_secret_ref": "kubernetes://rocketmq-sre/broker-admin-credential-v2",
        "overlap_seconds": 300,
        "validation_probe_topic": "SRE_PROBE_CREDENTIAL_ROTATION",
    });
    let baseline = fetch_agent_state(
        &agent_url,
        &workload_token,
        tenant_id,
        cluster_id,
        ExecutionAction::SecurityCredentialRotateOverlap,
        &target,
        parameters.clone(),
    )
    .await;
    assert!(baseline.ready, "live credential baseline must be ready");
    assert_eq!(baseline.resource_conditions.get("candidate_active"), Some(&false));

    let repository = PostgresRepository::connect(&database_url, 5)
        .await
        .expect("Kind PostgreSQL repository");
    ensure_kind_cluster(&repository, tenant_id, cluster_id).await;
    let mut fixture = seed_execution_fixture(&repository, tenant_id, cluster_id, &target, &baseline).await;
    seed_complete_slo_evidence(&repository, &fixture).await;
    let refreshed = fetch_agent_state(
        &agent_url,
        &workload_token,
        tenant_id,
        cluster_id,
        ExecutionAction::SecurityCredentialRotateOverlap,
        &target,
        parameters.clone(),
    )
    .await;
    assert!(refreshed.ready, "credential precheck must remain ready");
    fixture.agent_evidence_id = persist_agent_evidence(&repository, &fixture, &target, &refreshed).await;

    let critic_profile = critic_profile();
    let critic_profile_id = critic_profile.id.clone();
    let critic_family = critic_profile.model_family.clone();
    let model_gateway = ModelGatewayService::for_tests(
        repository.clone(),
        vec![critic_profile],
        Arc::new(ScriptedTransport::new([Ok(valid_critic_response(
            fixture.agent_evidence_id,
        ))])),
    );
    let governance = auth(
        tenant_id,
        cluster_id,
        "phase3-credential-model-governance",
        &["model-governance"],
    );
    model_gateway
        .certify_profile_for_tests(&governance, &critic_profile_id, CorrelationId::new())
        .await
        .expect("credential Critic profile certification fixture");
    let workflow = WorkflowService::new(repository.clone(), WorkflowEventBus::new(64));
    let executor = ExecutorSubmissionClient::http(
        executor_url.parse::<Url>().expect("Executor URL"),
        workload_token.clone(),
        StdDuration::from_secs(900),
        true,
    )
    .expect("Executor client");
    let service = SupervisedExecutionService::new_with_executor(
        repository.clone(),
        workflow,
        signing_key,
        model_gateway,
        executor,
    )
    .expect("supervised execution service");
    let operator = auth(tenant_id, cluster_id, "phase3-credential-operator", &["operator"]);
    let approver = auth(tenant_id, cluster_id, "phase3-credential-approver", &["approver"]);
    let correlation_id = CorrelationId::new();
    let created = service
        .create_plan(
            &operator,
            &CreatePlanRequest {
                cluster_id,
                incident_id: fixture.incident_id,
                diagnosis_revision_id: fixture.diagnosis_id,
                expires_at: Some(Utc::now() + Duration::minutes(30)),
                steps: vec![CandidatePlanStep {
                    action_id: ExecutionAction::SecurityCredentialRotateOverlap.id().to_owned(),
                    descriptor_version: "1.0.0".to_owned(),
                    resource: target.clone(),
                    parameters: parameters.clone(),
                    evidence_ids: vec![fixture.agent_evidence_id],
                }],
            },
            correlation_id,
        )
        .await
        .expect("create credential rotation plan");
    let CreatePlanResponse::ActionPlan { plan, .. } = created else {
        panic!("enabled credential rotation must create an ActionPlan");
    };
    assert_eq!(plan.status, PlanStatus::NeedsCritic);
    assert_eq!(plan.steps[0].precondition_hash, refreshed.precondition_hash);

    let reviewed = service
        .review_with_critic(
            &operator,
            plan.id,
            &CriticReviewRequest {
                plan_hash: plan.plan_hash.clone(),
            },
            correlation_id,
        )
        .await
        .expect("heterogeneous credential rotation Critic");
    assert_eq!(reviewed.plan.status, PlanStatus::ReadyForApproval);
    assert_eq!(reviewed.review.status, CriticReviewStatus::Valid);
    assert_eq!(reviewed.critic_state, CriticGateState::Accepted);
    assert_eq!(
        reviewed.review.critic_model_family.as_deref(),
        Some(critic_family.as_str())
    );
    assert_ne!(
        reviewed.review.primary_model_family.trim().to_ascii_lowercase(),
        critic_family.trim().to_ascii_lowercase(),
        "credential Critic must use a different model family"
    );
    let precondition_hash = reviewed
        .plan
        .compute_precondition_hash()
        .expect("reviewed plan precondition hash");
    service
        .approve(
            &approver,
            reviewed.plan.id,
            &ApprovalDecisionRequest {
                plan_hash: reviewed.plan.plan_hash.clone(),
                precondition_hash: precondition_hash.clone(),
                reason: "Independent review accepted the bounded credential overlap and rollback".to_owned(),
                validity_seconds: Some(1_500),
            },
            correlation_id,
        )
        .await
        .expect("independent human approval");
    let plan_id = reviewed.plan.id;
    let execution_request = SubmitExecutionRequest {
        plan_id: reviewed.plan.id,
        plan_hash: reviewed.plan.plan_hash,
        precondition_hash,
        idempotency_key: format!("phase3-credential-overlap-{}", Uuid::new_v4()),
    };
    let submission = service.submit_execution(&operator, &execution_request, correlation_id);
    tokio::pin!(submission);
    let submitted = loop {
        tokio::select! {
            result = &mut submission => {
                break result.expect("execute supervised credential overlap");
            }
            () = tokio::time::sleep(StdDuration::from_secs(60)) => {
                // Production Prometheus collection refreshes the 180-second
                // SLO surface while the descriptor proves a 300-second stable
                // window. Keep the Kind fixture equally live instead of
                // weakening either production bound.
                seed_complete_slo_evidence(&repository, &fixture).await;
            }
        }
    };
    assert_eq!(submitted.state, ExecutionState::Succeeded);

    let applied = fetch_agent_state(
        &agent_url,
        &workload_token,
        tenant_id,
        cluster_id,
        ExecutionAction::SecurityCredentialRotateOverlap,
        &target,
        parameters,
    )
    .await;
    assert!(applied.ready);
    assert_eq!(applied.resource_conditions.get("candidate_active"), Some(&true));
    assert_eq!(applied.resource_conditions.get("previous_retiring"), Some(&true));
    assert_eq!(
        applied.resource_conditions.get("overlap_deadline_recorded"),
        Some(&true)
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>(
            "SELECT COUNT(*)
             FROM execution_agent_credential_rotation_before_states
             WHERE execution_id = $1",
        )
        .bind(submitted.execution.id.as_uuid())
        .fetch_one(&repository.pool)
        .await
        .expect("credential rotation before-state count"),
        1
    );

    if let Some(path) = required_env("ROCKETMQ_SRE_R2_CREDENTIAL_LIVE_FRAGMENT") {
        let execution_id = submitted.execution.id;
        let critic_reviews = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM critic_reviews WHERE plan_id = $1 AND status = 'valid'",
            plan_id.as_uuid(),
        )
        .await;
        let approval_events = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM audit_events WHERE correlation_id = $1 AND event_kind = 'approved'",
            correlation_id.as_uuid(),
        )
        .await;
        let actor_subjects = count_for_id(
            &repository,
            "SELECT COUNT(DISTINCT actor_subject) FROM audit_events WHERE correlation_id = $1 AND event_kind IN ('plan_created', 'approved')",
            correlation_id.as_uuid(),
        )
        .await;
        let intent_records = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM execution_steps WHERE execution_id = $1 AND record_kind = 'intent'",
            execution_id.as_uuid(),
        )
        .await;
        let result_records = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM execution_steps WHERE execution_id = $1 AND record_kind = 'result'",
            execution_id.as_uuid(),
        )
        .await;
        let confirmed_agent_effects = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM execution_agent_effects WHERE execution_id = $1 AND state = 'confirmed'",
            execution_id.as_uuid(),
        )
        .await;
        let successful_verifications = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM execution_verifications WHERE execution_id = $1 AND outcome = 'succeeded'",
            execution_id.as_uuid(),
        )
        .await;
        let verification_evidence_records = count_for_id(
            &repository,
            "SELECT COUNT(*) FROM execution_verification_evidence WHERE execution_id = $1",
            execution_id.as_uuid(),
        )
        .await;
        for (name, count) in [
            ("Critic review", critic_reviews),
            ("approval event", approval_events),
            ("intent record", intent_records),
            ("result record", result_records),
            ("confirmed Agent effect", confirmed_agent_effects),
            ("successful verification", successful_verifications),
            ("verification Evidence record", verification_evidence_records),
        ] {
            assert!(count > 0, "credential qualification persisted no {name}");
        }
        assert!(
            actor_subjects >= 2,
            "credential qualification did not preserve actor separation"
        );
        assert_eq!(
            confirmed_agent_effects, 1,
            "credential qualification must perform exactly one bounded target mutation"
        );
        let outcome = CredentialLiveOutcome {
            id: ExecutionAction::SecurityCredentialRotateOverlap.id(),
            state: "succeeded",
            execution_id: execution_id.to_string(),
            correlation_id: correlation_id.to_string(),
            critic_reviews,
            approval_events,
            intent_records,
            result_records,
            confirmed_agent_effects,
            successful_verifications,
            verification_evidence_records,
            target_mutations: confirmed_agent_effects,
            actor_separation: true,
            critic_transport: "offline_scripted",
            primary_model_family: reviewed.review.primary_model_family,
            critic_model_family: critic_family,
            safety_invariants: [
                ("candidate_active".to_owned(), true),
                ("previous_retiring".to_owned(), true),
                ("overlap_deadline_recorded".to_owned(), true),
            ]
            .into_iter()
            .collect(),
        };
        write_live_fragment(Path::new(&path), &outcome);
    }
}

async fn count_for_id(repository: &PostgresRepository, query: &'static str, id: Uuid) -> i64 {
    sqlx::query_scalar(query)
        .bind(id)
        .fetch_one(&repository.pool)
        .await
        .unwrap_or_else(|error| panic!("query persisted credential qualification record: {error}"))
}

fn write_live_fragment(path: &Path, outcome: &CredentialLiveOutcome) {
    assert!(
        path.is_absolute(),
        "credential qualification fragment path must be absolute"
    );
    let fragment = CredentialLiveFragment {
        schema_version: "rocketmq-sre.r2-action-live-fragment.v1",
        model_provider_network_calls: 0,
        critic_transport: "offline_scripted",
        actions: [outcome],
    };
    let mut bytes = serde_json::to_vec_pretty(&fragment).expect("serialize credential qualification fragment");
    bytes.push(b'\n');
    fs::write(path, bytes).expect("write credential qualification fragment");
}

async fn ensure_kind_cluster(
    repository: &PostgresRepository,
    tenant_id: rocketmq_sre_contracts::TenantId,
    cluster_id: rocketmq_sre_contracts::ClusterId,
) {
    sqlx::query(
        "INSERT INTO fleet_tenants (id, fleet_id, name, owner_name)
         VALUES (
            $1,
            '00000000-0000-4000-8000-000000000005'::UUID,
            $2,
            'phase3-credential-e2e'
         )
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(tenant_id.as_uuid())
    .bind(format!("phase3-credential-kind-{tenant_id}"))
    .execute(&repository.pool)
    .await
    .expect("self-contained Kind tenant fixture");
    sqlx::query(
        "INSERT INTO clusters (
            id, tenant_id, external_cluster_key, environment, region,
            rocketmq_version, deployment_mode, owner_name,
            requested_access_profile, effective_access_profile, onboarding_state
         ) VALUES (
            $1, $2, 'rocketmq-rust', 'test', 'kind', 'phase03', 'kind',
            'phase3-credential-e2e', 'read_only', 'read_only', 'ready_read_only'
         )
         ON CONFLICT (id) DO NOTHING",
    )
    .bind(cluster_id.as_uuid())
    .bind(tenant_id.as_uuid())
    .execute(&repository.pool)
    .await
    .expect("self-contained Kind cluster fixture");
    let cluster = repository.get(cluster_id).await.expect("Kind cluster fixture");
    assert_eq!(
        cluster.tenant_id,
        tenant_id.to_string(),
        "the fixed Kind cluster must remain owned by the test tenant"
    );
    assert_eq!(
        cluster.external_cluster_key, "rocketmq-rust",
        "the fixed Kind cluster must remain compatible with the Connector allowlist"
    );
}

pub(super) struct ScriptedTransport {
    responses: Mutex<VecDeque<Result<TransportResponse, ProviderOperationFailure>>>,
}

impl ScriptedTransport {
    pub(super) fn new(
        responses: impl IntoIterator<Item = Result<TransportResponse, ProviderOperationFailure>>,
    ) -> Self {
        Self {
            responses: Mutex::new(responses.into_iter().collect()),
        }
    }
}

impl AsyncModelTransport for ScriptedTransport {
    fn invoke(&self, _request: TransportRequest) -> TransportFuture<'_> {
        let response = self
            .responses
            .lock()
            .expect("credential Critic transport lock")
            .pop_front()
            .expect("credential Critic response");
        Box::pin(async move { response })
    }
}

pub(super) fn critic_profile() -> rocketmq_sre_model_gateway::ProviderProfile {
    let mut profile = rocketmq_sre_model_gateway::builtin_provider_profiles()
        .into_iter()
        .find(|profile| profile.id == "kimi-moonshot")
        .expect("Kimi Critic profile");
    profile.credential_ref = None;
    profile.model_revision = "phase3-credential-critic-r1".to_owned();
    profile
}

pub(super) fn valid_critic_response(evidence_id: rocketmq_sre_contracts::EvidenceId) -> TransportResponse {
    TransportResponse {
        status: 200,
        body: json!({
            "id": "chatcmpl-phase3-credential-critic",
            "model": "phase3-credential-critic",
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": serde_json::to_string(&json!({
                        "conclusion": "accept",
                        "cited_evidence_ids": [evidence_id],
                        "counter_evidence_ids": [],
                        "parameter_ranges_valid": true,
                        "missing_preconditions": [],
                        "impact_scope_valid": true,
                        "rollback_available": true,
                        "findings": [],
                        "rationale": "The candidate probe, overlap bound, exact selector, and durable rollback are valid."
                    })).expect("credential Critic payload")
                },
                "finish_reason": "stop"
            }],
            "usage": {
                "prompt_tokens": 20,
                "completion_tokens": 10,
                "total_tokens": 30
            }
        }),
    }
}

fn required_env(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.trim().is_empty())
}

fn optional_id<T>(name: &str, default: &str) -> T
where
    T: std::str::FromStr,
    T::Err: std::fmt::Debug,
{
    std::env::var(name)
        .unwrap_or_else(|_| default.to_owned())
        .parse()
        .unwrap_or_else(|error| panic!("{name} must contain a valid identifier: {error:?}"))
}
