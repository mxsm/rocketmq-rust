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

use std::collections::BTreeSet;

use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::ConversationAnswerMode;
use rocketmq_sre_contracts::ConversationQueryIntent;
use rocketmq_sre_contracts::ConversationQueryKind;
use rocketmq_sre_contracts::ConversationTurnStatus;
use rocketmq_sre_contracts::CorrelationId;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::InvestigationDiagnosisStatus;
use rocketmq_sre_contracts::TenantId;

use super::ConversationCreateRequest;
use super::ConversationTurnRequest;
use super::conversation_repository::ConversationCompletion;
use super::conversation_repository::InvestigationDiagnosisDraft;
use crate::PostgresRepository;
use crate::auth::AuthContext;

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to Docker PostgreSQL"]
async fn postgres_conversation_turns_are_scoped_terminal_and_single_flight() {
    let database_url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").expect("test database URL must be explicit");
    let repository = PostgresRepository::connect(&database_url, 4)
        .await
        .expect("repository with conversation migrations");
    let tenant_id = TenantId::new();
    let cluster_id = ClusterId::new();
    seed_cluster(&repository, tenant_id, cluster_id).await;
    let auth = AuthContext {
        tenant_id,
        subject: "conversation-query-test".to_owned(),
        clusters: BTreeSet::from([cluster_id]),
        roles: BTreeSet::from(["diagnose".to_owned()]),
    };
    let conversation_view = repository
        .create_conversation(
            &auth,
            &ConversationCreateRequest {
                cluster_id,
                question: "Show the current broker health".to_owned(),
                resource: Some("metrics/instant/rocketmq_broker_up".to_owned()),
                persist_investigation: true,
            },
            CorrelationId::new(),
        )
        .await
        .expect("conversation");
    let investigation_id = conversation_view
        .investigation
        .as_ref()
        .expect("persisted investigation")
        .id;
    let conversation = conversation_view.conversation;
    let intent = ConversationQueryIntent {
        schema_version: "rocketmq-sre.conversation-query-intent.v1".to_owned(),
        kind: ConversationQueryKind::MetricInstant,
        source: "prometheus".to_owned(),
        resource: "instant/rocketmq_broker_up".to_owned(),
        window_seconds: 300,
    };
    let request = ConversationTurnRequest {
        question: "Is the broker currently up?".to_owned(),
        resource: Some("metrics/instant/rocketmq_broker_up".to_owned()),
        window_seconds: Some(300),
    };
    let turn = repository
        .begin_conversation_turn(&auth, &conversation, &request, Some(&intent), CorrelationId::new())
        .await
        .expect("first collecting turn");
    let duplicate = repository
        .begin_conversation_turn(&auth, &conversation, &request, Some(&intent), CorrelationId::new())
        .await
        .expect_err("second collecting turn must fail closed");
    assert_eq!(duplicate.failure(), crate::ControlPlaneFailure::Conflict);
    assert_eq!(duplicate.code(), "conversation_query_in_progress");

    let non_terminal = repository
        .complete_conversation_turn(
            &auth,
            &turn,
            ConversationCompletion {
                status: ConversationTurnStatus::Collecting,
                intent: Some(intent.clone()),
                answer: "An active turn cannot have a final answer.".to_owned(),
                mode: ConversationAnswerMode::RulesOnly,
                citations: Vec::new(),
                evidence_ids: Vec::new(),
                model_invocation_id: None,
                partial: true,
                warnings: Vec::new(),
                diagnosis: None,
            },
        )
        .await;
    assert!(non_terminal.is_err());

    let evidence_id = EvidenceId::new();
    let completed = repository
        .complete_conversation_turn(
            &auth,
            &turn,
            ConversationCompletion {
                status: ConversationTurnStatus::Answered,
                intent: Some(intent),
                answer: "The bounded evidence was evaluated by broker-health.v1.".to_owned(),
                mode: ConversationAnswerMode::RulesOnly,
                citations: Vec::new(),
                evidence_ids: vec![evidence_id],
                model_invocation_id: None,
                partial: true,
                warnings: vec!["missing_optional_evidence".to_owned()],
                diagnosis: Some(InvestigationDiagnosisDraft {
                    investigation_id,
                    pack_id: "broker-health.v1".to_owned(),
                    pack_version: "1.0.0".to_owned(),
                    status: InvestigationDiagnosisStatus::Inconclusive,
                    rule_result: serde_json::json!({"status": "inconclusive"}),
                    hypotheses: serde_json::json!([]),
                    evidence_ids: vec![evidence_id],
                    primary_model_invocation_id: None,
                    partial: true,
                }),
            },
        )
        .await
        .expect("terminal answer revision");
    assert_eq!(completed.turn.status, ConversationTurnStatus::Answered);
    assert_eq!(completed.answer.as_ref().map(|answer| answer.revision), Some(1));
    let diagnosis = completed
        .diagnosis_revision
        .as_ref()
        .expect("investigation diagnosis revision");
    assert_eq!(diagnosis.investigation_id, investigation_id);
    assert_eq!(diagnosis.pack_id, "broker-health.v1");
    assert!(!diagnosis.execution_eligible);

    let page = repository
        .conversation_turns(&auth, &conversation)
        .await
        .expect("conversation history");
    assert_eq!(page.items.len(), 1);
    assert_eq!(page.items[0].turn.id, completed.turn.id);
    assert_eq!(page.items[0].turn.status, completed.turn.status);
    assert_eq!(page.items[0].turn.query_intent, completed.turn.query_intent);
    assert_eq!(page.items[0].diagnosis_revision, completed.diagnosis_revision);
    assert_eq!(
        page.items[0]
            .answer
            .as_ref()
            .map(|answer| (&answer.answer, answer.revision, &answer.citations)),
        completed
            .answer
            .as_ref()
            .map(|answer| (&answer.answer, answer.revision, &answer.citations)),
    );
    let investigation = repository
        .investigation(&auth, investigation_id)
        .await
        .expect("investigation detail");
    assert_eq!(investigation.diagnosis_revisions.len(), 1);
    assert!(!investigation.diagnosis_revisions[0].execution_eligible);
    assert!(
        investigation
            .timeline
            .iter()
            .any(|event| event.event_type == "conversation_diagnosis_revision_created")
    );
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to Docker PostgreSQL"]
async fn postgres_answer_preview_reopens_only_persisted_scoped_evidence() {
    use super::answer_preview::{EvidenceState, WindowState};
    use chrono::{Duration, Utc};
    use rocketmq_sre_contracts::{ConversationAnswerRevisionId, ConversationCitation, InvestigationId};

    let repository = PostgresRepository::connect(&std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap(), 4)
        .await
        .unwrap();
    let tenant = TenantId::new();
    let cluster = ClusterId::new();
    seed_cluster(&repository, tenant, cluster).await;
    let auth = AuthContext {
        tenant_id: tenant,
        subject: "preview".into(),
        roles: BTreeSet::from(["diagnose".into()]),
        clusters: BTreeSet::from([cluster]),
    };
    let create = ConversationCreateRequest {
        cluster_id: cluster,
        question: "Check broker health".into(),
        resource: Some("brokers/a".into()),
        persist_investigation: false,
    };
    let conversation = repository
        .create_conversation(&auth, &create, CorrelationId::new())
        .await
        .unwrap()
        .conversation;
    let request = ConversationTurnRequest {
        question: "Check current lag".into(),
        resource: Some("brokers/a".into()),
        window_seconds: Some(900),
    };
    let turn = repository
        .begin_conversation_turn(&auth, &conversation, &request, None, CorrelationId::new())
        .await
        .unwrap();
    assert!(
        repository
            .answer_preview(&auth, conversation.id, ConversationAnswerRevisionId::new(), None)
            .await
            .is_err()
    );
    let mut citations = Vec::new();
    let mut ids = Vec::new();
    let end = chrono::DateTime::from_timestamp_micros((Utc::now() - Duration::hours(1)).timestamp_micros()).unwrap();
    let start = end - Duration::minutes(5);
    let hash = format!("sha256:{}", "a".repeat(64));
    for expired in [false, true] {
        let id = EvidenceId::new();
        sqlx::query(
          "INSERT INTO evidence_snapshots (id,query_id,correlation_id,tenant_id,cluster_id,schema_family,schema_major,
             schema_minor,source,resource,time_range_start,time_range_end,observed_at,collected_at,freshness_seconds,coverage,
             sensitivity,partial,inline_content,content_hash,query_hash,content_digest,expires_at)
           VALUES ($1,$1,$1,$2,$3,'test',1,0,'test','brokers/a',$4,$5,$5,$5,0,'full','internal',false,'{}',$6,$6,$6,
             CASE WHEN $7 THEN now()-interval '1 minute' ELSE NULL END)")
            .bind(id.as_uuid()).bind(tenant.as_uuid()).bind(cluster.as_uuid()).bind(start).bind(end).bind(&hash).bind(expired)
            .execute(&repository.pool).await.unwrap();
        repository.link_conversation_evidence(&auth, &turn, id).await.unwrap();
        ids.push(id);
        citations.push(ConversationCitation {
            evidence_id: id,
            source: "test".into(),
            resource: "brokers/a".into(),
            content_hash: hash.clone(),
            observed_at: end,
            freshness_seconds: 0,
            partial: false,
        });
    }
    ids.push(EvidenceId::new());
    let completed = repository
        .complete_conversation_turn(
            &auth,
            &turn,
            ConversationCompletion {
                status: ConversationTurnStatus::Answered,
                answer: "Saved rules-only conclusion".into(),
                mode: ConversationAnswerMode::RulesOnly,
                intent: None,
                citations,
                evidence_ids: ids.clone(),
                model_invocation_id: None,
                partial: true,
                warnings: vec![],
                diagnosis: None,
            },
        )
        .await
        .unwrap();
    let answer = completed.answer.unwrap().id;
    let preview = repository
        .answer_preview(&auth, conversation.id, answer, None)
        .await
        .unwrap();
    assert_eq!(preview.window_state, WindowState::Known);
    assert_eq!(
        preview.window.unwrap(),
        rocketmq_sre_contracts::TimeRange::new(start, end).unwrap()
    );
    assert_eq!(preview.investigation_id, None);
    assert_eq!(
        preview.evidence.iter().map(|e| e.state).collect::<Vec<_>>(),
        [
            EvidenceState::Available,
            EvidenceState::Expired,
            EvidenceState::Unavailable
        ]
    );
    assert_eq!(preview.evidence[2].evidence_id, None);
    assert!(preview.partial);
    let parent = repository
        .create_investigation(
            &auth,
            &super::InvestigationCreateRequest {
                cluster_id: cluster,
                conversation_id: None,
                title: "Next shift".into(),
                resource: Some("broker/a".into()),
                symptom_family: "operator_query".into(),
            },
            CorrelationId::new(),
        )
        .await
        .unwrap()
        .investigation
        .id;
    let reopened = repository
        .answer_preview(&auth, conversation.id, answer, Some(parent))
        .await
        .unwrap();
    assert_eq!(reopened.investigation_id, Some(parent));
    assert_eq!(reopened.turn_id, turn.id);
    assert_eq!(reopened.evidence[0].evidence_id, Some(ids[0]));
    assert!(
        repository
            .answer_preview(&auth, conversation.id, answer, Some(InvestigationId::new()))
            .await
            .is_err()
    );
    assert!(
        repository
            .answer_preview(
                &AuthContext {
                    tenant_id: TenantId::new(),
                    ..auth.clone()
                },
                conversation.id,
                answer,
                None
            )
            .await
            .is_err()
    );
    assert!(
        repository
            .answer_preview(
                &AuthContext {
                    clusters: BTreeSet::new(),
                    ..auth.clone()
                },
                conversation.id,
                answer,
                None
            )
            .await
            .is_err()
    );
    let other = repository
        .create_conversation(&auth, &create, CorrelationId::new())
        .await
        .unwrap()
        .conversation;
    assert!(
        repository
            .answer_preview(&auth, other.id, answer, Some(parent))
            .await
            .is_err()
    );
    let no_evidence_turn = repository
        .begin_conversation_turn(&auth, &other, &request, None, CorrelationId::new())
        .await
        .unwrap();
    let no_evidence = repository
        .complete_conversation_turn(
            &auth,
            &no_evidence_turn,
            ConversationCompletion {
                status: ConversationTurnStatus::NeedsEvidence,
                answer: "No usable sample".into(),
                mode: ConversationAnswerMode::RulesOnly,
                intent: None,
                citations: vec![],
                evidence_ids: vec![],
                model_invocation_id: None,
                partial: true,
                warnings: vec![],
                diagnosis: None,
            },
        )
        .await
        .unwrap()
        .answer
        .unwrap();
    let gap = repository
        .answer_preview(&auth, other.id, no_evidence.id, None)
        .await
        .unwrap();
    assert_eq!(gap.window_state, WindowState::Missing);
    assert!(gap.window.is_none());
    check_answer_run_admission(&repository, &auth, reopened).await;
}

async fn check_answer_run_admission(
    repository: &PostgresRepository,
    auth: &AuthContext,
    preview: super::answer_preview::AnswerPreview,
) {
    use super::investigation_run_service::InvestigationRunService;
    use rocketmq_sre_contracts::{
        CreateInvestigationRunRequest, INVESTIGATION_RUN_SCHEMA_VERSION, InvestigationAnswerSource,
        InvestigationBudget, InvestigationBudgetCost, InvestigationCommand, InvestigationCommandId,
        InvestigationCommandRequest, InvestigationPackRef, InvestigationRunId, InvestigationRunScope,
        InvestigationRunStatus,
    };
    let parent = preview.investigation_id.unwrap();
    let evidence = preview.evidence[0].evidence_id.unwrap();
    let request = CreateInvestigationRunRequest {
        schema_version: INVESTIGATION_RUN_SCHEMA_VERSION.into(),
        run_id: InvestigationRunId::new(),
        scope: InvestigationRunScope {
            tenant_id: auth.tenant_id,
            cluster_id: preview.cluster_id,
            investigation_id: parent,
            resource: preview.resource,
            time_range: preview.window.unwrap(),
        },
        answer_source: Some(InvestigationAnswerSource {
            conversation_id: preview.conversation_id,
            turn_id: preview.turn_id,
            answer_revision_id: preview.answer_revision_id,
            evidence_ids: vec![evidence],
        }),
        packs: vec![InvestigationPackRef {
            pack_id: "broker-health.v1".into(),
            pack_version: "1.0.0".into(),
        }],
        budget: InvestigationBudget {
            limit: InvestigationBudgetCost {
                read_queries: 12,
                model_calls: 0,
                evidence_items: 8,
                output_bytes: 4096,
            },
            max_steps: 8,
            max_in_flight: 1,
            max_attempts_per_step: 1,
            max_query_retries: 0,
        },
        deadline: chrono::Utc::now() + chrono::Duration::minutes(10),
        idempotency_key: "answer-continuation".into(),
    };
    let service = InvestigationRunService::new(repository.clone()).unwrap();
    let mut stale = request.clone();
    stale.answer_source.as_mut().unwrap().evidence_ids = vec![preview.evidence[1].evidence_id.unwrap()];
    assert!(service.create(auth, parent, &stale).await.is_err());
    let (left, right) = tokio::join!(
        service.create(auth, parent, &request),
        service.create(auth, parent, &request)
    );
    let (left, right) = (left.unwrap(), right.unwrap());
    assert_ne!(left.replayed, right.replayed);
    assert_eq!(left.run, right.run);
    assert_eq!(left.run.supplied_evidence_ids, vec![evidence]);
    assert_eq!(left.run.answer_source, request.answer_source);
    assert!(repository.investigation_run_delegation(request.run_id).await.is_ok());
    let mut competing = request.clone();
    competing.run_id = InvestigationRunId::new();
    competing.idempotency_key = "another-tab".into();
    assert!(service.create(auth, parent, &competing).await.is_err());
    let mut conflict = request.clone();
    conflict.budget.max_steps = 2;
    assert!(service.create(auth, parent, &conflict).await.is_err());
    let command = InvestigationCommandRequest {
        schema_version: INVESTIGATION_RUN_SCHEMA_VERSION.into(),
        command_id: InvestigationCommandId::new(),
        run_id: request.run_id,
        expected_revision: left.run.revision,
        idempotency_key: "cancel-answer".into(),
        reason: "operator cancelled".into(),
        command: InvestigationCommand::Cancel {},
    };
    service.command(auth, request.run_id, &command).await.unwrap();
    sqlx::query("UPDATE evidence_snapshots SET expires_at=now() WHERE id=$1")
        .bind(evidence.as_uuid())
        .execute(&repository.pool)
        .await
        .unwrap();
    assert!(service.create(auth, parent, &request).await.unwrap().replayed);
    let run = service.get(auth, request.run_id).await.unwrap();
    assert_eq!(run.status, InvestigationRunStatus::Cancelled);
    assert_eq!(run.answer_source, request.answer_source);
    let now = repository
        .answer_preview(auth, preview.conversation_id, preview.answer_revision_id, Some(parent))
        .await
        .unwrap();
    assert_eq!(now.continuation_run_id, Some(request.run_id));
    assert_eq!(now.evidence[0].state, super::answer_preview::EvidenceState::Expired);
    assert!(
        service
            .create(
                &AuthContext {
                    clusters: BTreeSet::new(),
                    ..auth.clone()
                },
                parent,
                &request
            )
            .await
            .is_err()
    );
}

async fn seed_cluster(repository: &PostgresRepository, tenant_id: TenantId, cluster_id: ClusterId) {
    sqlx::query(
        "INSERT INTO clusters (
            id, tenant_id, external_cluster_key, environment, region,
            rocketmq_version, deployment_mode, owner_name,
            requested_access_profile, effective_access_profile, onboarding_state
         ) VALUES (
            $1, $2, $3, 'test', 'local', 'test', 'test', 'conversation-query-test',
            'read_only', 'read_only', 'ready_read_only'
         )",
    )
    .bind(cluster_id.as_uuid())
    .bind(tenant_id.to_string())
    .bind(format!("conversation-query-{cluster_id}"))
    .execute(&repository.pool)
    .await
    .expect("test cluster");
}
