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

use super::*;

async fn qualified_plan(f: &mut Fixture) -> (ActionPlan, serde_json::Value, crate::auth::AuthContext) {
    f.confirm().await;
    let identity = LoggerTargetIdentity {
        instance_id: "broker-a".into(),
        generation: "ab".repeat(16),
        software_version: "1.2.0".into(),
    };
    *f.observer.logger_target.lock().unwrap() = Some(identity.clone());
    f.prepare().await;
    let scope = f
        .readiness(&f.auth, &f.request)
        .await
        .binding
        .target_scope_digest
        .unwrap();
    let now = *f.clock.lock().unwrap();
    let mut verifier = f.auth.clone();
    verifier.subject = "independent-drill-observer".into();
    verifier.roles = ["logger_qualification_verifier".into()].into_iter().collect();
    let report = json!({"tenant_id":f.auth.tenant_id,"cluster_id":f.request.cluster_id,"report_id":uuid::Uuid::new_v4(),
        "descriptor_version":f.request.descriptor_version,"target_scope_digest":scope,"target":identity,
        "report_digest":format!("sha256:{}","a".repeat(64)),"observed_at":now-Duration::seconds(2),
        "outcome":{"status":"passed","valid_until":now+Duration::seconds(12),"drill":{"performed_by":"drill-operator",
        "before_level":"INFO","override_level":"DEBUG","restored_level":"INFO","active_operation_id":"restore01",
        "last_completed_operation_id":"restore01","override_active_after_restore":false,
        "applied_at":now-Duration::seconds(7),"restored_at":now-Duration::seconds(3)}}});
    let private = super::super::logger_qualification::routes().with_state(f.state.clone());
    let (status, body) = call(
        private,
        "/internal/v1/logger-target-qualifications",
        &verifier,
        report.clone(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let plan = f.draft().await;
    f.approve(&plan).await;
    *f.observer.sample_at.lock().unwrap() = now;
    (plan, report, verifier)
}

fn intent(plan: &ActionPlan) -> serde_json::Value {
    json!({"plan_id":plan.id,"plan_hash":plan.plan_hash,"precondition_hash":plan.compute_precondition_hash().unwrap(),
        "idempotency_key":format!("qualified-{}",plan.id)})
}

#[tokio::test]
#[ignore = "requires disposable PostgreSQL, signed OIDC and a bounded HTTP Executor"]
async fn postgres_logger_dispatch_rechecks_locked_facts_and_reconciles_lost_reply() {
    for scenario in [
        "expired",
        "rotated",
        "revoked-approval",
        "revoked-drill",
        "governance",
        "duplicate",
    ] {
        let mut f = Fixture::new().await;
        let (plan, mut report, verifier) = qualified_plan(&mut f).await;
        let request = intent(&plan);
        let mut selector = f.request.clone();
        selector.plan_id = Some(plan.id);
        selector.plan_step_id = Some(plan.steps[0].id);
        selector.precondition_evidence_id = None;
        let view = f.readiness(&f.auth, &selector).await;
        assert_eq!(
            view.execution_readiness,
            ActionExecutionReadiness::Satisfied,
            "{scenario}: {:?}",
            view.stages
        );
        let mut tx = f.repository.pool.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid() FROM sre_incidents WHERE id=$1 FOR UPDATE")
            .bind(f.incident_id.as_uuid())
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        let waiting = f.call("/v1/executions", &f.auth, request.clone());
        let perturb = async {
            super::races::wait_for_incident_locks(&f.repository, pid, 1).await;
            match scenario {
                "expired" => *f.clock.lock().unwrap() += Duration::seconds(12),
                "rotated" => {
                    f.observer.logger_target.lock().unwrap().as_mut().unwrap().generation = "bc".repeat(16);
                }
                "revoked-approval" => {
                    let (status,body)=f.call(&format!("/v1/plans/{}/reject",plan.id), &f.approver(),
                        json!({"plan_hash":plan.plan_hash,"precondition_hash":plan.compute_precondition_hash().unwrap(),"reason":"Independent approver revoked authorization"})).await;
                    assert_eq!(status, StatusCode::OK, "{body}");
                }
                "revoked-drill" => {
                    report["report_id"] = json!(uuid::Uuid::new_v4());
                    report["outcome"] = json!({"status":"revoked"});
                    let private = super::super::logger_qualification::routes().with_state(f.state.clone());
                    assert_eq!(
                        call(private, "/internal/v1/logger-target-qualifications", &verifier, report)
                            .await
                            .0,
                        StatusCode::OK
                    );
                }
                "governance" => {
                    sqlx::query("INSERT INTO governance_artifacts(id,tenant_id,object_kind,logical_key,owner_name,reviewer_name,created_at,updated_at)
                      VALUES($1,$2,'policy_bundle','supervised-execution','owner','reviewer',NOW(),NOW())")
                      .bind(uuid::Uuid::new_v4()).bind(f.auth.tenant_id.as_uuid()).execute(&f.repository.pool).await.unwrap();
                }
                "duplicate" => {
                    f.observer.accept_and_lose_reply.store(true, Ordering::SeqCst);
                    let (original_arrived, resume_original) = f.observer.pause_next_submission();
                    let duplicate = f.call("/v1/executions", &f.auth, request.clone());
                    tokio::pin!(duplicate);
                    tokio::select! {
                        _ = &mut duplicate => panic!("duplicate bypassed the incident lock"),
                        _ = super::races::wait_for_incident_locks(&f.repository, pid, 2) => {}
                    }
                    tx.commit().await.unwrap();
                    // Let the intent owner reach HTTP, then accept the competing request first and lose its reply.
                    original_arrived.await.unwrap();
                    let response = duplicate.await;
                    resume_original.send(()).unwrap();
                    return Some(response);
                }
                _ => unreachable!(),
            }
            tx.commit().await.unwrap();
            None
        };
        let (first, second) = tokio::join!(waiting, perturb);
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM executions WHERE plan_id=$1")
            .bind(plan.id.as_uuid())
            .fetch_one(&f.repository.pool)
            .await
            .unwrap();
        if let Some(second) = second {
            assert_eq!(count, 1);
            assert_eq!(first.0, StatusCode::OK);
            assert_eq!(second.0, StatusCode::CONFLICT);
            assert_eq!(second.1["code"], "executor_unavailable");
            let accepted = f.observer.accepted.lock().unwrap().clone().unwrap();
            assert_eq!(first.1["execution"]["id"], json!(accepted.id));
            let (status, _) = f.call(&format!("/v1/plans/{}/reject",plan.id), &f.approver(),
                json!({"plan_hash":plan.plan_hash,"precondition_hash":plan.compute_precondition_hash().unwrap(),"reason":"Withdraw after the original intent"})).await;
            assert_eq!(status, StatusCode::CONFLICT);
            assert_ne!(
                f.readiness(&f.auth, &selector).await.execution_readiness,
                ActionExecutionReadiness::Satisfied
            );
            *f.clock.lock().unwrap() += Duration::seconds(125);
            let replay = f.call("/v1/executions", &f.auth, request).await;
            assert_eq!(replay.0, StatusCode::OK, "{}", replay.1);
            assert_eq!(replay.1["execution"], json!(accepted));
            assert_eq!(f.observer.reconciliations.load(Ordering::SeqCst), 2);
            f.close_after_writes(1).await;
        } else {
            let expected = if scenario == "governance" {
                StatusCode::FORBIDDEN
            } else {
                StatusCode::CONFLICT
            };
            assert_eq!(first.0, expected, "{scenario}: {}", first.1);
            assert_eq!(count, 0);
            f.close().await;
        }
    }
}
