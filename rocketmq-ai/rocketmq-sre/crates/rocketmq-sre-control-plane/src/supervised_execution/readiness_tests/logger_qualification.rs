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
use chrono::Duration;
use rocketmq_sre_contracts::{ActionReadinessSource, ActionReadinessState, LoggerTargetIdentity};
use tower::ServiceExt;
use uuid::Uuid;

const INTAKE: &str = "/internal/v1/logger-target-qualifications";

#[tokio::test]
#[ignore = "requires isolated PostgreSQL; signs OIDC requests and reads stored precondition evidence"]
async fn postgres_independent_logger_qualification_expires_revokes_and_fences_target_drift() {
    let mut f = Fixture::new().await;
    f.confirm().await;
    let target = LoggerTargetIdentity {
        instance_id: "isolated-broker-a".into(),
        generation: "ab".repeat(16),
        software_version: "1.2.0".into(),
    };
    *f.observer.logger_target.lock().unwrap() = Some(target.clone());
    f.prepare().await;
    let unqualified = f.readiness(&f.auth, &f.request).await;
    assert_eq!(unqualified.stages.qualification.state, ActionReadinessState::Unknown);
    let mut verifier = f.auth.clone();
    verifier.subject = "independent-observer".into();
    verifier.roles = ["logger_qualification_verifier".into()].into_iter().collect();
    let private = super::super::logger_qualification::routes().with_state(f.state.clone());
    let now = *f.clock.lock().unwrap();
    let mut report = json!({"tenant_id":f.auth.tenant_id,"cluster_id":f.request.cluster_id,"report_id":Uuid::new_v4(),
        "descriptor_version":f.request.descriptor_version,"target_scope_digest":unqualified.binding.target_scope_digest,"target":target,
        "report_digest":format!("sha256:{}","c".repeat(64)),"observed_at":now-Duration::seconds(3),
        "outcome":{"status":"passed","valid_until":now+Duration::seconds(70),"drill":{"performed_by":"exercise-operator",
            "before_level":"INFO","override_level":"DEBUG","restored_level":"INFO","active_operation_id":"restore-drill-01",
            "last_completed_operation_id":"restore-drill-01","override_active_after_restore":false,
            "applied_at":now-Duration::seconds(80),"restored_at":now-Duration::seconds(5)}}});
    let public = f
        .router()
        .oneshot(
            axum::http::Request::post(INTAKE)
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(public.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        call(private.clone(), INTAKE, &f.auth, report.clone()).await.0,
        StatusCode::FORBIDDEN
    );
    let mut self_report = report.clone();
    self_report["outcome"]["drill"]["performed_by"] = json!(verifier.subject);
    assert_eq!(
        call(private.clone(), INTAKE, &verifier, self_report).await.0,
        StatusCode::FORBIDDEN
    );
    let mut incomplete = report.clone();
    incomplete["outcome"]["drill"]["restored_level"] = json!("DEBUG");
    assert_eq!(
        call(private.clone(), INTAKE, &verifier, incomplete).await.0,
        StatusCode::BAD_REQUEST
    );
    let mut other_scope = report.clone();
    other_scope["tenant_id"] = json!(rocketmq_sre_contracts::TenantId::new());
    assert_eq!(
        call(private.clone(), INTAKE, &verifier, other_scope).await.0,
        StatusCode::FORBIDDEN
    );
    // A completed drill on the same address under another binary or workload cannot qualify this one.
    for (key, value) in [
        ("instance_id", "isolated-broker-b"),
        ("software_version", "1.2.1"),
        ("generation", "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"),
    ] {
        let mut other = report.clone();
        other["report_id"] = json!(Uuid::new_v4());
        other["target"][key] = json!(value);
        assert_eq!(call(private.clone(), INTAKE, &verifier, other).await.0, StatusCode::OK);
        assert_eq!(
            f.readiness(&f.auth, &f.request).await.stages.qualification.state,
            ActionReadinessState::Unknown
        );
    }
    // Even an exclusively verifier-role token cannot certify a later request by the same subject.
    let mut same_actor = verifier.clone();
    same_actor.subject = f.auth.subject.clone();
    let mut own = report.clone();
    own["report_id"] = json!(Uuid::new_v4());
    own["observed_at"] = json!(now - Duration::seconds(4));
    assert_eq!(call(private.clone(), INTAKE, &same_actor, own).await.0, StatusCode::OK);
    assert_eq!(
        f.readiness(&f.auth, &f.request).await.stages.qualification.state,
        ActionReadinessState::Unknown
    );
    let first = call(private.clone(), INTAKE, &verifier, report.clone()).await;
    assert_eq!(first.0, StatusCode::OK, "{}", first.1);
    assert_eq!(call(private.clone(), INTAKE, &verifier, report.clone()).await, first);
    let mut collision = report.clone();
    collision["report_digest"] = json!(format!("sha256:{}", "f".repeat(64)));
    assert_eq!(
        call(private.clone(), INTAKE, &verifier, collision).await.0,
        StatusCode::CONFLICT
    );
    let qualified = f.readiness(&f.auth, &f.request).await;
    for stage in [&qualified.stages.qualification, &qualified.stages.compensation] {
        assert_eq!(stage.state, ActionReadinessState::Satisfied);
        assert_eq!(stage.source, ActionReadinessSource::IndependentLoggerDrill);
        assert_eq!(
            stage.valid_until.unwrap().timestamp(),
            (now + Duration::seconds(70)).timestamp()
        );
    }
    assert_ne!(qualified.binding.binding_digest, unqualified.binding.binding_digest);
    *f.clock.lock().unwrap() = now + Duration::seconds(71);
    assert_eq!(
        f.readiness(&f.auth, &f.request).await.stages.qualification.state,
        ActionReadinessState::Unknown
    );
    *f.clock.lock().unwrap() = now;
    report["report_id"] = json!(Uuid::new_v4());
    report["outcome"] = json!({"status":"revoked"});
    assert_eq!(
        call(private.clone(), INTAKE, &verifier, report.clone()).await.0,
        StatusCode::OK
    );
    let withdrawn = f.readiness(&f.auth, &f.request).await;
    assert_eq!(withdrawn.stages.compensation.state, ActionReadinessState::Unknown);
    let records: i64 =
        sqlx::query_scalar("SELECT count(*) FROM logger_target_qualifications WHERE tenant_id=$1 AND cluster_id=$2")
            .bind(f.auth.tenant_id.as_uuid())
            .bind(f.request.cluster_id.as_uuid())
            .fetch_one(&f.repository.pool)
            .await
            .unwrap();
    assert_eq!(records, 6);
    assert_eq!(f.observer.writes.load(Ordering::SeqCst), 0);
    f.close().await;
}
