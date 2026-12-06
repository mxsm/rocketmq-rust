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
use crate::finops::measurements::RecordMeasurement;

#[tokio::test]
#[ignore = "requires migrated Docker PostgreSQL for case-bound workload records"]
async fn postgres_execution_workload_requires_independent_comparable_traffic_after_effect() {
    let mut f = Fixture::new().await;
    f.confirm().await;
    f.prepare().await;
    let plan = f.draft().await;
    let case = InvestigationId::new();
    let opened = chrono::Utc::now() - Duration::hours(2);
    sqlx::query("INSERT INTO investigations(id,tenant_id,cluster_id,incident_id,title,symptom_family,fingerprint,status,created_by_subject,created_at,updated_at)
        VALUES ($1,$2,$3,$4,'Workload qualification','lag','workload-qualification','open','case-owner',$5,$5)")
        .bind(case.as_uuid()).bind(plan.tenant_id.as_uuid()).bind(plan.cluster_id.as_uuid()).bind(f.incident_id.as_uuid())
        .bind(opened).execute(&f.repository.pool).await.unwrap();
    let mut reviewer = f.auth.clone();
    reviewer.subject = "independent-workload-ledger".into();
    let anchor = *f.clock.lock().unwrap() - Duration::minutes(15);
    *f.clock.lock().unwrap() = anchor;
    for (scenario, expected, reason) in [
        ("no-evidence", "unknown", "independent_business_observation_missing"),
        ("zero", "unknown", "workload_traffic_missing"),
        ("failed-compensation", "not_satisfied", "workload_objective_missed"),
        ("miss", "not_satisfied", "workload_objective_missed"),
        ("baseline-absent", "unknown", "workload_baseline_missing"),
        ("changed-population", "unknown", "workload_baseline_missing"),
        ("different-window", "unknown", "workload_window_incomparable"),
        ("recovered", "satisfied", "workload_objective_met_after_degradation"),
        ("no-degradation", "observed", "workload_healthy_at_baseline"),
        ("stale-after-retry", "unknown", "workload_observation_before_effect"),
        ("exempt", "not_observed", "workload_not_applicable"),
    ] {
        *f.clock.lock().unwrap() = anchor;
        let exec = terminal(
            &f,
            &plan,
            if scenario == "failed-compensation" {
                "escalated"
            } else {
                "succeeded"
            },
        )
        .await;
        let intent = attempt(&f, &exec, false).await;
        let (proof, evidence) = verification(&f, &exec, &intent, "valid");
        store_verification(&f, &exec, &intent, proof, evidence).await;
        if scenario == "failed-compensation" {
            *f.clock.lock().unwrap() = anchor + Duration::milliseconds(500);
            failed_inverse(&f, &exec).await;
            sqlx::query("INSERT INTO audit_events(event_id,tenant_id,cluster_id,correlation_id,event_kind,actor_subject,actor_role,resource_kind,resource_id,reason_code,details,event_snapshot,occurred_at)
                VALUES(gen_random_uuid(),$1,$2,$3,'manual_takeover_required','fixture','executor','execution',$4,'rollback_failed','{}','{}',$5)")
                .bind(plan.tenant_id.as_uuid()).bind(plan.cluster_id.as_uuid()).bind(exec.correlation_id.as_uuid()).bind(exec.id.to_string()).bind(anchor).execute(&f.repository.pool).await.unwrap();
        }
        let binding = json!({"execution_id":exec.id,"plan_step_id":plan.steps[0].id,"population_ref":"checkout"});
        let record = |source: &str, fact: Value| -> RecordMeasurement {
            serde_json::from_value(json!({"cluster_id":plan.cluster_id,"investigation_id":case,
                "source_ref":format!("qual/{scenario}/{source}"),"fact":fact}))
            .unwrap()
        };
        let sli = |phase: &str, start, end, good: u32, total: u32, pop: &str| {
            let mut bound = binding.clone();
            bound["population_ref"] = json!(pop);
            json!({"kind":"workload_sli","execution":{"phase":phase,"binding":bound},"objective_ref":"completed-requests",
                "window_start":start,"window_end":end,"good":good,"total":total,"target_basis_points":9900})
        };
        let baseline = record(
            "before",
            sli(
                "baseline",
                intent.intended_at - Duration::minutes(1),
                intent.intended_at,
                if scenario == "no-degradation" { 100 } else { 70 },
                100,
                "checkout",
            ),
        );
        assert!(
            f.state.finops.record_measurement(&f.auth, &baseline).await.is_err(),
            "requester must be independent"
        );
        let mut wrong = record(
            "foreign",
            sli(
                "baseline",
                intent.intended_at - Duration::minutes(1),
                intent.intended_at,
                80,
                100,
                "checkout",
            ),
        );
        wrong.fact = serde_json::from_value({
            let mut fact = json!(wrong.fact);
            fact["execution"]["binding"]["plan_step_id"] = json!(PlanStepId::new());
            fact
        })
        .unwrap();
        assert!(
            f.state.finops.record_measurement(&reviewer, &wrong).await.is_err(),
            "foreign step rejected"
        );
        if scenario == "exempt" {
            let exemption = record(
                "inapplicable",
                json!({"kind":"workload_inapplicable","binding":binding,
                "reason":"isolated_diagnostic_target","objective_ref":"completed-requests"}),
            );
            sqlx::query("UPDATE clusters SET environment='production' WHERE id=$1")
                .bind(plan.cluster_id.as_uuid())
                .execute(&f.repository.pool)
                .await
                .unwrap();
            assert!(f.state.finops.record_measurement(&reviewer, &exemption).await.is_err());
            sqlx::query("UPDATE clusters SET environment='test' WHERE id=$1")
                .bind(plan.cluster_id.as_uuid())
                .execute(&f.repository.pool)
                .await
                .unwrap();
            f.state.finops.record_measurement(&reviewer, &exemption).await.unwrap();
        } else if scenario != "no-evidence" {
            if scenario != "baseline-absent" {
                f.state.finops.record_measurement(&reviewer, &baseline).await.unwrap();
            }
            let start = anchor + Duration::seconds(1);
            let outcome = record(
                "after",
                sli(
                    "outcome",
                    start,
                    start + Duration::minutes(if scenario == "different-window" { 2 } else { 1 }),
                    if matches!(scenario, "miss" | "failed-compensation") {
                        80
                    } else if scenario == "zero" {
                        0
                    } else {
                        99
                    },
                    if scenario == "zero" { 0 } else { 100 },
                    if scenario == "changed-population" {
                        "other"
                    } else {
                        "checkout"
                    },
                ),
            );
            let first = f.state.finops.record_measurement(&reviewer, &outcome).await.unwrap();
            assert_eq!(
                f.state.finops.record_measurement(&reviewer, &outcome).await.unwrap().id,
                first.id
            );
            if scenario == "stale-after-retry" {
                *f.clock.lock().unwrap() = anchor + Duration::minutes(5);
                attempt(&f, &exec, true).await;
            }
        }
        *f.clock.lock().unwrap() = chrono::Utc::now() + Duration::seconds(2);
        let (status, view) = f.get(&format!("/v1/executions/{}/observation", exec.id), &f.auth).await;
        assert_eq!(status, StatusCode::OK, "{view}");
        assert_eq!(
            view["business_recovery"]["state"], expected,
            "{scenario}: {}",
            view["business_recovery"]
        );
        if scenario == "changed-population" {
            assert!(matches!(
                view["business_recovery"]["reason_codes"][0].as_str(),
                Some("workload_baseline_missing" | "workload_observation_before_effect")
            ));
        } else {
            assert_eq!(view["business_recovery"]["reason_codes"][0], reason, "{scenario}");
        }
        if scenario == "failed-compensation" {
            assert_eq!(view["manual_takeover"]["state"], "observed");
            assert_eq!(view["steps"][0]["compensation"]["state"], "not_satisfied");
        }
        assert_eq!(view["steps"][0]["verifications"][0]["recorded_outcome"], "succeeded");
    }
    f.close().await;
}
