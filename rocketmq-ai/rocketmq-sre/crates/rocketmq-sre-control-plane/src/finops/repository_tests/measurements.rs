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

use chrono::{DateTime, Duration, Utc};
use rocketmq_sre_contracts::{EvidenceId, InvestigationId};

use super::{FinOpsFixture, FinOpsService, PostgresRepository, operator_auth, seed_fixture};
use crate::finops::measurements::{MeasurementFact, MeasurementWindow, RecordMeasurement};

#[tokio::test]
#[ignore = "requires an isolated migrated PostgreSQL database"]
async fn postgres_independent_measurements_preserve_coverage_and_provenance() {
    let database = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
    let repo = PostgresRepository::connect(&database, 8).await.unwrap();
    let fixture = seed_fixture(&repo).await;
    let scope = operator_auth(fixture.tenant_id, fixture.cluster_id);
    let mut reviewer = scope.clone();
    reviewer.subject = "independent-reviewer".into();
    let service = FinOpsService::new(repo.clone());
    let opened = Utc::now() - Duration::hours(2);
    let case = seed_case(&repo, fixture, opened, &scope.subject).await;
    let other = seed_case(&repo, fixture, opened, &scope.subject).await;
    sqlx::query("INSERT INTO sre_incidents(id,tenant_id,cluster_id,investigation_id,title,symptom_family,fingerprint,status,severity,
        created_by_subject,created_at,updated_at) VALUES(gen_random_uuid(),$1,$2,$3,'test','lag','test','escalated','critical','synthetic',$4,$4)")
        .bind(fixture.tenant_id.as_uuid()).bind(fixture.cluster_id.as_uuid()).bind(case.as_uuid()).bind(opened).execute(&repo.pool).await.unwrap();
    let request = |investigation_id, source_ref: &str, fact| RecordMeasurement {
        cluster_id: fixture.cluster_id,
        investigation_id,
        source_ref: source_ref.to_owned(),
        fact,
    };
    let window = MeasurementWindow {
        cluster_id: fixture.cluster_id,
        from: opened - Duration::minutes(1),
        to: opened + Duration::hours(2),
    };
    let effort = request(
        case,
        "ticket/time-1",
        MeasurementFact::OperatorTime {
            from: opened + Duration::minutes(2),
            to: opened + Duration::minutes(7),
        },
    );
    let (one, two) = tokio::join!(
        service.record_measurement(&scope, &effort),
        service.record_measurement(&scope, &effort)
    );
    assert_eq!(one.unwrap().id, two.unwrap().id);
    let overlap = request(
        other,
        "ticket/time-other",
        MeasurementFact::OperatorTime {
            from: opened + Duration::minutes(6),
            to: opened + Duration::minutes(9),
        },
    );
    assert!(service.record_measurement(&scope, &overlap).await.is_err());
    let evidence = EvidenceId::new();
    let useful = request(
        case,
        "review/useful",
        MeasurementFact::UsefulEvidence { evidence_id: evidence },
    );
    assert!(service.record_measurement(&reviewer, &useful).await.is_err());
    sqlx::query("INSERT INTO evidence_snapshots(id,query_id,correlation_id,tenant_id,cluster_id,investigation_id,schema_family,schema_major,schema_minor,
        source,resource,time_range_start,time_range_end,observed_at,collected_at,freshness_seconds,coverage,sensitivity,partial,inline_content,content_hash,query_hash,content_digest)
        VALUES($1,gen_random_uuid(),gen_random_uuid(),$2,$3,$4,'synthetic',1,0,'prometheus','consumer/g',$5,$5,$5,$5,0,'complete','internal',false,'{}',
        'sha256:'||repeat('a',64),'sha256:'||repeat('b',64),'sha256:'||repeat('c',64))")
        .bind(evidence.as_uuid()).bind(fixture.tenant_id.as_uuid()).bind(fixture.cluster_id.as_uuid()).bind(case.as_uuid()).bind(opened+Duration::minutes(4))
        .execute(&repo.pool).await.unwrap();
    assert!(service.record_measurement(&scope, &useful).await.is_err());
    service.record_measurement(&reviewer, &useful).await.unwrap();
    let decision = request(
        case,
        "review/verdict",
        MeasurementFact::Actionability { actionable: true },
    );
    service.record_measurement(&reviewer, &decision).await.unwrap();
    let conflict = request(
        case,
        "review/verdict",
        MeasurementFact::Actionability { actionable: false },
    );
    assert!(service.record_measurement(&reviewer, &conflict).await.is_err());
    service
        .record_measurement(
            &reviewer,
            &request(
                other,
                "review/no-action",
                MeasurementFact::Actionability { actionable: false },
            ),
        )
        .await
        .unwrap();
    let sli = |id: &str, objective: &str, start, end, good, total| {
        request(
            case,
            id,
            MeasurementFact::WorkloadSli {
                execution: None,
                objective_ref: objective.to_owned(),
                window_start: opened + Duration::minutes(start),
                window_end: opened + Duration::minutes(end),
                good,
                total,
                target_basis_points: 9900,
            },
        )
    };
    for observation in [
        sli("sli/bad", "group-A", 5, 10, 80, 100),
        sli("sli/idle", "group-A", 10, 15, 0, 0),
        sli("sli/unrelated", "group-B", 10, 15, 100, 100),
    ] {
        service.record_measurement(&reviewer, &observation).await.unwrap();
    }
    let first = service.measured_report(&scope, &window).await.unwrap();
    assert_eq!(
        (
            first.summary.investigations,
            first.summary.useful_p50_seconds,
            first.summary.measured_operator_seconds
        ),
        (2, Some(240), Some(300))
    );
    assert_eq!(
        (
            first.summary.recovered_cases,
            first.summary.adjudicated_cases,
            first.summary.actionable_cases
        ),
        (0, 2, 1)
    );
    assert_eq!(first.summary.usd_micros_per_actionable_case, None);
    let at = opened + Duration::hours(1);
    service
        .record_measurement(&reviewer, &sli("sli/restored", "group-A", 15, 20, 100, 100))
        .await
        .unwrap();
    service
        .record_measurement(
            &scope,
            &request(
                case,
                "bill/case",
                MeasurementFact::ProviderInvoice {
                    as_of: at,
                    usd_micros: 120,
                },
            ),
        )
        .await
        .unwrap();
    assert_eq!(
        service
            .measured_report(&scope, &window)
            .await
            .unwrap()
            .summary
            .usd_micros_per_actionable_case,
        None
    );
    service
        .record_measurement(
            &scope,
            &request(
                other,
                "bill/other",
                MeasurementFact::ProviderInvoice {
                    as_of: at,
                    usd_micros: 80,
                },
            ),
        )
        .await
        .unwrap();
    let final_report = service.measured_report(&scope, &window).await.unwrap();
    assert_eq!(final_report.summary.recovery_p50_seconds, Some(1200));
    assert_eq!(
        final_report.summary.usd_micros_per_actionable_case.as_deref(),
        Some("200")
    );
    let history = service
        .measurement_history(&scope, fixture.cluster_id, case)
        .await
        .unwrap();
    assert!(
        history
            .items
            .iter()
            .any(|item| item.source_ref == "review/useful" && item.recorded_by == reviewer.subject)
    );
    let other_scope = seed_fixture(&repo).await;
    let outsider = operator_auth(other_scope.tenant_id, other_scope.cluster_id);
    assert!(service.measured_report(&outsider, &window).await.is_err());
    assert!(
        service
            .measurement_history(&outsider, other_scope.cluster_id, case)
            .await
            .is_err()
    );
    let same_cluster = operator_auth(other_scope.tenant_id, fixture.cluster_id);
    assert_eq!(
        service
            .measured_report(&same_cluster, &window)
            .await
            .unwrap()
            .summary
            .investigations,
        0
    );
    assert!(service.record_measurement(&same_cluster, &decision).await.is_err());
}

async fn seed_case(
    repo: &PostgresRepository,
    scope: FinOpsFixture,
    opened: DateTime<Utc>,
    owner: &str,
) -> InvestigationId {
    let id = InvestigationId::new();
    sqlx::query("INSERT INTO investigations(id,tenant_id,cluster_id,title,symptom_family,fingerprint,status,created_by_subject,created_at,updated_at)
        VALUES ($1,$2,$3,'test','lag','test','open',$4,$5,$5)")
        .bind(id.as_uuid()).bind(scope.tenant_id.as_uuid()).bind(scope.cluster_id.as_uuid()).bind(owner).bind(opened).execute(&repo.pool).await.unwrap();
    id
}
