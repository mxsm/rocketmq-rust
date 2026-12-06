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

use chrono::Duration;
use chrono::Utc;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::IncidentId;
use rocketmq_sre_contracts::OperationsFinding;
use rocketmq_sre_contracts::OperationsReport;
use rocketmq_sre_contracts::OperationsReportWindow;
use rocketmq_sre_contracts::ShiftIncidentGroup;
use rocketmq_sre_contracts::TenantId;

use super::report_repository::OperationsReportRepository;
use super::report_repository::REPORT_SCHEMA;
use super::report_support::mean_error;
use crate::PostgresRepository;
use crate::auth::AuthContext;

fn finding(error: f64) -> OperationsFinding {
    OperationsFinding {
        category: "forecast_error".to_owned(),
        severity: "info".to_owned(),
        title: "forecast".to_owned(),
        cluster_id: ClusterId::new(),
        incident_id: None,
        resource: None,
        detail: format!("window=daily; mae_sample={error}"),
        suggested_owner: "sre".to_owned(),
        observed_at: Utc::now(),
        deep_link: "/forecasts".to_owned(),
    }
}

#[test]
fn computes_report_mae_from_bounded_findings() {
    assert_eq!(mean_error(&[finding(1.0), finding(3.0)]), Some(2.0));
}

#[test]
fn report_schema_is_tenant_scoped() {
    let tenant = TenantId::new();
    let now = Utc::now();
    let report = OperationsReport {
        schema_version: REPORT_SCHEMA.to_owned(),
        tenant_id: tenant,
        window: OperationsReportWindow::Daily,
        window_start: now - Duration::days(1),
        window_end: now,
        generated_at: now,
        worst_clusters: Vec::new(),
        slo_burns: Vec::new(),
        diagnostic_pack_findings: Vec::new(),
        repeat_incidents: Vec::new(),
        forecast_mean_absolute_error: None,
        forecast_errors: Vec::new(),
        source_gaps: Vec::new(),
        partial: false,
        warnings: Vec::new(),
        cluster_mutation_count: 0,
    };

    assert_eq!(report.tenant_id, tenant);
    assert_eq!(report.cluster_mutation_count, 0);
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_shift_handoff_windows_are_independently_bounded_and_scoped() {
    let database_url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").expect("explicit test database");
    let postgres = PostgresRepository::connect(&database_url, 4).await.unwrap();
    let tenant = TenantId::new();
    let cluster = ClusterId::new();
    let excluded = ClusterId::new();
    let other_tenant = TenantId::new();
    let foreign = ClusterId::new();
    for (tenant, cluster) in [(tenant, cluster), (tenant, excluded), (other_tenant, foreign)] {
        sqlx::query("INSERT INTO clusters (id, tenant_id, external_cluster_key, environment, region,
                    rocketmq_version, deployment_mode, owner_name, requested_access_profile, effective_access_profile,
                    onboarding_state)
                 VALUES ($1, $2, $3, 'test', 'local', 'test', 'test', 'handoff', 'read_only', 'read_only', 'ready_read_only')")
            .bind(cluster.as_uuid())
            .bind(tenant.to_string())
            .bind(format!("handoff-{cluster}"))
            .execute(&postgres.pool).await.unwrap();
    }
    sqlx::query(
        "INSERT INTO sre_incidents (id, tenant_id, cluster_id, title, symptom_family, fingerprint, status,
                 severity, owner_name, acknowledged_at, created_by_subject, created_at, updated_at)
                 SELECT gen_random_uuid(), $1, $2, 'older critical incident', 'test', n::text, 'monitoring', 'critical',
                        'on-call', now() - interval '1 day', 'test', now() - interval '2 days', now()
                 FROM generate_series(1, 65) n",
    )
    .bind(tenant.as_uuid())
    .bind(cluster.as_uuid())
    .execute(&postgres.pool)
    .await
    .unwrap();
    let opened = IncidentId::new();
    let closed = IncidentId::new();
    let escalated = IncidentId::new();
    let previously_closed = IncidentId::new();
    let suppressed = IncidentId::new();
    for (tenant, cluster, id, status, age_hours) in [
        (tenant, cluster, opened, "new", 1),
        (tenant, cluster, closed, "resolved", 2),
        (tenant, cluster, escalated, "escalated", 24),
        (tenant, cluster, previously_closed, "resolved", 48),
        (tenant, cluster, suppressed, "new", 25),
        (tenant, excluded, IncidentId::new(), "new", 1),
        (other_tenant, foreign, IncidentId::new(), "new", 1),
    ] {
        sqlx::query(
            "INSERT INTO sre_incidents (id, tenant_id, cluster_id, title, symptom_family, fingerprint, status,
                   severity, owner_name, created_by_subject, created_at, updated_at, suppressed_until)
                   VALUES ($1, $2, $3, 'fixture', 'test', $4, $5, 'info', 'on-call', 'test',
                           now() - $6 * interval '1 hour', now(), CASE WHEN $7 THEN now() + interval '1 hour' END)",
        )
        .bind(id.as_uuid())
        .bind(tenant.as_uuid())
        .bind(cluster.as_uuid())
        .bind(id.to_string())
        .bind(status)
        .bind(f64::from(age_hours))
        .bind(id == suppressed)
        .execute(&postgres.pool)
        .await
        .unwrap();
    }
    for (id, status, minutes) in [
        (closed, "resolved", 20),
        (escalated, "escalated", 30),
        (previously_closed, "resolved", 1440),
    ] {
        sqlx::query(
            "INSERT INTO incident_timeline (event_id, tenant_id, cluster_id, incident_id, event_type, summary,
                  details, correlation_id, actor_subject, occurred_at)
                  VALUES (gen_random_uuid(), $1, $2, $3, 'incident_status_changed', 'transition',
                          jsonb_build_object('from', 'monitoring', 'to', $4::text), gen_random_uuid(), 'test',
                          now() - $5 * interval '1 minute')",
        )
        .bind(tenant.as_uuid())
        .bind(cluster.as_uuid())
        .bind(id.as_uuid())
        .bind(status)
        .bind(f64::from(minutes))
        .execute(&postgres.pool)
        .await
        .unwrap();
    }
    let auth = AuthContext {
        tenant_id: tenant,
        subject: "handoff-reader".to_owned(),
        clusters: BTreeSet::from([cluster, foreign]),
        roles: BTreeSet::from(["rocketmq:diagnose".to_owned()]),
    };
    let reader = OperationsReportRepository::new(postgres.pool);
    let report = reader.shift_handoff(&auth, None).await.unwrap();
    let ids = |findings: &[OperationsFinding]| findings.iter().filter_map(|row| row.incident_id).collect::<Vec<_>>();
    assert_eq!(ids(&report.new_incidents), [opened, closed]);
    assert_eq!(report.unresolved_incidents.len(), 64);
    assert!(!ids(&report.unresolved_incidents).contains(&opened));
    let activity = report.incident_activity.unwrap();
    assert_eq!(ids(&activity.ended_incidents), [closed, escalated]);
    assert_eq!(ids(&activity.awaiting_acknowledgement), [opened]);
    assert_eq!(activity.truncated_groups, [ShiftIncidentGroup::Unresolved]);
    assert!(report.partial);
    assert!(reader.shift_handoff(&auth, Some(excluded)).await.is_err());
}
