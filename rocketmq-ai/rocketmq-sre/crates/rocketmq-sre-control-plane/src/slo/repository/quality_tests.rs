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

use chrono::DateTime;
use chrono::TimeDelta;
use chrono::Timelike;
use rocketmq_sre_contracts::BurnRateWindowResult;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::FleetHealthReport;
use rocketmq_sre_contracts::HealthSnapshotId;
use rocketmq_sre_contracts::IncidentHealthSummary;
use rocketmq_sre_contracts::SliHealth;
use rocketmq_sre_contracts::TenantId;

use super::*;
use crate::alerting::AlertingService;
use crate::connector_channel::PostgresConnectorChannelService;
use crate::evidence::EvidenceBlobStore;
use crate::evidence::EvidenceService;
use crate::slo::SloConfiguration;
use crate::slo::SloService;
use crate::workflow::WorkflowEventBus;
use crate::workflow::WorkflowService;

struct Fixture {
    repo: PostgresRepository,
    service: SloService,
    auth: AuthContext,
    observed: DateTime<Utc>,
}

impl Fixture {
    async fn new() -> Self {
        let url = std::env::var("ROCKETMQ_SRE_TEST_DATABASE_URL").unwrap();
        let repo = PostgresRepository::connect(&url, 4).await.unwrap();
        let workflow = WorkflowService::new(repo.clone(), WorkflowEventBus::new(16));
        let service = SloService::new(
            repo.clone(),
            PostgresConnectorChannelService::postgres(repo.clone(), "quality-fixture").unwrap(),
            EvidenceService::new(repo.clone(), EvidenceBlobStore::in_memory(65_536)),
            AlertingService::new(repo.clone(), workflow).unwrap(),
        )
        .unwrap();
        let auth = AuthContext {
            tenant_id: TenantId::new(),
            subject: "quality-test".into(),
            clusters: Default::default(),
            roles: ["rocketmq:read".to_owned()].into(),
        };
        Self {
            repo,
            service,
            auth,
            observed: Utc::now().with_nanosecond(0).unwrap() - TimeDelta::seconds(5),
        }
    }

    async fn cluster(&mut self, region: &str) -> ClusterId {
        let id = ClusterId::new();
        sqlx::query(
            "INSERT INTO clusters (id, tenant_id, external_cluster_key, environment,
                region, rocketmq_version, deployment_mode, owner_name, onboarding_state)
             VALUES ($1, $2, $3, 'test', $4, 'test', 'test', 'slo-test', 'ready_read_only')",
        )
        .bind(id.as_uuid())
        .bind(self.auth.tenant_id.to_string())
        .bind(format!("quality-{id}"))
        .bind(region)
        .execute(&self.repo.pool)
        .await
        .unwrap();
        self.auth.clusters.insert(id);
        id
    }

    async fn save(&self, report: &ClusterHealthReport) {
        self.repo.store_health_snapshot(&self.auth, report).await.unwrap();
    }

    async fn quality(&self, region: Option<&str>) -> Value {
        let projection = self.service.fleet_health_quality(&self.auth, region).await.unwrap();
        let json = serde_json::to_value(projection).unwrap();
        assert_eq!(json["schema_version"], "rocketmq-sre.fleet-health-quality.v1");
        assert_eq!(
            json["policy_version"],
            SloConfiguration::embedded().unwrap().algorithm_version
        );
        let evaluated: DateTime<Utc> = serde_json::from_value(json["evaluated_at"].clone()).unwrap();
        assert!(evaluated > self.observed);
        json
    }

    fn report(&self, cluster_id: ClusterId) -> ClusterHealthReport {
        let config = SloConfiguration::embedded().unwrap();
        let evidence = EvidenceId::new();
        let windows = config
            .slo_policy
            .windows
            .iter()
            .map(|w| BurnRateWindowResult {
                window_id: w.id.clone(),
                short_window_seconds: w.short_window_seconds,
                long_window_seconds: w.long_window_seconds,
                short_burn_rate: Some(0.1),
                long_burn_rate: Some(0.2),
                threshold: w.threshold,
                severity: w.severity,
                triggered: false,
                data_quality: HealthDataQuality::Complete,
                observed_at: Some(self.observed - TimeDelta::seconds(55)),
                evidence_ids: vec![evidence],
                reason_codes: vec![],
            })
            .collect();
        let policy = config.slo_policy.slis.iter().find(|s| s.id == "disk_capacity").unwrap();
        ClusterHealthReport {
            schema_version: "rocketmq-sre.cluster-health.v1".into(),
            id: HealthSnapshotId::new(),
            tenant_id: self.auth.tenant_id,
            cluster_id,
            score: Some(100),
            status: HealthStatus::Healthy,
            data_quality: HealthDataQuality::Complete,
            operational_state: HealthOperationalState::Normal,
            dimensions: vec![],
            slis: vec![SliHealth {
                id: policy.id.clone(),
                display_name: policy.display_name.clone(),
                dimension: policy.dimension,
                objective: policy.objective,
                status: HealthStatus::Healthy,
                data_quality: HealthDataQuality::Complete,
                windows,
                evidence_ids: vec![evidence],
                reason_codes: vec![],
            }],
            incident_summary: IncidentHealthSummary {
                active_incidents: 0,
                critical_incidents: 0,
                unassigned_incidents: 0,
                last_alert_at: None,
            },
            triggered_sli_ids: vec![],
            evidence_ids: vec![evidence],
            recent_changes: vec![],
            algorithm_version: config.algorithm_version,
            model_adjustment_supported: false,
            execution_eligible: false,
            observed_at: self.observed,
        }
    }
}

fn hit(sli: &mut SliHealth) {
    let fast = sli.windows.iter_mut().find(|w| w.window_id == "fast").unwrap();
    fast.short_burn_rate = Some(fast.threshold);
    fast.long_burn_rate = Some(fast.threshold);
    fast.triggered = true;
    sli.status = HealthStatus::Critical;
}

fn row(fleet: &Value, id: ClusterId) -> &Value {
    let row = fleet["clusters"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["cluster_id"] == json!(id))
        .unwrap();
    assert_eq!(row["external_cluster_key"], format!("quality-{id}"));
    for key in [
        "region",
        "report_present",
        "report_observed_at",
        "source_observed_at",
        "capacity_state",
        "partial",
        "missing_reasons",
    ] {
        assert!(row.get(key).is_some(), "missing {key}");
    }
    row
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_health_quality_keeps_real_observations_and_filters_before_projection() {
    let mut f = Fixture::new().await;
    let clear = f.cluster("west").await;
    let risk = f.cluster("east").await;
    let missing = f.cluster("east").await;
    let denied = f.cluster("east").await;
    let retired = f.cluster("east").await;
    let foreign = f.cluster("east").await;
    f.auth.clusters.remove(&denied);
    sqlx::query("UPDATE clusters SET onboarding_state = 'offboarded' WHERE id = $1")
        .bind(retired.as_uuid())
        .execute(&f.repo.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE clusters SET tenant_id = $1 WHERE id = $2")
        .bind(TenantId::new().to_string())
        .bind(foreign.as_uuid())
        .execute(&f.repo.pool)
        .await
        .unwrap();

    let mut newest = f.report(clear);
    // Store pressure alone cannot trigger a capacity alarm.
    let mut pressure = newest.slis[0].clone();
    pressure.id = "flush_dispatch".into();
    pressure.display_name = "Flush and dispatch pressure".into();
    hit(&mut pressure);
    newest.triggered_sli_ids.push(pressure.id.clone());
    newest.slis.push(pressure);
    newest.status = HealthStatus::Critical;
    f.save(&newest).await;
    let mut older = f.report(clear);
    older.observed_at -= TimeDelta::seconds(10);
    hit(&mut older.slis[0]);
    f.save(&older).await;

    let mut incomplete = f.report(risk);
    hit(&mut incomplete.slis[0]);
    incomplete.slis[0].windows.retain(|w| w.window_id != "slow");
    incomplete.slis[0].data_quality = HealthDataQuality::Partial;
    incomplete.data_quality = HealthDataQuality::Partial;
    incomplete.status = HealthStatus::Critical;
    incomplete.triggered_sli_ids.push("disk_capacity".into());
    f.save(&incomplete).await;
    let fleet = f.quality(None).await;
    assert_eq!(fleet["partial"], true);
    assert_eq!(fleet["clusters"].as_array().unwrap().len(), 3);
    let good = row(&fleet, clear);
    assert_eq!(good["capacity_state"], "clear");
    assert_eq!(good["partial"], false);
    assert_eq!(good["report_present"], true);
    assert_eq!(good["report_observed_at"], json!(newest.observed_at));
    assert_eq!(good["source_observed_at"], json!(f.observed - TimeDelta::seconds(55)));
    assert_eq!(good["missing_reasons"], json!([]));
    let danger = row(&fleet, risk);
    assert_eq!(danger["capacity_state"], "risk");
    assert_eq!(danger["partial"], true);
    assert!(
        danger["missing_reasons"]
            .as_array()
            .unwrap()
            .contains(&json!("window_missing"))
    );
    let absent = row(&fleet, missing);
    assert_eq!(absent["capacity_state"], "unknown");
    assert_eq!(absent["report_present"], false);
    assert_eq!(absent["report_observed_at"], Value::Null);
    assert_eq!(absent["source_observed_at"], Value::Null);
    assert_eq!(absent["missing_reasons"], json!(["report_missing"]));

    let west = f.quality(Some("west")).await;
    assert_eq!(west["clusters"], json!([good]));
    assert_eq!(west["partial"], false);
    let legacy = f.service.fleet_report(&f.auth, None).await.unwrap();
    let parsed: FleetHealthReport = serde_json::from_value(serde_json::to_value(legacy).unwrap()).unwrap();
    assert_eq!(parsed.schema_version, "rocketmq-sre.fleet-health.v1");
    assert_eq!(parsed.cluster_count, 3);
    let synthetic = parsed.clusters.iter().find(|c| c.cluster_id == missing).unwrap();
    assert_eq!(synthetic.observed_at, parsed.observed_at);
    assert_eq!(synthetic.critical_incidents, 0);
    assert!(absent.get("critical_incidents").is_none());
}

#[tokio::test]
#[ignore = "requires ROCKETMQ_SRE_TEST_DATABASE_URL pointing to an isolated PostgreSQL database"]
async fn postgres_health_quality_isolates_invalid_latest_rows_and_unverified_capacity() {
    let mut f = Fixture::new().await;
    let healthy = f.cluster("test").await;
    f.save(&f.report(healthy)).await;
    let empty = f.cluster("test").await;
    let mut report = f.report(empty);
    report.slis.clear();
    f.save(&report).await;
    let stale = f.cluster("test").await;
    let mut report = f.report(stale);
    hit(&mut report.slis[0]);
    for window in &mut report.slis[0].windows {
        window.observed_at = Some(f.observed - TimeDelta::minutes(10));
    }
    f.save(&report).await;
    let unverified = f.cluster("test").await;
    let mut report = f.report(unverified);
    report.algorithm_version = "unknown-policy".into();
    f.save(&report).await;

    let mut invalid = vec![];
    for field in ["malformed", "tenant_id", "cluster_id", "schema_version"] {
        let id = f.cluster("test").await;
        let mut older = f.report(id);
        older.observed_at -= TimeDelta::seconds(10);
        f.save(&older).await;
        let latest = f.report(id);
        f.save(&latest).await;
        let mut body = json!(latest);
        match field {
            "tenant_id" => body[field] = json!(TenantId::new()),
            "cluster_id" => body[field] = json!(healthy),
            "schema_version" => body[field] = json!("rocketmq-sre.cluster-health.v99"),
            _ => body = json!({"malformed": true}),
        }
        sqlx::query("UPDATE cluster_health_snapshots SET report = $2 WHERE id = $1")
            .bind(latest.id.as_uuid())
            .bind(body)
            .execute(&f.repo.pool)
            .await
            .unwrap();
        invalid.push(id);
    }
    let fleet = f.quality(None).await;
    assert_eq!(fleet["partial"], true);
    assert_eq!(row(&fleet, healthy)["capacity_state"], "clear");
    for (id, reason) in [
        (empty, "capacity_missing"),
        (stale, "window_stale"),
        (unverified, "policy_mismatch"),
    ] {
        let cluster = row(&fleet, id);
        assert_eq!(cluster["capacity_state"], "unknown");
        assert_eq!(cluster["partial"], true);
        assert_eq!(cluster["report_present"], true);
        assert_eq!(cluster["missing_reasons"], json!([reason]));
    }
    assert_eq!(row(&fleet, empty)["source_observed_at"], Value::Null);
    assert_eq!(row(&fleet, unverified)["source_observed_at"], Value::Null);
    assert_eq!(
        row(&fleet, stale)["source_observed_at"],
        json!(f.observed - TimeDelta::minutes(10))
    );
    // Never replace a bad latest row with a previously green snapshot.
    for id in invalid {
        let cluster = row(&fleet, id);
        assert_eq!(cluster["report_present"], true);
        assert_eq!(cluster["capacity_state"], "unknown");
        assert_eq!(cluster["source_observed_at"], Value::Null);
        assert!(!cluster["missing_reasons"].as_array().unwrap().is_empty());
    }
}
