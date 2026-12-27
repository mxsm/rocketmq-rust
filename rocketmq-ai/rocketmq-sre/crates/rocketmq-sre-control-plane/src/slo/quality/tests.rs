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

use chrono::{TimeDelta, TimeZone};
use serde_json::json;

use super::*;

fn now() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 27, 12, 0, 0).unwrap()
}

fn tenant() -> TenantId {
    TenantId::from_uuid(Uuid::from_u128(1))
}

fn snapshot(config: &SloConfiguration) -> FleetHealthSnapshot {
    let id = Uuid::new_v4();
    let cluster = ClusterId::new();
    let report_at = now() - TimeDelta::nanoseconds(123);
    let windows: Vec<_> = config
        .slo_policy
        .windows
        .iter()
        .map(|w| {
            json!({
                "window_id": w.id,
                "short_window_seconds": w.short_window_seconds,
                "long_window_seconds": w.long_window_seconds,
                "severity": w.severity,
                "threshold": w.threshold,
                "short_burn_rate": 0.2,
                "long_burn_rate": 0.1,
                "data_quality": "complete",
                "triggered": false,
                "observed_at": now() - TimeDelta::minutes(1),
            })
        })
        .collect();
    FleetHealthSnapshot {
        cluster_id: cluster,
        external_cluster_key: "test".into(),
        region: "local".into(),
        report_id: Some(id),
        report_algorithm: Some(config.algorithm_version.clone()),
        report_observed_at: DateTime::from_timestamp_micros(report_at.timestamp_micros()),
        report: Some(json!({
            "schema_version": HEALTH_SCHEMA_VERSION,
            "tenant_id": tenant(),
            "cluster_id": cluster,
            "id": id,
            "algorithm_version": config.algorithm_version,
            "observed_at": report_at,
            "triggered_sli_ids": ["flush_dispatch", "broker_tps"],
            "slis": [
                {"id": "flush_dispatch", "dimension":"store", "windows":[{"triggered":true}]},
                {"id": DISK, "dimension":"store", "objective":0.99, "windows":windows},
            ]
        })),
    }
}

fn disk(row: &mut FleetHealthSnapshot) -> &mut Value {
    &mut row.report.as_mut().unwrap()["slis"][1]
}

fn trigger(window: &mut Value) {
    window["short_burn_rate"] = window["threshold"].clone();
    window["long_burn_rate"] = window["threshold"].clone();
    window["triggered"] = json!(true);
}

fn check(
    config: &SloConfiguration,
    row: FleetHealthSnapshot,
    state: CapacityState,
    reasons: &[Reason],
) -> ClusterHealthQuality {
    let projected = project(config, tenant(), vec![row], now());
    let cluster = projected.clusters.into_iter().next().unwrap();
    assert_eq!(cluster.capacity_state, state);
    assert_eq!(cluster.missing_reasons, reasons.iter().copied().collect());
    assert_eq!(cluster.partial, !reasons.is_empty());
    assert_eq!(projected.partial, cluster.partial);
    cluster
}

#[test]
fn quality_distinguishes_missing_reports_empty_slis_and_absent_sample_time() {
    let config = SloConfiguration::embedded().unwrap();
    let mut missing = snapshot(&config);
    missing.report = None;
    missing.report_id = None;
    missing.report_algorithm = None;
    missing.report_observed_at = None;
    let mut empty = snapshot(&config);
    empty.report.as_mut().unwrap()["slis"] = json!([]);
    let mut no_time = snapshot(&config);
    for window in disk(&mut no_time)["windows"].as_array_mut().unwrap() {
        window["observed_at"] = Value::Null;
    }
    let mixed = project(
        &config,
        tenant(),
        vec![missing, empty, no_time, snapshot(&config)],
        now(),
    );
    let wire = serde_json::to_value(mixed).unwrap();
    assert_eq!(wire["schema_version"], "rocketmq-sre.fleet-health-quality.v1");
    assert_eq!(wire["policy_version"], V1_POLICY);
    assert_eq!(wire["evaluated_at"], json!(now()));
    assert_eq!(wire["partial"], true);
    let rows = wire["clusters"].as_array().unwrap();
    assert_eq!(rows[0]["report_present"], false);
    assert_eq!(rows[0].get("report_observed_at"), Some(&Value::Null));
    assert_eq!(rows[0]["missing_reasons"], json!(["report_missing"]));
    assert_eq!(rows[1]["report_present"], true);
    assert!(rows[1]["report_observed_at"].is_string());
    assert_eq!(rows[1]["missing_reasons"], json!(["capacity_missing"]));
    assert_eq!(rows[2]["missing_reasons"], json!(["window_missing"]));
    for row in &rows[..3] {
        assert_eq!(row.get("source_observed_at"), Some(&Value::Null));
        assert_eq!(row["capacity_state"], "unknown");
        assert!(row.get("critical_incidents").is_none());
    }
    // A non-capacity Store trigger and a TPS-like identifier do not count.
    assert_eq!(rows[3]["capacity_state"], "clear");
    assert_eq!(rows[3]["partial"], false);
}

#[test]
fn fresh_disk_trigger_survives_a_missing_stale_or_malformed_neighbor() {
    let config = SloConfiguration::embedded().unwrap();
    for (neighbor, reason) in [
        (
            json!({"data_quality":"missing","short_burn_rate":null}),
            Reason::WindowMissing,
        ),
        (
            json!({"observed_at":now() - TimeDelta::minutes(10)}),
            Reason::WindowStale,
        ),
        (json!({"severity":"unexpected"}), Reason::WindowInvalid),
        (json!({"threshold":999.0}), Reason::WindowInvalid),
        (json!({"short_window_seconds":1}), Reason::WindowInvalid),
        (json!({"long_window_seconds":1}), Reason::WindowInvalid),
        (json!({"short_burn_rate":-1}), Reason::WindowInvalid),
        (json!({"triggered":true}), Reason::WindowInvalid),
    ] {
        let mut row = snapshot(&config);
        let windows = &mut disk(&mut row)["windows"];
        trigger(&mut windows[0]);
        windows[1]
            .as_object_mut()
            .unwrap()
            .extend(neighbor.as_object().unwrap().clone());
        let result = check(&config, row, CapacityState::Risk, &[reason]);
        if reason == Reason::WindowStale {
            assert_eq!(result.source_observed_at, Some(now() - TimeDelta::minutes(10)));
        }
    }
}

#[test]
fn only_complete_negative_pairs_can_prove_clear() {
    let config = SloConfiguration::embedded().unwrap();
    for hit in [true, false] {
        let mut row = snapshot(&config);
        let windows = &mut disk(&mut row)["windows"];
        windows[0]["data_quality"] = json!("partial");
        if hit {
            trigger(&mut windows[0]);
        }
        check(
            &config,
            row,
            if hit {
                CapacityState::Risk
            } else {
                CapacityState::Unknown
            },
            &[Reason::WindowPartial],
        );
    }
    let mut row = snapshot(&config);
    disk(&mut row)["windows"].as_array_mut().unwrap().pop();
    check(&config, row, CapacityState::Unknown, &[Reason::WindowMissing]);
    let mut row = snapshot(&config);
    let windows = disk(&mut row)["windows"].as_array_mut().unwrap();
    trigger(&mut windows[0]);
    windows.push(windows[0].clone());
    check(&config, row, CapacityState::Unknown, &[Reason::WindowInvalid]);
}

#[test]
fn freshness_uses_the_oldest_sample_with_inclusive_policy_boundary() {
    let config = SloConfiguration::embedded().unwrap();
    let boundary = now() - TimeDelta::seconds(180);
    let mut row = snapshot(&config);
    disk(&mut row)["windows"][2]["observed_at"] = json!(boundary);
    let clear = check(&config, row, CapacityState::Clear, &[]);
    assert_eq!(clear.source_observed_at, Some(boundary));
    let mut row = snapshot(&config);
    for window in disk(&mut row)["windows"].as_array_mut().unwrap() {
        trigger(window);
        window["observed_at"] = json!(boundary - TimeDelta::nanoseconds(1));
    }
    check(&config, row, CapacityState::Unknown, &[Reason::WindowStale]);
    let mut row = snapshot(&config);
    for window in disk(&mut row)["windows"].as_array_mut().unwrap() {
        window["observed_at"] = json!(now() + TimeDelta::seconds(1));
    }
    let invalid = check(&config, row, CapacityState::Unknown, &[Reason::WindowInvalid]);
    assert!(invalid.source_observed_at.is_none());
}

#[test]
fn report_identity_and_policy_must_agree_before_using_the_samples() {
    let config = SloConfiguration::embedded().unwrap();
    for field in ["id", "cluster_id", "tenant_id", "observed_at"] {
        let mut row = snapshot(&config);
        row.report.as_mut().unwrap()[field] = if field == "observed_at" {
            json!(now() - TimeDelta::hours(1))
        } else {
            json!(Uuid::new_v4())
        };
        let invalid = check(&config, row, CapacityState::Unknown, &[Reason::ReportInvalid]);
        assert!(invalid.report_present && invalid.source_observed_at.is_none() && invalid.report_observed_at.is_none());
    }
    let mut row = snapshot(&config);
    row.report_algorithm = Some("unknown".into());
    check(&config, row, CapacityState::Unknown, &[Reason::PolicyMismatch]);
    for field in ["algorithm_version", "schema_version", "dimension", "objective"] {
        let mut row = snapshot(&config);
        match field {
            "dimension" => disk(&mut row)[field] = json!("platform"),
            "objective" => disk(&mut row)[field] = json!(0.9),
            _ => row.report.as_mut().unwrap()[field] = json!("unknown"),
        }
        let mismatch = check(&config, row, CapacityState::Unknown, &[Reason::PolicyMismatch]);
        assert!(mismatch.source_observed_at.is_none());
    }
}
