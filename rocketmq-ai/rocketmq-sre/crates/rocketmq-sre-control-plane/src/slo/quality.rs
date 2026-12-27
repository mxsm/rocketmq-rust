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

//! Capacity is evaluated only from the authorized persisted samples. Report
//! generation time and request time are never substitutes for sample time.

use std::collections::BTreeSet;
use std::time::Duration;

use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{BurnRateWindowResult, ClusterId, HealthDataQuality, SloDimension, TenantId};
use rocketmq_sre_core::slo::BurnWindowPolicy;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use super::SloConfiguration;
use super::repository::FleetHealthSnapshot;
use super::service::HEALTH_SCHEMA_VERSION;

#[cfg(test)]
mod tests;

const V1_POLICY: &str = "rocketmq-sre.health-score.v1";
const DISK: &str = "disk_capacity";

#[derive(Debug, Serialize)]
pub(crate) struct FleetHealthQuality {
    schema_version: &'static str,
    evaluated_at: DateTime<Utc>,
    policy_version: String,
    partial: bool,
    clusters: Vec<ClusterHealthQuality>,
}

#[derive(Debug, Serialize)]
struct ClusterHealthQuality {
    cluster_id: ClusterId,
    external_cluster_key: String,
    region: String,
    report_present: bool,
    report_observed_at: Option<DateTime<Utc>>,
    source_observed_at: Option<DateTime<Utc>>,
    capacity_state: CapacityState,
    partial: bool,
    missing_reasons: BTreeSet<Reason>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum CapacityState {
    Risk,
    Clear,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
enum Reason {
    ReportMissing,
    ReportInvalid,
    PolicyMismatch,
    CapacityMissing,
    WindowMissing,
    WindowInvalid,
    WindowPartial,
    WindowStale,
}

// Decode only the projection inputs. An unrelated malformed SLI or a bad
// neighbor window must not erase a verifiable burn-rate trigger.
#[derive(Deserialize)]
struct SourceReport {
    schema_version: String,
    id: Uuid,
    tenant_id: TenantId,
    cluster_id: ClusterId,
    algorithm_version: String,
    observed_at: DateTime<Utc>,
    slis: Vec<Value>,
}

#[derive(Deserialize)]
struct CapacitySli {
    dimension: SloDimension,
    objective: f64,
    windows: Vec<Value>,
}

pub(crate) fn project(
    config: &SloConfiguration,
    tenant_id: TenantId,
    rows: Vec<FleetHealthSnapshot>,
    now: DateTime<Utc>,
) -> FleetHealthQuality {
    let clusters: Vec<_> = rows
        .into_iter()
        .map(|row| cluster(config, tenant_id, row, now))
        .collect();
    FleetHealthQuality {
        schema_version: "rocketmq-sre.fleet-health-quality.v1",
        evaluated_at: now,
        policy_version: config.algorithm_version.clone(),
        partial: clusters.iter().any(|row| row.partial),
        clusters,
    }
}

fn cluster(
    config: &SloConfiguration,
    tenant: TenantId,
    mut row: FleetHealthSnapshot,
    now: DateTime<Utc>,
) -> ClusterHealthQuality {
    let present = row.report_id.is_some() || row.report.is_some();
    let mut assessment = Assessment::default();
    let state = match assessment.evaluate(config, tenant, &mut row, now) {
        Ok(true) => CapacityState::Risk,
        Ok(false) if assessment.reasons.is_empty() => CapacityState::Clear,
        Ok(false) => CapacityState::Unknown,
        Err(reason) => {
            assessment.reasons.insert(reason);
            CapacityState::Unknown
        }
    };
    ClusterHealthQuality {
        cluster_id: row.cluster_id,
        external_cluster_key: row.external_cluster_key,
        region: row.region,
        report_present: present,
        report_observed_at: assessment.report_at,
        source_observed_at: assessment.oldest,
        capacity_state: state,
        partial: !assessment.reasons.is_empty(),
        missing_reasons: assessment.reasons,
    }
}

#[derive(Default)]
struct Assessment {
    report_at: Option<DateTime<Utc>>,
    oldest: Option<DateTime<Utc>>,
    reasons: BTreeSet<Reason>,
}

impl Assessment {
    fn evaluate(
        &mut self,
        config: &SloConfiguration,
        tenant: TenantId,
        row: &mut FleetHealthSnapshot,
        now: DateTime<Utc>,
    ) -> Result<bool, Reason> {
        let Some(raw) = row.report.take() else {
            return Err(if row.report_id.is_none() {
                Reason::ReportMissing
            } else {
                Reason::ReportInvalid
            });
        };
        let report: SourceReport = serde_json::from_value(raw).map_err(|_| Reason::ReportInvalid)?;
        // PostgreSQL stores microseconds while JSON preserves sub-microsecond precision.
        if report.tenant_id != tenant
            || report.cluster_id != row.cluster_id
            || row.report_id != Some(report.id)
            || row.report_observed_at.map(|time| time.timestamp_micros()) != Some(report.observed_at.timestamp_micros())
            || report.observed_at > now
        {
            return Err(Reason::ReportInvalid);
        }
        self.report_at = Some(report.observed_at);
        if report.schema_version != HEALTH_SCHEMA_VERSION
            || report.algorithm_version != V1_POLICY
            || row.report_algorithm.as_deref() != Some(V1_POLICY)
            || config.algorithm_version != V1_POLICY
        {
            return Err(Reason::PolicyMismatch);
        }

        // V1 explicitly owns disk_capacity in Store. Flush/dispatch pressure
        // and runtime saturation do not measure disk capacity.
        let policy = &config.slo_policy;
        let expected = policy
            .slis
            .iter()
            .find(|sli| sli.id == DISK && sli.dimension == SloDimension::Store)
            .ok_or(Reason::PolicyMismatch)?;
        if policy.windows.len() != 3
            || !["fast", "medium", "slow"]
                .iter()
                .all(|id| policy.windows.iter().any(|w| w.id == *id))
        {
            return Err(Reason::PolicyMismatch);
        }
        let mut matches = report
            .slis
            .into_iter()
            .filter(|sli| sli.get("id").and_then(Value::as_str) == Some(DISK));
        let raw = matches.next().ok_or(Reason::CapacityMissing)?;
        if matches.next().is_some() {
            return Err(Reason::ReportInvalid);
        }
        let sli: CapacitySli = serde_json::from_value(raw).map_err(|_| Reason::ReportInvalid)?;
        if sli.dimension != expected.dimension || sli.objective != expected.objective {
            return Err(Reason::PolicyMismatch);
        }

        let mut hit = false;
        let mut matched = 0;
        for pair in &policy.windows {
            let mut windows = sli
                .windows
                .iter()
                .filter(|window| window.get("window_id").and_then(Value::as_str) == Some(pair.id.as_str()));
            let Some(raw) = windows.next() else {
                self.reasons.insert(Reason::WindowMissing);
                continue;
            };
            if windows.next().is_some() {
                self.reasons.insert(Reason::WindowInvalid);
                continue;
            }
            matched += 1;
            let Ok(window) = BurnRateWindowResult::deserialize(raw) else {
                self.reasons.insert(Reason::WindowInvalid);
                continue;
            };
            match self.check_window(pair, window, now, Duration::from_secs(policy.freshness_seconds)) {
                Ok(triggered) => hit |= triggered,
                Err(reason) => {
                    self.reasons.insert(reason);
                }
            }
        }
        if matched != sli.windows.len() {
            self.reasons.insert(Reason::WindowInvalid);
        }
        Ok(hit)
    }

    fn check_window(
        &mut self,
        expected: &BurnWindowPolicy,
        window: BurnRateWindowResult,
        now: DateTime<Utc>,
        freshness: Duration,
    ) -> Result<bool, Reason> {
        if window.short_window_seconds != expected.short_window_seconds
            || window.long_window_seconds != expected.long_window_seconds
            || window.severity != expected.severity
            || window.threshold != expected.threshold
        {
            return Err(Reason::WindowInvalid);
        }
        let at = window.observed_at.ok_or(Reason::WindowMissing)?;
        let age = (now - at).to_std().map_err(|_| Reason::WindowInvalid)?;
        if self.report_at.is_some_and(|time| at > time)
            || [window.short_burn_rate, window.long_burn_rate]
                .into_iter()
                .flatten()
                .any(|value| !value.is_finite() || value < 0.0)
        {
            return Err(Reason::WindowInvalid);
        }
        if window.short_burn_rate.is_none() && window.long_burn_rate.is_none() {
            return Err(Reason::WindowMissing);
        }
        self.oldest = Some(self.oldest.map_or(at, |old| old.min(at)));
        let (Some(short), Some(long)) = (window.short_burn_rate, window.long_burn_rate) else {
            return Err(Reason::WindowMissing);
        };
        match window.data_quality {
            HealthDataQuality::Missing => return Err(Reason::WindowMissing),
            HealthDataQuality::Stale => return Err(Reason::WindowStale),
            HealthDataQuality::Partial => {
                self.reasons.insert(Reason::WindowPartial);
            }
            HealthDataQuality::Complete => {}
        }
        if age > freshness {
            return Err(Reason::WindowStale);
        }
        if window.triggered != (short >= expected.threshold && long >= expected.threshold) {
            return Err(Reason::WindowInvalid);
        }
        Ok(window.triggered)
    }
}
