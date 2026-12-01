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
use chrono::Duration;
use chrono::Utc;
use rocketmq_sre_contracts::AnomalyAssessment;
use rocketmq_sre_contracts::AnomalyBaseline;
use rocketmq_sre_contracts::BacklogEta;
use rocketmq_sre_contracts::BaselineId;
use rocketmq_sre_contracts::CapacityForecast;
use rocketmq_sre_contracts::ChangePoint;
use rocketmq_sre_contracts::ChangePointId;
use rocketmq_sre_contracts::ClusterId;
use rocketmq_sre_contracts::EvidenceId;
use rocketmq_sre_contracts::ForecastId;
use rocketmq_sre_contracts::ForecastPoint;
use rocketmq_sre_contracts::ForecastStatus;
#[cfg(test)]
use rocketmq_sre_contracts::ForecastWindow;
use rocketmq_sre_contracts::ResourceRef;
use rocketmq_sre_contracts::TenantId;
use rocketmq_sre_core::prediction::backlog_eta::evaluate_backlog;
use rocketmq_sre_core::prediction::baseline::AnomalyEvaluation;
use rocketmq_sre_core::prediction::baseline::BaselineEvaluation;
use rocketmq_sre_core::prediction::baseline::BaselinePolicy;
use rocketmq_sre_core::prediction::baseline::assess_anomaly;
use rocketmq_sre_core::prediction::baseline::build_baseline;
use rocketmq_sre_core::prediction::capacity::evaluate_capacity;
use rocketmq_sre_core::prediction::change_point::detect_change_point;
use rocketmq_sre_core::prediction::trend::ObservedPoint;
use rocketmq_sre_core::prediction::trend::TrendEvaluation;
use rocketmq_sre_core::prediction::trend::evaluate_trend;

use super::policy::ForecastTarget;
use super::policy::ForecastTargetKind;
use super::policy::ForecastWindowPolicy;
use crate::{ControlPlaneError, ControlPlaneRequestFailure};

#[allow(
    clippy::too_many_arguments,
    reason = "contract projection keeps authenticated scope and algorithm metadata explicit"
)]
pub(super) fn capacity_forecast(
    tenant_id: TenantId,
    cluster_id: ClusterId,
    target: &ForecastTarget,
    window: &ForecastWindowPolicy,
    points: &[ObservedPoint],
    evidence_ids: Vec<EvidenceId>,
    algorithm_version: &str,
    now: DateTime<Utc>,
) -> Result<CapacityForecast, ControlPlaneRequestFailure> {
    let threshold = target.threshold.ok_or_else(|| {
        ControlPlaneRequestFailure::configuration("capacity forecast target does not define a threshold")
    })?;
    let (evaluation, advisories) = match target.kind {
        ForecastTargetKind::Capacity => {
            let capacity = evaluate_capacity(points, window.trend, threshold, now.timestamp()).map_err(|reason| {
                ControlPlaneRequestFailure::configuration(format!(
                    "capacity trend policy cannot be evaluated: {reason}"
                ))
            })?;
            (capacity.trend, capacity.advisories)
        }
        ForecastTargetKind::Expiry => {
            let direction = target.threshold_direction.ok_or_else(|| {
                ControlPlaneRequestFailure::configuration(
                    "expiry forecast target does not define a threshold direction",
                )
            })?;
            let trend = evaluate_trend(points, window.trend, Some((threshold, direction)), now.timestamp()).map_err(
                |reason| {
                    ControlPlaneRequestFailure::configuration(format!(
                        "expiry trend policy cannot be evaluated: {reason}"
                    ))
                },
            )?;
            let advisory = if trend.exhaustion_at_seconds.is_some() {
                "rotate_or_review_before_expiry"
            } else if trend.status == ForecastStatus::Ready {
                "continue_expiry_observation"
            } else {
                "restore_expiry_signal_coverage"
            };
            (trend, vec![advisory.to_owned()])
        }
        ForecastTargetKind::Backlog => {
            return Err(ControlPlaneRequestFailure::configuration(
                "backlog target cannot be projected as capacity",
            ));
        }
    };
    let (sample_start, sample_end) = sample_range(&evaluation, window, now)?;
    Ok(CapacityForecast {
        inputs: Vec::new(),
        warning_gate: None,
        id: ForecastId::new(),
        tenant_id,
        cluster_id,
        resource: resource(target),
        metric: target.metric.clone(),
        window: window.window,
        trend: evaluation.trend,
        status: evaluation.status,
        quality: evaluation.quality,
        algorithm_version: algorithm_version.to_owned(),
        sample_start,
        sample_end,
        coverage_ratio: evaluation.coverage_ratio,
        slope_per_hour: evaluation.slope_per_hour,
        volatility: evaluation.normalized_volatility,
        threshold: evaluation.threshold,
        exhaustion_at: optional_datetime(evaluation.exhaustion_at_seconds)?,
        points: contract_points(&evaluation)?,
        backtest: evaluation.backtest,
        advisories,
        evidence_ids,
        execution_eligible: false,
        observed_at: now,
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "contract projection keeps authenticated scope and algorithm metadata explicit"
)]
pub(super) fn backlog_forecast(
    tenant_id: TenantId,
    cluster_id: ClusterId,
    target: &ForecastTarget,
    window: &ForecastWindowPolicy,
    points: &[ObservedPoint],
    evidence_ids: Vec<EvidenceId>,
    algorithm_version: &str,
    now: DateTime<Utc>,
) -> Result<BacklogEta, ControlPlaneRequestFailure> {
    let evaluation = evaluate_backlog(points, window.trend, now.timestamp()).map_err(|reason| {
        ControlPlaneRequestFailure::configuration(format!("backlog trend policy cannot be evaluated: {reason}"))
    })?;
    let (sample_start, sample_end) = sample_range(&evaluation.trend, window, now)?;
    Ok(BacklogEta {
        inputs: Vec::new(),
        warning_gate: None,
        id: ForecastId::new(),
        tenant_id,
        cluster_id,
        resource: resource(target),
        backlog_kind: target.category.clone(),
        window: window.window,
        trend: evaluation.trend.trend,
        status: evaluation.trend.status,
        quality: evaluation.trend.quality,
        current_value: evaluation.current_value,
        slope_per_hour: evaluation.trend.slope_per_hour,
        arrival_rate_per_second: evaluation.arrival_rate_per_second,
        drain_rate_per_second: evaluation.drain_rate_per_second,
        estimated_clear_at: optional_datetime(evaluation.estimated_clear_at_seconds)?,
        sample_start,
        sample_end,
        coverage_ratio: evaluation.trend.coverage_ratio,
        algorithm_version: algorithm_version.to_owned(),
        backtest: evaluation.trend.backtest,
        evidence_ids,
        execution_eligible: false,
        observed_at: now,
    })
}

#[allow(
    clippy::too_many_arguments,
    reason = "baseline projection keeps authenticated scope and evidence metadata explicit"
)]
pub(super) fn baseline_artifacts(
    tenant_id: TenantId,
    cluster_id: ClusterId,
    target: &ForecastTarget,
    policy: BaselinePolicy,
    points: &[ObservedPoint],
    evidence_ids: &[EvidenceId],
    algorithm_version: &str,
    now: DateTime<Utc>,
) -> Result<(Option<AnomalyBaseline>, AnomalyAssessment), ControlPlaneRequestFailure> {
    let reference = points.last().map_or(now.timestamp(), |point| point.at_seconds);
    let baseline = build_baseline(points, reference, policy).map_err(|reason| {
        ControlPlaneRequestFailure::configuration(format!("seasonal baseline policy cannot be evaluated: {reason}"))
    })?;
    let current = points.last().map(|point| point.value);
    let anomaly = assess_anomaly(&baseline, current, policy);
    let assessment = anomaly_contract(tenant_id, cluster_id, target, policy, &anomaly, evidence_ids, now);
    let contract = baseline_contract(tenant_id, cluster_id, target, policy, &baseline, algorithm_version, now)?;
    Ok((contract, assessment))
}

#[allow(
    clippy::too_many_arguments,
    reason = "change-point projection keeps authenticated scope and evidence metadata explicit"
)]
pub(super) fn change_point_artifact(
    tenant_id: TenantId,
    cluster_id: ClusterId,
    target: &ForecastTarget,
    points: &[ObservedPoint],
    window_samples: usize,
    score_threshold: f64,
    evidence_ids: Vec<EvidenceId>,
    algorithm_version: &str,
) -> Result<Option<ChangePoint>, ControlPlaneRequestFailure> {
    detect_change_point(points, window_samples, score_threshold)
        .map(|change| {
            Ok(ChangePoint {
                id: ChangePointId::new(),
                tenant_id,
                cluster_id,
                resource: resource(target),
                metric: target.metric.clone(),
                detected_at: required_datetime(change.detected_at_seconds)?,
                before_value: change.before_value,
                after_value: change.after_value,
                score: change.score,
                algorithm_version: algorithm_version.to_owned(),
                evidence_ids,
            })
        })
        .transpose()
}

fn baseline_contract(
    tenant_id: TenantId,
    cluster_id: ClusterId,
    target: &ForecastTarget,
    policy: BaselinePolicy,
    baseline: &BaselineEvaluation,
    algorithm_version: &str,
    now: DateTime<Utc>,
) -> Result<Option<AnomalyBaseline>, ControlPlaneRequestFailure> {
    let (Some(median), Some(mad)) = (baseline.median, baseline.median_absolute_deviation) else {
        return Ok(None);
    };
    Ok(Some(AnomalyBaseline {
        id: BaselineId::new(),
        tenant_id,
        cluster_id,
        resource: resource(target),
        metric: target.metric.clone(),
        seasonality: policy.seasonality,
        period_seconds: policy.period_seconds,
        median,
        median_absolute_deviation: mad,
        sample_count: u32::try_from(baseline.sample_count).unwrap_or(u32::MAX),
        coverage_ratio: baseline.coverage_ratio,
        algorithm_version: algorithm_version.to_owned(),
        valid_from: now
            - Duration::seconds(
                i64::try_from(policy.history_window_seconds).map_err(|source| {
                    ControlPlaneRequestFailure::from(ControlPlaneError::configuration_source(source))
                })?,
            ),
        valid_until: now
            + Duration::seconds(
                i64::try_from(policy.period_seconds).map_err(|source| {
                    ControlPlaneRequestFailure::from(ControlPlaneError::configuration_source(source))
                })?,
            ),
    }))
}

fn anomaly_contract(
    tenant_id: TenantId,
    cluster_id: ClusterId,
    target: &ForecastTarget,
    policy: BaselinePolicy,
    anomaly: &AnomalyEvaluation,
    evidence_ids: &[EvidenceId],
    now: DateTime<Utc>,
) -> AnomalyAssessment {
    AnomalyAssessment {
        tenant_id,
        cluster_id,
        resource: resource(target),
        metric: target.metric.clone(),
        seasonality: policy.seasonality,
        status: anomaly.status,
        observed_value: anomaly.observed_value,
        baseline_median: anomaly.baseline_median,
        robust_z_score: anomaly.robust_z_score,
        empirical_quantile: anomaly.empirical_quantile,
        anomaly: anomaly.anomaly,
        evidence_ids: evidence_ids.to_vec(),
        observed_at: now,
    }
}

fn resource(target: &ForecastTarget) -> ResourceRef {
    ResourceRef {
        kind: target.resource_kind,
        key: format!("forecast/{}", target.id),
        display_name: Some(target.category.clone()),
    }
}

fn sample_range(
    evaluation: &TrendEvaluation,
    window: &ForecastWindowPolicy,
    now: DateTime<Utc>,
) -> Result<(DateTime<Utc>, DateTime<Utc>), ControlPlaneRequestFailure> {
    let start = evaluation
        .sample_start_seconds
        .map(required_datetime)
        .transpose()?
        .unwrap_or_else(|| now - Duration::seconds(i64::try_from(window.trend.window_seconds).unwrap_or(i64::MAX)));
    let end = evaluation
        .sample_end_seconds
        .map(required_datetime)
        .transpose()?
        .unwrap_or(now);
    Ok((start, end))
}

fn contract_points(evaluation: &TrendEvaluation) -> Result<Vec<ForecastPoint>, ControlPlaneRequestFailure> {
    evaluation
        .observed_points
        .iter()
        .map(|point| {
            Ok(ForecastPoint {
                at: required_datetime(point.at_seconds)?,
                value: point.value,
                projected: false,
            })
        })
        .chain(evaluation.projected_points.iter().map(|point| {
            Ok(ForecastPoint {
                at: required_datetime(point.at_seconds)?,
                value: point.value,
                projected: true,
            })
        }))
        .collect()
}

fn required_datetime(seconds: i64) -> Result<DateTime<Utc>, ControlPlaneRequestFailure> {
    DateTime::from_timestamp(seconds, 0).ok_or_else(|| {
        ControlPlaneRequestFailure::validation("invalid_forecast", "forecast timestamp is outside the supported range")
    })
}

fn optional_datetime(seconds: Option<i64>) -> Result<Option<DateTime<Utc>>, ControlPlaneRequestFailure> {
    seconds.map(required_datetime).transpose()
}

#[cfg(test)]
mod tests {
    use super::super::policy::ForecastAggregation;
    use rocketmq_sre_contracts::ResourceKind;
    use rocketmq_sre_core::prediction::trend::TrendPolicy;

    use super::*;

    #[test]
    fn no_evidence_creates_explicit_insufficient_contract() {
        let target = ForecastTarget {
            unit: "ratio".into(),
            arrival_metric: None,
            processing_metric: None,
            id: "disk".into(),
            category: "broker_disk".into(),
            kind: ForecastTargetKind::Capacity,
            metric: "disk_used".into(),
            resource_kind: ResourceKind::Broker,
            aggregation: ForecastAggregation::Max,
            threshold: Some(0.85),
            threshold_direction: Some(rocketmq_sre_core::prediction::trend::ThresholdDirection::Upper),
        };
        let window = ForecastWindowPolicy {
            window: ForecastWindow::SevenDays,
            trend: TrendPolicy {
                window_seconds: 604_800,
                expected_interval_seconds: 3_600,
                min_samples: 120,
                min_coverage_ratio: 0.7,
                freshness_seconds: 7_200,
                max_normalized_volatility: 0.15,
                min_absolute_slope_per_hour: 0.0001,
                projection_horizon_hours: 168,
                projection_points: 8,
            },
        };
        let forecast = capacity_forecast(
            TenantId::new(),
            ClusterId::new(),
            &target,
            &window,
            &[],
            vec![],
            "test",
            Utc::now(),
        )
        .expect("forecast");
        assert_eq!(forecast.status, ForecastStatus::InsufficientData);
        assert!(!forecast.execution_eligible);
    }
}
