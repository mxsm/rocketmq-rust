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

use super::policy::{ForecastAggregation, ForecastTarget, ForecastWindowPolicy};
use crate::ControlPlaneRequestFailure;
use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{BacklogEta, EvidenceId, ForecastWindow};
use rocketmq_sre_contracts::{ForecastRegime, ForecastStatus, ForecastWarningGate};
use rocketmq_sre_core::prediction::trend::ObservedPoint;
use rocketmq_sre_core::prediction::trend::rolling::{self, Observation, WarningEvent, WarningPolicy};
use serde_json::Value;
use std::collections::BTreeMap;

const PROMETHEUS_SCHEMA: &str = "rocketmq.prometheus-evidence.v1";

#[derive(Default)]
pub(super) struct ForecastSeries {
    pub points: Vec<ObservedPoint>,
    pub generation: Option<String>,
    pub workload: Option<String>,
    histories: BTreeMap<String, Vec<Observation>>,
    truncated: bool,
    pub partial: bool,
    pub evidence: Option<EvidenceId>,
}

impl ForecastSeries {
    pub(super) fn warning_gate(
        &self,
        target: &ForecastTarget,
        window: &ForecastWindowPolicy,
        policy: WarningPolicy,
        status: ForecastStatus,
        now: DateTime<Utc>,
    ) -> ForecastWarningGate {
        let event = match target.threshold.zip(target.threshold_direction) {
            Some((limit, direction)) => WarningEvent::Threshold(limit, direction),
            None => WarningEvent::PersistentBacklog,
        };
        let start = self
            .points
            .last()
            .and_then(|p| DateTime::from_timestamp(p.at_seconds, 0))
            .unwrap_or(now);
        let mut reasons = Vec::new();
        if self.workload.is_none() || self.histories.is_empty() {
            reasons.push("unknown_workload".into());
        }
        if self.partial || self.evidence.is_none() || status != ForecastStatus::Ready {
            reasons.push("signal_incomplete".into());
        }
        if self.truncated {
            reasons.push("workload_limit".into());
        }
        // A threshold on a sum cannot safely be applied to its individual contributors.
        if self.histories.len() > 1 && target.aggregation == ForecastAggregation::Sum && target.threshold.is_some() {
            reasons.push("aggregate_threshold".into());
        }
        let workloads: Vec<_> = self
            .histories
            .iter()
            .map(|(name, rows)| {
                rolling::evaluate(
                    name.clone(),
                    rows,
                    event,
                    window.trend.expected_interval_seconds,
                    now.timestamp(),
                    policy,
                )
            })
            .collect();
        if workloads.iter().any(|w| !w.eligible) {
            reasons.push("workload_suspended".into());
        }
        let eligible = reasons.is_empty();
        ForecastWarningGate {
            eligible,
            warning: eligible && workloads.iter().any(|w| w.warning),
            reasons,
            window_start: start,
            window_end: start + chrono::Duration::seconds(policy.horizon_seconds as i64),
            minimum_lead_seconds: policy.minimum_lead_seconds,
            horizon_seconds: policy.horizon_seconds,
            workloads,
            truncated: self.truncated,
        }
    }

    pub fn describe(
        &self,
        role: &str,
        metric: Option<&str>,
        unit: &str,
        policy: &ForecastWindowPolicy,
        value: Option<f64>,
        derived: bool,
    ) -> rocketmq_sre_contracts::ForecastInput {
        use rocketmq_sre_contracts::{ForecastInput, ForecastInputOrigin};
        let expected = policy.trend.window_seconds / policy.trend.expected_interval_seconds + 1;
        ForecastInput {
            role: role.into(),
            metric: metric.map(str::to_owned),
            unit: unit.into(),
            origin: if value.is_none() {
                ForecastInputOrigin::Unknown
            } else if derived {
                ForecastInputOrigin::Derived
            } else {
                ForecastInputOrigin::Measured
            },
            value,
            generation: self.generation.clone(),
            workload: self.workload.clone(),
            sample_count: self.points.len() as u32,
            sample_start: self
                .points
                .first()
                .and_then(|p| DateTime::from_timestamp(p.at_seconds, 0)),
            sample_end: self
                .points
                .last()
                .and_then(|p| DateTime::from_timestamp(p.at_seconds, 0)),
            coverage_ratio: (self.points.len() as f64 / expected as f64).min(1.0),
            evidence_id: self.evidence,
        }
    }
}

pub(super) fn parse_prometheus_points(
    content: &Value,
    metric: &str,
    window: ForecastWindow,
    aggregation: ForecastAggregation,
    max_points: usize,
    interval: u64,
    start: i64,
    end: i64,
) -> Result<ForecastSeries, ControlPlaneRequestFailure> {
    let object = content.as_object().ok_or_else(invalid_evidence)?;
    let expected_kind = match window {
        ForecastWindow::SevenDays => "trend_7d",
        ForecastWindow::ThirtyDays => "trend_30d",
    };
    if object.get("schema_version").and_then(Value::as_str) != Some(PROMETHEUS_SCHEMA)
        || object.get("query_kind").and_then(Value::as_str) != Some(expected_kind)
        || object.get("metric").and_then(Value::as_str) != Some(metric)
    {
        return Err(invalid_evidence());
    }
    let series = object
        .get("series")
        .and_then(Value::as_array)
        .ok_or_else(invalid_evidence)?;
    if series.len() > max_points {
        return Err(ControlPlaneRequestFailure::validation(
            "output_too_large",
            "Prometheus forecast series exceed the configured bound",
        ));
    }
    let mut grouped = BTreeMap::<i64, Aggregate>::new();
    let mut scanned = 0_usize;
    let interval = i64::try_from(interval).map_err(|_| invalid_evidence())?;
    if interval <= 0 {
        return Err(invalid_evidence());
    }
    let mut members = BTreeMap::<i64, Vec<usize>>::new();
    let mut identities = Vec::new();
    let mut histories = BTreeMap::<String, Vec<Observation>>::new();
    let mut truncated = false;
    for raw_series in series {
        let labels = raw_series.get("labels").and_then(Value::as_object);
        let mut workload = BTreeMap::new();
        let mut generation = None;
        let mut regime = ForecastRegime::Unknown;
        if let Some(labels) = labels {
            for (key, value) in labels {
                let Some(value) = value.as_str() else { continue };
                match key.as_str() {
                    "source_generation" | "broker_generation" | "process_start_time_seconds" => {
                        generation = Some(value.to_owned())
                    }
                    "forecast_regime" => {
                        regime = match value {
                            "off_peak" => ForecastRegime::OffPeak,
                            "peak" => ForecastRegime::Peak,
                            "post_scale" => ForecastRegime::PostScale,
                            _ => ForecastRegime::Unknown,
                        }
                    }
                    "__name__" => (),
                    _ => {
                        workload.insert(key.to_owned(), value.to_owned());
                    }
                }
            }
        }
        let workload_id = (!workload.is_empty())
            .then(|| rocketmq_sre_contracts::canonical_sha256(&workload).ok())
            .flatten();
        let generation_id = generation
            .as_ref()
            .and_then(|g| rocketmq_sre_contracts::canonical_sha256(g).ok());
        let identity = (workload, generation);
        let member = if identity.0.is_empty() {
            None
        } else {
            identities.iter().position(|known| known == &identity)
        }
        .unwrap_or_else(|| {
            identities.push(identity);
            identities.len() - 1
        });
        let samples = raw_series
            .get("samples")
            .and_then(Value::as_array)
            .ok_or_else(invalid_evidence)?;
        for sample in samples {
            scanned = scanned.saturating_add(1);
            if scanned > max_points {
                return Err(ControlPlaneRequestFailure::validation(
                    "output_too_large",
                    "Prometheus forecast samples exceed the configured bound",
                ));
            }
            let at = sample
                .get("observed_at")
                .and_then(Value::as_str)
                .ok_or_else(invalid_evidence)?
                .parse::<DateTime<Utc>>()
                .map_err(|_| invalid_evidence())?;
            let value = sample
                .get("value")
                .and_then(Value::as_f64)
                .filter(|value| value.is_finite())
                .ok_or_else(invalid_evidence)?;
            let at = at.timestamp();
            if at < start || at > end {
                continue;
            }
            let indices = members.entry(at).or_default();
            if indices.contains(&member) {
                return Err(invalid_evidence());
            }
            indices.push(member);
            grouped.entry(at).or_default().add(value);
            if let Some(id) = &workload_id {
                if histories.contains_key(id) || histories.len() < 16 {
                    histories.entry(id.clone()).or_default().push(Observation {
                        point: ObservedPoint { at_seconds: at, value },
                        regime,
                        generation: generation_id.clone(),
                    });
                } else {
                    truncated = true;
                }
            }
        }
    }
    // Keep the latest contiguous source population. A restart or missing scrape must not become a fitted slope.
    let mut points = Vec::new();
    let mut previous_members = Vec::new();
    let mut previous_at = None;
    for (at, aggregate) in grouped {
        let Some(value) = aggregate.finish(aggregation) else {
            continue;
        };
        let mut current = members.remove(&at).unwrap_or_default();
        current.sort_unstable();
        if previous_at.is_some_and(|p: i64| at.saturating_sub(p) > interval.saturating_mul(2))
            || current != previous_members
        {
            points.clear();
        }
        // A dense scrape cannot substitute for missing observation intervals.
        if previous_at.is_some_and(|p| p.div_euclid(interval) == at.div_euclid(interval)) {
            points.pop();
        }
        points.push(ObservedPoint { at_seconds: at, value });
        previous_at = Some(at);
        previous_members = current;
    }
    let mut selected = previous_members.into_iter().map(|i| &identities[i]).collect::<Vec<_>>();
    selected.sort();
    let workload = (!selected.is_empty()
        && selected.iter().all(|(labels, _)| !labels.is_empty())
        && selected.windows(2).all(|pair| pair[0].0 != pair[1].0))
    .then(|| {
        rocketmq_sre_contracts::canonical_sha256(&selected.iter().map(|(labels, _)| labels).collect::<Vec<_>>()).ok()
    })
    .flatten();
    let generation = (!selected.is_empty() && selected.iter().all(|(_, generation)| generation.is_some()))
        .then(|| rocketmq_sre_contracts::canonical_sha256(&selected).ok())
        .flatten();
    for rows in histories.values_mut() {
        rows.sort_by_key(|o| o.point.at_seconds);
    }
    Ok(ForecastSeries {
        histories,
        truncated,
        points,
        workload,
        generation,
        ..Default::default()
    })
}

#[derive(Clone, Copy, Debug, Default)]
struct Aggregate {
    sum: f64,
    count: u32,
    min: Option<f64>,
    max: Option<f64>,
}

impl Aggregate {
    fn add(&mut self, value: f64) {
        self.sum += value;
        self.count = self.count.saturating_add(1);
        self.min = Some(self.min.map_or(value, |current| current.min(value)));
        self.max = Some(self.max.map_or(value, |current| current.max(value)));
    }

    fn finish(self, aggregation: ForecastAggregation) -> Option<f64> {
        match aggregation {
            ForecastAggregation::Sum => (self.count > 0).then_some(self.sum),
            ForecastAggregation::Max => self.max,
            ForecastAggregation::Min => self.min,
        }
    }
}

/// Rate gauges must observe the same generation, source population, and absolute samples as the lag gauge.
pub(super) fn backlog_inputs(
    forecast: &mut BacklogEta,
    target: &ForecastTarget,
    window: &ForecastWindowPolicy,
    lag: &ForecastSeries,
    arrival: &ForecastSeries,
    processing: &ForecastSeries,
    now: DateTime<Utc>,
) {
    use rocketmq_sre_contracts::ForecastStatus;
    let describe_rate = |rate: &ForecastSeries| {
        if lag.partial
            || rate.partial
            || lag.workload.is_none()
            || lag.workload != rate.workload
            || lag.generation != rate.generation
            || rate.points.len() < window.trend.min_samples
            || rate.points.len() != lag.points.len()
            || !rate
                .points
                .iter()
                .zip(&lag.points)
                .all(|(r, l)| r.at_seconds == l.at_seconds && r.value >= 0.0)
            || forecast.status != ForecastStatus::Ready
        {
            return None;
        }
        let mean = rate.points.iter().map(|p| p.value).sum::<f64>() / rate.points.len() as f64;
        mean.is_finite().then_some(mean)
    };
    let incoming = describe_rate(arrival);
    let outgoing = describe_rate(processing);
    forecast.arrival_rate_per_second = incoming;
    forecast.drain_rate_per_second = outgoing;
    let net = match (incoming, outgoing) {
        (Some(i), Some(o)) => Some(o - i),
        _ if arrival.points.is_empty() && processing.points.is_empty() => forecast.slope_per_hour.map(|s| -s / 3600.0),
        _ => None,
    };
    if lag.partial {
        forecast.status = ForecastStatus::InsufficientData;
    }
    forecast.estimated_clear_at = if forecast.status == ForecastStatus::Ready
        && forecast.slope_per_hour.is_some_and(|s| s < 0.0)
        && lag.points.last().is_some_and(|p| p.value >= 0.0)
    {
        net.and_then(|n| {
            rocketmq_sre_core::prediction::backlog_eta::clear_at(forecast.current_value, n, now.timestamp())
        })
        .and_then(|at| DateTime::from_timestamp(at, 0))
    } else {
        None
    };
    forecast.inputs = vec![
        lag.describe(
            "backlog",
            Some(&target.metric),
            &target.unit,
            window,
            lag.points.last().map(|p| p.value),
            false,
        ),
        arrival.describe(
            "arrival",
            target.arrival_metric.as_deref(),
            "messages_per_second",
            window,
            incoming,
            false,
        ),
        processing.describe(
            "processing",
            target.processing_metric.as_deref(),
            "messages_per_second",
            window,
            outgoing,
            false,
        ),
        lag.describe("net_drain", None, "messages_per_second", window, net, true),
    ];
    forecast
        .evidence_ids
        .extend([arrival.evidence, processing.evidence].into_iter().flatten());
}

fn invalid_evidence() -> ControlPlaneRequestFailure {
    ControlPlaneRequestFailure::validation(
        "invalid_forecast_evidence",
        "Prometheus forecast evidence does not match the canonical schema",
    )
}

#[cfg(test)]
mod tests {
    use super::super::{policy::ForecastTargetKind, projection::backlog_forecast};
    use super::*;
    use chrono::Duration;
    use rocketmq_sre_contracts::{ClusterId, ResourceKind, TenantId};
    use rocketmq_sre_core::prediction::trend::TrendPolicy;
    use serde_json::json;
    #[test]
    fn prometheus_series_are_aggregated_by_timestamp_with_a_hard_bound() {
        let value = json!({
            "schema_version": PROMETHEUS_SCHEMA,
            "query_kind": "trend_7d",
            "metric": "rocketmq_consumer_lag",
            "series": [
                {"samples": [{"observed_at": "2026-01-01T00:00:00Z", "value": 4.0}]},
                {"samples": [{"observed_at": "2026-01-01T00:00:00Z", "value": 6.0}]}
            ]
        });
        let points = parse_prometheus_points(
            &value,
            "rocketmq_consumer_lag",
            ForecastWindow::SevenDays,
            ForecastAggregation::Sum,
            8,
            3600,
            0,
            i64::MAX,
        )
        .expect("points")
        .points;
        assert_eq!(
            points,
            [ObservedPoint {
                at_seconds: 1_767_225_600,
                value: 10.0
            }]
        );
    }

    #[test]
    fn aligned_rate_inputs_and_generation_boundaries_control_clearance() {
        let target = ForecastTarget {
            id: "lag".into(),
            category: "consumer_lag".into(),
            metric: "lag".into(),
            unit: "messages".into(),
            kind: ForecastTargetKind::Backlog,
            resource_kind: ResourceKind::ConsumerGroup,
            aggregation: ForecastAggregation::Sum,
            arrival_metric: Some("in".into()),
            processing_metric: Some("out".into()),
            threshold: None,
            threshold_direction: None,
        };
        let window = ForecastWindowPolicy {
            window: ForecastWindow::SevenDays,
            trend: TrendPolicy {
                window_seconds: 9 * 3600,
                expected_interval_seconds: 3600,
                min_samples: 8,
                min_coverage_ratio: 0.8,
                freshness_seconds: 7200,
                max_normalized_volatility: 0.3,
                min_absolute_slope_per_hour: 0.01,
                projection_horizon_hours: 24,
                projection_points: 4,
            },
        };
        let now = DateTime::from_timestamp(9 * 3600, 0).unwrap();
        let sample =
            |n: i64, v: f64| json!({"observed_at":DateTime::<Utc>::from_timestamp(n*3600,0).unwrap(),"value":v});
        let metric = |name: &str, series: Vec<Value>| {
            parse_prometheus_points(
                &json!({"schema_version":PROMETHEUS_SCHEMA,"metric":name,
            "query_kind":"trend_7d","series":series}),
                name,
                window.window,
                target.aggregation,
                100,
                3600,
                0,
                now.timestamp(),
            )
            .unwrap()
        };
        let segment = |generation: &str, samples: Vec<Value>| json!({"labels":{"consumer_group":"orders","source_generation":generation},"samples":samples});
        let lag = metric(
            "lag",
            vec![segment("a", (0..10).map(|n| sample(n, (20 - n) as f64)).collect())],
        );
        let arrival = metric("in", vec![segment("a", (0..10).map(|n| sample(n, 3.0)).collect())]);
        let processing = metric("out", vec![segment("a", (0..10).map(|n| sample(n, 4.0)).collect())]);
        let mut report = backlog_forecast(
            TenantId::new(),
            ClusterId::new(),
            &target,
            &window,
            &lag.points,
            vec![],
            "v",
            now,
        )
        .unwrap();
        let missing = ForecastSeries::default();
        backlog_inputs(&mut report, &target, &window, &lag, &missing, &missing, now);
        assert_eq!(report.arrival_rate_per_second, None);
        assert_eq!(report.drain_rate_per_second, None);
        assert!(report.estimated_clear_at.is_some());
        assert_eq!(
            report.inputs[3].origin,
            rocketmq_sre_contracts::ForecastInputOrigin::Derived
        );
        backlog_inputs(&mut report, &target, &window, &lag, &arrival, &processing, now);
        assert_eq!(report.arrival_rate_per_second, Some(3.0));
        assert_eq!(report.drain_rate_per_second, Some(4.0));
        assert_eq!(report.estimated_clear_at, Some(now + Duration::seconds(11)));
        backlog_inputs(&mut report, &target, &window, &lag, &processing, &arrival, now);
        assert!(report.estimated_clear_at.is_none());
        let restarted = metric(
            "out",
            vec![
                segment("a", (0..6).map(|n| sample(n, 4.)).collect()),
                segment("b", (6..10).map(|n| sample(n, 4.)).collect()),
            ],
        );
        assert_eq!(restarted.points.len(), 4);
        assert_ne!(restarted.generation, arrival.generation);
        backlog_inputs(&mut report, &target, &window, &lag, &arrival, &restarted, now);
        assert!(report.drain_rate_per_second.is_none() && report.estimated_clear_at.is_none());
        let gap = metric(
            "out",
            vec![segment(
                "a",
                [0, 1, 2, 8, 9].into_iter().map(|n| sample(n, 4.)).collect(),
            )],
        );
        assert_eq!(gap.points.len(), 2);
        let growing = metric(
            "lag",
            vec![segment("a", (0..10).map(|n| sample(n, n as f64)).collect())],
        );
        let mut growth = backlog_forecast(
            TenantId::new(),
            ClusterId::new(),
            &target,
            &window,
            &growing.points,
            vec![],
            "v",
            now,
        )
        .unwrap();
        backlog_inputs(&mut growth, &target, &window, &growing, &arrival, &processing, now);
        assert!(growth.estimated_clear_at.is_none());
    }
}
