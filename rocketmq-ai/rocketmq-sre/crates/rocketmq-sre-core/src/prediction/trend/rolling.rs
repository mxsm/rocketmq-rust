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

use std::collections::BTreeMap;

use rocketmq_sre_contracts::{ForecastRegime, ForecastRegimeScore, WorkloadForecastGate};
use serde::Deserialize;

use super::{ObservedPoint, ThresholdDirection, linear_fit};

const WEEK: i64 = 7 * 86400;
const TRAIN_HOURS: i64 = 24;

#[derive(Clone, Copy, Debug, Deserialize)]
pub struct WarningPolicy {
    pub horizon_seconds: u64,
    pub minimum_lead_seconds: u64,
    pub minimum_folds: u32,
    pub maximum_abstention: f64,
    pub maximum_false_alarms: f64,
    pub minimum_coverage: f64,
    pub minimum_actionable_share: f64,
}

impl WarningPolicy {
    pub fn valid(self) -> bool {
        (3600..=86400).contains(&self.horizon_seconds)
            && (1..=self.horizon_seconds).contains(&self.minimum_lead_seconds)
            && (1..=100).contains(&self.minimum_folds)
            && [
                self.maximum_abstention,
                self.maximum_false_alarms,
                self.minimum_coverage,
                self.minimum_actionable_share,
            ]
            .into_iter()
            .all(|v| (0.0..=1.0).contains(&v))
    }
}

#[derive(Clone, Debug)]
pub struct Observation {
    pub point: ObservedPoint,
    pub generation: Option<String>,
    pub regime: ForecastRegime,
}

#[derive(Clone, Copy)]
pub enum WarningEvent {
    Threshold(f64, ThresholdDirection),
    PersistentBacklog,
}

impl WarningEvent {
    fn at_risk(self, value: f64) -> bool {
        match self {
            Self::Threshold(limit, ThresholdDirection::Upper) => value >= limit,
            Self::Threshold(limit, ThresholdDirection::Lower) => value <= limit,
            Self::PersistentBacklog => value > 0.0,
        }
    }
    fn can_warn(self, current: f64) -> bool {
        match self {
            Self::PersistentBacklog => current > 0.0,
            Self::Threshold(_, _) => !self.at_risk(current),
        }
    }
}

#[derive(Default)]
struct Totals {
    attempted: u32,
    evaluated: u32,
    errors: [f64; 3],
    covered: u32,
    warnings: u32,
    false_alarms: u32,
    events: u32,
    actionable: u32,
    lead: u64,
    hits: u32,
    recent_error: f64,
}

fn ratio(n: u32, d: u32) -> Option<f64> {
    (d > 0).then(|| f64::from(n) / f64::from(d))
}

impl Totals {
    fn score(&self, regime: ForecastRegime) -> ForecastRegimeScore {
        let mae = |i: usize| (self.evaluated > 0).then(|| self.errors[i] / f64::from(self.evaluated));
        let abstained = self.attempted - self.evaluated;
        ForecastRegimeScore {
            regime,
            attempted: self.attempted,
            evaluated: self.evaluated,
            abstained,
            model_mae: mae(0),
            current_rate_mae: mae(1),
            previous_week_mae: mae(2),
            interval_coverage: ratio(self.covered, self.evaluated),
            abstention_rate: ratio(abstained, self.attempted),
            warnings: self.warnings,
            false_alarms: self.false_alarms,
            false_alarm_ratio: ratio(self.false_alarms, self.warnings),
            realized_events: self.events,
            actionable_events: self.actionable,
            actionable_share: ratio(self.actionable, self.events),
            mean_lead_seconds: (self.hits > 0).then(|| self.lead as f64 / f64::from(self.hits)),
        }
    }
}

type Grid<'a> = BTreeMap<i64, &'a Observation>;

struct Prediction {
    model: f64,
    current_rate: f64,
    weekly: f64,
    width: f64,
    current: f64,
}

fn predict(grid: &Grid<'_>, origin: i64, step: i64, ahead: i64) -> Option<Prediction> {
    // A fixed one-day training window uses only cells available at the origin.
    let train = (origin - TRAIN_HOURS * 3600 / step..=origin)
        .map(|i| grid.get(&i).map(|o| o.point))
        .collect::<Option<Vec<_>>>()?;
    let fit = linear_fit(&train)?;
    let last = train.last()?;
    let previous = train.get(train.len().checked_sub(2)?)?;
    let delta = ahead as f64 * step as f64;
    let model = last.value + fit.slope_per_hour * delta / 3600.0;
    let current_rate =
        last.value + (last.value - previous.value) * delta / (last.at_seconds - previous.at_seconds) as f64;
    let weekly = grid.get(&(origin + ahead - WEEK / step))?.point.value;
    let width = (1.96 * fit.rmse).max(last.value.abs().max(1.0) * 1e-10);
    [model, current_rate, weekly, width]
        .into_iter()
        .all(f64::is_finite)
        .then_some(Prediction {
            model,
            current_rate,
            weekly,
            width,
            current: last.value,
        })
}

fn score_fold(
    totals: &mut Totals,
    grid: &Grid<'_>,
    origin: i64,
    ahead: i64,
    step: i64,
    event: WarningEvent,
    policy: WarningPolicy,
) {
    totals.attempted += 1;
    let Some(p) = predict(grid, origin, step, ahead) else {
        return;
    };
    let Some(outcomes) = (origin + 1..=origin + ahead)
        .map(|i| grid.get(&i).map(|o| o.point.value))
        .collect::<Option<Vec<_>>>()
    else {
        return;
    };
    let Some(&actual) = outcomes.last() else { return };
    let errors = [p.model - actual, p.current_rate - actual, p.weekly - actual].map(f64::abs);
    if !errors.iter().all(|error| error.is_finite()) {
        return;
    }
    if totals.evaluated < 3 {
        totals.recent_error += errors[0];
    }
    totals.evaluated += 1;
    for (sum, err) in totals.errors.iter_mut().zip(errors) {
        *sum += err;
    }
    totals.covered += u32::from(errors[0] <= p.width);
    if !event.can_warn(p.current) {
        return;
    }
    let predicted = event.at_risk(p.model);
    let realized = match event {
        WarningEvent::PersistentBacklog => event.at_risk(actual).then_some(ahead as u64 * step as u64),
        WarningEvent::Threshold(_, _) => outcomes
            .iter()
            .position(|v| event.at_risk(*v))
            .map(|index| (index as u64 + 1) * step as u64),
    };
    totals.warnings += u32::from(predicted);
    totals.false_alarms += u32::from(predicted && realized.is_none());
    if let Some(lead) = realized {
        totals.events += 1;
        if predicted {
            totals.hits += 1;
            totals.lead += lead;
            totals.actionable += u32::from(lead >= policy.minimum_lead_seconds);
        }
    }
}

/// Compare forecasts for one workload on disjoint held-out horizons of its current generation.
/// Workload histories are bounded by the connector response. Missing cells count as abstentions.
pub fn evaluate(
    workload: String,
    observations: &[Observation],
    event: WarningEvent,
    step: u64,
    now: i64,
    policy: WarningPolicy,
) -> WorkloadForecastGate {
    let latest = observations.last();
    let regime = latest.map_or(ForecastRegime::Unknown, |o| o.regime);
    let generation = latest.and_then(|o| o.generation.clone());
    let mut reasons = Vec::new();
    let mut totals = BTreeMap::new();
    let mut predicted = false;
    if generation.is_none() {
        reasons.push("unknown_generation".into());
    }
    if regime == ForecastRegime::Unknown {
        reasons.push("unknown_regime".into());
    }
    if !policy.valid()
        || step == 0
        || step > 3600
        || !policy.horizon_seconds.is_multiple_of(step)
        || !(WEEK as u64).is_multiple_of(step)
    {
        reasons.push("unsupported_interval".into());
    } else if let Some(last) = latest {
        let step = step as i64;
        let ahead = policy.horizon_seconds as i64 / step;
        let offset = observations
            .iter()
            .rposition(|row| row.generation != generation)
            .map_or(0, |i| i + 1);
        let grid: Grid<'_> = observations[offset..]
            .iter()
            .map(|o| (o.point.at_seconds / step, o))
            .collect();
        let first = observations[offset].point.at_seconds / step;
        let end = last.point.at_seconds / step;
        // A weekly comparator cannot be observed before the initial warm-up.
        let first_origin = first + WEEK / step - ahead;
        if end - first < WEEK / step {
            reasons.push(
                if offset > 0 {
                    "new_generation"
                } else {
                    "weekly_history_missing"
                }
                .into(),
            );
        }
        if now.saturating_sub(last.point.at_seconds) > step * 2 {
            reasons.push("source_stale".into());
        }
        for origin in (first_origin..=end - ahead).rev().step_by(ahead as usize).take(128) {
            let regime = grid.get(&origin).map_or(ForecastRegime::Unknown, |o| o.regime);
            score_fold(
                totals.entry(regime).or_default(),
                &grid,
                origin,
                ahead,
                step,
                event,
                policy,
            );
        }
        if let Some(p) = predict(&grid, end, step, ahead) {
            predicted = event.can_warn(p.current) && event.at_risk(p.model);
        } else {
            reasons.push("current_window_incomplete".into());
        }
    }
    if let Some(active) = totals.get(&regime)
        && active.evaluated >= 7
    {
        let earlier = (active.errors[0] - active.recent_error) / f64::from(active.evaluated - 3);
        if active.recent_error / 3.0 > earlier * 2.0 + 1e-9 {
            reasons.push("error_drift".into());
        }
    }
    let regimes: Vec<_> = [
        ForecastRegime::OffPeak,
        ForecastRegime::Peak,
        ForecastRegime::PostScale,
        ForecastRegime::Unknown,
    ]
    .into_iter()
    .map(|r| totals.remove(&r).unwrap_or_default().score(r))
    .collect();
    if let Some(score) = regimes.iter().find(|s| s.regime == regime) {
        if score.evaluated < policy.minimum_folds {
            reasons.push("too_few_folds".into());
        }
        if score.abstention_rate.is_some_and(|v| v > policy.maximum_abstention)
            || regimes.iter().any(|s| {
                s.regime == ForecastRegime::Unknown
                    && s.abstained > 0
                    && s.abstained as f64 / f64::from(regimes.iter().map(|s| s.attempted).sum::<u32>().max(1))
                        > policy.maximum_abstention
            })
        {
            reasons.push("missing_intervals".into());
        }
        if score.interval_coverage.is_some_and(|v| v < policy.minimum_coverage) {
            reasons.push("poor_interval_coverage".into());
        }
        if score.false_alarm_ratio.is_some_and(|v| v > policy.maximum_false_alarms) {
            reasons.push("too_many_false_alarms".into());
        }
        if score
            .actionable_share
            .is_none_or(|v| v < policy.minimum_actionable_share)
        {
            reasons.push("insufficient_lead_evidence".into());
        }
        if let (Some(model), Some(rate), Some(week)) =
            (score.model_mae, score.current_rate_mae, score.previous_week_mae)
        {
            let tolerance = model.max(1.0) * 1e-9;
            if rate + tolerance < model || week + tolerance < model {
                reasons.push("baseline_better".into());
            }
        }
    }
    let eligible = reasons.is_empty();
    WorkloadForecastGate {
        workload,
        generation,
        current_regime: regime,
        eligible,
        warning: eligible && predicted,
        reasons,
        regimes,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use ForecastRegime::*;
    fn policy() -> WarningPolicy {
        WarningPolicy {
            horizon_seconds: 21600,
            minimum_lead_seconds: 7200,
            minimum_folds: 4,
            maximum_abstention: 0.25,
            maximum_false_alarms: 0.2,
            minimum_coverage: 0.75,
            minimum_actionable_share: 0.5,
        }
    }
    fn history() -> Vec<Observation> {
        (0..=720)
            .map(|i| Observation {
                point: ObservedPoint {
                    at_seconds: i * 3600,
                    value: 1000. + i as f64,
                },
                generation: Some("a".into()),
                regime: if i % 24 < 12 { OffPeak } else { Peak },
            })
            .collect()
    }
    #[test]
    fn identical_origins_compare_both_baselines_and_count_lead_by_regime() {
        let rows = history();
        let gate = evaluate(
            "orders".into(),
            &rows,
            WarningEvent::PersistentBacklog,
            3600,
            720 * 3600,
            policy(),
        );
        assert!(gate.warning, "{:?}", gate.reasons);
        for score in &gate.regimes[..2] {
            assert!(score.evaluated > 35);
            assert_eq!(score.model_mae, Some(0.0));
            assert_eq!(score.current_rate_mae, Some(0.0));
            assert_eq!(score.previous_week_mae, Some(168.));
            assert_eq!(score.false_alarm_ratio, Some(0.0));
            assert_eq!(score.actionable_share, Some(1.0));
            assert_eq!(score.mean_lead_seconds, Some(21600.));
        }
        assert_eq!(gate.regimes[2].model_mae, None);
        let mut future = rows.clone();
        future.iter_mut().skip(301).for_each(|o| o.point.value = 1e8);
        let endpoint = |rows: &[Observation]| {
            let grid = rows.iter().map(|o| (o.point.at_seconds / 3600, o)).collect();
            predict(&grid, 300, 3600, 6).unwrap().model
        };
        assert_eq!(endpoint(&future), endpoint(&rows));
    }
    #[test]
    fn scores_false_warnings_and_short_lead_without_counting_an_existing_breach() {
        let mut rows = history();
        let event = WarningEvent::Threshold(1340., ThresholdDirection::Upper);
        for (i, row) in rows.iter_mut().enumerate().skip(336).take(6) {
            row.point.value = if i == 336 { 1336. } else { 1337. };
        }
        let grid = rows.iter().map(|r| (r.point.at_seconds / 3600, r)).collect();
        let mut total = Totals::default();
        score_fold(&mut total, &grid, 335, 6, 3600, event, policy());
        assert_eq!(total.warnings, 1);
        assert_eq!(total.false_alarms, 1);
        rows[336].point.value = 1341.;
        let grid = rows.iter().map(|r| (r.point.at_seconds / 3600, r)).collect();
        score_fold(&mut total, &grid, 335, 6, 3600, event, policy());
        score_fold(&mut total, &grid, 336, 6, 3600, event, policy());
        let score = total.score(ForecastRegime::Peak);
        assert_eq!(score.evaluated, 3);
        assert_eq!(score.false_alarm_ratio, Some(0.5));
        assert_eq!(score.actionable_share, Some(0.));
        assert_eq!(score.mean_lead_seconds, Some(3600.));
    }
    #[test]
    fn gaps_restarts_and_weekly_baseline_win_suspend_warnings() {
        let mut rows = history();
        for row in &mut rows {
            let hour = row.point.at_seconds / 3600;
            row.point.value = 300.0 + ((hour % 168) as f64 / 24.).sin() * 100.;
        }
        let gate = evaluate(
            "x".into(),
            &rows,
            WarningEvent::PersistentBacklog,
            3600,
            720 * 3600,
            policy(),
        );
        assert!(gate.reasons.iter().any(|r| r == "baseline_better"));
        rows.retain(|r| !(300..570).contains(&(r.point.at_seconds / 3600)));
        let gate = evaluate(
            "x".into(),
            &rows,
            WarningEvent::PersistentBacklog,
            3600,
            720 * 3600,
            policy(),
        );
        assert!(gate.reasons.iter().any(|r| r == "missing_intervals"));
        for row in rows.iter_mut().rev().take(4) {
            row.generation = Some("b".into());
            row.regime = PostScale;
        }
        let gate = evaluate(
            "x".into(),
            &rows,
            WarningEvent::PersistentBacklog,
            3600,
            720 * 3600,
            policy(),
        );
        assert!(!gate.eligible && gate.reasons.iter().any(|r| r == "new_generation"));
        assert!(
            gate.regimes
                .iter()
                .all(|r| r.evaluated == 0 && r.false_alarm_ratio.is_none())
        );
    }
}
