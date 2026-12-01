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

use super::fact;
use chrono::{DateTime, Utc};
use rocketmq_sre_contracts::{
    ExecutionObservationFact as Fact, ExecutionObservationReason as Reason, ExecutionObservationSource as Source,
    ExecutionObservationState as State, ExecutionStepObservation, ExecutionWorkloadEvidence as Sample,
    ExecutionWorkloadPhase as Phase,
};

pub(super) fn project(
    steps: &[ExecutionStepObservation],
    samples: &[Sample],
    partial: bool,
    history_partial: bool,
    now: DateTime<Utc>,
) -> Fact {
    if samples.is_empty() {
        return fact(
            State::Unknown,
            Source::NotObserved,
            Reason::IndependentBusinessObservationMissing,
        );
    }
    if partial {
        return independent(State::Unknown, Reason::PartialHistory);
    }
    let mut results = Vec::new();
    for step in steps {
        let mut groups = BTreeMap::new();
        for row in samples.iter().filter(|s| s.plan_step_id == step.plan_step_id) {
            groups
                .entry((row.investigation_id, &row.population_ref, &row.objective_ref))
                .or_insert_with(Vec::new)
                .push(row);
        }
        if groups.is_empty() {
            results.push(independent(
                State::Unknown,
                Reason::IndependentBusinessObservationMissing,
            ));
        }
        for group in groups.values() {
            results.push(assess(step, group, history_partial, now));
        }
    }
    // A healthy sample for one objective cannot hide a failed or unmeasured objective.
    for state in [
        State::NotSatisfied,
        State::Unknown,
        State::Observed,
        State::Satisfied,
        State::NotObserved,
    ] {
        if let Some(result) = results.iter().find(|result| result.state == state) {
            return result.clone();
        }
    }
    independent(State::Unknown, Reason::IndependentBusinessObservationMissing)
}

fn independent(state: State, reason: Reason) -> Fact {
    fact(state, Source::IndependentBusinessObservation, reason)
}

fn assess(step: &ExecutionStepObservation, rows: &[&Sample], history_partial: bool, now: DateTime<Utc>) -> Fact {
    if rows.iter().any(|row| row.effective_at > now) {
        return independent(State::Unknown, Reason::SourceFuture);
    }
    if rows.iter().all(|row| row.phase == Phase::NotApplicable) {
        return independent(State::NotObserved, Reason::WorkloadNotApplicable);
    }
    if rows.iter().any(|row| row.phase == Phase::NotApplicable) {
        return independent(State::Unknown, Reason::WorkloadMeasurementConflict);
    }
    let Some(latest) = step.attempts.iter().max_by_key(|attempt| attempt.intended_at) else {
        return independent(State::Unknown, Reason::NoEffectResult);
    };
    let Some(anchor) = latest.result_at else {
        return independent(State::Unknown, Reason::NoEffectResult);
    };
    let outcome = match latest_window(rows, Phase::Outcome, |s| {
        s.window_start.is_some_and(|start| start >= anchor)
    }) {
        Err(()) => return independent(State::Unknown, Reason::WorkloadMeasurementConflict),
        Ok(None) => return independent(State::Unknown, Reason::WorkloadObservationBeforeEffect),
        Ok(Some(value)) => value,
    };
    match meets(outcome) {
        None => return independent(State::Unknown, Reason::WorkloadTrafficMissing),
        Some(false) => return independent(State::NotSatisfied, Reason::WorkloadObjectiveMissed),
        Some(true) => {}
    }
    if history_partial
        || step.partial
        || latest.fact.state != State::Observed
        || latest.effect_state != Some(rocketmq_sre_contracts::EffectState::Confirmed)
    {
        return independent(State::Unknown, Reason::EffectUnknown);
    }
    let first = step.attempts.iter().map(|a| a.intended_at).min().unwrap_or(anchor);
    let baseline = match latest_window(rows, Phase::Baseline, |s| s.effective_at <= first) {
        Err(()) => return independent(State::Unknown, Reason::WorkloadMeasurementConflict),
        Ok(None) => return independent(State::Unknown, Reason::WorkloadBaselineMissing),
        Ok(Some(value)) => value,
    };
    if baseline.target_basis_points != outcome.target_basis_points
        || baseline.window_start.map(|s| baseline.effective_at - s)
            != outcome.window_start.map(|s| outcome.effective_at - s)
    {
        return independent(State::Unknown, Reason::WorkloadWindowIncomparable);
    }
    match meets(baseline) {
        None => independent(State::Unknown, Reason::WorkloadTrafficMissing),
        Some(true) => independent(State::Observed, Reason::WorkloadHealthyAtBaseline),
        Some(false) => independent(State::Satisfied, Reason::WorkloadObjectiveMetAfterDegradation),
    }
}

// Rows arrive in descending effective-time order. Contradictory source records
// at the same timestamp cannot be resolved by delivery order or a UUID tie-break.
fn latest_window<'a>(
    rows: &[&'a Sample],
    phase: Phase,
    within: impl Fn(&Sample) -> bool,
) -> Result<Option<&'a Sample>, ()> {
    let mut eligible = rows.iter().copied().filter(|s| s.phase == phase && within(s));
    let Some(first) = eligible.next() else { return Ok(None) };
    if eligible.take_while(|s| s.effective_at == first.effective_at).any(|s| {
        (s.window_start, s.good, s.total, s.target_basis_points)
            != (first.window_start, first.good, first.total, first.target_basis_points)
    }) {
        Err(())
    } else {
        Ok(Some(first))
    }
}

fn meets(sample: &Sample) -> Option<bool> {
    let total = u64::from(sample.total?);
    (total > 0).then_some(u64::from(sample.good?) * 10_000 >= total * u64::from(sample.target_basis_points?))
}
