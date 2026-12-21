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

//! Offset outcomes are queue-scoped. Validate their exact correspondence
//! with the durable intent before publishing them or using them for undo.

use rocketmq_admin_core::core::supervised_mutation::MutationFailureCode;

use super::*;

#[derive(Clone, Copy, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(in crate::next) enum State {
    Unchanged,
    Verified,
    Conflict,
    Unverified,
    Unknown,
    NotSent,
}

impl State {
    pub(in crate::next) fn label(self) -> &'static str {
        match self {
            Self::Unchanged => "unchanged",
            Self::Verified => "verified",
            Self::Conflict => "conflict",
            Self::Unverified => "unverified",
            Self::Unknown => "unknown",
            Self::NotSent => "not sent",
        }
    }

    fn outcome(self) -> Outcome {
        match self {
            Self::Unchanged => Outcome::Unchanged,
            Self::Verified => Outcome::Verified,
            Self::Conflict | Self::Unverified => Outcome::Failed,
            Self::Unknown => Outcome::Unknown,
            Self::NotSent => Outcome::NotAttempted,
        }
    }
}

pub(in crate::next) fn state(row: &OffsetResetTargetReport) -> Option<State> {
    use MutationFailureCode::{Conflict, Unavailable, VerificationFailed};

    if row
        .observed_offset
        .is_some_and(|offset| offset < 0 && !(offset == -1 && row.failure == Some(Conflict)))
    {
        return None;
    }
    let same = row.observed_offset == Some(row.planned_offset);
    let needed = row.expected_offset != row.planned_offset;
    match (needed, row.applied, row.changed, row.failure) {
        (false, Some(false), false, None) if same => Some(State::Unchanged),
        (true, Some(true), true, None) if same => Some(State::Verified),
        (true, Some(true), true, Some(VerificationFailed)) if !same => Some(State::Unverified),
        (true, Some(false), false, Some(Conflict)) if row.observed_offset.is_some() => Some(State::Conflict),
        (true, None, false, Some(Unavailable)) => Some(State::Unknown),
        (true, Some(false), true, None) if row.observed_offset.is_none() => Some(State::NotSent),
        _ => None,
    }
}

// A Broker with both a verified write and an unsent change cannot be
// described as entirely verified or entirely untouched.
fn combine(a: Outcome, b: Outcome) -> Outcome {
    use Outcome::*;
    match (a, b) {
        (Unknown, _) | (_, Unknown) => Unknown,
        (Failed, _) | (_, Failed) | (Verified, NotAttempted) | (NotAttempted, Verified) => Failed,
        (Unchanged, next) | (next, Unchanged) => next,
        (Verified, Verified) => Verified,
        (NotAttempted, NotAttempted) => NotAttempted,
    }
}

pub(super) fn summarize(plan: &RecordedPlan, queues: &[OffsetResetTargetReport]) -> Option<Results> {
    let rows = &plan.offset_action()?.rows;
    if rows.len() != queues.len() {
        return None;
    }
    let mut brokers = Results::new();
    let mut stopped = false;
    for (row, result) in rows.iter().zip(queues) {
        if row.broker_name != result.broker_name
            || row.queue_id != result.queue_id
            || row.current_offset != result.expected_offset
            || row.planned_offset != result.planned_offset
        {
            return None;
        }
        let state = state(result)?;
        match state {
            State::Unchanged => {}
            State::NotSent => stopped = true,
            _ if stopped => return None,
            State::Verified => {}
            State::Conflict | State::Unverified | State::Unknown => stopped = true,
        }
        let summary = brokers.entry(row.broker_name.clone()).or_insert(BrokerResult {
            outcome: Outcome::Unchanged,
            version: None,
        });
        summary.outcome = combine(summary.outcome, state.outcome());
    }
    Some(brokers)
}

impl Receipt {
    pub(super) fn valid_queues(&self, plan: &RecordedPlan) -> bool {
        if plan.offset_action().is_some() {
            summarize(plan, &self.queues).is_some_and(|summary| summary == self.brokers)
        } else {
            self.queues.is_empty()
        }
    }

    pub(super) fn queue_status(&self) -> Option<&'static str> {
        if self.queues.is_empty() {
            return None;
        }
        let mut changes = self.queues.iter().filter_map(state).filter(|s| *s != State::Unchanged);
        Some(match changes.next() {
            None => State::Unchanged.label(),
            Some(first) if changes.all(|s| s == first) => first.label(),
            _ => "partial",
        })
    }
}
