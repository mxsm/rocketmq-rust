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

//! Only counts, closed outcomes and numeric evidence cross the local IPC boundary.
use rocketmq_admin_core::diagnostics::{Data, Report, Status};
use rocketmq_admin_core::read_client_adapter::DoctorStatus;
use rocketmq_error::Result;
use rocketmq_tui_protocol::{
    DiagnoseLagSummary, DiagnosticStatus, DoctorCheck, DoctorSummary, InspectMessageSummary, LagTrend,
    PlanOffsetSummary, QuerySummary, WatchLagSummary,
};

use crate::errors::invariant_violated;

fn status(status: Status) -> Result<DiagnosticStatus> {
    Ok(match status {
        Status::Complete => DiagnosticStatus::Complete,
        Status::SnapshotOnly => DiagnosticStatus::SnapshotOnly,
        Status::Partial => DiagnosticStatus::Partial,
        Status::Invalid => DiagnosticStatus::Invalid,
        Status::NotFound => DiagnosticStatus::NotFound,
        Status::Failed => DiagnosticStatus::Failed,
        Status::Timeout => DiagnosticStatus::Timeout,
        Status::Denied => DiagnosticStatus::Denied,
        Status::Cancelled => DiagnosticStatus::Cancelled,
        Status::Planned => DiagnosticStatus::Planned,
        Status::Blocked => DiagnosticStatus::Blocked,
        Status::Local => return Err(invariant_violated("unexpected diagnostic status")),
    })
}

fn check(value: DoctorStatus) -> DoctorCheck {
    match value {
        DoctorStatus::NotChecked => DoctorCheck::NotChecked,
        DoctorStatus::Interrupted => DoctorCheck::Interrupted,
        DoctorStatus::Passed => DoctorCheck::Passed,
        DoctorStatus::ClusterMismatch => DoctorCheck::ClusterMismatch,
        DoctorStatus::MasterMissing => DoctorCheck::MasterMissing,
        DoctorStatus::UnexpectedMaster => DoctorCheck::UnexpectedMaster,
        DoctorStatus::Duplicate => DoctorCheck::Duplicate,
        DoctorStatus::InvalidEvidence => DoctorCheck::InvalidEvidence,
        DoctorStatus::RouteMissing => DoctorCheck::RouteMissing,
        DoctorStatus::RouteMismatch => DoctorCheck::RouteMismatch,
        DoctorStatus::Denied => DoctorCheck::Denied,
        DoctorStatus::Timeout => DoctorCheck::Timeout,
        DoctorStatus::DeadlineSkipped => DoctorCheck::DeadlineSkipped,
        DoctorStatus::Unavailable => DoctorCheck::Unavailable,
        DoctorStatus::BudgetExhausted => DoctorCheck::BudgetExhausted,
    }
}

fn count(value: usize) -> Result<u32> {
    u32::try_from(value).map_err(|_| invariant_violated("diagnostic count overflow"))
}

pub(crate) fn diagnostic(id: &str, report: &Report) -> Result<QuerySummary> {
    let status = status(report.status)?;
    if matches!(report.status, Status::Planned | Status::Blocked) && id != "plan.offset" {
        return Err(invariant_violated("unexpected plan status"));
    }
    match (id, &report.data) {
        ("plan.offset", Data::Plan(data)) if data.remote_writes == 0 && data.saved_review.is_none() => {
            Ok(QuerySummary::PlanOffset(PlanOffsetSummary {
                status,
                eligible: data.eligible,
                rewind_queues: count(data.rewind_queues)?,
                skipped_queues: count(data.skipped_queues)?,
                blocked_queues: count(data.blocked_queues)?,
                impact_offsets: data
                    .impact_offsets
                    .as_deref()
                    .map(str::parse)
                    .transpose()
                    .map_err(|_| invariant_violated("invalid offset impact"))?,
                remote_writes: 0,
            }))
        }
        ("inspect.message", Data::Message(data)) => Ok(QuerySummary::InspectMessage(InspectMessageSummary {
            status,
            candidates: count(data.candidates.len())?,
            selected: data.selected.map(count).transpose()?,
            lookup_truncated: data.lookup_truncated,
            passed: data.progress.as_ref().and_then(|p| p.passed),
            gap: data.progress.as_ref().and_then(|p| p.gap),
            trace_records: count(data.trace_records)?,
            trace_truncated: data.trace_truncated,
        })),
        ("doctor", Data::Doctor(data)) => Ok(QuerySummary::Doctor(DoctorSummary {
            status,
            identity: check(data.identity),
            route: check(data.route),
            expected_masters: count(data.masters.len())?,
            passed_masters: count(data.masters.values().filter(|s| **s == DoctorStatus::Passed).count())?,
        })),
        ("diagnose.lag", Data::Lag(data)) => Ok(QuerySummary::DiagnoseLag(DiagnoseLagSummary {
            status,
            samples: count(data.samples.len())?,
            first_total_lag: data.first_total_lag,
            total_lag: data.total_lag,
            observed_lag: data.observed_lag,
            lag_delta: data.lag_delta,
            truncated: report.coverage.truncated,
        })),
        ("watch.lag", Data::Watch(data)) => Ok(QuerySummary::WatchLag(WatchLagSummary {
            status,
            rounds: count(data.rounds)?,
            recorded_rounds: count(data.recorded_rounds)?,
            complete_rounds: count(data.complete_rounds)?,
            missing_rounds: count(data.missing_rounds)?,
            first_total_lag: data.first_total_lag,
            total_lag: data.total_lag,
            lag_delta: data.lag_delta,
            trend: match data.trend {
                Some("rising") => Some(LagTrend::Rising),
                Some("recovering") => Some(LagTrend::Recovering),
                Some("steady") => Some(LagTrend::Steady),
                Some("mixed") => Some(LagTrend::Mixed),
                Some(_) => return Err(invariant_violated("unexpected watch trend")),
                None => None,
            },
        })),
        // Preflight and runtime failures can precede the first observation.
        ("plan.offset", Data::Empty) => Ok(QuerySummary::PlanOffset(PlanOffsetSummary {
            status,
            eligible: false,
            rewind_queues: 0,
            skipped_queues: 0,
            blocked_queues: 0,
            impact_offsets: None,
            remote_writes: 0,
        })),
        ("inspect.message", Data::Empty) => Ok(QuerySummary::InspectMessage(InspectMessageSummary {
            status,
            candidates: 0,
            selected: None,
            lookup_truncated: false,
            passed: None,
            gap: None,
            trace_records: 0,
            trace_truncated: false,
        })),
        ("doctor", Data::Empty) => Ok(QuerySummary::Doctor(DoctorSummary {
            status,
            identity: DoctorCheck::NotChecked,
            route: DoctorCheck::NotChecked,
            expected_masters: 0,
            passed_masters: 0,
        })),
        ("diagnose.lag", Data::Empty) => Ok(QuerySummary::DiagnoseLag(DiagnoseLagSummary {
            status,
            samples: 0,
            first_total_lag: None,
            total_lag: None,
            observed_lag: None,
            lag_delta: None,
            truncated: false,
        })),
        ("watch.lag", Data::Empty) => Ok(QuerySummary::WatchLag(WatchLagSummary {
            status,
            rounds: 0,
            recorded_rounds: 0,
            complete_rounds: 0,
            missing_rounds: 0,
            first_total_lag: None,
            total_lag: None,
            lag_delta: None,
            trend: None,
        })),
        _ => Err(invariant_violated("diagnostic command and evidence disagree")),
    }
}
