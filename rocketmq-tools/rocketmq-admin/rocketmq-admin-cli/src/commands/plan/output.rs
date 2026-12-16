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

//! Bounded presentation of the queue decisions. No remote error text,
//! endpoints, raw generations or local filesystem paths.
use super::PlanTask;
use crate::commands::task::{Data, Operation, Report, Status};
use rocketmq_admin_core::read_client_adapter::offset_plan::{Blocker, OffsetPreview, PlanError, QueuePreview};
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PlanOutput {
    pub expected_cluster: String,
    pub rewind_to: String,
    pub utc: String,
    pub timestamp_millis: String,
    pub eligible: bool,
    pub remote_writes: u8,
    pub rewind_queues: usize,
    pub skipped_queues: usize,
    pub blocked_queues: usize,
    pub impact_offsets: Option<String>,
    pub queues: Vec<QueuePreview>,
    pub saved_review: Option<SavedReview>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct SavedReview {
    pub review_id: String,
    pub digest: String,
    pub expires_at_millis: String,
}

pub(super) fn failure(error: PlanError) -> Report {
    let (status, stage) = match error {
        PlanError::Invalid => (Status::Invalid, "options"),
        PlanError::MissingTopic => (Status::NotFound, "topic_route"),
        PlanError::Denied => (Status::Denied, "read"),
        PlanError::Cancelled => (Status::Cancelled, "stop"),
        PlanError::Timeout => (Status::Timeout, "read"),
        PlanError::StaticTopic => (Status::Blocked, "static_topic"),
        PlanError::TargetLimit => (Status::Blocked, "target_limit"),
        PlanError::RouteMismatch => (Status::Blocked, "route_mismatch"),
        PlanError::MasterMismatch => (Status::Blocked, "master_mismatch"),
        PlanError::Changed => (Status::Blocked, "evidence_changed"),
        PlanError::Unavailable => (Status::Failed, "read"),
        PlanError::Malformed => (Status::Failed, "invalid_evidence"),
    };
    Report::failure(Operation::PlanOffset, status, stage)
}

pub(super) fn saved(report: &mut Report, id: String, digest: String, expires: i64) {
    if let Data::Plan(plan) = &mut report.data {
        plan.saved_review = Some(SavedReview {
            review_id: id,
            digest,
            expires_at_millis: expires.to_string(),
        });
    }
}

pub(super) fn report(task: &PlanTask, preview: &OffsetPreview) -> Report {
    let rows = preview.rows();
    let eligible = preview.eligible();
    let rewind_queues = rows.iter().filter(|row| row.delta.is_some_and(|d| d < 0)).count();
    let skipped_queues = rows.iter().filter(|row| row.delta == Some(0)).count();
    let impact_offsets = rows
        .iter()
        .try_fold(0u128, |sum, row| Some(sum + u128::from(row.delta?.unsigned_abs())));
    let output = PlanOutput {
        expected_cluster: task.request.cluster.clone(),
        rewind_to: task.original.clone(),
        utc: task.utc.clone(),
        timestamp_millis: task.request.timestamp.to_string(),
        eligible,
        remote_writes: 0,
        rewind_queues,
        skipped_queues,
        blocked_queues: rows.len() - rewind_queues - skipped_queues,
        impact_offsets: impact_offsets.map(|n| n.to_string()),
        queues: rows.to_vec(),
        saved_review: None,
    };
    let mut report = Report::new(
        Operation::PlanOffset,
        if eligible { Status::Planned } else { Status::Blocked },
        Data::Plan(Box::new(output)),
    );
    report.scope.context = Some(task.selected.target.name().to_owned());
    report.scope.topic = Some(task.request.topic.clone());
    report.scope.group = Some(task.request.consumer_group.clone());
    // A source here is a responding pinned master. Proof eligibility is
    // reported separately for every queue, including legacy observations.
    report.coverage.expected_sources = Some(task.selected.target.request().masters().len());
    report.coverage.observed_sources = report.coverage.expected_sources;
    if rewind_queues > 0 {
        report.warnings.push("duplicate_processing_risk");
    }
    if rows.iter().any(|r| r.forward_blocked) {
        report.warnings.push("forward_move_blocked");
    }
    for row in rows {
        let Some(reason) = row.blocker else { continue };
        let stage = match reason {
            Blocker::MissingProof => "missing_proof",
            Blocker::UnsupportedConditional => "unsupported_conditional",
            Blocker::PendingReset => "pending_reset",
            Blocker::Uncommitted => "uncommitted",
            Blocker::InvalidOffset => "invalid_offset",
            Blocker::OutsideRetention => "outside_retention",
            Blocker::MissingBounds => "missing_bounds",
            Blocker::UnverifiedMinimum => "unverified_minimum",
        };
        if !report
            .failures
            .iter()
            .any(|f| f.target == row.broker && f.stage == stage)
        {
            report.record_lag_error(&row.broker, stage);
        }
    }
    if !eligible && task.save.is_some() {
        report.warnings.push("review_not_saved");
    }
    report
}
