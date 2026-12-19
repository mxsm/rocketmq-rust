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

//! Read-only offset plans. Validation, timing and the bounded evidence
//! projection are shared. Publication remains local to the caller.
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use futures::future::Shared;
use futures::FutureExt;
use regex::Regex;
use serde::Serialize;

use super::{Data, Report, Status, Stop, Target, REVIEW_TIMEOUT};
use crate::core::query::MAX_ADMIN_SOURCE_FAILURES;
use crate::core::supervised_mutation::OffsetResetPreviewRequest;
use crate::core::{AdminError, AdminResult};
use crate::read_client_adapter::offset_plan::{validate_rewind_scope, OffsetPreview, PlanError, QueuePreview};
use crate::read_client_adapter::ClientRuntime;

fn parse_time(text: &str) -> Option<(i64, String)> {
    // chrono also accepts a space, leap seconds and precision beyond the
    // wire millisecond. Reject those and RFC 3339's unknown -00:00 zone.
    let grammar = Regex::new(
        r"^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-5][0-9](?:\.[0-9]{1,3})?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})$",
    )
    .ok()?;
    if text.len() > 29 || text.ends_with("-00:00") || !grammar.is_match(text) {
        return None;
    }
    let instant = DateTime::parse_from_rfc3339(text).ok()?.with_timezone(&Utc);
    let ms = instant.timestamp_millis();
    let utc = instant.to_rfc3339_opts(SecondsFormat::Millis, true);
    (ms >= 0 && utc.len() == 24).then_some((ms, utc))
}

/// An exact business target and millisecond instant. The preview always
/// uses rewind-only mode and never opens a mutation session.
pub struct OffsetPlan {
    request: OffsetResetPreviewRequest,
    original: String,
    utc: String,
}

impl OffsetPlan {
    /// # Errors
    /// Rejects invalid or reserved scopes and RFC 3339 timestamps without
    /// a known zone, before the epoch or more precise than milliseconds.
    pub fn try_new(cluster: &str, group: &str, topic: &str, rewind_to: &str) -> AdminResult<Self> {
        validate_rewind_scope(cluster, group, topic)
            .map_err(|_| AdminError::invalid_argument("options", "invalid rewind scope"))?;
        let (timestamp, utc) =
            parse_time(rewind_to).ok_or_else(|| AdminError::invalid_argument("rewind_time", "invalid rewind time"))?;
        Ok(Self {
            request: OffsetResetPreviewRequest {
                cluster: cluster.to_owned(),
                consumer_group: group.to_owned(),
                topic: topic.to_owned(),
                timestamp,
                force: false,
            },
            original: rewind_to.to_owned(),
            utc,
        })
    }

    pub fn timeout(&self) -> Duration {
        REVIEW_TIMEOUT
    }

    /// The validated business scope and rewind policy for both sessions.
    pub fn request(&self) -> &OffsetResetPreviewRequest {
        &self.request
    }

    /// Project the same queue evidence as the read-only plan command.
    /// Evidence for another request is never eligible for execution.
    pub fn output(&self, preview: &OffsetPreview) -> PlanOutput {
        let rows = preview.rows();
        let eligible = preview.is_for(&self.request) && preview.eligible();
        let rewind_queues = rows.iter().filter(|row| row.delta.is_some_and(|d| d < 0)).count();
        let skipped_queues = rows.iter().filter(|row| row.delta == Some(0)).count();
        let impact_offsets = rows
            .iter()
            .try_fold(0u128, |sum, row| Some(sum + u128::from(row.delta?.unsigned_abs())));
        PlanOutput {
            expected_cluster: self.request.cluster.clone(),
            rewind_to: self.original.clone(),
            utc: self.utc.clone(),
            timestamp_millis: self.request.timestamp.to_string(),
            eligible,
            remote_writes: 0,
            rewind_queues,
            skipped_queues,
            blocked_queues: rows.len() - rewind_queues - skipped_queues,
            impact_offsets: impact_offsets.map(|n| n.to_string()),
            queues: rows.to_vec(),
            saved_review: None,
        }
    }

    /// Covers 1,000 rows with maximum-length identifiers and decimal offsets.
    pub const MAX_REVIEW_BYTES: usize = 1024 * 1024;

    /// Compare a private v1 review to an independently obtained, fresh
    /// preview. The returned exclusive expiry must be rechecked at dispatch.
    /// A match grants no authority to write or to skip confirmation.
    ///
    /// # Errors
    /// Rejects malformed, altered, stale, incomplete or mismatched reviews.
    pub fn verify_review(&self, preview: &OffsetPreview, context: &str, bytes: &[u8], now_ms: i64) -> AdminResult<i64> {
        let invalid = || AdminError::invalid_argument("review", "invalid, changed or expired offset review");
        if bytes.len() > Self::MAX_REVIEW_BYTES || !preview.is_for(&self.request) {
            return Err(invalid());
        }
        preview
            .validate_review(context, &self.original, &self.utc, bytes, now_ms)
            .map_err(|_| invalid())
    }

    /// Run the same preview with an optional in-memory handoff of eligible
    /// evidence. This entry point is for a lifecycle owner that always awaits
    /// cleanup and shares the stop future with any subsequent publication.
    /// Other callers should use [super::Target::run].
    pub async fn observe_with_capture<T>(
        &self,
        target: &Target,
        runtime: Arc<ClientRuntime>,
        stop: Shared<impl Future<Output = Stop>>,
        capture: impl FnOnce(&OffsetPreview, &PlanOutput) -> Result<Option<T>, PlanError>,
    ) -> (Report, Option<T>) {
        if self.request.cluster != target.request().cluster() {
            return (failure(PlanError::Invalid), None);
        }
        let mut session = match target.open_until(runtime, &stop, "stop").await {
            Ok(session) => session,
            Err(report) => return (*report, None),
        };
        let result = session
            .preview_rewind(target.request(), &self.request, stop.clone().map(drop))
            .await;
        session.shutdown().await;
        if let Some(reason) = stop.clone().now_or_never() {
            return (reason.report_at("stop"), None);
        }
        let preview = match result {
            Ok(preview) => preview,
            Err(error) => return (failure(error), None),
        };
        let output = self.output(&preview);
        let handoff = if output.eligible {
            match capture(&preview, &output) {
                Ok(value) => value,
                Err(error) => return (failure(error), None),
            }
        } else {
            None
        };
        let report = report(self, target, output);
        if let Some(reason) = stop.now_or_never() {
            return (reason.report_at("stop"), None);
        }
        (report, handoff)
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanOutput {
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
    /// Optional local acknowledgement. The diagnostic itself never publishes a review.
    pub saved_review: Option<SavedReview>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct SavedReview {
    pub review_id: String,
    pub digest: String,
    pub expires_at_millis: String,
}

fn failure(error: PlanError) -> Report {
    let (status, stage) = match error {
        PlanError::Invalid => (Status::Invalid, "options"),
        PlanError::MissingTopic => (Status::NotFound, "topic_route"),
        PlanError::Denied => (Status::Denied, "read"),
        PlanError::Cancelled => (Status::Cancelled, "stop"),
        PlanError::Timeout => (Status::Timeout, "read"),
        PlanError::StaticTopic => (Status::Blocked, "static_topic"),
        PlanError::TargetLimit => (Status::Blocked, "target_limit"),
        PlanError::Budget { .. } => (Status::Blocked, "call_budget"),
        PlanError::RouteMismatch => (Status::Blocked, "route_mismatch"),
        PlanError::MasterMismatch => (Status::Blocked, "master_mismatch"),
        PlanError::Changed => (Status::Blocked, "evidence_changed"),
        PlanError::Unavailable => (Status::Failed, "read"),
        PlanError::Malformed => (Status::Failed, "invalid_evidence"),
    };
    Report::failure(status, stage)
}

fn report(task: &OffsetPlan, target: &Target, output: PlanOutput) -> Report {
    let mut report = Report::new(
        if output.eligible {
            Status::Planned
        } else {
            Status::Blocked
        },
        Data::Empty,
    );
    report.scope.context = Some(target.name().to_owned());
    report.scope.topic = Some(task.request.topic.clone());
    report.scope.group = Some(task.request.consumer_group.clone());
    // A source here is a responding pinned master. Proof eligibility is
    // reported separately for every queue, including legacy observations.
    report.coverage.expected_sources = Some(target.request().masters().len());
    report.coverage.observed_sources = report.coverage.expected_sources;
    if output.rewind_queues > 0 {
        report.warnings.push("duplicate_processing_risk");
    }
    if output.queues.iter().any(|r| r.forward_blocked) {
        report.warnings.push("forward_move_blocked");
    }
    for row in &output.queues {
        let Some(reason) = row.blocker else { continue };
        let stage = reason.as_str();
        if !report
            .failures
            .iter()
            .any(|f| f.target == row.broker && f.stage == stage)
        {
            if report.failures.len() >= MAX_ADMIN_SOURCE_FAILURES {
                report.failures.truncate(MAX_ADMIN_SOURCE_FAILURES - 1);
                if !report.warnings.contains(&"failure_details_truncated") {
                    report.warnings.push("failure_details_truncated");
                }
            }
            report.record(&row.broker, stage, false);
        }
    }
    report.data = Data::Plan(Box::new(output));
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::read_client_adapter::offset_plan::Blocker;

    #[test]
    fn blocker_stages_match_serialized_queue_evidence() {
        for reason in [
            Blocker::MissingProof,
            Blocker::UnsupportedConditional,
            Blocker::PendingReset,
            Blocker::Uncommitted,
            Blocker::InvalidOffset,
            Blocker::OutsideRetention,
            Blocker::MissingBounds,
            Blocker::UnverifiedMinimum,
        ] {
            assert_eq!(serde_json::json!(reason), reason.as_str());
        }
    }

    #[test]
    fn rewind_instant_requires_a_known_zone_and_exact_milliseconds() {
        let expected = Some((1797040800000, "2026-12-12T02:00:00.000Z".to_owned()));
        assert_eq!(parse_time("2026-12-12T10:00:00+08:00"), expected);
        assert_eq!(parse_time("2026-12-12T02:00:00Z"), expected);
        assert_eq!(parse_time("2026-12-11T21:00:00.123-05:00").unwrap().0, 1797040800123);
        for invalid in [
            "now",
            "1797040800000",
            "2026-12-12T10:00:00",
            "2026-12-12T10:00:00-00:00",
            "2026-12-12 10:00:00Z",
            "2026-12-12T02:00:00.0001Z",
            "2026-12-12T02:00:60Z",
            "2026-02-30T10:00:00Z",
            "1969-12-31T23:59:59Z",
            "2026-12-12T02:00:00Z\n",
        ] {
            assert!(parse_time(invalid).is_none());
        }
    }
}
