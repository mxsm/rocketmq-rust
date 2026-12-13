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

use rocketmq_admin_core::read_client_adapter::offset_plan::{Blocker, QueuePreview};

use super::{Report, Status, Table};
use crate::commands::plan::PlanOutput;

fn value(n: Option<i64>) -> String {
    n.map_or_else(|| "unknown".into(), |v| v.to_string())
}

fn action(row: &QueuePreview) -> &'static str {
    match row.blocker {
        Some(Blocker::MissingProof) => "Blocked (no table proof)",
        Some(Blocker::UnsupportedConditional) => "Blocked (no conditional support)",
        Some(Blocker::PendingReset) => "Blocked (reset pending)",
        Some(Blocker::Uncommitted) => "Blocked (no commit)",
        Some(Blocker::InvalidOffset) => "Blocked (invalid offset)",
        Some(Blocker::OutsideRetention) => "Blocked (out of range)",
        Some(Blocker::MissingBounds) => "Blocked (unknown range)",
        Some(Blocker::UnverifiedMinimum) => "Blocked (unverified first message time)",
        None if row.forward_blocked => "Skip (forward move blocked)",
        None if row.delta == Some(0) => "Skip (unchanged)",
        None => "Rewind (duplicate risk)",
    }
}

impl Table {
    pub(super) fn plan_error(&mut self, report: &Report) {
        let stage = report.failures.first().map(|f| f.stage);
        let reason = match (report.status, stage) {
            (_, Some("shutdown")) => "Runtime shutdown failed. Verify the reported review status before continuing.",
            (_, Some("review_save")) => "Review not saved. Choose a new private local file in an existing directory.",
            (_, Some("rewind_time")) => {
                "Provide an RFC 3339 time with a known UTC offset and at most three fractional digits."
            }
            (_, Some("expected_cluster")) => "The expected cluster does not match the context.",
            (_, Some("master_mismatch")) => "Could not verify all pinned master identities.",
            (_, Some("route_mismatch")) => "The readable topic route must match all pinned masters.",
            (_, Some("static_topic")) => "Static topic mappings are unsupported.",
            (_, Some("target_limit")) => "A rewind requires 1 to 1,000 readable queues.",
            (_, Some("evidence_changed")) => "The route, master or offset evidence changed. Rebuild the preview.",
            (Status::Timeout, _) => "A read or the command exceeded its deadline.",
            (Status::Cancelled, _) => "Cancelled before review publication.",
            (Status::NotFound, _) => "The business topic has no route.",
            (Status::Denied, _) => "Read permission denied. Check access to the selected resources.",
            (Status::Invalid, _) => "Check the context, topic, group and timestamp.",
            _ => "Could not verify the full rewind scope. Check the context and broker evidence.",
        };
        self.line("[Stopped] No remote writes.");
        self.line(reason);
    }

    pub(super) fn plan(&mut self, report: &Report, plan: &PlanOutput) {
        self.line(format!("Rewind preview | {} | {} ms", plan.utc, plan.timestamp_millis));
        if plan.eligible {
            let n = plan.rewind_queues;
            self.line(format!(
                "[Planned] {n} queue{} would change. No remote writes.",
                if n == 1 { "" } else { "s" }
            ));
        } else {
            self.line("[Blocked] Incomplete proof. No remote writes or review file.");
        }
        self.row(
            "Scope",
            format!(
                "{} / {} / {}",
                report.scope.context.as_deref().unwrap_or_default(),
                report.scope.group.as_deref().unwrap_or_default(),
                report.scope.topic.as_deref().unwrap_or_default()
            ),
        );
        self.row("Expected cluster", &plan.expected_cluster);
        self.row("Requested", &plan.rewind_to);
        let compact = self.width >= 80
            && plan.queues.iter().all(|r| {
                r.broker.len() <= 10
                    && [r.current, r.effective, r.delta]
                        .into_iter()
                        .all(|v| value(v).len() <= 9)
            });
        if compact {
            self.line(format!(
                "{:<18}{:>9} {:>9} {:>9}  Action",
                "Queue", "Current", "Planned", "Change"
            ));
        }
        for row in &plan.queues {
            let label = format!("{} / Q{:02}", row.broker, row.queue_id);
            let current = value(row.current);
            let effective = value(row.effective);
            let delta = value(row.delta);
            if compact {
                self.line(format!(
                    "{label:<18}{current:>9} {effective:>9} {delta:>9}  {}",
                    action(row)
                ));
            } else {
                self.line(label);
                self.row("Current", current);
                self.row("Planned", effective);
                self.row("Change", delta);
                self.row("Action", action(row));
            }
            if self.why || row.forward_blocked || row.blocker.is_some() {
                self.row("Raw candidate", row.raw_candidate.to_string());
                self.row("Observed", format!("{} ({})", value(row.observed), row.source));
            }
            if self.why {
                self.row(
                    "Retained range",
                    format!("{} to {}", value(row.minimum), value(row.maximum)),
                );
                if let Some(millis) = row.minimum_timestamp_millis {
                    self.row("First retained (ms)", millis.to_string());
                }
                if row.blocker == Some(Blocker::UnverifiedMinimum) {
                    self.line("The first retained time must be stable and at or after the requested time.");
                }
                self.row("Conditional", row.conditional.unwrap_or("unproven"));
                self.row(
                    "Master digest",
                    row.master_fingerprint.as_deref().unwrap_or("unverified"),
                );
            }
        }
        if let Some(impact) = &plan.impact_offsets {
            self.row("Impact", format!("{impact} offsets."));
        }
        if plan.rewind_queues > 0 {
            self.line("Check that the application can handle duplicate processing.");
        }
        if self.why {
            self.line("Requested two offset observations around a lower-bound timestamp search.");
            self.line("Only verified table entries can establish a current commit.");
            self.line("A rewind cannot advance a commit. Reads do not prove write permission.");
        }
        if let Some(saved) = &plan.saved_review {
            self.row(
                "Saved locally",
                format!("Review ID {} (valid for 5 minutes)", saved.review_id),
            );
            if self.why {
                self.row("SHA-256", &saved.digest);
            }
        }
        if report.status == Status::Failed {
            self.plan_error(report);
        } else if plan.eligible {
            self.row("Next", "Rebuild and compare the plan before asking for approval.");
        } else {
            self.row("Next", "Resolve every blocked queue and rebuild the full preview.");
        }
    }
}
