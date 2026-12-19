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

//! Keep unavailable observations distinct from known conflicts and no-ops.

use std::fmt::{self, Write};

use serde_json::json;

use super::{Decision, Review};
use crate::next::render::{self, Format, Identity, Report};
use crate::next::target::write_result;

impl Review<'_> {
    pub(super) fn refusal(&self, reason: &str) -> String {
        let mut text = reason.to_owned();
        for (name, fields) in &self.inverse.comparisons {
            for (key, entry) in fields {
                if entry.decision == Decision::Conflict
                    && let Some(current) = entry.current
                {
                    let _ = write!(
                        text,
                        " {name} {key} before {}, after {}, current {current}.",
                        entry.before, entry.after
                    );
                }
            }
        }
        text
    }

    pub(super) fn render(&self, format: Format) -> i32 {
        let mut report = Report::default();
        for (name, fields) in &self.inverse.comparisons {
            if fields.values().any(|c| c.decision == Decision::Unknown) {
                report.unresolved(
                    &format!("broker/{name}"),
                    "Cannot determine every changed field.".into(),
                );
            }
        }
        for (name, range) in &self.queues {
            if range.unread.is_none() {
                report.unresolved(
                    &format!("broker/{name}"),
                    "Incomplete queue or subscriber evidence.".into(),
                );
            }
        }
        let code = report.exit_code(false);
        if matches!(format, Format::Table) {
            return write_result(&self.to_string(), code);
        }
        let plan = &self.inverse.plan;
        let review = &plan.review;
        let scope = Identity {
            context: Some(review.environment.clone()),
            cluster: review.cluster.clone(),
            registered: true,
        };
        let reason = self.blocker();
        let mut data = json!({
            "object":review.object,"topic":review.mode_topic,"digest":plan.digest().short(),
            "brokers":review.brokers,"undo":review.undo,"legacyCommand":plan.legacy(),
            "source":self.baseline.id,"step":self.step,
            "blocked":reason.is_some(),"reason":reason,
            "applyAvailable":reason.is_none() && !review.brokers.is_empty() && std::env::var_os("ROCKETMQ_ADMIN_CEILING").is_none(),
            "comparisons":self.inverse.comparisons,"excluded":self.baseline.excluded,"queues":self.queues,
        });
        if review.runtime_notice().is_some() {
            data["runtimeOnly"] = true.into();
        }
        render::comparison("undo", scope, data, report, code)
    }
}

impl fmt::Display for Review<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let plan = &self.inverse.plan;
        write!(f, "{plan}")?;
        if let Some(source) = plan.review.action_notice() {
            writeln!(f, "  {source}")?;
        }
        for (name, outcome) in &self.baseline.excluded {
            writeln!(f, "  Excluded  {name}  {}", outcome.label())?;
        }
        for (name, fields) in &self.inverse.comparisons {
            for (key, c) in fields {
                let decision = match c.decision {
                    Decision::Restore if self.step == Some(1) && key != "write-queues" => "defer",
                    Decision::Restore => "restore",
                    Decision::Skip => "already restored",
                    Decision::Conflict => "CONFLICT",
                    Decision::Unknown => "unknown",
                };
                let current = c.current.map_or_else(|| "unknown".into(), |v| v.to_string());
                writeln!(
                    f,
                    "  {name}  {key}  before {}  after {}  current {current}  {decision}",
                    c.before, c.after
                )?;
            }
        }
        for (name, q) in &self.queues {
            let unread = q.unread.map_or_else(|| "unknown".into(), |n| n.to_string());
            writeln!(f, "  {name}  queues {}-{}  unread {unread}", q.start, q.end - 1)?;
        }
        let id = &self.baseline.id;
        if !self.queues.is_empty() {
            writeln!(
                f,
                "  Pause producers. Explicit queue IDs or stale routes can still reach the added queues."
            )?;
            if self.queues.values().any(|q| q.unread != Some(0)) || self.step.is_some() || self.inverse.need_step_three
            {
                writeln!(
                    f,
                    "  1  Reduce the advertised write queue count. Preview with rocketmq-rs undo op/{id} --step 1"
                )?;
                writeln!(
                    f,
                    "  2  Wait for every group to drain. Recheck with rocketmq-rs undo op/{id}"
                )?;
                writeln!(
                    f,
                    "  3  Verify drain and finish. Preview with rocketmq-rs undo op/{id} --step 3"
                )?;
                writeln!(f, "  Confirm each write separately with --apply.")?;
            }
        }
        if let Some(reason) = self.blocker() {
            writeln!(f, "BLOCKED  {reason}")?;
        } else if plan.review.brokers.is_empty() {
            writeln!(f, "Already restored. No writes needed.")?;
        }
        Ok(())
    }
}
