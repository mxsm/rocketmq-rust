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

use rocketmq_admin_core::core::config_state::ConditionalObject;
use serde_json::json;

use super::{Decision, Review, change};
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::ops::Outcome;
use crate::next::plan::Value;
use crate::next::render::{self, Format, Hint, Identity, Report};
use crate::next::target::{hint_option, write_result};

#[cfg(all(test, any(unix, windows)))]
mod tests;

fn preserve_limits(args: &mut Vec<String>, options: &change::Options) -> Option<()> {
    if let Some(cluster) = &options.cluster {
        hint_option(args, "--cluster", cluster)?;
    }
    if options.max_calls != DEFAULT_MAX_CALLS {
        args.extend(["--max-calls".into(), options.max_calls.to_string()]);
    }
    Some(())
}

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

    fn available(&self, read_only: bool) -> bool {
        !read_only && self.blocker().is_none() && !self.inverse.plan.review.brokers.is_empty()
    }

    // A separate table example is never an agent action or part of the
    // confirmation prompt. Use the full ID even if a prefix was sufficient.
    fn apply_command(&self, options: &change::Options, read_only: bool) -> Option<String> {
        if options.apply
            || !self.available(read_only)
            || self
                .baseline
                .excluded
                .values()
                .any(|&outcome| outcome != Outcome::Unchanged)
        {
            return None;
        }
        let mut args = vec!["rocketmq-rs".into(), "undo".into(), format!("op/{}", self.baseline.id)];
        if let Some(step) = self.step {
            args.extend(["--step".into(), step.to_string()]);
        }
        if let Some(context) = &options.context {
            hint_option(&mut args, "--context", context)?;
        }
        if let Some(file) = &options.context_file {
            hint_option(&mut args, "--context-file", file.to_str()?)?;
        }
        preserve_limits(&mut args, options)?;
        args.push("--apply".into());
        Some(render::command(&args))
    }

    pub(super) fn recovery_hint(&self, options: &change::Options) -> Option<Hint> {
        let ConditionalObject::Group(group) = &self.baseline.request.object else {
            return None;
        };
        let review = &self.inverse.plan.review;
        if !self.baseline.excluded.is_empty()
            || review.brokers.is_empty()
            || !review.brokers.values().all(|row| {
                row.fields.get("consume-enable").is_some_and(|field| {
                    field.current == Some(Value::Toggle(false)) && field.target == Value::Toggle(true)
                })
            })
        {
            return None;
        }
        let mut args = vec![
            "wait".into(),
            format!("{}:group/{group}", review.environment),
            "--until".into(),
            "lag < 100".into(),
            "--hold".into(),
            "2m".into(),
            "--timeout".into(),
            "15m".into(),
        ];
        preserve_limits(&mut args, options)?;
        Hint::read(args, "Check that lag stays below 100 for two minutes.")
            .context_file(options.context_file.as_deref())
    }

    pub(super) fn render(&self, options: &change::Options, funded: bool) -> i32 {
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
        let plan = &self.inverse.plan;
        let review = &plan.review;
        let read_only = !funded || std::env::var_os("ROCKETMQ_ADMIN_CEILING").is_some();
        if matches!(options.output, Format::Table) {
            let mut text = self.to_string();
            if let Some(command) = self.apply_command(options, read_only) {
                let _ = writeln!(text, "Apply  {command}");
            }
            return write_result(&text, code);
        }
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
            "applyAvailable":self.available(read_only),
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
                writeln!(f, "  Review and confirm each write separately.")?;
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
