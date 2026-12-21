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

//! Keep the same evidence in the terminal, JSON and the private receipt.
//! Only local, closed diagnostics and logical Broker names are displayed.

use std::fmt::Write;

use serde::Serialize;
use serde_json::json;

use super::apply::Execution;
use super::{Error, Plan};
use crate::next::ops::{Outcome, Results, writer::Recorded};
use crate::next::plan::Undo;
use crate::next::render::{self, Format, Hint, Identity, Report};
use crate::next::target::write_result;

fn verb(plan: &Plan) -> &'static str {
    plan.review.action.as_ref().map_or("set", |action| action.label())
}

fn identity(plan: &Plan) -> Identity {
    Identity {
        context: Some(plan.review.environment.clone()),
        cluster: plan.review.cluster.clone(),
        registered: true,
    }
}

pub(in crate::next::verbs) fn cancelled(format: Format, plan: &Plan) -> Result<i32, Error> {
    let text = match format {
        Format::Table => "Cancelled. Nothing has been written.\n".to_owned(),
        Format::Json => render::poll(
            verb(plan),
            "cancelled",
            130,
            Some(&identity(plan)),
            &Report::default(),
            json!({"object":plan.review.object, "digest":plan.digest().short()}),
        )?,
    };
    Ok(write_result(&text, 130))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Applied<'a> {
    operation_id: &'a str,
    object: &'a str,
    topic: Option<&'a str>,
    digest: &'a str,
    brokers: &'a Results,
    changed: Vec<&'a str>,
    unchanged: Vec<&'a str>,
    uncertain: Vec<&'a str>,
    stopped: Option<&'static str>,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    runtime_only: bool,
    receipt_saved: bool,
    shutdown_clean: bool,
    undo: Undo,
    undo_command: Option<String>,
}

impl<'a> Applied<'a> {
    fn new(plan: &'a Plan, record: &'a Recorded<Execution>, clean: bool) -> Self {
        let mut changed = Vec::new();
        let mut unchanged = Vec::new();
        let mut uncertain = Vec::new();
        for (name, row) in &record.output.brokers {
            match row.outcome {
                Outcome::Verified => changed.push(name.as_str()),
                Outcome::Unknown => uncertain.push(name.as_str()),
                Outcome::Unchanged | Outcome::Failed | Outcome::NotAttempted => unchanged.push(name.as_str()),
            }
        }
        let undo = plan.review.undo_after(&record.output.brokers);
        let undo_command = (record.saved && !changed.is_empty() && undo != Undo::Unavailable)
            .then(|| format!("rocketmq-rs undo op/{}", record.id));
        Self {
            operation_id: &record.id,
            object: &plan.review.object,
            topic: plan.review.mode_topic.as_deref(),
            digest: plan.digest().short(),
            brokers: &record.output.brokers,
            changed,
            unchanged,
            uncertain,
            stopped: record.output.stopped,
            runtime_only: plan.review.runtime_notice().is_some(),
            receipt_saved: record.saved,
            shutdown_clean: clean,
            undo,
            undo_command,
        }
    }

    fn table(&self, plan: &Plan, prefix: &str, custom: bool) -> String {
        let mut text = format!(
            "{}  {}  op/{prefix}\n  Context  {}  cluster {}\n  Object   {}\n",
            verb(plan).to_ascii_uppercase(),
            self.digest,
            plan.review.environment,
            plan.review.cluster,
            self.object
        );
        if let Some(notice) = plan.review.action_notice() {
            let _ = writeln!(text, "  {notice}");
        }
        if let Some(topic) = self.topic {
            let _ = writeln!(text, "  Topic    {topic}");
        }
        if let Some(notice) = plan.review.runtime_notice() {
            let _ = writeln!(text, "  {notice}");
        }
        for (name, row) in self.brokers {
            let _ = writeln!(text, "  {name}  {}", row.outcome.label());
        }
        for (label, names) in [
            ("Changed", &self.changed),
            ("Unchanged", &self.unchanged),
            ("Uncertain", &self.uncertain),
        ] {
            let list = if names.is_empty() {
                "none".to_owned()
            } else {
                names.join(", ")
            };
            let _ = writeln!(text, "  {label}  {list}");
        }
        if let Some(reason) = self.stopped {
            let _ = writeln!(text, "STOPPED  {reason} No automatic rollback.");
        }
        if !self.receipt_saved {
            text.push_str("WARNING  Result not saved reliably. Check current values before retrying.\n");
        }
        if !self.shutdown_clean {
            text.push_str("WARNING  The runtime did not shut down cleanly.\n");
        }
        let _ = writeln!(text, "Inspect  rocketmq-rs get op/{}", self.operation_id);
        if let Some(command) = &self.undo_command {
            let _ = writeln!(text, "Undo preview  {command}");
        }
        if custom {
            text.push_str("Use the same --context-file with these commands.\n");
        }
        text
    }
}

pub(in crate::next::verbs) fn render(
    format: Format,
    plan: &Plan,
    record: Recorded<Execution>,
    clean: bool,
    custom: bool,
    next: Option<Hint>,
) -> i32 {
    let data = Applied::new(plan, &record, clean);
    let complete = data.stopped.is_none() && data.receipt_saved && clean;
    // Even a successful command may report an unchanged Broker. Only offer
    // recovery monitoring when every planned write was actually verified.
    let next = next.filter(|_| {
        complete
            && !data.changed.is_empty()
            && data.changed.len() == data.brokers.len()
            && data.brokers.keys().eq(plan.review.brokers.keys())
    });
    let code = if complete { 0 } else { 70 };
    match format {
        Format::Table => {
            let mut text = data.table(plan, &record.prefix, custom);
            if let Some(next) = next {
                next.write_next(&mut text);
            }
            write_result(&text, code)
        }
        Format::Json => {
            let mut report = Report::default();
            for broker in &data.uncertain {
                report.unresolved(
                    &format!("broker/{broker}"),
                    "The conditional write could not be verified.".to_owned(),
                );
            }
            let status = if complete { "complete" } else { "partial" };
            match render::poll_with_hint(verb(plan), status, code, Some(&identity(plan)), &report, data, next) {
                Ok(text) => write_result(&text, code),
                Err(error) => render::failure(verb(plan), format, error.code(), error),
            }
        }
    }
}
