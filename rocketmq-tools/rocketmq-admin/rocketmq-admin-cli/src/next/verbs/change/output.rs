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

//! Evidence common to text and JSON. No service request or remote error is
//! accepted as output. Keep complete operation IDs even after partial failures.

use super::*;
use crate::next::plan::operation::Action;
use crate::next::render::{self, Identity, Report};
use crate::next::target::write_result;
use serde_json::{Value, json};
use std::fmt::{self, Write};

fn identity(context: &NamedContext) -> Identity {
    Identity {
        context: Some(context.name().to_owned()),
        cluster: context.request().cluster().to_owned(),
        registered: true,
    }
}

impl<W> fmt::Display for Proposal<W> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.plan)?;
        let review = &self.plan.review;
        if let Some(notice) = review.action_notice() {
            writeln!(f, "  {notice}")?;
        }
        if let Some(evidence) = &self.usage {
            writeln!(f, "{evidence}")?;
        }
        if let Some(reason) = self.blocked {
            writeln!(f, "BLOCKED  {reason}")?;
        }
        Ok(())
    }
}

fn write(
    verb: &str,
    context: &NamedContext,
    status: &'static str,
    code: i32,
    report: &Report,
    data: Value,
) -> Result<i32, Error> {
    let text = render::poll(verb, status, code, Some(&identity(context)), report, data)?;
    Ok(write_result(&text, code))
}

fn preview_item<W>(item: &Proposal<W>) -> Value {
    let plan = &item.plan;
    let review = &plan.review;
    let blocked = item.blocked.is_some() || !plan.is_executable();
    json!({
        "object":review.object,"action":review.action,
        "digest":plan.digest().short(),"brokers":review.brokers,
        "usage":item.usage, "undo":review.undo,"blocked":blocked,
        "reason":item.blocked, "legacyCommand":plan.legacy(),
        "notice":review.action_notice(),
        "applyAvailable":!blocked && std::env::var_os("ROCKETMQ_ADMIN_CEILING").is_none()
    })
}

pub(super) fn preview<W>(verb: &str, context: &NamedContext, batch: &Batch<W>, format: Format) -> Result<i32, Error> {
    match format {
        Format::Table => {
            let mut text = String::new();
            if batch.items.len() > 1 {
                let _ = writeln!(text, "BATCH  {}  {} objects", batch.digest.short(), batch.items.len());
            }
            for item in &batch.items {
                let _ = write!(text, "{item}");
            }
            Ok(write_result(&text, 0))
        }
        Format::Json => {
            let data = match batch.items.as_slice() {
                [item] => preview_item(item),
                items => {
                    let blocked = batch.check().is_err();
                    json!({"digest":batch.digest.short(),"items":items.iter().map(preview_item).collect::<Vec<_>>(),
                        "blocked":blocked,"applyAvailable":!blocked && std::env::var_os("ROCKETMQ_ADMIN_CEILING").is_none(),"undo":"unavailable"})
                }
            };
            write(verb, context, "complete", 0, &Report::default(), data)
        }
    }
}

pub(super) fn cancel<W>(verb: &str, context: &NamedContext, batch: &Batch<W>, format: Format) -> Result<i32, Error> {
    match format {
        Format::Table => Ok(write_result("Cancelled. Nothing has been written.\n", 130)),
        Format::Json => write(
            verb,
            context,
            "cancelled",
            130,
            &Report::default(),
            json!({"digest":batch.digest.short()}),
        ),
    }
}

pub(super) fn applied<W>(
    verb: &str,
    context: &NamedContext,
    batch: &Batch<W>,
    results: &Applied,
    clean: bool,
    format: Format,
) -> Result<i32, Error> {
    let mut report = Report::default();
    let mut text = String::new();
    let mut items = Vec::new();
    let mut complete = clean && batch.items.len() == results.len();
    for (entry, record) in batch.items.iter().zip(results) {
        let review = &entry.plan.review;
        let action = review.action.as_ref().map(Action::label).unwrap_or(verb);
        let _ = writeln!(
            text,
            "{}  {}:{}  op/{}  Undo unavailable",
            action,
            context.name(),
            review.object,
            record.id
        );
        let mut changed = Vec::new();
        let mut unchanged = Vec::new();
        let mut uncertain = Vec::new();
        let mut verified = 0;
        for (name, result) in &record.output.rows {
            let _ = writeln!(text, "  {name}  {}", result.outcome.label());
            match result.outcome {
                Outcome::Verified => {
                    verified += 1;
                    changed.push(name);
                }
                Outcome::Unknown => {
                    uncertain.push(name);
                    let subject = if review.object.starts_with("broker/") {
                        review.object.clone()
                    } else {
                        format!("{}/broker/{name}", review.object)
                    };
                    report.unresolved(&subject, "Could not verify the operation.".into());
                    complete = false;
                }
                Outcome::Failed | Outcome::NotAttempted => {
                    unchanged.push(name);
                    complete = false;
                }
                Outcome::Unchanged => unchanged.push(name),
            }
        }
        complete &= record.saved && record.output.stopped.is_none() && verified > 0;
        if let Some(reason) = record.output.stopped {
            let _ = writeln!(text, "STOPPED  {reason}");
        }
        if !record.saved {
            text.push_str("WARNING  Result not saved reliably. Keep the operation ID.\n");
        }
        items.push(json!({
            "object":review.object,"action":review.action,"digest":entry.plan.digest().short(),
            "operationId":record.id,"undo":review.undo,"brokers":record.output.rows,
            "changed":changed,"unchanged":unchanged,"uncertain":uncertain,
            "stopped":record.output.stopped,"receiptSaved":record.saved,"shutdownClean":clean
        }));
    }
    let code = if complete { 0 } else { 70 };
    let skipped: Vec<_> = batch
        .items
        .iter()
        .skip(results.len())
        .map(|p| &p.plan.review.object)
        .collect();
    match format {
        Format::Table => {
            for name in skipped {
                let _ = writeln!(text, "  {name}  not attempted");
            }
            if !clean {
                text.push_str("WARNING  The runtime did not shut down cleanly.\n");
            }
            if !complete {
                text.push_str("No automatic rollback. Inspect the recorded results before retrying.\n");
            }
            Ok(write_result(&text, code))
        }
        Format::Json => {
            let data = if batch.items.len() == 1 && items.len() == 1 {
                items.remove(0)
            } else {
                json!({"digest":batch.digest.short(),"items":items,"skipped":skipped,"undo":"unavailable"})
            };
            write(
                verb,
                context,
                if complete { "complete" } else { "partial" },
                code,
                &report,
                data,
            )
        }
    }
}
