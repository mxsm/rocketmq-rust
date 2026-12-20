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

//! Use decimal strings for all wire offsets, even when a JavaScript reader
//! could otherwise round the value. A missing reply stays distinct from a skip.

use super::{apply::Execution, *};
use crate::next::render::{self, Identity, Report};
use crate::next::target::write_result;
use rocketmq_admin_core::read_client_adapter::offset_plan::Blocker;
use serde_json::{Value, json};
use std::fmt::Write;

fn effect(before: i64, after: i64) -> &'static str {
    use std::cmp::Ordering;
    match after.cmp(&before) {
        Ordering::Less => "replay",
        Ordering::Greater => "skip",
        Ordering::Equal => "unchanged",
    }
}

impl Preview {
    // Only suggest legacy help for missing Broker capabilities. A concurrent
    // reset or an unsafe target must never lead to a weaker write path.
    fn legacy_command(&self) -> Option<&'static str> {
        let plan = self.plan.as_ref()?;
        plan.queues
            .iter()
            .any(|q| matches!(q.blocker, Some(Blocker::MissingProof | Blocker::UnsupportedConditional)))
            .then_some("resetOffsetByTime")
    }
}

struct Response {
    text: String,
    data: Value,
    report: Report,
    code: i32,
}

impl Command<'_> {
    pub(super) fn table(&self, preview: &Preview) -> Result<String, Error> {
        let mut text = format!(
            "{}    {}    group/{}    topic/{}\n",
            self.context().name(),
            self.context().request().cluster(),
            self.group,
            self.topic
        );
        if let Some(plan) = &preview.plan {
            let _ = writeln!(
                text,
                "Rewind only    {}    {} UTC milliseconds",
                plan.utc, plan.timestamp_millis
            );
            for q in &plan.queues {
                if let Some(reason) = q.blocker {
                    let _ = writeln!(text, "  {}[{}]  BLOCKED  {}", q.broker, q.queue_id, reason.as_str());
                } else if q.forward_blocked {
                    let _ = writeln!(
                        text,
                        "  {}[{}]  Forward movement to {} suppressed.",
                        q.broker, q.queue_id, q.raw_candidate
                    );
                }
            }
        }
        let check = match &preview.check {
            Ok(check) => check,
            Err(reason) => {
                let _ = writeln!(text, "BLOCKED  {reason}");
                if let Some(command) = preview.legacy_command() {
                    let _ = writeln!(
                        text,
                        "A Java or older Rust Broker may lack conditional reset support. Review legacy help with rocketmq-rs mqadmin-rs help {command}"
                    );
                }
                return Ok(text);
            }
        };
        if let Some(id) = self.source() {
            let _ = writeln!(
                text,
                "Undo verified changes from op/{id}. Keep all group members offline."
            );
        } else {
            text.push_str("Stop consumers before applying. A rewind may process messages again.\n");
        }
        for row in &check.action()?.rows {
            let (a, b) = (row.current_offset, row.planned_offset);
            let _ = write!(
                text,
                "  {}[{}]  {a} -> {b}  {}",
                row.broker_name,
                row.queue_id,
                effect(a, b)
            );
            if a != b {
                let _ = write!(text, " [{}, {})", a.min(b), a.max(b));
            }
            text.push('\n');
        }
        let _ = writeln!(
            text,
            "Plan {}    Conditional per queue. A failure stops later writes.",
            check.short()
        );
        Ok(text)
    }

    fn preview_response(&self, preview: Preview) -> Result<Response, Error> {
        let mut report = Report::default();
        let mut consequences = Vec::new();
        let mut apply_available = false;
        let (digest, reason, code) = match &preview.check {
            Err(reason) => {
                report.unresolved(&format!("group/{}", self.group), (*reason).to_owned());
                (None, Some(*reason), 70)
            }
            Ok(check) => {
                for r in &check.action()?.rows {
                    consequences.push(json!({"broker":r.broker_name,"queueId":r.queue_id,
                        "from":r.current_offset.to_string(),"to":r.planned_offset.to_string(),
                        "effect":effect(r.current_offset,r.planned_offset)}));
                    apply_available |= r.changed;
                }
                (Some(check.short()), None, 0)
            }
        };
        let text = self.table(&preview)?;
        let legacy = preview.legacy_command();
        let mut data = json!({
            "object":format!("group/{}",self.group),"topic":self.topic,"source":self.source(),"digest":digest,
            "blocked":reason.is_some(),"reason":reason,
            "applyAvailable":apply_available && std::env::var_os("ROCKETMQ_ADMIN_CEILING").is_none(),
            "preview":preview.plan,"consequences":consequences,
        });
        if let Some(command) = legacy {
            data["legacyCommand"] = json!(command);
        }
        Ok(Response {
            text,
            data,
            report,
            code,
        })
    }

    fn receipt(&self, digest: &str, id: Option<&str>, saved: bool, clean: bool, execution: &Execution) -> Response {
        let mut text = format!("group/{}    topic/{}    Plan {digest}\n", self.group, self.topic);
        let mut report = Report::default();
        let mut queues = Vec::with_capacity(execution.rows.len());
        for r in &execution.rows {
            let state = offsets::state(r).unwrap_or(State::Unknown);
            let label = state.label();
            let observed = r.observed_offset.map(|n| n.to_string());
            let _ = writeln!(
                text,
                "  {}[{}]  {} -> {}  {label}  observed {}",
                r.broker_name,
                r.queue_id,
                r.expected_offset,
                r.planned_offset,
                observed.as_deref().unwrap_or("unknown")
            );
            if matches!(state, State::Unknown | State::Unverified) {
                report.unresolved(
                    &format!("broker/{}", r.broker_name),
                    format!("Queue {} write is {label}.", r.queue_id),
                );
            }
            queues.push(json!({"broker":r.broker_name,"queueId":r.queue_id,"expectedOffset":r.expected_offset.to_string(),
                "plannedOffset":r.planned_offset.to_string(),"observedOffset":observed,"applied":r.applied,"status":state}));
        }
        let issue = if id.is_some() && !saved {
            Some("Receipt was not saved. Inspect the original intent and live positions.")
        } else if !clean {
            Some("The client did not shut down cleanly. Check the recorded outcomes.")
        } else {
            None
        };
        if let Some(id) = id {
            let _ = writeln!(text, "Inspect  rocketmq-rs get op/{id}");
        } else {
            text.push_str("All queues unchanged. No writes sent.\n");
        }
        for warning in [execution.stopped, issue].into_iter().flatten() {
            let _ = writeln!(text, "{warning}");
        }
        let code = if execution.code == 0 && issue.is_some() {
            70
        } else {
            execution.code
        };
        let data = json!({"object":format!("group/{}",self.group),"topic":self.topic,"source":self.source(),
            "digest":digest,"operationId":id,"receiptSaved":saved,"shutdownClean":clean,
            "stopped":execution.stopped.or(issue),"queues":queues});
        Response {
            text,
            data,
            report,
            code,
        }
    }

    pub(super) fn render(&self, outcome: Outcome, clean: bool) -> Result<i32, Error> {
        let response = match outcome {
            Outcome::Preview(p) => self.preview_response(*p)?,
            Outcome::Cancelled(digest) => Response {
                text: "Cancelled. Nothing has been written.\n".into(),
                data: json!({"object":format!("group/{}",self.group),"digest":digest}),
                report: Report::default(),
                code: 130,
            },
            Outcome::Unchanged(digest, rows) => self.receipt(&digest, None, false, clean, &rows),
            Outcome::Executed(digest, r) => self.receipt(&digest, Some(&r.id), r.saved, clean, &r.output),
        };
        let code = response.code;
        let text = match self.options.format {
            Format::Table => response.text,
            Format::Json => {
                let identity = Identity {
                    context: Some(self.context().name().into()),
                    cluster: self.context().request().cluster().into(),
                    registered: true,
                };
                let verb = if self.source().is_some() { "undo" } else { "set" };
                let status = match code {
                    0 => "complete",
                    130 => "cancelled",
                    _ => "partial",
                };
                render::poll(verb, status, code, Some(&identity), &response.report, response.data)?
            }
        };
        Ok(write_result(&text, code))
    }
}
