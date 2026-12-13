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

//! The picker and final result share exactly the same ordering and labels.
use super::{Report, Status, Table};
use crate::commands::inspect::{CandidateOutput, MessageOutput};
use rocketmq_admin_core::read_client_adapter::inspect::Candidate;

pub(in crate::commands) fn picker(candidates: Vec<Candidate>, since: u64) -> String {
    let mut table = Table::new(false);
    let rows = CandidateOutput::list(candidates);
    table.candidates(&rows, since);
    table.line("Only the selected message gets follow-up reads.");
    table.text.push_str(&format!("Select a message [1-{}] > ", rows.len()));
    table.text
}

impl Table {
    fn candidates(&mut self, rows: &[CandidateOutput], since: u64) {
        let unit = if since.is_multiple_of(3600) {
            format!("{}h", since / 3600)
        } else if since.is_multiple_of(60) {
            format!("{}m", since / 60)
        } else {
            format!("{since}s")
        };
        self.line(format!(
            "Read only | Last {unit} | {} | No files or direct delivery",
            if rows.len() == 1 {
                "1 match".to_owned()
            } else {
                format!("{} matches", rows.len())
            }
        ));
        for row in rows {
            self.line(format!(
                "{}  {}  {}  {} / Q{:02}  offset {}",
                row.number, row.label, row.stored_at, row.broker, row.queue, row.offset
            ));
        }
    }

    pub(super) fn message(&mut self, report: &Report, m: &MessageOutput) {
        if m.prompted {
            self.line("");
        } else {
            self.candidates(&m.candidates, m.since_seconds);
        }
        if m.lookup_truncated {
            self.line("Candidate list truncated. Narrow the storage window.");
        }
        if let (Some(expected), Some(observed)) = (report.coverage.expected_sources, report.coverage.observed_sources)
            && (observed != expected || self.why)
        {
            self.row("Storage sources", format!("{observed}/{expected}"));
        }
        if let Some(n) = m.selected
            && let Some(row) = m.candidates.get(n - 1)
        {
            self.row(
                "Selected",
                format!(
                    "{}  {} / Q{:02}  offset {}",
                    row.label, row.broker, row.queue, row.offset
                ),
            );
            self.row("Stored at", &row.stored_at);
            if let Some(p) = &m.progress {
                self.row("Group", report.scope.group.as_deref().unwrap_or_default());
                self.row(
                    "Committed offset",
                    p.committed_offset
                        .map(|v| v.to_string())
                        .unwrap_or_else(|| p.commit.to_owned()),
                );
                match p.passed {
                    Some(true) => self.line("The committed offset is beyond this message."),
                    Some(false) if p.gap == Some(0) => {
                        self.line("The committed offset equals this offset. It has not passed the message.")
                    }
                    Some(false) => self.line("The committed offset has not reached this message."),
                    None => self.line("Queue progress is unknown."),
                }
                if let Some(gap) = p.gap {
                    self.row("Gap", format!("{gap} offsets"));
                }
                self.row(
                    "Subscription",
                    match p.subscription {
                        "listed" => "Topic listed on this broker.",
                        "not_listed" => "Topic not listed on this broker.",
                        "offline" => "No online consumer observed on this broker.",
                        _ => "Unknown.",
                    },
                );
            } else if self.why {
                self.row("Progress", "Skipped. No group supplied.");
            }
            self.row(
                "Trace",
                match m.trace {
                    Some("consumption_observed") => "A matching consumption event was recorded.",
                    Some("topic_missing") => "No consumption trace found. Trace topic absent.",
                    Some("no_producer_id") => "No usable producer ID for a trace query.",
                    Some("ambiguous_id") => "Cannot attribute this producer ID to a single message.",
                    Some("no_group") => "No group supplied for matching consumption events.",
                    Some("not_found") => "No consumption trace found. Processing may be in flight.",
                    _ => "Consumption trace unknown.",
                },
            );
            if m.trace_truncated {
                self.line("Trace evidence truncated.");
            }
            self.line("Business result unknown. A commit or trace cannot prove application success.");
            if self.why {
                self.row(
                    "Evidence",
                    format!(
                        "{} trace records checked. Only the selected message was inspected.",
                        m.trace_records
                    ),
                );
                self.row(
                    "Why",
                    "A committed offset must be strictly greater than the message offset to pass it.",
                );
            }
        } else {
            match report.status {
                Status::Cancelled => self.line("Selection or inspection cancelled."),
                Status::Invalid => self.line("Invalid selection. Use a number from this list."),
                Status::NotFound => self.line("The topic or requested index entry was not found."),
                _ if m.candidates.len() > 1 => {
                    self.line("No selection. Use an interactive table to choose from the current list.")
                }
                _ if !m.candidates.is_empty() => {
                    self.line("Incomplete evidence. A unique match cannot be established.")
                }
                _ => self.line("No verified candidates."),
            }
            if self.why {
                self.row("Skipped", "No selected message. No group or trace reads.");
            }
        }
        for failure in &report.failures {
            self.row(
                "Read failed",
                format!(
                    "{} / {} ({})",
                    failure.target,
                    failure.stage,
                    failure.display_reason.unwrap_or("unknown")
                ),
            );
        }
    }
}
