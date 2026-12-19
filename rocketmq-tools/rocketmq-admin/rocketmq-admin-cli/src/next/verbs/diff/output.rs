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

//! Table and JSON views of the same comparison. A local history hint
//! carries the explicit context file, never the recording path or endpoints.

use std::fmt::Write as _;

use serde::Serialize;

use super::model::{Comparison, Row, Status, stamp};
use super::{Diff, Observation, ResultSet};
use crate::next::address::{Address, Object};
use crate::next::reads::Error;
use crate::next::render::{self, Cell, Format, Hint, Identity, Report, printable};
use crate::next::target::write_result;

#[derive(Serialize)]
struct Side<'a> {
    #[serde(flatten)]
    identity: &'a Identity,
    #[serde(rename = "recordedAt", skip_serializing_if = "Option::is_none")]
    recorded: Option<String>,
}

impl<'a> Side<'a> {
    fn new(observation: &'a Observation) -> Result<Self, Error> {
        Ok(Self {
            identity: &observation.identity,
            recorded: observation.recorded.then(|| stamp(observation.time)).transpose()?,
        })
    }
}

#[derive(Serialize)]
struct Sources<'a> {
    from: Side<'a>,
    to: Side<'a>,
}

#[derive(Serialize)]
struct Data<'a> {
    address: String,
    rows: &'a [Row],
}

fn table(address: &Address, from: &Observation, to: &Observation, changes: &Comparison) -> Result<String, Error> {
    let mut text = String::new();
    let _ = writeln!(text, "DIFF {}", printable(&to.fields.display_address(address)));
    for (name, point) in [("FROM", from), ("TO", to)] {
        let kind = if point.recorded { "recorded" } else { "live" };
        let context = point.identity.context.as_deref().unwrap_or("ad hoc");
        let _ = writeln!(
            text,
            "{name}  {} / {}  {} ({kind})",
            printable(context),
            printable(&point.identity.cluster),
            stamp(point.time)?
        );
    }
    for status in [Status::Changed, Status::Unknown, Status::Same] {
        for row in changes.rows.iter().filter(|r| r.status == status) {
            let field = printable(&row.key.field);
            let subject = match &row.key.broker {
                Some(name) => format!("{field} on {}", printable(name)),
                None => field,
            };
            match status {
                Status::Changed => {
                    let _ = writeln!(text, "CHANGED  {subject}  {} -> {}", row.before, row.after);
                    for (sign, items) in [("+", &row.added), ("-", &row.removed)] {
                        if !items.is_empty() {
                            let _ = writeln!(text, "         {sign} {}", printable(&items.join(", ")));
                        }
                    }
                    if let Some(between) = &row.between {
                        let _ = writeln!(text, "         between {} and {}", between.from, between.to);
                    }
                }
                Status::Same => {
                    let _ = writeln!(text, "SAME     {subject}");
                }
                Status::Unknown => {
                    let _ = writeln!(text, "UNKNOWN  {subject}  cannot compare");
                }
            }
        }
    }
    Ok(text)
}

// An offline comparison must stay offline. Only point at this machine's
// history when the two endpoints identify the same registered group.
pub(super) fn history(
    address: &Address,
    file: Option<&std::path::Path>,
    from: &Observation,
    to: &Observation,
    changes: &Comparison,
) -> Option<Hint> {
    let Object::Group(group) = address.object() else {
        return None;
    };
    let context = to.identity.context.as_deref()?;
    if !from.identity.registered
        || !to.identity.registered
        || !from.recorded
        || to.recorded
        || !from.single_round
        || from.time >= to.time
        || !from.same_cluster(to)
        || from.identity.context.as_deref() != Some(context)
        || from.truncated
        || to.truncated
        || changes.exit() != 1
        || !changes.rows.iter().any(|row| {
            row.key.field == "consume_enabled"
                && row.key.broker.is_some()
                && row.before == Cell::Bool(true)
                && row.after == Cell::Bool(false)
        })
    {
        return None;
    }
    Hint::read(
        vec![
            "ls".into(),
            "ops".into(),
            "--on".into(),
            format!("{context}:group/{group}"),
        ],
        "Look for a change to this group in the local operation log.",
    )
    .context_file(file)
}

pub(super) fn write(plan: &Diff, result: ResultSet) -> Result<i32, Error> {
    let address = &plan.address;
    let ResultSet {
        left: from,
        right: to,
        changes,
    } = result;
    let code = changes.exit();
    let next = history(address, plan.target.context_file(), &from, &to, &changes);
    Ok(match plan.output {
        Format::Table => {
            let mut text = table(address, &from, &to, &changes)?;
            if let Some(hint) = next {
                hint.write_next(&mut text);
            }
            write_result(&text, code)
        }
        Format::Json => {
            let scope = Sources {
                from: Side::new(&from)?,
                to: Side::new(&to)?,
            };
            let data = Data {
                address: to.fields.display_address(address),
                rows: &changes.rows,
            };
            let mut report = Report::default();
            report.next = next;
            report.truncated = from.truncated || to.truncated;
            for row in &changes.rows {
                if row.status == Status::Unknown {
                    let reason = match &row.key.broker {
                        Some(name) => format!("cannot compare {} on {}", row.key.field, name),
                        None => format!("cannot compare {}", row.key.field),
                    };
                    report.unresolved(&data.address, reason);
                }
            }
            render::comparison("diff", scope, data, report, code)
        }
    })
}
