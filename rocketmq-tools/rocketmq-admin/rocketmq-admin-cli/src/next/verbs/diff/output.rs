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

//! Table and JSON views of the same comparison. Do not print recording
//! paths, connection options or endpoint addresses in either format.

use std::fmt::Write as _;

use serde::Serialize;

use super::Observation;
use super::model::{Comparison, Row, Status, stamp};
use crate::next::Address;
use crate::next::reads::Error;
use crate::next::render::{self, Format, Identity, Report, printable};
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

pub(super) fn write(
    address: &Address,
    format: Format,
    from: Observation,
    to: Observation,
    changes: Comparison,
) -> Result<i32, Error> {
    let code = changes.exit();
    Ok(match format {
        Format::Table => write_result(&table(address, &from, &to, &changes)?, code),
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
