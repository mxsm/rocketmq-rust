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

//! A confirmed SQL null and a failed observation have different meanings.
//! The JSON projection names unread fields alongside their null placeholders.

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::fmt::{self, Write as _};
use std::io::Write;

use clap::ValueEnum;
use rocketmq_error::CliExitCode;
use rocketmq_filter::expression::Value;
use rocketmq_filter::filter::StrictMatch;
use serde::Serialize;
use tabled::builder::Builder;
use tabled::settings::Style;

use super::Address;
use super::filter::Plan;
use super::reads::Error;
use super::target::write_result;
use super::verbs::why::Explanation;

mod hint;
mod json;
pub(super) use hint::{Hint, command};
pub(super) use json::{comparison, denied_change, local, local_with_hint, poll, poll_with_hint, target};

pub(crate) fn wants_json(args: &[OsString]) -> bool {
    args.iter().any(|arg| arg == "--output=json")
        || args.windows(2).any(|pair| pair[0] == "--output" && pair[1] == "json")
}

impl Format {
    pub(super) fn requested(args: &[OsString]) -> Self {
        if wants_json(args) { Self::Json } else { Self::Table }
    }
}

#[derive(Clone, Copy, ValueEnum)]
pub(super) enum Format {
    Table,
    Json,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(untagged)]
pub(super) enum Cell {
    Integer(i64),
    Unsigned(u64),
    Number(f64),
    Bool(bool),
    Text(String),
    List(Vec<String>),
    Null,
    Unknown,
}

impl Cell {
    pub(super) fn value(&self) -> Option<Value> {
        match self {
            Self::Integer(n) => Some(Value::Long(*n)),
            Self::Unsigned(n) => i64::try_from(*n).ok().map(Value::Long),
            Self::Number(n) => Some(Value::Double(*n)),
            Self::Bool(b) => Some(Value::Boolean(*b)),
            Self::Text(s) => Some(Value::String(s.as_str().into())),
            Self::Null => Some(Value::Null),
            Self::List(_) | Self::Unknown => None,
        }
    }
}

impl fmt::Display for Cell {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Integer(n) => n.fmt(f),
            Self::Unsigned(n) => n.fmt(f),
            Self::Number(n) => n.fmt(f),
            Self::Bool(b) => b.fmt(f),
            Self::Text(s) => f.write_str(&printable(s)),
            Self::List(items) => write!(f, "[{}]", printable(&items.join(", "))),
            Self::Null => f.write_str("NULL"),
            Self::Unknown => f.write_str("UNKNOWN"),
        }
    }
}

pub(super) fn printable(s: &str) -> String {
    s.chars().map(|ch| if ch.is_control() { '�' } else { ch }).collect()
}

macro_rules! cells {
    ($($t:ty => $variant:ident),+ $(,)?) => {
        $(impl From<$t> for Cell {
            fn from(value:$t) -> Self { Self::$variant(value.into()) }
        })+
    };
}
cells!(
    i32 => Integer, i64 => Integer, u32 => Unsigned, u64 => Unsigned, bool => Bool,
    String => Text, &str => Text, Vec<String> => List,
);

impl From<f64> for Cell {
    fn from(value: f64) -> Self {
        if value.is_finite() {
            Self::Number(value)
        } else {
            Self::Unknown
        }
    }
}

impl<T: Into<Cell>> From<Option<T>> for Cell {
    fn from(value: Option<T>) -> Self {
        value.map_or(Self::Unknown, Into::into)
    }
}

#[derive(Clone, Debug, Default, Serialize)]
pub(super) struct Record {
    pub(super) address: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    broker: Option<String>,
    pub(super) fields: BTreeMap<&'static str, Cell>,
    #[serde(skip_serializing_if = "BTreeSet::is_empty")]
    unknown: BTreeSet<&'static str>,
    different: bool,
    #[serde(skip)]
    uncertain: bool,
    #[serde(skip)]
    unread: Option<&'static str>,
}

impl Record {
    /// Nothing was read from this object. Without this a row that requests no
    /// fields would look healthy.
    pub(super) fn unread(mut self, reason: &'static str) -> Self {
        self.unread = Some(reason);
        self
    }

    pub(super) fn is_unread(&self) -> bool {
        self.unread.is_some()
    }

    pub(super) fn retain_fields(&mut self, keep: impl Fn(&str) -> bool) {
        self.fields.retain(|name, _| keep(name));
        self.unknown.retain(|name| keep(name));
    }

    pub(super) fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            ..Self::default()
        }
    }

    pub(super) fn broker_name(&self) -> Option<&str> {
        self.broker.as_deref()
    }

    pub(super) fn broker(mut self, name: impl Into<String>) -> Self {
        self.broker = Some(name.into());
        self
    }

    pub(super) fn set(&mut self, field: &'static str, value: impl Into<Cell>) {
        let cell = value.into();
        if cell == Cell::Unknown {
            self.unknown.insert(field);
        } else {
            self.unknown.remove(field);
        }
        self.fields.insert(field, cell);
    }
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Unknown {
    subject: String,
    reason: String,
}

#[derive(Default)]
pub(super) struct Report {
    pub(super) rows: Vec<Record>,
    pub(super) diagnosis: Option<Box<Explanation>>,
    unknown: BTreeSet<Unknown>,
    pub(super) truncated: bool,
    pub(super) next: Option<Hint>,
    unmatched: usize,
    uncertain: usize,
}

impl Report {
    pub(super) fn has_unknown(&self) -> bool {
        self.truncated
            || !self.unknown.is_empty()
            || self.rows.iter().any(|row| row.uncertain || !row.unknown.is_empty())
    }

    pub(super) fn push(&mut self, row: Record) {
        self.rows.push(row);
    }

    /// Compare only like objects and never infer agreement from absent evidence.
    pub(super) fn merge(&mut self, mut rows: Vec<Record>) {
        let Some(first) = rows.first() else {
            return;
        };
        let same = rows
            .iter()
            .all(|r| r.address == first.address && r.fields == first.fields && r.unknown.is_empty());
        if same && rows.len() > 1 {
            rows.truncate(1);
            rows[0].broker = None;
        } else if rows.len() > 1 {
            // Missing evidence alone cannot establish a difference. Compare
            // known projections per field, independently of the reply order.
            let mut known = BTreeMap::new();
            let different = rows.iter().any(|row| {
                row.fields.iter().any(|(field, value)| {
                    *value != Cell::Unknown && known.insert(*field, value).is_some_and(|old| old != value)
                })
            });
            for row in &mut rows {
                row.different = different;
            }
        }
        self.rows.extend(rows);
    }

    pub(super) fn unknown(&mut self, note: impl Into<String>) {
        self.unresolved("observation", note.into());
    }

    pub(super) fn unresolved(&mut self, subject: &str, reason: String) {
        self.unknown.insert(Unknown {
            subject: subject.to_owned(),
            reason,
        });
    }

    pub(super) fn next(&mut self, args: Vec<String>) {
        let reason = match args.first().map(String::as_str) {
            Some("refs") => "Inspect related objects.",
            Some("ls") => "List the related objects.",
            Some("why") => "Diagnose the growing queue lag for this group.",
            _ => "Inspect the object.",
        };
        self.next = Some(Hint::read(args, reason));
    }

    pub(super) fn select(&mut self, plan: &Plan) -> Result<(), Error> {
        let mut selected = Vec::with_capacity(self.rows.len());
        for mut row in std::mem::take(&mut self.rows) {
            match plan.match_record(&row)? {
                StrictMatch::Match => selected.push(row),
                StrictMatch::NoMatch => self.unmatched += 1,
                StrictMatch::Unknown => {
                    row.uncertain = true;
                    selected.push(row);
                }
            }
        }
        self.rows = selected;
        Ok(())
    }

    pub(super) fn finish(&mut self, target_args: Option<Vec<String>>) -> Result<(), Error> {
        for row in &mut self.rows {
            // A malformed remote identifier cannot become an executable hint.
            if row.address.parse::<Address>().is_err() {
                return Err(Error::Unavailable("The cluster returned an invalid object address."));
            }
            if !row.unknown.is_empty() || row.uncertain || row.unread.is_some() {
                row.uncertain = true;
                self.uncertain += 1;
                let mut reason = if let Some(reason) = row.unread {
                    reason.to_owned()
                } else if row.unknown.is_empty() {
                    "The filter result is unknown".to_owned()
                } else {
                    format!(
                        "Missing fields: {}",
                        row.unknown.iter().copied().collect::<Vec<_>>().join(", ")
                    )
                };
                if let Some(broker) = &row.broker {
                    let _ = write!(reason, " on {broker}");
                }
                self.unknown.insert(Unknown {
                    subject: row.address.clone(),
                    reason,
                });
            }
        }
        if let (Some(args), Some(hint)) = (target_args, self.next.as_mut()) {
            hint.target(args);
            if let Some(view) = &self.diagnosis {
                hint.why = view.next_reason;
            }
        } else if let Some(view) = &mut self.diagnosis {
            // Never reconstruct an unrepresentable context path lossily.
            view.next_reason = "Check target options. The current target cannot be copied safely.";
            self.next = Some(Hint::read(vec!["get".into(), "--help".into()], view.next_reason));
        } else {
            self.next = None;
        }
        Ok(())
    }

    fn write_rows(&self, out: &mut String) {
        let mut table = Builder::default();
        let fields: BTreeSet<_> = self.rows.iter().flat_map(|r| r.fields.keys().copied()).collect();
        let broker = self.rows.iter().any(|r| r.broker.is_some());
        let mut header = vec![String::from("ADDRESS")];
        if broker {
            header.push("BROKER".into());
        }
        header.extend(fields.iter().map(|field| field.to_ascii_uppercase()));
        header.push("STATUS".into());
        table.push_record(header);
        for row in &self.rows {
            let mut line = vec![row.address.clone()];
            if broker {
                line.push(row.broker.clone().unwrap_or_else(|| "—".into()));
            }
            line.extend(
                fields
                    .iter()
                    .map(|field| row.fields.get(field).map_or_else(|| "—".into(), ToString::to_string)),
            );
            line.push(
                match (row.uncertain, row.different) {
                    (true, _) => "UNKNOWN",
                    (false, true) => "DIFFERENT",
                    (false, false) => "OK",
                }
                .into(),
            );
            table.push_record(line);
        }
        if !self.rows.is_empty() {
            let _ = writeln!(out, "{}", table.build().with(Style::blank()));
        }
        let _ = writeln!(
            out,
            "{} matched, {} unmatched, {} unknown rows",
            self.rows.len() - self.uncertain,
            self.unmatched,
            self.uncertain
        );
    }

    pub(super) fn table(&self, scope: &Identity) -> String {
        let mut out = format!(
            "Environment {}  Cluster {}\n",
            scope.context.as_deref().unwrap_or("<ad-hoc, read-only>"),
            scope.cluster
        );
        if let Some(view) = &self.diagnosis {
            view.write_table(&mut out);
        } else {
            self.write_rows(&mut out);
        }
        for item in &self.unknown {
            let _ = writeln!(
                out,
                "UNKNOWN  {}  {}",
                printable(&item.subject),
                printable(&item.reason)
            );
        }
        if let Some(hint) = &self.next {
            if let Some(view) = &self.diagnosis {
                let _ = writeln!(out, "\nNote  {}", view.next_reason);
            }
            hint.write_next(&mut out);
        }
        out
    }

    pub(super) fn exit_code(&self, allow_unknown: bool) -> i32 {
        if self.diagnosis.as_ref().is_some_and(|view| view.fail) {
            1
        } else if self.unknown.is_empty() || allow_unknown {
            0
        } else {
            CliExitCode::SOFTWARE.as_i32()
        }
    }
}

// Quote only at the presentation boundary. A literal pipe in a valid topic
// name, for example, must never introduce a shell pipeline.
fn shell_word(s: &str) -> String {
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b"@_./:-".contains(&b)) {
        return s.to_owned();
    }
    #[cfg(windows)]
    let quoted = s.replace('\'', "''");
    #[cfg(not(windows))]
    let quoted = s.replace('\'', "'\\''");
    format!("'{quoted}'")
}

#[derive(Clone, Serialize)]
pub(super) struct Identity {
    pub(super) context: Option<String>,
    pub(super) cluster: String,
    pub(super) registered: bool,
}

pub(super) fn output(operation: &str, format: Format, scope: &Identity, report: Report, allow_unknown: bool) -> i32 {
    let code = report.exit_code(allow_unknown);
    match format {
        Format::Table => write_result(&report.table(scope), code),
        Format::Json => json::query(operation, scope, report, code),
    }
}

pub(super) fn recorded(
    operation: &str,
    format: Format,
    identity: &Identity,
    report: Report,
    allow_unknown: bool,
    at: chrono::DateTime<chrono::Utc>,
) -> i32 {
    let code = report.exit_code(allow_unknown);
    match format {
        Format::Table => {
            let stamp = at
                .with_timezone(&chrono::Local)
                .format("%Y-%m-%d %H:%M:%S%.f %:z")
                .to_string();
            write_result(&format!("AT {stamp} (recorded)\n{}", report.table(identity)), code)
        }
        Format::Json => {
            #[derive(Serialize)]
            struct Recorded<'a> {
                #[serde(flatten)]
                identity: &'a Identity,
                #[serde(rename = "recordedAt")]
                at: String,
            }
            json::query(
                operation,
                Recorded {
                    identity,
                    at: at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true),
                },
                report,
                code,
            )
        }
    }
}

pub(crate) fn denied(code: i32, reason: &str) -> i32 {
    json::failure("preview", code, reason)
}

pub(super) fn failure(operation: &str, format: Format, code: i32, reason: impl fmt::Display) -> i32 {
    match format {
        Format::Json => json::failure(operation, code, &reason.to_string()),
        Format::Table => {
            let _ = writeln!(std::io::stderr().lock(), "ERROR  {reason}");
            code
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::next::columns::Kind;

    fn sample(broker: &str, value: impl Into<Cell>) -> Record {
        let mut row = Record::new("group/Orders|EU").broker(broker);
        row.set("clients", value);
        row
    }

    #[test]
    fn agreement_requires_evidence_and_unknown_is_not_drift() {
        let mut report = Report::default();
        report.merge(vec![sample("a", 1), sample("b", 1)]);
        assert_eq!(report.rows.len(), 1);
        assert!(report.rows[0].broker.is_none());
        report.merge(vec![sample("a", Cell::Unknown), sample("b", 1)]);
        assert_eq!(report.rows.len(), 3);
        assert!(!report.rows.iter().any(|r| r.different));
        report.merge(vec![sample("a", 1), sample("b", 2)]);
        assert!(report.rows[3..].iter().all(|r| r.different));
    }

    #[test]
    fn table_keeps_unread_distinct_from_confirmed_null_and_zero() {
        let mut report = Report::default();
        report.push(sample("a", Cell::Null));
        report.push(sample("b", Cell::Unknown));
        report.push(sample("c", 0));
        let plan = Plan::compile(Kind::Groups, Some("clients IS NULL"), 200).unwrap();
        report.select(&plan).unwrap();
        report.next(vec!["get".into(), "group/Orders|EU".into()]);
        report.finish(Some(vec!["--context".into(), "prod".into()])).unwrap();
        let text = report.table(&Identity {
            context: Some("prod".into()),
            cluster: "Main".into(),
            registered: true,
        });
        assert!(text.starts_with("Environment prod  Cluster Main"), "{text}");
        assert!(text.contains("NULL") && text.contains("UNKNOWN"));
        assert_eq!((report.rows.len(), report.uncertain, report.unmatched), (2, 1, 1));
        assert!(
            text.ends_with("Next  rocketmq-rs get 'group/Orders|EU' --context prod\n"),
            "{text}"
        );
        assert_eq!(serde_json::to_value(report.next).unwrap()["argv"][2], "group/Orders|EU");
    }

    #[test]
    fn never_suggest_a_follow_up_without_its_original_target() {
        let mut report = Report::default();
        report.next(vec!["get".into(), "group/orders".into()]);
        report.finish(None).unwrap();
        assert!(report.next.is_none());
    }
}
