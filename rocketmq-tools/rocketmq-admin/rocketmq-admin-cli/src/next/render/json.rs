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

//! The preview extends the v1 envelope only for its own operations.
//! Legacy task serializers and their consumers stay independent.

use std::collections::BTreeSet;

use rocketmq_error::CliExitCode;
use serde::Serialize;
use serde_json::{Value, json};

use super::{Explanation, Hint, Identity, Record, Report, Unknown, write_result};

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Envelope<'a, S, D> {
    schema: &'static str,
    operation: &'a str,
    status: &'static str,
    exit_code: i32,
    scope: S,
    coverage: Value,
    data: D,
    failures: Vec<Value>,
    warnings: Vec<String>,
    unknown: BTreeSet<Unknown>,
    next: Vec<Hint>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
}

impl<'a, S: Serialize, D: Serialize> Envelope<'a, S, D> {
    fn new(operation: &'a str, status: &'static str, scope: S, data: D) -> Self {
        Self {
            schema: "rocketmq.admin/v1",
            operation,
            status,
            exit_code: 0,
            scope,
            // These queries can join multiple inventories and per-object reads.
            // A count of returned rows would misrepresent source coverage.
            coverage: json!({"expectedSources":null,"observedSources":null,"truncated":false}),
            data,
            failures: Vec::new(),
            warnings: Vec::new(),
            unknown: BTreeSet::new(),
            next: Vec::new(),
            error: None,
        }
    }

    fn write(self) -> i32 {
        let Ok(mut text) = serde_json::to_string(&self) else {
            return CliExitCode::SOFTWARE.as_i32();
        };
        text.push('\n');
        write_result(&text, self.exit_code)
    }
}

#[derive(Serialize)]
#[serde(untagged)]
enum Data {
    Diagnosis(Box<Explanation>),
    Rows {
        rows: Vec<Record>,
        matched: usize,
        unmatched: usize,
    },
}

pub(super) fn query(operation: &str, scope: impl Serialize, report: Report, code: i32) -> i32 {
    let status = if report.unknown.is_empty() {
        "complete"
    } else {
        "partial"
    };
    let data = match report.diagnosis {
        Some(view) => Data::Diagnosis(view),
        None => Data::Rows {
            matched: report.rows.len() - report.uncertain,
            unmatched: report.unmatched,
            rows: report.rows,
        },
    };
    let mut response = Envelope::new(operation, status, scope, data);
    response.exit_code = code;
    response.coverage["truncated"] = report.truncated.into();
    response.unknown = report.unknown;
    response.next.extend(report.next);
    response.write()
}

pub(in crate::next) fn comparison(
    operation: &'static str,
    scope: impl Serialize,
    data: impl Serialize,
    report: Report,
    code: i32,
) -> i32 {
    let status = if report.unknown.is_empty() {
        "complete"
    } else {
        "partial"
    };
    let mut response = Envelope::new(operation, status, scope, data);
    response.exit_code = code;
    response.unknown = report.unknown;
    response.coverage["truncated"] = report.truncated.into();
    response.next.extend(report.next);
    response.write()
}

pub(in crate::next) fn poll(
    operation: &str,
    status: &'static str,
    code: i32,
    identity: Option<&Identity>,
    report: &Report,
    data: impl Serialize,
) -> Result<String, crate::next::reads::Error> {
    poll_with_hint(operation, status, code, identity, report, data, None)
}

pub(in crate::next) fn poll_with_hint(
    operation: &str,
    status: &'static str,
    code: i32,
    identity: Option<&Identity>,
    report: &Report,
    data: impl Serialize,
    hint: Option<Hint>,
) -> Result<String, crate::next::reads::Error> {
    let scope = identity.map_or_else(|| json!({}), |scope| json!(scope));
    let mut response = Envelope::new(operation, status, scope, data);
    response.exit_code = code;
    response.unknown.clone_from(&report.unknown);
    response.next.extend(hint);
    response.coverage["truncated"] = report.truncated.into();
    let mut text = serde_json::to_string(&response)
        .map_err(|_| crate::next::reads::Error::Unavailable("Could not encode the observation."))?;
    text.push('\n');
    Ok(text)
}

pub(in crate::next) fn local(operation: &str, data: Value) -> i32 {
    local_with_hint(operation, data, None)
}

pub(in crate::next) fn local_with_hint(operation: &str, data: Value, hint: Option<Hint>) -> i32 {
    let mut response = Envelope::new(operation, "local", json!({}), data);
    response.next.extend(hint);
    response.write()
}

pub(in crate::next) fn target(scope: impl Serialize) -> i32 {
    Envelope::new("show-target", "complete", scope, json!({})).write()
}

pub(super) fn failure(operation: &str, code: i32, reason: &str) -> i32 {
    let (status, stage) = if code == CliExitCode::USAGE.as_i32() {
        ("invalid", "options")
    } else if code == CliExitCode::NOT_FOUND.as_i32() {
        ("not_found", "lookup")
    } else if code == CliExitCode::SOFTWARE.as_i32() {
        ("failed", "read")
    } else if operation == "set" {
        ("denied", "authorization")
    } else {
        ("denied", "ceiling")
    };
    let mut response = Envelope::new(operation, status, json!({}), Value::Null);
    response.exit_code = code;
    response.error = Some(reason);
    response
        .failures
        .push(json!({"target":"rocketmq-rs","stage":stage,"retryable":false}));
    response.write()
}

/// Keep the operation reference when a Broker refuses after the local
/// intent was committed. Only the caller's closed diagnostic is exposed.
pub(in crate::next) fn denied_change(scope: &Identity, data: impl Serialize, reason: &str) -> i32 {
    let mut response = Envelope::new("set", "denied", scope, data);
    response.exit_code = CliExitCode::PERMISSION.as_i32();
    response.error = Some(reason);
    response
        .failures
        .push(json!({"target":"rocketmq-rs","stage":"authorization","retryable":false}));
    response.write()
}
