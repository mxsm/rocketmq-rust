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

//! Private per-operation records. An immutable intent is visible before
//! invoking the caller. A separate receipt never overwrites that evidence.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use chrono::{DateTime, Utc};
use rocketmq_admin_core::core::supervised_mutation::OffsetResetTargetReport;
use rocketmq_admin_core::named_context::NamedContext;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::plan::RecordedPlan;
use super::reads::Error as QueryError;
use log_level::LogLevelReceipt;
use storage::{Access, Kind, Storage};

mod log_level;
pub(super) mod offsets;
mod storage;
#[cfg(all(test, any(unix, windows)))]
mod tests;
mod view;
pub(super) mod writer;

pub(super) use view::{Run, for_undo, get, list};

#[derive(Debug, Eq, PartialEq)]
pub(super) enum Error {
    Storage,
    Conflict,
    Corrupt,
    Missing,
    Ambiguous,
    InvalidId,
    Incomplete,
}

impl From<Error> for QueryError {
    fn from(error: Error) -> Self {
        match error {
            Error::Storage => Self::Unavailable("Check the private operation directory, permissions and storage."),
            Error::Conflict => Self::Unavailable("An operation file already exists. Check ls ops."),
            Error::Corrupt => Self::Unavailable("Invalid or inconsistent operation record. No live lookup is safe."),
            Error::Missing => Self::Missing("No operation matches this prefix. Check ls ops."),
            Error::Ambiguous => Self::Usage("Ambiguous operation ID. Use a longer prefix from ls ops."),
            Error::InvalidId => Self::Usage("Use op/ followed by one to eight hexadecimal digits."),
            Error::Incomplete => {
                Self::Unavailable("The result could not be saved reliably. Check ls ops before retrying.")
            }
        }
    }
}

/// Store receipts beside the context that authorized the change. An implicit
/// lab may have disappeared or become ambiguous while waiting for confirmation.
pub(super) fn write_path(context: &NamedContext, file: Option<&Path>) -> Result<PathBuf, QueryError> {
    if file.is_some() || context.name() != "lab" {
        return context_path(file);
    }
    let active = super::active_lab_file().map_err(QueryError::Usage)?;
    let current = NamedContext::load("lab", active.as_deref()).map_err(|_| QueryError::InventoryChanged)?;
    let expected = context.request();
    let actual = current.request();
    if expected.nameserver() != actual.nameserver()
        || expected.cluster() != actual.cluster()
        || expected.masters().len() != actual.masters().len()
        || expected
            .masters()
            .any(|name| expected.master_address(name) != actual.master_address(name))
    {
        return Err(QueryError::InventoryChanged);
    }
    context_path(active.as_deref())
}

pub(super) fn context_path(file: Option<&Path>) -> Result<PathBuf, QueryError> {
    let path = if let Some(file) = file {
        file.to_owned()
    } else {
        let variable = if cfg!(windows) { "USERPROFILE" } else { "HOME" };
        let home = std::env::var_os(variable).ok_or(QueryError::Usage("No user profile. Supply --context-file."))?;
        PathBuf::from(home).join(".config/rocketmq/contexts.toml")
    };
    if !path.is_absolute() || path.file_name().is_none() {
        return Err(QueryError::Usage("Use an absolute --context-file path."));
    }
    Ok(path)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u8,
    id: String,
    started: DateTime<Utc>,
    note: Option<String>,
    plan: RecordedPlan,
}

#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Outcome {
    Verified,
    Unchanged,
    Failed,
    NotAttempted,
    Unknown,
}

impl Outcome {
    pub(super) fn label(self) -> &'static str {
        match self {
            Self::Verified => "verified",
            Self::Unchanged => "unchanged",
            Self::Failed => "failed",
            Self::NotAttempted => "not attempted",
            Self::Unknown => "unknown",
        }
    }
}

/// Closed outcomes keep RPC errors, request payloads and configuration out
/// of the log. Version counters describe observations only.
#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct BrokerResult {
    pub(super) outcome: Outcome,
    pub(super) version: Option<u64>,
}

pub(super) type Results = BTreeMap<String, BrokerResult>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Receipt {
    version: u8,
    id: String,
    intent_sha256: String,
    finished: DateTime<Utc>,
    brokers: Results,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    queues: Vec<OffsetResetTargetReport>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    log_level: Option<LogLevelReceipt>,
}

fn checksum(bytes: &[u8]) -> String {
    super::plan::hex_digest(&Sha256::digest(bytes))
}

struct Entry {
    intent: Intent,
    result: Option<Receipt>,
}

impl Entry {
    fn read(storage: &Storage, id: &str) -> Result<Self, Error> {
        let bytes = storage.read(id, Kind::Plan)?.ok_or(Error::Missing)?;
        let intent: Intent = serde_json::from_slice(&bytes).map_err(|_| Error::Corrupt)?;
        if intent.id != id
            || intent.version != 1
            || intent.note.as_ref().is_some_and(|s| !writer::safe_note(s))
            || !intent.plan.valid()
        {
            return Err(Error::Corrupt);
        }
        let result = match storage.read(id, Kind::Result)? {
            Some(raw) => {
                let receipt: Receipt = serde_json::from_slice(&raw).map_err(|_| Error::Corrupt)?;
                if receipt.version != 1
                    || receipt.id != id
                    || receipt.intent_sha256 != checksum(&bytes)
                    || !receipt.brokers.keys().eq(intent.plan.review.brokers.keys())
                    || !receipt.valid_queues(&intent.plan)
                    || !receipt.valid_log_level(&intent.plan)
                {
                    return Err(Error::Corrupt);
                }
                Some(receipt)
            }
            None => {
                storage.check_snapshot()?;
                None
            }
        };
        Ok(Self { intent, result })
    }

    fn status(&self) -> &'static str {
        self.status_at(Utc::now())
    }

    fn status_at(&self, now: DateTime<Utc>) -> &'static str {
        let Some(receipt) = &self.result else {
            return "result unknown";
        };
        if self.log_level_expiry().is_some_and(|expiry| now >= expiry) {
            return "restored automatically";
        }
        if let Some(status) = receipt.queue_status() {
            return status;
        }
        let mut rows = receipt.brokers.values().map(|row| row.outcome);
        match rows.next() {
            Some(first) if rows.all(|state| state == first) => first.label(),
            _ if receipt
                .brokers
                .values()
                .all(|row| matches!(row.outcome, Outcome::Verified | Outcome::Unchanged)) =>
            {
                "verified"
            }
            _ => "partial",
        }
    }
}

// IDs must stay unambiguous across the entire log, even in a filtered list.
// Only the adjacent entries of a sorted set can share the longest prefix.
fn prefix(ids: &[String], index: usize) -> &str {
    let id = &ids[index];
    let common = index
        .checked_sub(1)
        .and_then(|i| ids.get(i))
        .into_iter()
        .chain(ids.get(index + 1))
        .map(|other| id.bytes().zip(other.bytes()).take_while(|(a, b)| a == b).count())
        .max()
        .unwrap_or(0);
    &id[..(common + 1).min(id.len())]
}

fn resolve(ids: &[String], input: &str) -> Result<usize, Error> {
    if !(1..=8).contains(&input.len()) || !input.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Error::InvalidId);
    }
    let normalized = input.to_ascii_lowercase();
    let mut matches = ids.iter().enumerate().filter(|(_, id)| id.starts_with(&normalized));
    let (idx, _) = matches.next().ok_or(Error::Missing)?;
    if matches.next().is_some() {
        return Err(Error::Ambiguous);
    }
    Ok(idx)
}

fn clean(file: &Path, cutoff: DateTime<Utc>) -> Result<usize, Error> {
    let storage = Storage::open(file, Access::Clean)?;
    let mut expired = Vec::new();
    // Validate the entire selection before removing any files. Never prune
    // a record based on a filename or a filesystem modification timestamp.
    for id in storage.ids()? {
        if Entry::read(&storage, &id)?.intent.started < cutoff {
            expired.push(id);
        }
    }
    for id in &expired {
        storage.remove(id, Kind::Result)?;
        storage.remove(id, Kind::Plan)?;
    }
    Ok(expired.len())
}
