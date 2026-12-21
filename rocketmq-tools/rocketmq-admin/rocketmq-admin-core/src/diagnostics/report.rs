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

//! Typed evidence shared by local diagnostic clients. Transport-specific
//! summaries must select allowed fields and never forward a complete report.
use std::collections::BTreeMap;

use serde::Serialize;

use super::{LagOutput, MessageOutput, PlanOutput, WatchOutput};
use crate::read_client_adapter::DoctorStatus;

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Local,
    Complete,
    SnapshotOnly,
    Planned,
    Blocked,
    Partial,
    Invalid,
    NotFound,
    Failed,
    Timeout,
    Denied,
    Cancelled,
}

impl Status {
    /// Stable machine-readable spelling used in reports.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Complete => "complete",
            Self::SnapshotOnly => "snapshot_only",
            Self::Planned => "planned",
            Self::Blocked => "blocked",
            Self::Partial => "partial",
            Self::Invalid => "invalid",
            Self::NotFound => "not_found",
            Self::Failed => "failed",
            Self::Timeout => "timeout",
            Self::Denied => "denied",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Serialize, Clone, Default)]
pub struct Scope {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub topic: Option<String>,
}

#[derive(Serialize, Clone, Default)]
#[serde(rename_all = "camelCase")]
pub struct Coverage {
    pub expected_sources: Option<usize>,
    pub observed_sources: Option<usize>,
    pub truncated: bool,
}

#[derive(Serialize, Clone)]
pub struct Failure {
    pub target: String,
    pub stage: &'static str,
    pub retryable: bool,
    // Warnings summarize both rounds and are not indexed by failure.
    #[serde(skip)]
    pub display_reason: Option<&'static str>,
}

/// A diagnostic can retain partial evidence after failure or cancellation.
/// No execution outcome implies write access.
#[derive(Serialize)]
pub struct Report {
    pub status: Status,
    pub scope: Scope,
    pub coverage: Coverage,
    pub data: Data,
    pub warnings: Vec<&'static str>,
    pub failures: Vec<Failure>,
    #[serde(skip)]
    pub output_closed: bool,
}

impl Report {
    pub(super) fn new(status: Status, data: Data) -> Self {
        Self {
            status,
            scope: Scope::default(),
            coverage: Coverage::default(),
            data,
            warnings: Vec::new(),
            failures: Vec::new(),
            output_closed: false,
        }
    }

    pub(super) fn failure(status: Status, stage: &'static str) -> Self {
        let mut report = Self::new(status, Data::Empty);
        report.record("task", stage, false);
        report
    }

    pub(super) fn record(&mut self, target: &str, stage: &'static str, retryable: bool) {
        self.failures.push(Failure {
            target: target.into(),
            stage,
            retryable,
            display_reason: None,
        });
    }
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum Data {
    Doctor(Box<DoctorOutput>),
    Lag(Box<LagOutput>),
    Watch(Box<WatchOutput>),
    Plan(Box<PlanOutput>),
    Message(Box<MessageOutput>),
    Empty,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextReport {
    pub source: &'static str,
    pub expected_cluster: String,
    pub route_topic: String,
    pub expected_masters: Vec<String>,
    pub tls: &'static str,
    pub environment_references_configured: bool,
    pub request_limit: usize,
    /// Only used for the local context inspection table.
    #[serde(skip)]
    pub nameserver: String,
}

#[derive(Serialize, Clone, Copy, PartialEq, Eq, Debug)]
#[serde(rename_all = "snake_case")]
pub enum Setup {
    Anonymous,
    ReferencesResolved,
    MissingCredential,
    TlsUnavailable,
    SessionFailed,
    RuntimeFailed,
    Cancelled,
}

impl Setup {
    /// Stable machine-readable spelling used in reports.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Anonymous => "anonymous",
            Self::ReferencesResolved => "references_resolved",
            Self::MissingCredential => "missing_credential",
            Self::TlsUnavailable => "tls_unavailable",
            Self::SessionFailed => "session_failed",
            Self::RuntimeFailed => "runtime_failed",
            Self::Cancelled => "cancelled",
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DoctorOutput {
    #[serde(flatten)]
    pub context: ContextReport,
    pub setup: Setup,
    pub identity: DoctorStatus,
    pub route: DoctorStatus,
    pub masters: BTreeMap<String, DoctorStatus>,
    pub attempted: Option<usize>,
    pub succeeded: Option<usize>,
    pub deadline_ms: Option<u64>,
    pub probe_messages_sent: DecimalCount,
    pub write_access: &'static str,
}

/// Cumulative values must survive JavaScript's 53-bit integer precision.
pub struct DecimalCount(pub u64);

impl Serialize for DecimalCount {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(&self.0)
    }
}
