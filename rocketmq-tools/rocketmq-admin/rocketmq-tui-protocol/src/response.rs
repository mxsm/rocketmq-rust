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

use std::fmt;

use schemars::{JsonSchema, Schema};
use serde::{Deserialize, Serialize};

use crate::request::{object, present};
use crate::{CommandId, ExecutionId, SessionId, Tool};

/// Stable public codes. Never carry the underlying transport or SDK diagnostic.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ErrorCode {
    InvalidArgument,
    NotAllowed,
    OutOfScope,
    SessionGone,
    NotPaired,
    ContextChanged,
    VersionMismatch,
    Busy,
    UserBusy,
    Backpressure,
    RateLimited,
    AdmissionUnknown,
    KeyConflict,
    ResultExpired,
    NotFound,
    RpcFailed,
    DeadlineExceeded,
    CleanupFailed,
}

impl ErrorCode {
    /// Only these refusals may be retried within the original wait budget.
    pub fn retry_within_wait(self) -> bool {
        matches!(self, Self::Busy | Self::UserBusy)
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for ErrorCode {}

/// A tool failure maps to MCP `isError=true`. A successful lookup of an
/// execution with status `failed` instead uses [`Reply::TuiGetResult`].
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Failure {
    pub code: ErrorCode,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "u32")]
    pub retry_after_ms: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "name", content = "result", rename_all = "snake_case", deny_unknown_fields)]
pub enum Reply {
    TuiListSessions(#[serde(deserialize_with = "object")] Sessions),
    TuiConnect(#[serde(deserialize_with = "object")] Connection),
    TuiListCommands(#[serde(deserialize_with = "object")] Commands),
    TuiExecute(#[serde(deserialize_with = "object")] Execution),
    TuiGetResult(#[serde(deserialize_with = "object")] Execution),
    TuiCancel(#[serde(deserialize_with = "object")] Execution),
    Error(#[serde(deserialize_with = "object")] Failure),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Sessions {
    #[serde(deserialize_with = "objects")]
    pub sessions: Vec<SessionInfo>,
}

/// Discovery contains no endpoint, credential or cluster data.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SessionInfo {
    pub alias: String,
    pub session_id: SessionId,
    pub protocol_version: u16,
    pub pairable: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum Permission {
    QueryOnly,
}

/// A short code is for comparison in the human window. It cannot grant access.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
#[schemars(extend("type" = "object"))]
pub enum Connection {
    Pairing {
        short_code: String,
    },
    Paired {
        context: String,
        permission: Permission,
        expires_in_ms: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Commands {
    #[serde(deserialize_with = "objects")]
    pub commands: Vec<CommandInfo>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CommandInfo {
    pub command: CommandId,
    pub purpose: String,
    pub tool: Tool,
    pub needs_approval: bool,
    /// Omitted when listing all commands. Only include a generated schema
    /// when describing one explicitly requested, exposed command.
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_object"
    )]
    #[schemars(with = "serde_json::Map<String, serde_json::Value>")]
    pub params_schema: Option<Schema>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionStatus {
    AwaitingApproval,
    Rejected,
    Expired,
    Accepted,
    Running,
    Succeeded,
    Failed,
    TimedOut,
    Cancelled,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CancellationReason {
    PreemptedByUser,
    CancelledByAgent,
    SessionRevoked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum View {
    BrokerMap,
    Table,
}

/// The same projection is used for structured content and text JSON.
/// Missing statistics are counted without inferring broker health.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClusterSummary {
    pub brokers: u32,
    pub instances: u32,
    pub missing_stats: u32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Execution {
    pub execution_id: ExecutionId,
    pub status: ExecutionStatus,
    /// Monotonic per execution. Changes on state, progress and draw acknowledgements.
    pub seq: u64,
    /// Latest result version. Zero means no result has been produced.
    pub result_seq: u64,
    /// Last result successfully written to the terminal. May advance after completion.
    pub rendered_seq: u64,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "View")]
    pub view: Option<View>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "CancellationReason")]
    pub reason: Option<CancellationReason>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "ErrorCode")]
    pub code: Option<ErrorCode>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_object"
    )]
    #[schemars(with = "ClusterSummary")]
    pub summary: Option<ClusterSummary>,
}

fn optional_object<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    object(d).map(Some)
}

fn objects<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<T>, D::Error> {
    #[derive(Deserialize)]
    #[serde(transparent, bound(deserialize = "T: Deserialize<'de>"))]
    struct Entry<T>(#[serde(deserialize_with = "object")] T);
    Vec::<Entry<T>>::deserialize(d).map(|entries| entries.into_iter().map(|entry| entry.0).collect())
}

impl Execution {
    /// Successful output to the terminal says nothing about whether the user read it.
    pub fn is_rendered(&self) -> bool {
        self.result_seq > 0 && self.rendered_seq >= self.result_seq
    }
}
