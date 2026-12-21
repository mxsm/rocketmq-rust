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

mod diagnostics;
mod proposal;
pub use diagnostics::{
    DiagnoseLagSummary, DiagnosticStatus, DoctorCheck, DoctorSummary, InspectMessageSummary, LagTrend,
    PlanOffsetSummary, WatchLagSummary,
};
pub use proposal::{ProposalOutcome, ProposalReceipt, ProposalTargetResult};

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
    TuiSetView(#[serde(deserialize_with = "object")] Execution),
    TuiProposeChange(#[serde(deserialize_with = "object")] Execution),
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
    /// May submit topic drafts. The human operator retains exclusive execution authority.
    ProposeChange,
}

/// A short code is for comparison in the human window. It cannot grant access.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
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

impl fmt::Debug for Connection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Pairing { .. } => f.write_str("Pairing(..)"),
            Self::Paired { .. } => f.write_str("Paired(..)"),
        }
    }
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
    Proposed,
    Withdrawn,
    Rejected,
    Expired,
    Accepted,
    Running,
    Succeeded,
    Partial,
    /// The write may have taken effect. Check each target before another change.
    Unknown,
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
    /// Every proposed target changed after review. No write was accepted.
    Conflict,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum View {
    BrokerMap,
    QueueLag,
    LagHistory,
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

/// Aggregate counts only. Broker identities and addresses remain local to the window.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TopicRouteSummary {
    pub brokers: u32,
    pub read_queues: u64,
    pub write_queues: u64,
}

/// Cluster names stay in the window.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TopicClusterSummary {
    pub clusters: u32,
}

/// Preserve the original cluster summary object on the wire. Each variant
/// has a disjoint set of required fields and rejects additional fields.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum QuerySummary {
    ClusterList(ClusterSummary),
    TopicRoute(TopicRouteSummary),
    TopicCluster(TopicClusterSummary),
    ConsumerProgress(ConsumerProgressSummary),
    Monitoring(MonitoringSummary),
    Doctor(DoctorSummary),
    DiagnoseLag(DiagnoseLagSummary),
    WatchLag(WatchLagSummary),
    PlanOffset(PlanOffsetSummary),
    InspectMessage(
        #[serde(deserialize_with = "diagnostics::read_inspection")]
        #[schemars(with = "InspectMessageSummary")]
        InspectMessageSummary,
    ),
}

/// Aggregate progress or terminal counts. The window keeps the sampled groups and events local.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct MonitoringSummary {
    pub rounds_completed: u32,
    pub error_count: u32,
    pub truncated: bool,
}

/// Render a business name as single-line data in the TUI and MCP result.
/// Replace each control, directional formatting character and line separator
/// with a space. Preserve ordinary text verbatim, even when it resembles a command.
/// Never use this display spelling to select a query target.
pub fn display_name(value: &str) -> String {
    value.replace(
        |ch: char| {
            ch.is_control()
                || matches!(ch, '\u{061c}' | '\u{200e}' | '\u{200f}' | '\u{2028}'..='\u{202e}' | '\u{2066}'..='\u{2069}')
        },
        " ",
    )
}

// Apply the same projection when sending a local result and receiving one
// from an older window. JSON escaping alone would restore controls on decode.
fn write_name<S: serde::Serializer>(value: &str, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&display_name(value))
}

fn read_name<'de, D: serde::Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    String::deserialize(d).map(|name| display_name(&name))
}

/// Queue IDs are local to a topic and broker. The two names are display data.
#[derive(Clone, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QueueIdentity {
    #[serde(serialize_with = "write_name", deserialize_with = "read_name")]
    pub topic: String,
    #[serde(serialize_with = "write_name", deserialize_with = "read_name")]
    pub broker_name: String,
    pub queue_id: i32,
}

impl fmt::Debug for QueueIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueIdentity")
            .field("queue_id", &self.queue_id)
            .finish_non_exhaustive()
    }
}

/// Differences are signed decimal strings so JSON clients retain every digit.
/// Empty or incomplete samples carry null aggregates. Only an empty sample
/// sets `no_rows`, and a measured zero is the string `"0"`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConsumerProgressSummary {
    pub queue_count: u32,
    pub no_rows: bool,
    #[serde(deserialize_with = "decimal")]
    // These fields are always present. Asking schemars to require an Option
    // directly strips null from its schema, so generate the full union.
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub diff_total: Option<String>,
    #[serde(deserialize_with = "decimal")]
    #[schemars(schema_with = "Option::<String>::json_schema")]
    pub max_diff: Option<String>,
    #[serde(deserialize_with = "nullable_queue")]
    #[schemars(schema_with = "Option::<QueueIdentity>::json_schema")]
    pub max_diff_queue: Option<QueueIdentity>,
}

fn decimal<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    let value = Option::<String>::deserialize(d)?;
    if let Some(number) = &value {
        if !number.parse::<i128>().is_ok_and(|n| n.to_string() == *number) {
            return Err(serde::de::Error::custom("expected an exact decimal integer"));
        }
    }
    Ok(value)
}

fn nullable_queue<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<QueueIdentity>, D::Error> {
    #[derive(Deserialize)]
    #[serde(transparent)]
    struct Queue(#[serde(deserialize_with = "object")] QueueIdentity);
    Option::<Queue>::deserialize(d).map(|queue| queue.map(|q| q.0))
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[schemars(deny_unknown_fields)]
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
    #[schemars(with = "QuerySummary")]
    pub summary: Option<QuerySummary>,
    /// The strict proposal decoder also rejects any other unrecognized execution fields.
    #[serde(flatten, deserialize_with = "proposal::read")]
    #[schemars(with = "ProposalReceipt")]
    pub proposal: Option<Box<ProposalReceipt>>,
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
