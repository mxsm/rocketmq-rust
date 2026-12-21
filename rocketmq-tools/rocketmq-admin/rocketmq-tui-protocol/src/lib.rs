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

//! Local session protocol for the RocketMQ Admin TUI.
//!
//! Use [`frame`] on the original bytes, before converting any JSON to a map.
//! The first frame is a [`Hello`]. Verify it against the selected instance
//! before accepting [`Call`] frames. The TUI owns authorization and execution.
//! A well-formed tool call alone never grants access to a command.

mod diagnostics;
pub mod frame;
mod inspect;
pub mod limits;
mod monitoring;
mod plan;
mod proposal;
mod request;
mod response;
mod types;

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

pub use diagnostics::{DiagnoseLagParams, DoctorParams, WatchLagParams};
pub use inspect::{InspectMessageParams, MessageLookup};
pub use monitoring::MonitoringParams;
pub use plan::PlanOffsetParams;
pub use proposal::{
    ProposalCommand, ProposalMessageType, ProposalParams, ProposalTarget, ProposeChange, TopicProposalParams,
};
pub use request::{
    Cancel, ClusterListParams, Connect, ConsumerProgressParams, Execute, GetResult, ListCommands, ListSessions,
    Request, SetView, Tool, TopicParams, ViewMode,
};
pub use response::{
    display_name, CancellationReason, ClusterSummary, CommandInfo, Commands, Connection, ConsumerProgressSummary,
    DiagnoseLagSummary, DiagnosticStatus, DoctorCheck, DoctorSummary, ErrorCode, Execution, ExecutionStatus, Failure,
    InspectMessageSummary, LagTrend, MonitoringSummary, Permission, PlanOffsetSummary, ProposalOutcome,
    ProposalReceipt, ProposalTargetResult, QuerySummary, QueueIdentity, Reply, SessionInfo, Sessions,
    TopicClusterSummary, TopicRouteSummary, View, WatchLagSummary,
};
pub use types::{ClusterName, CommandId, ConsumerGroup, ExecutionId, RequestKey, SessionId, TopicName, WaitMs};

/// Version 3 adds proposal permission, tool and receipt variants. Earlier
/// peers cannot represent these grants and must fail before pairing.
pub const PROTOCOL_VERSION: u16 = 3;
/// MCP version negotiated by the adapter with its host, independent of local framing.
pub const MCP_PROTOCOL_VERSION: &str = "2025-11-25";

/// One call on a verified connection. Its ID is unique among in-flight calls
/// on that connection, independent of any request key or execution ID.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Call {
    pub call_id: u64,
    #[serde(deserialize_with = "request::object")]
    pub request: Request,
}

/// Replies may arrive out of order, for example when cancelling a long wait.
/// Echo the call ID on errors as well as successes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Response {
    pub call_id: u64,
    #[serde(deserialize_with = "request::object")]
    pub reply: Reply,
}

/// The first frame binds this connection to a specific TUI instance, never an alias.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct Hello {
    pub protocol_version: u16,
    pub session_id: SessionId,
}

impl Hello {
    pub fn new(session_id: SessionId) -> Self {
        Self {
            protocol_version: PROTOCOL_VERSION,
            session_id,
        }
    }

    /// # Errors
    /// Rejects incompatible protocols and stale discovery records before pairing.
    pub fn verify(&self, expected: &SessionId) -> Result<(), ErrorCode> {
        if self.protocol_version != PROTOCOL_VERSION {
            return Err(ErrorCode::VersionMismatch);
        }
        if self.session_id != *expected {
            return Err(ErrorCode::SessionGone);
        }
        Ok(())
    }
}
