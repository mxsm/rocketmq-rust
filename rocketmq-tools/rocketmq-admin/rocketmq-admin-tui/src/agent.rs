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

//! Agent capabilities available in this TUI build.

#[cfg(feature = "agent-control")]
use crate::commands::CommandSpec;
#[cfg(feature = "agent-control")]
use rocketmq_tui_protocol::{
    ClusterListParams, CommandId, CommandInfo, ConsumerProgressParams, DiagnoseLagParams, DoctorParams,
    InspectMessageParams, MonitoringParams, PlanOffsetParams, Tool, TopicParams, WatchLagParams,
};

#[cfg(feature = "agent-control")]
pub(crate) mod admission;
mod policy;
#[cfg(feature = "agent-control")]
pub(crate) use policy::can_propose;
#[cfg(feature = "agent-control")]
pub(crate) use policy::trial_dangerous_proposals;
#[cfg(feature = "agent-control")]
pub(crate) mod draft;
#[cfg(feature = "agent-control")]
pub(crate) mod projection;
#[cfg(feature = "agent-control")]
pub(crate) mod proposal_panel;
#[cfg(feature = "agent-control")]
pub(crate) mod session;
#[cfg(feature = "agent-control")]
pub(crate) mod transport;

// A query needs both a scoped executor and a redacted projection.
#[cfg(feature = "agent-control")]
pub(crate) const EXPOSED_QUERIES: &[&str] = &[
    "cluster.list",
    "consumer.progress",
    crate::monitoring::COMMAND,
    "doctor",
    "diagnose.lag",
    "watch.lag",
    "plan.offset",
    "inspect.message",
    "topic.route",
    "topic.cluster",
];
#[cfg(not(feature = "agent-control"))]
pub(crate) const EXPOSED_QUERIES: &[&str] = &[];

#[cfg(feature = "agent-control")]
fn exposed_proposal(command: &CommandSpec, requested: Option<&CommandId>, trial: bool) -> Option<CommandInfo> {
    if !policy::can_propose(command, trial) || requested.is_some_and(|id| id.as_str() != command.id) {
        return None;
    }
    Some(CommandInfo {
        command: CommandId::try_from(command.id.to_owned()).ok()?,
        purpose: format!("{} · local review and execution only", command.title),
        tool: Tool::TuiProposeChange,
        needs_approval: true,
        params_schema: requested
            .map(|_| {
                command
                    .id
                    .parse::<rocketmq_tui_protocol::ProposalCommand>()
                    .map(|c| c.schema())
            })
            .transpose()
            .ok()?,
    })
}

/// Shared by command discovery and admission. An approval-required result
/// still needs a fresh decision from the user for each execution.
#[cfg(feature = "agent-control")]
pub(crate) fn exposed_query(command: &CommandSpec, requested: Option<&CommandId>) -> Option<CommandInfo> {
    if requested.is_some_and(|id| id.as_str() != command.id) {
        return None;
    }
    let class = policy::query_class(command, EXPOSED_QUERIES)?;
    let params_schema = match command.id {
        "cluster.list" => requested.map(|_| ClusterListParams::schema()),
        "consumer.progress" => requested.map(|_| ConsumerProgressParams::schema()),
        crate::monitoring::COMMAND => requested.map(|_| MonitoringParams::schema()),
        "doctor" => requested.map(|_| DoctorParams::schema()),
        "diagnose.lag" => requested.map(|_| DiagnoseLagParams::schema()),
        "watch.lag" => requested.map(|_| WatchLagParams::schema()),
        "plan.offset" => requested.map(|_| PlanOffsetParams::schema()),
        "inspect.message" => requested.map(|_| InspectMessageParams::schema()),
        "topic.route" | "topic.cluster" => requested.map(|_| TopicParams::schema()),
        _ => return None,
    };
    Some(CommandInfo {
        command: CommandId::try_from(command.id.to_owned()).ok()?,
        purpose: match command.id {
            "topic.route" => "Count brokers and read/write queues for one topic in the verified cluster.",
            "topic.cluster" => "Check whether one topic has a route in the verified cluster.",
            "consumer.progress" => "Query the queue lag of one consumer group, optionally for one topic.",
            crate::monitoring::COMMAND => "Scan consumer lag across the configured cluster after approval in the TUI.",
            _ => command.description,
        }
        .to_owned(),
        tool: Tool::TuiExecute,
        needs_approval: class == policy::CommandClass::ApprovalRequired,
        params_schema,
    })
}
