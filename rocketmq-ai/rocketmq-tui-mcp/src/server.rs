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

//! Translate between MCP and the session protocol without exposing IPC
//! envelopes, transport diagnostics or raw arguments to the host.

use std::borrow::Cow;

use rmcp::model::{
    CallToolRequestParams, CallToolResponse, CallToolResult, Implementation, InitializeRequestParams, InitializeResult,
    ListToolsResult, PaginatedRequestParams, ProtocolVersion, ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
};
use rmcp::service::RequestContext;
use rmcp::{ErrorData, RoleServer, ServerHandler};
use rocketmq_runtime::ChildServiceContext;
use rocketmq_tui_protocol::{
    CommandId, ErrorCode, ExecutionStatus, Failure, ProposalCommand, Reply, Request, Tool as SessionTool,
};
use serde_json::{json, Value};

use crate::failure;
use crate::router::Router;

static VERSIONS: [ProtocolVersion; 1] = [ProtocolVersion::V_2025_11_25];

pub(crate) struct Adapter {
    router: Router,
    tools: Vec<Tool>,
}

impl Adapter {
    pub(crate) fn new(scope: ChildServiceContext) -> Self {
        use SessionTool::*;
        let tools = [
            TuiListSessions,
            TuiConnect,
            TuiListCommands,
            TuiExecute,
            TuiGetResult,
            TuiCancel,
            TuiSetView,
            TuiProposeChange,
        ]
        .into_iter()
        .map(describe)
        .collect();
        Self {
            router: Router::new(scope),
            tools,
        }
    }
}

fn describe(tool: SessionTool) -> Tool {
    use SessionTool::*;
    let (name, description, read_only) = match tool {
        TuiListSessions => ("tui_list_sessions", "Discover local TUI windows. Select by session_id, never by alias.", true),
        TuiConnect => ("tui_connect", "Request pairing. Compare the short code in the selected window, then call again after approval.", false),
        TuiListCommands => ("tui_list_commands", "List allowed commands and their tools or request the parameter schema for one command.", true),
        TuiExecute => ("tui_execute", "Submit a read-only query once per request_key. The user approves monitoring and chooses among message matches in the TUI. Offset previews never apply changes. Use tui_get_result to follow progress or recover an uncertain receipt.", true),
        TuiGetResult => ("tui_get_result", "Read a query or proposal by execution_id or request_key. By execution_id, an unfinished one waits up to wait_ms for a change; supply after_seq to skip changes already read. By request_key, the receipt returns at once unless after_seq is given. For unknown writes, check actual state before another change.", true),
        TuiCancel => ("tui_cancel", "Stop this connection's query or withdraw a pending draft. Cannot stop the operator's execution. Cancelling an MCP wait does neither.", false),
        TuiProposeChange => ("tui_propose_change", "Submit one draft for local review. Requires propose_change permission. Use tui_list_commands to check availability and public fields. Only the operator can complete and execute a draft. Follow with tui_get_result and never resubmit an uncertain write.", false),
        TuiSetView => ("tui_set_view", "Switch this connection's visible result to a chart or table. Returns the actual view, which may be a table on a narrow screen.", false),
    };
    let mut descriptor = Tool::new(name, description, tool.input_schema().ensure_object().clone())
        .with_annotations(ToolAnnotations::new().read_only(read_only));
    descriptor.output_schema = Some(tool.output_schema().ensure_object().clone().into());
    descriptor
}

impl ServerHandler for Adapter {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION")))
            .with_protocol_version(ProtocolVersion::V_2025_11_25)
    }

    fn supported_protocol_versions(&self) -> Cow<'static, [ProtocolVersion]> {
        Cow::Borrowed(&VERSIONS)
    }

    async fn initialize(
        &self,
        request: InitializeRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<InitializeResult, ErrorData> {
        if !VERSIONS.contains(&request.protocol_version) {
            return Err(ErrorData::invalid_params("This adapter requires MCP 2025-11-25", None));
        }
        context.peer.set_peer_info(request);
        Ok(self.get_info())
    }

    async fn list_tools(
        &self,
        _: Option<PaginatedRequestParams>,
        _: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, ErrorData> {
        Ok(ListToolsResult::with_all_items(self.tools.clone()))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.tools.iter().find(|tool| tool.name == name).cloned()
    }

    async fn call_tool(
        &self,
        params: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, ErrorData> {
        if !self.tools.iter().any(|tool| tool.name == params.name) {
            return Err(ErrorData::invalid_params("Unknown TUI tool", None));
        }
        let arguments = params.arguments.unwrap_or_default();
        // Keep unsupported command IDs distinct from malformed arguments.
        let unsupported_command = arguments.get("command").and_then(Value::as_str).is_some_and(|tag| {
            let unsupported = match params.name.as_ref() {
                "tui_propose_change" => tag.parse::<ProposalCommand>().is_err(),
                "tui_execute" => !matches!(
                    tag,
                    "cluster.list"
                        | "topic.route"
                        | "topic.cluster"
                        | "consumer.progress"
                        | "consumer.start_monitoring"
                        | "doctor"
                        | "diagnose.lag"
                        | "watch.lag"
                        | "plan.offset"
                        | "inspect.message"
                ),
                _ => false,
            };
            unsupported && CommandId::try_from(tag.to_owned()).is_ok()
        });
        let input = Value::Object(serde_json::Map::from_iter([
            ("name".into(), Value::String(params.name.into_owned())),
            ("arguments".into(), Value::Object(arguments)),
        ]));
        let result = match serde_json::from_value::<Request>(input) {
            Err(_) if unsupported_command => Err(failure(ErrorCode::NotAllowed)),
            Err(_) => Err(failure(ErrorCode::InvalidArgument)),
            Ok(request) => tokio::select! {
                biased;
                // Drop the wait, never turn a host cancellation into a TUI command.
                _ = context.ct.cancelled() => return Err(ErrorData::invalid_request("Request cancelled", None)),
                result = self.router.route(request) => result,
            },
        };
        Ok(tool_result(result).into())
    }
}

fn tool_result(result: Result<Reply, Failure>) -> CallToolResult {
    let value = match result {
        Err(failure) | Ok(Reply::Error(failure)) => return CallToolResult::structured_error(json!(failure)),
        Ok(Reply::TuiListSessions(sessions)) => json!(sessions),
        Ok(Reply::TuiConnect(connection)) => json!(connection),
        Ok(Reply::TuiListCommands(commands)) => json!(commands),
        Ok(Reply::TuiExecute(mut execution)) => {
            // Preserve the receipt on failure. A later lookup of the same
            // snapshot succeeds independently of the execution's status.
            match execution.status {
                ExecutionStatus::Failed | ExecutionStatus::TimedOut => {
                    execution
                        .code
                        .get_or_insert(if execution.status == ExecutionStatus::TimedOut {
                            ErrorCode::DeadlineExceeded
                        } else {
                            ErrorCode::RpcFailed
                        });
                    return CallToolResult::structured_error(json!(execution));
                }
                ExecutionStatus::Proposed
                | ExecutionStatus::Withdrawn
                | ExecutionStatus::Partial
                | ExecutionStatus::Unknown => {
                    return CallToolResult::structured_error(json!(failure(ErrorCode::RpcFailed)));
                }
                ExecutionStatus::Accepted
                | ExecutionStatus::Running
                | ExecutionStatus::AwaitingApproval
                | ExecutionStatus::Rejected
                | ExecutionStatus::Expired
                | ExecutionStatus::Succeeded
                | ExecutionStatus::Cancelled => json!(execution),
            }
        }
        Ok(
            Reply::TuiGetResult(execution)
            | Reply::TuiCancel(execution)
            | Reply::TuiSetView(execution)
            | Reply::TuiProposeChange(execution),
        ) => {
            json!(execution)
        }
    };
    CallToolResult::structured(value)
}
