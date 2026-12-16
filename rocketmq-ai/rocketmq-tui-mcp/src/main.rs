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

//! Stdio belongs to the MCP host. IPC tasks belong to the adapter's runtime,
//! and the selected TUI retains ownership of every execution.

mod link;
mod router;
mod server;
mod wait;

use std::process::ExitCode;

use rmcp::ServiceExt;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use rocketmq_tui_protocol::{ErrorCode, Failure};

fn failure(code: ErrorCode) -> Failure {
    Failure {
        code,
        retry_after_ms: None,
    }
}

fn main() -> ExitCode {
    let mut args = std::env::args_os().skip(1);
    let mode = args.next();
    match (mode.as_deref().and_then(|arg| arg.to_str()), args.next()) {
        (Some("--stdio"), None) => {}
        (mode, extra) => {
            eprintln!("Usage: rocketmq-tui-mcp --stdio");
            return if matches!(mode, Some("--help" | "-h")) && extra.is_none() {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(2)
            };
        }
    }

    match serve() {
        Ok(()) => ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("{message}");
            ExitCode::FAILURE
        }
    }
}

fn serve() -> Result<(), &'static str> {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default(env!("CARGO_PKG_NAME")))
        .map_err(|_| "Invalid runtime configuration")?
        .build()
        .map_err(|_| "Could not start runtime")?;

    let result = owner.block_on(async {
        let scope = owner.root_context().component("tui-mcp");
        let shutdown = scope.task_group().cancellation_token().child_token();
        let service = server::Adapter::new(scope)
            .serve_with_ct(rmcp::transport::stdio_pipes(), shutdown)
            .await
            .map_err(|_| "Could not initialize MCP stdio")?;
        service.waiting().await.map_err(|_| "MCP stdio service failed")?;
        Ok(())
    });
    // EOF ends the service. Drain all IPC readers and writers before dropping
    // the runtime, including when the host closed during initialization.
    let report = owner
        .shutdown_runtime_blocking()
        .map_err(|_| "Runtime shutdown failed")?;
    if !report.is_healthy() {
        return Err("Incomplete adapter shutdown");
    }
    result
}
