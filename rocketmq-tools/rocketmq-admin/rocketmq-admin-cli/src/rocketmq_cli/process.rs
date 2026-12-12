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

use std::future::Future;
use std::sync::Arc;

use super::RocketMQCli;
use super::execute_remote;
use crate::commands::Dispatch;
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::client_adapter::ClientRuntimeConfig;
use rocketmq_admin_core::client_adapter::TelemetryHandle;
use rocketmq_error::{Error as CanonicalError, ErrorContext, Result as CanonicalResult, fields};
use rocketmq_model::common::mq_version::CURRENT_VERSION;
use rocketmq_protocol::protocol::remoting_command_facade::initialize_remoting_defaults;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;

impl RocketMQCli {
    /// Executes a parsed invocation on the CLI's top-level blocking thread.
    ///
    /// Pure commands and synchronous file operations finish on this thread.
    /// Async file operations need the runtime owner but no remoting client.
    ///
    /// # Errors
    /// Returns failures from initial dispatch (including local validation), remoting
    /// configuration, or runtime setup and shutdown. Errors from dispatched jobs
    /// are rendered and returned as CLI exit codes.
    ///
    /// # Panics
    /// Calling from inside another async runtime can panic. Use [`Self::handle`] there.
    pub fn run(&self, config: RuntimeConfig) -> CanonicalResult<i32> {
        let result = match self.dispatch()? {
            Dispatch::Complete => return Ok(0),
            Dispatch::Blocking(job) => job(),
            Dispatch::File(file) => with_owner(config, |owner| owner.block_on(file))?,
            Dispatch::Doctor(args) => {
                let selected = args.load()?;
                with_client(config, |runtime| selected.doctor(runtime))?
            }
            Dispatch::Remote(commands) => with_client(config, |runtime| execute_remote(commands, runtime))?,
        };
        Ok(self.exit_code(result))
    }
}

fn with_client<F>(
    config: RuntimeConfig,
    execute: impl FnOnce(Arc<ClientRuntime>) -> F,
) -> CanonicalResult<CanonicalResult<()>>
where
    F: Future<Output = CanonicalResult<()>>,
{
    initialize_remoting_defaults(CURRENT_VERSION as i32).map_err(|error| {
        CanonicalError::caused_by(&rocketmq_error::CORE_CONFIGURATION_PARSE_FAILED, error).with_context(
            ErrorContext::new()
                .with_text(fields::KEY, "remoting.command.defaults")
                .with_secret_presence(fields::REASON_PRESENT),
        )
    })?;
    with_owner(config, |owner| {
        let client_runtime = ClientRuntime::try_new(
            owner.root_context().component("rocketmq-admin-client"),
            ClientRuntimeConfig::default(),
            TelemetryHandle::noop(),
        )
        .map_err(|error| error.into_error())?;
        let result = owner.block_on(execute(client_runtime.clone()));
        let client_report = owner.block_on(client_runtime.shutdown());
        if !client_report.is_healthy() {
            tracing::warn!(report = %client_report.to_json(), "rocketmq-admin client runtime shutdown report is unhealthy");
        }
        result
    })
}

fn with_owner<T>(config: RuntimeConfig, execute: impl FnOnce(&RuntimeOwner) -> T) -> CanonicalResult<T> {
    let owner = RuntimeOwner::plan(config)
        .map_err(|source| crate::errors::internal_failed_by("plan_admin_cli_runtime", source))?
        .build()
        .map_err(|source| crate::errors::internal_failed_by("build_admin_cli_runtime", source))?;
    let result = execute(&owner);
    let report = owner
        .shutdown_runtime_blocking()
        .map_err(|source| crate::errors::internal_failed_by("shutdown_admin_cli_runtime", source))?;
    if !report.is_healthy() {
        tracing::warn!(report = %report.to_json(), "rocketmq-admin-cli runtime shutdown report is unhealthy");
    }
    Ok(result)
}
