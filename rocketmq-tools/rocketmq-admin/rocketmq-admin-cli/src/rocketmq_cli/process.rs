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
use crate::commands::task::{Prepared, Status};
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
    /// Legacy commands can return dispatch, remoting or runtime setup and shutdown
    /// errors. Task commands include these failures in the rendered result and
    /// return the corresponding exit code after teardown.
    ///
    /// # Panics
    /// Calling from inside another async runtime can panic. Use [`Self::handle`] there.
    pub fn run(&self, config: RuntimeConfig) -> CanonicalResult<i32> {
        let result = match self.dispatch()? {
            Dispatch::Complete => return Ok(0),
            Dispatch::Blocking(job) => job(),
            Dispatch::File(file) => with_owner(config, |owner| owner.block_on(file))?.legacy()?,
            Dispatch::Task(task) => {
                let options = task.options;
                let report = match task.prepare() {
                    Prepared::Ready(report) => *report,
                    Prepared::Remote(remote) => {
                        match with_client(config, None, |runtime| remote.run(runtime, interrupt())) {
                            Ok(mut run) => {
                                if !run.shutdown.unwrap_or(false) {
                                    run.value.shutdown_failed();
                                }
                                run.value
                            }
                            Err(error) if error.code() == rocketmq_error::CORE_CONFIGURATION_PARSE_FAILED.code() => {
                                remote.runtime_failed(Status::Invalid, "remoting")
                            }
                            Err(_) => remote.runtime_failed(Status::Failed, "runtime"),
                        }
                    }
                };
                return Ok(report.finish(options, self.verbosity()));
            }
            Dispatch::Remote(commands) => with_client(config, self.namesrv_addr.clone(), |runtime| {
                execute_remote(commands, runtime)
            })?
            .legacy()?,
        };
        Ok(self.exit_code(result))
    }
}

// Register the interrupt listener only for an owned remote task. The embedded
// handle instead observes cancellation from its caller's task group.
pub(crate) async fn interrupt() {
    if tokio::signal::ctrl_c().await.is_err() {
        std::future::pending::<()>().await;
    }
}

// Preserve the observation through teardown. Legacy commands propagate owner
// errors as before, while tasks can report a shutdown failure in the same object.
struct Run<T> {
    value: T,
    shutdown: CanonicalResult<bool>,
}

impl<T> Run<T> {
    fn legacy(self) -> CanonicalResult<T> {
        self.shutdown?;
        Ok(self.value)
    }
}

/// Run local storage work on the CLI owner without remoting defaults,
/// a client runtime, credential lookup or a live admin session.
pub(crate) fn with_local_runtime<F, T>(
    config: RuntimeConfig,
    execute: impl FnOnce(rocketmq_runtime::ChildServiceContext) -> F,
) -> CanonicalResult<T>
where
    F: Future<Output = T>,
{
    let run = with_owner(config, |owner| {
        owner.block_on(execute(owner.root_context().component("rocketmq-admin-local")))
    })?;
    if !run.shutdown? {
        return Err(CanonicalError::new(&rocketmq_error::CORE_SERVICE_FAILED));
    }
    Ok(run.value)
}

/// Run one preview read on the same owned runtime as the existing task paths.
/// A result is usable only after both the client and the owner shut down cleanly.
pub(crate) fn with_preview_client<F, T>(
    config: RuntimeConfig,
    execute: impl FnOnce(Arc<ClientRuntime>) -> F,
) -> CanonicalResult<T>
where
    F: Future<Output = T>,
{
    let run = with_client(config, None, execute)?;
    if !run.shutdown? {
        return Err(CanonicalError::new(&rocketmq_error::CORE_SERVICE_FAILED));
    }
    Ok(run.value)
}

/// A confirmed mutation can have durable effects before teardown fails.
/// Keep the evidence and let the caller report a nonzero exit alongside it.
pub(crate) fn with_change_client<F, T>(
    config: RuntimeConfig,
    execute: impl FnOnce(Arc<ClientRuntime>) -> F,
) -> CanonicalResult<(T, bool)>
where
    F: Future<Output = T>,
{
    let run = with_client(config, None, execute)?;
    Ok((run.value, run.shutdown.unwrap_or(false)))
}

fn with_client<F, T>(
    config: RuntimeConfig,
    default_namesrv_addr: Option<String>,
    execute: impl FnOnce(Arc<ClientRuntime>) -> F,
) -> CanonicalResult<Run<T>>
where
    F: Future<Output = T>,
{
    initialize_remoting_defaults(CURRENT_VERSION as i32).map_err(|error| {
        CanonicalError::caused_by(&rocketmq_error::CORE_CONFIGURATION_PARSE_FAILED, error).with_context(
            ErrorContext::new()
                .with_text(fields::KEY, "remoting.command.defaults")
                .with_secret_presence(fields::REASON_PRESENT),
        )
    })?;
    // Shell completion has a shorter teardown budget than interactive commands.
    let shutdown_timeout = config.shutdown_timeout;
    let run = with_owner(config, |owner| -> CanonicalResult<_> {
        let client_runtime = ClientRuntime::try_new(
            owner.root_context().component("rocketmq-admin-client"),
            ClientRuntimeConfig {
                default_namesrv_addr,
                shutdown_timeout,
                ..ClientRuntimeConfig::default()
            },
            TelemetryHandle::noop(),
        )
        .map_err(|error| error.into_error())?;
        let result = owner.block_on(execute(client_runtime.clone()));
        let client_report = owner.block_on(client_runtime.shutdown());
        if !client_report.is_healthy() {
            tracing::warn!(report = %client_report.to_json(), "rocketmq-admin client runtime shutdown report is unhealthy");
        }
        Ok((result, client_report.is_healthy()))
    })?;
    let (value, client_healthy) = run.value?;
    Ok(Run {
        value,
        shutdown: run.shutdown.map(|owner_healthy| owner_healthy && client_healthy),
    })
}

fn with_owner<T>(config: RuntimeConfig, execute: impl FnOnce(&RuntimeOwner) -> T) -> CanonicalResult<Run<T>> {
    let owner = RuntimeOwner::plan(config)
        .map_err(|source| crate::errors::internal_failed_by("plan_admin_cli_runtime", source))?
        .build()
        .map_err(|source| crate::errors::internal_failed_by("build_admin_cli_runtime", source))?;
    let value = execute(&owner);
    let shutdown = owner
        .shutdown_runtime_blocking()
        .map_err(|source| crate::errors::internal_failed_by("shutdown_admin_cli_runtime", source))
        .map(|report| {
            if !report.is_healthy() {
                tracing::warn!(report = %report.to_json(), "rocketmq-admin-cli runtime shutdown report is unhealthy");
            }
            report.is_healthy()
        });
    Ok(Run { value, shutdown })
}
