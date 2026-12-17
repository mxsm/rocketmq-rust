// Copyright 2023 The RocketMQ Rust Authors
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

// The facade intentionally awaits the complete admin -> client -> transport call graph. Keep a
// bounded compiler query budget above rustc's default as those typed async layers evolve.
#![recursion_limit = "256"]

mod action;
mod admin_facade;
#[cfg(any(test, feature = "agent-control"))]
mod agent;
mod commands;
mod errors;
mod event;
mod inspection;
mod monitoring;
mod motion;
mod progress;
mod result_view;
mod rocketmq_tui_app;
mod startup;
mod state;
mod terminal;
#[cfg(test)]
mod test_support;
mod text;
mod text_input;
mod ui;
mod view_model;

use crate::admin_facade::TuiAdminFacade;
use crate::rocketmq_tui_app::RocketmqTuiApp;

use anyhow::Context;
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::client_adapter::ClientRuntimeConfig;
use rocketmq_admin_core::client_adapter::TelemetryHandle;
use rocketmq_runtime::RuntimeConfig;
use rocketmq_runtime::RuntimeOwner;

/// Stack size of the runtime threads, which are the ones that poll admin commands.
///
/// A command awaits the complete admin, client, and transport call graph. An
/// unoptimized Windows build needs about 1.3 MiB of stack for it, which is more than
/// the 1 MiB that platform gives the main thread. The main thread therefore only draws
/// the interface and reads input, and the runtime threads get the budget the admin CLI
/// gives the same call graph.
const RUNTIME_THREAD_STACK_SIZE: usize = 16 * 1024 * 1024;

fn main() -> anyhow::Result<()> {
    let Some(startup) = startup::Startup::load(std::env::args_os().skip(1))? else {
        println!("{}", startup::USAGE);
        return Ok(());
    };
    let owner = RuntimeOwner::plan(admin_tui_runtime_config())
        .expect("admin TUI runtime profile is internally valid")
        .build()
        .context("failed to build rocketmq-admin-tui runtime")?;
    let client_runtime = ClientRuntime::try_new(
        owner.root_context().component("rocketmq-admin-client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .context("failed to initialize rocketmq-admin-tui client runtime")?;
    let run_result = owner.block_on(async {
        #[cfg(feature = "agent-control")]
        let (alias, proposal_trial) = (startup.agent_session().map(str::to_owned), startup.proposal_trial());
        let run_result = match startup.connect(client_runtime.clone()).await {
            Ok(facade) => {
                #[cfg(not(feature = "agent-control"))]
                let ui = run(facade);
                #[cfg(feature = "agent-control")]
                let context = facade.context_name().map(str::to_owned);
                #[cfg(feature = "agent-control")]
                let ui = agent::transport::with_session(
                    alias.as_deref(),
                    context.as_deref(),
                    proposal_trial,
                    client_runtime.service_context(),
                    |session| run(facade, session),
                );
                ui.await
            }
            Err(error) => Err(error.into()),
        };
        let report = client_runtime.shutdown().await;
        if !report.is_healthy() {
            tracing::warn!(
                report = %report.to_json(),
                "rocketmq-admin-tui client runtime shutdown report is unhealthy"
            );
        }
        run_result
    });
    let shutdown_result = owner
        .shutdown_runtime_blocking()
        .context("failed to shutdown rocketmq-admin-tui runtime");

    match (run_result, shutdown_result) {
        (Err(error), _) => Err(error),
        (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(report)) => {
            if !report.is_healthy() {
                tracing::warn!(
                    report = %report.to_json(),
                    "rocketmq-admin-tui runtime shutdown report is unhealthy"
                );
            }
            Ok(())
        }
    }
}

fn admin_tui_runtime_config() -> RuntimeConfig {
    let mut config = RuntimeConfig::server_default("rocketmq-admin-tui");
    config.thread_stack_size = Some(RUNTIME_THREAD_STACK_SIZE);
    config
}

async fn run(
    facade: TuiAdminFacade,
    #[cfg(feature = "agent-control")] session: Option<agent::transport::Window>,
) -> anyhow::Result<()> {
    let terminal = terminal::enter()?;
    let local = tokio::task::LocalSet::new();
    let app = RocketmqTuiApp::with_admin_facade(facade);
    #[cfg(feature = "agent-control")]
    let app = app.with_agent(session);
    let result = local.run_until(app.run(terminal)).await;
    terminal::leave()?;
    result
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::client_adapter::AdminBuilder;

    use crate::admin_facade::test_client_runtime;
    use crate::admin_facade::TuiAdminFacade;

    #[test]
    fn admin_facade_builds_core_admin_builder() {
        let facade = TuiAdminFacade::with_namesrv_addr(test_client_runtime(), "127.0.0.1:9876");

        assert_eq!(facade.namesrv_addr(), Some("127.0.0.1:9876"));

        let _builder: AdminBuilder = facade.admin_builder();
    }
}
