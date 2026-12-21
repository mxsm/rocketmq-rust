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

mod auth;
mod broker;
mod catalog;
mod cluster;
mod connection;
mod consumer;
mod context;
mod controller;
mod diagnose;
pub(crate) use diagnose::wait_for_stop;
mod plan;
pub use plan::{PlanCommands, PlanOffsetArgs};
mod inspect;
pub use inspect::{InspectArgs, InspectCommands};
pub(crate) mod snapshot;
pub use snapshot::SnapshotCommands;
mod export;
pub(crate) mod group_state;
mod ha;
mod lite;
mod message;
mod namesrv;
mod offset;
mod producer;
mod queue;
mod release_checkpoint;
mod stats;
pub(crate) mod task;
use task::StatusExt;
pub use task::TaskOutput;
pub use watch::{WatchCommands, WatchLagArgs};
mod topic;
mod update_preview;
mod watch;

pub(crate) use catalog::domain_commands;
pub(crate) use catalog::option_names;
use clap::Parser;
use clap::Subcommand;
pub(crate) use context::load_named_context;
pub use context::{ContextArgs, ContextCommands};
pub use diagnose::{DiagnoseCommands, LagArgs};
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_runtime::BlockingLane;
use std::pin::Pin;

/// A trait that defines the execution behavior for commands.
///
/// This trait is designed to be implemented by various command types
/// that require execution logic. The `execute` method provides the
/// functionality to execute a command with optional Admin credentials.
#[allow(async_fn_in_trait)]
pub trait CommandExecute {
    /// Executes the command.
    ///
    /// # Parameters
    /// - `credentials`: Optional credentials converted to a Client hook only inside the Admin Core
    ///   adapter.
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()>;
}

#[cfg(test)]
pub(crate) fn test_client_runtime() -> std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime> {
    static OWNER: std::sync::LazyLock<rocketmq_runtime::RuntimeOwner> = std::sync::LazyLock::new(|| {
        rocketmq_runtime::RuntimeOwner::plan(rocketmq_runtime::RuntimeConfig {
            thread_name: "rocketmq-admin-cli-test".to_string(),
            ..Default::default()
        })
        .expect("runtime configuration is valid")
        .build()
        .expect("admin CLI test runtime should start")
    });
    rocketmq_admin_core::client_adapter::ClientRuntime::try_new(
        OWNER.root_context().component("client"),
        rocketmq_admin_core::client_adapter::ClientRuntimeConfig::default(),
        rocketmq_admin_core::client_adapter::TelemetryHandle::noop(),
    )
    .expect("admin CLI test client runtime should be valid")
}

#[derive(Debug, Parser, Clone)]
pub struct CommonArgs {
    /// The name server address list
    #[arg(
        short = 'n',
        long = "namesrvAddr",
        required = false,
        default_value = None,
        help = "Name server address list, eg: '192.168.0.1:9876;192.168.0.2:9876'"
    )]
    pub namesrv_addr: Option<String>,

    /// Skip confirmation prompts (automatically answer 'yes')
    #[arg(
        short = 'y',
        long = "yes",
        help = "Skip confirmation prompts for dangerous operations"
    )]
    pub skip_confirm: bool,
}

#[derive(Subcommand)]
pub enum Commands {
    #[command(subcommand)]
    #[command(about = "Auth commands")]
    #[command(name = "auth")]
    Auth(auth::AuthCommands),

    #[command(subcommand)]
    #[command(about = "Broker commands")]
    #[command(name = "broker")]
    Broker(broker::BrokerCommands),

    #[command(subcommand)]
    #[command(about = "Cluster commands")]
    #[command(name = "cluster")]
    Cluster(cluster::ClusterCommands),

    #[command(subcommand)]
    #[command(about = "Connection commands")]
    #[command(name = "connection")]
    Connection(connection::ConnectionCommands),

    #[command(subcommand)]
    #[command(about = "Consumer commands")]
    #[command(name = "consumer")]
    Consumer(consumer::ConsumerCommands),

    #[command(subcommand)]
    #[command(about = "Controller commands")]
    #[command(name = "controller")]
    Controller(controller::ControllerCommands),

    #[command(subcommand)]
    #[command(about = "Export commands")]
    #[command(name = "export")]
    Export(export::ExportCommands),

    #[command(subcommand)]
    #[command(about = "HA commands")]
    #[command(name = "ha")]
    HA(ha::HACommands),

    #[command(subcommand)]
    #[command(about = "Lite commands")]
    #[command(name = "lite")]
    Lite(lite::LiteCommands),

    #[command(subcommand)]
    #[command(about = "Message commands")]
    #[command(name = "message")]
    Message(message::MessageCommands),

    #[command(subcommand)]
    #[command(about = "Name server commands")]
    #[command(name = "nameserver")]
    NameServer(namesrv::NameServerCommands),

    #[command(subcommand)]
    #[command(about = "Offset commands")]
    #[command(name = "offset")]
    Offset(offset::OffsetCommands),

    #[command(subcommand)]
    #[command(about = "Producer commands")]
    #[command(name = "producer")]
    Producer(producer::ProducerCommands),

    #[command(subcommand)]
    #[command(about = "Queue commands")]
    #[command(name = "queue")]
    Queue(queue::QueueCommands),

    #[command(subcommand)]
    #[command(about = "Authorized release checkpoint commands")]
    #[command(name = "release-checkpoint")]
    ReleaseCheckpoint(release_checkpoint::ReleaseCheckpointCommands),

    #[command(subcommand)]
    #[command(about = "Stats commands")]
    #[command(name = "stats")]
    Stats(stats::StatsCommands),

    #[command(subcommand)]
    #[command(about = "Topic commands")]
    Topic(topic::TopicCommands),

    /// Review an explicitly selected local environment
    #[command(subcommand)]
    Context(ContextCommands),

    /// Verify cluster identity and read access without sending probe messages
    Doctor(ContextArgs),

    /// Preview a supervised change without performing any remote writes
    #[command(subcommand)]
    Plan(PlanCommands),

    /// Inspect stored message metadata without saving payloads or triggering delivery
    #[command(subcommand)]
    Inspect(InspectCommands),

    /// Diagnose a problem using bounded, read-only observations
    #[command(subcommand)]
    Diagnose(DiagnoseCommands),

    /// Compare or replay redacted evidence offline. Never applies a change.
    #[command(subcommand)]
    Snapshot(SnapshotCommands),

    /// Watch a read-only observation over a fixed number of rounds
    #[command(subcommand)]
    Watch(WatchCommands),

    /// Search local help by command, alias or task in English or Chinese
    Find {
        #[arg(required = true, num_args = 1.., value_name = "TASK")]
        query: Vec<String>,
        #[command(flatten)]
        output: TaskOutput,
    },

    /// Inspect the effects of option names locally without executing a command
    Explain {
        domain: String,
        command: String,
        /// Comma-separated option names only, for example --flags=-g,-d
        #[arg(long, allow_hyphen_values = true, value_name = "NAMES")]
        flags: Option<String>,
        #[command(flatten)]
        output: TaskOutput,
    },

    #[command(about = "List domain commands and their effects")]
    Show(ClassificationTablePrint),
}

impl CommandExecute for Commands {
    async fn execute(
        &self,
        credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        match self {
            Commands::Auth(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Broker(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Cluster(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Connection(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Consumer(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Controller(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Export(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::HA(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Lite(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Message(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::NameServer(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Offset(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Producer(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Queue(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::ReleaseCheckpoint(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Stats(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Topic(value) => value.execute(credentials, client_runtime.clone()).await,
            Commands::Context(_)
            | Commands::Doctor(_)
            | Commands::Plan(_)
            | Commands::Inspect(_)
            | Commands::Diagnose(_)
            | Commands::Snapshot(_)
            | Commands::Watch(_)
            | Commands::Find { .. }
            | Commands::Explain { .. } => {
                let task = self
                    .task()
                    .ok_or_else(|| crate::errors::configuration_missing("admin task"))?;
                let options = task.options;
                let result = task.embedded(client_runtime.clone()).await;
                let status = result.write_embedded(&client_runtime, options).await?;
                status.error().map_or(Ok(()), Err)
            }
            Commands::Show(value) => value.execute(credentials, client_runtime.clone()).await,
        }
    }
}

pub(crate) type BlockingJob = Box<dyn FnOnce() -> CanonicalResult<()> + Send>;

pub(crate) enum Dispatch<'a> {
    Complete,
    Blocking(BlockingJob),
    File(Pin<Box<dyn Future<Output = CanonicalResult<()>> + Send + 'a>>),
    Task(task::Task),
    Remote(&'a Commands),
}

impl Commands {
    // Dispatch from parsed values, never from a command-name prefix or a risk label.
    pub(crate) fn dispatch(&self) -> CanonicalResult<Dispatch<'_>> {
        if let Some(task) = self.task() {
            return Ok(Dispatch::Task(task));
        }
        match self {
            Self::Show(_) => {
                catalog::print()?;
                Ok(Dispatch::Complete)
            }
            Self::Broker(broker::BrokerCommands::CleanExpiredCQ(command)) => {
                if command.try_local_preview()? {
                    Ok(Dispatch::Complete)
                } else {
                    Ok(Dispatch::Remote(self))
                }
            }
            Self::Message(message::MessageCommands::DecodeMessageId(command)) => {
                command.run_local()?;
                Ok(Dispatch::Complete)
            }
            Self::Message(message::MessageCommands::DumpCompactionLog(command)) => {
                let command = command.clone();
                Ok(Dispatch::Blocking(Box::new(move || command.run_local())))
            }
            Self::Export(export::ExportCommands::ExportMetadataInRocksDB(command)) => {
                let command = command.clone();
                Ok(Dispatch::Blocking(Box::new(move || command.run_local())))
            }
            Self::Export(export::ExportCommands::RocksDBConfigToJson(command)) => {
                Ok(command.local_job()?.map_or(Dispatch::Remote(self), Dispatch::Blocking))
            }
            Self::ReleaseCheckpoint(commands) => Ok(Dispatch::File(Box::pin(commands.run_local()))),
            Self::Topic(topic::TopicCommands::UpdateTopicList(command)) if command.is_dry_run() => {
                Ok(Dispatch::File(Box::pin(command.preview())))
            }
            _ => Ok(Dispatch::Remote(self)),
        }
    }
}

// Async embedders already have a runtime. Keep blocking local I/O off its workers.
pub(crate) async fn run_blocking(runtime: &ClientRuntime, job: BlockingJob) -> CanonicalResult<()> {
    runtime
        .service_context()
        .blocking(BlockingLane::StorageIo)
        .spawn_io("admin-cli-local-file", job)
        .await
        .map_err(crate::runtime_error)?
}

#[derive(Parser)]
pub struct ClassificationTablePrint;

impl CommandExecute for ClassificationTablePrint {
    async fn execute(
        &self,
        _credentials: Option<rocketmq_admin_core::core::security::AdminCredentials>,
        _client_runtime: std::sync::Arc<rocketmq_admin_core::client_adapter::ClientRuntime>,
    ) -> CanonicalResult<()> {
        catalog::print()
    }
}
