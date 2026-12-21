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

//! CLI options and acknowledged output for a finite lag watch.
mod output;

use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Subcommand, ValueEnum};
pub(crate) use rocketmq_admin_core::diagnostics::{SampleStatus, WatchOutput};
use rocketmq_admin_core::diagnostics::{Target, Task};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;

use super::context::{ContextSelection, Selected};
use super::diagnose::parse_interval;
use super::task::{Format, Operation, Report, TaskOutput};

#[derive(Subcommand)]
pub enum WatchCommands {
    /// Monitor one group and business topic using a finite series of read-only samples.
    Lag(WatchLagArgs),
}

#[derive(Args, Clone)]
pub struct WatchLagArgs {
    #[command(flatten)]
    pub(super) context: ContextSelection,
    /// One consumer group.
    #[arg(long)]
    group: String,
    /// One business topic, independent of the doctor route topic.
    #[arg(long)]
    topic: String,
    /// Number of planned rounds (2 to 60). Missed slots are not retried.
    #[arg(long, default_value = "6", value_parser = clap::value_parser!(u8).range(2..=60))]
    rounds: u8,
    /// Start-to-start spacing (1s to 60s). The last start plus 8s must fit in 600s.
    #[arg(long, default_value = "10s", value_parser = parse_interval)]
    interval: Duration,
    /// Show a table, one JSON document or flushed NDJSON rounds and one summary.
    #[arg(long, value_enum, default_value = "table")]
    output: WatchFormat,
    /// Show per-round timing, coverage and comparison gaps in the table.
    #[arg(long)]
    why: bool,
}

#[derive(Clone, Copy, ValueEnum, PartialEq)]
enum WatchFormat {
    Table,
    Json,
    Ndjson,
}

impl WatchLagArgs {
    pub(super) fn options(&self) -> TaskOutput {
        let output = match self.output {
            WatchFormat::Table => Format::Table,
            WatchFormat::Json => Format::Json,
            WatchFormat::Ndjson => Format::Ndjson,
        };
        TaskOutput { output, why: self.why }
    }
}

pub(crate) struct WatchTask {
    target: Target,
    task: Task,
    stream: bool,
}

impl WatchTask {
    pub(super) fn prepare(selected: Selected, args: WatchLagArgs) -> Option<Arc<Self>> {
        let task = Task::watch_lag(
            selected.target.request().cluster(),
            &args.group,
            &args.topic,
            usize::from(args.rounds),
            args.interval,
        )
        .ok()?;
        Some(Arc::new(Self {
            target: selected.diagnostics(),
            task,
            stream: args.output == WatchFormat::Ndjson,
        }))
    }

    pub(super) async fn run(&self, runtime: Arc<ClientRuntime>, cancel: impl Future<Output = ()>) -> Report {
        let output = output::Stream {
            runtime: runtime.clone(),
            enabled: self.stream,
        };
        let report = self
            .target
            .run_observed(runtime, self.task.clone(), cancel, output)
            .await;
        Report::diagnostic(Operation::WatchLag, report)
    }
}
