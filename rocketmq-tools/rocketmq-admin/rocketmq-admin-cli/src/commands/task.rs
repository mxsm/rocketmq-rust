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

//! New task paths prepare owned evidence before selecting an output format.
//! Legacy domain commands keep their own execution and presentation contract.
use std::io::Write;
use std::sync::Arc;

use clap::{Args, ValueEnum};
use rocketmq_admin_core::read_client_adapter::ClientRuntime;
use rocketmq_error::{CliVerbosity, Result};

use super::SnapshotCommands;
use super::context::Selected;
use super::diagnose::{DiagnoseCommands, LagArgs, LagTask};
use super::inspect::{InspectArgs, InspectCommands, InspectTask};
use super::plan::{PlanCommands, PlanOffsetArgs, PlanTask};
use super::watch::{WatchCommands, WatchLagArgs, WatchTask};
use super::{Commands, ContextArgs, ContextCommands, catalog};
use crate::rocketmq_cli::{render_cli_error, write_local_output};

mod report;
mod table;
pub(crate) use report::*;
pub(super) use table::picker;

/// Presentation options for task commands only.
#[derive(Args, Default, Clone, Copy)]
pub struct TaskOutput {
    /// Render an English table or a single rocketmq.admin/v1 object.
    #[arg(long, value_enum, default_value = "table")]
    pub(super) output: Format,
    /// Explain the evidence and skipped checks in table mode.
    #[arg(long)]
    pub(super) why: bool,
}

#[derive(ValueEnum, Default, Clone, Copy, PartialEq)]
pub(super) enum Format {
    #[default]
    Table,
    Json,
    #[value(skip)]
    Ndjson,
}

pub(crate) struct Task {
    pub options: TaskOutput,
    operation: Operation,
    input: Input,
}

enum Input {
    Ready(Box<Report>),
    Context(ContextArgs),
    Lag(LagArgs),
    Inspect(InspectArgs),
    Plan(PlanOffsetArgs),
    Watch(WatchLagArgs),
    Snapshot(SnapshotCommands),
}

pub(crate) enum Prepared {
    Ready(Box<Report>),
    Remote(Box<RemoteTask>),
}

pub(crate) enum RemoteTask {
    Doctor(Selected),
    Lag(LagTask),
    Inspect(InspectTask),
    Plan(PlanTask),
    Watch(Arc<WatchTask>),
}

impl RemoteTask {
    pub async fn run(
        &self,
        runtime: Arc<ClientRuntime>,
        cancel: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> Report {
        match self {
            Self::Doctor(selected) => selected.doctor(runtime, cancel).await,
            Self::Plan(task) => task.run(runtime, cancel).await,
            Self::Inspect(task) => task.run(runtime, cancel).await,
            Self::Lag(task) => task.run(runtime, cancel).await,
            Self::Watch(task) => task.run(runtime, cancel).await,
        }
    }

    pub fn runtime_failed(&self, status: Status, stage: &'static str) -> Report {
        match self {
            Self::Doctor(selected) => selected.preflight(Setup::RuntimeFailed, status, stage),
            Self::Plan(_) => Report::failure(Operation::PlanOffset, status, stage),
            Self::Inspect(_) => Report::failure(Operation::InspectMessage, status, stage),
            Self::Lag(_) => Report::failure(Operation::DiagnoseLag, status, stage),
            Self::Watch(_) => Report::failure(Operation::WatchLag, status, stage),
        }
    }
}

impl Commands {
    pub(crate) fn task(&self) -> Option<Task> {
        let catalog = |operation, options, result: Result<Report>| Task {
            options,
            operation,
            input: Input::Ready(Box::new(result.unwrap_or_else(|error| {
                let status = if error.code() == rocketmq_error::CORE_ARGUMENT_INVALID.code() {
                    Status::Invalid
                } else {
                    Status::Failed
                };
                Report::failure(operation, status, "catalog")
            }))),
        };
        Some(match self {
            Self::Find { query, output } => catalog(Operation::Find, *output, catalog::find(query)),
            Self::Explain {
                domain,
                command,
                flags,
                output,
            } => catalog(
                Operation::Explain,
                *output,
                catalog::explain(domain, command, flags.as_deref()),
            ),
            Self::Context(ContextCommands::Show(args)) => Task {
                options: args.output,
                operation: Operation::ContextShow,
                input: Input::Context(args.clone()),
            },
            Self::Doctor(args) => Task {
                options: args.output,
                operation: Operation::Doctor,
                input: Input::Context(args.clone()),
            },
            Self::Snapshot(args) => {
                let (operation, options) = args.options();
                Task {
                    operation,
                    options,
                    input: Input::Snapshot(args.clone()),
                }
            }
            Self::Plan(PlanCommands::Offset(args)) => Task {
                options: args.context.output,
                operation: Operation::PlanOffset,
                input: Input::Plan(args.clone()),
            },
            Self::Inspect(InspectCommands::Message(args)) => Task {
                options: args.context.output,
                operation: Operation::InspectMessage,
                input: Input::Inspect(args.clone()),
            },
            Self::Diagnose(DiagnoseCommands::Lag(args)) => Task {
                options: args.context.output,
                operation: Operation::DiagnoseLag,
                input: Input::Lag(args.clone()),
            },
            Self::Watch(WatchCommands::Lag(args)) => Task {
                options: args.options(),
                operation: Operation::WatchLag,
                input: Input::Watch(args.clone()),
            },
            _ => return None,
        })
    }
}

impl Task {
    pub fn conflicting_options(mut self) -> Self {
        self.input = Input::Ready(Box::new(Report::failure(self.operation, Status::Invalid, "options")));
        self
    }

    pub fn prepare(self) -> Prepared {
        let selected = match self.input {
            Input::Ready(report) => return Prepared::Ready(report),
            Input::Snapshot(args) => return Prepared::Ready(Box::new(args.run())),
            Input::Context(ref args) => args.selection.load(),
            Input::Plan(ref args) => args.context.selection.load(),
            Input::Inspect(ref args) => args.context.selection.load(),
            Input::Lag(ref args) => args.context.selection.load(),
            Input::Watch(ref args) => args.context.load(),
        };
        let report = match selected {
            Ok(selected) => {
                let remote = match self.input {
                    Input::Plan(args) => match PlanTask::prepare(selected, args) {
                        Ok(task) => Some(RemoteTask::Plan(task)),
                        Err((status, stage)) => {
                            return Prepared::Ready(Box::new(Report::failure(self.operation, status, stage)));
                        }
                    },
                    Input::Lag(lag) => match LagTask::prepare(selected, lag) {
                        Ok(task) => Some(RemoteTask::Lag(task)),
                        Err((status, stage)) => {
                            return Prepared::Ready(Box::new(Report::failure(self.operation, status, stage)));
                        }
                    },
                    Input::Inspect(args) => InspectTask::prepare(selected, args).map(RemoteTask::Inspect),
                    Input::Watch(args) => WatchTask::prepare(selected, args).map(RemoteTask::Watch),
                    Input::Context(_) if matches!(self.operation, Operation::Doctor) => {
                        Some(RemoteTask::Doctor(selected))
                    }
                    Input::Context(_) => return Prepared::Ready(Box::new(selected.show())),
                    Input::Ready(report) => return Prepared::Ready(report),
                    Input::Snapshot(args) => return Prepared::Ready(Box::new(args.run())),
                };
                if let Some(task) = remote {
                    return Prepared::Remote(Box::new(task));
                }
                Report::failure(self.operation, Status::Invalid, "options")
            }
            Err(hint) => {
                let mut invalid = Report::failure(self.operation, Status::Invalid, "context");
                invalid.hint = Some(hint);
                invalid
            }
        };
        Prepared::Ready(Box::new(report))
    }

    // The embedding application owns the runtime and any process signal handlers.
    pub async fn embedded(self, runtime: Arc<ClientRuntime>) -> Report {
        let operation = self.operation;
        let prepared = match self.input {
            Input::Ready(report) => return *report,
            Input::Context(_)
            | Input::Plan(_)
            | Input::Inspect(_)
            | Input::Lag(_)
            | Input::Watch(_)
            | Input::Snapshot(_) => {
                runtime
                    .service_context()
                    .storage_io()
                    .spawn_io("admin-context-file", move || self.prepare())
                    .await
            }
        };
        match prepared {
            Ok(Prepared::Ready(report)) => *report,
            Ok(Prepared::Remote(task)) => {
                let cancel = runtime.service_context().task_group().cancellation_token();
                task.run(runtime, cancel.cancelled_owned()).await
            }
            Err(_) => Report::failure(operation, Status::Failed, "runtime"),
        }
    }
}

impl Report {
    pub(super) fn write(&self, options: TaskOutput) -> Result<()> {
        if self.output_closed {
            return Err(crate::errors::io_failed_by(
                "write_admin_cli_output",
                std::io::Error::from(std::io::ErrorKind::BrokenPipe),
            ));
        }
        match options.output {
            Format::Json => write_local_output(&self.json()?),
            Format::Ndjson => write_local_output(&self.summary_json()?),
            Format::Table => {
                if let Some(hint) = self.hint {
                    let _ = writeln!(std::io::stderr().lock(), "Context configuration. {hint}");
                }
                let table = table::render(self, options.why);
                if !table.is_empty() {
                    write_local_output(table.as_bytes())?;
                }
                Ok(())
            }
        }
    }

    // The process caller has already left its runtime before finish(). An
    // embedded watch still needs the host's blocking lane for its final write.
    pub(super) async fn write_embedded(self, runtime: &ClientRuntime, options: TaskOutput) -> Result<Status> {
        if matches!(
            self.operation,
            Operation::WatchLag | Operation::InspectMessage | Operation::PlanOffset
        ) {
            runtime
                .service_context()
                .storage_io()
                .spawn_io("admin-task-terminal", move || {
                    self.write(options)?;
                    Ok(self.status)
                })
                .await
                .map_err(crate::runtime_error)?
        } else {
            self.write(options)?;
            Ok(self.status)
        }
    }

    pub(crate) async fn finish_embedded(
        self,
        runtime: &ClientRuntime,
        options: TaskOutput,
        verbosity: CliVerbosity,
    ) -> i32 {
        if !matches!(
            self.operation,
            Operation::WatchLag | Operation::InspectMessage | Operation::PlanOffset
        ) {
            return self.finish(options, verbosity);
        }
        match runtime
            .service_context()
            .storage_io()
            .spawn_io("admin-task-terminal", move || self.finish(options, verbosity))
            .await
        {
            Ok(exit) => exit,
            Err(error) => render_cli_error(&crate::runtime_error(error), verbosity),
        }
    }

    pub fn finish(self, options: TaskOutput, verbosity: CliVerbosity) -> i32 {
        if let Err(error) = self.write(options) {
            return render_cli_error(&error, verbosity);
        }
        // The plan table already reports the exact stopping condition.
        if options.output == Format::Table
            && !matches!(self.operation, Operation::PlanOffset)
            && let Some(error) = self.status.error()
        {
            render_cli_error(&error, verbosity);
        }
        self.status.exit()
    }
}
