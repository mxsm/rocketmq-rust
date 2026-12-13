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

use super::context::Selected;
use super::diagnose::{DiagnoseCommands, LagArgs, LagTask};
use super::{Commands, ContextArgs, ContextCommands, catalog};
use crate::rocketmq_cli::{render_cli_error, write_local_output};

mod report;
mod table;
pub(crate) use report::*;

/// Presentation options for task commands only.
#[derive(Args, Default, Clone, Copy)]
pub struct TaskOutput {
    /// Render an English table or a single rocketmq.admin/v1 object.
    #[arg(long, value_enum, default_value = "table")]
    output: Format,
    /// Explain the evidence and skipped checks in table mode.
    #[arg(long)]
    why: bool,
}

#[derive(ValueEnum, Default, Clone, Copy, PartialEq)]
enum Format {
    #[default]
    Table,
    Json,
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
}

pub(crate) enum Prepared {
    Ready(Box<Report>),
    Remote(Box<RemoteTask>),
}

pub(crate) enum RemoteTask {
    Doctor(Selected),
    Lag(LagTask),
}

impl RemoteTask {
    pub async fn run(&self, runtime: Arc<ClientRuntime>, cancel: impl std::future::Future<Output = ()>) -> Report {
        match self {
            Self::Doctor(selected) => selected.doctor(runtime, cancel).await,
            Self::Lag(task) => task.run(runtime, cancel).await,
        }
    }

    pub fn runtime_failed(&self, status: Status, stage: &'static str) -> Report {
        match self {
            Self::Doctor(selected) => selected.preflight(Setup::RuntimeFailed, status, stage),
            Self::Lag(_) => Report::failure(Operation::DiagnoseLag, status, stage),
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
            Self::Diagnose(DiagnoseCommands::Lag(args)) => Task {
                options: args.context.output,
                operation: Operation::DiagnoseLag,
                input: Input::Lag(args.clone()),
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
        let (args, lag) = match self.input {
            Input::Ready(result) => return Prepared::Ready(result),
            Input::Context(args) => (args, None),
            Input::Lag(args) => (args.context.clone(), Some(args)),
        };
        let report = match args.load() {
            Ok(selected) => {
                if let Some(lag) = lag {
                    match LagTask::prepare(selected, lag) {
                        Some(task) => return Prepared::Remote(Box::new(RemoteTask::Lag(task))),
                        None => Report::failure(self.operation, Status::Invalid, "options"),
                    }
                } else if matches!(self.operation, Operation::Doctor) {
                    return Prepared::Remote(Box::new(RemoteTask::Doctor(selected)));
                } else {
                    selected.show()
                }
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
            Input::Context(_) | Input::Lag(_) => {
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
                task.run(runtime, cancel.cancelled()).await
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

    pub fn finish(&self, options: TaskOutput, verbosity: CliVerbosity) -> i32 {
        if let Err(error) = self.write(options) {
            return render_cli_error(&error, verbosity);
        }
        if options.output == Format::Table
            && let Some(error) = self.status.error()
        {
            render_cli_error(&error, verbosity);
        }
        self.status.exit()
    }
}
