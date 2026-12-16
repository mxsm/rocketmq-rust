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

//! CLI selection and presentation for shared admin contexts.
use std::path::PathBuf;

use clap::{Args, Subcommand};
use rocketmq_admin_core::named_context::NamedContext;

use super::task::{ContextReport, Data, Operation, Report, Status, TaskOutput};

mod doctor;

#[derive(Subcommand)]
pub enum ContextCommands {
    /// Show expected identity and credential reference status without connecting
    Show(ContextArgs),
}

#[derive(Clone, Args)]
pub struct ContextArgs {
    #[command(flatten)]
    pub(super) selection: ContextSelection,

    #[command(flatten)]
    pub(super) output: TaskOutput,
}

#[derive(Clone, Args)]
pub(super) struct ContextSelection {
    /// Exact context name. Explicit addresses cannot be combined with a context.
    #[arg(long, value_name = "NAME")]
    context: String,

    /// Absolute path to a private context file (default .config/rocketmq/contexts.toml under your profile)
    #[arg(long, value_name = "PATH")]
    context_file: Option<PathBuf>,
}

pub(crate) struct Selected {
    pub(super) target: NamedContext,
    explicit: bool,
}

impl ContextSelection {
    pub(super) fn load(&self) -> Result<Selected, &'static str> {
        let target =
            NamedContext::load(&self.context, self.context_file.as_deref()).map_err(|error| error.message())?;
        Ok(Selected {
            target,
            explicit: self.context_file.is_some(),
        })
    }
}

impl Selected {
    fn context(&self) -> ContextReport {
        let request = self.target.request();
        let display_source = if self.explicit {
            "Explicit --context-file (path hidden)"
        } else if cfg!(windows) {
            r"%USERPROFILE%\.config\rocketmq\contexts.toml"
        } else {
            "~/.config/rocketmq/contexts.toml"
        };
        ContextReport {
            source: if self.explicit { "explicit" } else { "profile" },
            display_source,
            expected_cluster: request.cluster().to_owned(),
            nameserver: request.nameserver().to_owned(),
            route_topic: request.topic().to_owned(),
            expected_masters: request.masters().map(str::to_owned).collect(),
            tls: if self.target.requires_tls() {
                "required"
            } else {
                "disabled"
            },
            environment_references_configured: self.target.has_references(),
            request_limit: request.request_limit(),
        }
    }

    pub(super) fn show(self) -> Report {
        let mut report = Report::new(Operation::ContextShow, Status::Local, Data::Context(self.context()));
        report.scope.context = Some(self.target.name().to_owned());
        report
    }
}
