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
use std::path::{Path, PathBuf};

use clap::{Args, Subcommand};
use rocketmq_admin_core::diagnostics::Target;
use rocketmq_admin_core::named_context::NamedContext;

use super::task::{Data, Operation, Report, Status, TaskOutput};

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

pub(crate) fn load_named_context(name: &str, file: Option<&Path>) -> Result<NamedContext, &'static str> {
    let local = if file.is_none() && name == "lab" {
        crate::next::active_lab_file()?
    } else {
        None
    };
    NamedContext::load(name, file.or(local.as_deref())).map_err(|error| error.message())
}

impl ContextSelection {
    pub(super) fn load(&self) -> Result<Selected, &'static str> {
        let target = load_named_context(&self.context, self.context_file.as_deref())?;
        Ok(Selected {
            target,
            explicit: self.context_file.is_some(),
        })
    }
}

impl Selected {
    pub(super) fn diagnostics(&self) -> Target {
        Target::selected(&self.target, self.explicit, cfg!(feature = "tls"))
    }

    pub(super) fn show(self) -> Report {
        let mut report = Report::new(
            Operation::ContextShow,
            Status::Local,
            Data::Context(self.diagnostics().context()),
        );
        report.scope.context = Some(self.target.name().to_owned());
        report
    }
}
