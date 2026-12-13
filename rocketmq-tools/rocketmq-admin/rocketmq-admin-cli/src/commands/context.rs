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

//! Explicit contexts are isolated from legacy CLI defaults and credentials.
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;

use clap::{Args, Subcommand};
use rocketmq_admin_core::read_client_adapter::DoctorRequest;
use serde::Deserialize;

use super::task::{ContextReport, Data, Operation, Report, Status, TaskOutput};
use crate::private_file;

mod doctor;

const FILE_LIMIT: usize = 64 * 1024;
const MAX_CONTEXTS: usize = 32;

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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    contexts: BTreeMap<String, Definition>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Definition {
    expected_cluster: String,
    nameserver: String,
    expected_masters: BTreeMap<String, String>,
    route_topic: String,
    tls: TlsPolicy,
    credentials: Option<References>,
}

#[derive(Deserialize, Clone, Copy, PartialEq)]
#[serde(rename_all = "lowercase")]
enum TlsPolicy {
    Required,
    Disabled,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct References {
    access_key_env: String,
    secret_key_env: String,
    security_token_env: Option<String>,
}

impl References {
    fn valid(&self) -> bool {
        let mut seen = BTreeSet::new();
        [self.access_key_env.as_str(), self.secret_key_env.as_str()]
            .into_iter()
            .chain(self.security_token_env.as_deref())
            .all(|name| {
                let mut bytes = name.bytes();
                name.len() <= 128
                    && matches!(bytes.next(), Some(b'A'..=b'Z' | b'_'))
                    && bytes.all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'_')
                    && seen.insert(name)
            })
    }
}

pub(crate) struct Selected {
    pub(super) name: String,
    source: &'static str,
    explicit: bool,
    pub(super) request: DoctorRequest,
    tls: TlsPolicy,
    credentials: Option<References>,
}

impl ContextSelection {
    // Never retain path-bearing I/O errors or the TOML parser's source text.
    pub(super) fn load(&self) -> Result<Selected, &'static str> {
        let (path, source) = if let Some(path) = &self.context_file {
            (path.clone(), "Explicit --context-file (path hidden)")
        } else {
            let (variable, label) = if cfg!(windows) {
                ("USERPROFILE", r"%USERPROFILE%\.config\rocketmq\contexts.toml")
            } else {
                ("HOME", "~/.config/rocketmq/contexts.toml")
            };
            let home = std::env::var_os(variable).ok_or("No user profile. Supply --context-file.")?;
            (PathBuf::from(home).join(".config/rocketmq/contexts.toml"), label)
        };
        let text = private_file::read(&path, FILE_LIMIT)
            .map_err(|_| "Check the file path, owner-only permissions, regular file type and 64 KiB limit.")?;
        let config: Config = toml::from_str(&text)
            .map_err(|_| "Check contexts.toml for invalid fields, duplicate names or incomplete references.")?;
        if config.contexts.is_empty() || config.contexts.len() > MAX_CONTEXTS {
            return Err("Define between 1 and 32 contexts.");
        }
        let mut selected = None;
        let mut names = BTreeSet::new();
        for (name, definition) in config.contexts {
            if !matches!(name.as_bytes().first(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9'))
                || name.len() > 64
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                || !names.insert(name.to_ascii_lowercase())
            {
                return Err("Check for invalid or ambiguous context names.");
            }
            if definition.credentials.as_ref().is_some_and(|refs| !refs.valid()) {
                return Err("Use distinct uppercase environment variable names for credential references.");
            }
            let request = DoctorRequest::try_new(
                definition.nameserver,
                definition.expected_cluster,
                definition.route_topic,
                definition.expected_masters,
            )
            .map_err(|_| "Check the expected cluster, route topic, NameServer and 1 to 64 unique master endpoints.")?;
            if name == self.context {
                selected = Some(Selected {
                    name,
                    source,
                    explicit: self.context_file.is_some(),
                    request,
                    tls: definition.tls,
                    credentials: definition.credentials,
                });
            }
        }
        selected.ok_or("Unknown context. Check its exact name in contexts.toml.")
    }
}

impl Selected {
    pub(super) fn references_env(&self, name: &str) -> bool {
        self.credentials.as_ref().is_some_and(|creds| {
            creds.access_key_env == name
                || creds.secret_key_env == name
                || creds.security_token_env.as_deref() == Some(name)
        })
    }

    fn context(&self) -> ContextReport {
        ContextReport {
            source: if self.explicit { "explicit" } else { "profile" },
            display_source: self.source,
            expected_cluster: self.request.cluster().to_owned(),
            nameserver: self.request.nameserver().to_owned(),
            route_topic: self.request.topic().to_owned(),
            expected_masters: self.request.masters().map(str::to_owned).collect(),
            tls: match self.tls {
                TlsPolicy::Required => "required",
                TlsPolicy::Disabled => "disabled",
            },
            environment_references_configured: self.credentials.is_some(),
            request_limit: self.request.request_limit(),
        }
    }

    pub(super) fn show(self) -> Report {
        let mut report = Report::new(Operation::ContextShow, Status::Local, Data::Context(self.context()));
        report.scope.context = Some(self.name);
        report
    }
}
