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
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Args, Subcommand};
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorRequest};
use rocketmq_error::{Error, Result};
use rocketmq_runtime::BlockingLane;
use serde::{Deserialize, Serialize};

use crate::private_file;
use crate::rocketmq_cli::write_local_output;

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

#[derive(Deserialize, Serialize, Clone, Copy, PartialEq)]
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
    name: String,
    source: &'static str,
    request: DoctorRequest,
    tls: TlsPolicy,
    credentials: Option<References>,
}

#[derive(Serialize)]
struct ContextReport<'a> {
    context: &'a str,
    source: &'static str,
    expected_cluster: &'a str,
    nameserver: &'a str,
    route_topic: &'a str,
    expected_masters: Vec<&'a str>,
    tls: TlsPolicy,
    environment_references_configured: bool,
    request_limit: usize,
}

impl ContextArgs {
    pub(super) fn show_job(&self) -> super::BlockingJob {
        let args = self.clone();
        Box::new(move || args.load()?.show())
    }

    // Embedded callers have a runtime. The binary reads the file on its
    // dedicated CLI thread before even initializing remoting defaults.
    pub(crate) async fn run_doctor(&self, runtime: Arc<ClientRuntime>) -> Result<()> {
        let args = self.clone();
        let selected = runtime
            .service_context()
            .blocking(BlockingLane::StorageIo)
            .spawn_io("admin-context-file", move || args.load())
            .await
            .map_err(crate::runtime_error)??;
        selected.doctor(runtime).await
    }

    pub(crate) fn load(&self) -> Result<Selected> {
        let (path, source) = if let Some(path) = &self.context_file {
            (path.clone(), "Explicit --context-file (path hidden)")
        } else {
            let (variable, label) = if cfg!(windows) {
                ("USERPROFILE", r"%USERPROFILE%\.config\rocketmq\contexts.toml")
            } else {
                ("HOME", "~/.config/rocketmq/contexts.toml")
            };
            let home = std::env::var_os(variable).ok_or_else(|| invalid("No user profile. Supply --context-file."))?;
            (PathBuf::from(home).join(".config/rocketmq/contexts.toml"), label)
        };
        let text = private_file::read(&path, FILE_LIMIT)
            .map_err(|_| invalid("Check the file path, owner-only permissions, regular file type and 64 KiB limit."))?;
        let config: Config = toml::from_str(&text).map_err(|_| {
            invalid("Check contexts.toml for invalid fields, duplicate names or incomplete references.")
        })?;
        if config.contexts.is_empty() || config.contexts.len() > MAX_CONTEXTS {
            return Err(invalid("Define between 1 and 32 contexts."));
        }
        let mut selected = None;
        let mut names = BTreeSet::new();
        for (name, definition) in config.contexts {
            if !matches!(name.as_bytes().first(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9'))
                || name.len() > 64
                || !name.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
                || !names.insert(name.to_ascii_lowercase())
            {
                return Err(invalid("Check for invalid or ambiguous context names."));
            }
            if definition.credentials.as_ref().is_some_and(|refs| !refs.valid()) {
                return Err(invalid(
                    "Use distinct uppercase environment variable names for credential references.",
                ));
            }
            let request = DoctorRequest::try_new(
                definition.nameserver,
                definition.expected_cluster,
                definition.route_topic,
                definition.expected_masters,
            )
            .map_err(|_| {
                invalid("Check the expected cluster, route topic, NameServer and 1 to 64 unique master endpoints.")
            })?;
            if name == self.context {
                selected = Some(Selected {
                    name,
                    source,
                    request,
                    tls: definition.tls,
                    credentials: definition.credentials,
                });
            }
        }
        selected.ok_or_else(|| invalid("Unknown context. Check its exact name in contexts.toml."))
    }
}

fn invalid(hint: &'static str) -> Error {
    // TOML and I/O errors can include the input document or path.
    let _ = writeln!(std::io::stderr().lock(), "Context configuration. {hint}");
    Error::new(&rocketmq_error::CORE_ARGUMENT_INVALID)
}

impl Selected {
    fn report(&self) -> ContextReport<'_> {
        ContextReport {
            context: &self.name,
            source: self.source,
            expected_cluster: self.request.cluster(),
            nameserver: self.request.nameserver(),
            route_topic: self.request.topic(),
            expected_masters: self.request.masters().collect(),
            tls: self.tls,
            environment_references_configured: self.credentials.is_some(),
            request_limit: self.request.request_limit(),
        }
    }

    fn show(&self) -> Result<()> {
        let report = self.report();
        let tls = match report.tls {
            TlsPolicy::Required => "Required",
            TlsPolicy::Disabled => "Disabled",
        };
        let credentials = if report.environment_references_configured {
            "Environment references configured. Values hidden and not checked."
        } else {
            "No references configured. Anonymous reads only."
        };
        let output = format!(
            "Local configuration | Explicit context | No network access\n\
             [Selected] {}\n\
             Config file    {}\n\
             Source         Explicit --context argument\n\
             Cluster        {} (expected)\n\
             NameServer     {}\n\
             Route topic    {}\n\
             Masters        {} (expected)\n\
             TLS            {tls}\n\
             Credentials    {credentials}\n\
             Doctor budget  Up to {} read requests\n",
            report.context,
            report.source,
            report.expected_cluster,
            report.nameserver,
            report.route_topic,
            report.expected_masters.join(", "),
            report.request_limit,
        );
        write_local_output(output.as_bytes())
    }
}
