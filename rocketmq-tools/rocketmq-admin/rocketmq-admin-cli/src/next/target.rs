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

//! Resolve a preview target before constructing a command or contacting a Broker.
//! Legacy task and mqadmin-rs dispatch never go through this module.

use std::ffi::OsString;
use std::fmt;
use std::path::PathBuf;

use clap::{Args, Parser};
use rocketmq_admin_core::core::broker::canonical_remoting_endpoint;
use rocketmq_admin_core::core::consumer_observation::QueueSampleRequest;
use rocketmq_admin_core::core::infrastructure_observation::MAX_NAMESERVER_TARGETS;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::ReadAdminBuilder;
use rocketmq_error::CliExitCode;
use rocketmq_runtime::RuntimeConfig;
use serde::Serialize;

use super::Address;
use super::address::Object;
use super::render::{self, Format};
use crate::commands::load_named_context;
use crate::rocketmq_cli::{with_preview_client, write_local_output};

#[derive(Args, Default)]
pub(super) struct TargetOptions {
    /// Registered context name. Must agree with an address prefix.
    #[arg(long, value_name = "NAME")]
    context: Option<String>,
    /// Private contexts.toml file. Defaults to .config/rocketmq/contexts.toml under your profile.
    #[arg(long, value_name = "PATH")]
    context_file: Option<PathBuf>,
    /// Read-only NameServer address or semicolon-separated list.
    #[arg(short = 'n', long = "namesrvAddr", value_name = "HOST:PORT")]
    nameservers: Option<String>,
    /// Select an exact cluster when a NameServer advertises several.
    #[arg(long, value_name = "NAME")]
    cluster: Option<String>,
}

// Keep raw selectors separate from a validated identity. Only a NamedContext
// can carry pinned masters, a TLS policy and credential references.
enum Source {
    Missing,
    Context(String),
    NameServers(String),
}

pub(super) enum Target {
    Registered(NamedContext),
    AdHoc(String),
}

struct Resolved {
    target: Target,
    cluster: String,
}

#[derive(Debug)]
pub(super) enum Failure {
    Invalid(&'static str),
    Address(super::address::AddressError),
    Missing(Vec<String>),
    Ambiguous(Vec<String>),
    UnknownCluster(Vec<String>),
    Discovery,
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The only variable text allowed here is fully validated inventory.
        match self {
            Self::Invalid(message) => f.write_str(message),
            Self::Address(error) => error.fmt(f),
            Self::Missing(names) => {
                f.write_str("Select a target with --context NAME or -n HOST:PORT.")?;
                if names.is_empty() {
                    f.write_str(" No contexts available. Check the private context file.")
                } else {
                    write!(f, " Available contexts include {}.", names.join(", "))
                }
            }
            Self::Ambiguous(names) => write!(f, "Choose --cluster NAME from {}.", names.join(", ")),
            Self::UnknownCluster(names) => {
                write!(f, "Unknown cluster. Choose --cluster NAME from {}.", names.join(", "))
            }
            Self::Discovery => f.write_str("Could not read a valid cluster list from the selected NameServer."),
        }
    }
}

const CONTEXT_ENV: &str = "ROCKETMQ_ADMIN_CONTEXT";
const NAMESERVER_ENV: &str = "NAMESRV_ADDR";

impl TargetOptions {
    fn select(&self, address: Option<&Address>, env: impl Fn(&str) -> Option<OsString>) -> Result<Source, Failure> {
        let prefix = address.and_then(Address::environment);
        if self.nameservers.is_some() && (self.context.is_some() || prefix.is_some()) {
            return Err(Failure::Invalid(
                "Use either a named context (--context or an address prefix) or -n.",
            ));
        }
        if let (Some(name), Some(explicit)) = (prefix, &self.context)
            && name != explicit
        {
            return Err(Failure::Invalid("The address prefix and --context must agree."));
        }
        if let Some(name) = prefix.or(self.context.as_deref()) {
            return Ok(Source::Context(name.to_owned()));
        }
        if let Some(endpoints) = &self.nameservers {
            return Ok(Source::NameServers(endpoints.clone()));
        }
        // Read only the winning variable. A malformed higher-priority value
        // must never silently redirect a command to the next environment.
        if let Some(name) = env(CONTEXT_ENV) {
            return name
                .into_string()
                .map(Source::Context)
                .map_err(|_| Failure::Invalid("Invalid ROCKETMQ_ADMIN_CONTEXT."));
        }
        if let Some(endpoints) = env(NAMESERVER_ENV) {
            return endpoints
                .into_string()
                .map(Source::NameServers)
                .map_err(|_| Failure::Invalid("Invalid NAMESRV_ADDR."));
        }
        Ok(Source::Missing)
    }

    fn checked_source(
        &self,
        address: Option<&Address>,
        env: impl Fn(&str) -> Option<OsString>,
    ) -> Result<Source, Failure> {
        if self
            .cluster
            .as_deref()
            .is_some_and(|s| !QueueSampleRequest::valid_identifier(s))
        {
            return Err(Failure::Invalid("Invalid --cluster name."));
        }
        match self.select(address, env)? {
            Source::NameServers(endpoints) => validate_endpoints(&endpoints).map(Source::NameServers),
            source => Ok(source),
        }
    }

    pub(super) fn context_file(&self) -> Option<&std::path::Path> {
        self.context_file.as_deref()
    }

    pub(super) fn log_file(&self) -> Result<Option<&std::path::Path>, Failure> {
        if self.context.is_some() || self.nameservers.is_some() || self.cluster.is_some() {
            return Err(Failure::Invalid("Only --context-file selects a local operation log."));
        }
        Ok(self.context_file())
    }

    fn registered(&self, name: &str) -> Result<NamedContext, Failure> {
        let context = load_named_context(name, self.context_file.as_deref()).map_err(Failure::Invalid)?;
        if self
            .cluster
            .as_deref()
            .is_some_and(|requested| context.request().cluster() != requested)
        {
            return Err(Failure::Invalid("--cluster does not match the registered context."));
        }
        Ok(context)
    }

    // Only an explicitly selected context can supply a count without discovery.
    // Listing the static columns never needs the context file.
    pub(super) fn offline_brokers(&self, address: Option<&Address>, explain: bool) -> Result<Option<usize>, Failure> {
        match self.checked_source(address, |_| None)? {
            Source::Context(name) if explain => Ok(Some(self.registered(&name)?.request().masters().len())),
            Source::Context(_) | Source::Missing | Source::NameServers(_) => Ok(None),
        }
    }

    /// Explicit comparison contexts share only the private file location
    /// with a separately selected live endpoint. Never inherit its pins.
    pub(super) fn named_source(&self, name: &str) -> Result<Target, Failure> {
        load_named_context(name, self.context_file.as_deref())
            .map(Target::Registered)
            .map_err(Failure::Invalid)
    }

    pub(super) fn check_diff(&self, live: bool, named: bool) -> Result<(), Failure> {
        if !live
            && (self.nameservers.is_some()
                || self.context.is_some()
                || self.cluster.is_some()
                || (!named && self.context_file.is_some()))
        {
            return Err(Failure::Invalid(
                "Target options require a matching live comparison source.",
            ));
        }
        Ok(())
    }

    /// Plans cannot use ad hoc discovery, even via the ambient NAMESRV_ADDR.
    pub(super) fn for_plan(
        address: &Address,
        context: Option<String>,
        context_file: Option<PathBuf>,
        cluster: Option<String>,
    ) -> Result<Target, Failure> {
        let options = Self {
            context,
            context_file,
            cluster,
            nameservers: None,
        };
        let source = options.checked_source(Some(address), |key| {
            if key == CONTEXT_ENV {
                std::env::var_os(key)
            } else {
                None
            }
        })?;
        let Source::Context(name) = source else {
            return Err(Failure::Invalid(
                "Select a registered context with an address prefix, --context or ROCKETMQ_ADMIN_CONTEXT.",
            ));
        };
        options.registered(&name).map(Target::Registered)
    }

    pub(super) fn live(&self, address: Option<&Address>) -> Result<Target, Failure> {
        match self.checked_source(address, |key| std::env::var_os(key))? {
            Source::Missing => {
                let names = NamedContext::names(self.context_file.as_deref()).unwrap_or_default();
                Err(Failure::Missing(names))
            }
            Source::Context(name) => self.registered(&name).map(Target::Registered),
            Source::NameServers(endpoints) => Ok(Target::AdHoc(endpoints)),
        }
    }

    /// An explicit cluster address is a selector, including when one
    /// NameServer knows several clusters. It cannot override a prior choice.
    pub(super) fn bind_cluster(&mut self, address: &Address) -> Result<(), Failure> {
        if let Object::Cluster(name) = address.object() {
            if self.cluster.as_ref().is_some_and(|choice| choice != name) {
                return Err(Failure::Invalid(
                    "The cluster address conflicts with another cluster selection.",
                ));
            }
            self.cluster = Some(name.clone());
        }
        Ok(())
    }

    pub(super) fn choose(&self, names: Vec<String>) -> Result<String, Failure> {
        choose_cluster(names, self.cluster.as_deref())
    }

    pub(super) fn follow_up(&self, target: &Target, cluster: &str) -> Option<Vec<String>> {
        let mut args = Vec::new();
        match target {
            Target::Registered(context) => {
                hint_option(&mut args, "--context", context.name())?;
                if let Some(path) = &self.context_file {
                    // A lossy path could select a different file and different credentials.
                    hint_option(&mut args, "--context-file", path.to_str()?)?;
                }
            }
            Target::AdHoc(address) => {
                hint_option(&mut args, "-n", address)?;
                hint_option(&mut args, "--cluster", cluster)?;
            }
        }
        Some(args)
    }

    fn resolve(&self, address: Option<&Address>, runtime: RuntimeConfig) -> Result<Resolved, Failure> {
        let target = self.live(address)?;
        let cluster = match &target {
            Target::Registered(context) => context.request().cluster().to_owned(),
            Target::AdHoc(endpoints) => self.choose(discover(runtime, endpoints)?)?,
        };
        Ok(Resolved { target, cluster })
    }
}

pub(super) fn hint_option(args: &mut Vec<String>, flag: &str, value: &str) -> Option<()> {
    if value.chars().any(char::is_control) {
        return None;
    }
    if value.starts_with('-') {
        args.push(format!("{flag}={value}"));
    } else {
        args.extend([flag.into(), value.into()]);
    }
    Some(())
}

fn validate_endpoints(value: &str) -> Result<String, Failure> {
    let mut endpoints = Vec::new();
    for endpoint in value.split(';').map(str::trim) {
        let endpoint = canonical_remoting_endpoint(endpoint).ok_or(Failure::Invalid(
            "Use a valid NameServer host:port or a semicolon-separated list.",
        ))?;
        if endpoints.len() == MAX_NAMESERVER_TARGETS || endpoints.contains(&endpoint) {
            return Err(Failure::Invalid(
                "Check the NameServer list length and remove duplicate addresses.",
            ));
        }
        endpoints.push(endpoint);
    }
    Ok(endpoints.join(";"))
}

fn discover(config: RuntimeConfig, endpoints: &str) -> Result<Vec<String>, Failure> {
    with_preview_client(config, |runtime| async move {
        let mut session = ReadAdminBuilder::new(runtime)
            .namesrv_addr(endpoints)
            .vip_channel_enabled(false)
            .timeout_millis(2_000)
            .build_and_start()
            .await
            .map_err(|_| Failure::Discovery)?;
        let names = session.cluster_names().await;
        session.shutdown().await;
        names.map_err(|_| Failure::Discovery)
    })
    .map_err(|_| Failure::Discovery)?
}

fn choose_cluster(mut names: Vec<String>, requested: Option<&str>) -> Result<String, Failure> {
    if names.is_empty() {
        return Err(Failure::Invalid("The selected NameServer advertises no clusters."));
    }
    if let Some(name) = requested {
        return match names.iter().position(|item| item == name) {
            Some(index) => Ok(names.swap_remove(index)),
            None => Err(Failure::UnknownCluster(names)),
        };
    }
    if names.len() != 1 {
        return Err(Failure::Ambiguous(names));
    }
    Ok(names.remove(0))
}

#[derive(Serialize)]
struct Scope<'a> {
    context: Option<&'a str>,
    cluster: &'a str,
    registered: bool,
}

impl Resolved {
    fn scope(&self) -> Scope<'_> {
        let context = match &self.target {
            Target::Registered(context) => Some(context.name()),
            Target::AdHoc(_) => None,
        };
        Scope {
            context,
            cluster: &self.cluster,
            registered: context.is_some(),
        }
    }
}

#[derive(Parser)]
#[command(
    bin_name = "rocketmq-rs --show-target",
    about = "Show the selected environment and cluster without querying an object"
)]
pub(super) struct ShowTarget {
    /// Optional object address or an environment prefix such as prod:
    address: Option<String>,
    #[command(flatten)]
    options: TargetOptions,
    #[arg(long, value_enum, default_value = "table")]
    output: Format,
}

pub(crate) fn show_target(args: &[OsString], runtime: RuntimeConfig) -> i32 {
    let request = match ShowTarget::try_parse_from(args) {
        Ok(request) => request,
        Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => {
            return write_result(&error.to_string(), 0);
        }
        Err(_) => {
            // Clap diagnostics can interpolate rejected arguments.
            return render(
                Err(Failure::Invalid(
                    "Invalid target options. Run 'rocketmq-rs --show-target --help'.",
                )),
                Format::requested(args),
            );
        }
    };
    let result = request
        .address
        .as_deref()
        .map(str::parse::<Address>)
        .transpose()
        .map_err(Failure::Address)
        .and_then(|address| request.options.resolve(address.as_ref(), runtime));
    render(result, request.output)
}

fn render(result: Result<Resolved, Failure>, format: Format) -> i32 {
    let code = match &result {
        Ok(_) => 0,
        Err(Failure::Discovery) => CliExitCode::SOFTWARE.as_i32(),
        Err(_) => CliExitCode::USAGE.as_i32(),
    };
    let text = match (format, result) {
        (Format::Table, Ok(resolved)) => {
            let scope = resolved.scope();
            format!(
                "Environment {}  Cluster {}\n",
                scope.context.unwrap_or("<ad-hoc, read-only>"),
                scope.cluster
            )
        }
        (Format::Json, Ok(resolved)) => return render::target(resolved.scope()),
        (_, Err(error)) => return render::failure("show-target", format, code, error),
    };
    write_result(&text, code)
}

pub(super) fn write_result(text: &str, code: i32) -> i32 {
    if write_local_output(text.as_bytes()).is_err() {
        CliExitCode::SOFTWARE.as_i32()
    } else {
        code
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn follow_up_values_cannot_become_flags_or_terminal_controls() {
        let options = TargetOptions::default();
        let target = Target::AdHoc("127.0.0.1:9876".into());
        let args = options.follow_up(&target, "-east").unwrap();
        let parsed = ShowTarget::try_parse_from(std::iter::once("--show-target".to_owned()).chain(args)).unwrap();
        assert_eq!(parsed.options.cluster.as_deref(), Some("-east"));
        assert!(hint_option(&mut Vec::new(), "--context-file", "file\nname").is_none());
    }

    #[cfg(unix)]
    #[test]
    fn non_unicode_environment_does_not_select_another_source() {
        use std::os::unix::ffi::OsStringExt;

        for key in [CONTEXT_ENV, NAMESERVER_ENV] {
            let selected = TargetOptions::default().select(None, |name| {
                if name == key {
                    Some(OsString::from_vec(vec![0xff]))
                } else {
                    assert_eq!(name, CONTEXT_ENV, "read a lower-priority variable");
                    None
                }
            });
            assert!(matches!(selected, Err(Failure::Invalid(_))));
        }
    }

    #[test]
    fn every_combination_respects_source_precedence() {
        // CLI context, CLI endpoint, context variable, endpoint variable.
        let prefixed = "prod:group/orders".parse::<Address>().unwrap();
        let local = "group/orders".parse::<Address>().unwrap();
        for mask in 0u8..16 {
            let options = TargetOptions {
                context: (mask & 1 != 0).then(|| "cli".into()),
                nameservers: (mask & 2 != 0).then(|| "cli:9876".into()),
                ..Default::default()
            };
            let env = |key: &str| match key {
                CONTEXT_ENV if mask & 4 != 0 => Some(OsString::from("env")),
                NAMESERVER_ENV if mask & 8 != 0 => Some(OsString::from("env:9876")),
                _ => None,
            };
            for address in [None, Some(&local)] {
                let actual = match options.select(address, env) {
                    Ok(Source::Context(name)) => format!("context/{name}"),
                    Ok(Source::NameServers(addr)) => format!("ns/{addr}"),
                    Ok(Source::Missing) => "missing".into(),
                    Err(Failure::Invalid(_)) => "conflict".into(),
                    Err(err) => panic!("{err}"),
                };
                let expected = [
                    "missing",
                    "context/cli",
                    "ns/cli:9876",
                    "conflict",
                    "context/env",
                    "context/cli",
                    "ns/cli:9876",
                    "conflict",
                    "ns/env:9876",
                    "context/cli",
                    "ns/cli:9876",
                    "conflict",
                    "context/env",
                    "context/cli",
                    "ns/cli:9876",
                    "conflict",
                ];
                assert_eq!(actual, expected[mask as usize], "mask {mask:04b}");
            }
            let result = options.select(Some(&prefixed), |_| panic!("read a shadowed variable"));
            if mask & 3 == 0 {
                assert!(matches!(result, Ok(Source::Context(name)) if name == "prod"));
            } else {
                assert!(matches!(result, Err(Failure::Invalid(_))));
            }
        }
    }
}
