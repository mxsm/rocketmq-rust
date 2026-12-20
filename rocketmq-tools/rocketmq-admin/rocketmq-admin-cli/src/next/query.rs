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

//! Resolve a target once and keep connection setup outside the replayable verbs.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::sync::Arc;

use clap::{Arg, ArgAction, Args, CommandFactory, Parser, Subcommand, ValueEnum};
use clap_complete::Shell;
use rocketmq_admin_core::named_context::ContextOpenError;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ReadAdminBuilder, ReadAdminSession};
use rocketmq_error::CliExitCode;
use rocketmq_runtime::RuntimeConfig;
use serde_json::json;

mod replay;

use super::address::Object;
use super::columns::Kind;
use super::filter::{DEFAULT_MAX_CALLS, Plan};
use super::list_plan::ListPlan;
use super::reads::{Error, HealthInventory, Reads, Scope};
use super::render::{self, Format, Identity, Report};
use super::target::{ShowTarget, Target, TargetOptions, write_result};
use super::verbs::{diff, get, lab, ls, new, record, refs, rm, run, set, tail, undo, wait, why};
use super::{Address, catalog, completion, ops};
use crate::entry::{forwarded_task, requests_flag};
use crate::rocketmq_cli::{RocketMQCli, with_preview_client};

#[derive(Args)]
pub(super) struct Options {
    /// Read a private recording offline. Use the latest sample or append @TIME.
    #[arg(long, value_name = "RECORDING[@TIME]", conflicts_with_all = ["context", "context_file", "nameservers", "cluster"])]
    at: Option<String>,
    /// Maximum number of calls the query may make.
    #[arg(long, value_name="N", default_value_t=DEFAULT_MAX_CALLS)]
    pub(super) max_calls: usize,
    /// Exit 0 on partial evidence, keeping unknown items visible.
    #[arg(long)]
    pub(super) allow_unknown: bool,
    /// Render the result as a table or JSON.
    #[arg(long, value_enum, default_value = "table")]
    pub(super) output: Format,
    #[command(flatten)]
    pub(super) target: TargetOptions,
}

impl Options {
    pub(super) fn log_file(&self) -> Result<Option<&std::path::Path>, Error> {
        if self.at.is_some() {
            return Err(Error::Usage("A recording cannot supply the local operation log."));
        }
        self.target.log_file().map_err(Error::Target)
    }

    pub(super) fn for_completion(target: TargetOptions) -> Self {
        Self {
            target,
            at: None,
            max_calls: DEFAULT_MAX_CALLS,
            output: Format::Table,
            allow_unknown: false,
        }
    }
}

#[derive(Parser)]
#[command(name = "rocketmq-rs", disable_help_subcommand = true)]
struct Command {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// Describe available commands, columns and query costs without connecting.
    Catalog {
        #[arg(long, value_enum, default_value = "table")]
        output: Format,
    },
    /// Generate a shell completion script.
    Completion {
        #[arg(value_enum)]
        shell: CompletionShell,
    },
    /// List objects or inspect the plan offline.
    Ls(ListPlan),
    /// Preview field changes, rehearse in a local lab or use --apply to confirm writes.
    Set(set::Set),
    /// Start a temporary local cluster with selected configuration from a registered context.
    Lab(lab::Lab),
    /// Compare recorded fields and restore verified changes on their original Brokers.
    Undo(undo::Undo),
    /// Create missing Topics or groups, optionally from a template or a file.
    New(new::New),
    /// Check references and preview a removal before confirming it.
    Rm(rm::Rm),
    /// Preview one-off actions or manage local operation records.
    #[command(subcommand)]
    Run(run::Run),
    /// Read a topic, group, queue, broker, client, message or local op/ID.
    Get {
        address: Address,
        /// Limit client lookup to one consumer group.
        #[arg(long, value_name = "group/NAME")]
        on: Option<Address>,
        #[command(flatten)]
        options: Options,
    },
    /// Compare an object across live contexts and recorded instants.
    Diff(diff::Diff),
    /// Read up to 32 messages from one queue without committing offsets.
    Tail(tail::Tail),
    /// Record typed reads in private rotating files for later analysis.
    Record(record::Record),
    /// Wait until a condition holds across consecutive samples.
    Wait(wait::Wait),
    /// Refresh an object in the terminal or stream NDJSON in a pipe.
    Watch(wait::Polling),
    /// Explain consumer lag, message delivery, Broker health or cluster health.
    Why {
        #[arg(value_name = "group/NAME|broker/NAME|cluster/NAME|msg/ID")]
        address: Address,
        /// For a group, diagnose one topic. By default, check the three with the most lag.
        #[arg(long)]
        topic: Option<String>,
        /// For a message, the consumer group whose delivery to diagnose.
        #[arg(long, value_name = "NAME", conflicts_with = "topic")]
        group: Option<String>,
        /// Show every ruled-out rule (default: two).
        #[arg(long)]
        all: bool,
        /// Exit 1 if a root cause holds, even with incomplete evidence.
        #[arg(long, value_enum)]
        fail_on: Option<FailOn>,
        #[command(flatten)]
        options: Options,
    },
    /// Show the groups for a topic or the clients and topics of a group.
    Refs {
        address: Address,
        #[command(flatten)]
        options: Options,
    },
}

#[derive(Clone, Copy, ValueEnum)]
enum FailOn {
    Cause,
}

#[derive(Clone, Copy, ValueEnum)]
enum CompletionShell {
    Bash,
    Powershell,
}

// These routes use separate dispatchers. Include them in discovery without
// granting the object parser a path to an unrestricted admin session.
pub(super) fn command_tree() -> clap::Command {
    let target = ShowTarget::command();
    let admin = RocketMQCli::command();
    let tasks = admin.get_subcommands().filter(|child| {
        if child.get_name() == "watch" {
            return false;
        }
        forwarded_task(child.get_name(), None)
            || child
                .get_subcommands()
                .any(|sub| forwarded_task(child.get_name(), Some(sub.get_name())))
    });
    Command::command()
        .arg(Arg::new("version").long("version").action(ArgAction::SetTrue))
        .arg(
            Arg::new("verbose")
                .long("verbose")
                .requires("version")
                .action(ArgAction::SetTrue),
        )
        .arg(
            Arg::new("show-target")
                .long("show-target")
                .num_args(0..=1)
                .value_name("ADDRESS"),
        )
        .args(
            target
                .get_arguments()
                .filter(|arg| arg.get_long().is_some())
                .cloned()
                .map(|arg| arg.requires("show-target")),
        )
        .arg(
            Arg::new("generate-completion")
                .long("generate-completion")
                .value_parser(clap::value_parser!(CompletionShell)),
        )
        .mut_subcommand("watch", |watch| {
            // The real dispatcher intercepts only "watch lag". Advertise both
            // spellings without forwarding an object to the legacy session.
            if let Some(lag) = admin
                .find_subcommand("watch")
                .and_then(|cmd| cmd.find_subcommand("lag"))
            {
                watch
                    .subcommand_negates_reqs(true)
                    .args_conflicts_with_subcommands(true)
                    .subcommand(lag.clone())
            } else {
                watch
            }
        })
        .subcommands(tasks.cloned())
        .subcommand(
            clap::Command::new("mqadmin-rs")
                .about("Run an existing admin command")
                .arg(Arg::new("command").required(true).num_args(1..).trailing_var_arg(true)),
        )
}

enum Verb<'a> {
    Ls {
        kind: Kind,
        plan: Plan,
        group: Option<&'a str>,
    },
    Get(&'a Address, Option<&'a Address>),
    Refs(&'a Address),
    Why(why::Request<'a>),
}

impl Verb<'_> {
    fn brokers(&self) -> bool {
        matches!(
            self,
            Self::Ls {
                kind: Kind::Brokers,
                ..
            }
        )
    }

    async fn run(&self, reads: &mut dyn Reads, scope: &mut Scope) -> Result<Report, Error> {
        match self {
            Self::Ls { kind, plan, group } => ls::run(reads, scope, *kind, plan, *group).await,
            Self::Get(address, on) => get::run(reads, scope, address, *on).await,
            Self::Refs(address) => refs::run(reads, scope, address).await,
            Self::Why(request) => request.run(reads, scope).await,
        }
    }
}

pub(crate) fn query(args: &[OsString], runtime: RuntimeConfig) -> i32 {
    let operation = args
        .first()
        .and_then(|arg| arg.to_str())
        .filter(|verb| {
            matches!(
                *verb,
                "ls" | "get"
                    | "set"
                    | "lab"
                    | "undo"
                    | "new"
                    | "rm"
                    | "refs"
                    | "why"
                    | "wait"
                    | "watch"
                    | "diff"
                    | "tail"
                    | "catalog"
                    | "run"
            )
        })
        .unwrap_or("preview");
    let rehearsal = operation == "set" && requests_flag(args, "--rehearse");
    let usage = |reason: &'static str| {
        let format = Format::requested(args);
        if operation == "lab" || rehearsal {
            lab::failure(format, operation, Error::Usage(reason))
        } else {
            render::failure(operation, format, CliExitCode::USAGE.as_i32(), reason)
        }
    };
    // Clap can finish successfully on --help before seeing a later flag.
    // An execution request must never look like a successful preview.
    if matches!(operation, "set" | "undo" | "new" | "rm" | "run" | "lab")
        && args.iter().any(|arg| arg == "--help" || arg == "-h")
    {
        if requests_flag(args, "--apply") {
            return usage("Remove --apply when requesting help.");
        }
        if rehearsal {
            return usage("Remove --rehearse when requesting help.");
        }
    }
    let mut command =
        match Command::try_parse_from(std::iter::once(OsString::from("rocketmq-rs")).chain(args.iter().cloned())) {
            Ok(command) => command,
            Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => {
                return write_result(&error.to_string(), 0);
            }
            Err(_) => {
                // Never forward raw clap diagnostics containing a SQL literal, path or address.
                return usage(match operation {
                    "lab" => "Use lab --from with Topic or group addresses from one registered context.",
                    "set" if rehearsal => {
                        "Use set ADDRESS FIELD=VALUE --rehearse without --apply, --expect, --review or --note."
                    }
                    _ => "Invalid object query. Run 'rocketmq-rs --help' for available commands.",
                });
            }
        };
    let format = match &command.action {
        Action::Set(opts) => opts.output,
        Action::Lab(opts) => opts.output,
        Action::Undo(opts) => opts.output(),
        Action::New(opts) => opts.output(),
        Action::Rm(opts) => opts.output(),
        Action::Diff(opts) => opts.output,
        Action::Tail(opts) => opts.output,
        Action::Record(_) => Format::Table,
        Action::Wait(wait) => wait.polling.output,
        Action::Watch(polling) => polling.output,
        Action::Ls(list) => list.options.output,
        Action::Run(command) => command.output(),
        Action::Get { options, .. } | Action::Refs { options, .. } | Action::Why { options, .. } => options.output,
        Action::Catalog { output } => *output,
        Action::Completion { .. } => Format::Table,
    };
    match dispatch(&mut command.action, operation, runtime) {
        Ok(code) => code,
        Err(error) => render::failure(operation, format, error.code(), error),
    }
}

fn dispatch(action: &mut Action, operation: &str, runtime: RuntimeConfig) -> Result<i32, Error> {
    let (mut verb, selector, options): (Verb<'_>, Option<&Address>, &Options) = match action {
        Action::Catalog { output } => {
            return Ok(match output {
                Format::Table => write_result(&catalog::table(), 0),
                Format::Json => render::local("catalog", catalog::data()),
            });
        }
        Action::Completion { shell } => {
            return Ok(completion::generate(match shell {
                CompletionShell::Bash => Shell::Bash,
                CompletionShell::Powershell => Shell::PowerShell,
            }));
        }
        Action::Set(opts) => return opts.run(runtime),
        Action::Lab(opts) => return opts.run(runtime),
        Action::Undo(opts) => return opts.run(runtime),
        Action::New(opts) => return opts.run(runtime),
        Action::Rm(opts) => return opts.run(runtime),
        Action::Diff(opts) => return opts.run(runtime),
        Action::Tail(opts) => return opts.run(runtime),
        Action::Record(options) => return options.run(runtime),
        Action::Wait(wait) => return wait.polling.run(Some(wait), runtime),
        Action::Watch(polling) => return polling.run(None, runtime),
        Action::Run(command) => return command.run(runtime),
        Action::Ls(list) => {
            if list.kind == Kind::Ops {
                list.options.log_file()?;
            }
            let plan = list.compile()?;
            if let Some(text) = list.offline(&plan)? {
                return Ok(match list.options.output {
                    Format::Table => write_result(&text, 0),
                    Format::Json if list.columns => render::local("ls", json!({"columns":catalog::columns(list.kind)})),
                    Format::Json => render::local("ls", json!({"plan":text})),
                });
            }
            if list.kind == Kind::Ops {
                return ops::list(runtime, &list.options, list.on.as_ref(), &plan);
            }
            (
                Verb::Ls {
                    kind: list.kind,
                    plan,
                    group: list.group()?,
                },
                list.on.as_ref(),
                &list.options,
            )
        }
        Action::Get { address, on, options } => {
            if let Object::Operation(id) = address.object() {
                if address.environment().is_some() || on.is_some() {
                    return Err(Error::Usage("Use get op/ID without a context prefix or --on."));
                }
                return ops::get(runtime, options, id);
            }
            get::validate(address, on.as_ref())?;
            let bound = on.as_ref().and_then(Address::environment);
            if let (Some(a), Some(b)) = (address.environment(), bound)
                && a != b
            {
                return Err(Error::Usage("The address prefixes must select the same context."));
            }
            (
                Verb::Get(address, on.as_ref()),
                if bound.is_some() { on.as_ref() } else { Some(address) },
                options,
            )
        }
        Action::Why {
            address,
            topic,
            group,
            all,
            fail_on,
            options,
        } => {
            options.target.bind_cluster(address).map_err(Error::Target)?;
            (
                Verb::Why(why::Request::new(
                    address,
                    topic.as_deref(),
                    group.as_deref(),
                    *all,
                    matches!(fail_on, Some(FailOn::Cause)),
                )?),
                Some(address),
                options,
            )
        }
        Action::Refs { address, options } => {
            if address.has_facet() || !matches!(address.object(), Object::Group(_) | Object::Topic(_)) {
                return Err(Error::Usage("Use refs topic/<name> or refs group/<name>."));
            }
            (Verb::Refs(address), Some(address), options)
        }
    };
    if options.max_calls == 0 {
        return Err(Error::Budget);
    }
    if let Some(input) = &options.at {
        return replay::run(input, selector, options, verb, operation, runtime);
    }
    let target = options.target.live(selector).map_err(Error::Target)?;
    let brokers_only = verb.brokers();
    if let Verb::Ls { plan, .. } = &mut verb {
        match &target {
            Target::Registered(ctx) => plan.prepare(Some(ctx.request().masters().len()), options.max_calls)?,
            // Discovery replaces broker inventory. Other kinds need both.
            Target::AdHoc(_) => plan.prepare(None, options.max_calls - usize::from(!brokers_only))?,
        }
    }
    // A rolling recorder can see a later state while diagnosis is in flight.
    let started = chrono::Utc::now().timestamp_millis();
    let (identity, mut report) =
        with_preview_client(runtime, |client| execute(client, &target, options, &mut verb))
            .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
    // The live client is shut down. Optional local history must never
    // redirect an offline query, hide missing evidence or add Broker RPCs.
    let follow = options.target.follow_up(&target, &identity.cluster);
    if let Target::Registered(context) = &target
        && follow.is_some()
        && !report.has_unknown()
        && let Some(view) = &mut report.diagnosis
        && let Some(args) = view.comparison(context, started)
    {
        report.next(args);
    }
    report.finish(follow)?;
    Ok(render::output(
        operation,
        options.output,
        &identity,
        report,
        options.allow_unknown,
    ))
}

async fn execute(
    client: Arc<ClientRuntime>,
    target: &Target,
    options: &Options,
    verb: &mut Verb<'_>,
) -> Result<(Identity, Report), Error> {
    let mut session = open_session(client, target).await?;
    // Keep shutdown outside the fallible discovery and query paths.
    let result = Box::pin(run_session(&mut session, target, options, verb)).await;
    Box::pin(session.shutdown()).await;
    result
}

pub(super) fn context_error(reason: ContextOpenError) -> Error {
    match reason {
        ContextOpenError::TlsUnavailable => Error::Usage("The selected context requires verified TLS."),
        ContextOpenError::MissingCredential => {
            Error::Usage("A credential referenced by the selected context is missing or invalid.")
        }
        ContextOpenError::SessionFailed => Error::Unavailable("Could not start a read-only session."),
    }
}

pub(super) async fn open_session(client: Arc<ClientRuntime>, target: &Target) -> Result<ReadAdminSession, Error> {
    Ok(match target {
        Target::Registered(context) => Box::pin(context.open(client)).await.map_err(context_error)?.0,
        Target::AdHoc(address) => Box::pin(
            ReadAdminBuilder::new(client)
                .namesrv_addr(address.clone())
                .vip_channel_enabled(false)
                .timeout_millis(2_000)
                .build_and_start(),
        )
        .await
        .map_err(|_| Error::Unavailable("Could not start a read-only session."))?,
    })
}

pub(super) async fn completion_list(
    session: &mut ReadAdminSession,
    target: &Target,
    options: &Options,
    kind: Kind,
) -> Result<Report, Error> {
    let mut verb = Verb::Ls {
        kind,
        plan: Plan::compile(kind, None, options.max_calls)?,
        group: None,
    };
    run_session(session, target, options, &mut verb)
        .await
        .map(|(_, report)| report)
}

async fn run_session(
    session: &mut ReadAdminSession,
    target: &Target,
    options: &Options,
    verb: &mut Verb<'_>,
) -> Result<(Identity, Report), Error> {
    let (identity, mut scope) =
        if matches!(target, Target::AdHoc(_)) && matches!(verb, Verb::Why(request) if request.health()) {
            // A missing master is itself a possible diagnosis. Resolve the full
            // topology in one read without weakening discovery for other verbs.
            let mut clusters = session
                .cluster_health_inventory()
                .await
                .map_err(|_| Error::Unavailable("Could not discover the Broker inventory."))?;
            let cluster = options
                .target
                .choose(clusters.keys().cloned().collect())
                .map_err(Error::Target)?;
            let inventory = clusters
                .remove(&cluster)
                .ok_or(Error::Unavailable("Missing cluster inventory."))?;
            let scope = Scope {
                masters: why::masters(&inventory),
                without_master: BTreeSet::new(),
                health: HealthInventory::Discovered(inventory),
                cluster: cluster.clone(),
                remaining: options.max_calls - 1,
                now_millis: chrono::Utc::now().timestamp_millis(),
                source: crate::next::reads::Source::Live,
                truncated: false,
            };
            (
                Identity {
                    cluster,
                    context: None,
                    registered: false,
                },
                scope,
            )
        } else {
            resolve_scope(session, target, &options.target, options.max_calls, verb.brokers()).await?
        };
    if matches!(target, Target::AdHoc(_))
        && let Verb::Ls { plan, kind, .. } = verb
    {
        plan.prepare(
            Some(scope.masters.len() + scope.without_master.len()),
            options.max_calls - usize::from(*kind != Kind::Brokers),
        )?;
    }
    let report = observe(verb, session, &mut scope).await?;
    Ok((identity, report))
}

async fn observe(verb: &Verb<'_>, session: &mut dyn Reads, scope: &mut Scope) -> Result<Report, Error> {
    let mut report = verb.run(session, scope).await?;
    if scope.truncated {
        report.truncated = true;
        report.unknown("A source reached its observation limit");
    }
    Ok(report)
}

pub(super) async fn resolve_scope(
    session: &mut ReadAdminSession,
    target: &Target,
    options: &TargetOptions,
    budget: usize,
    brokers_only: bool,
) -> Result<(Identity, Scope), Error> {
    let (context, cluster, masters, without_master, discovery) = match target {
        Target::Registered(context) => {
            let request = context.request();
            // Losing a master must not hide the others. Any pin that is still
            // registered has to match before its Broker is contacted.
            let missing = if brokers_only {
                match session.missing_context_masters(request).await {
                    Ok(Ok(missing)) => missing,
                    _ => return Err(Error::Unavailable("Could not verify the pinned Broker inventory.")),
                }
            } else {
                BTreeSet::new()
            };
            let pins = request
                .masters()
                .filter(|name| !missing.contains(*name))
                .filter_map(|name| {
                    request
                        .master_address(name)
                        .map(|addr| (name.to_owned(), addr.to_owned()))
                })
                .collect();
            (
                Some(context.name().to_owned()),
                request.cluster().to_owned(),
                pins,
                missing,
                usize::from(brokers_only),
            )
        }
        Target::AdHoc(_) => {
            let mut all = session
                .cluster_master_inventory()
                .await
                .map_err(|_| Error::Unavailable("Could not discover the cluster master inventory."))?;
            let name = options.choose(all.keys().cloned().collect()).map_err(Error::Target)?;
            let found = all.remove(&name).unwrap_or_default();
            // Other queries would return totals that silently omit a Broker.
            if !brokers_only && !found.without_master.is_empty() {
                return Err(Error::Unavailable(
                    "A Broker in the selected cluster has no registered master. Run 'rocketmq-rs ls brokers' to find it.",
                ));
            }
            if found.masters.is_empty() && found.without_master.is_empty() {
                return Err(Error::Unavailable("No master available in the selected cluster."));
            }
            (None, name, found.masters, found.without_master, 1)
        }
    };
    let scope = Scope {
        cluster,
        masters,
        without_master,
        health: if context.is_some() {
            HealthInventory::Registered
        } else {
            HealthInventory::Observed(None)
        },
        remaining: budget - discovery,
        now_millis: chrono::Utc::now().timestamp_millis(),
        source: crate::next::reads::Source::Live,
        truncated: false,
    };
    let identity = Identity {
        cluster: scope.cluster.clone(),
        registered: context.is_some(),
        context,
    };
    Ok((identity, scope))
}

#[test]
fn discovery_tree_is_consistent() {
    command_tree().debug_assert();
}
