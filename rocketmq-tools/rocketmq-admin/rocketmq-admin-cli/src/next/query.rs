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

use std::ffi::OsString;
use std::sync::Arc;

use clap::{Args, Parser, Subcommand};
use rocketmq_admin_core::named_context::ContextOpenError;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorStatus, ReadAdminBuilder, ReadAdminSession};
use rocketmq_error::CliExitCode;
use rocketmq_runtime::RuntimeConfig;

use super::Address;
use super::address::Object;
use super::columns::Kind;
use super::filter::{DEFAULT_MAX_CALLS, Plan};
use super::list_plan::ListPlan;
use super::reads::{Error, Reads, Scope};
use super::render::{self, Format, Identity, Report};
use super::target::{Target, TargetOptions, write_result};
use super::verbs::{get, ls, refs};
use crate::rocketmq_cli::with_preview_client;

#[derive(Args)]
pub(super) struct Options {
    /// Maximum number of calls the query may make.
    #[arg(long, value_name="N", default_value_t=DEFAULT_MAX_CALLS)]
    pub(super) max_calls: usize,
    /// Render the result as a table or JSON.
    #[arg(long, value_enum, default_value = "table")]
    output: Format,
    #[command(flatten)]
    pub(super) target: TargetOptions,
}

#[derive(Parser)]
#[command(bin_name = "rocketmq-rs")]
struct Command {
    #[command(subcommand)]
    action: Action,
}

#[derive(Subcommand)]
enum Action {
    /// List objects or inspect the plan offline.
    Ls(ListPlan),
    /// Read a topic, group, queue, broker, client or message by address.
    Get {
        address: Address,
        /// Limit client lookup to one consumer group.
        #[arg(long, value_name = "group/NAME")]
        on: Option<Address>,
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

enum Verb<'a> {
    Ls {
        kind: Kind,
        plan: Plan,
        group: Option<&'a str>,
    },
    Get(&'a Address, Option<&'a Address>),
    Refs(&'a Address),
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
        }
    }
}

pub(crate) fn query(args: &[OsString], runtime: RuntimeConfig) -> i32 {
    let command = match Command::try_parse_from(
        std::iter::once(OsString::from("rocketmq-rs")).chain(args.iter().cloned()),
    ) {
        Ok(command) => command,
        Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => {
            return write_result(&error.to_string(), 0);
        }
        Err(_) => {
            // Never forward raw clap diagnostics containing a SQL literal, path or address.
            let json = args.iter().any(|arg| arg == "--output=json")
                || args.windows(2).any(|pair| pair[0] == "--output" && pair[1] == "json");
            return render::failure(
                if json { Format::Json } else { Format::Table },
                CliExitCode::USAGE.as_i32(),
                "Invalid object query. Run 'rocketmq-rs ls --help', 'rocketmq-rs get --help' or 'rocketmq-rs refs --help'.",
            );
        }
    };
    let options = match &command.action {
        Action::Ls(list) => &list.options,
        Action::Get { options, .. } | Action::Refs { options, .. } => options,
    };
    match dispatch(&command.action, options, runtime) {
        Ok(code) => code,
        Err(error) => render::failure(options.output, error.code(), error),
    }
}

fn dispatch(action: &Action, options: &Options, runtime: RuntimeConfig) -> Result<i32, Error> {
    let (mut verb, selector) = match action {
        Action::Ls(list) => {
            let plan = list.compile()?;
            if let Some(text) = list.offline(&plan)? {
                return Ok(write_result(&text, 0));
            }
            (
                Verb::Ls {
                    kind: list.kind,
                    plan,
                    group: list.group()?,
                },
                list.on.as_ref(),
            )
        }
        Action::Get { address, on, .. } => {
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
            )
        }
        Action::Refs { address, .. } => {
            if address.has_facet() || !matches!(address.object(), Object::Group(_) | Object::Topic(_)) {
                return Err(Error::Usage("Use refs topic/<name> or refs group/<name>."));
            }
            (Verb::Refs(address), Some(address))
        }
    };
    let target = options.target.live(selector).map_err(Error::Target)?;
    if options.max_calls == 0 {
        return Err(Error::Budget);
    }
    let brokers_only = verb.brokers();
    if let Verb::Ls { plan, .. } = &mut verb {
        match &target {
            Target::Registered(ctx) => plan.prepare(Some(ctx.request().masters().len()), options.max_calls)?,
            // Discovery replaces broker inventory. Other kinds need both.
            Target::AdHoc(_) => plan.prepare(None, options.max_calls - usize::from(!brokers_only))?,
        }
    }
    let (identity, mut report) =
        with_preview_client(runtime, |client| execute(client, &target, options, &mut verb))
            .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
    report.finish(options.target.follow_up(&target, &identity.cluster))?;
    Ok(render::output(options.output, &identity, report))
}

async fn execute(
    client: Arc<ClientRuntime>,
    target: &Target,
    options: &Options,
    verb: &mut Verb<'_>,
) -> Result<(Identity, Report), Error> {
    let mut session = match target {
        Target::Registered(context) => {
            Box::pin(context.open(client))
                .await
                .map_err(|reason| match reason {
                    ContextOpenError::TlsUnavailable => Error::Usage("The selected context requires verified TLS."),
                    ContextOpenError::MissingCredential => {
                        Error::Usage("A credential referenced by the selected context is missing or invalid.")
                    }
                    ContextOpenError::SessionFailed => Error::Unavailable("Could not start a read-only session."),
                })?
                .0
        }
        Target::AdHoc(address) => Box::pin(
            ReadAdminBuilder::new(client)
                .namesrv_addr(address.clone())
                .vip_channel_enabled(false)
                .timeout_millis(2_000)
                .build_and_start(),
        )
        .await
        .map_err(|_| Error::Unavailable("Could not start a read-only session."))?,
    };
    // Keep shutdown outside the fallible discovery and query paths.
    let result = Box::pin(run_session(&mut session, target, options, verb)).await;
    Box::pin(session.shutdown()).await;
    result
}

async fn run_session(
    session: &mut ReadAdminSession,
    target: &Target,
    options: &Options,
    verb: &mut Verb<'_>,
) -> Result<(Identity, Report), Error> {
    let budget = options.max_calls;
    let (context, cluster, masters, discovery) = match target {
        Target::Registered(context) => {
            let request = context.request();
            if verb.brokers() && !matches!(session.check_context_identity(request).await, Ok(DoctorStatus::Passed)) {
                return Err(Error::Unavailable("Could not verify the pinned Broker inventory."));
            }
            let pins = request
                .masters()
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
                usize::from(verb.brokers()),
            )
        }
        Target::AdHoc(_) => {
            let mut all = session
                .cluster_master_inventory()
                .await
                .map_err(|_| Error::Unavailable("Could not discover the cluster master inventory."))?;
            let name = options
                .target
                .choose(all.keys().cloned().collect())
                .map_err(Error::Target)?;
            let pins = all
                .remove(&name)
                .filter(|p| !p.is_empty())
                .ok_or(Error::Unavailable("No master available in the selected cluster."))?;
            if let Verb::Ls { plan, kind, .. } = verb {
                plan.prepare(Some(pins.len()), budget - usize::from(*kind != Kind::Brokers))?;
            }
            (None, name, pins, 1)
        }
    };
    let mut scope = Scope {
        cluster,
        masters,
        remaining: budget - discovery,
        now_millis: chrono::Utc::now().timestamp_millis(),
    };
    let report = verb.run(session, &mut scope).await?;
    let identity = Identity {
        cluster: scope.cluster,
        registered: context.is_some(),
        context,
    };
    Ok((identity, report))
}
