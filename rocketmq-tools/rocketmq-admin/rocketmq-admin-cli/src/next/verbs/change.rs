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

//! Execution boundary for create, delete and one-off commands. Each observation
//! uses a read session. Only a durable operation intent can invoke an effect.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, IsTerminal};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rocketmq_admin_core::core::config_state::{
    ConditionalObject, ConditionalReview, ConditionalState, ConfigStateQueryAdmin, MAX_CONFIG_STATE_BROKERS,
};
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::mutation_client_adapter::MutationAdminBuilder;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, DoctorStatus, ReadAdminSession};
use rocketmq_runtime::RuntimeConfig;

use super::{rm::usage::Usage, set};
use crate::next::Address;
use crate::next::address::Object;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::ops::{
    self, BrokerResult, Outcome, Results,
    writer::{Annotation, Recorded},
};
use crate::next::plan::{Digest, Plan};
use crate::next::query::context_error;
use crate::next::reads::{Error, HealthInventory, Scope, Source};
use crate::next::render::Format;
use crate::next::target::{Target, TargetOptions};
use crate::rocketmq_cli::{with_change_client, with_preview_client};

mod legacy;
mod output;
pub(in crate::next) use legacy::{guide, set_legacy};

#[derive(clap::Args)]
pub(super) struct Options {
    /// Registered context. Must agree with the address prefix.
    #[arg(long, value_name = "NAME")]
    pub(super) context: Option<String>,
    /// Private contexts.toml file.
    #[arg(long, value_name = "PATH")]
    pub(super) context_file: Option<PathBuf>,
    /// Require the selected context to name this cluster.
    #[arg(long, value_name = "NAME")]
    pub(super) cluster: Option<String>,
    /// Confirm the reviewed plan and perform the operation.
    #[arg(long)]
    pub(super) apply: bool,
    /// Digest from a prior preview. Required in scripts (6 to 64 hex digits).
    #[arg(long, requires = "apply", value_name = "DIGEST")]
    pub(super) expect: Option<String>,
    #[command(flatten)]
    pub(super) annotation: Annotation,
    /// Maximum call budget across all targets and checks.
    #[arg(long, value_name="N",default_value_t=DEFAULT_MAX_CALLS)]
    pub(super) max_calls: usize,
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
}

pub(super) fn builder(
    client: Arc<ClientRuntime>,
    context: &NamedContext,
    credentials: Option<AdminCredentials>,
) -> MutationAdminBuilder {
    let builder = MutationAdminBuilder::new(client)
        .namesrv_addr(context.request().nameserver())
        .vip_channel_enabled(false)
        .timeout_millis(2_000);
    let mut builder = if context.requires_tls() {
        builder.require_verified_tls()
    } else {
        builder.use_tls(false)
    };
    if let Some(credentials) = credentials {
        builder = builder.credentials(credentials);
    }
    builder
}

pub(super) fn select(context: &NamedContext, brokers: &[String]) -> Result<Vec<String>, Error> {
    let selection = brokers.iter().map(String::as_str).collect::<BTreeSet<_>>();
    let names = context
        .request()
        .masters()
        .filter(|n| selection.is_empty() || selection.contains(*n))
        .map(str::to_string)
        .collect::<Vec<_>>();
    if !(1..=MAX_CONFIG_STATE_BROKERS).contains(&names.len()) || (!selection.is_empty() && names.len() != brokers.len())
    {
        return Err(Error::Usage(
            "Use --broker to choose at most 64 distinct registered Brokers.",
        ));
    }
    Ok(names)
}

pub(super) type States = BTreeMap<String, ConditionalReview>;

pub(super) fn unsupported(states: &States) -> bool {
    states.values().any(|row| {
        matches!(
            row.state,
            ConditionalState::Unsupported | ConditionalState::UnsupportedTopicType | ConditionalState::StaticTopic
        )
    })
}

pub(super) fn pinned_scope(context: &NamedContext, remaining: usize) -> Scope {
    let request = context.request();
    Scope {
        cluster: request.cluster().into(),
        masters: request
            .masters()
            .filter_map(|n| request.master_address(n).map(|a| (n.into(), a.into())))
            .collect(),
        without_master: BTreeSet::new(),
        health: HealthInventory::Registered,
        source: Source::Live,
        remaining,
        truncated: false,
        now_millis: chrono::Utc::now().timestamp_millis(),
    }
}

pub(super) struct Inspection<'a> {
    pub(super) client: Arc<ClientRuntime>,
    pub(super) context: &'a NamedContext,
    pub(super) reader: &'a mut ReadAdminSession,
    pub(super) scope: Scope,
}

impl<'a> Inspection<'a> {
    pub(super) async fn open(
        client: Arc<ClientRuntime>,
        context: &'a NamedContext,
        reader: &'a mut ReadAdminSession,
        remaining: usize,
    ) -> Result<Self, Error> {
        let request = context.request();
        let remaining = remaining.checked_sub(1).ok_or(Error::Budget)?;
        if !matches!(reader.check_context_identity(request).await, Ok(DoctorStatus::Passed)) {
            return Err(Error::InventoryChanged);
        }
        Ok(Self {
            client,
            context,
            reader,
            scope: pinned_scope(context, remaining),
        })
    }

    pub(super) async fn read(&mut self, names: &[String], object: &ConditionalObject) -> Result<States, Error> {
        let cost = if matches!(object, ConditionalObject::Broker) {
            1
        } else {
            2
        };
        self.scope.charge(cost * names.len())?;
        let mut states = States::new();
        for name in names {
            let endpoint = self
                .context
                .request()
                .master_address(name)
                .ok_or(Error::InventoryChanged)?;
            let row = self
                .reader
                .query_conditional_review_at(endpoint, object)
                .await
                .map_err(|_| Error::Unavailable("Could not verify conditional state on every selected Broker."))?;
            states.insert(name.clone(), row);
        }
        Ok(states)
    }
}

pub(super) struct Proposal<W> {
    pub(super) plan: Plan,
    pub(super) usage: Option<Usage>,
    pub(super) blocked: Option<&'static str>,
    pub(super) work: W,
    pub(super) write_calls: usize,
}

impl<W> Proposal<W> {
    pub(super) fn new(plan: Plan, work: W, write_calls: usize) -> Self {
        Self {
            plan,
            work,
            write_calls,
            usage: None,
            blocked: None,
        }
    }

    fn check(&self) -> Result<(), Error> {
        self.plan.require_executable()?;
        if let Some(reason) = self.blocked {
            return Err(Error::Usage(reason));
        }
        Ok(())
    }
}

pub(super) struct Execution<'a> {
    pub(super) client: Arc<ClientRuntime>,
    pub(super) context: &'a NamedContext,
    pub(super) reader: &'a mut ReadAdminSession,
    pub(super) credentials: Option<AdminCredentials>,
}

impl Execution<'_> {
    pub(super) fn builder(&self) -> MutationAdminBuilder {
        builder(self.client.clone(), self.context, self.credentials.clone())
    }
}

pub(super) struct ResultSet {
    pub(super) rows: Results,
    pub(super) stopped: Option<&'static str>,
}

impl ResultSet {
    pub(super) fn pending(plan: &Plan) -> Self {
        let rows = plan
            .review
            .brokers
            .keys()
            .map(|n| {
                (
                    n.clone(),
                    BrokerResult {
                        outcome: Outcome::NotAttempted,
                        version: None,
                    },
                )
            })
            .collect();
        Self { rows, stopped: None }
    }

    pub(super) fn stop(&mut self, name: &str, reason: &'static str) {
        self.rows.insert(
            name.to_owned(),
            BrokerResult {
                outcome: Outcome::Failed,
                version: None,
            },
        );
        self.stopped = Some(reason);
    }
}

pub(super) trait Command {
    type Work;
    const VERB: &'static str;
    fn address(&self) -> &Address;
    async fn inspect(&self, input: &mut Inspection<'_>) -> Result<Proposal<Self::Work>, Error>;
    /// Check requirements that are visible only in a supervised session.
    /// Do this for the entire batch before publishing the first intent.
    async fn precheck(&self, _exec: &Execution<'_>, _plan: &Plan) -> Result<(), Error> {
        Ok(())
    }
    async fn execute(&self, exec: &mut Execution<'_>, plan: &Plan, work: Self::Work) -> ResultSet;
}

struct Batch<W> {
    items: Vec<Proposal<W>>,
    digest: Digest,
    remaining: usize,
}

impl<W> Batch<W> {
    fn check(&self) -> Result<(), Error> {
        for item in &self.items {
            item.check()?;
        }
        Ok(())
    }
}

async fn observe<C: Command>(
    jobs: &[C],
    client: Arc<ClientRuntime>,
    context: &NamedContext,
    reader: &mut ReadAdminSession,
    limit: usize,
) -> Result<Batch<C::Work>, Error> {
    let mut input = Inspection::open(client, context, reader, limit).await?;
    let mut items = Vec::with_capacity(jobs.len());
    for job in jobs {
        items.push(Box::pin(job.inspect(&mut input)).await?);
    }
    let digest = match items.as_slice() {
        [item] => item.plan.digest().clone(),
        _ => Digest::of(&items.iter().map(|item| item.plan.digest().full()).collect::<Vec<_>>())?,
    };
    Ok(Batch {
        items,
        digest,
        remaining: input.scope.remaining,
    })
}

type Applied = Vec<Recorded<ResultSet>>;

async fn apply<C: Command>(
    options: &Options,
    jobs: &[C],
    client: Arc<ClientRuntime>,
    context: &NamedContext,
    path: &Path,
    approved: &Batch<C::Work>,
) -> Result<Applied, Error> {
    let (mut reader, credentials) = Box::pin(context.open(client.clone())).await.map_err(context_error)?;
    let result = async {
        // Re-read the entire selection after confirmation, before any intent.
        let batch = observe(jobs, client.clone(), context, &mut reader, approved.remaining).await?;
        batch.check()?;
        if batch.digest != approved.digest {
            return Err(Error::Usage("The reviewed plan changed. Preview the operation again."));
        }
        if batch.items.iter().map(|p| p.write_calls).sum::<usize>() > batch.remaining {
            return Err(Error::Budget);
        }
        let mut exec = Execution {
            client: client.clone(),
            context,
            reader: &mut reader,
            credentials,
        };
        for (job, item) in jobs.iter().zip(&batch.items) {
            Box::pin(job.precheck(&exec, &item.plan)).await?;
        }
        let lane = client.service_context().storage_io();
        let mut results = Vec::new();
        for (job, Proposal { plan, work, .. }) in jobs.iter().zip(batch.items) {
            let recorded = options
                .annotation
                .record(lane, path, &plan, |_| async {
                    let output = Box::pin(job.execute(&mut exec, &plan, work)).await;
                    (output.rows.clone(), output)
                })
                .await;
            let record = match recorded {
                Ok(r) => r,
                Err(e) if results.is_empty() => return Err(e.into()),
                // Earlier receipts still belong in the output. No later
                // object in this file may run after an intent failure.
                Err(_) => break,
            };
            let stop = record.output.stopped.is_some() || !record.saved;
            results.push(record);
            if stop {
                break;
            }
        }
        Ok(results)
    }
    .await;
    Box::pin(reader.shutdown()).await;
    result
}

impl Options {
    pub(super) fn validate(&self) -> Result<(), Error> {
        if !self.apply && self.annotation.has_note() {
            return Err(Error::Usage("Use --note only with --apply."));
        }
        if self.apply {
            match self.expect.as_deref() {
                Some(prefix) => Digest::validate_prefix(prefix)?,
                None if !io::stdin().is_terminal() => {
                    return Err(Error::Usage(
                        "Scripts must supply --apply --expect DIGEST from a preview.",
                    ));
                }
                None => {}
            }
            if io::stdin().is_terminal() && !io::stderr().is_terminal() {
                return Err(Error::Usage("Interactive confirmation requires a terminal on stderr."));
            }
        }
        if self.max_calls == 0 {
            return Err(Error::Budget);
        }
        Ok(())
    }

    pub(super) fn context(&self, address: &Address) -> Result<NamedContext, Error> {
        registered(
            address,
            self.context.clone(),
            self.context_file.clone(),
            self.cluster.clone(),
        )
    }

    pub(super) fn drive<C: Command>(&self, runtime: RuntimeConfig, jobs: &[C]) -> Result<i32, Error> {
        self.validate()?;
        let first = jobs.first().ok_or(Error::Usage("Provide at least one object."))?;
        let context = self.context(first.address())?;
        if jobs
            .iter()
            .any(|job| job.address().environment().is_some_and(|name| name != context.name()))
        {
            return Err(Error::Usage("All destinations must use the same registered context."));
        }
        let context = &context;
        let batch = with_preview_client(runtime.clone(), |client| async move {
            let (mut reader, _) = Box::pin(context.open(client.clone())).await.map_err(context_error)?;
            let batch = observe(jobs, client, context, &mut reader, self.max_calls).await;
            Box::pin(reader.shutdown()).await;
            batch
        })
        .map_err(|_| Error::Unavailable("Read runtime failed."))??;
        if !self.apply {
            return output::preview(C::VERB, context, &batch, self.output);
        }
        batch.check()?;
        if let Some(expected) = &self.expect {
            batch.digest.check_prefix(expected)?;
        }
        if io::stdin().is_terminal() {
            for (job, item) in jobs.iter().zip(&batch.items) {
                let name = match job.address().object() {
                    Object::Topic(n) | Object::Group(n) | Object::Broker { name: n, .. } | Object::Cluster(n) => n,
                    _ => return Err(Error::Usage("Unsupported confirmation target.")),
                };
                if !set::confirm(item, name) {
                    return output::cancel(C::VERB, context, &batch, self.output);
                }
            }
        }
        let path = ops::write_path(context, self.context_file.as_deref())?;
        let (outcome, clean) = with_change_client(runtime, |client| apply(self, jobs, client, context, &path, &batch))
            .map_err(|_| Error::Unavailable("The change runtime could not start."))?;
        output::applied(C::VERB, context, &batch, &outcome?, clean, self.output)
    }
}

pub(super) fn registered(
    address: &Address,
    context: Option<String>,
    file: Option<PathBuf>,
    cluster: Option<String>,
) -> Result<NamedContext, Error> {
    match TargetOptions::for_plan(address, context, file, cluster).map_err(Error::Target)? {
        Target::Registered(context) => Ok(context),
        Target::AdHoc(_) => Err(Error::Usage("A registered context is required.")),
    }
}
