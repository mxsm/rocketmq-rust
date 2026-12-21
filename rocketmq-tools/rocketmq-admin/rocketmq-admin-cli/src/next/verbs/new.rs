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

//! Conditional creation. The source never supplies credentials, versions,
//! attributes, endpoints or an update capability to the destination.

pub(super) mod create;
mod file;

use std::collections::BTreeMap;
use std::path::PathBuf;

use rocketmq_admin_core::core::config_state::{
    ConditionalObject, ConditionalReview, ConditionalState, ConfigStateQueryAdmin,
};
use rocketmq_admin_core::core::topic::TopicUpdateOutcome;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::DoctorStatus;
use rocketmq_runtime::RuntimeConfig;

use super::change::{self, Command, Execution, Inspection, Options, Proposal, ResultSet, States};
use crate::next::Address;
use crate::next::address::Object;
use crate::next::ops::{BrokerResult, Outcome};
use crate::next::plan::{
    Plan, Value,
    operation::{self, Action},
};
use crate::next::query::context_error;
use crate::next::reads::Error;
use crate::next::render::Format;

#[derive(clap::Args)]
#[command(
    after_help = "Only creates missing Topics and groups. Review all per-Broker defaults before applying.\n  rocketmq-rs new prod:topic/Orders write-queues=8\n  rocketmq-rs new prod:group/orders --like test:group/template\n  rocketmq-rs new --context prod -f topics.yaml\nThe file is a YAML or JSON list of address, optional like and fields mappings. An existing destination stops the batch. No automatic rollback."
)]
pub(in crate::next) struct New {
    /// Destination Topic or group. Omit with --file.
    #[arg(required_unless_present = "file")]
    address: Option<Address>,
    /// Basic configuration to override after defaults or --like.
    #[arg(value_name = "FIELD=VALUE", requires = "address")]
    fields: Vec<String>,
    /// Copy basic fields from another registered Topic or group of the same kind.
    #[arg(long, value_name = "ADDRESS", requires = "address")]
    like: Option<Address>,
    /// YAML or JSON creation list. All destinations must use the same context.
    #[arg(short='f',long,value_name="PATH",conflicts_with_all=["address","fields","like"])]
    file: Option<PathBuf>,
    /// Select a destination primary by logical name. Repeat for up to 64.
    #[arg(long = "broker", value_name = "NAME")]
    brokers: Vec<String>,
    #[command(flatten)]
    options: Options,
}

struct Template {
    context: NamedContext,
    object: ConditionalObject,
    address: String,
}

struct Create<'a> {
    address: Address,
    object: ConditionalObject,
    source: Option<Template>,
    fields: BTreeMap<String, Value>,
    brokers: &'a [String],
}

impl New {
    pub(in crate::next) fn output(&self) -> Format {
        self.options.output
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        self.options.validate()?;
        let rows = if let Some(path) = &self.file {
            file::load(path)?
        } else {
            let address = self
                .address
                .as_ref()
                .ok_or(Error::Usage("Supply an address or --file."))?;
            if matches!(address.object(), Object::Acl(_) | Object::User(_)) && !address.has_facet() {
                let context = self.options.context(address)?;
                if let Some(source) = &self.like {
                    if source.has_facet()
                        || std::mem::discriminant(source.object()) != std::mem::discriminant(address.object())
                    {
                        return Err(Error::Usage("Use --like with the same kind of object."));
                    }
                    self.source_context(source, &context)?;
                }
                let legacy = match (address.object(), self.like.is_some()) {
                    (Object::User(_), false) => "createUser",
                    (Object::User(_), true) => "copyUser",
                    (_, false) => "createAcl",
                    (_, true) => "copyAcl",
                };
                return change::guide("new", &context, address, legacy, self.options.apply, self.output());
            }
            vec![file::Row {
                address: address.clone(),
                fields: self.fields.clone(),
                like: self.like.clone(),
            }]
        };
        let first = rows.first().ok_or(Error::Usage("Empty creation list."))?;
        let context = self.options.context(&first.address)?;
        change::select(&context, &self.brokers)?;
        let mut jobs = Vec::with_capacity(rows.len());
        for row in rows {
            let object = operation::object(&row.address)?;
            let source = if let Some(address) = row.like {
                let other = operation::object(&address)?;
                if std::mem::discriminant(&object) != std::mem::discriminant(&other) {
                    return Err(Error::Usage("Use --like with the same kind of object."));
                }
                let source = self.source_context(&address, &context)?;
                Some(Template {
                    address: format!("{}:{}", source.name(), address.object()),
                    object: other,
                    context: source,
                })
            } else {
                None
            };
            let fields = operation::parse_fields(&object, &row.fields)?;
            jobs.push(Create {
                address: row.address,
                object,
                source,
                fields,
                brokers: &self.brokers,
            });
        }
        self.options.drive(runtime, &jobs)
    }

    fn source_context(&self, address: &Address, destination: &NamedContext) -> Result<NamedContext, Error> {
        match address.environment() {
            Some(name) if name != destination.name() => {
                change::registered(address, None, self.options.context_file.clone(), None)
            }
            _ => Ok(destination.clone()),
        }
    }
}

impl Template {
    async fn read(&self, input: &mut Inspection<'_>) -> Result<States, Error> {
        let names = change::select(&self.context, &[])?;
        if self.context.name() == input.context.name() {
            return input.read(&names, &self.object).await;
        }
        let (mut source, _) = Box::pin(self.context.open(input.client.clone()))
            .await
            .map_err(context_error)?;
        let result = async {
            let mut session =
                Inspection::open(input.client.clone(), &self.context, &mut source, input.scope.remaining).await?;
            let states = session.read(&names, &self.object).await?;
            input.scope.remaining = session.scope.remaining;
            Ok(states)
        }
        .await;
        Box::pin(source.shutdown()).await;
        result
    }
}

fn source_for<'a>(sources: &'a States, name: &str) -> Result<&'a ConditionalState, Error> {
    let mut present = sources
        .iter()
        .filter(|(_, v)| !matches!(v.state, ConditionalState::Absent));
    if let Some((_, state)) = present.clone().find(|(broker, _)| broker.as_str() == name) {
        return Ok(&state.state);
    }
    let (_, first) = present
        .next()
        .ok_or(Error::Missing("The --like source does not exist."))?;
    if present.any(|(_, other)| !create::matches(&first.state, &other.state)) {
        return Err(Error::Usage(
            "The source Brokers differ and there is no matching logical Broker. Choose an unambiguous source.",
        ));
    }
    Ok(&first.state)
}

fn ordered_topic(state: &ConditionalState) -> bool {
    matches!(state, ConditionalState::Topic { config, .. } if config.order)
}

impl Command for Create<'_> {
    type Work = ();
    const VERB: &'static str = "new";
    fn address(&self) -> &Address {
        &self.address
    }

    async fn inspect(&self, input: &mut Inspection<'_>) -> Result<Proposal<()>, Error> {
        let names = change::select(input.context, self.brokers)?;
        let mut states = input.read(&names, &self.object).await?;
        let action = Action::New {
            like: self.source.as_ref().map(|s| s.address.clone()),
        };
        let legacy = if matches!(self.object, ConditionalObject::Topic(_)) {
            "updateTopic"
        } else {
            "updateSubGroup"
        };
        let mut incompatible = change::unsupported(&states);
        if !incompatible && states.values().any(|s| s.state != ConditionalState::Absent) {
            return Err(Error::Usage(
                "The destination already exists on a selected Broker. Use set to change it.",
            ));
        }
        let sources = match &self.source {
            Some(template) if !incompatible => {
                let sources = template.read(input).await?;
                incompatible = change::unsupported(&sources);
                Some(sources)
            }
            _ => None,
        };
        if !incompatible {
            let defaults = create::defaults(&self.object).ok_or(Error::Usage("Unsupported creation target."))?;
            for (name, state) in &mut states {
                let base = match &sources {
                    None => &defaults,
                    Some(rows) => source_for(rows, name)?,
                };
                *state = ConditionalReview {
                    state: operation::configure(&self.object, base, &self.fields)?,
                    group_attribute_keys: Vec::new(),
                };
            }
        }
        let plan = Plan::action(
            input.context,
            &self.address,
            action,
            None,
            states,
            incompatible.then_some(legacy),
        )?;
        // Broker preflight, recheck, CAS and conflict refresh, optional
        // order-map reads plus independent inventory and state verification.
        let ordered = plan.states().values().filter(|state| ordered_topic(state)).count();
        Ok(Proposal::new(plan, (), 14 * names.len() + 5 * ordered))
    }

    async fn precheck(&self, exec: &Execution<'_>, plan: &Plan) -> Result<(), Error> {
        // Only the supervised Topic review can read the order map. Never
        // let a later ordered Topic needing a NameServer update surprise
        // operators after the first object in a file has already been sent.
        for (name, state) in plan.states().iter().filter(|(_, state)| ordered_topic(state)) {
            let seal = Box::pin(create::preflight(
                exec.builder(),
                exec.context,
                name,
                &self.object,
                state,
            ))
            .await
            .map_err(|reason| {
                if reason == create::ORDER {
                    Error::LegacyCommand("updateOrderConf")
                } else {
                    Error::Unavailable(reason)
                }
            })?;
            Box::pin(seal.close()).await;
        }
        Ok(())
    }

    async fn execute(&self, exec: &mut Execution<'_>, plan: &Plan, (): ()) -> ResultSet {
        let mut result = ResultSet::pending(plan);
        let mut prepared = Vec::with_capacity(plan.states().len());
        for (name, desired) in plan.states() {
            match Box::pin(create::preflight(
                exec.builder(),
                exec.context,
                name,
                &self.object,
                desired,
            ))
            .await
            {
                Ok(seal) => prepared.push((name, desired, seal)),
                Err(reason) => {
                    result.stop(name, reason);
                    break;
                }
            }
        }
        for (name, desired, seal) in prepared {
            if result.stopped.is_some() {
                Box::pin(seal.close()).await;
                continue;
            }
            let ack = Box::pin(seal.commit()).await;
            let pins = exec.context.request();
            let after = if matches!(exec.reader.check_context_identity(pins).await, Ok(DoctorStatus::Passed))
                && let Some(endpoint) = pins.master_address(name)
            {
                exec.reader
                    .query_conditional_state_at(endpoint, &self.object)
                    .await
                    .ok()
            } else {
                None
            };
            let outcome = match ack {
                TopicUpdateOutcome::Applied if after.as_ref().is_some_and(|s| create::matches(desired, s)) => {
                    Outcome::Verified
                }
                TopicUpdateOutcome::Conflict | TopicUpdateOutcome::Unchanged => Outcome::Failed,
                TopicUpdateOutcome::Failed if after == Some(ConditionalState::Absent) => Outcome::Failed,
                TopicUpdateOutcome::Failed | TopicUpdateOutcome::Unknown | TopicUpdateOutcome::Applied => {
                    Outcome::Unknown
                }
            };
            result.rows.insert(
                name.clone(),
                BrokerResult {
                    outcome,
                    version: after.as_ref().and_then(operation::version),
                },
            );
            if outcome != Outcome::Verified {
                result.stopped = Some(if outcome == Outcome::Failed {
                    "Expected-absent creation was refused."
                } else {
                    "Could not verify creation. Inspect the current configuration."
                });
            }
        }
        result
    }
}
