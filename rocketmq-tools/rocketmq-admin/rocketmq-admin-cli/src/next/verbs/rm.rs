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

//! Destructive operations have no server-side compare-and-delete. Check
//! use before approval, again after it, and immediately before dispatch.

mod delete;
pub(super) mod usage;

use super::change::{self, Command, Execution, Inspection, Options, Proposal, ResultSet};
use crate::next::Address;
use crate::next::address::{NameServer, Object};
use crate::next::ops::Outcome;
use crate::next::plan::{
    Digest, Plan,
    operation::{self, Action},
};
use crate::next::reads::Error;
use crate::next::render::Format;
use rocketmq_admin_core::core::config_state::{ConditionalObject, ConditionalState};
use rocketmq_runtime::RuntimeConfig;
use std::collections::BTreeMap;

const IN_USE: &str = "Online clients, recent writes or incomplete usage evidence. Review with --even-if-in-use.";

#[derive(clap::Args)]
#[command(
    after_help = "The default is a read-only preview. Deletion removes data and offsets. There is no automatic undo.\n  rocketmq-rs rm prod:topic/Orders\n  rocketmq-rs rm prod:group/orders --even-if-in-use\nUsage is checked again after confirmation. The Broker has no conditional delete. NameServer routes may remain."
)]
pub(in crate::next) struct Rm {
    /// Topic or consumer group to remove.
    address: Address,
    /// Accept online clients, writes in the last ten minutes or unknown usage.
    #[arg(long)]
    even_if_in_use: bool,
    /// Limit removal to these registered primary Brokers. Repeat up to 64 times.
    #[arg(long = "broker", value_name = "NAME")]
    brokers: Vec<String>,
    /// Group for the legacy cold-flow preview.
    #[arg(long, value_name = "NAME")]
    group: Option<String>,
    #[command(flatten)]
    options: Options,
}

impl Rm {
    pub(in crate::next) fn output(&self) -> Format {
        self.options.output
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        self.options.validate()?;
        let legacy = match (self.address.object(), self.address.facet()) {
            (Object::User(_), None) => Some("deleteUser"),
            (Object::Acl(_), None) => Some("deleteAcl"),
            (Object::NameServer(NameServer::KeyValue { .. }), None) => Some("deleteKvConfig"),
            (Object::Broker { .. }, Some("cold-flow")) => {
                let name = self
                    .group
                    .as_ref()
                    .ok_or(Error::Usage("Use --group with a cold-flow preview."))?;
                ConditionalObject::Group(name.clone())
                    .validate()
                    .map_err(|_| Error::Usage("Invalid group."))?;
                Some("removeColdDataFlowCtrGroupConfig")
            }
            _ => None,
        };
        if self.group.is_some() && self.address.facet() != Some("cold-flow") {
            return Err(Error::Usage("Use --group only with a cold-flow preview."));
        }
        if let Some(legacy) = legacy {
            if self.even_if_in_use || !self.brokers.is_empty() {
                return Err(Error::Usage(
                    "Only Topic and group removals accept usage overrides and Broker selection.",
                ));
            }
            let context = self.options.context(&self.address)?;
            return change::guide("rm", &context, &self.address, legacy, self.options.apply, self.output());
        }
        operation::object(&self.address)?;
        self.options.drive(runtime, std::slice::from_ref(self))
    }
}

pub(super) struct Check {
    object: ConditionalObject,
    queues: BTreeMap<String, u32>,
    binding: Option<Digest>,
    calls: usize,
}

impl Command for Rm {
    type Work = Check;
    const VERB: &'static str = "rm";
    fn address(&self) -> &Address {
        &self.address
    }

    async fn inspect(&self, input: &mut Inspection<'_>) -> Result<Proposal<Check>, Error> {
        let object = operation::object(&self.address)?;
        let names = change::select(input.context, &self.brokers)?;
        let states = input.read(&names, &object).await?;
        let action = Action::Rm {
            even_if_in_use: self.even_if_in_use,
        };
        let mut check = Check {
            object,
            queues: BTreeMap::new(),
            binding: None,
            calls: 0,
        };
        let topic = matches!(check.object, ConditionalObject::Topic(_));
        if change::unsupported(&states) {
            let command = if topic { "deleteTopic" } else { "deleteSubGroup" };
            let plan = Plan::action(input.context, &self.address, action, None, states, Some(command))?;
            return Ok(Proposal::new(plan, check, 0));
        }
        for (name, entry) in &states {
            match &entry.state {
                ConditionalState::Topic { config, .. } => {
                    check
                        .queues
                        .insert(name.clone(), config.read_queue_nums.max(config.write_queue_nums));
                }
                ConditionalState::Group { .. } => {}
                ConditionalState::Absent => {
                    return Err(Error::Missing(
                        "The object is absent on a selected Broker. Check the scope with --broker.",
                    ));
                }
                _ => return Err(Error::Unavailable("Cannot verify the configuration before deletion.")),
            }
        }
        // --broker narrows the deletion, not the evidence. Pinned stats
        // cover every primary, including hosts outside the deletion plan.
        if topic && states.len() < input.scope.masters.len() {
            let others = input
                .scope
                .masters
                .keys()
                .filter(|name| !states.contains_key(*name))
                .cloned()
                .collect::<Vec<_>>();
            for name in others {
                let count = match input.read(std::slice::from_ref(&name), &check.object).await {
                    Ok(rows) => match &rows[&name].state {
                        ConditionalState::Absent => continue,
                        ConditionalState::Topic { config, .. } => config.read_queue_nums.max(config.write_queue_nums),
                        _ => 0,
                    },
                    Err(Error::Unavailable(_)) => 0,
                    Err(error) => return Err(error),
                };
                // A zero count makes usage unknown even if stats omit this Broker.
                check.queues.insert(name, count);
            }
        }
        let before = input.scope.remaining;
        let evidence = Box::pin(usage::inspect(
            input.reader,
            &mut input.scope,
            &self.address,
            &check.queues,
        ))
        .await?;
        check.calls = 1 + before - input.scope.remaining;
        check.binding = Some(evidence.binding()?);
        let plan = Plan::action(
            input.context,
            &self.address,
            action,
            check.binding.clone(),
            states,
            None,
        )?;
        let write_calls = (check.calls + 7) * names.len();
        Ok(Proposal {
            plan,
            work: check,
            write_calls,
            blocked: (evidence.in_use() && !self.even_if_in_use).then_some(IN_USE),
            usage: Some(evidence),
        })
    }

    async fn execute(&self, exec: &mut Execution<'_>, plan: &Plan, mut check: Check) -> ResultSet {
        let mut result = ResultSet::pending(plan);
        // Both the intent and earlier deletions can take time. Recheck the
        // remaining inventory before each removal, excluding only verified
        // deletions. The full registered inventory is still checked on open.
        for (index, (name, before)) in plan.states().iter().enumerate() {
            let last = async {
                let mut input = Inspection::open(exec.client.clone(), exec.context, exec.reader, check.calls).await?;
                for removed in plan.states().keys().take(index) {
                    input.scope.masters.remove(removed);
                }
                let now = Box::pin(usage::inspect(
                    input.reader,
                    &mut input.scope,
                    &self.address,
                    &check.queues,
                ))
                .await?;
                // A previous removal can eliminate the last active reference.
                Ok::<_, Error>(
                    (index > 0 && !now.in_use())
                        || ((!now.in_use() || self.even_if_in_use) && Some(now.binding()?) == check.binding),
                )
            }
            .await;
            if !matches!(last, Ok(true)) {
                result.stopped = Some(if index == 0 {
                    "Usage changed or could not be checked again. Nothing was deleted."
                } else {
                    "Usage changed or could not be checked again. Remaining deletions stopped."
                });
                break;
            }
            let row = Box::pin(delete::remove(
                exec.builder(),
                exec.context,
                name,
                &check.object,
                before,
                exec.reader,
            ))
            .await;
            result.rows.insert(name.clone(), row);
            if row.outcome != Outcome::Verified {
                result.stopped = Some(if row.outcome == Outcome::Failed {
                    "The last configuration check failed. Deletion was not sent."
                } else {
                    "The deletion was not confirmed. Inspect the remaining configuration."
                });
                break;
            }
            check.queues.remove(name);
        }
        result
    }
}
