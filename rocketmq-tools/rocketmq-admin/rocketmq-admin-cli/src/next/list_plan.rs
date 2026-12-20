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

//! The same list options drive the offline plan and a live query.

use clap::Args;

use super::Address;
use super::address::Object;
use super::columns::Kind;
use super::filter::{Plan, Sizes};
use super::query::Options;
use super::reads::Error;

#[derive(Args)]
#[command(
    after_help = "Unknown counts stay symbolic. Use --context or an address prefix to count pinned Brokers.\n\n\
                  Examples\n  rocketmq-rs ls queues --columns\n  \
                  rocketmq-rs ls groups --explain --where 'lag > 10000' --broker-count 10\n  \
                  rocketmq-rs ls clients --on group/orders --context prod\n  \
                  rocketmq-rs ls topics --on lab:"
)]
pub(super) struct ListPlan {
    #[arg(value_enum)]
    pub(super) kind: Kind,
    /// Show column names, types, read methods and costs without sending requests.
    #[arg(long,conflicts_with_all=["explain","condition","max_calls","at"])]
    pub(super) columns: bool,
    /// Show the execution order and call budget without sending requests.
    #[arg(long, conflicts_with = "at")]
    explain: bool,
    /// Select a context with NAME:, a group for clients or queues, or an object for local operations.
    #[arg(long, value_name = "ADDRESS")]
    pub(super) on: Option<Address>,
    /// SQL92 condition over the names from --columns.
    #[arg(long = "where", value_name = "SQL92")]
    condition: Option<String>,
    /// Number of Brokers to use for an offline estimate.
    #[arg(long, requires = "explain", value_name = "N")]
    broker_count: Option<usize>,
    /// Upper bound on objects before filtering.
    #[arg(long, requires = "explain", value_name = "N")]
    object_count: Option<usize>,
    /// Upper bound on clients to query.
    #[arg(long, requires = "explain", value_name = "N")]
    client_count: Option<usize>,
    #[command(flatten)]
    pub(super) options: Options,
}

impl ListPlan {
    pub(super) fn compile(&self) -> Result<Plan, Error> {
        Plan::compile(self.kind, self.condition.as_deref(), self.options.max_calls).map_err(Error::Plan)
    }

    pub(super) fn offline(&self, plan: &Plan) -> Result<Option<String>, Error> {
        if !self.columns && !self.explain {
            return Ok(None);
        }
        if self.kind == Kind::Ops {
            if self.broker_count.is_some() || self.object_count.is_some() || self.client_count.is_some() {
                return Err(Error::Usage("Local operations do not use cluster size estimates."));
            }
            return Ok(Some(if self.columns {
                self.kind.table()
            } else {
                "Read the private operation log, then filter locally. 0 RPCs.\n".to_owned()
            }));
        }
        let pinned = self
            .options
            .target
            .offline_brokers(self.on.as_ref(), self.explain)
            .map_err(Error::Target)?;
        if self.columns {
            return Ok(Some(self.kind.table()));
        }
        if let (Some(expected), Some(count)) = (pinned, self.broker_count)
            && expected != count
        {
            return Err(Error::Usage(
                "--broker-count must match the registered context's pinned Broker count.",
            ));
        }
        let sizes = Sizes {
            brokers: pinned.or(self.broker_count),
            objects: self.object_count,
            clients: self.client_count,
        };
        Ok(Some(plan.explain(sizes)?))
    }

    pub(super) fn group(&self) -> Result<Option<&str>, Error> {
        let scoped = matches!(self.kind, Kind::Clients | Kind::Queues);
        match self.on.as_ref().map(Address::object) {
            Some(Object::Group(name)) if scoped && !self.on.as_ref().is_some_and(Address::has_facet) => Ok(Some(name)),
            Some(Object::Environment) | None if !scoped => Ok(None),
            _ if scoped => Err(Error::Usage("Use --on group/<name> to list queues or clients.")),
            _ => Err(Error::Usage(
                "Use a context or an environment prefix to select the cluster.",
            )),
        }
    }
}
