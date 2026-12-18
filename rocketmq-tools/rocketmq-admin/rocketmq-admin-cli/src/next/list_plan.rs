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

//! Preview the read plan before any runtime, credentials or discovery.

use std::ffi::OsString;
use std::fmt;
use std::io::Write;

use clap::{ArgGroup, Parser};
use rocketmq_error::CliExitCode;

use super::Address;
use super::columns::Kind;
use super::filter::{DEFAULT_MAX_CALLS, Plan, Sizes};
use super::target::{TargetOptions, write_result};

#[derive(Parser)]
#[command(
    bin_name = "rocketmq-rs ls",
    about = "List queryable columns or explain a query offline",
    group(ArgGroup::new("mode").required(true).args(["columns", "explain"])),
    after_help = "Unknown counts stay symbolic. Use --context or an address prefix to count pinned Brokers.\n\n\
                  Examples\n  rocketmq-rs ls queues --columns\n  \
                  rocketmq-rs ls groups --explain --where 'lag > 10000' --broker-count 10"
)]
struct ListPlan {
    #[arg(value_enum)]
    kind: Kind,
    /// Show column names, types, read methods and costs.
    #[arg(long)]
    columns: bool,
    /// Show the execution order and call budget without sending requests.
    #[arg(long)]
    explain: bool,
    /// Validate a scope address such as group/orders or prod:group/orders.
    #[arg(long, value_name = "ADDRESS")]
    on: Option<Address>,
    /// SQL92 condition to plan.
    #[arg(long = "where", value_name = "SQL92", conflicts_with = "columns")]
    condition: Option<String>,
    /// Maximum number of calls the query may make.
    #[arg(long, value_name = "N", conflicts_with = "columns", default_value_t = DEFAULT_MAX_CALLS)]
    max_calls: usize,
    /// Number of Brokers in the target cluster.
    #[arg(long, value_name = "N", conflicts_with = "columns")]
    broker_count: Option<usize>,
    /// Upper bound on objects before filtering.
    #[arg(long, value_name = "N", conflicts_with = "columns")]
    object_count: Option<usize>,
    /// Upper bound on clients to query.
    #[arg(long, value_name = "N", conflicts_with = "columns")]
    client_count: Option<usize>,
    #[command(flatten)]
    target: TargetOptions,
}

pub(crate) fn list_plan(args: &[OsString]) -> i32 {
    let request = match ListPlan::try_parse_from(args) {
        Ok(request) => request,
        Err(error) if error.kind() == clap::error::ErrorKind::DisplayHelp => {
            return write_result(&error.to_string(), 0);
        }
        // Clap errors can contain rejected arguments, including SQL literals.
        Err(_) => return usage("Use either --columns or --explain. Run 'rocketmq-rs ls --help' for options."),
    };
    let plan = if request.columns {
        None
    } else {
        match Plan::compile(request.kind, request.condition.as_deref(), request.max_calls) {
            Ok(plan) => Some(plan),
            Err(error) => return usage(error),
        }
    };
    let pinned = match request.target.offline_brokers(request.on.as_ref(), request.explain) {
        Ok(count) => count,
        Err(error) => return usage(error),
    };
    let Some(plan) = plan else {
        return write_result(&request.kind.table(), 0);
    };
    if let (Some(expected), Some(count)) = (pinned, request.broker_count)
        && expected != count
    {
        return usage("--broker-count must match the registered context's pinned Broker count.");
    }
    let sizes = Sizes {
        brokers: pinned.or(request.broker_count),
        objects: request.object_count,
        clients: request.client_count,
    };
    match plan.explain(sizes) {
        Ok(text) => write_result(&text, 0),
        Err(error) => usage(error),
    }
}

fn usage(error: impl fmt::Display) -> i32 {
    let _ = writeln!(std::io::stderr().lock(), "ERROR  {error}");
    CliExitCode::USAGE.as_i32()
}
