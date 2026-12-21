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

//! The hidden shell protocol returns only complete, validated addresses, one per line.
//! Unknown targets, malformed input and unavailable inventory all mean no candidates.

use std::collections::BTreeSet;
use std::ffi::OsString;
use std::time::{Duration, Instant};

use clap::Parser;
use clap_complete::Shell;
use rocketmq_error::CliExitCode;
use rocketmq_runtime::RuntimeConfig;
use tokio::time::timeout_at;

use super::Address;
use super::address::Object;
use super::columns::Kind;
use super::query::{self, Options};
use super::render::Report;
use super::target::{TargetOptions, write_result};
use crate::rocketmq_cli::{with_preview_client, write_local_output};

mod scripts;

const LIMIT: Duration = Duration::from_millis(300);
// Allow for process startup and scheduling as well as owned teardown.
// A timed-out read still owns its session and must shut it down.
const RESERVE: Duration = Duration::from_millis(100);
const SHUTDOWN_BUDGET: Duration = Duration::from_millis(25);
const MAX_CANDIDATES: usize = 100;

pub(super) fn generate(shell: Shell) -> i32 {
    let mut command = query::command_tree();
    let mut output = Vec::new();
    clap_complete::generate(shell, &mut command, "rocketmq-rs", &mut output);
    let Ok(script) = String::from_utf8(output) else {
        return CliExitCode::SOFTWARE.as_i32();
    };
    let script = match shell {
        Shell::Bash => scripts::bash(script),
        Shell::PowerShell => scripts::powershell(script, &command),
        _ => return CliExitCode::USAGE.as_i32(),
    };
    write_result(&script, 0)
}

#[derive(Parser)]
struct Request {
    prefix: String,
    #[command(flatten)]
    target: TargetOptions,
}

// Reuse the address parser even for an empty name after the slash. The
// placeholder is used only for validation and never sent to the cluster.
fn selector(prefix: &str) -> Option<(Address, Kind)> {
    let address: Address = if prefix.ends_with('/') {
        format!("{prefix}x").parse().ok()?
    } else {
        prefix.parse().ok()?
    };
    let kind = inventory_kind(&address)?;
    Some((address, kind))
}

fn inventory_kind(address: &Address) -> Option<Kind> {
    if address.has_facet() {
        return None;
    }
    match address.object() {
        Object::Group(_) => Some(Kind::Groups),
        Object::Topic(_) => Some(Kind::Topics),
        Object::Broker { id: None, .. } => Some(Kind::Brokers),
        _ => None,
    }
}

fn candidates(report: Report, prefix: &str, address: &Address) -> String {
    let (env, local) = match address.environment() {
        Some(name) => prefix.split_at(name.len() + 1),
        None => ("", prefix),
    };
    let mut names = BTreeSet::new();
    for row in report.rows {
        let name = row.address;
        if name.starts_with(local) && name.parse::<Address>().is_ok_and(|a| inventory_kind(&a).is_some()) {
            names.insert(name);
            if names.len() > MAX_CANDIDATES {
                names.pop_last();
            }
        }
    }
    let mut output = String::new();
    for name in names {
        output.push_str(env);
        output.push_str(&name);
        output.push('\n');
    }
    output
}

fn lookup(args: &[OsString], mut runtime: RuntimeConfig, deadline: Instant) -> Option<String> {
    let request =
        Request::try_parse_from(std::iter::once(OsString::from("__complete")).chain(args.iter().cloned())).ok()?;
    let (address, kind) = selector(&request.prefix)?;
    let target = request.target.live(Some(&address)).ok()?;
    let options = Options::for_completion(request.target);
    let stop = deadline - RESERVE;
    if Instant::now() >= stop {
        return None;
    }
    // One interactive lookup doesn't need a worker per CPU. Client and
    // runtime shutdown share the reserve after the read has finished.
    runtime.worker_threads = 1;
    runtime.shutdown_timeout = runtime.shutdown_timeout.min(SHUTDOWN_BUDGET);
    let report = with_preview_client(runtime, |client| async {
        let end = tokio::time::Instant::from_std(stop);
        let mut session = timeout_at(end, Box::pin(query::open_session(client, &target)))
            .await
            .ok()?
            .ok()?;
        let result = timeout_at(
            end,
            Box::pin(query::completion_list(&mut session, &target, &options, kind)),
        )
        .await;
        Box::pin(session.shutdown()).await;
        result.ok()?.ok()
    })
    .ok()??;
    Some(candidates(report, &request.prefix, &address))
}

pub(crate) fn complete(args: &[OsString], runtime: RuntimeConfig) -> i32 {
    let deadline = Instant::now() + LIMIT;
    if let Some(output) = lookup(args, runtime, deadline)
        && Instant::now() < deadline
    {
        let _ = write_local_output(output.as_bytes());
    }
    0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::next::render::Record;

    #[test]
    fn only_simple_inventory_addresses_can_start_a_lookup() {
        for (prefix, kind) in [
            ("east:group/", Kind::Groups),
            ("topic/ord", Kind::Topics),
            ("broker/b", Kind::Brokers),
        ] {
            assert_eq!(selector(prefix).unwrap().1, kind);
        }
        for prefix in [
            "",
            "group",
            "group/orders/config",
            "topic/orders/",
            "broker/a:1",
            "cluster/",
            "east:cluster/prod-a",
            "msg/",
            "east:msg/Orders@broker-a:0#1",
            "client/a",
            "bad env:group/a",
        ] {
            assert!(selector(prefix).is_none());
        }
    }

    #[test]
    fn addresses_keep_the_requested_context_and_cannot_inject_an_extra_line() {
        let mut report = Report::default();
        for name in [
            "broker/b",
            "broker/aa",
            "broker/ab",
            "broker/aa",
            "broker/aa:0",
            "broker/ab:1",
            "broker/a\nsecret",
            "broker/a/config",
        ] {
            report.push(Record::new(name));
        }
        let prefix = "east:broker/a";
        assert_eq!(
            candidates(report, prefix, &selector(prefix).unwrap().0),
            "east:broker/aa\neast:broker/ab\n"
        );
    }
}
