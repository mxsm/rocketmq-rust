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

//! Default to a read-only plan. Confirm at the process boundary, outside
//! the runtime, before opening any mutation capability or recording intent.

pub(super) mod apply;
mod log_level;
pub(super) mod output;
mod rehearsal;

use std::io::{self, BufRead, IsTerminal, Write};

use std::path::PathBuf;

use clap::Args;
use rocketmq_runtime::RuntimeConfig;

use crate::next::Address;
use crate::next::address::Object;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::ops::{self, writer::Annotation};
use crate::next::plan::{Digest, Plan, Request};
use crate::next::reads::Error;
use crate::next::render::Format;
use crate::next::target::{Target, TargetOptions};
use crate::rocketmq_cli::{with_change_client, with_preview_client};

const FIELDS: &str = "\
Fields
  topic/NAME    read-queues, write-queues, perm, order, message-type
  group/NAME    consume-enable, consume-from-min-enable, consume-broadcast-enable,
                consume-message-orderly, retry-queues, retry-max-times, broker-id,
                which-broker-when-consume-slowly, notify-consumer-ids-changed-enable,
                group-sys-flag, consume-timeout-minutes
  broker/NAME   log-level (info or debug) with --logger MODULE --for 60s..15m
  broker/NAME/config
                auto-create-topic-enable, auto-create-subscription-group, broker-permission,
                default-topic-queues, message-index-enable, trace-topic-enable
  group/NAME --topic NAME
                mode (pull or pop), pop-share-queue-num, offset (RFC 3339 with a known zone)

Examples
  rocketmq-rs set prod:topic/Orders perm=4
  rocketmq-rs set prod:group/orders retry-max-times=8 --broker broker-a
  rocketmq-rs set prod:broker/broker-b log-level=debug --logger rocketmq_broker::processor --for 15m
  rocketmq-rs set prod:group/orders mode=pop --topic Orders
  rocketmq-rs set prod:group/orders offset=2026-12-12T10:00:00Z --topic Orders

  rocketmq-rs set prod:topic/Orders perm=4 --rehearse --broker broker-a
  rocketmq-rs set prod:topic/Orders perm=4 --apply --expect <DIGEST>

Default to a preview. --rehearse applies only inside a disposable local lab. BLOCKED means the plan cannot be executed.
For offsets, stop consumers and confirm GROUP DIGEST in a terminal. No --expect.
For other fields, confirm the exact name in a terminal. Scripts require --apply --expect.
Log levels require authentication, authorization, a signed context and Broker log reload.
The filter applies to a target prefix including child modules. Other targets use info until expiry.
Coordinate writers. The final check for an active override and the write are separate requests.
Broker settings apply only to the running process. Restart reloads the startup configuration.
Stops at the first failure. No automatic rollback.
A denied temporary log-level request exits 77.
For configuration fields a failed read leaves the other Brokers visible and exits 70.";

#[derive(Args)]
#[command(after_help = FIELDS)]
pub(in crate::next) struct Set {
    /// Topic, consumer group or primary Broker address.
    address: Address,
    /// One or more field assignments.
    #[arg(required = true, value_name = "FIELD=VALUE")]
    fields: Vec<String>,
    /// Allowed rocketmq_broker:: module for a temporary log level.
    #[arg(long, value_name = "MODULE")]
    logger: Option<String>,
    /// Temporary log level duration in whole seconds or minutes (60s to 15m).
    #[arg(long = "for", value_name = "DURATION")]
    duration: Option<String>,
    /// Topic for a consumer group's request mode or offset.
    #[arg(long, value_name = "NAME")]
    topic: Option<String>,
    /// Check a private five-minute review from plan offset --save against the live plan.
    #[arg(long, value_name = "PATH")]
    review: Option<PathBuf>,
    /// Select a pinned Broker by logical name. Repeat for up to 64 distinct Brokers.
    #[arg(long = "broker", value_name = "NAME")]
    brokers: Vec<String>,
    /// Registered context. Must agree with the address prefix.
    #[arg(long, value_name = "NAME")]
    context: Option<String>,
    /// Private contexts.toml file.
    #[arg(long, value_name = "PATH")]
    context_file: Option<PathBuf>,
    /// Require the registered context to name this cluster.
    #[arg(long, value_name = "NAME")]
    cluster: Option<String>,
    /// Apply in a local lab using one Broker's metadata. No source writes.
    #[arg(long, conflicts_with_all = ["apply","expect","review","note"])]
    pub(in crate::next) rehearse: bool,
    /// Confirm a freshly reviewed plan and verify each write.
    #[arg(long)]
    apply: bool,
    /// Require a matching preview digest (6 to 64 hexadecimal digits).
    #[arg(long, requires = "apply", value_name = "DIGEST")]
    expect: Option<String>,
    #[command(flatten)]
    annotation: Annotation,
    /// Call budget, including preflight and read-back when applying.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_MAX_CALLS)]
    max_calls: usize,
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
}

impl Set {
    fn request(&self) -> Result<Request, Error> {
        self.request_for(&self.address, &self.brokers)
    }

    fn request_for(&self, address: &Address, brokers: &[String]) -> Result<Request, Error> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for assignment in &self.fields {
            let (key, value) = assignment
                .split_once('=')
                .filter(|(key, value)| {
                    !key.is_empty() && !key.starts_with('-') && !key.contains(char::is_whitespace) && !value.is_empty()
                })
                .ok_or(Error::Usage("Use FIELD=VALUE for each change."))?;
            if matches!(key, "mode" | "pop-share-queue-num") != self.topic.is_some() {
                return Err(Error::Usage(
                    "Use --topic only with mode or pop-share-queue-num on a group.",
                ));
            }
            fields.push((key, value));
        }
        Request::new(address, self.topic.as_deref(), brokers, &fields)
    }

    fn confirmation_name(&self) -> Result<&str, Error> {
        match self.address.object() {
            Object::Topic(name) | Object::Group(name) | Object::Broker { name, .. } => Ok(name),
            _ => Err(Error::Usage("Expected a Topic, consumer group or primary Broker.")),
        }
    }

    fn validate_confirmation(&self) -> Result<bool, Error> {
        let interactive = io::stdin().is_terminal();
        if self.apply {
            if interactive && !io::stderr().is_terminal() {
                return Err(Error::Usage(
                    "An interactive confirmation requires a terminal on stderr.",
                ));
            }
            match self.expect.as_deref() {
                Some(prefix) => Digest::validate_prefix(prefix)?,
                None if !interactive => {
                    return Err(Error::Usage(
                        "Scripts must supply --apply --expect DIGEST from a preview.",
                    ));
                }
                None => {}
            }
        } else if self.annotation.has_note() {
            return Err(Error::Usage("Use --note only with --apply."));
        }
        Ok(interactive)
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        if self.rehearse {
            return Ok(rehearsal::run(self, runtime).unwrap_or_else(|e| super::lab::failure(self.output, "set", e)));
        }
        if self.logger.is_some() || self.duration.is_some() || self.fields.iter().any(|s| s.starts_with("log-level=")) {
            return log_level::run(self, runtime);
        }
        if self.fields.iter().any(|s| s.starts_with("offset=")) {
            let [field] = self.fields.as_slice() else {
                return Err(Error::Usage("Set offset separately from other fields."));
            };
            let (Object::Group(group), Some(topic), Some(instant)) = (
                self.address.object(),
                self.topic.as_deref(),
                field.strip_prefix("offset="),
            ) else {
                return Err(Error::Usage("Use set group/NAME offset=TIME --topic TOPIC."));
            };
            if self.address.has_facet() || !self.brokers.is_empty() {
                return Err(Error::Usage(
                    "Offsets require the full group and all pinned Topic queues.",
                ));
            }
            let options = super::offset::Options {
                apply: self.apply,
                expect: self.expect.is_some(),
                limit: self.max_calls,
                annotation: &self.annotation,
                file: self.context_file.as_deref(),
                format: self.output,
            };
            options.validate()?;
            let context = super::change::registered(
                &self.address,
                self.context.clone(),
                self.context_file.clone(),
                self.cluster.clone(),
            )?;
            return options.reset(runtime, context, group, topic, instant, self.review.as_deref());
        }
        if self.review.is_some() {
            return Err(Error::Usage("Use --review only with offset=TIME."));
        }
        if let Some(legacy) = super::change::set_legacy(&self.address, &self.fields) {
            if self.topic.is_some()
                || !self.brokers.is_empty()
                || !self.apply && self.annotation.has_note()
                || self.fields.iter().any(|pair| {
                    !pair
                        .split_once('=')
                        .is_some_and(|(key, value)| !key.is_empty() && !value.is_empty())
                })
            {
                return Err(Error::Usage("Use only FIELD=VALUE with this preview."));
            }
            let context = super::change::registered(
                &self.address,
                self.context.clone(),
                self.context_file.clone(),
                self.cluster.clone(),
            )?;
            return super::change::guide("set", &context, &self.address, legacy, self.apply, self.output);
        }
        let request = self.request()?;
        let interactive = self.validate_confirmation()?;
        let target = TargetOptions::for_plan(
            &self.address,
            self.context.clone(),
            self.context_file.clone(),
            self.cluster.clone(),
        )
        .map_err(Error::Target)?;
        let Target::Registered(context) = &target else {
            return Err(Error::Usage("Applying changes requires a registered context."));
        };
        if self.apply {
            request.reserve_apply(context, self.max_calls)?;
        }
        let plan = with_preview_client(runtime.clone(), |client| {
            Plan::preview(client, &target, &request, self.max_calls)
        })
        .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
        if !self.apply {
            return Ok(plan.render(self.output));
        }
        plan.require_executable()?;
        let expected = self.expect.as_deref().unwrap_or_else(|| plan.digest().short());
        plan.digest().check_prefix(expected)?;
        if interactive && !confirm(&plan, self.confirmation_name()?) {
            return output::cancelled(self.output, &plan);
        }
        let path = ops::write_path(context, self.context_file.as_deref())?;
        let (result, clean) = with_change_client(runtime, |client| {
            apply::run(client, context, &request, self, &path, plan.digest(), expected)
        })
        .map_err(|_| Error::Unavailable("The change runtime could not start."))?;
        Ok(output::render(
            self.output,
            &plan,
            result?,
            clean,
            self.context_file.is_some(),
            None,
        ))
    }
}

pub(in crate::next) fn confirm(plan: impl std::fmt::Display, name: &str) -> bool {
    let mut prompt = io::stderr().lock();
    if write!(prompt, "{plan}Type {name} to apply: ")
        .and_then(|_| prompt.flush())
        .is_err()
    {
        return false;
    }
    matches_name(io::stdin().lock(), name)
}

fn matches_name(input: impl BufRead, name: &str) -> bool {
    let mut line = Vec::new();
    let mut bounded = input.take(name.len() as u64 + 3);
    if bounded.read_until(b'\n', &mut line).is_err() {
        return false;
    }
    let Some(typed) = line.strip_suffix(b"\n") else {
        return false;
    };
    typed.strip_suffix(b"\r").unwrap_or(typed) == name.as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confirmation_requires_a_complete_exact_name() {
        for line in ["Orders\n", "Orders\r\n"] {
            assert!(matches_name(line.as_bytes(), "Orders"));
        }
        for line in [
            "",
            "Orders",
            "\n",
            "orders\n",
            "y\n",
            " Orders\n",
            "Orders \n",
            "OrdersToo\n",
            "Orders\r\r\n",
        ] {
            assert!(!matches_name(line.as_bytes(), "Orders"));
        }
    }
}
