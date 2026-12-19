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

//! Read-only change previews. No command option opens a write session or
//! creates an operation log. Build the typed request before resolving a target.

use std::path::PathBuf;

use clap::Args;
use rocketmq_runtime::RuntimeConfig;

use crate::next::Address;
use crate::next::filter::DEFAULT_MAX_CALLS;
use crate::next::plan::{Plan, Request};
use crate::next::reads::Error;
use crate::next::render::Format;
use crate::next::target::TargetOptions;
use crate::rocketmq_cli::with_preview_client;

const FIELDS: &str = "\
Fields
  topic/NAME    read-queues, write-queues, perm, order, message-type
  group/NAME    consume-enable, consume-from-min-enable, consume-broadcast-enable,
                consume-message-orderly, retry-queues, retry-max-times, broker-id,
                which-broker-when-consume-slowly, notify-consumer-ids-changed-enable,
                group-sys-flag, consume-timeout-minutes
  broker/NAME/config
                auto-create-topic-enable, auto-create-subscription-group, broker-permission,
                default-topic-queues, message-index-enable, trace-topic-enable
  group/NAME --topic NAME
                mode (pull or pop), pop-share-queue-num

Examples
  rocketmq-rs set prod:topic/Orders perm=4
  rocketmq-rs set prod:group/orders retry-max-times=8 --broker broker-a
  rocketmq-rs set prod:group/orders mode=pop --topic Orders

Only the requested fields are compared. BLOCKED means the plan cannot be executed.
A failed read leaves the other Brokers visible and exits 70.";

#[derive(Args)]
#[command(after_help = FIELDS)]
pub(in crate::next) struct Set {
    /// Topic, consumer group or primary Broker address.
    address: Address,
    /// Preview one or more field assignments.
    #[arg(required = true, value_name = "FIELD=VALUE")]
    fields: Vec<String>,
    /// Topic for a consumer group's request mode.
    #[arg(long, value_name = "NAME")]
    topic: Option<String>,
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
    /// Budget for the identity check and the per-Broker reads.
    #[arg(long, value_name = "N", default_value_t = DEFAULT_MAX_CALLS)]
    max_calls: usize,
    #[arg(long, value_enum, default_value = "table")]
    pub(in crate::next) output: Format,
}

impl Set {
    fn request(&self) -> Result<Request, Error> {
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
        Request::new(&self.address, self.topic.as_deref(), &self.brokers, &fields)
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        let request = self.request()?;
        let target = TargetOptions::for_plan(
            &self.address,
            self.context.clone(),
            self.context_file.clone(),
            self.cluster.clone(),
        )
        .map_err(Error::Target)?;
        let plan = with_preview_client(runtime, |client| {
            Plan::preview(client, &target, &request, self.max_calls)
        })
        .map_err(|_| Error::Unavailable("The read runtime could not start or shut down cleanly."))??;
        Ok(plan.render(self.output))
    }
}
