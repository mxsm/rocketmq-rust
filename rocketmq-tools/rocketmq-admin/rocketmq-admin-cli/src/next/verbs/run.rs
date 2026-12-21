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

//! One-off operator services share preview, confirmation and private receipts.
//! The existing local cleanup command never becomes a remote operation.

mod dispatch;
mod service;

use rocketmq_runtime::RuntimeConfig;

use super::change::{self, Options};
use crate::next::Address;
use crate::next::address::{Message, Object};
use crate::next::ops;
use crate::next::plan::operation;
use crate::next::reads::Error;
use crate::next::render::Format;

#[derive(clap::Args)]
pub(in crate::next) struct Remote {
    /// Registered [environment:]kind/name target. Use a logical Broker name.
    address: Address,
    #[command(flatten)]
    options: Options,
}

#[derive(clap::Subcommand)]
pub(in crate::next) enum Run {
    #[command(flatten)]
    Local(ops::Run),
    /// Clean expired consume queues on one primary Broker.
    CleanCq {
        #[command(flatten)]
        target: Remote,
        /// Check that this Broker hosts the Topic. Cleanup still covers the entire Broker.
        #[arg(long)]
        topic: Option<String>,
    },
    /// Clean unused Topic data on one primary Broker.
    CleanTopics(Remote),
    /// Request removal of expired CommitLog files on one primary Broker.
    CleanLog(Remote),
    /// Update the master flush offset on broker/NAME:ID (replica ID greater than zero).
    ResetFlushOffset {
        #[command(flatten)]
        target: Remote,
        #[arg(long,value_parser=clap::value_parser!(i64).range(0..))]
        offset: i64,
    },
    /// Select the timer engine on a Broker.
    SwitchTimer {
        #[command(flatten)]
        target: Remote,
        #[arg(long,value_parser=["F","R"])]
        role: String,
    },
    /// Trigger Lite dispatch for a group. The Topic only selects the route.
    LiteDispatch {
        #[command(flatten)]
        target: Remote,
        #[arg(long)]
        topic: String,
        #[arg(long)]
        group: String,
        /// Limit dispatch to one client. Omit to target all clients in the group.
        #[arg(long)]
        client_id: Option<String>,
    },
    /// Send one message to topic/NAME. The body is never logged.
    Send {
        #[command(flatten)]
        target: Remote,
        #[arg(long)]
        body: String,
        #[arg(long)]
        keys: Option<String>,
        #[arg(long)]
        tags: Option<String>,
        /// Select exactly one primary and queue, or omit both for routed send.
        #[arg(long, requires = "queue")]
        broker: Option<String>,
        #[arg(long,requires="broker",value_parser=clap::value_parser!(i32).range(0..))]
        queue: Option<i32>,
    },
    /// Deliver a physical message directly. Provide topic/NAME --message-id ID or msg/ID --topic NAME.
    Deliver {
        #[command(flatten)]
        target: Remote,
        #[arg(long, conflicts_with = "topic", required_unless_present = "topic")]
        message_id: Option<String>,
        #[arg(long)]
        topic: Option<String>,
        #[arg(long)]
        group: String,
        #[arg(long)]
        client_id: String,
    },
    /// Send real test messages to a Topic, Broker or cluster. No automatic undo.
    SendCheck {
        #[command(flatten)]
        target: Remote,
        /// At least 2 for Topics. Per master for clusters. Broker checks add one warm-up send.
        #[arg(long,default_value_t=2,value_parser=clap::value_parser!(u32).range(1..=1000))]
        count: u32,
        /// Requested payload size in bytes.
        #[arg(long,default_value_t=128,value_parser=clap::value_parser!(u32).range(1..=1_048_576))]
        size: u32,
    },
    /// Preview Controller metadata cleanup and show the legacy command.
    CleanMetadata(Remote),
    /// Preview Controller master election and show the legacy command.
    Elect(Remote),
}

impl Run {
    fn remote(&self) -> Option<&Remote> {
        match self {
            Self::Local(_) => None,
            Self::CleanCq { target, .. }
            | Self::ResetFlushOffset { target, .. }
            | Self::SwitchTimer { target, .. }
            | Self::LiteDispatch { target, .. }
            | Self::Send { target, .. }
            | Self::Deliver { target, .. }
            | Self::SendCheck { target, .. }
            | Self::CleanTopics(target)
            | Self::CleanLog(target)
            | Self::CleanMetadata(target)
            | Self::Elect(target) => Some(target),
        }
    }

    pub(in crate::next) fn output(&self) -> Format {
        match self {
            Self::Local(local) => local.output(),
            _ => self.remote().map_or(Format::Table, |args| args.options.output),
        }
    }

    pub(in crate::next) fn run(&self, runtime: RuntimeConfig) -> Result<i32, Error> {
        if let Self::Local(command) = self {
            return command.run(runtime);
        }
        let invalid = || Error::Usage("Use the address kind shown by the operation help.");
        let target = self.remote().ok_or_else(invalid)?;
        let address = &target.address;
        target.options.validate()?;
        if matches!(self, Self::LiteDispatch { client_id: Some(id), .. } if id.trim().is_empty()) {
            return Err(Error::Usage(
                "Supply a nonempty client ID or omit --client-id to dispatch to the whole group.",
            ));
        }
        if address.has_facet() {
            return Err(invalid());
        }
        let legacy = match (self, address.object()) {
            (Self::CleanMetadata(_), Object::Controller(_)) => Some("cleanBrokerMetadata"),
            (Self::Elect(_), Object::Broker { .. }) => Some("electMaster"),
            (Self::CleanMetadata(_) | Self::Elect(_), _) => return Err(invalid()),
            _ => None,
        };
        if let Some(legacy) = legacy {
            let context = target.options.context(address)?;
            return change::guide("run", &context, address, legacy, target.options.apply, self.output());
        }
        // The private message identifier participates in the digest, but the
        // only object persisted for direct delivery is its business Topic.
        let address = match (self, address.object()) {
            (
                Self::Deliver {
                    topic: Some(topic),
                    message_id: None,
                    ..
                },
                Object::Message(Message::Id(_)),
            ) => {
                let env = address.environment().map(|s| format!("{s}:")).unwrap_or_default();
                format!("{env}topic/{topic}")
                    .parse::<Address>()
                    .map_err(|_| invalid())?
            }
            (
                Self::Deliver {
                    message_id: Some(_),
                    topic: None,
                    ..
                }
                | Self::Send { .. },
                Object::Topic(_),
            ) => address.clone(),
            (Self::Deliver { .. } | Self::Send { .. }, _) => return Err(invalid()),
            (Self::SendCheck { .. }, Object::Topic(_) | Object::Cluster(_)) => address.clone(),
            (Self::ResetFlushOffset { .. }, Object::Broker { id: Some(id), .. }) if *id > 0 => address.clone(),
            (Self::ResetFlushOffset { .. }, _) => {
                return Err(Error::Usage("Select a replica with broker/NAME:ID and a nonzero ID."));
            }
            (_, Object::Broker { id: None | Some(0), .. }) => address.clone(),
            _ => return Err(invalid()),
        };
        if matches!(address.object(), Object::Topic(_)) {
            operation::object(&address)?;
        }
        target.options.drive(runtime, &[Job { address, command: self }])
    }
}

struct Job<'a> {
    address: Address,
    command: &'a Run,
}
