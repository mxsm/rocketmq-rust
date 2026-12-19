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

//! Only project the review surface. Never serialize the Plan, a receipt,
//! configuration versions, pins, group attributes or a raw remote error.

use std::collections::BTreeMap;
use std::fmt;

use serde::Serialize;

use super::operation::Action;
use super::{Block, BrokerChange, Error, Plan, Review, Undo};
use crate::next::render::{self, Format, Identity, Report};
use crate::next::target::write_result;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Preview<'a> {
    object: &'a str,
    topic: Option<&'a str>,
    digest: &'a str,
    brokers: &'a BTreeMap<String, BrokerChange>,
    blocked: bool,
    unsupported_fields: bool,
    undo: Undo,
    legacy_command: Option<&'static str>,
    apply_available: bool,
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    runtime_only: bool,
}

impl Undo {
    pub(in crate::next) fn label(self) -> &'static str {
        match self {
            Self::Reversible => "reversible",
            Self::Conditional => "conditional",
            Self::Unavailable => "unavailable",
        }
    }
}

impl Review {
    pub(in crate::next) fn action_notice(&self) -> Option<String> {
        use super::operation::OneOff;
        let action = self.action.as_ref()?;
        let object = &self.object;
        let mut text = match action {
            Action::LogLevel(change) => format!(
                "Set {} from {} to {} for {}s. The Broker controls expiry.",
                change.logger,
                change.current.map_or("unknown", |level| level.as_filter_value()),
                change.level.as_filter_value(),
                change.ttl_seconds,
            ),
            Action::Offset(offset) => match &offset.source {
                Some(id) => format!("Restore verified offsets on topic/{} from op/{id}.", offset.topic),
                None => format!(
                    "Rewind offsets on topic/{} to {}.",
                    offset.topic,
                    offset.requested.as_deref()?
                ),
            },
            Action::Undo { source, step } => match step {
                Some(n) => format!("Restore fields from op/{source}, step {n}."),
                None => format!("Restore fields from op/{source}."),
            },
            Action::New { like: Some(source) } => format!("Copy basic fields from {source}. Create only where absent."),
            Action::New { like: None } => "Create only where absent.".into(),
            Action::Rm { even_if_in_use } => {
                let warning = if *even_if_in_use {
                    " In-use override requested."
                } else {
                    ""
                };
                if object.starts_with("topic/") {
                    format!(
                        "Delete Topic data and offsets on the selected Brokers. NameServer routes may remain.{warning}"
                    )
                } else {
                    format!("Delete the subscription group and its offsets.{warning}")
                }
            }
            Action::Run { operation } => match operation {
                OneOff::CleanCq { topic } => format!(
                    "Clean expired consume queues on the entire Broker.{}",
                    topic
                        .as_deref()
                        .map(|t| format!(" Topic {t} only checks the route."))
                        .unwrap_or_default()
                ),
                OneOff::CleanTopics => "Clean unused Topic data on the selected Broker.".into(),
                OneOff::CleanLog => "Request removal of expired CommitLog files.".into(),
                OneOff::SwitchTimer { role } => format!("Switch the timer engine to role {role}."),
                OneOff::ResetFlushOffset { offset } => format!("Set the replica master flush offset to {offset}."),
                OneOff::Send { bytes, queue } => format!(
                    "Send one {bytes}-byte message. {}",
                    queue.map_or("Use a routed queue.".into(), |q| format!("Use queue {q}."))
                ),
                OneOff::LiteDispatch {
                    topic,
                    group,
                    all_clients,
                } => {
                    let scope = if *all_clients { "all clients" } else { "one client" };
                    format!("Trigger Lite dispatch for {scope} in group/{group}. topic/{topic} only selects the route.")
                }
                OneOff::Deliver { group } => {
                    format!("Deliver one message directly to the chosen client in group/{group}.")
                }
                OneOff::SendCheck { count, size } => {
                    let scope = if object.starts_with("broker/") {
                        " plus one warm-up send"
                    } else if object.starts_with("cluster/") {
                        " per Broker"
                    } else {
                        ""
                    };
                    format!("Send {count} test messages{scope}. Requested size {size} bytes.")
                }
            },
        };
        if matches!(action, Action::New { .. })
            && self.brokers.values().any(|row| {
                row.fields
                    .get("order")
                    .is_some_and(|field| field.target == super::Value::Toggle(true))
            })
        {
            text.push_str(" Applying requires matching NameServer order entries. Check updateOrderConf first.");
        }
        Some(text)
    }

    // Broker configuration CAS advances the running policy generation.
    // It explicitly returns persisted=false. A receipt records the read-back
    // at that time and cannot prove what the next process will load.
    pub(in crate::next) fn runtime_notice(&self) -> Option<&'static str> {
        (matches!(self.action, None | Some(Action::Undo { .. })) && self.object.starts_with("broker/"))
            .then_some("Runtime only. Restarting the Broker reloads its startup configuration.")
    }
}

impl Block {
    fn reason(self) -> &'static str {
        match self {
            Block::UnsupportedBroker => "conditional state unsupported (Java or older Rust Broker)",
            Block::UnsupportedTopicType => "the Topic type does not support conditional changes",
            Block::StaticTopic => "static Topic mappings require a separate review",
            Block::MissingObject => "the object does not exist",
            Block::MissingMode => "set a mode before assigning a share count",
            Block::Denied => "access to conditional state was denied",
            Block::Timeout => "the conditional state read timed out",
            Block::Unavailable => "could not verify the current state",
        }
    }

    // A definitive refusal to support this object is an observed outcome.
    // An unreadable Broker leaves the evidence incomplete for the whole plan.
    fn is_unknown(self) -> bool {
        match self {
            Self::Denied | Self::Timeout | Self::Unavailable => true,
            Self::UnsupportedBroker
            | Self::UnsupportedTopicType
            | Self::StaticTopic
            | Self::MissingObject
            | Self::MissingMode => false,
        }
    }
}

impl Plan {
    pub(in crate::next) fn require_executable(&self) -> Result<(), Error> {
        if self.is_executable() {
            Ok(())
        } else if self
            .review
            .brokers
            .values()
            .any(|row| row.blocked.is_some_and(Block::is_unknown))
        {
            Err(Error::Unavailable(
                "Cannot verify all Brokers. Preview again without --apply.",
            ))
        } else {
            Err(self.legacy.map_or(
                Error::Usage("The plan is blocked. Preview again without --apply."),
                Error::LegacyCommand,
            ))
        }
    }

    pub(in crate::next) fn render(&self, format: Format) -> i32 {
        let review = &self.review;
        let mut report = Report::default();
        for (name, broker) in &review.brokers {
            if let Some(reason) = broker.blocked.filter(|reason| reason.is_unknown()) {
                report.unresolved(&format!("broker/{name}"), reason.reason().to_owned());
            }
        }
        let code = report.exit_code(false);
        match format {
            Format::Table => write_result(&self.to_string(), code),
            Format::Json => {
                let scope = Identity {
                    context: Some(review.environment.clone()),
                    cluster: review.cluster.clone(),
                    registered: true,
                };
                let data = Preview {
                    object: &review.object,
                    topic: review.mode_topic.as_deref(),
                    digest: self.digest().short(),
                    brokers: &review.brokers,
                    blocked: !self.is_executable(),
                    unsupported_fields: review.unsupported_fields,
                    undo: review.undo,
                    legacy_command: self.legacy,
                    runtime_only: review.runtime_notice().is_some(),
                    apply_available: self.is_executable() && std::env::var_os("ROCKETMQ_ADMIN_CEILING").is_none(),
                };
                render::comparison("set", scope, data, report, code)
            }
        }
    }
}

impl fmt::Display for Plan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let review = &self.review;
        writeln!(f, "PLAN  {}  nothing has been written", self.digest().short())?;
        writeln!(f, "  Context  {}  cluster {}", review.environment, review.cluster)?;
        if let Some(action) = &review.action {
            writeln!(f, "  Action   {}", action.label())?;
        }
        write!(f, "  Object   {}", review.object)?;
        if let Some(topic) = &review.mode_topic {
            write!(f, "  topic/{topic}")?;
        }
        writeln!(f, "\n  Scope    {} Broker(s)", review.brokers.len())?;
        if let Some(notice) = review.runtime_notice() {
            writeln!(f, "  {notice}")?;
        }
        for (broker, row) in &review.brokers {
            writeln!(f, "  {broker}")?;
            for (name, change) in &row.fields {
                let absent = match row.blocked {
                    None if review.action.is_some() => "absent",
                    None | Some(Block::MissingMode) => "unset",
                    Some(_) => "unknown",
                };
                let current = change.current.map_or_else(|| absent.to_owned(), |v| v.to_string());
                writeln!(f, "    {name}  {current} -> {}", change.target)?;
            }
            if let Some(block) = row.blocked {
                let reason = block.reason();
                writeln!(f, "    BLOCKED  {reason}")?;
            }
        }
        let undo = match review.undo {
            Undo::Reversible => "available after checking the changed fields",
            Undo::Conditional => "conditional on draining the added queues",
            Undo::Unavailable => "unavailable",
        };
        writeln!(f, "  Undo     {undo}")?;
        if review.unsupported_fields {
            writeln!(
                f,
                "BLOCKED  One or more fields or values are outside the conditional change contract."
            )?;
        }
        if !self.is_executable() {
            writeln!(f, "BLOCKED  No Broker can be changed by this plan.")?;
        }
        if let Some(command) = self.legacy {
            writeln!(
                f,
                "Review the legacy command before use: rocketmq-rs mqadmin-rs help {command}"
            )?;
        }
        Ok(())
    }
}
