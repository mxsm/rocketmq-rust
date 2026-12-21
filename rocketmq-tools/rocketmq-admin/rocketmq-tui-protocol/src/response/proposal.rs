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

//! The receipt exposes operator-approved values only. Neither the draft,
//! its explanation nor broker addresses are included in an execution.

use std::fmt;

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};

use crate::proposal::{optional_tag, valid_target, WireFields};
use crate::request::{object, present, string_tag};
use crate::{ErrorCode, ProposalCommand, ProposalParams};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProposalOutcome {
    Applied,
    /// Some items on this master applied, others failed or conflicted.
    Partial,
    Unchanged,
    Conflict,
    Failed,
    /// Read the actual state before another change. Never automatically resubmit.
    Unknown,
}

#[derive(Clone, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProposalTargetResult {
    /// Logical name only. RPC addresses stay in the local window.
    #[serde(deserialize_with = "broker_name")]
    #[schemars(extend("pattern" = r"^[a-zA-Z0-9._%-]{1,128}$"))]
    pub broker_name: String,
    #[serde(deserialize_with = "string_tag")]
    pub result: ProposalOutcome,
}

impl ProposalTargetResult {
    pub fn valid_broker_name(name: &str) -> bool {
        valid_target(name)
    }
}

impl fmt::Debug for ProposalTargetResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProposalTargetResult")
            .field("result", &self.result)
            .finish_non_exhaustive()
    }
}

fn broker_name<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    let name = String::deserialize(d)?;
    if !valid_target(&name) {
        return Err(serde::de::Error::custom(ErrorCode::InvalidArgument));
    }
    Ok(name)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
enum ExecutedBy {
    User,
}

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, JsonSchema)]
#[schemars(deny_unknown_fields)]
pub struct ProposalReceipt {
    #[serde(skip_serializing_if = "Option::is_none", serialize_with = "write_fields")]
    #[schemars(with = "Option<Vec<String>>", extend("maxItems" = 24, "uniqueItems" = true))]
    user_fields: Option<Vec<String>>,
    // Topic receipts retain the original IPC v3 encoding. All other final
    // projections name their command so a decoder can enforce the same policy.
    #[serde(skip_serializing_if = "Option::is_none")]
    proposal_command: Option<ProposalCommand>,
    #[serde(skip_serializing_if = "Option::is_none")]
    executed_by: Option<ExecutedBy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    params_changed: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    final_params: Option<ProposalParams>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<Vec<ProposalTargetResult>>", extend("maxItems" = 65))]
    targets: Option<Targets>,
    #[serde(skip_serializing_if = "Option::is_none")]
    nameserver_order: Option<ProposalOutcome>,
}

impl ProposalReceipt {
    /// A draft discloses the names of missing fields only.
    pub fn proposed(user_fields: Vec<String>) -> Box<Self> {
        Box::new(Self {
            user_fields: Some(user_fields),
            ..Self::default()
        })
    }

    /// Only the window may report an execution. Preserve per-broker outcomes
    /// even if the separate NameServer order update failed. Local inputs are
    /// represented only by their field names.
    pub fn executed(
        final_params: ProposalParams,
        params_changed: bool,
        targets: Vec<ProposalTargetResult>,
        nameserver_order: Option<ProposalOutcome>,
        user_fields: Vec<String>,
    ) -> Box<Self> {
        let command = final_params.command();
        Box::new(Self {
            user_fields: (!user_fields.is_empty()).then_some(user_fields),
            proposal_command: (command != ProposalCommand::TopicUpdate).then_some(command),
            executed_by: Some(ExecutedBy::User),
            params_changed: Some(params_changed),
            final_params: Some(final_params),
            targets: Some(Targets { command, rows: targets }),
            nameserver_order,
        })
    }
}

fn valid_fields(command: ProposalCommand, fields: &[String]) -> bool {
    fields.len() <= 24
        && fields
            .iter()
            .enumerate()
            .all(|(i, field)| command.accepts_field_name(field) && !fields[..i].contains(field))
}

fn known_fields(fields: &[String]) -> bool {
    ProposalCommand::ALL
        .iter()
        .any(|&command| valid_fields(command, fields))
}

fn write_fields<S: serde::Serializer>(fields: &Option<Vec<String>>, s: S) -> Result<S::Ok, S::Error> {
    if fields.as_deref().is_some_and(|fields| !known_fields(fields)) {
        return Err(serde::ser::Error::custom(ErrorCode::InvalidArgument));
    }
    fields.serialize(s)
}

// A command can address up to 64 brokers plus a separate NameServer
// deletion or a local export. Keep the original topic patch limit of 64.
#[derive(Clone, Debug, Eq, PartialEq)]
struct Targets {
    command: ProposalCommand,
    rows: Vec<ProposalTargetResult>,
}

impl Targets {
    fn valid(&self) -> bool {
        use ProposalCommand::*;
        let extra = match self.command {
            TopicDelete => Some("nameserver"),
            ExportConfigs | ExportMetrics | ExportMetadata | ExportPopRecord => Some("local"),
            _ => None,
        };
        if self.rows.len() > 64
            && (self.rows.len() != 65 || !self.rows.iter().any(|row| Some(row.broker_name.as_str()) == extra))
        {
            return false;
        }
        self.rows.iter().enumerate().all(|(i, row)| {
            valid_target(&row.broker_name)
                && (self.command != TopicUpdate || row.result != ProposalOutcome::Partial)
                && !self.rows[..i]
                    .iter()
                    .any(|earlier| earlier.broker_name == row.broker_name)
        })
    }
}

impl Serialize for Targets {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if !self.valid() {
            return Err(serde::ser::Error::custom(ErrorCode::InvalidArgument));
        }
        self.rows.serialize(s)
    }
}

fn targets<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<ProposalTargetResult>>, D::Error> {
    let targets = super::objects(d)?;
    if targets.len() > 65 {
        return Err(serde::de::Error::custom(ErrorCode::InvalidArgument));
    }
    Ok(Some(targets))
}

impl<'de> Deserialize<'de> for ProposalReceipt {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Receipt {
            #[serde(default, deserialize_with = "present")]
            user_fields: Option<Vec<String>>,
            #[serde(default, deserialize_with = "optional_tag")]
            proposal_command: Option<ProposalCommand>,
            #[serde(default, deserialize_with = "optional_tag")]
            executed_by: Option<ExecutedBy>,
            #[serde(default, deserialize_with = "present")]
            params_changed: Option<bool>,
            #[serde(default, deserialize_with = "present")]
            final_params: Option<WireFields>,
            #[serde(default, deserialize_with = "targets")]
            targets: Option<Vec<ProposalTargetResult>>,
            #[serde(default, deserialize_with = "optional_tag")]
            nameserver_order: Option<ProposalOutcome>,
        }

        let raw: Receipt = object(d)?;
        let invalid = || <D::Error as serde::de::Error>::custom(ErrorCode::InvalidArgument);
        if raw.executed_by.is_none() {
            if raw.proposal_command.is_some()
                || raw.params_changed.is_some()
                || raw.final_params.is_some()
                || raw.targets.is_some()
                || raw.nameserver_order.is_some()
                || raw.user_fields.as_deref().is_some_and(|fields| !known_fields(fields))
            {
                return Err(invalid());
            }
            return Ok(Self {
                user_fields: raw.user_fields,
                ..Self::default()
            });
        }
        let command = raw.proposal_command.unwrap_or(ProposalCommand::TopicUpdate);
        let params = raw
            .final_params
            .ok_or_else(invalid)?
            .bind(command)
            .map_err(|_| invalid())?;
        let targets = Targets {
            command,
            rows: raw.targets.ok_or_else(invalid)?,
        };
        if raw.params_changed.is_none()
            || !targets.valid()
            || raw
                .user_fields
                .as_deref()
                .is_some_and(|fields| !valid_fields(command, fields))
        {
            return Err(invalid());
        }
        if command == ProposalCommand::TopicUpdate {
            if raw.user_fields.is_some()
                || raw.nameserver_order == Some(ProposalOutcome::Partial)
                || !params.topic_params().map_err(|_| invalid())?.user_fields().is_empty()
            {
                return Err(invalid());
            }
        } else if raw.nameserver_order.is_some() {
            return Err(invalid());
        }
        Ok(Self {
            user_fields: raw.user_fields,
            proposal_command: raw.proposal_command,
            executed_by: raw.executed_by,
            params_changed: raw.params_changed,
            final_params: Some(params),
            targets: Some(targets),
            nameserver_order: raw.nameserver_order,
        })
    }
}

// Flattened optional structs can otherwise swallow invalid or unexpected fields.
pub(super) fn read<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Box<ProposalReceipt>>, D::Error> {
    let receipt = ProposalReceipt::deserialize(d)?;
    Ok((receipt != ProposalReceipt::default()).then(|| Box::new(receipt)))
}
