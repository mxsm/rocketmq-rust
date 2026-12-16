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

use super::optional_object;
use crate::proposal::{optional_tag, valid_target};
use crate::request::{object, present, string_tag};
use crate::{ErrorCode, TopicProposalParams};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProposalOutcome {
    Applied,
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

#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProposalReceipt {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "Vec<String>")]
    user_fields: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "optional_tag")]
    #[schemars(with = "ExecutedBy")]
    executed_by: Option<ExecutedBy>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present")]
    #[schemars(with = "bool")]
    params_changed: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "optional_object"
    )]
    #[schemars(with = "TopicProposalParams")]
    final_params: Option<TopicProposalParams>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "targets")]
    #[schemars(with = "Vec<ProposalTargetResult>", extend("maxItems" = 64))]
    targets: Option<Vec<ProposalTargetResult>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "optional_tag")]
    #[schemars(with = "ProposalOutcome")]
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
    /// even if the separate NameServer order update failed.
    pub fn executed(
        final_params: TopicProposalParams,
        params_changed: bool,
        targets: Vec<ProposalTargetResult>,
        nameserver_order: Option<ProposalOutcome>,
    ) -> Box<Self> {
        Box::new(Self {
            user_fields: None,
            executed_by: Some(ExecutedBy::User),
            params_changed: Some(params_changed),
            final_params: Some(final_params),
            targets: Some(targets),
            nameserver_order,
        })
    }
}

fn targets<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<ProposalTargetResult>>, D::Error> {
    let targets = super::objects(d)?;
    if targets.len() > 64 {
        return Err(serde::de::Error::custom(ErrorCode::InvalidArgument));
    }
    Ok(Some(targets))
}

// Consume the entire map remaining after Execution fields. Decoding this
// explicitly avoids flattening an Option, which could swallow invalid fields.
pub(super) fn read<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Box<ProposalReceipt>>, D::Error> {
    let receipt: ProposalReceipt = object(d)?;
    if receipt == ProposalReceipt::default() {
        return Ok(None);
    }
    let pending = receipt.user_fields.as_ref().is_some_and(|fields| {
        fields.len() <= 3
            && fields
                .iter()
                .all(|field| matches!(field.as_str(), "topic" | "target_type" | "target"))
    }) && receipt.executed_by.is_none()
        && receipt.params_changed.is_none()
        && receipt.final_params.is_none()
        && receipt.targets.is_none()
        && receipt.nameserver_order.is_none();
    let executed = receipt.user_fields.is_none()
        && receipt.executed_by.is_some()
        && receipt.params_changed.is_some()
        && receipt
            .final_params
            .as_ref()
            .is_some_and(|params| params.user_fields().is_empty())
        && receipt.targets.is_some();
    if !pending && !executed {
        return Err(serde::de::Error::custom(ErrorCode::InvalidArgument));
    }
    Ok(Some(Box::new(receipt)))
}
