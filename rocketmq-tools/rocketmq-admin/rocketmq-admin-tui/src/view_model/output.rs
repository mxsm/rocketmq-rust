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

use super::CommandResultViewModel;
use crate::commands::CommandOutput;

impl CommandResultViewModel {
    /// Preserve the operator's display format without erasing fields at dispatch.
    pub(crate) fn from_output(title: &str, output: CommandOutput) -> Self {
        match output {
            CommandOutput::View(view) => view,
            CommandOutput::Diagnostic(report) => Self::diagnostic(title, &report),
            CommandOutput::TopicList(result) => Self::from_debug(title, &result),
            CommandOutput::TopicClusters(result) => Self::from_debug(title, &result),
            CommandOutput::TopicRoute(result) => Self::from_debug(title, &result),
            CommandOutput::TopicStatus(result) => Self::from_debug(title, &result),
            CommandOutput::AllocatedMq(result) => Self::from_debug(title, &result),
            CommandOutput::NamesrvConfig(result) => Self::from_debug(title, &result),
            CommandOutput::GetUser(result) => Self::from_serializable(title, &result),
            CommandOutput::ListUsers(result) => Self::from_serializable(title, &result),
            CommandOutput::GetAcl(result) => Self::from_serializable(title, &result),
            CommandOutput::ListAcl(result) => Self::from_serializable(title, &result),
            CommandOutput::BrokerConfig(result) => Self::from_debug(title, &result),
            CommandOutput::BrokerConfigPlan(result) => Self::from_debug(title, &result),
            CommandOutput::BrokerRuntimeStats(result) => Self::from_debug(title, &result),
            CommandOutput::BrokerEpoch(result) => Self::from_serializable(title, &result),
            CommandOutput::ColdDataFlowCtrInfo(result) => Self::from_serializable(title, &result),
            CommandOutput::ControllerConfig(result) => Self::from_serializable(title, &result),
            CommandOutput::ControllerMetadata(result) => Self::from_serializable(title, &result),
            CommandOutput::ConsumerConfig(result) => Self::from_debug(title, &result),
            CommandOutput::HaStatus(result) => Self::from_debug(title, &result),
            CommandOutput::SyncStateSet(result) => Self::from_serializable(title, &result),
            CommandOutput::BrokerLiteInfo(result) => Self::from_serializable(title, &result),
            CommandOutput::ParentTopicInfo(result) => Self::from_serializable(title, &result),
            CommandOutput::LiteTopicInfo(result) => Self::from_serializable(title, &result),
            CommandOutput::LiteGroupInfo(result) => Self::from_serializable(title, &result),
            CommandOutput::LiteClientInfo(result) => Self::from_serializable(title, &result),
        }
    }
}

#[cfg(test)]
mod direct;
#[cfg(test)]
mod pending;
#[cfg(test)]
mod topic;

#[cfg(test)]
fn assert_json(output: CommandOutput, expected: &str) {
    assert_eq!(
        CommandResultViewModel::from_output("Query", output),
        CommandResultViewModel::Json {
            title: "Query".into(),
            body: expected.into(),
        }
    );
}

#[cfg(test)]
fn assert_text(output: CommandOutput, expected: &str) {
    assert_eq!(
        CommandResultViewModel::from_output("Query", output),
        CommandResultViewModel::Text {
            title: "Query".into(),
            body: expected.into(),
        }
    );
}
