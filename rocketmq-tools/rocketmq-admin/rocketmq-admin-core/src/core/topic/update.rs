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

//! Evidence for one confirmed topic update. Only acknowledged writes count as applied.
use super::TopicConfigFieldsTargetReport;
use crate::core::supervised_mutation::MutationFailureCode;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopicUpdateOutcome {
    /// The broker acknowledged the write. The legacy RPC cannot distinguish a no-op.
    Applied,
    /// An explicit comparison established that no write was necessary.
    Unchanged,
    Conflict,
    Failed,
    /// The request may have taken effect. Read the current state before another attempt.
    Unknown,
}

impl TopicUpdateOutcome {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Applied => "applied",
            Self::Unchanged => "unchanged",
            Self::Conflict => "conflict",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

/// A closed outcome with a local explanation. Remote remarks are never display text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TopicUpdateStep {
    pub outcome: TopicUpdateOutcome,
    pub detail: &'static str,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicBrokerResult {
    /// The logical name, or the supplied address for a direct broker request.
    pub broker: String,
    pub result: TopicUpdateStep,
}

impl From<&TopicConfigFieldsTargetReport> for TopicBrokerResult {
    fn from(row: &TopicConfigFieldsTargetReport) -> Self {
        use TopicUpdateOutcome::*;
        // Unconfirmed persistence can coexist with an in-memory application.
        let (outcome, detail) = match row.failure {
            _ if row.outcome_unknown => (Unknown, "Write or persistence unconfirmed"),
            Some(MutationFailureCode::Conflict) => (Conflict, "Version changed. Refresh the configuration."),
            Some(MutationFailureCode::PersistenceFailed) if row.applied => {
                (Failed, "Applied in memory but persistence failed")
            }
            Some(MutationFailureCode::PersistenceFailed) => (Failed, "Persistence failed"),
            Some(MutationFailureCode::InvalidData) => (Failed, "Invalid configuration"),
            Some(MutationFailureCode::Unavailable) => (Failed, "Write rejected or not sent"),
            Some(MutationFailureCode::VerificationFailed) => (Unknown, "Could not verify the resulting state"),
            Some(MutationFailureCode::OrderReconciliationFailed) => (Failed, "Order configuration failed"),
            None if row.applied => (Applied, "Write acknowledged"),
            None => (Unchanged, "Already matches"),
        };
        Self {
            broker: row.target.broker_name.clone(),
            result: TopicUpdateStep { outcome, detail },
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TopicUpdateStatus {
    Succeeded,
    Partial,
    Failed,
    Unknown,
}

impl TopicUpdateStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "succeeded",
            Self::Partial => "partial",
            Self::Failed => "failed",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicUpdateReport {
    pub topic: String,
    /// One entry per target, in dispatch order. A missing master still has a row.
    pub brokers: Vec<TopicBrokerResult>,
    /// Separate NameServer step for ordered topics, including an explicit skip.
    pub order: Option<TopicUpdateStep>,
}

impl TopicUpdateReport {
    /// Uncertainty takes precedence. A no-op is satisfied but cannot make a failed batch partial.
    pub fn status(&self) -> TopicUpdateStatus {
        let mut applied = false;
        let mut failed = self.brokers.is_empty();
        for step in self.brokers.iter().map(|b| &b.result).chain(&self.order) {
            match step.outcome {
                TopicUpdateOutcome::Unknown => return TopicUpdateStatus::Unknown,
                TopicUpdateOutcome::Applied => applied = true,
                TopicUpdateOutcome::Conflict | TopicUpdateOutcome::Failed => failed = true,
                TopicUpdateOutcome::Unchanged => {}
            }
        }
        match (applied, failed) {
            (_, false) => TopicUpdateStatus::Succeeded,
            (true, true) => TopicUpdateStatus::Partial,
            (false, true) => TopicUpdateStatus::Failed,
        }
    }

    pub fn all_conflicted(&self) -> bool {
        !self.brokers.is_empty()
            && self
                .brokers
                .iter()
                .all(|row| row.result.outcome == TopicUpdateOutcome::Conflict)
    }
}

#[cfg(test)]
mod tests;
