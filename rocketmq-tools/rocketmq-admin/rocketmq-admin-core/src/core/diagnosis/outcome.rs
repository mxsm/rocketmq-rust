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

//! Evidence for deciding a negative result. Coverage belongs to the read,
//! independently of how many rows a summary happens to retain.

use std::collections::BTreeMap;

use super::{EvidenceGap, EvidenceSource, Finding, GapReason};
use crate::core::query::sanitize_logical_target;

/// Broker responses for one read. A successful empty response counts as an
/// answer. If the inventory itself is incomplete, the expected count is unknown.
/// Failure lists can be truncated, so the counts are independent of the names.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BrokerCoverage {
    pub expected: Option<usize>,
    pub answered: usize,
    unanswered: BTreeMap<String, GapReason>,
}

impl BrokerCoverage {
    pub fn complete(answered: usize) -> Self {
        Self {
            expected: Some(answered),
            answered,
            unanswered: BTreeMap::new(),
        }
    }

    /// Use the logical Broker name for each known failure. As with admin query
    /// failures, an endpoint or an unsafe identifier is never an output label.
    pub fn new<'a>(
        expected: Option<usize>,
        answered: usize,
        unanswered: impl IntoIterator<Item = (&'a str, GapReason)>,
    ) -> Self {
        Self {
            expected,
            answered,
            unanswered: unanswered
                .into_iter()
                .map(|(name, reason)| (sanitize_logical_target(name), reason))
                .collect(),
        }
    }

    pub fn unanswered(&self) -> &BTreeMap<String, GapReason> {
        &self.unanswered
    }

    /// A confirmed empty inventory is complete. A failed read is still a gap
    /// even if a caller separately supplied a complete inventory.
    pub fn is_complete(&self) -> bool {
        self.expected == Some(self.answered) && self.unanswered.is_empty()
    }
}

/// Entries for group configuration and connections are independent. A Broker
/// may provide a valid configuration even when its connection lookup fails.
/// Absence of an entry means coverage has not been established.
pub type EvidenceCoverage = BTreeMap<EvidenceSource, BrokerCoverage>;

/// A missing read, a partial inventory, or a field that could not be measured
/// inside an otherwise successful read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MissingEvidence {
    Read(EvidenceGap),
    Coverage {
        source: EvidenceSource,
        coverage: BrokerCoverage,
    },
    Measurement {
        source: EvidenceSource,
        metric: &'static str,
    },
}

/// Keep exact counts and durations as integers and distinguish units for renderers.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RuleValue {
    Count(u64),
    Bytes(i64),
    Messages(i64),
    Millis(u64),
    Rate(f64),
    Share(f64),
    Flag(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Condition {
    Equal,
    AtLeast,
    AtMost,
    Below,
}

/// A failed condition of the rule, including the observed value and the
/// threshold that would have satisfied it. For compound rules this identifies
/// the failed prerequisite, such as too few queues to compare.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Comparison {
    pub metric: &'static str,
    pub actual: RuleValue,
    pub condition: Condition,
    pub threshold: RuleValue,
}

#[derive(Debug, Clone, PartialEq)]
pub enum RuleOutcome {
    NotApplicable,
    Holds(Finding),
    Unknown(Vec<MissingEvidence>),
    RuledOut(Comparison),
}

#[derive(Debug, Clone, PartialEq)]
pub struct RuleAssessment {
    pub rule_id: &'static str,
    pub outcome: RuleOutcome,
}
