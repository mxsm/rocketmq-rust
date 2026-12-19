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

//! Transport-independent results for health and delivery diagnostics.
//! Preserve successful rows when other sources fail. A missing field is
//! local to the rules that use it, not a reason to drop an entire row.

use super::{BrokerCoverage, Comparison, GapReason, Severity};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Rows<T> {
    pub rows: Vec<T>,
    pub coverage: BrokerCoverage,
    pub gap: Option<GapReason>,
}

impl<T> Rows<T> {
    pub fn complete(rows: Vec<T>) -> Self {
        Self {
            coverage: BrokerCoverage::complete(rows.len()),
            rows,
            gap: None,
        }
    }

    pub fn missing(reason: GapReason) -> Self {
        Self {
            rows: Vec::new(),
            coverage: BrokerCoverage::default(),
            gap: Some(reason),
        }
    }

    pub fn is_complete(&self) -> bool {
        self.gap.is_none() && self.coverage.is_complete()
    }

    /// A complete response may still lack a measurement, for example on
    /// older Brokers. Only call this for evidence required by the rule.
    pub fn gap(&self, source: &'static str) -> Gap {
        Gap {
            source,
            reason: self
                .gap
                .or_else(|| self.coverage.unanswered().values().copied().next())
                .unwrap_or(GapReason::NotSupported),
            coverage: self.coverage.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gap {
    pub source: &'static str,
    pub reason: GapReason,
    pub coverage: BrokerCoverage,
}

/// Advice identifies a follow-up. Callers render the command or tool name.
#[derive(Debug, Clone, PartialEq)]
pub struct Finding<A> {
    pub severity: Severity,
    pub area: String,
    pub cause: String,
    pub confidence: f32,
    pub reasoning: String,
    pub evidence_refs: Vec<&'static str>,
    pub advice: A,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Outcome<A> {
    NotApplicable,
    Holds(Finding<A>),
    Unknown(Vec<Gap>),
    RuledOut(Comparison),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Assessment<A> {
    pub rule_id: &'static str,
    pub outcome: Outcome<A>,
}
