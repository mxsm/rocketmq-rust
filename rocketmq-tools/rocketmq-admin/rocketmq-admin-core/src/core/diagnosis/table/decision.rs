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

//! The scope of a rule and the evidence needed to exclude it are different.
//! An observation on one Broker survives gaps in other Brokers' replies. A
//! conclusion about the whole backlog does not.

use super::{Coverage, Rule, RuleInput, Scope, RULES};
use crate::core::diagnosis::{
    BrokerCoverage, ConsumerLagEvidence, EvidenceCoverage, EvidenceGap, EvidenceSource, MissingEvidence,
    RuleAssessment, RuleOutcome, Thresholds,
};

/// Evaluate every rule once, in declaration order. A caller can present each
/// outcome or group the findings without running a second set of predicates.
/// This is separate from the findings-only report consumed by MCP.
pub fn assess_rules(
    evidence: &ConsumerLagEvidence<'_>,
    coverage: &EvidenceCoverage,
    thresholds: &Thresholds,
) -> Vec<RuleAssessment> {
    let input = RuleInput::from_evidence(evidence, thresholds, Some(coverage));
    RULES
        .iter()
        .map(|rule| RuleAssessment {
            rule_id: rule.id,
            outcome: rule.decide(&input, evidence, coverage),
        })
        .collect()
}

impl Rule {
    fn decide(
        &self,
        input: &RuleInput<'_>,
        evidence: &ConsumerLagEvidence<'_>,
        coverage: &EvidenceCoverage,
    ) -> RuleOutcome {
        use EvidenceSource::ConsumerLag;

        // A partial sum above the threshold proves a backlog. A smaller partial
        // sum cannot prove that the rule is out of scope.
        if self.scope == Scope::Backlog {
            if let Err(gap) = evidence.lag {
                let mut missing = Vec::new();
                record_failure(&mut missing, gap, coverage);
                return RuleOutcome::Unknown(missing);
            }
            if !input.has_backlog() || input.lag.queues.queue_count == 0 {
                if !input.complete(ConsumerLag) {
                    return RuleOutcome::Unknown(vec![incomplete(ConsumerLag, coverage)]);
                }
                if input.lag.queues.queue_count == 0 {
                    return super::unmeasured(ConsumerLag, "queue_count");
                }
                return RuleOutcome::NotApplicable;
            }
        }

        let checked = match (self.evaluate)(input) {
            Some(outcome @ RuleOutcome::Holds(_)) if self.confirm == Coverage::Any => return outcome,
            other => other,
        };

        let mut missing = Vec::new();
        for &source in self.requires {
            if let Some(gap) = read_gap(evidence, source) {
                record_failure(&mut missing, gap, coverage);
                continue;
            }
            // One positive counterexample can rule out a universal claim.
            // Silence (e.g. only offline replies) is not a counterexample.
            let covered = match self.rule_out {
                Coverage::Any if matches!(checked, Some(RuleOutcome::RuledOut(_))) => {
                    coverage.get(&source).is_some_and(|c| c.answered > 0)
                }
                Coverage::Any | Coverage::All => input.complete(source),
            };
            if !covered {
                missing.push(incomplete(source, coverage));
            } else if source == EvidenceSource::ConsumerConnections
                && self.rule_out == Coverage::All
                && input.group.is_some_and(|group| !group.connections_complete)
            {
                missing.push(MissingEvidence::Measurement {
                    source,
                    metric: "connections_complete",
                });
            }
        }
        if !missing.is_empty() {
            return RuleOutcome::Unknown(missing);
        }
        checked.unwrap_or_else(|| super::unmeasured(ConsumerLag, "queues"))
    }
}

fn record_failure(missing: &mut Vec<MissingEvidence>, gap: EvidenceGap, coverage: &EvidenceCoverage) {
    // A failed group lookup can be required both for configuration and connections.
    if missing.contains(&MissingEvidence::Read(gap)) {
        return;
    }
    missing.push(MissingEvidence::Read(gap));
    if coverage.get(&gap.source).is_some_and(|c| !c.is_complete()) {
        missing.push(incomplete(gap.source, coverage));
    }
}

fn incomplete(source: EvidenceSource, coverage: &EvidenceCoverage) -> MissingEvidence {
    MissingEvidence::Coverage {
        source,
        coverage: coverage.get(&source).cloned().unwrap_or_else(BrokerCoverage::default),
    }
}

fn read_gap(evidence: &ConsumerLagEvidence<'_>, source: EvidenceSource) -> Option<EvidenceGap> {
    match source {
        EvidenceSource::ConsumerLag => evidence.lag.err(),
        EvidenceSource::TopicRoute => evidence.route.err(),
        EvidenceSource::ConsumerGroup | EvidenceSource::ConsumerConnections => evidence.group.err(),
        EvidenceSource::TopicConfig => evidence.topic_config.err(),
        EvidenceSource::RetryTopicStats => evidence.retry.err(),
        EvidenceSource::DeadLetterTopicStats => evidence.dead_letter.err(),
        EvidenceSource::BrokerSummary => evidence.broker.and_then(Result::err),
    }
}
