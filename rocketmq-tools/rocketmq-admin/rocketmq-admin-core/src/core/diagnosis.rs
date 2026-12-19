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

//! Diagnosis over completed reads. Callers own the observation clock,
//! snapshots, transport failures and the presentation of the recommended actions.

pub mod broker;
pub mod cluster;
pub mod delivery;
pub mod health;
mod lag;
mod observations;
mod outcome;
mod policy;
mod severity;
mod table;

pub use lag::{
    BrokerLag, ConsumeDelay, ConsumerLagSummary, LagFigures, QueueLag, QueueLagBreakdown, TopicRouteBroker,
    TopicRouteSummary,
};
pub use observations::{
    duration_text, elapsed_millis, permits_read, permits_write, rate_text, ConsumerGroupState, TopicActivity,
    TopicConfigSummary, LISTED_BROKER_LIMIT,
};
pub use outcome::{
    BrokerCoverage, Comparison, Condition, EvidenceCoverage, MissingEvidence, RuleAssessment, RuleOutcome, RuleValue,
};
pub use policy::{ConsumerLagPolicy, DiagnosisOverride, Thresholds};
pub use severity::{grade, Severity};
pub use table::{assess_rules, conclusion, share, Finding, CONCENTRATION_RATIO};

/// Stable report version. Moving the evaluator does not revise the diagnostic contract.
pub const CONSUMER_LAG_RULES_VERSION: &str = "rocketmq-mcp.rules.consumer-lag.v3";

/// Identifiers of the evidence items of a consumer lag diagnosis. A report names an item by its
/// identifier wherever it refers to evidence.
pub mod evidence_id {
    pub const CONSUMER_LAG: &str = "consumer_lag";
    pub const TOPIC_ROUTE: &str = "topic_route";
    pub const BROKER_SUMMARY: &str = "broker_summary";
    pub const CONSUMER_GROUP: &str = "consumer_group";
    pub const CONSUMER_CONNECTIONS: &str = "consumer_connections";
    pub const TOPIC_CONFIG: &str = "topic_config";
    pub const RETRY_TOPIC_STATS: &str = "retry_topic_stats";
    pub const DEAD_LETTER_TOPIC_STATS: &str = "dead_letter_topic_stats";
}

/// One lookup in the lag evidence set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum EvidenceSource {
    ConsumerLag,
    TopicRoute,
    BrokerSummary,
    ConsumerGroup,
    /// Connection coverage can differ from configuration coverage on the same Broker.
    ConsumerConnections,
    TopicConfig,
    RetryTopicStats,
    DeadLetterTopicStats,
}

impl EvidenceSource {
    pub const fn id(self) -> &'static str {
        match self {
            Self::ConsumerLag => evidence_id::CONSUMER_LAG,
            Self::TopicRoute => evidence_id::TOPIC_ROUTE,
            Self::BrokerSummary => evidence_id::BROKER_SUMMARY,
            Self::ConsumerGroup => evidence_id::CONSUMER_GROUP,
            Self::ConsumerConnections => evidence_id::CONSUMER_CONNECTIONS,
            Self::TopicConfig => evidence_id::TOPIC_CONFIG,
            Self::RetryTopicStats => evidence_id::RETRY_TOPIC_STATS,
            Self::DeadLetterTopicStats => evidence_id::DEAD_LETTER_TOPIC_STATS,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MissingTarget {
    Topic,
    ConsumerGroup,
}

/// A failed read is different from a confirmed absence. A missing supporting
/// object does not establish that the Topic or Consumer Group itself is absent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GapReason {
    Timeout,
    Unreachable,
    PermissionDenied,
    ObjectMissing(Option<MissingTarget>),
    NotSupported,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EvidenceGap {
    pub source: EvidenceSource,
    pub reason: GapReason,
}

/// Borrow the collected summaries so callers can retain their detailed
/// diagnostics for a snapshot. No rule reads the underlying error or a client.
#[derive(Debug, Clone, Copy)]
pub struct ConsumerLagEvidence<'a> {
    pub lag: Result<&'a ConsumerLagSummary, EvidenceGap>,
    pub route: Result<&'a TopicRouteSummary, EvidenceGap>,
    /// No Broker is selected without lag. Its payload is used only for the report.
    pub broker: Option<Result<&'a str, EvidenceGap>>,
    pub group: Result<&'a ConsumerGroupState, EvidenceGap>,
    pub topic_config: Result<&'a TopicConfigSummary, EvidenceGap>,
    pub retry: Result<&'a TopicActivity, EvidenceGap>,
    pub dead_letter: Result<&'a TopicActivity, EvidenceGap>,
}

impl ConsumerLagEvidence<'_> {
    /// Prefer the route lookup when it explains a missing lag result. Report
    /// each missing target once even if both lookups established its absence.
    pub fn missing_targets(&self) -> Vec<(MissingTarget, EvidenceSource)> {
        let mut targets = Vec::new();
        for gap in [self.route.err(), self.lag.err()].into_iter().flatten() {
            let GapReason::ObjectMissing(Some(entity)) = gap.reason else {
                continue;
            };
            if !targets.iter().any(|(target, _)| *target == entity) {
                targets.push((entity, gap.source));
            }
        }
        targets
    }
}

/// An action a caller can present in its own vocabulary. Broker lists are
/// complete even when the corresponding explanation abbreviates long lists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Advice {
    StartConsumers,
    EnableConsumption { brokers: Vec<String> },
    RestoreReadPermission { brokers: Vec<String> },
    CheckBrokerConnections { brokers: Vec<String> },
    ScaleConsumers { total_lag: i64 },
    CompareBroker { broker: String },
    InspectQueues { max_queue_lag: i64 },
    CompareOffsets,
    CheckAcknowledgements,
    InspectRetries,
    InspectDeadLetters,
}

/// The conclusions of the lag rules, ordered by decreasing confidence.
#[derive(Clone, Debug, PartialEq)]
pub struct Assessment {
    pub severity: Severity,
    pub backlog: bool,
    pub findings: Vec<(&'static str, Finding)>,
}

/// A per-Topic diagnosis requires a successful backlog measurement.
pub fn assess(evidence: &ConsumerLagEvidence<'_>, thresholds: &Thresholds) -> Assessment {
    let Some(input) = table::RuleInput::new(evidence, thresholds) else {
        return Assessment {
            severity: Severity::Unknown,
            backlog: false,
            findings: Vec::new(),
        };
    };
    evaluate(&input)
}

/// A group-wide diagnosis can identify stopped consumption even when
/// progress was unavailable. The unobserved backlog itself stays unknown.
pub fn assess_group(
    progress: Option<LagFigures<'_>>,
    group: Option<&ConsumerGroupState>,
    retry: Option<&TopicActivity>,
    dead_letter: Option<&TopicActivity>,
    thresholds: &Thresholds,
) -> Assessment {
    let input = table::RuleInput {
        lag: progress.unwrap_or(LagFigures::UNOBSERVED),
        route: None,
        group,
        topic_config: None,
        retry,
        dead_letter,
        thresholds,
        coverage: None,
    };
    evaluate(&input)
}

fn evaluate(input: &table::RuleInput<'_>) -> Assessment {
    Assessment {
        severity: grade(input.lag, input.thresholds, input.consumption_stopped()),
        backlog: input.has_backlog(),
        findings: table::evaluate(input),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_confirmed_missing_targets_are_reported_and_route_takes_precedence() {
        let unavailable = |source| EvidenceGap {
            source,
            reason: GapReason::Unreachable,
        };
        let missing = |source, target| EvidenceGap {
            source,
            reason: GapReason::ObjectMissing(Some(target)),
        };
        let mut evidence = ConsumerLagEvidence {
            lag: Err(unavailable(EvidenceSource::ConsumerLag)),
            route: Err(unavailable(EvidenceSource::TopicRoute)),
            broker: None,
            group: Err(unavailable(EvidenceSource::ConsumerGroup)),
            topic_config: Err(unavailable(EvidenceSource::TopicConfig)),
            retry: Err(missing(EvidenceSource::RetryTopicStats, MissingTarget::Topic)),
            dead_letter: Err(unavailable(EvidenceSource::DeadLetterTopicStats)),
        };
        assert!(evidence.missing_targets().is_empty());
        let report = assess(&evidence, &Thresholds::DEFAULT);
        assert_eq!(report.severity, Severity::Unknown);
        assert!(!report.backlog);
        assert!(report.findings.is_empty());

        evidence.route = Err(missing(EvidenceSource::TopicRoute, MissingTarget::Topic));
        evidence.lag = Err(missing(EvidenceSource::ConsumerLag, MissingTarget::Topic));
        assert_eq!(
            evidence.missing_targets(),
            [(MissingTarget::Topic, EvidenceSource::TopicRoute)]
        );
        evidence.lag = Err(missing(EvidenceSource::ConsumerLag, MissingTarget::ConsumerGroup));
        assert_eq!(
            evidence.missing_targets(),
            [
                (MissingTarget::Topic, EvidenceSource::TopicRoute),
                (MissingTarget::ConsumerGroup, EvidenceSource::ConsumerLag),
            ]
        );
    }
}
