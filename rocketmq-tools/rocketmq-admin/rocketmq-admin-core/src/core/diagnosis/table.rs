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

//! The rules of a consumer lag diagnosis.
//!
//! MCP consumes just the findings, sorted by confidence. The detailed view
//! also explains negative and inconclusive checks in stable rule order.
//! Both views use the same predicates and never read the clock.

mod decision;

pub use decision::assess_rules;

use std::collections::BTreeSet;

use super::duration_text;
use super::evidence_id::CONSUMER_GROUP;
use super::evidence_id::CONSUMER_LAG;
use super::evidence_id::DEAD_LETTER_TOPIC_STATS;
use super::evidence_id::RETRY_TOPIC_STATS;
use super::evidence_id::TOPIC_CONFIG;
use super::evidence_id::TOPIC_ROUTE;
use super::permits_read;
use super::rate_text;
use super::Advice;
use super::Condition::{AtLeast, AtMost, Below, Equal};
use super::ConsumerGroupState;
use super::ConsumerLagEvidence;
use super::LagFigures;
use super::RuleValue::{Count, Flag, Messages, Millis, Rate, Share};
use super::Thresholds;
use super::TopicActivity;
use super::TopicConfigSummary;
use super::TopicRouteSummary;
use super::LISTED_BROKER_LIMIT;
use super::{Comparison, Condition, EvidenceCoverage, EvidenceSource, MissingEvidence, RuleOutcome, RuleValue};

/// Share of the backlog from which one Topic, one Broker or one queue counts as holding it.
pub const CONCENTRATION_RATIO: f64 = 0.70;

/// Consumption rate, in messages per second, below which a group with a backlog counts as slow.
const LOW_CONSUME_TPS: f64 = 1.0;

/// When a rule is evaluated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    /// With or without a backlog: the condition matters before messages pile up.
    Always,
    /// Only while the backlog is above the lag threshold: the rule explains a backlog.
    Backlog,
}

/// Answers a conclusion needs before it stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Coverage {
    /// One observation settles it, whatever the other Brokers would have said.
    Any,
    /// Every Broker must have answered.
    All,
}

/// One row of the rule table.
struct Rule {
    /// Part of the report contract: the identifier never changes once released.
    pub id: &'static str,
    pub scope: Scope,
    /// Reads needed by the predicate, in addition to the backlog precondition.
    pub requires: &'static [EvidenceSource],
    /// Answers needed to report the cause. A share, a rate or a median of the
    /// group total can change in either direction with each missing Broker.
    pub confirm: Coverage,
    /// Answers needed to exclude the cause.
    pub rule_out: Coverage,
    pub evaluate: fn(&RuleInput<'_>) -> Option<RuleOutcome>,
}

/// The evidence the rules read. A part that could not be collected is `None`.
pub(crate) struct RuleInput<'a> {
    pub lag: LagFigures<'a>,
    pub route: Option<&'a TopicRouteSummary>,
    pub group: Option<&'a ConsumerGroupState>,
    pub topic_config: Option<&'a TopicConfigSummary>,
    pub retry: Option<&'a TopicActivity>,
    pub dead_letter: Option<&'a TopicActivity>,
    pub thresholds: &'a Thresholds,
    /// The findings-only interface relies on the completeness fields of its summaries.
    pub coverage: Option<&'a EvidenceCoverage>,
}

impl<'a> RuleInput<'a> {
    /// The rule input of `evidence`, or `None` without consumer lag: no rule runs without it.
    pub(crate) fn new(evidence: &ConsumerLagEvidence<'a>, thresholds: &'a Thresholds) -> Option<Self> {
        evidence.lag.ok()?;
        Some(Self::from_evidence(evidence, thresholds, None))
    }

    fn from_evidence(
        evidence: &ConsumerLagEvidence<'a>,
        thresholds: &'a Thresholds,
        coverage: Option<&'a EvidenceCoverage>,
    ) -> Self {
        Self {
            lag: evidence.lag.map(|l| l.figures()).unwrap_or(LagFigures::UNOBSERVED),
            route: evidence.route.ok(),
            group: evidence.group.ok(),
            topic_config: evidence.topic_config.ok(),
            retry: evidence.retry.ok(),
            dead_letter: evidence.dead_letter.ok(),
            thresholds,
            coverage,
        }
    }

    /// Whether the backlog is above the lag threshold.
    pub(crate) fn has_backlog(&self) -> bool {
        self.lag.total_lag > self.thresholds.lag
    }

    fn has(&self, source: EvidenceSource) -> bool {
        match source {
            EvidenceSource::ConsumerLag => true,
            EvidenceSource::TopicRoute => self.route.is_some(),
            EvidenceSource::ConsumerGroup | EvidenceSource::ConsumerConnections => self.group.is_some(),
            EvidenceSource::TopicConfig => self.topic_config.is_some(),
            EvidenceSource::RetryTopicStats => self.retry.is_some(),
            EvidenceSource::DeadLetterTopicStats => self.dead_letter.is_some(),
            EvidenceSource::BrokerSummary => false,
        }
    }

    fn complete(&self, source: EvidenceSource) -> bool {
        self.coverage
            .is_none_or(|coverage| coverage.get(&source).is_some_and(|c| c.is_complete()))
    }

    fn nobody_online(&self, group: &ConsumerGroupState) -> bool {
        group.no_consumer_online()
            && self.complete(EvidenceSource::ConsumerConnections)
            && self.complete(EvidenceSource::ConsumerGroup)
    }

    fn all_disabled(&self, group: &ConsumerGroupState) -> bool {
        group.consumption_disabled_everywhere() && self.complete(EvidenceSource::ConsumerGroup)
    }

    /// Brokers that host the Topic and deny reads on it, by the route or the Topic configuration.
    ///
    /// A Broker registers a Topic with the Topic permission masked by its own, so the route shows
    /// the permission that is in effect; the Topic configuration shows where it comes from.
    fn read_denied_brokers(&self) -> BTreeSet<&'a str> {
        let mut denied = BTreeSet::new();
        if let Some(route) = self.route {
            denied.extend(
                route
                    .queues
                    .iter()
                    .filter(|queue| !permits_read(queue.perm))
                    .map(|queue| queue.broker_name.as_str()),
            );
        }
        if let Some(config) = self.topic_config {
            denied.extend(config.read_denied().iter().map(String::as_str));
        }
        denied
    }

    /// Whether every Broker that hosts the Topic denies reads.
    fn reads_denied_everywhere(&self) -> bool {
        let Some(route) = self.route else {
            return false;
        };
        if route.queues.is_empty() || !self.complete(EvidenceSource::TopicRoute) {
            return false;
        }
        let denied = self.read_denied_brokers();
        // Keep the findings-only projection stable. When deciding coverage,
        // an extra Broker from a different configuration snapshot cannot
        // stand in for a Broker on the route.
        if self.coverage.is_none() {
            return denied.len() >= route.queues.len();
        }
        route
            .queues
            .iter()
            .all(|queue| denied.contains(queue.broker_name.as_str()))
    }

    /// Whether the evidence establishes that the group cannot consume at all. Such a group is not
    /// slow, and its backlog is never harmless.
    pub(crate) fn consumption_stopped(&self) -> bool {
        self.group
            .is_some_and(|group| self.nobody_online(group) || self.all_disabled(group))
            || self.reads_denied_everywhere()
    }
}

/// What a rule concluded.
#[derive(Debug, Clone, PartialEq)]
pub struct Finding {
    pub cause: String,
    pub confidence: f32,
    pub reasoning: String,
    /// The evidence items the conclusion rests on.
    pub evidence_refs: Vec<&'static str>,
    /// Whether the condition stops the group from consuming at all.
    pub stops_consumption: bool,
    pub advice: Advice,
}

/// Conclusions that are not the result of a rule firing.
pub mod conclusion {
    pub const BACKLOG_WITHIN_THRESHOLD: &str = "backlog_within_threshold";
    pub const CAUSE_NOT_ISOLATED: &str = "cause_not_isolated";
    pub const NO_QUEUE_ROWS: &str = "no_queue_rows";
    pub const TARGET_NOT_FOUND: &str = "target_not_found";
}

const RULES: &[Rule] = &[
    Rule {
        id: "no_online_consumer",
        scope: Scope::Always,
        requires: &[EvidenceSource::ConsumerConnections, EvidenceSource::ConsumerGroup],
        confirm: Coverage::Any,
        rule_out: Coverage::Any,
        evaluate: no_online_consumer,
    },
    Rule {
        id: "consumption_disabled",
        scope: Scope::Always,
        requires: &[EvidenceSource::ConsumerGroup],
        confirm: Coverage::Any,
        rule_out: Coverage::All,
        evaluate: consumption_disabled,
    },
    Rule {
        id: "read_permission_missing",
        scope: Scope::Always,
        requires: &[EvidenceSource::TopicRoute],
        confirm: Coverage::Any,
        rule_out: Coverage::All,
        evaluate: read_permission_missing,
    },
    Rule {
        id: "consumer_missing_on_broker",
        scope: Scope::Backlog,
        requires: &[
            EvidenceSource::ConsumerLag,
            EvidenceSource::ConsumerConnections,
            EvidenceSource::ConsumerGroup,
        ],
        confirm: Coverage::Any,
        rule_out: Coverage::All,
        evaluate: consumer_missing_on_broker,
    },
    Rule {
        id: "consume_throughput_low",
        scope: Scope::Backlog,
        requires: &[EvidenceSource::ConsumerLag],
        confirm: Coverage::All,
        rule_out: Coverage::Any,
        evaluate: consume_throughput_low,
    },
    Rule {
        id: "lag_concentrated_on_broker",
        scope: Scope::Backlog,
        requires: &[EvidenceSource::ConsumerLag],
        confirm: Coverage::All,
        rule_out: Coverage::All,
        evaluate: lag_concentrated_on_broker,
    },
    Rule {
        id: "lag_concentrated_on_queue",
        scope: Scope::Backlog,
        requires: &[EvidenceSource::ConsumerLag],
        confirm: Coverage::All,
        rule_out: Coverage::All,
        evaluate: lag_concentrated_on_queue,
    },
    Rule {
        id: "consume_delay",
        scope: Scope::Backlog,
        requires: &[EvidenceSource::ConsumerLag],
        confirm: Coverage::All,
        rule_out: Coverage::All,
        evaluate: consume_delay,
    },
    Rule {
        id: "pop_inflight_high",
        scope: Scope::Backlog,
        requires: &[
            EvidenceSource::ConsumerLag,
            EvidenceSource::ConsumerConnections,
            EvidenceSource::ConsumerGroup,
        ],
        confirm: Coverage::Any,
        rule_out: Coverage::All,
        evaluate: pop_inflight_high,
    },
    Rule {
        id: "retry_queue_growing",
        scope: Scope::Backlog,
        requires: &[EvidenceSource::RetryTopicStats],
        confirm: Coverage::Any,
        rule_out: Coverage::All,
        evaluate: retry_queue_growing,
    },
    Rule {
        id: "dead_letter_queue_growing",
        scope: Scope::Backlog,
        requires: &[EvidenceSource::DeadLetterTopicStats],
        confirm: Coverage::Any,
        rule_out: Coverage::All,
        evaluate: dead_letter_queue_growing,
    },
];

/// Evaluates every rule that applies and returns what fired, most confident first.
pub(crate) fn evaluate(input: &RuleInput<'_>) -> Vec<(&'static str, Finding)> {
    let backlog = input.has_backlog();
    let mut fired = RULES
        .iter()
        .filter(|rule| backlog || rule.scope == Scope::Always)
        .filter(|rule| rule.requires.iter().all(|evidence| input.has(*evidence)))
        .filter_map(|rule| match (rule.evaluate)(input)? {
            RuleOutcome::Holds(finding) => Some((rule.id, finding)),
            _ => None,
        })
        .collect::<Vec<_>>();
    // The sort is stable, so equally confident conclusions keep the order of the table.
    fired.sort_by(|left, right| right.1.confidence.total_cmp(&left.1.confidence));
    fired
}

fn ruled_out(metric: &'static str, actual: RuleValue, condition: Condition, threshold: RuleValue) -> RuleOutcome {
    RuleOutcome::RuledOut(Comparison {
        metric,
        actual,
        condition,
        threshold,
    })
}

fn unmeasured(source: EvidenceSource, metric: &'static str) -> RuleOutcome {
    RuleOutcome::Unknown(vec![MissingEvidence::Measurement { source, metric }])
}

fn no_online_consumer(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let group = input.group?;
    if group.online_broker_count > 0 {
        return Some(ruled_out(
            "online_broker_count",
            Count(group.online_broker_count as u64),
            Equal,
            Count(0),
        ));
    }
    if !input.nobody_online(group) {
        return Some(unmeasured(EvidenceSource::ConsumerConnections, "online_broker_count"));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "No consumer of the group is online".to_string(),
        confidence: 0.90,
        reasoning: format!(
            "All {} Brokers that hold the configuration of the group report no connected consumer.",
            group.configured_broker_count
        ),
        evidence_refs: vec![CONSUMER_GROUP],
        stops_consumption: true,
        advice: Advice::StartConsumers,
    }))
}

fn consumption_disabled(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let group = input.group?;
    if group.consume_disabled_broker_count == 0 {
        if !group.enablement_known {
            return Some(unmeasured(EvidenceSource::ConsumerGroup, "consume_enable"));
        }
        return Some(ruled_out("consume_disabled_broker_count", Count(0), AtLeast, Count(1)));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "Consumption is disabled for the group".to_string(),
        confidence: 0.92,
        reasoning: format!(
            "consume_enable is false on {} of {} Brokers that hold the configuration of the group: {}.",
            group.consume_disabled_broker_count,
            group.configured_broker_count,
            names(
                group.consume_disabled_brokers.iter().map(String::as_str),
                group.consume_disabled_broker_count
            )
        ),
        evidence_refs: vec![CONSUMER_GROUP],
        stops_consumption: input.all_disabled(group),
        advice: Advice::EnableConsumption {
            brokers: group.disabled_brokers().iter().cloned().collect(),
        },
    }))
}

fn read_permission_missing(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let route = input.route?;
    let denied = input.read_denied_brokers();
    if denied.is_empty() {
        return Some(ruled_out("read_denied_broker_count", Count(0), AtLeast, Count(1)));
    }
    let mut reasoning = format!(
        "Reads are denied on {} of {} Brokers that host the Topic: {}.",
        denied.len(),
        route.queues.len(),
        names(denied.iter().copied(), denied.len())
    );
    let mut evidence_refs = vec![TOPIC_ROUTE];
    if let Some(config) = input.topic_config {
        evidence_refs.push(TOPIC_CONFIG);
        let by_topic = denied.iter().filter(|broker| config.denies_read_on(broker)).count();
        let by_broker = denied.iter().filter(|broker| config.allows_read_on(broker)).count();
        if by_topic > 0 {
            reasoning.push_str(&format!(" The Topic permission denies reads on {by_topic} of them."));
        }
        if by_broker > 0 {
            reasoning.push_str(&format!(
                " On {by_broker} of them the Topic permission allows reads, so the Broker permission denies them."
            ));
        }
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "The Topic cannot be read on every Broker that hosts it".to_string(),
        confidence: 0.90,
        reasoning,
        evidence_refs,
        stops_consumption: input.reads_denied_everywhere(),
        advice: Advice::RestoreReadPermission {
            brokers: denied.iter().map(|name| (*name).to_owned()).collect(),
        },
    }))
}

fn consumer_missing_on_broker(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let group = input.group?;
    // With no consumer anywhere, `no_online_consumer` is the conclusion.
    if input.nobody_online(group) {
        return Some(ruled_out("online_broker_count", Count(0), AtLeast, Count(1)));
    }
    let unattended = input
        .lag
        .queues
        .brokers
        .iter()
        .filter(|broker| broker.lag > 0 && group.is_offline_on(&broker.broker_name))
        .collect::<Vec<_>>();
    if unattended.is_empty() {
        return Some(ruled_out(
            "unattended_lagging_broker_count",
            Count(0),
            AtLeast,
            Count(1),
        ));
    }
    // Silent Brokers may hold the only consumers, or the group may have none
    // at all. Only a known consumer elsewhere makes this a local problem.
    if input.coverage.is_some() && group.online_broker_count == 0 {
        return Some(unmeasured(EvidenceSource::ConsumerConnections, "online_broker_count"));
    }
    let lag = unattended
        .iter()
        .fold(0_i64, |total, broker| total.saturating_add(broker.lag));
    Some(RuleOutcome::Holds(Finding {
        cause: "No consumer of the group is connected to a Broker that holds lag".to_string(),
        confidence: 0.85,
        reasoning: format!(
            "{} of total_lag={} sits on {} Brokers that report no connected consumer of the group: {}.",
            lag,
            input.lag.total_lag,
            unattended.len(),
            names(
                unattended.iter().map(|broker| broker.broker_name.as_str()),
                unattended.len()
            )
        ),
        evidence_refs: vec![CONSUMER_LAG, CONSUMER_GROUP],
        stops_consumption: false,
        advice: Advice::CheckBrokerConnections {
            brokers: unattended.iter().map(|broker| broker.broker_name.clone()).collect(),
        },
    }))
}

fn consume_throughput_low(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    // A group that cannot consume has no throughput to judge; the rule that says why it cannot
    // consume is the conclusion.
    if input.consumption_stopped() {
        return Some(ruled_out("consumption_stopped", Flag(true), Equal, Flag(false)));
    }
    let tps = input.lag.consume_tps;
    if input.coverage.is_some() && (!tps.is_finite() || tps < 0.0) {
        return Some(unmeasured(EvidenceSource::ConsumerLag, "consume_tps"));
    }
    if tps >= LOW_CONSUME_TPS {
        return Some(ruled_out("consume_tps", Rate(tps), Below, Rate(LOW_CONSUME_TPS)));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "Consumer throughput is too low for the backlog".to_string(),
        confidence: 0.72,
        reasoning: format!(
            "consume_tps={} while total_lag={}.",
            input.lag.consume_tps, input.lag.total_lag
        ),
        evidence_refs: vec![CONSUMER_LAG],
        stops_consumption: false,
        advice: Advice::ScaleConsumers {
            total_lag: input.lag.total_lag,
        },
    }))
}

fn lag_concentrated_on_broker(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let lag = input.lag;
    if lag.queues.brokers.len() < 2 {
        return Some(ruled_out(
            "broker_count",
            Count(lag.queues.brokers.len() as u64),
            AtLeast,
            Count(2),
        ));
    }
    let top = lag.queues.brokers.first()?;
    let broker_share = share(top.lag, lag.total_lag);
    if broker_share < CONCENTRATION_RATIO {
        return Some(ruled_out(
            "max_broker_share",
            Share(broker_share),
            AtLeast,
            Share(CONCENTRATION_RATIO),
        ));
    }
    // One queue that holds the share is a queue finding, whichever Broker hosts it.
    let queue_share = share(lag.queues.max_queue_lag, lag.total_lag);
    if queue_share >= CONCENTRATION_RATIO {
        return Some(ruled_out(
            "max_queue_share",
            Share(queue_share),
            Below,
            Share(CONCENTRATION_RATIO),
        ));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: format!("Lag is concentrated on Broker {}", top.broker_name),
        confidence: 0.70,
        reasoning: format!(
            "{} holds lag={} on {} queues, {:.0}% of total_lag={} across {} Brokers.",
            top.broker_name,
            top.lag,
            top.queue_count,
            broker_share * 100.0,
            lag.total_lag,
            lag.queues.brokers.len()
        ),
        evidence_refs: vec![CONSUMER_LAG],
        stops_consumption: false,
        advice: Advice::CompareBroker {
            broker: top.broker_name.clone(),
        },
    }))
}

fn lag_concentrated_on_queue(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let lag = input.lag;
    let ratio = share(lag.queues.max_queue_lag, lag.total_lag);
    if lag.queues.queue_count < 2 {
        return Some(ruled_out(
            "queue_count",
            Count(lag.queues.queue_count as u64),
            AtLeast,
            Count(2),
        ));
    }
    if ratio < CONCENTRATION_RATIO {
        return Some(ruled_out(
            "max_queue_share",
            Share(ratio),
            AtLeast,
            Share(CONCENTRATION_RATIO),
        ));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "Lag is concentrated on a small subset of queues".to_string(),
        confidence: 0.68,
        reasoning: format!(
            "max_queue_lag={} accounts for {:.0}% of total_lag={}.",
            lag.queues.max_queue_lag,
            ratio * 100.0,
            lag.total_lag
        ),
        evidence_refs: vec![CONSUMER_LAG],
        stops_consumption: false,
        advice: Advice::InspectQueues {
            max_queue_lag: lag.queues.max_queue_lag,
        },
    }))
}

fn consume_delay(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let Some(delay) = input.lag.delay.consume_delay_ms else {
        return Some(unmeasured(EvidenceSource::ConsumerLag, "consume_delay_ms"));
    };
    if delay < input.thresholds.consume_delay_ms {
        return Some(ruled_out(
            "consume_delay_ms",
            Millis(delay),
            AtLeast,
            Millis(input.thresholds.consume_delay_ms),
        ));
    }
    let mut reasoning = format!(
        "At least half of the backlog sits on queues whose last consumed message was stored {} ago or earlier; the \
         threshold is {}.",
        duration_text(delay),
        duration_text(input.thresholds.consume_delay_ms)
    );
    if let Some(rate) = input.lag.delay.estimated_produce_tps {
        reasoning.push_str(&format!(" The backlog built up at about {}.", rate_text(rate)));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: format!("Consumption is {} behind production", duration_text(delay)),
        confidence: 0.60,
        reasoning,
        evidence_refs: vec![CONSUMER_LAG],
        stops_consumption: false,
        advice: Advice::CompareOffsets,
    }))
}

fn pop_inflight_high(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let group = input.group?;
    if !group.uses_pop() {
        if !group.consume_types_known {
            return Some(unmeasured(EvidenceSource::ConsumerConnections, "consume_type"));
        }
        return Some(ruled_out("uses_pop", Flag(false), Equal, Flag(true)));
    }
    if input.lag.inflight_total < input.thresholds.pop_inflight {
        return Some(ruled_out(
            "inflight_total",
            Messages(input.lag.inflight_total),
            AtLeast,
            Messages(input.thresholds.pop_inflight),
        ));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "POP consumers hold many messages without acknowledging them".to_string(),
        confidence: 0.70,
        reasoning: format!(
            "The group consumes in POP mode and inflight_total={} is at or above the threshold of {}.",
            input.lag.inflight_total, input.thresholds.pop_inflight
        ),
        evidence_refs: vec![CONSUMER_LAG, CONSUMER_GROUP],
        stops_consumption: false,
        advice: Advice::CheckAcknowledgements,
    }))
}

fn retry_queue_growing(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let retry = input.retry?;
    if !retry.grew_within(input.thresholds.retry_activity_window_ms) {
        return Some(no_growth(
            EvidenceSource::RetryTopicStats,
            retry,
            input.thresholds.retry_activity_window_ms,
        ));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "Consumption is failing and messages are being retried".to_string(),
        confidence: 0.60,
        reasoning: system_topic_reasoning("retry", retry, input.thresholds.retry_activity_window_ms),
        evidence_refs: vec![RETRY_TOPIC_STATS],
        stops_consumption: false,
        advice: Advice::InspectRetries,
    }))
}

fn dead_letter_queue_growing(input: &RuleInput<'_>) -> Option<RuleOutcome> {
    let dead_letter = input.dead_letter?;
    if !dead_letter.grew_within(input.thresholds.retry_activity_window_ms) {
        return Some(no_growth(
            EvidenceSource::DeadLetterTopicStats,
            dead_letter,
            input.thresholds.retry_activity_window_ms,
        ));
    }
    Some(RuleOutcome::Holds(Finding {
        cause: "Messages exhausted their retries and were dead-lettered".to_string(),
        confidence: 0.65,
        reasoning: system_topic_reasoning("dead-letter", dead_letter, input.thresholds.retry_activity_window_ms),
        evidence_refs: vec![DEAD_LETTER_TOPIC_STATS],
        stops_consumption: false,
        advice: Advice::InspectDeadLetters,
    }))
}

fn no_growth(source: EvidenceSource, activity: &TopicActivity, window_ms: u64) -> RuleOutcome {
    if activity.message_count == 0 {
        return ruled_out("message_count", Count(0), AtLeast, Count(1));
    }
    match activity.last_message_age_ms {
        Some(age) => ruled_out("last_message_age_ms", Millis(age), AtMost, Millis(window_ms)),
        None => unmeasured(source, "last_message_age_ms"),
    }
}

fn system_topic_reasoning(kind: &str, activity: &TopicActivity, window_ms: u64) -> String {
    format!(
        "The {kind} Topic of the group holds {} messages and received one {} ago, within the window of {}.",
        activity.message_count,
        duration_text(activity.last_message_age_ms.unwrap_or_default()),
        duration_text(window_ms)
    )
}

/// The share of `total` that `part` is, or zero when there is no total to share.
pub fn share(part: i64, total: i64) -> f64 {
    if total <= 0 {
        return 0.0;
    }
    part as f64 / total as f64
}

/// Writes up to [`LISTED_BROKER_LIMIT`] names and says how many more there are.
fn names<'a>(listed: impl Iterator<Item = &'a str>, total: usize) -> String {
    let listed = listed.take(LISTED_BROKER_LIMIT).collect::<Vec<_>>();
    let omitted = total.saturating_sub(listed.len());
    if omitted == 0 {
        listed.join(", ")
    } else {
        format!("{} and {omitted} more", listed.join(", "))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::consumer_observation::QueryConsumerGroupDetailsResult;
    use crate::core::topic_observation::QueryTopicConfigResult;

    #[test]
    fn rule_identifiers_are_unique_and_name_known_evidence() {
        let group = ConsumerGroupState::from_observation(
            String::new(),
            String::new(),
            QueryConsumerGroupDetailsResult {
                consumer_group: "orders".into(),
                total_connection_count: 0,
                brokers: vec![],
            },
            true,
        );
        let route = TopicRouteSummary {
            cluster: String::new(),
            topic: "trades".into(),
            brokers: vec![],
            read_queue_count: 0,
            write_queue_count: 0,
            queues: vec![],
            generated_at: String::new(),
        };
        let config = TopicConfigSummary::from_observation(
            String::new(),
            String::new(),
            QueryTopicConfigResult {
                topic: route.topic.clone(),
                brokers: vec![],
                inconsistent_fields: vec![],
            },
        );
        let activity = TopicActivity {
            cluster: String::new(),
            topic: String::new(),
            exists: false,
            queue_count: 0,
            message_count: 0,
            last_message_at: None,
            last_message_age_ms: None,
            generated_at: String::new(),
        };
        let input = RuleInput {
            lag: LagFigures::UNOBSERVED,
            route: Some(&route),
            group: Some(&group),
            topic_config: Some(&config),
            retry: Some(&activity),
            dead_letter: Some(&activity),
            thresholds: &Thresholds::DEFAULT,
            coverage: None,
        };
        let mut ids = BTreeSet::new();
        for rule in RULES {
            assert!(ids.insert(rule.id), "duplicate lag rule {}", rule.id);
            for required in rule.requires {
                assert!(
                    input.has(*required),
                    "{} requires unknown evidence {required:?}",
                    rule.id
                );
            }
        }
    }
}
