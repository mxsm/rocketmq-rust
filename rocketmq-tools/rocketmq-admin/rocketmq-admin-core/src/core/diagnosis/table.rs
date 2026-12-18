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
//! A rule reads evidence and either draws one conclusion or stays silent. It has a stable
//! identifier, which a report carries as `root_causes[].rule_id`, and it names the evidence it
//! cannot be evaluated without, so that missing evidence silences the rule instead of turning into
//! a conclusion. Rules never read the clock: every duration they compare was measured when the
//! evidence was collected.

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
use super::ConsumerGroupState;
use super::ConsumerLagEvidence;
use super::LagFigures;
use super::Thresholds;
use super::TopicActivity;
use super::TopicConfigSummary;
use super::TopicRouteSummary;
use super::LISTED_BROKER_LIMIT;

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

/// One row of the rule table.
struct Rule {
    /// Part of the report contract: the identifier never changes once released.
    pub id: &'static str,
    pub scope: Scope,
    /// Evidence, besides consumer lag, that the rule cannot be evaluated without.
    pub requires: &'static [&'static str],
    pub evaluate: fn(&RuleInput<'_>) -> Option<Finding>,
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
}

impl<'a> RuleInput<'a> {
    /// The rule input of `evidence`, or `None` without consumer lag: no rule runs without it.
    pub(crate) fn new(evidence: &ConsumerLagEvidence<'a>, thresholds: &'a Thresholds) -> Option<Self> {
        Some(Self {
            lag: evidence.lag.ok()?.figures(),
            route: evidence.route.ok(),
            group: evidence.group.ok(),
            topic_config: evidence.topic_config.ok(),
            retry: evidence.retry.ok(),
            dead_letter: evidence.dead_letter.ok(),
            thresholds,
        })
    }

    /// Whether the backlog is above the lag threshold.
    pub(crate) fn has_backlog(&self) -> bool {
        self.lag.total_lag > self.thresholds.lag
    }

    fn has(&self, evidence: &str) -> bool {
        match evidence {
            CONSUMER_LAG => true,
            TOPIC_ROUTE => self.route.is_some(),
            CONSUMER_GROUP => self.group.is_some(),
            TOPIC_CONFIG => self.topic_config.is_some(),
            RETRY_TOPIC_STATS => self.retry.is_some(),
            DEAD_LETTER_TOPIC_STATS => self.dead_letter.is_some(),
            _ => false,
        }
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
        self.route
            .is_some_and(|route| !route.queues.is_empty() && self.read_denied_brokers().len() >= route.queues.len())
    }

    /// Whether the evidence establishes that the group cannot consume at all. Such a group is not
    /// slow, and its backlog is never harmless.
    pub(crate) fn consumption_stopped(&self) -> bool {
        self.group
            .is_some_and(|group| group.no_consumer_online() || group.consumption_disabled_everywhere())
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
        requires: &[CONSUMER_GROUP],
        evaluate: no_online_consumer,
    },
    Rule {
        id: "consumption_disabled",
        scope: Scope::Always,
        requires: &[CONSUMER_GROUP],
        evaluate: consumption_disabled,
    },
    Rule {
        id: "read_permission_missing",
        scope: Scope::Always,
        requires: &[TOPIC_ROUTE],
        evaluate: read_permission_missing,
    },
    Rule {
        id: "consumer_missing_on_broker",
        scope: Scope::Backlog,
        requires: &[CONSUMER_GROUP],
        evaluate: consumer_missing_on_broker,
    },
    Rule {
        id: "consume_throughput_low",
        scope: Scope::Backlog,
        requires: &[],
        evaluate: consume_throughput_low,
    },
    Rule {
        id: "lag_concentrated_on_broker",
        scope: Scope::Backlog,
        requires: &[],
        evaluate: lag_concentrated_on_broker,
    },
    Rule {
        id: "lag_concentrated_on_queue",
        scope: Scope::Backlog,
        requires: &[],
        evaluate: lag_concentrated_on_queue,
    },
    Rule {
        id: "consume_delay",
        scope: Scope::Backlog,
        requires: &[],
        evaluate: consume_delay,
    },
    Rule {
        id: "pop_inflight_high",
        scope: Scope::Backlog,
        requires: &[CONSUMER_GROUP],
        evaluate: pop_inflight_high,
    },
    Rule {
        id: "retry_queue_growing",
        scope: Scope::Backlog,
        requires: &[RETRY_TOPIC_STATS],
        evaluate: retry_queue_growing,
    },
    Rule {
        id: "dead_letter_queue_growing",
        scope: Scope::Backlog,
        requires: &[DEAD_LETTER_TOPIC_STATS],
        evaluate: dead_letter_queue_growing,
    },
];

/// Evaluates every rule that applies and returns what fired, most confident first.
pub(crate) fn evaluate(input: &RuleInput<'_>) -> Vec<(&'static str, Finding)> {
    let backlog = input.has_backlog();
    let mut fired = RULES
        .iter()
        .filter(|rule| backlog || rule.scope == Scope::Always)
        .filter(|rule| rule.requires.iter().all(|evidence| input.has(evidence)))
        .filter_map(|rule| (rule.evaluate)(input).map(|finding| (rule.id, finding)))
        .collect::<Vec<_>>();
    // The sort is stable, so equally confident conclusions keep the order of the table.
    fired.sort_by(|left, right| right.1.confidence.total_cmp(&left.1.confidence));
    fired
}

fn no_online_consumer(input: &RuleInput<'_>) -> Option<Finding> {
    let group = input.group?;
    if !group.no_consumer_online() {
        return None;
    }
    Some(Finding {
        cause: "No consumer of the group is online".to_string(),
        confidence: 0.90,
        reasoning: format!(
            "All {} Brokers that hold the configuration of the group report no connected consumer.",
            group.configured_broker_count
        ),
        evidence_refs: vec![CONSUMER_GROUP],
        stops_consumption: true,
        advice: Advice::StartConsumers,
    })
}

fn consumption_disabled(input: &RuleInput<'_>) -> Option<Finding> {
    let group = input.group?;
    if group.consume_disabled_broker_count == 0 {
        return None;
    }
    Some(Finding {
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
        stops_consumption: group.consumption_disabled_everywhere(),
        advice: Advice::EnableConsumption {
            brokers: group.disabled_brokers().iter().cloned().collect(),
        },
    })
}

fn read_permission_missing(input: &RuleInput<'_>) -> Option<Finding> {
    let route = input.route?;
    let denied = input.read_denied_brokers();
    if denied.is_empty() {
        return None;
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
    Some(Finding {
        cause: "The Topic cannot be read on every Broker that hosts it".to_string(),
        confidence: 0.90,
        reasoning,
        evidence_refs,
        stops_consumption: input.reads_denied_everywhere(),
        advice: Advice::RestoreReadPermission {
            brokers: denied.iter().map(|name| (*name).to_owned()).collect(),
        },
    })
}

fn consumer_missing_on_broker(input: &RuleInput<'_>) -> Option<Finding> {
    let group = input.group?;
    // With no consumer anywhere, `no_online_consumer` is the conclusion.
    if group.no_consumer_online() {
        return None;
    }
    let unattended = input
        .lag
        .queues
        .brokers
        .iter()
        .filter(|broker| broker.lag > 0 && group.is_offline_on(&broker.broker_name))
        .collect::<Vec<_>>();
    if unattended.is_empty() {
        return None;
    }
    let lag = unattended
        .iter()
        .fold(0_i64, |total, broker| total.saturating_add(broker.lag));
    Some(Finding {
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
    })
}

fn consume_throughput_low(input: &RuleInput<'_>) -> Option<Finding> {
    // A group that cannot consume has no throughput to judge; the rule that says why it cannot
    // consume is the conclusion.
    if input.consumption_stopped() || input.lag.consume_tps >= LOW_CONSUME_TPS {
        return None;
    }
    Some(Finding {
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
    })
}

fn lag_concentrated_on_broker(input: &RuleInput<'_>) -> Option<Finding> {
    let lag = input.lag;
    let top = lag.queues.brokers.first()?;
    // One queue that holds the share is a queue finding, whichever Broker hosts it.
    if lag.queues.brokers.len() < 2
        || share(top.lag, lag.total_lag) < CONCENTRATION_RATIO
        || share(lag.queues.max_queue_lag, lag.total_lag) >= CONCENTRATION_RATIO
    {
        return None;
    }
    Some(Finding {
        cause: format!("Lag is concentrated on Broker {}", top.broker_name),
        confidence: 0.70,
        reasoning: format!(
            "{} holds lag={} on {} queues, {:.0}% of total_lag={} across {} Brokers.",
            top.broker_name,
            top.lag,
            top.queue_count,
            share(top.lag, lag.total_lag) * 100.0,
            lag.total_lag,
            lag.queues.brokers.len()
        ),
        evidence_refs: vec![CONSUMER_LAG],
        stops_consumption: false,
        advice: Advice::CompareBroker {
            broker: top.broker_name.clone(),
        },
    })
}

fn lag_concentrated_on_queue(input: &RuleInput<'_>) -> Option<Finding> {
    let lag = input.lag;
    let ratio = share(lag.queues.max_queue_lag, lag.total_lag);
    if lag.queues.queue_count < 2 || ratio < CONCENTRATION_RATIO {
        return None;
    }
    Some(Finding {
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
    })
}

fn consume_delay(input: &RuleInput<'_>) -> Option<Finding> {
    let delay = input.lag.delay.consume_delay_ms?;
    if delay < input.thresholds.consume_delay_ms {
        return None;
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
    Some(Finding {
        cause: format!("Consumption is {} behind production", duration_text(delay)),
        confidence: 0.60,
        reasoning,
        evidence_refs: vec![CONSUMER_LAG],
        stops_consumption: false,
        advice: Advice::CompareOffsets,
    })
}

fn pop_inflight_high(input: &RuleInput<'_>) -> Option<Finding> {
    let group = input.group?;
    if !group.uses_pop() || input.lag.inflight_total < input.thresholds.pop_inflight {
        return None;
    }
    Some(Finding {
        cause: "POP consumers hold many messages without acknowledging them".to_string(),
        confidence: 0.70,
        reasoning: format!(
            "The group consumes in POP mode and inflight_total={} is at or above the threshold of {}.",
            input.lag.inflight_total, input.thresholds.pop_inflight
        ),
        evidence_refs: vec![CONSUMER_LAG, CONSUMER_GROUP],
        stops_consumption: false,
        advice: Advice::CheckAcknowledgements,
    })
}

fn retry_queue_growing(input: &RuleInput<'_>) -> Option<Finding> {
    let retry = input.retry?;
    if !retry.grew_within(input.thresholds.retry_activity_window_ms) {
        return None;
    }
    Some(Finding {
        cause: "Consumption is failing and messages are being retried".to_string(),
        confidence: 0.60,
        reasoning: system_topic_reasoning("retry", retry, input.thresholds.retry_activity_window_ms),
        evidence_refs: vec![RETRY_TOPIC_STATS],
        stops_consumption: false,
        advice: Advice::InspectRetries,
    })
}

fn dead_letter_queue_growing(input: &RuleInput<'_>) -> Option<Finding> {
    let dead_letter = input.dead_letter?;
    if !dead_letter.grew_within(input.thresholds.retry_activity_window_ms) {
        return None;
    }
    Some(Finding {
        cause: "Messages exhausted their retries and were dead-lettered".to_string(),
        confidence: 0.65,
        reasoning: system_topic_reasoning("dead-letter", dead_letter, input.thresholds.retry_activity_window_ms),
        evidence_refs: vec![DEAD_LETTER_TOPIC_STATS],
        stops_consumption: false,
        advice: Advice::InspectDeadLetters,
    })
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
        };
        let mut ids = BTreeSet::new();
        for rule in RULES {
            assert!(ids.insert(rule.id), "duplicate lag rule {}", rule.id);
            for required in rule.requires {
                assert!(input.has(required), "{} requires unknown evidence {required}", rule.id);
            }
        }
    }
}
