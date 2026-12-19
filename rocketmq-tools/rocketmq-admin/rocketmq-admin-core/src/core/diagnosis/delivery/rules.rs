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

//! Evaluate each link in the delivery path once. Only a complete observation
//! can establish that all Brokers deny an operation or that none saw activity.

use super::evidence_id::{CONSUMER_CONNECTIONS, CONSUMER_GROUP, CONSUMER_LAG, TOPIC_ROUTE, TOPIC_STATS};
use super::{Advice, Evidence, Target};
use crate::core::diagnosis::health::{Assessment, Finding, Gap, Outcome};
use crate::core::diagnosis::Condition::{AtLeast, Equal};
use crate::core::diagnosis::RuleValue::{Count, Messages};
use crate::core::diagnosis::{
    conclusion, duration_text, grade, permits_read, permits_write, BrokerCoverage, Comparison, Condition, GapReason,
    MissingTarget, RuleValue, Severity, Thresholds, LISTED_BROKER_LIMIT,
};

mod message;

type Decision = Outcome<Advice>;

/// Return confirmed missing targets first, then all fourteen assessments
/// in delivery order. A missing target does not discard observations made
/// independently, for example a message on the group's dead-letter Topic.
pub fn assess(target: &Target<'_>, evidence: &Evidence, thresholds: &Thresholds) -> Vec<Assessment<Advice>> {
    let mut results = Vec::with_capacity(16);
    let topic_missing = evidence.route.is_none() && missing_target(&evidence.gaps.route, MissingTarget::Topic);
    let group_missing = evidence.group.is_none() && missing_target(&evidence.gaps.group, MissingTarget::ConsumerGroup);
    if let Some(topic) = target.topic.filter(|_| topic_missing) {
        results.push(assessment(
            conclusion::TARGET_NOT_FOUND,
            holds(
                Advice::TopicNotFound,
                Severity::Unknown,
                "availability",
                &[TOPIC_ROUTE],
                "The topic does not exist in the selected cluster",
                format!("Topic {topic} was not found in the selected cluster."),
            ),
        ));
    }
    if group_missing {
        results.push(assessment(
            conclusion::TARGET_NOT_FOUND,
            holds(
                Advice::GroupNotFound,
                Severity::Unknown,
                "availability",
                &[CONSUMER_GROUP],
                "The consumer group does not exist in the selected cluster",
                format!(
                    "Consumer group {} was not found in the selected cluster.",
                    target.consumer_group
                ),
            ),
        ));
    }

    let (write, read) = if target.topic.is_none() || topic_missing {
        (Outcome::NotApplicable, Outcome::NotApplicable)
    } else {
        (permission(evidence, Access::Write), permission(evidence, Access::Read))
    };
    let (offline, disabled) = if group_missing {
        (Outcome::NotApplicable, Outcome::NotApplicable)
    } else {
        (no_online_consumer(evidence), consumption_disabled(evidence))
    };
    // These three checks are critical exactly when all consumption is blocked.
    let stopped = [&read, &offline, &disabled]
        .into_iter()
        .any(|result| matches!(result, Outcome::Holds(f) if f.severity == Severity::Critical));
    let (progress, backlog) = match target.topic {
        Some(topic) if evidence.lag.is_some() || !(topic_missing || group_missing) => {
            lag_rules(evidence, topic, target.consumer_group, thresholds, stopped)
        }
        _ => (Outcome::NotApplicable, Outcome::NotApplicable),
    };
    let empty = match target.topic {
        Some(topic) if evidence.activity.is_some() || !topic_missing => topic_has_no_messages(evidence, topic),
        _ => Outcome::NotApplicable,
    };
    results.extend([
        assessment("write_permission_missing", write),
        assessment("read_permission_missing", read),
        assessment("no_online_consumer", offline),
        assessment("consumption_disabled", disabled),
        assessment("group_without_progress", progress),
        assessment("consumer_backlog", backlog),
        assessment("topic_has_no_messages", empty),
    ]);
    results.extend(message::assess(target, evidence, thresholds));
    results
}

fn missing_target(gap: &Option<Gap>, target: MissingTarget) -> bool {
    gap.as_ref()
        .is_some_and(|gap| gap.reason == GapReason::ObjectMissing(Some(target)))
}

fn assessment(rule_id: &'static str, outcome: Decision) -> Assessment<Advice> {
    Assessment { rule_id, outcome }
}

fn holds(
    advice: Advice,
    severity: Severity,
    area: &str,
    evidence_refs: &[&'static str],
    cause: &str,
    reasoning: String,
) -> Decision {
    Outcome::Holds(Finding {
        advice,
        severity,
        area: area.to_owned(),
        cause: cause.to_owned(),
        confidence: 0.90,
        reasoning,
        evidence_refs: evidence_refs.to_vec(),
    })
}

fn excluded(metric: &'static str, actual: RuleValue, condition: Condition, threshold: RuleValue) -> Decision {
    Outcome::RuledOut(Comparison {
        metric,
        actual,
        condition,
        threshold,
    })
}

fn unknown(gap: &Option<Gap>, source: &'static str, reason: GapReason) -> Decision {
    Outcome::Unknown(vec![gap.clone().unwrap_or_else(|| Gap {
        source,
        reason,
        coverage: BrokerCoverage::default(),
    })])
}

enum Access {
    Write,
    Read,
}

fn permission(evidence: &Evidence, access: Access) -> Decision {
    let gap = &evidence.gaps.route;
    let Some(route) = &evidence.route else {
        return unknown(gap, TOPIC_ROUTE, GapReason::Unreachable);
    };
    let (permits, metric) = match access {
        Access::Write => (permits_write as fn(u32) -> bool, "write_denied_broker_count"),
        Access::Read => (permits_read as fn(u32) -> bool, "read_denied_broker_count"),
    };
    let hosting = route.queues.len();
    let denied: Vec<_> = route
        .queues
        .iter()
        .filter(|q| !permits(q.perm))
        .map(|q| q.broker_name.as_str())
        .collect();
    if denied.is_empty() {
        if gap.is_some() || hosting == 0 {
            return unknown(gap, TOPIC_ROUTE, GapReason::NotSupported);
        }
        return excluded(metric, Count(0), AtLeast, Count(1));
    }
    let everywhere = gap.is_none() && denied.len() == hosting;
    let severity = if everywhere { Severity::Critical } else { Severity::High };
    let listed = denied.len().min(LISTED_BROKER_LIMIT);
    let mut names = denied[..listed].join(", ");
    if listed < denied.len() {
        names.push_str(&format!(" and {} more", denied.len() - listed));
    }
    match access {
        Access::Write => holds(
            Advice::WritePermissionMissing,
            severity,
            "produce",
            &[TOPIC_ROUTE],
            if everywhere {
                "No Broker that hosts the topic accepts writes"
            } else {
                "Not every Broker that hosts the topic accepts writes"
            },
            format!(
                "Writes are denied on {} of {hosting} Brokers that host the topic: {}.",
                denied.len(),
                names
            ),
        ),
        Access::Read => holds(
            Advice::ReadPermissionMissing,
            severity,
            "consume",
            &[TOPIC_ROUTE],
            if everywhere {
                "No Broker that hosts the topic serves reads"
            } else {
                "Not every Broker that hosts the topic serves reads"
            },
            format!(
                "Reads are denied on {} of {hosting} Brokers that host the topic: {}.",
                denied.len(),
                names
            ),
        ),
    }
}

fn no_online_consumer(evidence: &Evidence) -> Decision {
    let gaps = &evidence.gaps;
    if let Some(group) = &evidence.group {
        if group.online_broker_count > 0 {
            return excluded(
                "online_broker_count",
                Count(group.online_broker_count as u64),
                Equal,
                Count(0),
            );
        }
        if group.no_consumer_online() && gaps.connections.is_none() && gaps.group.is_none() {
            return holds(
                Advice::NoOnlineConsumer,
                Severity::Critical,
                "consume",
                &[CONSUMER_GROUP],
                "No consumer of the group is online",
                format!(
                    "All {} Brokers that hold the configuration of the group report no connected consumer.",
                    group.configured_broker_count
                ),
            );
        }
    }
    let missing: Vec<_> = gaps.connections.iter().chain(&gaps.group).cloned().collect();
    if missing.is_empty() {
        unknown(&gaps.connections, CONSUMER_CONNECTIONS, GapReason::NotSupported)
    } else {
        Outcome::Unknown(missing)
    }
}

fn consumption_disabled(evidence: &Evidence) -> Decision {
    let gap = &evidence.gaps.group;
    let Some(group) = &evidence.group else {
        return unknown(gap, CONSUMER_GROUP, GapReason::Unreachable);
    };
    if group.consume_disabled_broker_count == 0 {
        if gap.is_some() || !group.enablement_known || group.configured_broker_count == 0 {
            return unknown(gap, CONSUMER_GROUP, GapReason::NotSupported);
        }
        return excluded("consume_disabled_broker_count", Count(0), AtLeast, Count(1));
    }
    holds(
        Advice::ConsumptionDisabled,
        if gap.is_none() && group.consumption_disabled_everywhere() {
            Severity::Critical
        } else {
            Severity::High
        },
        "consume",
        &[CONSUMER_GROUP],
        "Consumption is disabled for the group",
        format!(
            "consume_enable is false on {} of {} Brokers that hold the configuration of the group, among them {}.",
            group.consume_disabled_broker_count,
            group.configured_broker_count,
            group.consume_disabled_brokers.join(", ")
        ),
    )
}

/// Both progress and backlog depend on the same set of queue offsets.
/// Any observed offset rules out missing progress. Only the full set
/// can rule out a backlog or establish that there are no offsets.
fn lag_rules(
    evidence: &Evidence,
    topic: &str,
    group: &str,
    thresholds: &Thresholds,
    stopped: bool,
) -> (Decision, Decision) {
    let gap = &evidence.gaps.lag;
    let Some(lag) = &evidence.lag else {
        let missing = unknown(gap, CONSUMER_LAG, GapReason::Unreachable);
        return (missing.clone(), missing);
    };
    if lag.queues.queue_count == 0 {
        if gap.is_some() {
            let missing = unknown(gap, CONSUMER_LAG, GapReason::Unreachable);
            return (missing.clone(), missing);
        }
        let progress = holds(
            Advice::GroupWithoutProgress,
            Severity::High,
            "consume",
            &[CONSUMER_LAG],
            "The group has no consume progress on the topic",
            format!(
                "No Broker holds an offset of group {} for topic {}: the group is not subscribed to the topic, or \
                 it has not consumed from it yet.",
                group, topic
            ),
        );
        return (progress, Outcome::NotApplicable);
    }

    let progress = excluded("queue_count", Count(lag.queues.queue_count as u64), Equal, Count(0));
    let severity = grade(lag.figures(), thresholds, stopped);
    if matches!(severity, Severity::Healthy | Severity::Unknown) {
        let backlog = if gap.is_some() {
            unknown(gap, CONSUMER_LAG, GapReason::Unreachable)
        } else {
            excluded(
                "total_lag",
                Messages(lag.total_lag),
                AtLeast,
                Messages(thresholds.lag.saturating_add(1)),
            )
        };
        return (progress, backlog);
    }
    let delay = lag
        .delay
        .consume_delay_ms
        .map(|delay| format!(", and the group is {} behind production", duration_text(delay)))
        .unwrap_or_default();
    let backlog = holds(
        Advice::ConsumerBacklog,
        severity,
        "consume",
        &[CONSUMER_LAG],
        "The group is behind on the topic",
        format!(
            "total_lag={} is above the threshold of {}{delay}.",
            lag.total_lag, thresholds.lag
        ),
    );
    (progress, backlog)
}

fn topic_has_no_messages(evidence: &Evidence, topic: &str) -> Decision {
    let gap = &evidence.gaps.activity;
    let Some(activity) = &evidence.activity else {
        return unknown(gap, TOPIC_STATS, GapReason::Unreachable);
    };
    if activity.message_count > 0 {
        return excluded("message_count", Count(activity.message_count), Equal, Count(0));
    }
    if gap.is_some() {
        return unknown(gap, TOPIC_STATS, GapReason::Unreachable);
    }
    if !activity.exists {
        return Outcome::NotApplicable;
    }
    holds(
        Advice::TopicHasNoMessages,
        Severity::Low,
        "produce",
        &[TOPIC_STATS],
        "The topic holds no messages",
        format!(
            "No queue of topic {} holds a message: nothing was produced to it, or everything expired.",
            topic
        ),
    )
}
