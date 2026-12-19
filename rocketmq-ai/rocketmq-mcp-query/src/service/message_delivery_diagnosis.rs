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

//! MCP presentation of the path from a Topic to a Consumer Group.
//! Keep the caller's aliases and observation timestamps in the snapshot.
//! The shared rules receive message measurements without identifiers.

mod advice;

use rocketmq_admin_core::core::diagnosis::delivery::evidence_id::{
    CONSUMER_GROUP, CONSUMER_LAG, MESSAGE_METADATA, TOPIC_ROUTE, TOPIC_STATS,
};
use rocketmq_admin_core::core::diagnosis::delivery::{
    self, Advice, MessagePosition, MessageRead, QueueOffsets, MESSAGE_DELIVERY_RULES_VERSION,
};
use rocketmq_admin_core::core::diagnosis::health::{Gap, Outcome};
use rocketmq_admin_core::core::diagnosis::MissingTarget;
use serde::Serialize;
use serde_json::json;
use serde_json::Value;

use crate::model::contract::millis_from_observed_at;
use crate::model::contract::observed_at;
use crate::model::diagnosis::ConfidenceBand;
use crate::model::diagnosis::DiagnosisReport;
use crate::model::diagnosis::EvidenceKind;
use crate::model::diagnosis::EvidenceSnapshot;
use crate::model::diagnosis::MetricWatchItem;
use crate::model::diagnosis::RootCauseCandidate;
use crate::model::diagnosis::Severity;
use crate::service::diagnosis_collector::gap_reason;
use crate::service::diagnosis_collector::ConsumerLagSummary;
use crate::service::diagnosis_collector::TopicRouteSummary;
use crate::service::diagnosis_evidence::ConsumerGroupState;
use crate::service::diagnosis_evidence::TopicActivity;
use crate::service::diagnosis_rules::ConsumerLagPolicy;
use crate::service::diagnosis_service;
use crate::service::diagnosis_service::HealthFinding;
use crate::service::diagnosis_service::HealthReport;
use crate::service::diagnosis_snapshot;
use crate::tools::consumer_tools::QueueLag;
use crate::tools::executor::NotFoundEntity;
use crate::tools::executor::ToolFailure;
use crate::tools::message_tools::MessageMetadataOutput;

pub(crate) const MESSAGE_DELIVERY_EVIDENCE_VERSION: &str = "rocketmq-mcp.evidence.message-delivery.v1";

/// What a delivery diagnosis is about. The message is named by its pseudonym: the identifier the
/// caller sent never reaches a report.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeliveryTarget {
    pub cluster: String,
    pub topic: String,
    pub consumer_group: String,
    pub message_alias: Option<String>,
}

impl DeliveryTarget {
    /// What the report is about, as its summary names it.
    fn subject(&self) -> String {
        format!("Delivery from topic {} to group {}", self.topic, self.consumer_group)
    }

    fn json(&self) -> Value {
        json!({
            "topic": self.topic,
            "consumer_group": self.consumer_group,
            "message_alias": self.message_alias,
        })
    }
}

fn queue_position(queue_id: i32, queue_offset: i64, queues: &[QueueLag]) -> MessagePosition {
    MessagePosition::of(
        queue_id,
        queue_offset,
        queues.iter().map(|queue| QueueOffsets {
            queue_id: queue.queue_id,
            broker_offset: queue.broker_offset,
            consumer_offset: queue.consumer_offset,
        }),
    )
}

/// One message as a lookup found it, without its body and under its pseudonyms.
#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub(crate) struct MessageObservation {
    pub message_alias: String,
    pub unique_message_alias: Option<String>,
    /// The Topic the message is stored on, which need not be the diagnosed one.
    pub topic: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub born_at: Option<String>,
    pub stored_at: Option<String>,
    /// How long before this observation the message was stored.
    pub stored_age_ms: Option<u64>,
    /// How many consumption attempts failed before this copy of the message was stored.
    pub reconsume_times: i32,
    /// Where the message stands for the diagnosed group. `None` for a message of another Topic,
    /// which the offsets of the group on the diagnosed Topic say nothing about.
    pub position: Option<MessagePosition>,
    pub generated_at: String,
}

impl MessageObservation {
    /// Describes a message that a lookup found.
    ///
    /// `group_queues` are the offsets of the diagnosed group on the diagnosed Topic, or `None`
    /// when they were not read from every Broker: a queue that is missing from them could be the
    /// one that holds the message.
    pub(crate) fn observe(
        metadata: MessageMetadataOutput,
        diagnosed_topic: &str,
        group_queues: Option<&[QueueLag]>,
        now_millis: i64,
    ) -> Self {
        let position = (metadata.topic == diagnosed_topic).then(|| match group_queues {
            Some(queues) => queue_position(metadata.queue_id, metadata.queue_offset, queues),
            None => MessagePosition::Undetermined,
        });
        let stored_age_ms = delivery::stored_age_ms(
            metadata.stored_at.as_deref().and_then(millis_from_observed_at),
            now_millis,
        );
        Self {
            message_alias: metadata.message_alias,
            unique_message_alias: metadata.unique_message_alias,
            topic: metadata.topic,
            queue_id: metadata.queue_id,
            queue_offset: metadata.queue_offset,
            born_at: metadata.born_at,
            stored_at: metadata.stored_at,
            stored_age_ms,
            reconsume_times: metadata.reconsume_times,
            position,
            generated_at: observed_at(),
        }
    }
}

/// The evidence one delivery diagnosis is evaluated on.
///
/// A part that could not be read is an error here and missing evidence in the report.
pub(crate) struct MessageDeliveryEvidence {
    /// Whether the Topic exists, and who may write to it and read it on each Broker.
    pub route: Result<TopicRouteSummary, ToolFailure>,
    pub group: Result<ConsumerGroupState, ToolFailure>,
    /// The progress of the group on the Topic.
    pub lag: Result<ConsumerLagSummary, ToolFailure>,
    /// What the Topic holds and when it last received a message.
    pub activity: Result<TopicActivity, ToolFailure>,
    /// The message the caller asked about, or `None` when none was named.
    pub message: Option<Result<MessageObservation, ToolFailure>>,
}

impl MessageDeliveryEvidence {
    fn snapshot(&self, target: &DeliveryTarget) -> EvidenceSnapshot {
        let query_hash = diagnosis_snapshot::query_hash(&[
            &target.cluster,
            &target.topic,
            &target.consumer_group,
            target.message_alias.as_deref().unwrap_or_default(),
        ]);
        let mut items = vec![
            diagnosis_snapshot::item(
                TOPIC_ROUTE,
                "rocketmq_get_topic_route",
                EvidenceKind::TopicRoute,
                &query_hash,
                &self.route,
            ),
            diagnosis_snapshot::item(
                CONSUMER_GROUP,
                "rocketmq_get_consumer_group_details",
                EvidenceKind::ConsumerGroup,
                &query_hash,
                &self.group,
            ),
            diagnosis_snapshot::item(
                CONSUMER_LAG,
                "rocketmq_get_consumer_lag",
                EvidenceKind::ConsumerLag,
                &query_hash,
                &self.lag,
            ),
            diagnosis_snapshot::item(
                TOPIC_STATS,
                "rocketmq_get_topic_stats",
                EvidenceKind::TopicStats,
                &query_hash,
                &self.activity,
            ),
        ];
        // A message that was not asked about is not evidence that is missing.
        if let Some(message) = &self.message {
            items.push(diagnosis_snapshot::item(
                MESSAGE_METADATA,
                "rocketmq_get_message_metadata",
                EvidenceKind::MessageMetadata,
                &query_hash,
                message,
            ));
        }
        diagnosis_snapshot::snapshot(
            MESSAGE_DELIVERY_EVIDENCE_VERSION,
            query_hash,
            &target.cluster,
            target.json(),
            items,
        )
    }
}

fn gap(source: &'static str, error: &ToolFailure) -> Gap {
    Gap {
        source,
        reason: gap_reason(error),
        coverage: Default::default(),
    }
}

impl From<MessageDeliveryEvidence> for delivery::Evidence {
    fn from(source: MessageDeliveryEvidence) -> Self {
        let message = match source.message {
            None => MessageRead::NotRequested,
            Some(Err(error)) if error.not_found_entity() == Some(NotFoundEntity::Message) => MessageRead::NotFound,
            Some(Err(error)) => MessageRead::Failed(gap(MESSAGE_METADATA, &error)),
            Some(Ok(message)) => MessageRead::Found(delivery::Message {
                topic: message.topic,
                queue_id: message.queue_id,
                queue_offset: message.queue_offset,
                stored_age_ms: message.stored_age_ms,
                reconsume_times: message.reconsume_times,
                position: message.position,
            }),
        };
        let gaps = delivery::Gaps {
            route: source.route.as_ref().err().map(|error| gap(TOPIC_ROUTE, error)),
            group: source.group.as_ref().err().map(|error| gap(CONSUMER_GROUP, error)),
            lag: source.lag.as_ref().err().map(|error| gap(CONSUMER_LAG, error)),
            activity: source.activity.as_ref().err().map(|error| gap(TOPIC_STATS, error)),
            ..delivery::Gaps::default()
        };
        Self {
            route: source.route.ok(),
            group: source.group.ok(),
            lag: source.lag.ok(),
            activity: source.activity.ok(),
            message,
            gaps,
        }
    }
}

/// Evaluates the rules on `evidence` and writes the report.
///
/// The report is as severe as its worst finding. Without a finding it is `healthy`, unless a half
/// of the path was not observed: the Topic route, or everything about the group. Then nothing was
/// found on a path that was not looked at, and the report is `unknown`.
pub(crate) fn evaluate(
    target: &DeliveryTarget,
    evidence: MessageDeliveryEvidence,
    policy: &ConsumerLagPolicy,
) -> DiagnosisReport {
    let thresholds = policy.thresholds_for(Some(&target.topic), &target.consumer_group);
    let snapshot = evidence.snapshot(target);
    let requested_message = evidence.message.is_some();
    let input = delivery::Evidence::from(evidence);
    let subject = delivery::Target {
        topic: Some(&target.topic),
        consumer_group: &target.consumer_group,
    };
    let mut absent = Vec::new();
    let mut findings = Vec::new();
    for assessment in delivery::assess(&subject, &input, &thresholds) {
        let Outcome::Holds(result) = assessment.outcome else {
            continue;
        };
        // Confirmed absent targets lead the MCP report even when a higher-severity
        // finding fired on the part of the delivery path that was observed.
        let advice = result.advice;
        let finding = HealthFinding::from_core(assessment.rule_id, result);
        match advice {
            Advice::TopicNotFound => absent.push((MissingTarget::Topic, finding)),
            Advice::GroupNotFound => absent.push((MissingTarget::ConsumerGroup, finding)),
            _ => findings.push(finding),
        }
    }
    let unobserved = match (findings.is_empty(), &input.route, &input.group, &input.lag) {
        (false, ..) => None,
        (true, None, ..) => Some("Topic route"),
        (true, Some(_), None, None) => Some("Consumer Group"),
        (true, ..) => None,
    };
    // What each item adds to the confidence, in thousandths. A message that was not asked about
    // is not missing, so the route carries its share.
    let (route_weight, message_weight) = if requested_message { (400, 50) } else { (450, 0) };
    let weights = [
        (TOPIC_ROUTE, route_weight),
        (CONSUMER_GROUP, 250),
        (CONSUMER_LAG, 200),
        (TOPIC_STATS, 50),
        (MESSAGE_METADATA, message_weight),
    ];
    let mut target_value = target.json();
    target_value["lag_threshold"] = json!(thresholds.lag);
    target_value["consume_delay_threshold_ms"] = json!(thresholds.consume_delay_ms);
    let subject = target.subject();
    let mut report = diagnosis_service::build_health_report(HealthReport {
        report_type: "message_delivery",
        rules_version: MESSAGE_DELIVERY_RULES_VERSION,
        target: target_value,
        subject: subject.clone(),
        policy_profile: &policy.profile,
        missing_primary: unobserved,
        healthy_summary: healthy_summary(&input),
        confidence: diagnosis_service::weighted_confidence(&snapshot, 0, &weights).max(0.20),
        findings,
        risks: vec![
            "A Topic permission and a subscription configuration apply to every producer and consumer that uses them."
                .to_string(),
            "Resetting offsets to make one message deliver again redelivers every message after it too.".to_string(),
        ],
        follow_up_metrics: vec![
            MetricWatchItem {
                name: "total_lag".to_string(),
                target: "consumer_group/topic".to_string(),
                reason: "Shows whether the group keeps up with the topic.".to_string(),
            },
            MetricWatchItem {
                name: "online_consumer_count".to_string(),
                target: "consumer_group".to_string(),
                reason: "Shows whether consumers of the group are connected.".to_string(),
            },
        ],
        snapshot,
    });
    if let Some(unobserved) = unobserved {
        report.summary = format!("{subject} is Unknown because {unobserved} evidence is missing.");
    }
    report_absent_targets(target, absent, &mut report);
    report
}

/// What a report without a finding says: only what the collected evidence showed.
fn healthy_summary(input: &delivery::Evidence) -> String {
    let mut parts = vec!["the topic can be written and read on every Broker that hosts it"];
    if input.group.as_ref().is_some_and(|group| group.online_broker_count > 0) {
        parts.push("consumers of the group are online");
    }
    if input.lag.is_some() {
        parts.push("the lag of the group is within the threshold");
    }
    format!("{}.", parts.join(", "))
}

/// Render the MCP Tool names and keep the remaining findings in severity order.
fn report_absent_targets(
    target: &DeliveryTarget,
    absent: Vec<(MissingTarget, HealthFinding)>,
    report: &mut DiagnosisReport,
) {
    let Some((first, primary)) = absent.first() else {
        return;
    };
    report.severity = Severity::Unknown;
    report.summary = format!(
        "{} is Unknown because the {} does not exist in the selected cluster.",
        target.subject(),
        NotFoundEntity::from(*first).label()
    );
    report.confidence = primary.finding.confidence;
    report.confidence_band = ConfidenceBand::High;
    if report.root_causes.is_empty() {
        // The generic recommendation for a report without a finding does not apply.
        report.recommendations.clear();
    }
    for (kind, missing) in absent.into_iter().rev() {
        let (tool, name) = match kind {
            MissingTarget::Topic => ("rocketmq_get_topic_route", &target.topic),
            MissingTarget::ConsumerGroup => ("rocketmq_get_consumer_group_details", &target.consumer_group),
        };
        let label = NotFoundEntity::from(kind).label();
        report.root_causes.insert(
            0,
            RootCauseCandidate {
                rule_id: missing.rule_id.to_string(),
                cause: format!("The {label} does not exist in the selected cluster"),
                confidence: missing.finding.confidence,
                reasoning: format!("{tool} reported that {label} {name} was not found."),
                evidence_refs: missing.finding.evidence_refs.into_iter().map(str::to_string).collect(),
            },
        );
        report.recommendations.insert(0, missing.finding.recommendation);
    }
}

#[cfg(test)]
mod golden;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::diagnosis::EvidenceStatus;
    use crate::service::diagnosis_collector::fixtures as lag;
    use crate::service::diagnosis_collector::fixtures::queue;
    use crate::tools::executor::ToolRejection;

    const ALIAS: &str = "message-00000000000000000000000000000001";

    pub(super) fn target(message_alias: Option<&str>) -> DeliveryTarget {
        DeliveryTarget {
            cluster: "local-dev".to_string(),
            topic: "orders".to_string(),
            consumer_group: "order-service".to_string(),
            message_alias: message_alias.map(str::to_string),
        }
    }

    /// Complete evidence of an open path: writable and readable, consumers online, a small lag.
    pub(super) fn evidence() -> MessageDeliveryEvidence {
        MessageDeliveryEvidence {
            route: Ok(lag::route(&[("broker-a", 6), ("broker-b", 6)])),
            group: Ok(lag::group(&[("broker-a", true), ("broker-b", true)])),
            lag: Ok(lag::lag_summary(
                vec![queue("broker-a", 0, 10), queue("broker-b", 0, 20)],
                50.0,
            )),
            activity: Ok(lag::system_topic("orders", 500, 5)),
            message: None,
        }
    }

    /// A queue of `broker_name` that ends at `broker_offset`, which the group read to `consumer_offset`.
    pub(super) fn offsets(broker_name: &str, queue_id: i32, broker_offset: i64, consumer_offset: i64) -> QueueLag {
        QueueLag {
            broker_offset,
            consumer_offset,
            lag: broker_offset - consumer_offset,
            ..queue(broker_name, queue_id, 0)
        }
    }

    /// The metadata of a message at offset 42 of queue 0, stored a minute ago.
    pub(super) fn metadata(topic: &str) -> MessageMetadataOutput {
        MessageMetadataOutput {
            cluster: "local-dev".to_string(),
            message_alias: ALIAS.to_string(),
            unique_message_alias: None,
            topic: topic.to_string(),
            born_at: lag::seconds_ago(61),
            stored_at: lag::seconds_ago(60),
            queue_id: 0,
            queue_offset: 42,
            store_size: 128,
            reconsume_times: 0,
            sys_flag: 0,
            flag: 0,
            prepared_transaction_offset: 0,
        }
    }

    /// A message of the diagnosed Topic at `position`.
    pub(super) fn message(position: MessagePosition) -> MessageObservation {
        MessageObservation {
            position: Some(position),
            ..MessageObservation::observe(metadata("orders"), "orders", None, lag::now_millis())
        }
    }

    pub(super) fn diagnose(evidence: MessageDeliveryEvidence) -> DiagnosisReport {
        let alias = evidence.message.as_ref().map(|_| ALIAS);
        evaluate(&target(alias), evidence, &ConsumerLagPolicy::default())
    }

    fn rule_ids(report: &DiagnosisReport) -> Vec<&str> {
        report.root_causes.iter().map(|cause| cause.rule_id.as_str()).collect()
    }

    #[test]
    fn an_open_path_is_healthy() {
        let report = diagnose(evidence());

        assert_eq!(report.report_type, "message_delivery");
        assert_eq!(report.rules_version, MESSAGE_DELIVERY_RULES_VERSION);
        assert_eq!(report.evidence_version, MESSAGE_DELIVERY_EVIDENCE_VERSION);
        assert_eq!(report.severity, Severity::Healthy);
        assert!(!report.partial);
        assert_eq!(report.confidence, 0.95);
        assert!(report.root_causes.is_empty());
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Healthy: the topic can be written and read on \
             every Broker that hosts it, consumers of the group are online, the lag of the group is within the \
             threshold."
        );
        assert_eq!(
            report.evidence_refs,
            ["topic_route", "consumer_group", "consumer_lag", "topic_stats"]
        );
        assert_eq!(report.target["message_alias"], Value::Null);
        assert_eq!(report.target["lag_threshold"], 1_000);
        assert_eq!(report.target["consume_delay_threshold_ms"], 300_000);
    }

    #[test]
    fn write_permission_missing_is_critical_when_no_broker_accepts_writes() {
        let mut evidence = evidence();
        evidence.route = Ok(lag::route(&[("broker-a", 4), ("broker-b", 6)]));
        let some = diagnose(evidence);
        assert_eq!(rule_ids(&some), ["write_permission_missing"]);
        assert_eq!(some.severity, Severity::High);
        assert_eq!(
            some.root_causes[0].cause,
            "Not every Broker that hosts the topic accepts writes"
        );
        assert_eq!(
            some.root_causes[0].reasoning,
            "Writes are denied on 1 of 2 Brokers that host the topic: broker-a."
        );

        let mut evidence = self::evidence();
        evidence.route = Ok(lag::route(&[("broker-a", 4), ("broker-b", 4)]));
        let all = diagnose(evidence);
        assert_eq!(all.severity, Severity::Critical);
        assert_eq!(
            all.root_causes[0].cause,
            "No Broker that hosts the topic accepts writes"
        );
        assert_eq!(all.impacts[0].area, "produce");
    }

    #[test]
    fn read_permission_missing_is_critical_when_no_broker_serves_reads() {
        let mut evidence = evidence();
        evidence.route = Ok(lag::route(&[("broker-a", 2), ("broker-b", 2)]));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["read_permission_missing"]);
        assert_eq!(report.severity, Severity::Critical);
        assert_eq!(report.impacts[0].area, "consume");
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Critical: No Broker that hosts the topic serves \
             reads."
        );
    }

    #[test]
    fn no_online_consumer_and_consumption_disabled_stop_the_delivery() {
        let mut offline = evidence();
        offline.group = Ok(lag::group(&[("broker-a", false), ("broker-b", false)]));
        let offline = diagnose(offline);
        assert_eq!(rule_ids(&offline), ["no_online_consumer"]);
        assert_eq!(offline.severity, Severity::Critical);

        let mut disabled = evidence();
        disabled.group = Ok(lag::group_with(&[("broker-a", true), ("broker-b", true)], |row| {
            row.consume_enable = Some(row.broker_name != "broker-b");
        }));
        let disabled = diagnose(disabled);
        assert_eq!(rule_ids(&disabled), ["consumption_disabled"]);
        assert_eq!(disabled.severity, Severity::High, "broker-a still serves the group");
        assert_eq!(
            disabled.root_causes[0].reasoning,
            "consume_enable is false on 1 of 2 Brokers that hold the configuration of the group, among them \
             broker-b."
        );
    }

    #[test]
    fn group_without_progress_fires_when_no_broker_holds_an_offset_of_the_group() {
        let mut evidence = evidence();
        evidence.lag = Ok(lag::lag_summary(Vec::new(), 0.0));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["group_without_progress"]);
        assert_eq!(report.severity, Severity::High);
        assert!(report.root_causes[0]
            .reasoning
            .starts_with("No Broker holds an offset of group order-service for topic orders"));
    }

    #[test]
    fn consumer_backlog_carries_the_grade_of_the_lag_diagnosis() {
        let mut evidence = evidence();
        evidence.lag = Ok(lag::lag_summary(vec![queue("broker-a", 0, 12_000)], 50.0));
        let report = diagnose(evidence);
        assert_eq!(rule_ids(&report), ["consumer_backlog"]);
        assert_eq!(report.severity, Severity::High);
        assert_eq!(
            report.root_causes[0].reasoning,
            "total_lag=12000 is above the threshold of 1000."
        );
        assert!(report.recommendations[0]
            .action
            .starts_with("Run rocketmq_diagnose_consumer_lag"));

        // A large backlog that is seconds of traffic is the low grade it is in the lag diagnosis.
        let mut evidence = self::evidence();
        evidence.lag = Ok(lag::lag_summary(
            vec![lag::queue_behind("broker-a", 0, 12_000, 30)],
            400.0,
        ));
        let report = diagnose(evidence);
        assert_eq!(report.severity, Severity::Low);
        assert_eq!(
            report.root_causes[0].reasoning,
            "total_lag=12000 is above the threshold of 1000, and the group is 30 s behind production."
        );
    }

    #[test]
    fn topic_has_no_messages_fires_for_an_empty_topic() {
        let mut evidence = evidence();
        evidence.activity = Ok(lag::system_topic("orders", 0, 5));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["topic_has_no_messages"]);
        assert_eq!(report.severity, Severity::Low);
    }

    #[test]
    fn a_message_position_is_stated_when_the_queues_that_can_hold_the_message_agree() {
        let position = |queues: &[QueueLag]| queue_position(0, 42, queues);

        assert_eq!(position(&[offsets("broker-a", 0, 100, 43)]), MessagePosition::Consumed);
        // The offset of a group is the next one it reads, so it has not read the message at it.
        assert_eq!(position(&[offsets("broker-a", 0, 100, 42)]), MessagePosition::Waiting);
        // The queue of broker-b ends before the message, so the message is not on broker-b.
        assert_eq!(
            position(&[offsets("broker-a", 0, 100, 90), offsets("broker-b", 0, 42, 42)]),
            MessagePosition::Consumed
        );
        assert_eq!(
            position(&[offsets("broker-a", 0, 100, 90), offsets("broker-b", 0, 100, 90)]),
            MessagePosition::Consumed
        );
        // Both Brokers can hold the message, and the group passed its offset on one of them only.
        assert_eq!(
            position(&[offsets("broker-a", 0, 100, 90), offsets("broker-b", 0, 100, 7)]),
            MessagePosition::Undetermined
        );
        // No queue 0 reaches the offset of the message, or the group reports none at all.
        assert_eq!(
            position(&[offsets("broker-a", 0, 42, 42)]),
            MessagePosition::Undetermined
        );
        assert_eq!(
            position(&[offsets("broker-a", 3, 100, 90)]),
            MessagePosition::Undetermined
        );
        assert_eq!(position(&[]), MessagePosition::Undetermined);
    }

    #[test]
    fn a_message_is_observed_against_the_offsets_of_the_group_on_the_diagnosed_topic() {
        let queues = [offsets("broker-a", 0, 100, 90)];
        let now = lag::now_millis();

        let consumed = MessageObservation::observe(metadata("orders"), "orders", Some(&queues), now);
        assert_eq!(consumed.position, Some(MessagePosition::Consumed));
        assert_eq!(consumed.stored_age_ms, Some(60_000));
        assert_eq!(consumed.message_alias, ALIAS);

        // Offsets that were not read from every Broker settle nothing.
        let incomplete = MessageObservation::observe(metadata("orders"), "orders", None, now);
        assert_eq!(incomplete.position, Some(MessagePosition::Undetermined));

        // The offsets of the group on the diagnosed Topic say nothing about another Topic.
        let elsewhere = MessageObservation::observe(metadata("payments"), "orders", Some(&queues), now);
        assert_eq!(elsewhere.position, None);

        let never_stored = MessageMetadataOutput {
            stored_at: crate::model::contract::observed_at_from_millis(0),
            ..metadata("orders")
        };
        assert_eq!(
            MessageObservation::observe(never_stored, "orders", Some(&queues), now).stored_age_ms,
            None
        );
    }

    #[test]
    fn message_position_uses_queues_beyond_the_lag_summary_limit() {
        let mut queues = (0..11)
            .map(|index| offsets(&format!("broker-{index:02}"), 0, 100, 90))
            .collect::<Vec<_>>();
        queues.push(offsets("broker-11", 0, 43, 42));
        let observed = MessageObservation::observe(metadata("orders"), "orders", Some(&queues), lag::now_millis());
        assert_eq!(observed.position, Some(MessagePosition::Undetermined));
    }

    #[test]
    fn message_delivered_is_a_healthy_conclusion() {
        let mut evidence = evidence();
        evidence.message = Some(Ok(message(MessagePosition::Consumed)));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["message_delivered"]);
        assert_eq!(report.severity, Severity::Healthy);
        assert_eq!(
            report.root_causes[0].evidence_refs,
            ["message_metadata", "consumer_lag"]
        );
        assert!(report.root_causes[0]
            .reasoning
            .ends_with("or the subscription of the group filtered it out."));
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Healthy: The group consumed past the message."
        );
        assert!(report.impacts.is_empty(), "a delivered message is no impact");
        assert_eq!(report.target["message_alias"], ALIAS);
        assert_eq!(report.confidence, 0.95);
    }

    #[test]
    fn message_waiting_is_low_until_the_message_is_older_than_the_delay_threshold() {
        let waiting = |stored_age_ms: u64| {
            let mut evidence = evidence();
            evidence.message = Some(Ok(MessageObservation {
                stored_age_ms: Some(stored_age_ms),
                ..message(MessagePosition::Waiting)
            }));
            diagnose(evidence)
        };

        let fresh = waiting(60_000);
        assert_eq!(rule_ids(&fresh), ["message_waiting"]);
        assert_eq!(fresh.severity, Severity::Low);
        assert_eq!(
            fresh.root_causes[0].reasoning,
            "The message is at offset 42 of queue 0, and the offset of the group on that queue has not passed it. \
             It was stored 60 s ago."
        );

        assert_eq!(waiting(300_000).severity, Severity::Medium);
    }

    #[test]
    fn message_position_undetermined_leaves_the_question_about_the_message_open() {
        let mut evidence = evidence();
        evidence.message = Some(Ok(message(MessagePosition::Undetermined)));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["message_position_undetermined"]);
        assert_eq!(report.severity, Severity::Unknown);
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Unknown: Where the message stands could not be \
             determined."
        );
        assert!(report.impacts.is_empty());

        // A problem on the path outranks the open question.
        let mut evidence = self::evidence();
        evidence.group = Ok(lag::group(&[("broker-a", false), ("broker-b", false)]));
        evidence.message = Some(Ok(message(MessagePosition::Undetermined)));
        let report = diagnose(evidence);
        assert_eq!(
            rule_ids(&report),
            ["no_online_consumer", "message_position_undetermined"]
        );
        assert_eq!(report.severity, Severity::Critical);
    }

    #[test]
    fn a_message_on_the_retry_or_the_dead_letter_topic_of_the_group_is_named_as_such() {
        let stored_on = |topic: &str, reconsume_times: i32| {
            let mut evidence = evidence();
            evidence.message = Some(Ok(MessageObservation {
                reconsume_times,
                ..MessageObservation::observe(metadata(topic), "orders", None, lag::now_millis())
            }));
            diagnose(evidence)
        };

        let retried = stored_on("%RETRY%order-service", 3);
        assert_eq!(rule_ids(&retried), ["message_waiting_for_retry"]);
        assert_eq!(retried.severity, Severity::Medium);
        assert_eq!(
            retried.root_causes[0].reasoning,
            "The message is on %RETRY%order-service, the retry topic of the group: a consumer of the group failed \
             to consume it or did not answer in time. The Broker counts 3 failed consumption attempts for it."
        );

        let dead = stored_on("%DLQ%order-service", 16);
        assert_eq!(rule_ids(&dead), ["message_dead_lettered"]);
        assert_eq!(dead.severity, Severity::High);
        assert!(dead.root_causes[0]
            .reasoning
            .ends_with("The Broker counts 16 failed consumption attempts for it."));

        // The retry topic of another group is another topic.
        let other_group = stored_on("%RETRY%billing", 1);
        assert_eq!(rule_ids(&other_group), ["message_on_other_topic"]);
    }

    #[test]
    fn message_on_other_topic_fires_for_a_message_of_another_topic() {
        let mut evidence = evidence();
        evidence.message = Some(Ok(MessageObservation::observe(
            metadata("payments"),
            "orders",
            None,
            lag::now_millis(),
        )));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["message_on_other_topic"]);
        assert_eq!(report.severity, Severity::Low);
        assert_eq!(
            report.root_causes[0].reasoning,
            "The message is stored on topic payments, not on topic orders."
        );
    }

    #[test]
    fn message_not_found_fires_for_a_lookup_that_found_nothing() {
        let mut evidence = evidence();
        evidence.message = Some(Err(ToolFailure::not_found(NotFoundEntity::Message)));

        let report = diagnose(evidence);

        assert_eq!(rule_ids(&report), ["message_not_found"]);
        assert_eq!(report.severity, Severity::Medium);
        assert!(report.partial);
        assert_eq!(report.missing_evidence, ["message_metadata"]);

        // A lookup that failed says nothing about the message: the path is judged without it.
        let mut evidence = self::evidence();
        evidence.message = Some(lag::unavailable());
        let report = diagnose(evidence);
        assert!(report.root_causes.is_empty());
        assert_eq!(report.severity, Severity::Healthy);
        assert!(report.partial);
        assert_eq!(report.confidence, 0.9);
    }

    #[test]
    fn a_report_never_holds_the_identifier_of_the_message() {
        let mut evidence = evidence();
        evidence.message = Some(Ok(message(MessagePosition::Waiting)));

        let report = serde_json::to_value(diagnose(evidence)).unwrap();

        let item = report["evidence_snapshot"]["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|item| item["id"] == "message_metadata")
            .unwrap();
        let data = &item["payload"]["data"];
        assert_eq!(data["message_alias"], ALIAS);
        assert_eq!(data["position"], "waiting");
        let mut fields = data.as_object().unwrap().keys().map(String::as_str).collect::<Vec<_>>();
        fields.sort_unstable();
        assert_eq!(
            fields,
            [
                "born_at",
                "generated_at",
                "message_alias",
                "position",
                "queue_id",
                "queue_offset",
                "reconsume_times",
                "stored_age_ms",
                "stored_at",
                "topic",
                "unique_message_alias",
            ]
        );
    }

    #[test]
    fn a_failed_evidence_source_silences_its_rules_and_leaves_a_partial_report() {
        let mut evidence = evidence();
        evidence.lag = Err(ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5_000 }));
        evidence.activity = lag::unavailable();

        let report = diagnose(evidence);

        assert!(report.partial);
        assert_eq!(report.missing_evidence, ["consumer_lag", "topic_stats"]);
        assert_eq!(report.severity, Severity::Healthy);
        assert_eq!(report.confidence, 0.7);
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Healthy: the topic can be written and read on \
             every Broker that hosts it, consumers of the group are online."
        );
        let status = |id: &str| {
            report
                .evidence_snapshot
                .items
                .iter()
                .find(|item| item.id == id)
                .unwrap()
                .status
        };
        assert_eq!(status("consumer_lag"), EvidenceStatus::Timeout);
        assert_eq!(status("consumer_group"), EvidenceStatus::Present);
    }

    #[test]
    fn a_path_whose_consuming_half_was_not_observed_is_unknown() {
        let mut evidence = evidence();
        evidence.group = lag::unavailable();
        evidence.lag = lag::unavailable();

        let report = diagnose(evidence);

        assert_eq!(report.severity, Severity::Unknown);
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Unknown because Consumer Group evidence is \
             missing."
        );
        assert_eq!(report.recommendations[0].action, "Collect the evidence again.");

        // What was found on the half that was observed stands.
        let mut evidence = self::evidence();
        evidence.route = Ok(lag::route(&[("broker-a", 4), ("broker-b", 4)]));
        evidence.group = lag::unavailable();
        evidence.lag = lag::unavailable();
        let report = diagnose(evidence);
        assert_eq!(rule_ids(&report), ["write_permission_missing"]);
        assert_eq!(report.severity, Severity::Critical);
    }

    #[test]
    fn a_path_without_the_route_is_unknown_unless_a_rule_found_a_problem() {
        let mut evidence = evidence();
        evidence.route = lag::unavailable();
        let report = diagnose(evidence);
        assert_eq!(report.severity, Severity::Unknown);
        assert!(report.root_causes.is_empty());
        assert_eq!(report.confidence, 0.5);
        assert_eq!(
            report.summary,
            "Delivery from topic orders to group order-service is Unknown because Topic route evidence is missing."
        );

        let mut evidence = self::evidence();
        evidence.route = lag::unavailable();
        evidence.group = Ok(lag::group(&[("broker-a", false), ("broker-b", false)]));
        let report = diagnose(evidence);
        assert_eq!(rule_ids(&report), ["no_online_consumer"]);
        assert_eq!(report.severity, Severity::Critical);
        assert!(report.partial);
    }

    #[test]
    fn a_topic_or_a_group_that_does_not_exist_leads_the_report() {
        let mut evidence = evidence();
        evidence.route = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        evidence.lag = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        evidence.activity = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        let topic = diagnose(evidence);
        assert_eq!(topic.severity, Severity::Unknown);
        assert_eq!(rule_ids(&topic), ["target_not_found"]);
        assert_eq!(
            topic.summary,
            "Delivery from topic orders to group order-service is Unknown because the topic does not exist in the \
             selected cluster."
        );
        assert_eq!(topic.root_causes[0].evidence_refs, ["topic_route"]);
        assert_eq!(topic.recommendations.len(), 1);
        assert!(topic.recommendations[0].action.contains("rocketmq_list_topics"));
        assert_eq!(topic.confidence, 0.9);

        // Neither exists, and the message the caller asked about is on another topic.
        let mut evidence = self::evidence();
        evidence.route = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        evidence.group = Err(ToolFailure::not_found(NotFoundEntity::ConsumerGroup));
        evidence.lag = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        evidence.activity = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        evidence.message = Some(Ok(MessageObservation::observe(
            metadata("payments"),
            "orders",
            None,
            lag::now_millis(),
        )));
        let both = diagnose(evidence);
        assert_eq!(
            rule_ids(&both),
            ["target_not_found", "target_not_found", "message_on_other_topic"]
        );
        assert_eq!(both.root_causes[1].evidence_refs, ["consumer_group"]);
        assert!(both.summary.contains("the topic does not exist"));
        assert_eq!(both.recommendations.len(), 3);
        assert!(both.recommendations[1].action.contains("rocketmq_list_consumer_groups"));
    }

    #[test]
    fn more_brokers_than_a_reasoning_lists_are_counted() {
        let brokers = (0..12).map(|index| format!("broker-{index:02}")).collect::<Vec<_>>();
        let rows = brokers.iter().map(|name| (name.as_str(), 4)).collect::<Vec<_>>();
        let mut evidence = evidence();
        evidence.route = Ok(lag::route(&rows));

        let report = diagnose(evidence);

        assert!(report.root_causes[0]
            .reasoning
            .ends_with("broker-08, broker-09 and 2 more."));
    }
}
