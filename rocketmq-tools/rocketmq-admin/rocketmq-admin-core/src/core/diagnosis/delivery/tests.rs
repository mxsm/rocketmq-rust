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

use super::evidence_id::{
    CONSUMER_CONNECTIONS, CONSUMER_GROUP, CONSUMER_LAG, MESSAGE_METADATA, TOPIC_ROUTE, TOPIC_STATS,
};
use super::{
    assess, stored_age_ms, Advice, Evidence, Gaps, Message, MessagePosition, MessageRead, QueueOffsets, Target,
};
use crate::core::consumer_observation::{
    ConsumerConnectionState, ConsumerGroupConfigState, ConsumerGroupDetailsBrokerRow, QueryConsumerGroupDetailsResult,
};
use crate::core::diagnosis::health::{Finding, Gap, Outcome};
use crate::core::diagnosis::{
    conclusion, BrokerCoverage, ConsumeDelay, ConsumerGroupState, ConsumerLagSummary, GapReason, MissingTarget,
    QueueLagBreakdown, Severity, Thresholds, TopicActivity, TopicRouteSummary,
};
use crate::core::topic::TopicQueue;

const WRITE: &str = "write_permission_missing";
const READ: &str = "read_permission_missing";
const OFFLINE: &str = "no_online_consumer";
const DISABLED: &str = "consumption_disabled";
const NO_PROGRESS: &str = "group_without_progress";
const BACKLOG: &str = "consumer_backlog";
const EMPTY: &str = "topic_has_no_messages";
const NOT_FOUND: &str = "message_not_found";
const DEAD: &str = "message_dead_lettered";
const RETRY: &str = "message_waiting_for_retry";
const OTHER: &str = "message_on_other_topic";
const WAITING: &str = "message_waiting";
const DELIVERED: &str = "message_delivered";
const UNDETERMINED: &str = "message_position_undetermined";
const PATH: [&str; 7] = [WRITE, READ, OFFLINE, DISABLED, NO_PROGRESS, BACKLOG, EMPTY];
const MESSAGE: [&str; 7] = [NOT_FOUND, DEAD, RETRY, OTHER, WAITING, DELIVERED, UNDETERMINED];
const TARGET: Target<'static> = Target {
    topic: Some("orders"),
    consumer_group: "workers",
};
const THRESHOLDS: Thresholds = Thresholds {
    lag: 100,
    consume_delay_ms: 5000,
    ..Thresholds::DEFAULT
};

fn route(permissions: &[u32]) -> TopicRouteSummary {
    TopicRouteSummary {
        cluster: "east".into(),
        topic: "orders".into(),
        brokers: Vec::new(),
        read_queue_count: permissions.len() as u32,
        write_queue_count: permissions.len() as u32,
        queues: permissions
            .iter()
            .enumerate()
            .map(|(i, &perm)| TopicQueue {
                broker_name: format!("broker-{i:02}"),
                read_queue_nums: 1,
                write_queue_nums: 1,
                perm,
                topic_sys_flag: 0,
            })
            .collect(),
        generated_at: String::new(),
    }
}

fn group(enabled: &[Option<bool>], connection_state: Option<ConsumerConnectionState>) -> ConsumerGroupState {
    let brokers: Vec<_> = enabled
        .iter()
        .enumerate()
        .map(|(i, &consume_enable)| ConsumerGroupDetailsBrokerRow {
            broker_name: format!("broker-{i:02}"),
            config_state: ConsumerGroupConfigState::Present,
            config_version: Some(1),
            consume_enable,
            consume_from_min_enable: None,
            consume_broadcast_enable: None,
            consume_message_orderly: None,
            retry_queue_nums: None,
            retry_max_times: None,
            notify_consumer_ids_changed_enable: None,
            consume_timeout_minutes: None,
            connection_state,
            connection_count: u64::from(connection_state == Some(ConsumerConnectionState::Online)),
            consume_type: None,
            message_model: None,
            consume_from_where: None,
        })
        .collect();
    ConsumerGroupState::from_observation(
        "east".into(),
        String::new(),
        QueryConsumerGroupDetailsResult {
            consumer_group: "workers".into(),
            total_connection_count: brokers.iter().map(|b| b.connection_count).sum(),
            brokers,
        },
        true,
    )
}

fn lag(total_lag: i64, consume_delay_ms: Option<u64>) -> ConsumerLagSummary {
    ConsumerLagSummary {
        cluster: "east".into(),
        topic: "orders".into(),
        consumer_group: "workers".into(),
        total_lag,
        consume_tps: 1.0,
        inflight_total: 0,
        delay: ConsumeDelay {
            consume_delay_ms,
            ..ConsumeDelay::default()
        },
        queues: QueueLagBreakdown {
            queue_count: 1,
            max_queue_lag: total_lag,
            ..QueueLagBreakdown::EMPTY
        },
        generated_at: String::new(),
    }
}

fn evidence() -> Evidence {
    Evidence {
        route: Some(route(&[6])),
        group: Some(group(&[Some(true)], Some(ConsumerConnectionState::Online))),
        lag: Some(lag(0, None)),
        activity: Some(TopicActivity {
            cluster: "east".into(),
            topic: "orders".into(),
            exists: true,
            queue_count: 1,
            message_count: 100,
            last_message_at: None,
            last_message_age_ms: None,
            generated_at: String::new(),
        }),
        message: MessageRead::NotRequested,
        gaps: Gaps::default(),
    }
}

fn message(topic: &str, position: Option<MessagePosition>) -> Message {
    Message {
        topic: topic.into(),
        queue_id: 2,
        queue_offset: 42,
        stored_age_ms: None,
        reconsume_times: 0,
        position,
    }
}

fn gap(source: &'static str, reason: GapReason) -> Gap {
    Gap {
        source,
        reason,
        coverage: BrokerCoverage::default(),
    }
}

fn partial(source: &'static str) -> Gap {
    Gap {
        source,
        reason: GapReason::Timeout,
        coverage: BrokerCoverage::new(Some(2), 1, [("unanswered", GapReason::Timeout)]),
    }
}

fn outcome(e: &Evidence, id: &str) -> Outcome<Advice> {
    assess(&TARGET, e, &THRESHOLDS)
        .into_iter()
        .find(|rule| rule.rule_id == id)
        .unwrap_or_else(|| panic!("missing rule {id}"))
        .outcome
}

fn holds(e: &Evidence, id: &str, advice: Advice, severity: Severity) -> Finding<Advice> {
    let result = outcome(e, id);
    let Outcome::Holds(finding) = result else {
        panic!("{id} should hold, got {result:?}")
    };
    assert_eq!(finding.advice, advice);
    assert_eq!(finding.severity, severity);
    assert_eq!(finding.confidence, 0.90);
    let refs: &[&str] = match id {
        WRITE | READ => &[TOPIC_ROUTE],
        OFFLINE | DISABLED => &[CONSUMER_GROUP],
        BACKLOG | NO_PROGRESS => &[CONSUMER_LAG],
        EMPTY => &[TOPIC_STATS],
        WAITING | DELIVERED | UNDETERMINED => &[MESSAGE_METADATA, CONSUMER_LAG],
        _ => &[MESSAGE_METADATA],
    };
    assert_eq!(finding.evidence_refs, refs);
    finding
}

fn negative(e: &Evidence, id: &str) {
    let result = outcome(e, id);
    assert!(
        matches!(result, Outcome::RuledOut(_)),
        "{id} should be ruled out, got {result:?}"
    );
}

fn unknown(e: &Evidence, id: &str, expected: Gap) {
    let result = outcome(e, id);
    assert!(
        matches!(&result, Outcome::Unknown(gaps) if gaps.contains(&expected)),
        "{id} should report {expected:?}, got {result:?}"
    );
}

#[test]
fn healthy_path_rules_out_each_cause_and_leaves_unrequested_message_checks_inapplicable() {
    let e = evidence();
    let rules = assess(&TARGET, &e, &THRESHOLDS);
    assert!(rules.iter().map(|r| r.rule_id).eq(PATH.into_iter().chain(MESSAGE)));
    for id in PATH {
        negative(&e, id);
    }
    for id in MESSAGE {
        assert_eq!(outcome(&e, id), Outcome::NotApplicable, "{id}");
    }
}

#[test]
fn unavailable_reads_are_unknown_and_do_not_prove_absence() {
    let denied = |source| gap(source, GapReason::PermissionDenied);
    let e = Evidence {
        message: MessageRead::Failed(denied(MESSAGE_METADATA)),
        gaps: Gaps {
            route: Some(denied(TOPIC_ROUTE)),
            group: Some(denied(CONSUMER_GROUP)),
            connections: Some(denied(CONSUMER_CONNECTIONS)),
            lag: Some(denied(CONSUMER_LAG)),
            activity: Some(denied(TOPIC_STATS)),
        },
        ..Evidence::default()
    };
    assert_eq!(assess(&TARGET, &e, &THRESHOLDS).len(), 14);
    for (id, source) in PATH.into_iter().zip([
        TOPIC_ROUTE,
        TOPIC_ROUTE,
        CONSUMER_CONNECTIONS,
        CONSUMER_GROUP,
        CONSUMER_LAG,
        CONSUMER_LAG,
        TOPIC_STATS,
    ]) {
        unknown(&e, id, denied(source));
    }
    for id in MESSAGE {
        unknown(&e, id, denied(MESSAGE_METADATA));
    }
    let e = Evidence::default();
    for id in PATH {
        assert!(matches!(outcome(&e, id), Outcome::Unknown(_)), "{id}");
    }
}

#[test]
fn only_confirmed_absences_precede_independent_findings_in_topic_then_group_order() {
    let mut e = evidence();
    let missing = |source, kind| gap(source, GapReason::ObjectMissing(kind));
    let absent = |e: &Evidence| {
        assess(&TARGET, e, &THRESHOLDS)
            .into_iter()
            .filter(|r| r.rule_id == conclusion::TARGET_NOT_FOUND)
            .collect::<Vec<_>>()
    };
    e.gaps.route = Some(missing(TOPIC_ROUTE, Some(MissingTarget::Topic)));
    e.gaps.group = Some(missing(CONSUMER_GROUP, Some(MissingTarget::ConsumerGroup)));
    assert!(absent(&e).is_empty());
    e.route = None;
    e.group = None;
    e.activity = None;
    e.lag = None;
    e.message = MessageRead::NotFound;
    let rules = assess(&TARGET, &e, &THRESHOLDS);
    assert_eq!(absent(&e).len(), 2);
    for (rule, (advice, source, name)) in rules.iter().zip([
        (Advice::TopicNotFound, TOPIC_ROUTE, "orders"),
        (Advice::GroupNotFound, CONSUMER_GROUP, "workers"),
    ]) {
        assert_eq!(rule.rule_id, conclusion::TARGET_NOT_FOUND);
        let Outcome::Holds(f) = &rule.outcome else {
            panic!("missing {name}")
        };
        assert_eq!(f.severity, Severity::Unknown);
        assert_eq!(f.advice, advice);
        assert_eq!(f.evidence_refs, [source]);
        assert!(f.reasoning.contains(name));
        assert!(!f.reasoning.contains("rocketmq_"));
    }
    holds(&e, NOT_FOUND, Advice::MessageNotFound, Severity::Medium);
    for id in PATH {
        assert_eq!(outcome(&e, id), Outcome::NotApplicable, "{id}");
    }
    e.gaps.route = Some(missing(TOPIC_ROUTE, None));
    e.gaps.group = Some(missing(CONSUMER_GROUP, Some(MissingTarget::Topic)));
    assert!(absent(&e).is_empty());
    unknown(&e, READ, missing(TOPIC_ROUTE, None));
    unknown(&e, DISABLED, missing(CONSUMER_GROUP, Some(MissingTarget::Topic)));
}

#[test]
fn permission_rules_distinguish_total_denial_partial_denial_and_partial_coverage() {
    for (id, advice, perm) in [
        (WRITE, Advice::WritePermissionMissing, 4),
        (READ, Advice::ReadPermissionMissing, 2),
    ] {
        let mut e = evidence();
        e.route = Some(route(&[perm; 12]));
        let f = holds(&e, id, advice, Severity::Critical);
        assert!(f.reasoning.ends_with("broker-09 and 2 more."));
        e.route = Some(route(&[perm, 6]));
        holds(&e, id, advice, Severity::High);
        e.route = Some(route(&[perm]));
        e.gaps.route = Some(partial(TOPIC_ROUTE));
        holds(&e, id, advice, Severity::High);
        e.route = Some(route(&[6]));
        unknown(&e, id, partial(TOPIC_ROUTE));
    }
}

#[test]
fn configuration_and_connections_have_independent_coverage() {
    use ConsumerConnectionState::{Offline, Online};
    let mut e = evidence();
    e.group = Some(group(&[Some(false)], Some(Offline)));
    holds(&e, OFFLINE, Advice::NoOnlineConsumer, Severity::Critical);
    holds(&e, DISABLED, Advice::ConsumptionDisabled, Severity::Critical);

    e.group = Some(group(&[Some(true), Some(false)], None));
    holds(&e, DISABLED, Advice::ConsumptionDisabled, Severity::High);
    e.group = Some(group(&[Some(false)], Some(Offline)));
    e.gaps.connections = Some(partial(CONSUMER_CONNECTIONS));
    unknown(&e, OFFLINE, partial(CONSUMER_CONNECTIONS));
    holds(&e, DISABLED, Advice::ConsumptionDisabled, Severity::Critical);
    e.gaps.group = Some(partial(CONSUMER_GROUP));
    holds(&e, DISABLED, Advice::ConsumptionDisabled, Severity::High);
    e.group = Some(group(&[Some(true)], Some(Online)));
    negative(&e, OFFLINE);
    unknown(&e, DISABLED, partial(CONSUMER_GROUP));

    e.gaps = Gaps::default();
    e.group = Some(group(&[Some(true)], None));
    assert!(matches!(outcome(&e, OFFLINE), Outcome::Unknown(_)));
    negative(&e, DISABLED);
    e.group = Some(group(&[None], Some(Online)));
    negative(&e, OFFLINE);
    assert!(matches!(outcome(&e, DISABLED), Outcome::Unknown(_)));
}

#[test]
fn empty_offsets_and_an_empty_topic_require_complete_reads() {
    let mut e = evidence();
    e.lag.as_mut().unwrap().queues = QueueLagBreakdown::EMPTY;
    e.activity.as_mut().unwrap().message_count = 0;
    holds(&e, NO_PROGRESS, Advice::GroupWithoutProgress, Severity::High);
    holds(&e, EMPTY, Advice::TopicHasNoMessages, Severity::Low);
    e.gaps.lag = Some(partial(CONSUMER_LAG));
    e.gaps.activity = Some(partial(TOPIC_STATS));
    unknown(&e, NO_PROGRESS, partial(CONSUMER_LAG));
    unknown(&e, EMPTY, partial(TOPIC_STATS));
    e.lag = Some(lag(100, None));
    negative(&e, NO_PROGRESS);
    unknown(&e, BACKLOG, partial(CONSUMER_LAG));
    e.lag = Some(lag(101, None));
    holds(&e, BACKLOG, Advice::ConsumerBacklog, Severity::Medium);
    e.gaps = Gaps::default();
    e.activity.as_mut().unwrap().exists = false;
    assert!(!matches!(outcome(&e, EMPTY), Outcome::Holds(_)));
}

#[test]
fn backlog_uses_configured_thresholds_and_does_not_downgrade_stopped_consumption() {
    let mut e = evidence();
    e.lag = Some(lag(100, Some(100_000)));
    negative(&e, BACKLOG);
    for (size, delay, severity) in [
        (101, None, Severity::Medium),
        (1000, None, Severity::High),
        (2000, None, Severity::Critical),
        (2000, Some(4999), Severity::Low),
        (101, Some(5000), Severity::Medium),
        (101, Some(50_000), Severity::High),
        (101, Some(100_000), Severity::Critical),
    ] {
        e.lag = Some(lag(size, delay));
        holds(&e, BACKLOG, Advice::ConsumerBacklog, severity);
    }
    e.lag = Some(lag(2000, Some(1)));
    e.route = Some(route(&[2]));
    holds(&e, BACKLOG, Advice::ConsumerBacklog, Severity::Critical);
    e.route = Some(route(&[2, 6]));
    holds(&e, BACKLOG, Advice::ConsumerBacklog, Severity::Low);
    for (enabled, connection) in [
        (true, ConsumerConnectionState::Offline),
        (false, ConsumerConnectionState::Online),
    ] {
        e.group = Some(group(&[Some(enabled)], Some(connection)));
        holds(&e, BACKLOG, Advice::ConsumerBacklog, Severity::Critical);
    }
}

#[test]
fn incomplete_message_search_is_not_a_confirmed_miss() {
    let mut e = evidence();
    e.message = MessageRead::Failed(partial(MESSAGE_METADATA));
    for id in MESSAGE {
        unknown(&e, id, partial(MESSAGE_METADATA));
    }
    e.message = MessageRead::NotFound;
    holds(&e, NOT_FOUND, Advice::MessageNotFound, Severity::Medium);
    for id in &MESSAGE[1..] {
        assert_eq!(outcome(&e, id), Outcome::NotApplicable, "{id}");
    }
}

#[test]
fn retry_and_dead_letter_topics_are_specific_to_the_group_and_exclude_offset_checks() {
    let mut e = evidence();
    e.gaps.lag = Some(partial(CONSUMER_LAG));
    for (topic, attempts, id, advice, severity) in [
        ("%DLQ%workers", 2, DEAD, Advice::MessageDeadLettered, Severity::High),
        (
            "%RETRY%workers",
            1,
            RETRY,
            Advice::MessageWaitingForRetry,
            Severity::Medium,
        ),
        ("%RETRY%others", 0, OTHER, Advice::MessageOnOtherTopic, Severity::Low),
    ] {
        e.message = MessageRead::Found(Message {
            reconsume_times: attempts,
            ..message(topic, None)
        });
        let f = holds(&e, id, advice, severity);
        assert!(f.reasoning.contains(topic));
        if attempts == 1 {
            assert!(f.reasoning.ends_with("1 failed consumption attempt for it."));
        } else if attempts == 2 {
            assert!(f.reasoning.ends_with("2 failed consumption attempts for it."));
        }
        for other in [NOT_FOUND, DEAD, RETRY, OTHER] {
            if id != other {
                negative(&e, other);
            }
        }
        for position in [WAITING, DELIVERED, UNDETERMINED] {
            assert_eq!(outcome(&e, position), Outcome::NotApplicable);
        }
    }
}

#[test]
fn retry_without_a_business_topic_does_not_infer_a_route_or_progress() {
    let target = Target { topic: None, ..TARGET };
    let e = Evidence {
        group: evidence().group,
        message: MessageRead::Found(message("%RETRY%workers", None)),
        ..Evidence::default()
    };
    let rules = assess(&target, &e, &THRESHOLDS);
    assert_eq!(rules.len(), 14);
    for rule in rules {
        match rule.rule_id {
            WRITE | READ | NO_PROGRESS | BACKLOG | EMPTY | OTHER | WAITING | DELIVERED | UNDETERMINED => {
                assert_eq!(rule.outcome, Outcome::NotApplicable, "{}", rule.rule_id)
            }
            RETRY => assert!(
                matches!(rule.outcome, Outcome::Holds(f) if f.advice == Advice::MessageWaitingForRetry && !f.reasoning.contains("failed consumption attempt"))
            ),
            _ => assert!(matches!(rule.outcome, Outcome::RuledOut(_)), "{}", rule.rule_id),
        }
    }
}

#[test]
fn an_unrelated_system_record_leaves_the_business_topic_unknown() {
    let target = Target { topic: None, ..TARGET };
    for name in ["%RETRY%other", "%DLQ%other"] {
        let e = Evidence {
            group: evidence().group,
            message: MessageRead::Found(message(name, None)),
            ..Evidence::default()
        };
        for rule in assess(&target, &e, &THRESHOLDS) {
            match rule.rule_id {
                OTHER => assert_eq!(
                    rule.outcome,
                    Outcome::Unknown(vec![gap(TOPIC_ROUTE, GapReason::NotSupported)])
                ),
                DEAD | RETRY => assert!(matches!(rule.outcome, Outcome::RuledOut(_))),
                WAITING | DELIVERED => assert_eq!(rule.outcome, Outcome::NotApplicable),
                _ => {}
            }
        }
    }
}

#[test]
fn waiting_and_delivered_require_a_definite_position_and_age_only_changes_severity() {
    use MessagePosition::{Consumed, Undetermined, Waiting};
    let mut e = evidence();
    for (age, severity) in [
        (None, Severity::Low),
        (Some(4999), Severity::Low),
        (Some(5000), Severity::Medium),
    ] {
        e.message = MessageRead::Found(Message {
            stored_age_ms: age,
            ..message("orders", Some(Waiting))
        });
        let f = holds(&e, WAITING, Advice::MessageWaiting, severity);
        assert_eq!(f.reasoning.contains("It was stored"), age.is_some());
        for id in [NOT_FOUND, DEAD, RETRY, OTHER, DELIVERED, UNDETERMINED] {
            negative(&e, id);
        }
    }
    e.message = MessageRead::Found(message("orders", Some(Consumed)));
    let f = holds(&e, DELIVERED, Advice::MessageDelivered, Severity::Healthy);
    assert!(f.reasoning.contains("filtered it out"));
    negative(&e, WAITING);

    e.message = MessageRead::Found(message("orders", None));
    for id in [WAITING, DELIVERED, UNDETERMINED] {
        assert!(matches!(outcome(&e, id), Outcome::Unknown(_)), "{id}");
    }
    e.message = MessageRead::Found(message("orders", Some(Undetermined)));
    e.gaps.lag = Some(partial(CONSUMER_LAG));
    holds(&e, UNDETERMINED, Advice::MessagePositionUndetermined, Severity::Unknown);
    for id in [WAITING, DELIVERED] {
        unknown(&e, id, partial(CONSUMER_LAG));
    }
}

#[test]
fn position_uses_every_eligible_queue_even_after_the_ten_worst() {
    use MessagePosition::{Consumed, Undetermined, Waiting};
    let row = |queue_id, broker_offset, consumer_offset| QueueOffsets {
        queue_id,
        broker_offset,
        consumer_offset,
    };
    assert_eq!(MessagePosition::of(2, 42, []), Undetermined);
    assert_eq!(
        MessagePosition::of(2, 42, [row(1, 50, 49), row(2, 42, 42)]),
        Undetermined
    );
    assert_eq!(MessagePosition::of(2, 42, [row(2, 43, 42), row(1, 50, 49)]), Waiting);
    assert_eq!(MessagePosition::of(2, 42, [row(2, 43, 43), row(2, 42, 42)]), Consumed);
    let queues = (0..10).map(|_| row(2, 1000, 0)).chain([row(2, 43, 43)]);
    assert_eq!(MessagePosition::of(2, 42, queues), Undetermined);
    assert_eq!(
        MessagePosition::of(2, i64::MAX - 1, [row(2, i64::MAX, i64::MAX)]),
        Consumed
    );
}

#[test]
fn stored_age_ignores_unknown_and_epoch_times_and_clamps_clock_skew() {
    for missing in [None, Some(0), Some(-1)] {
        assert_eq!(stored_age_ms(missing, 6000), None);
    }
    assert_eq!(stored_age_ms(Some(1000), 6000), Some(5000));
    assert_eq!(stored_age_ms(Some(6001), 6000), Some(0));
}
