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

use crate::service::diagnosis_collector::evidence_id::*;
use crate::service::diagnosis_collector::fixtures;
use crate::service::diagnosis_collector::fixtures::queue;
use crate::service::diagnosis_collector::fixtures::queue_behind;
use crate::service::diagnosis_collector::LagSources;
use crate::tools::consumer_tools::ConsumerConsumeType;
use rocketmq_admin_core::core::diagnosis::{assess, Advice, Finding, Thresholds};

const THRESHOLDS: Thresholds = Thresholds {
    lag: 1_000,
    consume_delay_ms: 300_000,
    pop_inflight: 1_000,
    retry_activity_window_ms: 600_000,
};

/// The identifiers of the rules that fire on `evidence`, most confident first.
fn fired(evidence: &LagSources) -> Vec<&'static str> {
    assess(&evidence.evidence(), &THRESHOLDS)
        .findings
        .into_iter()
        .map(|(id, _)| id)
        .collect()
}

fn finding(evidence: &LagSources, id: &str) -> Finding {
    assess(&evidence.evidence(), &THRESHOLDS)
        .findings
        .into_iter()
        .find(|(fired, _)| *fired == id)
        .map(|(_, finding)| finding)
        .unwrap_or_else(|| panic!("{id} did not fire"))
}

/// A backlog of 4,000 spread evenly over two Brokers, consumed at a healthy rate.
fn backlog() -> LagSources {
    fixtures::evidence(fixtures::lag_summary(
        vec![
            queue("broker-a", 0, 1_000),
            queue("broker-a", 1, 1_000),
            queue("broker-b", 0, 1_000),
            queue("broker-b", 1, 1_000),
        ],
        500.0,
    ))
}

#[test]
fn a_healthy_backlog_with_complete_evidence_fires_no_rule() {
    assert!(fired(&backlog()).is_empty());
}

#[test]
fn no_online_consumer_fires_when_every_broker_reports_the_group_offline() {
    let mut evidence = backlog();
    evidence.group = Ok(fixtures::group(&[("broker-a", false), ("broker-b", false)]));

    let finding = finding(&evidence, "no_online_consumer");
    assert!(finding.stops_consumption);
    assert_eq!(finding.evidence_refs, [CONSUMER_GROUP]);
    assert!(finding.reasoning.contains("All 2 Brokers"));

    evidence.group = Ok(fixtures::group(&[("broker-a", true), ("broker-b", false)]));
    assert!(!fired(&evidence).contains(&"no_online_consumer"));
}

#[test]
fn consumption_disabled_fires_for_a_broker_whose_configuration_disables_it() {
    let mut evidence = backlog();
    evidence.group = Ok(fixtures::group_with(&[("broker-a", true), ("broker-b", true)], |row| {
        row.consume_enable = Some(row.broker_name != "broker-b");
    }));

    let partly = finding(&evidence, "consumption_disabled");
    assert!(partly.reasoning.contains("1 of 2 Brokers"));
    assert!(partly.reasoning.contains("broker-b"));
    assert_eq!(
        partly.advice,
        Advice::EnableConsumption {
            brokers: vec!["broker-b".to_owned()]
        }
    );
    assert!(!partly.stops_consumption, "broker-a still serves the group");

    evidence.group = Ok(fixtures::group_with(&[("broker-a", true), ("broker-b", true)], |row| {
        row.consume_enable = Some(false);
    }));
    assert!(finding(&evidence, "consumption_disabled").stops_consumption);
}

#[test]
fn read_permission_missing_fires_and_says_whether_the_topic_or_the_broker_denies_reads() {
    let mut evidence = backlog();
    // broker-a: the Topic itself is write-only. broker-b: the Topic allows reads but the route does not.
    evidence.route = Ok(fixtures::route(&[("broker-a", 2), ("broker-b", 2), ("broker-c", 6)]));
    evidence.topic_config = Ok(fixtures::topic_config(&[
        ("broker-a", 2),
        ("broker-b", 6),
        ("broker-c", 6),
    ]));

    let finding = finding(&evidence, "read_permission_missing");
    assert!(finding.reasoning.contains("2 of 3 Brokers"));
    assert!(finding
        .reasoning
        .contains("The Topic permission denies reads on 1 of them."));
    assert!(finding.reasoning.contains("the Broker permission denies them"));
    assert_eq!(finding.evidence_refs, [TOPIC_ROUTE, TOPIC_CONFIG]);
    assert!(!finding.stops_consumption, "broker-c is readable");

    // Without the Topic configuration the route still shows the denial, but not its origin.
    evidence.topic_config = fixtures::unavailable();
    evidence.route = Ok(fixtures::route(&[("broker-a", 2), ("broker-b", 0)]));
    let finding = finding_without_attribution(&evidence);
    assert!(finding.stops_consumption);
    assert_eq!(finding.evidence_refs, [TOPIC_ROUTE]);
}

fn finding_without_attribution(evidence: &LagSources) -> Finding {
    let finding = finding(evidence, "read_permission_missing");
    assert!(!finding.reasoning.contains("permission denies reads on"));
    assert!(!finding.reasoning.contains("Broker permission"));
    finding
}

#[test]
fn consumer_missing_on_broker_fires_for_a_lagging_broker_without_consumers() {
    let mut evidence = backlog();
    evidence.group = Ok(fixtures::group(&[("broker-a", true), ("broker-b", false)]));

    let finding = finding(&evidence, "consumer_missing_on_broker");
    assert!(finding.reasoning.contains("2000 of total_lag=4000"));
    assert!(finding.reasoning.contains("broker-b"));
    assert_eq!(finding.evidence_refs, [CONSUMER_LAG, CONSUMER_GROUP]);

    // An offline Broker that holds no lag explains nothing.
    evidence.lag = Ok(fixtures::lag_summary(
        vec![queue("broker-a", 0, 4_000), queue("broker-b", 0, 0)],
        500.0,
    ));
    assert!(!fired(&evidence).contains(&"consumer_missing_on_broker"));
}

#[test]
fn consume_throughput_low_fires_only_for_a_group_that_can_consume() {
    let mut evidence = backlog();
    evidence.lag = Ok(fixtures::lag_summary(vec![queue("broker-a", 0, 4_000)], 0.5));
    assert_eq!(fired(&evidence), ["consume_throughput_low"]);

    evidence.group = Ok(fixtures::group(&[("broker-a", false)]));
    assert_eq!(fired(&evidence), ["no_online_consumer"]);
}

#[test]
fn lag_concentrated_on_broker_fires_when_one_broker_holds_most_of_a_spread_backlog() {
    let mut evidence = backlog();
    evidence.lag = Ok(fixtures::lag_summary(
        vec![
            queue("broker-a", 0, 100),
            queue("broker-a", 1, 100),
            queue("broker-b", 0, 1_900),
            queue("broker-b", 1, 1_900),
        ],
        500.0,
    ));

    let finding = finding(&evidence, "lag_concentrated_on_broker");
    assert_eq!(finding.cause, "Lag is concentrated on Broker broker-b");
    assert!(finding.reasoning.contains("95% of total_lag=4000 across 2 Brokers"));
    assert_eq!(fired(&evidence), ["lag_concentrated_on_broker"]);
}

#[test]
fn lag_concentrated_on_queue_fires_instead_when_one_queue_holds_the_share() {
    let mut evidence = backlog();
    evidence.lag = Ok(fixtures::lag_summary(
        vec![
            queue("broker-a", 0, 100),
            queue("broker-a", 1, 100),
            queue("broker-b", 0, 3_600),
            queue("broker-b", 1, 200),
        ],
        500.0,
    ));

    assert_eq!(fired(&evidence), ["lag_concentrated_on_queue"]);
    assert!(finding(&evidence, "lag_concentrated_on_queue")
        .reasoning
        .contains("max_queue_lag=3600 accounts for 90% of total_lag=4000"));
}

#[test]
fn consume_delay_fires_from_the_delay_threshold_and_states_the_produce_rate() {
    let mut evidence = backlog();
    let behind = |seconds| {
        fixtures::lag_summary(
            vec![
                queue_behind("broker-a", 0, 2_000, seconds),
                queue_behind("broker-b", 0, 2_000, seconds),
            ],
            500.0,
        )
    };

    evidence.lag = Ok(behind(299));
    assert!(fired(&evidence).is_empty());

    evidence.lag = Ok(behind(3_600));
    let finding = finding(&evidence, "consume_delay");
    assert_eq!(finding.cause, "Consumption is 60 min behind production");
    assert!(finding.reasoning.contains("the threshold is 5 min"));
    assert!(finding.reasoning.contains("about 1.1 messages per second"));
}

#[test]
fn pop_inflight_high_fires_only_for_a_pop_group_above_the_threshold() {
    let mut evidence = backlog();
    let inflight = |inflight| {
        let mut row = queue("broker-a", 0, 4_000);
        row.inflight = inflight;
        fixtures::lag_summary(vec![row], 500.0)
    };
    let pop = || {
        fixtures::group_with(&[("broker-a", true)], |row| {
            row.consume_type = Some(ConsumerConsumeType::Pop);
        })
    };

    evidence.lag = Ok(inflight(1_000));
    assert!(fired(&evidence).is_empty(), "a push group fetches ahead by design");

    evidence.group = Ok(pop());
    let finding = finding(&evidence, "pop_inflight_high");
    assert!(finding.reasoning.contains("inflight_total=1000"));
    assert_eq!(finding.evidence_refs, [CONSUMER_LAG, CONSUMER_GROUP]);

    evidence.lag = Ok(inflight(999));
    assert!(fired(&evidence).is_empty());
}

#[test]
fn retry_queue_growing_fires_when_the_retry_topic_received_a_message_within_the_window() {
    let mut evidence = backlog();
    evidence.retry = Ok(fixtures::system_topic("%RETRY%order-service", 40, 30));

    let finding = finding(&evidence, "retry_queue_growing");
    assert!(finding
        .reasoning
        .contains("holds 40 messages and received one 30 s ago"));
    assert_eq!(finding.evidence_refs, [RETRY_TOPIC_STATS]);

    // Old retries are history, not an explanation of the present backlog.
    evidence.retry = Ok(fixtures::system_topic("%RETRY%order-service", 40, 601));
    assert!(fired(&evidence).is_empty());
}

#[test]
fn dead_letter_queue_growing_fires_when_the_dead_letter_topic_received_a_message_within_the_window() {
    let mut evidence = backlog();
    evidence.dead_letter = Ok(fixtures::system_topic("%DLQ%order-service", 3, 600));

    let finding = finding(&evidence, "dead_letter_queue_growing");
    assert!(finding
        .reasoning
        .contains("The dead-letter Topic of the group holds 3 messages"));
    assert_eq!(finding.evidence_refs, [DEAD_LETTER_TOPIC_STATS]);

    evidence.dead_letter = Ok(fixtures::system_topic("%DLQ%order-service", 0, 30));
    assert!(fired(&evidence).is_empty(), "an empty Topic did not grow");
}

#[test]
fn only_rules_about_stopped_consumption_run_without_a_backlog() {
    // 900 is below the lag threshold; everything that could fire is set up to fire.
    let mut evidence = backlog();
    let mut lagging = queue_behind("broker-a", 0, 900, 86_400);
    lagging.inflight = 5_000;
    evidence.lag = Ok(fixtures::lag_summary(vec![lagging, queue("broker-b", 0, 0)], 0.0));
    evidence.group = Ok(fixtures::group_with(
        &[("broker-a", false), ("broker-b", false)],
        |row| {
            row.consume_enable = Some(false);
            row.consume_type = Some(ConsumerConsumeType::Pop);
        },
    ));
    evidence.route = Ok(fixtures::route(&[("broker-a", 2), ("broker-b", 2)]));
    evidence.retry = Ok(fixtures::system_topic("%RETRY%order-service", 40, 30));
    evidence.dead_letter = Ok(fixtures::system_topic("%DLQ%order-service", 3, 30));

    assert_eq!(
        fired(&evidence),
        ["consumption_disabled", "no_online_consumer", "read_permission_missing"]
    );
}

#[test]
fn a_rule_is_silent_without_the_evidence_it_requires() {
    let mut evidence = backlog();
    evidence.lag = Ok(fixtures::lag_summary(vec![queue("broker-a", 0, 4_000)], 500.0));
    evidence.route = fixtures::unavailable();
    evidence.group = fixtures::unavailable();
    evidence.topic_config = fixtures::unavailable();
    evidence.retry = fixtures::unavailable();
    evidence.dead_letter = fixtures::unavailable();

    // Nothing is known about consumers, permissions or retries, so nothing is concluded.
    assert!(fired(&evidence).is_empty());
}

#[test]
fn long_broker_lists_are_shortened_in_the_reasoning() {
    let rows = (0..25)
        .map(|index| (format!("broker-{index:02}"), true))
        .collect::<Vec<_>>();
    let rows = rows
        .iter()
        .map(|(name, online)| (name.as_str(), *online))
        .collect::<Vec<_>>();
    let mut evidence = backlog();
    evidence.group = Ok(fixtures::group_with(&rows, |row| row.consume_enable = Some(false)));

    let reasoning = finding(&evidence, "consumption_disabled").reasoning;
    assert!(reasoning.contains("25 of 25 Brokers"));
    assert!(reasoning.contains("broker-09 and 15 more"));
    assert!(!reasoning.contains("broker-10"));
}
