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

//! Acceptance matrix for the per-Topic rule engine, using only the public core API.

use rocketmq_admin_core::core::consumer_observation::{
    ConsumerConnectionState, ConsumerConsumeType, ConsumerGroupConfigState, ConsumerGroupDetailsBrokerRow,
    QueryConsumerGroupDetailsResult,
};
use rocketmq_admin_core::core::diagnosis::{
    assess, assess_rules, BrokerCoverage, Comparison, Condition, ConsumeDelay, ConsumerGroupState, ConsumerLagEvidence,
    ConsumerLagSummary, EvidenceCoverage, EvidenceGap, EvidenceSource, GapReason, MissingEvidence, QueueLag,
    QueueLagBreakdown, RuleOutcome, RuleValue, Thresholds, TopicActivity, TopicConfigSummary, TopicRouteSummary,
    CONCENTRATION_RATIO,
};
use rocketmq_admin_core::core::topic::TopicQueue;
use rocketmq_admin_core::core::topic_observation::{QueryTopicConfigResult, TopicConfigObservationRow};

const BROKERS: [&str; 2] = ["alpha", "beta"];

fn connections() -> QueryConsumerGroupDetailsResult {
    let brokers = BROKERS
        .iter()
        .map(|name| ConsumerGroupDetailsBrokerRow {
            broker_name: (*name).to_owned(),
            config_state: ConsumerGroupConfigState::Present,
            config_version: None,
            consume_enable: Some(true),
            consume_from_min_enable: None,
            consume_broadcast_enable: None,
            consume_message_orderly: None,
            retry_queue_nums: None,
            retry_max_times: None,
            notify_consumer_ids_changed_enable: None,
            consume_timeout_minutes: None,
            connection_state: Some(ConsumerConnectionState::Online),
            connection_count: 1,
            consume_type: Some(ConsumerConsumeType::Pop),
            message_model: None,
            consume_from_where: None,
        })
        .collect();
    QueryConsumerGroupDetailsResult {
        consumer_group: "readers".into(),
        total_connection_count: 2,
        brokers,
    }
}

fn lag(rows: [i64; 4]) -> ConsumerLagSummary {
    let queues = rows
        .into_iter()
        .enumerate()
        .map(|(index, lag)| QueueLag {
            topic: "orders".into(),
            broker_name: BROKERS[index / 2].into(),
            queue_id: (index % 2) as i32,
            broker_offset: lag,
            consumer_offset: 0,
            lag,
            inflight: 0,
            last_observed_at: None,
        })
        .collect();
    ConsumerLagSummary {
        cluster: "test".into(),
        topic: "orders".into(),
        consumer_group: "readers".into(),
        total_lag: rows.iter().sum(),
        consume_tps: 1.0,
        inflight_total: 40,
        delay: ConsumeDelay {
            consume_delay_ms: Some(60_000),
            estimated_produce_tps: None,
        },
        queues: QueueLagBreakdown::from_queues(queues),
        generated_at: String::new(),
    }
}

fn activity(topic: &str) -> TopicActivity {
    TopicActivity {
        cluster: "test".into(),
        topic: topic.into(),
        exists: true,
        queue_count: 2,
        message_count: 1,
        last_message_at: None,
        last_message_age_ms: Some(900_000),
        generated_at: String::new(),
    }
}

fn configuration(names: &[&str], perm: u32) -> TopicConfigSummary {
    TopicConfigSummary::from_observation(
        "test".into(),
        String::new(),
        QueryTopicConfigResult {
            topic: "orders".into(),
            inconsistent_fields: vec![],
            brokers: names
                .iter()
                .map(|name| TopicConfigObservationRow {
                    broker_name: (*name).into(),
                    version: 1,
                    read_queue_nums: 2,
                    write_queue_nums: 2,
                    perm,
                    order: false,
                    message_type: "Normal".into(),
                })
                .collect(),
        },
    )
}

struct Sample {
    lag: ConsumerLagSummary,
    details: QueryConsumerGroupDetailsResult,
    route: TopicRouteSummary,
    config: TopicConfigSummary,
    retry: TopicActivity,
    dead_letter: TopicActivity,
    coverage: EvidenceCoverage,
}

impl Sample {
    fn complete() -> Self {
        use EvidenceSource::*;
        let coverage = [
            ConsumerLag,
            ConsumerGroup,
            ConsumerConnections,
            TopicRoute,
            TopicConfig,
            RetryTopicStats,
            DeadLetterTopicStats,
        ]
        .into_iter()
        .map(|source| (source, BrokerCoverage::complete(2)))
        .collect();
        let route = TopicRouteSummary {
            cluster: "test".into(),
            topic: "orders".into(),
            brokers: vec![],
            read_queue_count: 4,
            write_queue_count: 4,
            queues: BROKERS
                .iter()
                .map(|name| TopicQueue {
                    broker_name: (*name).into(),
                    read_queue_nums: 2,
                    write_queue_nums: 2,
                    perm: 6,
                    topic_sys_flag: 0,
                })
                .collect(),
            generated_at: String::new(),
        };
        let config = configuration(&BROKERS, 6);
        Self {
            lag: lag([1_000; 4]),
            details: connections(),
            route,
            config,
            retry: activity("%RETRY%readers"),
            dead_letter: activity("%DLQ%readers"),
            coverage,
        }
    }
    fn partial(&mut self, source: EvidenceSource) {
        self.coverage
            .insert(source, BrokerCoverage::new(Some(3), 2, [("gamma", GapReason::Timeout)]));
    }

    fn check(&self, id: &str, missing: Option<EvidenceSource>) -> RuleOutcome {
        use EvidenceSource::*;
        let group = ConsumerGroupState::from_observation("test".into(), String::new(), self.details.clone(), true);
        let mut evidence = ConsumerLagEvidence {
            lag: Ok(&self.lag),
            route: Ok(&self.route),
            group: Ok(&group),
            broker: None,
            topic_config: Ok(&self.config),
            retry: Ok(&self.retry),
            dead_letter: Ok(&self.dead_letter),
        };
        if let Some(source) = missing {
            let gap = EvidenceGap {
                source,
                reason: GapReason::PermissionDenied,
            };
            match source {
                ConsumerLag => evidence.lag = Err(gap),
                ConsumerGroup | ConsumerConnections => evidence.group = Err(gap),
                TopicRoute => evidence.route = Err(gap),
                TopicConfig => evidence.topic_config = Err(gap),
                BrokerSummary => evidence.broker = Some(Err(gap)),
                RetryTopicStats => evidence.retry = Err(gap),
                DeadLetterTopicStats => evidence.dead_letter = Err(gap),
            }
        }
        let rows = assess_rules(&evidence, &self.coverage, &Thresholds::DEFAULT);
        assert_eq!(rows.len(), 11);
        if missing.is_none() && self.coverage.values().all(|c| c.is_complete()) {
            let mut hits = rows
                .iter()
                .filter_map(|row| match &row.outcome {
                    RuleOutcome::Holds(finding) => Some((row.rule_id, finding.clone())),
                    _ => None,
                })
                .collect::<Vec<_>>();
            hits.sort_by(|a, b| b.1.confidence.total_cmp(&a.1.confidence));
            assert_eq!(hits, assess(&evidence, &Thresholds::DEFAULT).findings);
        }
        rows.into_iter()
            .find(|row| row.rule_id == id)
            .expect("known rule")
            .outcome
    }
}

// Each module exercises the same four cases. A partial negative needs every
// answer unless the observed value alone already refutes the hypothesis.
macro_rules! rule_cases {
    ($rule:ident, $source:ident, $fire:expr, $partial:ident,
     $metric:literal, $actual:expr, $condition:ident, $threshold:expr) => {
        mod $rule {
            use super::*;
            use RuleValue::*;

            const ID: &str = stringify!($rule);
            const SOURCE: EvidenceSource = EvidenceSource::$source;

            fn ruled_out() -> RuleOutcome {
                RuleOutcome::RuledOut(Comparison {
                    metric: $metric,
                    actual: $actual,
                    condition: Condition::$condition,
                    threshold: $threshold,
                })
            }

            #[test]
            fn fires() {
                let mut sample = Sample::complete();
                ($fire)(&mut sample);
                assert!(matches!(sample.check(ID, None), RuleOutcome::Holds(_)));
            }

            #[test]
            fn complete_negative() {
                assert_eq!(Sample::complete().check(ID, None), ruled_out());
            }

            #[test]
            fn missing() {
                let outcome = Sample::complete().check(ID, Some(SOURCE));
                let expected = EvidenceGap {
                    source: SOURCE,
                    reason: GapReason::PermissionDenied,
                };
                assert_eq!(outcome, RuleOutcome::Unknown(vec![MissingEvidence::Read(expected)]));
            }

            #[test]
            fn partial() {
                let mut sample = Sample::complete();
                sample.partial(SOURCE);
                rule_cases!(@partial $partial, sample);
            }
        }
    };
    (@partial any, $sample:ident) => {
        assert_eq!($sample.check(ID, None), ruled_out());
    };
    (@partial all, $sample:ident) => {
        assert_eq!(
            $sample.check(ID, None),
            RuleOutcome::Unknown(vec![MissingEvidence::Coverage {
                source: SOURCE,
                coverage: $sample.coverage[&SOURCE].clone(),
            }])
        );
    };
}

fn offline(row: &mut ConsumerGroupDetailsBrokerRow) {
    row.connection_state = Some(ConsumerConnectionState::Offline);
    row.connection_count = 0;
}

rule_cases!(
    no_online_consumer,
    ConsumerConnections,
    |s: &mut Sample| {
        s.details.brokers.iter_mut().for_each(offline);
        s.details.total_connection_count = 0;
    },
    any,
    "online_broker_count",
    Count(2),
    Equal,
    Count(0)
);
rule_cases!(
    consumption_disabled,
    ConsumerGroup,
    |s: &mut Sample| s.details.brokers[0].consume_enable = Some(false),
    all,
    "consume_disabled_broker_count",
    Count(0),
    AtLeast,
    Count(1)
);
rule_cases!(
    read_permission_missing,
    TopicRoute,
    |s: &mut Sample| s.route.queues[0].perm = 2,
    all,
    "read_denied_broker_count",
    Count(0),
    AtLeast,
    Count(1)
);
rule_cases!(
    consumer_missing_on_broker,
    ConsumerConnections,
    |s: &mut Sample| {
        offline(&mut s.details.brokers[0]);
        s.details.total_connection_count = 1;
    },
    all,
    "unattended_lagging_broker_count",
    Count(0),
    AtLeast,
    Count(1)
);
rule_cases!(
    consume_throughput_low,
    ConsumerLag,
    |s: &mut Sample| s.lag.consume_tps = 0.99,
    any,
    "consume_tps",
    Rate(1.0),
    Below,
    Rate(1.0)
);
rule_cases!(
    lag_concentrated_on_broker,
    ConsumerLag,
    |s: &mut Sample| s.lag = lag([1_400, 1_400, 600, 600]),
    all,
    "max_broker_share",
    Share(0.5),
    AtLeast,
    Share(CONCENTRATION_RATIO)
);
rule_cases!(
    lag_concentrated_on_queue,
    ConsumerLag,
    |s: &mut Sample| s.lag = lag([2_800, 400, 400, 400]),
    all,
    "max_queue_share",
    Share(0.25),
    AtLeast,
    Share(CONCENTRATION_RATIO)
);
rule_cases!(
    consume_delay,
    ConsumerLag,
    |s: &mut Sample| s.lag.delay.consume_delay_ms = Some(300_000),
    all,
    "consume_delay_ms",
    Millis(60_000),
    AtLeast,
    Millis(300_000)
);
rule_cases!(
    pop_inflight_high,
    ConsumerConnections,
    |s: &mut Sample| s.lag.inflight_total = 1_000,
    all,
    "inflight_total",
    Messages(40),
    AtLeast,
    Messages(1_000)
);
rule_cases!(
    retry_queue_growing,
    RetryTopicStats,
    |s: &mut Sample| s.retry.last_message_age_ms = Some(600_000),
    all,
    "last_message_age_ms",
    Millis(900_000),
    AtMost,
    Millis(600_000)
);
rule_cases!(
    dead_letter_queue_growing,
    DeadLetterTopicStats,
    |s: &mut Sample| s.dead_letter.last_message_age_ms = Some(600_000),
    all,
    "last_message_age_ms",
    Millis(900_000),
    AtMost,
    Millis(600_000)
);

#[test]
fn backlog_scope_precedes_checks_and_requires_a_known_total_to_exclude() {
    let mut sample = Sample::complete();
    sample.lag = lag([250; 4]);
    let backlog_only = [
        "consumer_missing_on_broker",
        "consume_throughput_low",
        "lag_concentrated_on_broker",
        "lag_concentrated_on_queue",
        "consume_delay",
        "pop_inflight_high",
        "retry_queue_growing",
        "dead_letter_queue_growing",
    ];
    for id in backlog_only {
        assert_eq!(
            sample.check(id, Some(EvidenceSource::ConsumerGroup)),
            RuleOutcome::NotApplicable
        );
    }
    assert!(matches!(
        sample.check("consumption_disabled", None),
        RuleOutcome::RuledOut(_)
    ));
    sample.partial(EvidenceSource::ConsumerLag);
    for id in backlog_only {
        assert!(matches!(sample.check(id, None), RuleOutcome::Unknown(_)), "{id}");
    }
}

#[test]
fn a_positive_observation_precedes_missing_answers() {
    let mut sample = Sample::complete();
    sample.details.brokers[0].consume_enable = Some(false);
    sample.details.brokers[1].consume_enable = Some(false);
    sample.partial(EvidenceSource::ConsumerGroup);
    let RuleOutcome::Holds(finding) = sample.check("consumption_disabled", None) else {
        panic!("observed disabled consumers")
    };
    assert!(!finding.stops_consumption, "a third Broker has not responded");
    assert_eq!(
        finding.advice,
        rocketmq_admin_core::core::diagnosis::Advice::EnableConsumption {
            brokers: vec!["alpha".into(), "beta".into()]
        }
    );

    sample.partial(EvidenceSource::RetryTopicStats);
    sample.retry.last_message_age_ms = Some(1);
    assert!(matches!(
        sample.check("retry_queue_growing", None),
        RuleOutcome::Holds(_)
    ));
    sample.partial(EvidenceSource::TopicRoute);
    sample.route.queues[0].perm = 2;
    assert!(matches!(
        sample.check("read_permission_missing", Some(EvidenceSource::TopicConfig)),
        RuleOutcome::Holds(_)
    ));
}

#[test]
fn a_share_rate_or_median_of_the_backlog_needs_every_broker() {
    type Change = fn(&mut Sample);
    let cases: [(&str, Change); 4] = [
        ("consume_throughput_low", |s| s.lag.consume_tps = 0.5),
        ("lag_concentrated_on_broker", |s| {
            s.lag = lag([1_400, 1_400, 600, 600]);
        }),
        ("lag_concentrated_on_queue", |s| s.lag = lag([2_800, 400, 400, 400])),
        ("consume_delay", |s| s.lag.delay.consume_delay_ms = Some(300_000)),
    ];
    for (id, change) in cases {
        let mut sample = Sample::complete();
        change(&mut sample);
        assert!(matches!(sample.check(id, None), RuleOutcome::Holds(_)), "{id}");
        // The silent Broker can hold most of the backlog or the throughput.
        sample.partial(EvidenceSource::ConsumerLag);
        assert_eq!(
            sample.check(id, None),
            RuleOutcome::Unknown(vec![MissingEvidence::Coverage {
                source: EvidenceSource::ConsumerLag,
                coverage: sample.coverage[&EvidenceSource::ConsumerLag].clone(),
            }]),
            "{id}"
        );
    }
}

#[test]
fn an_unattended_broker_needs_a_known_consumer_elsewhere() {
    let mut sample = Sample::complete();
    offline(&mut sample.details.brokers[0]);
    sample.partial(EvidenceSource::ConsumerConnections);
    assert!(matches!(
        sample.check("consumer_missing_on_broker", None),
        RuleOutcome::Holds(_)
    ));
    // Nobody is connected to the Broker that answered. The other one is
    // silent, so the group may have no consumer at all.
    sample.details.brokers.truncate(1);
    sample.details.total_connection_count = 0;
    assert!(matches!(
        sample.check("consumer_missing_on_broker", None),
        RuleOutcome::Unknown(_)
    ));
}

#[test]
fn configuration_and_connections_do_not_share_completeness() {
    let mut sample = Sample::complete();
    sample.partial(EvidenceSource::ConsumerConnections);
    sample.details.brokers.iter_mut().for_each(offline);
    sample.details.total_connection_count = 0;
    assert!(matches!(
        sample.check("no_online_consumer", None),
        RuleOutcome::Unknown(_)
    ));
    assert!(matches!(
        sample.check("consumption_disabled", None),
        RuleOutcome::RuledOut(_)
    ));

    let mut sample = Sample::complete();
    sample.partial(EvidenceSource::ConsumerGroup);
    assert!(matches!(
        sample.check("consumption_disabled", None),
        RuleOutcome::Unknown(_)
    ));
    assert!(matches!(
        sample.check("no_online_consumer", None),
        RuleOutcome::RuledOut(_)
    ));
}

#[test]
fn unknown_timestamps_are_distinct_from_a_confirmed_empty_system_topic() {
    let mut sample = Sample::complete();
    sample.lag.delay.consume_delay_ms = None;
    sample.retry.last_message_age_ms = None;
    assert_eq!(
        sample.check("consume_delay", None),
        RuleOutcome::Unknown(vec![MissingEvidence::Measurement {
            source: EvidenceSource::ConsumerLag,
            metric: "consume_delay_ms"
        }])
    );
    assert_eq!(
        sample.check("retry_queue_growing", None),
        RuleOutcome::Unknown(vec![MissingEvidence::Measurement {
            source: EvidenceSource::RetryTopicStats,
            metric: "last_message_age_ms"
        }])
    );
    sample.retry.message_count = 0;
    sample.retry.exists = false;
    sample
        .coverage
        .insert(EvidenceSource::RetryTopicStats, BrokerCoverage::complete(0));
    assert!(matches!(
        sample.check("retry_queue_growing", None),
        RuleOutcome::RuledOut(Comparison {
            metric: "message_count",
            ..
        })
    ));
}

#[test]
fn no_progress_and_failed_progress_are_never_reported_as_zero_lag() {
    let mut sample = Sample::complete();
    sample.lag.queues = QueueLagBreakdown::EMPTY;
    sample.lag.total_lag = 0;
    assert_eq!(
        sample.check("consume_delay", None),
        RuleOutcome::Unknown(vec![MissingEvidence::Measurement {
            source: EvidenceSource::ConsumerLag,
            metric: "queue_count"
        }])
    );
    assert_eq!(
        sample.check("consume_delay", Some(EvidenceSource::ConsumerLag)),
        RuleOutcome::Unknown(vec![MissingEvidence::Read(EvidenceGap {
            source: EvidenceSource::ConsumerLag,
            reason: GapReason::PermissionDenied
        })])
    );
}

#[test]
fn multiple_unanswered_sources_are_retained_in_declaration_order() {
    let mut sample = Sample::complete();
    let sources = [EvidenceSource::ConsumerLag, EvidenceSource::ConsumerConnections];
    for source in sources {
        sample.partial(source);
    }
    assert_eq!(
        sample.check("pop_inflight_high", None),
        RuleOutcome::Unknown(
            sources
                .into_iter()
                .map(|source| MissingEvidence::Coverage {
                    source,
                    coverage: sample.coverage[&source].clone()
                })
                .collect()
        )
    );
}

#[test]
fn missing_names_are_sanitized_and_do_not_determine_counts() {
    let coverage = BrokerCoverage::new(
        Some(25),
        2,
        [
            ("gamma", GapReason::PermissionDenied),
            ("127.0.0.1:10911", GapReason::Unreachable),
            ("gamma", GapReason::PermissionDenied),
            ("beta", GapReason::Timeout),
        ],
    );
    assert_eq!(coverage.expected, Some(25));
    assert_eq!(coverage.answered, 2);
    assert!(!coverage.is_complete());
    assert_eq!(
        coverage.unanswered().keys().map(String::as_str).collect::<Vec<_>>(),
        ["beta", "gamma", "unknown"]
    );
    assert_eq!(coverage.unanswered()["beta"], GapReason::Timeout);
    assert!(!BrokerCoverage::new(None, 2, []).is_complete());
    assert!(!BrokerCoverage::new(Some(3), 2, []).is_complete());
    assert!(!BrokerCoverage::new(Some(2), 2, [("beta", GapReason::Timeout)]).is_complete());
}

#[test]
fn missing_coverage_is_never_assumed_complete() {
    let mut sample = Sample::complete();
    sample.coverage.remove(&EvidenceSource::ConsumerGroup);
    let outcome = sample.check("consumption_disabled", None);
    assert!(matches!(outcome, RuleOutcome::Unknown(_)));
    sample
        .coverage
        .insert(EvidenceSource::ConsumerConnections, BrokerCoverage::complete(0));
    assert!(matches!(
        sample.check("no_online_consumer", None),
        RuleOutcome::Unknown(_)
    ));
}

#[test]
fn a_failed_config_lookup_can_hide_a_broker_that_should_have_been_asked_for_connections() {
    let mut s = Sample::complete();
    s.partial(EvidenceSource::ConsumerGroup);
    for rule in ["pop_inflight_high", "consumer_missing_on_broker", "no_online_consumer"] {
        if rule == "no_online_consumer" {
            s.details.brokers.iter_mut().for_each(offline);
            s.details.total_connection_count = 0;
        }
        let RuleOutcome::Unknown(missing) = s.check(rule, None) else {
            panic!("{rule} missing a configured broker")
        };
        assert!(missing.contains(&MissingEvidence::Coverage {
            source: EvidenceSource::ConsumerGroup,
            coverage: s.coverage[&EvidenceSource::ConsumerGroup].clone()
        }));
    }
}

#[test]
fn a_failed_read_keeps_both_the_cause_and_the_names_of_failed_brokers() {
    for (id, source) in [
        ("consumption_disabled", EvidenceSource::ConsumerGroup),
        ("retry_queue_growing", EvidenceSource::ConsumerLag),
    ] {
        let mut s = Sample::complete();
        s.coverage.insert(
            source,
            BrokerCoverage::new(
                Some(2),
                0,
                [("alpha", GapReason::PermissionDenied), ("beta", GapReason::Timeout)],
            ),
        );
        assert_eq!(
            s.check(id, Some(source)),
            RuleOutcome::Unknown(vec![
                MissingEvidence::Read(EvidenceGap {
                    source,
                    reason: GapReason::PermissionDenied
                }),
                MissingEvidence::Coverage {
                    source,
                    coverage: s.coverage[&source].clone()
                }
            ])
        );
    }
}

#[test]
fn absent_fields_do_not_prove_that_consumption_is_enabled_or_not_pop() {
    let mut s = Sample::complete();
    s.details.brokers[0].consume_enable = None;
    s.details.brokers[0].consume_type = Some(ConsumerConsumeType::Push);
    s.details.brokers[1].consume_type = Some(ConsumerConsumeType::Unknown);
    s.lag.inflight_total = 1_000;
    assert!(matches!(s.check("consumption_disabled", None), RuleOutcome::Unknown(_)));
    assert!(matches!(s.check("pop_inflight_high", None), RuleOutcome::Unknown(_)));
    s.details.brokers[1].consume_type = Some(ConsumerConsumeType::Push);
    assert!(matches!(
        s.check("pop_inflight_high", None),
        RuleOutcome::RuledOut(Comparison { metric: "uses_pop", .. })
    ));
}

#[test]
fn missing_connection_details_do_not_rule_out_unattended_brokers() {
    let mut s = Sample::complete();
    s.details.brokers[0].connection_state = None;
    assert!(matches!(
        s.check("consumer_missing_on_broker", None),
        RuleOutcome::Unknown(_)
    ));
    assert!(matches!(s.check("no_online_consumer", None), RuleOutcome::RuledOut(_)));
    assert!(matches!(
        s.check("consumption_disabled", None),
        RuleOutcome::RuledOut(_)
    ));
}

#[test]
fn a_configuration_from_another_broker_cannot_prove_the_route_unreadable() {
    let mut sample = Sample::complete();
    sample.route.queues[0].perm = 2;
    sample.config = configuration(&[BROKERS[0], "retired"], 2);
    sample.partial(EvidenceSource::TopicConfig);
    sample.lag.consume_tps = 0.0;
    let RuleOutcome::Holds(finding) = sample.check("read_permission_missing", None) else {
        panic!("one Broker denies reads");
    };
    assert!(!finding.stops_consumption);
    assert!(matches!(
        sample.check("consume_throughput_low", None),
        RuleOutcome::Holds(_)
    ));
}
