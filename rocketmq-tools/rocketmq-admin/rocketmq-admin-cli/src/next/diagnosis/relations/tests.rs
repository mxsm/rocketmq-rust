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

use rocketmq_admin_core::core::diagnosis::{
    BrokerLag, Comparison, Condition, ConsumeDelay, Finding, QueueLagBreakdown, RuleValue,
};

use super::*;

fn holds(rule_id: &'static str, advice: Advice) -> RuleAssessment {
    RuleAssessment {
        rule_id,
        outcome: RuleOutcome::Holds(Finding {
            cause: String::new(),
            confidence: 0.9,
            reasoning: String::new(),
            evidence_refs: vec![],
            stops_consumption: false,
            advice,
        }),
    }
}

fn backlog() -> ConsumerLagSummary {
    let brokers = [("a", 1_400), ("b", 600), ("c", 0)]
        .into_iter()
        .map(|(name, lag)| BrokerLag {
            broker_name: name.to_owned(),
            queue_count: 2,
            lag,
            max_queue_lag: lag / 2,
        })
        .collect();
    ConsumerLagSummary {
        cluster: "test".into(),
        topic: "orders".into(),
        consumer_group: "readers".into(),
        total_lag: 2_000,
        consume_tps: 0.1,
        inflight_total: 0,
        delay: ConsumeDelay {
            consume_delay_ms: Some(540_000),
            estimated_produce_tps: None,
        },
        queues: QueueLagBreakdown {
            queue_count: 6,
            max_queue_lag: 700,
            brokers,
            worst_queues: vec![],
        },
        generated_at: String::new(),
    }
}

fn symptoms() -> [RuleAssessment; 3] {
    [
        holds(
            "lag_concentrated_on_broker",
            Advice::CompareBroker { broker: "a".into() },
        ),
        holds("consume_delay", Advice::CompareOffsets),
        holds("consume_throughput_low", Advice::ScaleConsumers { total_lag: 2_000 }),
    ]
}

#[test]
fn each_symptom_needs_its_own_overlap_for_both_kinds_of_block() {
    let lag = backlog();
    let delayed = BTreeSet::from(["b".to_owned()]);
    for (broker, expected) in [
        ("a", vec!["lag_concentrated_on_broker", "consume_throughput_low"]),
        ("b", vec!["consume_delay", "consume_throughput_low"]),
        ("c", vec![]),
        ("absent", vec![]),
    ] {
        let brokers = vec![broker.to_owned()];
        for cause in [
            holds(
                "consumption_disabled",
                Advice::EnableConsumption {
                    brokers: brokers.clone(),
                },
            ),
            holds("read_permission_missing", Advice::RestoreReadPermission { brokers }),
        ] {
            let mut rules = symptoms().to_vec();
            let id = cause.rule_id;
            rules.push(cause);
            let expected_edges = expected.iter().map(|&symptom| (id, symptom)).collect::<Vec<_>>();
            assert_eq!(
                explain(&rules, Some(&lag), &delayed),
                expected_edges,
                "{id} on {broker}"
            );
        }
    }
}

#[test]
fn a_lagging_broker_alone_does_not_establish_delay() {
    let mut rules = symptoms().to_vec();
    rules.push(holds(
        "consumption_disabled",
        Advice::EnableConsumption {
            brokers: vec!["b".into()],
        },
    ));
    assert!(explain(&rules, None, &BTreeSet::new()).is_empty());
    assert_eq!(
        explain(&rules, Some(&backlog()), &BTreeSet::new()),
        [("consumption_disabled", "consume_throughput_low")]
    );
}

#[test]
fn missing_consumers_only_explain_concentration_on_the_same_broker() {
    let lag = backlog();
    for (broker, expected) in [
        ("a", vec![("consumer_missing_on_broker", "lag_concentrated_on_broker")]),
        ("b", vec![]),
    ] {
        let mut rules = symptoms().to_vec();
        rules.push(holds(
            "consumer_missing_on_broker",
            Advice::CheckBrokerConnections {
                brokers: vec![broker.into()],
            },
        ));
        assert_eq!(
            explain(&rules, Some(&lag), &BTreeSet::from([broker.to_owned()])),
            expected
        );
    }
}

#[test]
fn nobody_online_explains_symptoms_but_leaves_configuration_and_failure_queues_independent() {
    let mut rules = symptoms().to_vec();
    rules.extend([
        holds("no_online_consumer", Advice::StartConsumers),
        holds(
            "consumer_missing_on_broker",
            Advice::CheckBrokerConnections {
                brokers: vec!["other".into()],
            },
        ),
        holds(
            "lag_concentrated_on_queue",
            Advice::InspectQueues { max_queue_lag: 1_800 },
        ),
        holds("pop_inflight_high", Advice::CheckAcknowledgements),
        holds("retry_queue_growing", Advice::InspectRetries),
        holds("dead_letter_queue_growing", Advice::InspectDeadLetters),
        holds(
            "consumption_disabled",
            Advice::EnableConsumption {
                brokers: vec!["other".into()],
            },
        ),
        holds(
            "read_permission_missing",
            Advice::RestoreReadPermission {
                brokers: vec!["other".into()],
            },
        ),
    ]);
    let edges = explain(&rules, None, &BTreeSet::new());
    assert_eq!(
        edges,
        [
            ("no_online_consumer", "consumer_missing_on_broker"),
            ("no_online_consumer", "lag_concentrated_on_broker"),
            ("no_online_consumer", "lag_concentrated_on_queue"),
            ("no_online_consumer", "consume_delay"),
            ("no_online_consumer", "consume_throughput_low"),
            ("no_online_consumer", "pop_inflight_high"),
        ]
    );
}

#[test]
fn full_broker_lists_are_used_and_edges_are_unique_in_table_order() {
    let mut brokers = (0..20).map(|i| format!("broker-{i}")).collect::<Vec<_>>();
    brokers.push("z".to_owned());
    let cause = holds(
        "consumption_disabled",
        Advice::EnableConsumption {
            brokers: brokers.clone(),
        },
    );
    let other = holds("read_permission_missing", Advice::RestoreReadPermission { brokers });
    let symptom = holds(
        "lag_concentrated_on_broker",
        Advice::CompareBroker { broker: "z".into() },
    );
    let mut rules = [other, symptom.clone(), cause.clone(), cause, symptom];
    let expected = [
        ("consumption_disabled", "lag_concentrated_on_broker"),
        ("read_permission_missing", "lag_concentrated_on_broker"),
    ];
    assert_eq!(explain(&rules, None, &BTreeSet::new()), expected);
    rules.reverse();
    assert_eq!(explain(&rules, None, &BTreeSet::new()), expected);
}

#[test]
fn both_ends_must_hold() {
    for absent in [
        RuleOutcome::Unknown(vec![]),
        RuleOutcome::NotApplicable,
        RuleOutcome::RuledOut(Comparison {
            metric: "online_broker_count",
            actual: RuleValue::Count(1),
            condition: Condition::Equal,
            threshold: RuleValue::Count(0),
        }),
    ] {
        for index in 0..2 {
            let mut rules = [
                holds("no_online_consumer", Advice::StartConsumers),
                holds("consume_delay", Advice::CompareOffsets),
            ];
            rules[index].outcome = absent.clone();
            assert!(explain(&rules, None, &BTreeSet::new()).is_empty());
        }
    }
}
