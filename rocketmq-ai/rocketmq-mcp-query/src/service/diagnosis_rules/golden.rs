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

//! Complete, compact MCP reports captured before extracting the lag rules.
//! Fix the observation clock at the input. Never strip fields or reserialize the expected JSON.

use super::evaluate;
use super::ConsumerLagPolicy;
use crate::config::DiagnosisConfig;
use crate::config::DiagnosisOverride;
use crate::model::contract::observed_at_from_millis;
use crate::model::contract::with_observed_at;
use crate::model::diagnosis::DiagnosisReport;
use crate::service::consumer_group_diagnosis as group;
use crate::service::diagnosis_collector::fixtures as lag;
use crate::service::diagnosis_collector::fixtures::queue;
use crate::service::diagnosis_collector::fixtures::queue_behind;
use crate::service::diagnosis_collector::LagSources;
use crate::service::message_delivery_diagnosis as delivery;
use crate::tools::consumer_tools::ConsumerConsumeType;
use crate::tools::executor::NotFoundEntity;
use crate::tools::executor::ToolFailure;
use crate::tools::executor::ToolRejection;

fn check_report(case: &str, report: DiagnosisReport) {
    let actual = serde_json::to_string(&report).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/consumer_lag")
        .join(format!("{case}.json"));
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(actual, expected, "MCP diagnosis changed for {case}");
}

fn check_lag(case: &str, evidence: LagSources) {
    check_report(case, evaluate(&lag::args(), evidence, &ConsumerLagPolicy::default()));
}

fn spread(behind: i64, tps: f64) -> LagSources {
    lag::evidence(lag::lag_summary(
        vec![queue("broker-a", 0, behind), queue("broker-b", 0, behind)],
        tps,
    ))
}

#[test]
fn severity_and_progress() {
    with_observed_at(lag::NOW, || {
        check_lag("no_progress", lag::evidence(lag::lag_summary(vec![], 0.0)));
        check_lag("healthy", spread(500, 500.0));
        check_lag("cause_not_isolated", spread(3_000, 500.0));
        check_lag("low_throughput", spread(6_000, 0.0));
        check_lag("critical_size", spread(10_000, 500.0));

        for (case, millis) in [("busy_topic", 10), ("quiet_topic", 1_001 * 3_600_000)] {
            let mut row = queue("broker-a", 0, 1_001);
            row.last_observed_at = observed_at_from_millis(lag::now_millis() - millis);
            check_lag(case, lag::evidence(lag::lag_summary(vec![row], 2_000.0)));
        }

        let mut stopped = lag::evidence(lag::lag_summary(vec![queue_behind("broker-a", 0, 10_000, 1)], 0.0));
        stopped.group = Ok(lag::group(&[("broker-a", false)]));
        check_lag("young_but_stopped", stopped);
    });
}

#[test]
fn stopped_consumption_and_permissions() {
    with_observed_at(lag::NOW, || {
        for (case, behind) in [("healthy_with_risk", 5), ("offline", 6_000)] {
            let mut evidence = spread(behind, 0.0);
            evidence.group = Ok(lag::group(&[("broker-a", false), ("broker-b", false)]));
            check_lag(case, evidence);
        }

        let mut missing = spread(2_000, 500.0);
        missing.group = Ok(lag::group(&[("broker-a", true), ("broker-b", false)]));
        check_lag("missing_on_one_broker", missing);

        let mut disabled = spread(2_000, 500.0);
        disabled.group = Ok(lag::group_with(&[("broker-a", true), ("broker-b", true)], |row| {
            row.consume_enable = Some(row.broker_name != "broker-b");
        }));
        check_lag("disabled_on_one_broker", disabled);

        let names = (0..25).map(|i| format!("broker-{i:02}")).collect::<Vec<_>>();
        let rows = names.iter().map(|name| (name.as_str(), true)).collect::<Vec<_>>();
        let mut all_disabled = spread(2_000, 500.0);
        all_disabled.group = Ok(lag::group_with(&rows, |row| row.consume_enable = Some(false)));
        check_lag("disabled_bounded_names", all_disabled);

        let mut denied = spread(2_000, 500.0);
        denied.route = Ok(lag::route(&[("broker-a", 2), ("broker-b", 2), ("broker-c", 6)]));
        denied.topic_config = Ok(lag::topic_config(&[("broker-a", 2), ("broker-b", 6), ("broker-c", 6)]));
        check_lag("topic_and_broker_denial", denied);

        let mut unconfirmed = spread(2_000, 500.0);
        unconfirmed.route = Ok(lag::route(&[("broker-a", 2), ("broker-b", 0)]));
        unconfirmed.topic_config = lag::unavailable();
        check_lag("unattributed_denial", unconfirmed);
    });
}

#[test]
fn distribution_activity_and_recommendation_order() {
    with_observed_at(lag::NOW, || {
        let concentrated = lag::lag_summary(
            vec![
                queue("broker-a", 0, 100),
                queue("broker-a", 1, 100),
                queue("broker-b", 0, 1_900),
                queue("broker-b", 1, 1_900),
            ],
            500.0,
        );
        check_lag("broker_concentration", lag::evidence(concentrated));

        let mut ranked = lag::evidence(lag::lag_summary(
            vec![queue_behind("broker-a", 0, 6_000, 7_200), queue("broker-b", 0, 100)],
            500.0,
        ));
        ranked.dead_letter = Ok(lag::system_topic("%DLQ%order-service", 3, 30));
        check_lag("queue_dead_letter_and_delay", ranked);

        let mut row = queue("broker-a", 0, 4_000);
        row.inflight = 1_000;
        let mut pop = lag::evidence(lag::lag_summary(vec![row], 500.0));
        pop.group = Ok(lag::group_with(&[("broker-a", true)], |row| {
            row.consume_type = Some(ConsumerConsumeType::Pop);
        }));
        check_lag("pop_inflight", pop);

        let mut growing = spread(2_000, 500.0);
        growing.retry = Ok(lag::system_topic("%RETRY%order-service", 40, 30));
        growing.dead_letter = Ok(lag::system_topic("%DLQ%order-service", 3, 600));
        check_lag("retry_and_dead_letter", growing);

        let mut history = spread(2_000, 500.0);
        history.retry = Ok(lag::system_topic("%RETRY%order-service", 40, 601));
        history.dead_letter = Ok(lag::system_topic("%DLQ%order-service", 0, 30));
        check_lag("expired_retry_empty_dead_letter", history);
    });
}

#[test]
fn gaps_and_absent_targets() {
    with_observed_at(lag::NOW, || {
        let timeout = || ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5_000 });
        check_lag(
            "unavailable",
            LagSources {
                lag: Err(timeout()),
                route: lag::unavailable(),
                broker: None,
                group: lag::unavailable(),
                topic_config: lag::unavailable(),
                retry: lag::unavailable(),
                dead_letter: lag::unavailable(),
            },
        );

        let mut partial = spread(6_000, 0.0);
        partial.group = Err(timeout());
        partial.retry = lag::unavailable();
        check_lag("partial_timeout", partial);

        let mut denied = spread(2_000, 500.0);
        denied.broker = Some(Err(ToolFailure::Rejected(ToolRejection::PermissionDenied)));
        denied.topic_config = Err(ToolFailure::Rejected(ToolRejection::InvalidArguments { _source: None }));
        check_lag("unauthorized_and_invalid", denied);

        for (case, topic_missing, entity) in [
            ("missing_group", false, NotFoundEntity::ConsumerGroup),
            ("missing_topic", true, NotFoundEntity::Topic),
            ("missing_both", true, NotFoundEntity::ConsumerGroup),
        ] {
            let mut absent = spread(0, 0.0);
            absent.lag = Err(ToolFailure::not_found(entity));
            absent.broker = None;
            if topic_missing {
                absent.route = Err(ToolFailure::not_found(NotFoundEntity::Topic));
            }
            check_lag(case, absent);
        }
    });
}

#[test]
fn policy_and_other_lag_consumers() {
    with_observed_at(lag::NOW, || {
        let args = lag::args();
        let policy = ConsumerLagPolicy::from(&DiagnosisConfig {
            consumer_lag_policy_profile: "custom".to_string(),
            overrides: vec![
                DiagnosisOverride {
                    topic: Some(args.topic.clone()),
                    consumer_group: Some(args.consumer_group.clone()),
                    pop_inflight_threshold: Some(7),
                    ..DiagnosisOverride::default()
                },
                DiagnosisOverride {
                    consumer_group: Some(args.consumer_group.clone()),
                    consume_delay_threshold_ms: Some(60_000),
                    pop_inflight_threshold: Some(6),
                    ..DiagnosisOverride::default()
                },
                DiagnosisOverride {
                    topic: Some(args.topic.clone()),
                    consumer_lag_threshold: Some(50_000),
                    consume_delay_threshold_ms: Some(30_000),
                    pop_inflight_threshold: Some(5),
                    ..DiagnosisOverride::default()
                },
            ],
            ..DiagnosisConfig::default()
        });
        check_report("overrides", evaluate(&args, spread(20_000, 0.0), &policy));

        let progress = group::fixtures::progress(
            vec![
                group::fixtures::queue_of("orders", 0, 2_000),
                group::fixtures::queue_of("orders", 1, 2_000),
                group::fixtures::queue_of("orders", 2, 2_000),
                group::fixtures::queue_of("payments", 0, 500),
            ],
            500.0,
        );
        let mut across_topics = group::fixtures::evidence(progress);
        across_topics.group = Ok(lag::group(&[("broker-a", false)]));
        check_report(
            "consumer_group",
            group::evaluate(&group::fixtures::args(), across_topics, &policy),
        );

        let target = delivery::DeliveryTarget {
            cluster: args.cluster,
            topic: args.topic,
            consumer_group: args.consumer_group,
            message_alias: None,
        };
        let evidence = delivery::MessageDeliveryEvidence {
            route: Ok(lag::route(&[("broker-a", 6)])),
            group: Ok(lag::group(&[("broker-a", true)])),
            lag: Ok(lag::lag_summary(vec![queue_behind("broker-a", 0, 6_000, 600)], 50.0)),
            activity: Ok(lag::system_topic("orders", 500, 5)),
            message: None,
        };
        check_report(
            "message_delivery",
            delivery::evaluate(&target, evidence, &ConsumerLagPolicy::default()),
        );
    });
}
