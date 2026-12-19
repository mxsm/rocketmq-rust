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

//! Complete MCP delivery reports captured before moving the rules.
//! All message times and source summaries use the same fixed clock.

use rocketmq_admin_core::core::diagnosis::{ConsumerLagPolicy, DiagnosisOverride};

use super::evaluate;
use super::tests::{diagnose, evidence, message, metadata, offsets, target};
use super::{MessageDeliveryEvidence, MessageObservation, MessagePosition};
use crate::model::contract::{observed_at_from_millis, with_observed_at};
use crate::model::diagnosis::DiagnosisReport;
use crate::service::diagnosis_collector::fixtures as lag;
use crate::tools::executor::{NotFoundEntity, ToolFailure, ToolRejection};

fn check_report(case: &str, report: DiagnosisReport) {
    let actual = serde_json::to_string(&report).unwrap();
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/message_delivery")
        .join(format!("{case}.json"));
    let expected = std::fs::read_to_string(&path).unwrap_or_else(|error| panic!("{}: {error}", path.display()));
    assert_eq!(actual, expected, "MCP diagnosis changed for {case}");
}

fn check(case: &str, adjust: impl FnOnce(&mut MessageDeliveryEvidence)) {
    with_observed_at(lag::NOW, || {
        let mut sources = evidence();
        adjust(&mut sources);
        check_report(case, diagnose(sources));
    });
}

fn stored_on(topic: &str, attempts: i32) -> MessageObservation {
    let mut data = metadata(topic);
    data.reconsume_times = attempts;
    MessageObservation::observe(data, "orders", None, lag::now_millis())
}

#[test]
fn permissions_and_consumers() {
    check("healthy", |_| {});
    for (case, a, b) in [
        ("write_denied", 4, 4),
        ("read_denied", 2, 2),
        ("write_partially_denied", 6, 4),
        ("read_partially_denied", 2, 6),
        ("mixed_permissions", 4, 2),
    ] {
        check(case, |e| e.route = Ok(lag::route(&[("broker-a", a), ("broker-b", b)])));
    }
    check("capped_denied_names", |e| {
        let names = (0..12).map(|i| format!("broker-{i:02}")).collect::<Vec<_>>();
        let rows = names.iter().map(|name| (name.as_str(), 0)).collect::<Vec<_>>();
        e.route = Ok(lag::route(&rows));
    });
    check("offline", |e| {
        e.group = Ok(lag::group(&[("broker-a", false), ("broker-b", false)]))
    });
    check("partially_offline", |e| {
        e.group = Ok(lag::group(&[("broker-a", true), ("broker-b", false)]))
    });
    check("partial_connections", |e| {
        let mut group = lag::group(&[("broker-a", false)]);
        group.connections_complete = false;
        e.group = Ok(group);
    });
    for (case, all) in [("disabled", true), ("partially_disabled", false)] {
        check(case, |e| {
            e.group = Ok(lag::group_with(&[("broker-a", true), ("broker-b", true)], |row| {
                row.consume_enable = Some(!all && row.broker_name == "broker-a");
            }));
        });
    }
    check("no_progress", |e| e.lag = Ok(lag::lag_summary(Vec::new(), 0.0)));
    check("empty_topic", |e| e.activity = Ok(lag::system_topic("orders", 0, 5)));
}

#[test]
fn backlog_and_priority() {
    for (case, count) in [
        ("lag_at_limit", 1_000),
        ("lag_over_limit", 1_001),
        ("lag_high", 10_000),
        ("lag_critical", 20_000),
    ] {
        check(case, |e| {
            e.lag = Ok(lag::lag_summary(vec![lag::queue("broker-a", 0, count)], 50.0))
        });
    }
    for (case, seconds) in [("delay_below_limit", 299), ("delay_at_limit", 300)] {
        check(case, |e| {
            e.lag = Ok(lag::lag_summary(
                vec![lag::queue_behind("broker-a", 0, 12_000, seconds)],
                400.0,
            ));
        });
    }
    check("stopped_with_young_backlog", |e| {
        e.route = Ok(lag::route(&[("broker-a", 2), ("broker-b", 2)]));
        e.lag = Ok(lag::lag_summary(
            vec![lag::queue_behind("broker-a", 0, 12_000, 30)],
            400.0,
        ));
    });
    check("ordered_findings", |e| {
        e.route = Ok(lag::route(&[("broker-a", 0), ("broker-b", 0)]));
        e.group = Ok(lag::group_with(&[("broker-a", false), ("broker-b", false)], |row| {
            row.consume_enable = Some(false);
        }));
        e.lag = Ok(lag::lag_summary(Vec::new(), 0.0));
        e.activity = Ok(lag::system_topic("orders", 0, 5));
        e.message = Some(Ok(message(MessagePosition::Undetermined)));
    });
    with_observed_at(lag::NOW, || {
        let mut sources = evidence();
        let waiting = message(MessagePosition::Waiting);
        let target = target(Some(&waiting.message_alias));
        sources.message = Some(Ok(waiting));
        let mut policy = ConsumerLagPolicy::default();
        policy.overrides.push(DiagnosisOverride {
            topic: Some(target.topic.clone()),
            consumer_group: Some(target.consumer_group.clone()),
            consumer_lag_threshold: Some(29),
            consume_delay_threshold_ms: Some(60_000),
            ..DiagnosisOverride::default()
        });
        check_report("policy_override", evaluate(&target, sources, &policy));
    });
}

#[test]
fn message_positions_and_clock() {
    // The message is at offset 42. Queue ends are exclusive and consumer offsets name the next read.
    for (case, a, b, end) in [
        ("delivered", 43, 42, 42),
        ("waiting", 42, 7, 100),
        ("ambiguous_position", 43, 42, 100),
    ] {
        check(case, |e| {
            let queues = vec![offsets("broker-a", 0, 100, a), offsets("broker-b", 0, end, b)];
            e.message = Some(Ok(MessageObservation::observe(
                metadata("orders"),
                "orders",
                Some(&queues),
                lag::now_millis(),
            )));
            e.lag = Ok(lag::lag_summary(queues, 50.0));
        });
    }
    check("incomplete_offsets", |e| {
        e.message = Some(Ok(stored_on("orders", 0)));
        e.lag = lag::unavailable();
    });
    check("no_matching_queue", |e| {
        let queues = vec![offsets("broker-a", 1, 100, 90)];
        e.message = Some(Ok(MessageObservation::observe(
            metadata("orders"),
            "orders",
            Some(&queues),
            lag::now_millis(),
        )));
        e.lag = Ok(lag::lag_summary(queues, 50.0));
    });
    let now = lag::now_millis();
    for (case, stored) in [
        ("waiting_below_limit", Some(now - 299_999)),
        ("waiting_at_limit", Some(now - 300_000)),
        ("waiting_without_time", None),
        ("waiting_epoch", Some(0)),
        ("waiting_future_clock", Some(now + 1_000)),
    ] {
        check(case, |e| {
            let mut data = metadata("orders");
            data.stored_at = stored.and_then(observed_at_from_millis);
            let queues = vec![offsets("broker-a", 0, 100, 42)];
            e.message = Some(Ok(MessageObservation::observe(data, "orders", Some(&queues), now)));
            e.lag = Ok(lag::lag_summary(queues, 50.0));
        });
    }
}

#[test]
fn message_lookups_and_redelivery() {
    for (case, topic, attempts) in [
        ("retry_without_attempts", "%RETRY%order-service", 0),
        ("retry_once", "%RETRY%order-service", 1),
        ("retry_many", "%RETRY%order-service", 3),
        ("dead_lettered", "%DLQ%order-service", 16),
        ("other_group_retry", "%RETRY%billing", 1),
        ("other_topic", "payments", 0),
    ] {
        check(case, |e| e.message = Some(Ok(stored_on(topic, attempts))));
    }
    check("message_not_found", |e| {
        e.message = Some(Err(ToolFailure::not_found(NotFoundEntity::Message)))
    });
    check("message_unavailable", |e| e.message = Some(lag::unavailable()));
    check("message_broker_not_found", |e| {
        e.message = Some(Err(ToolFailure::not_found(NotFoundEntity::Broker)))
    });
}

#[test]
fn absent_targets_and_partial_reads() {
    check("topic_not_found", |e| {
        e.route = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        e.lag = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        e.activity = Err(ToolFailure::not_found(NotFoundEntity::Topic));
    });
    check("group_not_found", |e| {
        e.group = Err(ToolFailure::not_found(NotFoundEntity::ConsumerGroup));
        e.lag = Err(ToolFailure::not_found(NotFoundEntity::ConsumerGroup));
    });
    check("group_not_found_with_blocked_writes", |e| {
        e.route = Ok(lag::route(&[("broker-a", 4)]));
        e.group = Err(ToolFailure::not_found(NotFoundEntity::ConsumerGroup));
        e.lag = lag::unavailable();
    });
    check("both_targets_not_found", |e| {
        e.route = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        e.group = Err(ToolFailure::not_found(NotFoundEntity::ConsumerGroup));
        e.lag = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        e.activity = Err(ToolFailure::not_found(NotFoundEntity::Topic));
        e.message = Some(Ok(stored_on("payments", 0)));
    });
    check("supporting_objects_not_found", |e| {
        e.lag = Err(ToolFailure::not_found(NotFoundEntity::ConsumerGroup));
        e.activity = Err(ToolFailure::not_found(NotFoundEntity::Topic));
    });
    check("route_unavailable", |e| e.route = lag::unavailable());
    check("route_unavailable_with_offline_group", |e| {
        e.route = lag::unavailable();
        e.group = Ok(lag::group(&[("broker-a", false)]));
    });
    check("group_unavailable", |e| e.group = lag::unavailable());
    check("consuming_side_unavailable", |e| {
        e.group = lag::unavailable();
        e.lag = lag::unavailable();
    });
    check("lag_timeout_and_activity_unavailable", |e| {
        e.lag = Err(ToolFailure::Rejected(ToolRejection::TimedOut { timeout_ms: 5_000 }));
        e.activity = lag::unavailable();
    });
    check("all_unavailable", |e| {
        e.route = lag::unavailable();
        e.group = lag::unavailable();
        e.lag = lag::unavailable();
        e.activity = lag::unavailable();
        e.message = Some(lag::unavailable());
    });
}
