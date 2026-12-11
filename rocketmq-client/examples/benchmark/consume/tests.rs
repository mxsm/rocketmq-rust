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

use std::time::Duration;

use rocketmq_client_rust::ClientResult;
use rocketmq_model::message::{StoredMessage, SystemKey};

use super::delivery::Deliveries;
use super::*;
use crate::{benchmark_report, Operation, Scenario};

fn config(args: &[&str]) -> ClientResult<Config> {
    Config::parse_from(args.iter().map(|arg| (*arg).to_string()))
}

fn stored(tag: &str, sequence: &str, timestamp: i64) -> StoredMessage {
    let mut message = StoredMessage::default();
    message.meta.store_timestamp = timestamp;
    message.properties.set(SystemKey::Tags, tag).unwrap();
    message.properties.set(SEQUENCE, sequence).unwrap();
    message
}

#[test]
fn parses_all_scenarios_and_preserves_legacy_report_contract() {
    for (id, batch, stride) in [
        ("push-c1", 1, 1),
        ("push-c32", 32, 1),
        ("push-io10", 1, 1),
        ("push-orderly", 1, 1),
        ("pop-c1", 1, 1),
        ("push-tag10", 1, 10),
    ] {
        let config = config(&["--scenario", id]).unwrap();
        let Scenario::Push(scenario) = config.scenario else {
            panic!("expected a consume scenario")
        };
        assert_eq!(scenario.as_str(), id);
        assert_eq!(scenario.listener_batch_size(), batch);
        assert_eq!(config.workload_batch_size(), batch as usize);
        assert_eq!(scenario.stride(), stride);
        let tags = Tags::new("run");
        assert_eq!(
            scenario.subscription(&tags),
            if id == "push-tag10" { "Bench-run" } else { "*" }
        );
        assert_eq!(config.consume.mode, ConsumeMode::CatchUp);
        assert_eq!(config.consume.role, ConsumeRole::All);
        assert_eq!(config.operation(), Operation::Consume);
    }
    let legacy = config(&["--scenario", "async"]).unwrap();
    let report = serde_json::to_value(benchmark_report(
        &legacy,
        &Stats::default(),
        Duration::ZERO,
        Phases::default(),
    ))
    .unwrap();
    assert!(report.get("consume_mode").is_none());
    assert!(report.get("consume_role").is_none());
    assert!(report["result"].get("consumed_count").is_none());
}

#[test]
fn parses_separate_process_roles_and_rejects_invalid_arguments() {
    let options = config(&[
        "--consume-mode",
        "follow",
        "--consume-role",
        "producer",
        "--consumer-group",
        "group",
        "--follow-rate",
        "37",
        "--scenario",
        "pop-c1",
        "--batch-size",
        "7",
    ])
    .unwrap();
    assert_eq!(options.operation(), Operation::Send);
    assert_eq!(options.workload_batch_size(), 7);
    assert_eq!(options.consume.role, ConsumeRole::Producer);
    assert_eq!(options.consume.mode, ConsumeMode::Follow);
    assert_eq!(options.consume.group.as_deref(), Some("group"));
    assert_eq!(options.consume.follow_rate, 37);
    for (flag, value) in [
        ("--consume-role", "reader"),
        ("--consume-mode", "push"),
        ("--follow-rate", "0"),
        ("--consumer-group", ""),
    ] {
        assert!(config(&["--scenario", "push-c1", flag, value]).is_err());
    }
    assert!(config(&["--scenario", "lite-pull", "--consume-mode", "follow"]).is_err());
}

#[test]
fn matched_sequences_report_unique_deliveries_duplicates_and_first_arrival_latency() {
    let config = config(&[
        "--scenario",
        "push-tag10",
        "--message-count",
        "21",
        "--run-id",
        "run",
        "--consume-role",
        "consumer",
    ])
    .unwrap();
    let deliveries = Deliveries::new(21, ConsumeScenario::Tag10, Tags::new("run")).unwrap();
    let probe = stored("Bench-run", READY, 90);
    let unrelated = stored("Bench-other", "1", 90);
    let first = stored("Bench-run", "0", 100);
    let second = stored("Bench-run", "10", 100);
    let third = stored("Bench-run", "20", 100);
    deliveries.observe(&[&probe, &unrelated], 90);
    deliveries.observe(&[&first], 100);
    deliveries.observe(&[&first, &second], 102);
    deliveries.observe(&[&third], 104);
    let (stats, _, phases) = deliveries.report(Some(25)).unwrap();
    let report = serde_json::to_value(benchmark_report(&config, &stats, Duration::from_secs(1), phases)).unwrap();
    assert_eq!(report["consume_mode"], "catch-up");
    assert_eq!(report["consume_role"], "consumer");
    assert_eq!(report["workload"]["batch_size"], 1);
    assert_eq!(report["phases"]["seed_started_epoch_ms"], 25);
    let result = &report["result"];
    assert_eq!(result["success_count"], 3);
    assert_eq!(result["consumed_count"], 4);
    assert_eq!(result["duplicate_count"], 1);
    assert_eq!(result["unfinished_count"], 0);
    assert_eq!(result["throughput_messages_per_second"], 3.0);
    assert_eq!(result["store_to_consume_latency_us"]["samples"], 3);
    assert_eq!(result["store_to_consume_latency_us"]["p50"], 2_000);
    assert_eq!(result["store_to_consume_latency_us"]["p99"], 4_000);
}

#[tokio::test(start_paused = true)]
async fn unfinished_report_counts_only_expected_tag_hits() {
    let deliveries = Deliveries::new(23, ConsumeScenario::Tag10, Tags::new("run")).unwrap();
    deliveries.observe(&[&stored("Bench-run", "10", 90)], 95);
    deliveries.wait_for_completion(Duration::from_secs(3)).await.unwrap();
    let (stats, _, _) = deliveries.report(None).unwrap();
    assert_eq!(stats.success_count, 1);
    assert_eq!(stats.unfinished_count, 2);
}

#[test]
fn rejects_unfiltered_out_of_range_and_uncomparable_deliveries() {
    for (tag, sequence, timestamp) in [
        ("Miss-run", "1", 90),
        ("Bench-run", "1", 90),
        ("Bench-run", "30", 90),
        ("Bench-run", "broken", 90),
        ("Bench-run", "0", 0),
        ("Bench-run", "0", 101),
    ] {
        let deliveries = Deliveries::new(21, ConsumeScenario::Tag10, Tags::new("run")).unwrap();
        deliveries.observe(&[&stored(tag, sequence, timestamp)], 100);
        assert!(deliveries.check_error().is_err(), "{tag} {sequence} {timestamp}");
    }
}

#[test]
fn first_invalid_callback_requests_retry_and_fails_the_run() {
    use rocketmq_client_rust::{
        ConsumeConcurrentlyContext, ConsumeConcurrentlyStatus, ConsumeOrderlyContext, ConsumeOrderlyStatus,
        MessageListenerConcurrently, MessageListenerOrderly,
    };

    let message = stored("Bench-run", "0", 0);
    let concurrent = delivery::Listener(Arc::new(
        Deliveries::new(1, ConsumeScenario::Concurrent, Tags::new("run")).unwrap(),
    ));
    let context = ConsumeConcurrentlyContext::new(Default::default());
    assert_eq!(
        MessageListenerConcurrently::consume_message(&concurrent, &[&message], &context).unwrap(),
        ConsumeConcurrentlyStatus::ReconsumeLater
    );
    assert!(concurrent.0.check_error().is_err());

    let orderly = delivery::Listener(Arc::new(
        Deliveries::new(1, ConsumeScenario::Orderly, Tags::new("run")).unwrap(),
    ));
    let mut context = ConsumeOrderlyContext::new(Default::default());
    assert_eq!(
        MessageListenerOrderly::consume_message(&orderly, &[&message], &mut context).unwrap(),
        ConsumeOrderlyStatus::SuspendCurrentQueueAMoment
    );
    assert!(orderly.0.check_error().is_err());
}

#[test]
fn wildcard_subscription_counts_only_the_current_runs_messages() {
    let deliveries = Deliveries::new(1, ConsumeScenario::Concurrent, Tags::new("run")).unwrap();
    deliveries.observe(&[&stored("Bench-earlier", "0", 1), &stored("Miss-earlier", "1", 2)], 98);
    deliveries.observe(&[&stored("Bench-run", "0", 98)], 100);
    let (stats, _, _) = deliveries.report(None).unwrap();
    assert_eq!(stats.success_count, 1);
    assert_eq!(stats.duplicate_count, Some(0));
    assert_eq!(stats.latency_us, [2_000]);
}

#[test]
fn pop_probes_and_data_require_a_broker_receipt() {
    for sequence in [READY, "0"] {
        let deliveries = Deliveries::new(1, ConsumeScenario::Pop, Tags::new("run")).unwrap();
        deliveries.observe(&[&stored("Bench-run", sequence, 100)], 100);
        assert!(deliveries.check_error().is_err());
    }
    let deliveries = Deliveries::new(1, ConsumeScenario::Pop, Tags::new("run")).unwrap();
    let mut message = stored("Bench-run", "0", 100);
    message.properties.set(SystemKey::PopCk, "receipt").unwrap();
    deliveries.observe(&[&message], 101);
    assert_eq!(deliveries.report(None).unwrap().0.success_count, 1);
}
