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

use rocketmq_admin_core::core::broker_lag::{BrokerLagQueryAdmin, QueryBrokerLagRequest};
use rocketmq_admin_core::core::consumer::ConsumerQueryAdmin;
use serde_json::{Value, json};
use tokio::time::{Instant, sleep};

use super::Recording;
use crate::next::diagnosis::loopback::with_group;
use crate::next::verbs::record::round::{capture, drive, validate};

#[tokio::test]
async fn forwarding_keeps_typed_answers_errors_and_broker_charges() {
    with_group(async |session, scope| {
        let inventory = session.cluster_consumer_inventory("East").await.unwrap();
        let invalid = session.cluster_consumer_inventory("invalid cluster").await.unwrap_err();
        let request =
            QueryBrokerLagRequest::try_new(scope.masters.clone(), inventory.groups.clone(), Duration::from_secs(2))
                .unwrap();
        let mut budget = 10;
        let original = session.query_broker_lag(&request, &mut budget).await.unwrap();

        let mut recording = Recording::new(session);
        assert_eq!(recording.cluster_consumer_inventory("East").await.unwrap(), inventory);
        let err = recording
            .cluster_consumer_inventory("invalid cluster")
            .await
            .unwrap_err();
        assert_eq!(err.code(), invalid.code());
        assert_eq!(err.failure(), invalid.failure());
        let mut remaining = 10;
        assert_eq!(
            recording.query_broker_lag(&request, &mut remaining).await.unwrap(),
            original
        );
        assert_eq!(remaining, budget);
        assert!(remaining < 10);
        let mut short = 1;
        let rejected = recording.query_broker_lag(&request, &mut short).await.unwrap_err();
        assert_eq!(short, 1);
        let calls = serde_json::to_value(recording.finish().unwrap()).unwrap();
        assert_eq!(calls.as_array().unwrap().len(), 4);
        assert_eq!(calls[0]["q"], "cluster_consumer_inventory");
        assert_eq!(calls[0]["req"], json!({"cluster":"East"}));
        assert_eq!(calls[0]["ok"]["groups"], json!(inventory.groups));
        assert!(calls[0].get("err").is_none());
        assert!(calls[0]["t"].as_i64().unwrap() > 0);
        assert!(calls[0]["ms"].is_u64());
        assert!(calls[1].get("ok").is_none());
        assert!(!calls[1]["err"].to_string().contains("invalid cluster"));
        assert_eq!(calls[1]["err"], invalid.code().as_str());
        assert_eq!(calls[2]["q"], "query_broker_lag");
        assert_eq!(calls[2]["req"]["brokers"], json!(scope.masters));
        assert_eq!(calls[2]["cost"], 10 - budget);
        assert_eq!(calls[2]["ok"], json!(original));
        assert_eq!(calls[3]["err"], rejected.code().as_str());
        assert_eq!(calls[3]["cost"], 0);
    })
    .await;
}

#[tokio::test]
async fn a_group_round_includes_both_growth_samples_and_separates_diagnosis() {
    with_group(async |session, scope| {
        let target = "group/order-service".parse().unwrap();
        let calls = capture(session, scope, &[target], None).await.unwrap();
        let rows = serde_json::to_value(calls).unwrap();
        let rows = rows.as_array().unwrap();
        let count = |verb: &str, method: &str| rows.iter().filter(|r| r["verb"] == verb && r["q"] == method).count();
        assert_eq!(count("get", "get_all_subscription_group"), 1);
        assert_eq!(count("ls", "get_all_subscription_group"), 1);
        for (kind, method) in [
            ("groups", "get_all_subscription_group"),
            ("queues", "cluster_consumer_inventory"),
            ("clients", "cluster_consumer_inventory"),
        ] {
            assert!(
                rows.iter()
                    .any(|r| r["verb"] == "ls" && r["kind"] == kind && r["q"] == method)
            );
        }
        assert_eq!(count("ls", "query_broker_lag"), 1);
        assert_eq!(count("ls", "query_pinned_consumer_progress"), 2);
        let samples: Vec<_> = rows
            .iter()
            .filter(|r| r["verb"] == "ls" && r["q"] == "query_pinned_consumer_progress")
            .map(|r| {
                r["ok"]["data"]["queues"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|q| q["topic"] == "OrderCreated" && q["broker_name"] == "broker-b" && q["queue_id"] == 0)
                    .unwrap()["lag"]
                    .as_u64()
                    .unwrap()
            })
            .collect();
        assert_eq!(samples, [5500, 5501]);
        assert!(count("refs", "query_consumer_connections_pinned") > 0);
        assert!(count("why", "query_pinned_consumer_progress") > 0);
        assert!(rows.iter().all(|r| r.get("ok").is_some() ^ r.get("err").is_some()));
        assert!(rows.iter().all(|r| r["req"].is_object() && r["q"] != Value::Null));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn slow_round_records_two_skipped_ticks_and_never_catches_up() {
    let start = Instant::now();
    let mut frames = Vec::new();
    let mut rounds = 0;
    drive(
        Duration::from_secs(1),
        sleep(Duration::from_millis(4100)),
        async || {
            let began = start.elapsed();
            rounds += 1;
            if rounds == 1 {
                sleep(Duration::from_millis(2500)).await;
            }
            Ok(began)
        },
        async |began, skipped| {
            frames.push((began.as_secs(), skipped));
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(frames, [(0, 2), (3, 0), (4, 0)]);
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_round_is_not_emitted() {
    let mut writes = 0;
    drive(
        Duration::from_secs(1),
        sleep(Duration::from_secs(2)),
        async || {
            sleep(Duration::from_secs(5)).await;
            Ok(())
        },
        async |(), _| {
            writes += 1;
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(writes, 0);
}

#[tokio::test(start_paused = true)]
async fn slow_output_is_accounted_for_without_bursting_and_zero_interval_is_invalid() {
    let start = Instant::now();
    let mut frames = Vec::new();
    drive(
        Duration::from_secs(1),
        sleep(Duration::from_millis(3100)),
        async || Ok(start.elapsed().as_secs()),
        async |time, skipped| {
            frames.push((time, skipped));
            if time == 0 {
                sleep(Duration::from_millis(2100)).await;
            }
            Ok(())
        },
    )
    .await
    .unwrap();
    assert_eq!(frames, [(0, 0), (3, 2)]);
    assert!(
        drive(
            Duration::ZERO,
            std::future::ready(()),
            async || Ok(()),
            async |(), _| Ok(())
        )
        .await
        .is_err()
    );
}

#[tokio::test]
async fn budget_exhaustion_rejects_the_round_instead_of_presenting_a_complete_sample() {
    with_group(async |session, scope| {
        scope.remaining = 1;
        let target = "group/order-service".parse().unwrap();
        assert!(matches!(
            capture(session, scope, &[target], None).await,
            Err(crate::next::reads::Error::Budget)
        ));
        assert_eq!(scope.remaining, 1);
    })
    .await;
}

#[test]
fn validate_the_whole_target_set_and_choose_one_context_before_recording() {
    let local = "group/orders".parse().unwrap();
    let east: crate::next::Address = "east:topic/orders".parse().unwrap();
    let west = "west:group/sales".parse().unwrap();
    assert!(validate(&[], None).is_err());
    assert!(validate(&[east.clone(), west], None).is_err());
    assert!(validate(&[east.clone(), "op/abcd".parse().unwrap()], None).is_err());
    assert!(validate(std::slice::from_ref(&east), Some("orders")).is_err());
    let messages = [east.clone(), "msg/Orders@a:0#42".parse().unwrap()];
    assert!(validate(&messages, Some("group/orders")).is_err());
    assert_eq!(validate(&messages, Some("orders")).unwrap(), &east);
    assert_eq!(validate(&[local, east.clone()], None).unwrap(), &east);
}
