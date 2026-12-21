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
use rocketmq_admin_core::core::message::MessageMetadataQueryAdmin;
use rocketmq_admin_core::core::queue::QueueRef;
use serde_json::{Value, json};

use super::*;
use crate::next::recording::privacy::scrub;

const AT: i64 = 100_000;

fn header() -> Header {
    Header {
        format: "v1".into(),
        cli_version: "1.2.0".into(),
        cluster: "East".into(),
        environment: None,
        interval_ms: 10_000,
        targets: vec!["group/orders".into(), "group/stock".into()],
        message_group: None,
        masters: [("a".into(), "127.0.0.1:10911".into())].into(),
    }
}

fn inventory(t: i64, name: &str) -> Value {
    json!({"q":"cluster_consumer_inventory","req":{"cluster":"East"},"t":t,"ms":4,
        "target":0,"verb":"ls","kind":"groups","ok":{"groups":[name],"topics":[]}})
}

fn frame(t: i64, calls: Vec<Value>) -> Sample {
    Sample {
        t,
        rpc_calls: calls.len(),
        skipped: 0,
        calls,
    }
}

#[tokio::test]
async fn a_changed_inventory_is_recorded_without_contacting_another_master() {
    use crate::next::verbs::record::round;

    let mut identity = header();
    identity.targets = vec!["broker/a".into()];
    identity.masters.insert("b".into(), "127.0.0.1:10912".into());
    let targets = ["broker/a".parse().unwrap()];
    let mut reads = RecordedReads::new(identity, AT);
    let inventory = |t, a: Value| {
        json!({
            "q":"query_health_inventory","req":{"cluster":"East"},"t":t,"ms":1,"target":0,"verb":"why",
            "ok":[
                {"broker_name":"a", "broker_addrs":a},
                {"broker_name":"b", "broker_addrs":{"0":"127.0.0.1:10912"}}
            ]
        })
    };
    // The selected Broker loses its master, gets another one, then recovers
    // with another replica. Each round is kept, whatever it could not read.
    for (t, a, expected) in [
        (
            AT - 4,
            json!({"0":"127.0.0.1:10911","1":"127.0.0.1:10913"}),
            vec!["127.0.0.1:10911", "127.0.0.1:10913"],
        ),
        (AT - 3, json!({"1":"127.0.0.1:10913"}), vec!["127.0.0.1:10913"]),
        (
            AT - 2,
            json!({"0":"127.0.0.1:20911","1":"127.0.0.1:10913"}),
            vec!["127.0.0.1:10913"],
        ),
        (
            AT - 1,
            json!({"0":"127.0.0.1:10911","1":"127.0.0.1:20913"}),
            vec!["127.0.0.1:10911", "127.0.0.1:20913"],
        ),
    ] {
        reads.include(frame(t, vec![inventory(t, a)])).unwrap();
        let mut scope = reads.scope(100).unwrap();
        let calls = round::capture(&mut reads, &mut scope, &targets, None).await.unwrap();
        let calls = serde_json::to_value(calls).unwrap();
        let asked: Vec<_> = calls
            .as_array()
            .unwrap()
            .iter()
            .filter(|call| call["q"] == "query_health_runtime")
            .map(|call| call["req"]["instance"]["broker_addr"].as_str().unwrap())
            .collect();
        assert_eq!(asked, expected, "{t}");
    }
}

#[tokio::test]
async fn a_cluster_replay_reports_a_lost_master_and_never_hides_a_lost_broker() {
    use crate::next::reads::HealthInventory;
    use crate::next::verbs::why::Request;

    let mut identity = header();
    identity.targets = vec!["cluster/East".into()];
    identity.masters.insert("b".into(), "127.0.0.1:10912".into());
    let observe = |brokers: Value, registered: bool| {
        let mut identity = identity.clone();
        identity.environment = registered.then(|| "east".into());
        let mut reads = RecordedReads::new(identity, AT);
        let call = json!({
            "q":"query_health_inventory","req":{"cluster":"East"},"t":AT,"ms":1,"target":0,"verb":"why","ok":brokers
        });
        reads.include(frame(AT, vec![call])).unwrap();
        async move {
            let mut scope = reads.scope(100).unwrap();
            assert_eq!(matches!(scope.health, HealthInventory::Registered), registered);
            let address = "cluster/East".parse().unwrap();
            let request = Request::new(&address, None, None, true, false).unwrap();
            request.run(&mut reads, &mut scope).await
        }
    };
    let lost_master = json!([
        {"broker_name":"a", "broker_addrs":{"1":"127.0.0.1:10913"}},
        {"broker_name":"b", "broker_addrs":{"0":"127.0.0.1:10912"}}
    ]);
    let report = observe(lost_master.clone(), false).await.unwrap();
    let data = serde_json::to_value(report.diagnosis.unwrap()).unwrap();
    assert_eq!(data["causes"][0]["rule"], "master_missing");
    // A named context keeps its stricter contract.
    assert!(matches!(observe(lost_master, true).await, Err(Error::InventoryChanged)));
    let lost_broker = json!([{"broker_name":"b", "broker_addrs":{"0":"127.0.0.1:10912"}}]);
    assert!(matches!(
        observe(lost_broker, false).await,
        Err(Error::InventoryChanged)
    ));
}

#[test]
fn delivery_needs_the_recorded_group_and_never_borrows_another_observation() {
    let mut id = header();
    id.targets = vec!["msg/Orders@a:0#41".into(), "msg/Orders@a:0#42".into()];
    let call = |t, target, verb, q| {
        json!({
            "target":target,"verb":verb,"q":q,"req":{},"ok":{},"t":t,"ms":1
        })
    };
    let mut legacy = RecordedReads::new(id.clone(), AT);
    legacy.include(frame(AT, vec![call(AT, 0, "get", "metadata")])).unwrap();
    assert_eq!(legacy.select_delivery(Some(0), "orders").unwrap_err().code(), 70);

    id.message_group = Some("orders".into());
    let mut reads = RecordedReads::new(id, AT);
    reads
        .include(frame(AT - 1, vec![call(AT - 1, 0, "why", "progress")]))
        .unwrap();
    // Even equal timestamps cannot make these two frames one observation.
    reads.include(frame(AT, vec![call(AT, 0, "why", "offset")])).unwrap();
    reads
        .include(frame(
            AT,
            vec![
                call(AT, 0, "get", "progress"),
                call(AT, 1, "why", "progress"),
                call(AT, 0, "why", "metadata"),
            ],
        ))
        .unwrap();
    for (target, group) in [(None, "orders"), (Some(0), "other"), (Some(2), "orders")] {
        assert_eq!(reads.select_delivery(target, group).unwrap_err().code(), 70);
    }
    reads.select_delivery(Some(0), "orders").unwrap();
    assert_eq!(reads.scope(10).unwrap().now_millis, AT);
    assert!(reads.lookup("metadata", &json!({})).is_some());
    assert!(reads.lookup("progress", &json!({})).is_none());
    assert!(reads.lookup("offset", &json!({})).is_none());
    reads.select_delivery(Some(1), "orders").unwrap();
    assert!(reads.lookup("progress", &json!({})).is_some());
    assert!(reads.lookup("metadata", &json!({})).is_none());
}

#[tokio::test]
async fn exact_key_and_latest_nonfuture_call_win_regardless_of_scan_order() {
    let mut session = RecordedReads::new(header(), AT);
    let mut other = inventory(AT, "other");
    other["req"]["cluster"] = json!("West");
    session
        .include(frame(
            AT - 5,
            vec![
                inventory(AT + 1, "future"),
                inventory(AT - 2, "current"),
                other,
                inventory(AT - 3, "past"),
            ],
        ))
        .unwrap();
    session
        .include(frame(AT - 50, vec![inventory(AT - 50, "old")]))
        .unwrap();
    assert_eq!(session.scope(10).unwrap().now_millis, AT - 5);
    for (cluster, group) in [("East", "current"), ("West", "other"), ("East", "current")] {
        let reply = session.cluster_consumer_inventory(cluster).await.unwrap();
        assert_eq!(reply.groups, [group.to_owned()].into());
    }
    session.finish(Ok(())).unwrap();
}

#[tokio::test]
async fn older_method_fallback_cannot_establish_a_single_observation_clock() {
    let mut session = RecordedReads::new(header(), AT);
    session
        .include(frame(AT - 10_000, vec![inventory(AT - 10_000, "orders")]))
        .unwrap();
    let mut recent = inventory(AT, "stock");
    recent["req"]["cluster"] = json!("West");
    session.include(frame(AT, vec![recent])).unwrap();
    session.select(Some(0), Verb::Ls(Kind::Groups));
    session.cluster_consumer_inventory("West").await.unwrap();
    assert!(session.single_round());
    session.cluster_consumer_inventory("East").await.unwrap();
    assert!(!session.single_round());
    session.finish(Ok(())).unwrap();
}

#[tokio::test]
async fn interrupted_recordings_never_fall_back_or_disclose_requests() {
    for (age, usable) in [(20_000, true), (20_001, false), (-1, false)] {
        let mut session = RecordedReads::new(header(), AT);
        session
            .include(frame(AT - age, vec![inventory(AT - age, "orders")]))
            .unwrap();
        assert_eq!(session.cluster_consumer_inventory("East").await.is_ok(), usable);
        if !usable {
            let err = session.finish(Ok(())).unwrap_err();
            assert_eq!(err.code(), 70);
            assert_eq!(err.to_string(), "not recorded: cluster_consumer_inventory");
        }
    }
    let mut session = RecordedReads::new(header(), AT);
    session.include(frame(AT, vec![inventory(AT, "stock")])).unwrap();
    for key in ["private-order", "private-order", "private-stock"] {
        assert!(session.cluster_consumer_inventory(key).await.is_err());
    }
    let err = session.finish::<()>(Err(Error::Unavailable("replaced"))).unwrap_err();
    assert_eq!(err.to_string(), "not recorded: cluster_consumer_inventory");
    assert_eq!(err.code(), 70);
}

#[tokio::test]
async fn a_successful_null_is_distinct_from_a_missing_response() {
    let queue = QueueRef {
        topic: "Orders".into(),
        broker_name: "a".into(),
        queue_id: 0,
    };
    let pins = header().masters;
    let mut session = RecordedReads::new(header(), AT);
    let row = json!({"q":"query_queue_message_metadata","req":{"masters":pins,"queue":queue,"offset":42},
        "target":0,"verb":"get","t":AT,"ms":1,"ok":null});
    session.include(frame(AT, vec![row])).unwrap();
    assert!(
        session
            .query_queue_message_metadata(&queue, 42, &pins)
            .await
            .unwrap()
            .is_none()
    );
    session.finish(Ok(())).unwrap();
    assert!(session.query_queue_message_metadata(&queue, 43, &pins).await.is_err());
    assert_eq!(session.finish(Ok(())).unwrap_err().code(), 70);
}

#[tokio::test]
async fn the_latest_error_wins_and_does_not_count_as_a_missing_read() {
    for promoted in [false, true] {
        let mut session = RecordedReads::new(header(), AT);
        let mut failure = inventory(AT, "ignored");
        failure.as_object_mut().unwrap().remove("ok");
        failure["err"] = json!(rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED.code().as_str());
        if promoted {
            failure["promoted"] = json!(true);
        }
        scrub(&mut failure).unwrap();
        session
            .include(frame(AT - 1, vec![inventory(AT - 1, "old"), failure]))
            .unwrap();
        let error = session.cluster_consumer_inventory("East").await.unwrap_err();
        assert_eq!(error.is_session_closed(), !promoted);
        session.finish(Ok(())).unwrap();
    }
}

#[tokio::test]
async fn batched_reads_preserve_cost_even_on_error_and_respect_a_lower_budget() {
    let request =
        QueryBrokerLagRequest::try_new(header().masters, ["orders".to_owned()].into(), Duration::from_secs(5)).unwrap();
    let mut session = RecordedReads::new(header(), AT);
    let mut row = json!({"q":"query_broker_lag","req":lag_arguments(&request).unwrap(),"target":0,
        "verb":"ls","kind":"groups","t":AT,"ms":9,"cost":2,"err":"client.component.unavailable"});
    scrub(&mut row).unwrap();
    session.include(frame(AT, vec![row])).unwrap();
    let mut left = 3;
    let error = session.query_broker_lag(&request, &mut left).await.unwrap_err();
    assert_eq!(error.code().as_str(), "client.component.unavailable");
    assert_eq!(left, 1);
    session.finish(Ok(())).unwrap();
    let error = session.query_broker_lag(&request, &mut left).await.unwrap_err();
    assert_eq!(error.field(), Some("remaining_calls"));
    assert_eq!(left, 1);
    assert!(matches!(session.finish(Ok(())), Err(Error::Budget)));
}

#[tokio::test]
async fn unrelated_targets_do_not_override_a_selected_observation_in_one_round() {
    let mut session = RecordedReads::new(header(), AT);
    let mut stock = inventory(AT, "stock");
    stock["target"] = json!(1);
    session
        .include(frame(AT - 3, vec![inventory(AT - 3, "orders"), stock]))
        .unwrap();
    for (target, expected) in [(0, "orders"), (1, "stock")] {
        session.select(Some(target), Verb::Ls(Kind::Groups));
        let response = session.cluster_consumer_inventory("East").await.unwrap();
        assert!(response.groups.contains(expected));
    }
}

#[tokio::test]
async fn malformed_answers_are_reported_without_serde_or_user_details() {
    let mut row = inventory(AT, "unused");
    row["ok"] = json!("private-marker");
    let mut replay = RecordedReads::new(header(), AT);
    replay.include(frame(AT, vec![row])).unwrap();
    assert!(replay.cluster_consumer_inventory("East").await.is_err());
    let error = replay.finish(Ok(())).unwrap_err();
    assert_eq!(error.code(), 70);
    assert!(!error.to_string().contains("private-marker"));
    assert!(!error.to_string().contains("not recorded"));
}

#[tokio::test]
async fn a_second_growth_read_is_never_taken_from_why_or_an_earlier_round() {
    use consumer_observation::{ConsumerObservationQueryAdmin, QueryConsumerProgressRequest};
    let request = QueryConsumerProgressRequest::try_new("East", "orders", 100).unwrap();
    let pins = header().masters;
    let progress = |time| {
        json!({"q":"query_pinned_consumer_progress","req":{"request":request,"masters":pins},
        "t":time,"ms":1,"verb":"ls","kind":"queues","target":0,"err":"client.component.unavailable"})
    };
    let mut diagnosis = progress(AT);
    diagnosis["verb"] = json!("why");
    diagnosis.as_object_mut().unwrap().remove("kind");
    let mut session = RecordedReads::new(header(), AT);
    session
        .include(frame(AT - 10_000, vec![progress(AT - 10_000), progress(AT - 9_000)]))
        .unwrap();
    session
        .include(frame(AT - 1_000, vec![progress(AT - 1_000), diagnosis]))
        .unwrap();
    session.select_growth(Some(0));
    let error = session
        .query_pinned_consumer_progress(&request, &pins)
        .await
        .unwrap_err();
    assert_eq!(error.code().as_str(), "client.component.unavailable");
    session.finish(Ok(())).unwrap();
    assert!(session.query_pinned_consumer_progress(&request, &pins).await.is_err());
    let missing = session.finish(Ok(())).unwrap_err();
    assert_eq!(missing.to_string(), "not recorded: query_pinned_consumer_progress");
}

#[tokio::test]
async fn a_newer_get_does_not_move_the_clock_of_an_earlier_why() {
    let mut session = RecordedReads::new(header(), AT);
    let why = |t, name| {
        let mut row = inventory(t, name);
        row["verb"] = json!("why");
        row.as_object_mut().unwrap().remove("kind");
        row
    };
    let mut get = why(AT, "newer");
    get["verb"] = json!("get");
    session
        .include(frame(AT - 10_000, vec![why(AT - 9_900, "observed")]))
        .unwrap();
    session.include(frame(AT, vec![get, why(AT + 1, "future")])).unwrap();
    session.select(Some(0), Verb::Why);
    assert_eq!(session.scope(10).unwrap().now_millis, AT - 10_000);
    assert!(
        session
            .cluster_consumer_inventory("East")
            .await
            .unwrap()
            .groups
            .contains("observed")
    );
    session.select(Some(0), Verb::Get);
    assert_eq!(session.scope(10).unwrap().now_millis, AT);
}

#[tokio::test]
async fn an_unfiltered_queue_list_uses_the_last_sample_instead_of_starting_a_growth_pair() {
    use consumer_observation::{ConsumerObservationQueryAdmin, QueryConsumerProgressRequest};
    let request = QueryConsumerProgressRequest::try_new("East", "orders", 100).unwrap();
    let pins = header().masters;
    let row = |time, err| {
        json!({"q":"query_pinned_consumer_progress","req":{"request":request,"masters":pins},
        "t":time,"ms":1,"verb":"ls","kind":"queues","target":0,"err":err})
    };
    let mut session = RecordedReads::new(header(), AT);
    session
        .include(frame(
            AT - 1000,
            vec![
                row(AT - 1000, "client.component.unavailable"),
                row(AT, rocketmq_error::CLIENT_LIFECYCLE_NOT_STARTED.code().as_str()),
            ],
        ))
        .unwrap();
    session.select(Some(0), Verb::Ls(Kind::Queues));
    assert!(
        session
            .query_pinned_consumer_progress(&request, &pins)
            .await
            .unwrap_err()
            .is_session_closed()
    );
    session.finish(Ok(())).unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_single_topic_observation_cannot_supply_both_ends_of_a_rate() {
    use crate::next::filter::Plan;
    use crate::next::verbs::ls;
    use topic_observation::MAX_TOPIC_STATS_ROWS;
    let mut session = RecordedReads::new(header(), AT);
    let inventory = json!({"q":"get_topic_inventory","req":{"request":{"cluster":"East"}},"t":AT,"ms":3,
        "target":0,"verb":"ls","kind":"topics","ok":{"topics":["Orders"]}});
    let stats = json!({"q":"query_topic_stats_pinned","t":AT,"target":0,"ms":4,"verb":"get",
    "req":{"request":{"cluster":"East","topic":"Orders","max_rows":MAX_TOPIC_STATS_ROWS},"masters":header().masters},
    "ok":AdminQueryResult::complete(topic_observation::QueryTopicStatsResult {
        topic:"Orders".into(), queue_count:1, queues:vec![topic_observation::TopicStatsQueueRow {
            broker_name:"a".into(),queue_id:0,min_offset:0,max_offset:10,message_count:10,last_update_timestamp:AT
        }],..Default::default()
    })});
    session.include(frame(AT, vec![inventory, stats])).unwrap();
    let mut plan = Plan::compile(Kind::Topics, Some("rate > 0"), 100).unwrap();
    plan.prepare(Some(1), 100).unwrap();
    session.select(Some(0), Verb::Ls(Kind::Topics));
    let mut scope = session.scope(100).unwrap();
    let before = tokio::time::Instant::now();
    let result = ls::run(&mut session, &mut scope, Kind::Topics, &plan, None).await;
    let error = session.finish(result).err().unwrap();
    assert_eq!(error.code(), 70);
    assert_eq!(error.to_string(), "not recorded: query_topic_stats_pinned");
    assert_eq!(tokio::time::Instant::now(), before);
}
