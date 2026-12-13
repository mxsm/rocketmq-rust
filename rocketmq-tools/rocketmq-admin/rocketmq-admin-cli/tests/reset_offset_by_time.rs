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

//! Real CLI and remoting frames. All listeners are scoped to the child.

use std::cell::RefCell;
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::Command;

async fn serve(listener: &TcpListener, reply: impl FnMut(&RemotingCommand) -> (i32, Value)) {
    // A NameServer may receive an idle connection before the request channel.
    let responder = &RefCell::new(reply);
    let mut sockets = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                assert!(sockets.len() < 4);
                let (mut stream, _) = accepted.unwrap();
                sockets.push(async move {
                    let mut input = BytesMut::new();
                    while stream.read_buf(&mut input).await.unwrap() != 0 {
                        while let Some(command) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                            let (code, body) = responder.borrow_mut()(&command);
                            let mut response = RemotingCommand::create_response_command_with_code(code)
                                .set_opaque(command.opaque())
                                .set_remark("sensitive-remote-detail")
                                .set_body(serde_json::to_vec(&body).unwrap());
                            if command.code() == 29 {
                                response.add_ext_field("offset", "2");
                            }
                            stream.write_all(&EncodedFrame::from_command(response).unwrap().into_bytes()).await.unwrap();
                        }
                    }
                });
            }
            _ = sockets.next(), if !sockets.is_empty() => {}
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Scenario {
    RouteError(i32),
    EmptyRoute,
    ReplicaOnly,
    PartialReplica,
    PartialBlank,
    MissingQueues,
    UnknownQueueOwner,
    DuplicateQueue,
    DuplicateBroker,
    BlankBroker,
    MissingSecondQueue,
    DuplicateMaster,
    TwoMasters,
    ReplicaOfAnotherMaster,
    MappedReplicaOfMaster,
    NoReadQueues,
    Master(i32),
}

fn route(case: Scenario, endpoint: &str, other: &str) -> (i32, Value) {
    let mut brokers = Vec::new();
    let mut queues = Vec::new();
    let mut add = |name: &str, addresses: Value| {
        brokers.push(json!({"cluster":"east","brokerName":name,"brokerAddrs":addresses,"enableActingMaster":false}));
        queues.push(json!({"brokerName":name,"readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0}));
    };
    match case {
        Scenario::RouteError(code) => return (code, json!({})),
        Scenario::EmptyRoute => {}
        Scenario::ReplicaOnly => add("broker-a", json!({"1":endpoint})),
        Scenario::PartialReplica => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"1":other}));
        }
        Scenario::PartialBlank => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"0":" "}));
        }
        Scenario::MissingQueues => {
            add("broker-a", json!({"0":endpoint}));
            queues.clear();
        }
        Scenario::UnknownQueueOwner => {
            add("broker-a", json!({"0":endpoint}));
            queues[0]["brokerName"] = json!("broker-b");
        }
        Scenario::DuplicateQueue => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"0":other}));
            queues[1]["brokerName"] = json!("broker-a");
        }
        Scenario::MissingSecondQueue => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"0":other}));
            queues.pop();
        }
        Scenario::DuplicateBroker => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"0":other}));
            brokers[1]["brokerName"] = json!("broker-a");
        }
        Scenario::BlankBroker => add(" ", json!({"0":endpoint})),
        Scenario::DuplicateMaster => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"0":endpoint}));
        }
        Scenario::TwoMasters => {
            add("broker-a", json!({"0":endpoint}));
            add("broker-b", json!({"0":other}));
            queues.reverse();
        }
        Scenario::ReplicaOfAnotherMaster => {
            add("broker-a", json!({"0":endpoint,"1":other}));
            add("broker-b", json!({"0":other}));
        }
        Scenario::MappedReplicaOfMaster => {
            let alias = endpoint.replace("127.0.0.1:", "[::ffff:127.0.0.1]:");
            add("broker-a", json!({"0":endpoint,"1":alias}));
        }
        Scenario::NoReadQueues => {
            add("broker-a", json!({"0":endpoint}));
            queues[0]["readQueueNums"] = json!(0);
        }
        Scenario::Master(_) => add("broker-a", json!({"0":endpoint,"1":other})),
    }
    (
        0,
        json!({"brokerDatas":brokers,"queueDatas":queues,"filterServerTable":{}}),
    )
}

async fn check(case: Scenario, expected_exit: i32, expected_calls: &[i32]) {
    check_routes(case, Scenario::RouteError(16), expected_exit, expected_calls).await;
}

async fn check_routes(case: Scenario, fallback: Scenario, expected_exit: i32, expected_calls: &[i32]) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    // A new address proves that legacy reset consults the fresh route.
    let replacement = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = broker.local_addr().unwrap().to_string();
    let new_endpoint = replacement.local_addr().unwrap().to_string();
    let calls = RefCell::new(Vec::new());
    let lookup = |cmd: &RemotingCommand| {
        assert_eq!(cmd.code(), 105);
        assert_eq!(cmd.ext_field("topic"), Some("Orders"));
        let mut calls = calls.borrow_mut();
        calls.push(105);
        assert!(calls.len() <= 3);
        if calls.len() == 1 {
            route(case, &endpoint, &new_endpoint)
        } else {
            route(fallback, &new_endpoint, &endpoint)
        }
    };
    let reset = |cmd: &RemotingCommand| {
        assert_eq!(cmd.code(), 222);
        assert_eq!(cmd.ext_field("topic"), Some("Orders"));
        assert_eq!(cmd.ext_field("group"), Some("billing"));
        assert_eq!(cmd.ext_field("isForce"), Some("false"));
        if matches!(case, Scenario::TwoMasters) {
            assert_eq!(&*calls.borrow(), &[105]);
        }
        calls.borrow_mut().push(222);
        let code = match case {
            Scenario::Master(code) => code,
            _ => 0,
        };
        (code, json!({"offsetTable":{}}))
    };
    let replacement_reply = |cmd: &RemotingCommand| {
        if matches!(case, Scenario::TwoMasters) {
            assert_eq!(&*calls.borrow(), &[105, 222]);
            assert_eq!(cmd.code(), 222);
            calls.borrow_mut().push(222);
            return (0, json!({"offsetTable":{}}));
        }
        calls.borrow_mut().push(cmd.code());
        match cmd.code() {
            208 => {
                assert_eq!(cmd.ext_field("consumerGroup"), Some("billing"));
                if let Scenario::Master(16) = fallback {
                    return (16, json!({}));
                }
                let queue = json!({"topic":"Orders","brokerName":"broker-a","queueId":0}).to_string();
                let offsets = json!({"brokerOffset":10,"consumerOffset":4,"pullOffset":4,"lastTimestamp":0});
                (0, json!({"offsetTable":{(queue):offsets},"consumeTps":1.0}))
            }
            29 | 15 => {
                assert_eq!(cmd.ext_field("topic"), Some("Orders"));
                assert_eq!(cmd.ext_field("queueId"), Some("0"));
                if cmd.code() == 15 {
                    assert_eq!(cmd.ext_field("consumerGroup"), Some("billing"));
                    assert_eq!(cmd.ext_field("commitOffset"), Some("2"));
                }
                (0, json!({}))
            }
            other => panic!("unexpected legacy request {other}"),
        }
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
    command
        .kill_on_drop(true)
        .args([
            "offset",
            "resetOffsetByTime",
            "-g",
            "billing",
            "-t",
            "Orders",
            "-s",
            "1708330800000",
            "--yes",
            "-n",
        ])
        .arg(ns.local_addr().unwrap().to_string())
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    let output = tokio::select! {
        result = command.output() => result.unwrap(),
        _ = serve(&ns, lookup) => unreachable!(),
        _ = serve(&broker, reset) => unreachable!(),
        _ = serve(&replacement, replacement_reply) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(calls.into_inner(), expected_calls, "{case:?}, {fallback:?}: {output:?}");
    assert_eq!(
        output.status.code(),
        Some(expected_exit),
        "{case:?}, {fallback:?}: {output:?}"
    );
    let legacy_success = expected_exit == 0 && expected_calls.contains(&208);
    let current_success = expected_exit == 0 && !legacy_success;
    assert_eq!(stdout.contains("Reset Summary"), current_success);
    assert_eq!(stdout.contains("Total Queues: 0"), current_success);
    assert_eq!(stdout.contains("Legacy reset results"), legacy_success);
    assert_eq!(stderr.is_empty(), current_success);
    match expected_exit {
        66 => assert!(stderr.contains("route.topic.not_found")),
        70 => assert!(stderr.contains("route.topic.inconsistent")),
        77 => assert!(stderr.contains("auth.permission.denied")),
        _ => {}
    }
    if legacy_success {
        assert_eq!(stderr.trim(), "A broker returned ConsumerNotOnline (206) during reset.");
        assert!(stdout.contains("broker-a"));
    }
    assert!(!stdout.contains("sensitive-remote-detail") && !stderr.contains("sensitive-remote-detail"));
}

#[tokio::test]
async fn missing_topic_is_not_a_successful_empty_reset() {
    check(Scenario::RouteError(17), 66, &[105]).await;
}

#[tokio::test]
async fn partial_route_is_rejected_before_resetting_the_first_master() {
    check(Scenario::PartialReplica, 70, &[105]).await;
    check(Scenario::PartialBlank, 70, &[105]).await;
}

#[tokio::test]
async fn empty_or_replica_only_route_cannot_receive_a_reset() {
    check(Scenario::EmptyRoute, 70, &[105]).await;
    check(Scenario::ReplicaOnly, 70, &[105]).await;
}

#[tokio::test]
async fn successful_broker_reset_can_have_an_empty_offset_table() {
    check(Scenario::Master(0), 0, &[105, 222]).await;
}

#[tokio::test]
async fn nameserver_206_never_invokes_legacy_reset() {
    check(Scenario::RouteError(206), 70, &[105]).await;
}

#[tokio::test]
async fn only_broker_206_allows_legacy_before_a_denial() {
    check(Scenario::Master(206), 77, &[105, 222, 105]).await;
    check(Scenario::RouteError(16), 77, &[105]).await;
    check(Scenario::Master(16), 77, &[105, 222]).await;
}

#[tokio::test]
async fn legacy_missing_topic_is_not_success() {
    check_routes(Scenario::Master(206), Scenario::RouteError(17), 66, &[105, 222, 105]).await;
}

#[tokio::test]
async fn legacy_never_reads_or_writes_a_replica() {
    check_routes(Scenario::Master(206), Scenario::ReplicaOnly, 70, &[105, 222, 105]).await;
}

#[tokio::test]
async fn invalid_queue_owners_block_both_reset_paths() {
    for route in [
        Scenario::MissingQueues,
        Scenario::UnknownQueueOwner,
        Scenario::DuplicateQueue,
        Scenario::DuplicateBroker,
        Scenario::BlankBroker,
        Scenario::MissingSecondQueue,
    ] {
        check(route, 70, &[105]).await;
        check_routes(Scenario::Master(206), route, 70, &[105, 222, 105]).await;
    }
}

#[tokio::test]
async fn valid_masters_are_reset_once_each_even_if_queue_order_differs() {
    check(Scenario::TwoMasters, 0, &[105, 222, 222]).await;
}

#[tokio::test]
async fn conflicting_masters_block_the_first_reset() {
    for route in [
        Scenario::DuplicateMaster,
        Scenario::ReplicaOfAnotherMaster,
        Scenario::MappedReplicaOfMaster,
    ] {
        check(route, 70, &[105]).await;
    }
}

#[tokio::test]
async fn legacy_checks_all_brokers_before_dispatch() {
    for route in [
        Scenario::DuplicateMaster,
        Scenario::ReplicaOfAnotherMaster,
        Scenario::MappedReplicaOfMaster,
        Scenario::RouteError(206),
        Scenario::EmptyRoute,
        Scenario::PartialReplica,
        Scenario::PartialBlank,
        Scenario::NoReadQueues,
    ] {
        check_routes(Scenario::Master(206), route, 70, &[105, 222, 105]).await;
    }
}

#[tokio::test]
async fn legacy_uses_the_new_master_and_preserves_denials() {
    check_routes(Scenario::Master(206), Scenario::Master(16), 77, &[105, 222, 105, 208]).await;
    check_routes(
        Scenario::Master(206),
        Scenario::Master(0),
        0,
        &[105, 222, 105, 208, 29, 15],
    )
    .await;
}
