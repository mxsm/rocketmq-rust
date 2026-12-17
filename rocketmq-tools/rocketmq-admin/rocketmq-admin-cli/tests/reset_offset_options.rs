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

//! Wire checks for scoped offset resets. Out-of-scope listeners must receive no requests.

use std::cell::RefCell;
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::json;
use tokio::net::TcpListener;

#[path = "support/loopback.rs"]
mod loopback;

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[path = "support/confirmation.rs"]
mod confirmation;

const RESET: &[&str] = &["offset", "resetOffsetByTime", "-g", "billing", "-t", "Orders"];

fn queue_stats(queue_id: i32, min: i64, max: i64) -> RemotingCommand {
    let key = queue_key("Orders", queue_id);
    let values = json!({"minOffset":min,"maxOffset":max,"lastUpdateTimestamp":0});
    let table = json!({"offsetTable":{(key):values},"topicPutTps":0.0});
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&table).unwrap())
}

enum QueueReply {
    Applied,
    Denied(i32),
    MissingBody,
    Unexpected(serde_json::Value),
}

fn queue_key(topic: &str, queue: i32) -> String {
    json!({"topic":topic,"brokerName":"a","queueId":queue}).to_string()
}

async fn reset_queue(options: &[&str], expected_offset: &str, expected_codes: &[i32], response: QueueReply) {
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let nameserver = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = broker.local_addr().unwrap().to_string();
    let mut cli = loopback::command(RESET, &nameserver.local_addr().unwrap().to_string());
    cli.args(["-b", &address, "-q", "3", "-y"]).args(options);
    let calls = RefCell::new(Vec::new());
    let respond = |cmd: RemotingCommand| {
        calls.borrow_mut().push(cmd.code());
        if matches!(response, QueueReply::Denied(code) if code == cmd.code()) {
            return RemotingCommand::create_response_command_with_code(16);
        }
        let mut reply = RemotingCommand::create_success_response_command();
        if cmd.code() == 26 {
            return reply.set_body("useServerSideResetOffset:true\nother=sensitive-config-detail");
        }
        assert_eq!(cmd.ext_field("topic"), Some("Orders"));
        if cmd.code() == 202 {
            // An empty queue is a valid target for an explicit zero offset.
            return queue_stats(3, 0, if expected_offset == "0" { 0 } else { 42 });
        }
        assert_eq!(cmd.ext_field("queueId"), Some("3"));
        // An explicit physical queue must bypass static topic remapping.
        assert_eq!(cmd.ext_field("lo"), Some("false"), "RPC {}", cmd.code());
        match cmd.code() {
            29 => {
                assert_eq!(cmd.ext_field("timestamp"), Some("1234"));
                reply.add_ext_field("offset", "8");
            }
            15 => {
                assert_eq!(cmd.ext_field("consumerGroup"), Some("billing"));
                assert_eq!(cmd.ext_field("commitOffset"), Some(expected_offset));
            }
            222 => {
                assert_eq!(cmd.ext_field("group"), Some("billing"));
                assert_eq!(cmd.ext_field("timestamp"), Some("0"));
                assert_eq!(cmd.ext_field("offset"), Some(expected_offset));
                assert_eq!(cmd.ext_field("isForce"), Some("false"));
                let table = match &response {
                    QueueReply::MissingBody => return reply,
                    QueueReply::Unexpected(table) => table.clone(),
                    _ => json!({(queue_key("Orders", 3)):expected_offset.parse::<i64>().unwrap()}),
                };
                return reply.set_body(serde_json::to_vec(&json!({"offsetTable":table})).unwrap());
            }
            code => panic!("unexpected queue reset request {code}"),
        }
        reply
    };
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = loopback::serve(&broker, respond) => unreachable!(),
        _ = loopback::serve(&nameserver, |_| panic!("queue reset used topic discovery")) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    assert_eq!(calls.into_inner(), expected_codes, "{output:?}");
    let exit = match response {
        QueueReply::Applied => 0,
        QueueReply::Denied(_) => 77,
        QueueReply::Unexpected(_) | QueueReply::MissingBody => 70,
    };
    assert_eq!(output.status.code(), Some(exit), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!stderr.contains("sensitive-") && !stdout.contains("sensitive-"));
    if exit == 70 {
        assert!(stderr.contains("broker.operation.failed"), "{stderr}");
    }
    if exit == 0 {
        assert!(stdout.contains(&address) && stdout.contains("Queue: 3") && stdout.contains(expected_offset));
    } else {
        assert!(stdout.is_empty());
    }
}

#[tokio::test]
async fn explicit_offset_including_zero_skips_search_and_targets_only_one_queue() {
    reset_queue(&["-o", "0"], "0", &[26, 202, 15, 222], QueueReply::Applied).await;
    reset_queue(
        &["-s", "1234", "--offset", "42"],
        "42",
        &[26, 202, 15, 222],
        QueueReply::Applied,
    )
    .await;
}

#[tokio::test]
async fn time_search_and_both_writes_target_the_same_broker_and_queue() {
    reset_queue(&["-s", "1234"], "8", &[26, 202, 29, 15, 222], QueueReply::Applied).await;
}

#[tokio::test]
async fn a_single_queue_reset_requires_exactly_one_matching_acknowledgement() {
    reset_queue(&["-o", "42"], "42", &[26, 202, 15, 222], QueueReply::MissingBody).await;
    let target = queue_key("Orders", 3);
    let other = queue_key("Orders", 4);
    let wrong_broker = json!({"topic":"Orders","brokerName":"sensitive-other-broker","queueId":3}).to_string();
    for table in [
        json!(null),
        json!({}),
        json!({(queue_key("sensitive-other-topic", 3)):42}),
        json!({(wrong_broker):42}),
        json!({(other.clone()):42}),
        json!({(target.clone()):41}),
        json!({(target):42,(other):42}),
    ] {
        reset_queue(&["-o", "42"], "42", &[26, 202, 15, 222], QueueReply::Unexpected(table)).await;
    }
}

#[tokio::test]
async fn a_denied_queue_operation_does_not_dispatch_another_write() {
    reset_queue(&["-o", "42"], "42", &[26], QueueReply::Denied(26)).await;
    reset_queue(&["-o", "42"], "42", &[26, 202], QueueReply::Denied(202)).await;
    reset_queue(&["-s", "1234"], "8", &[26, 202, 29], QueueReply::Denied(29)).await;
    reset_queue(&["-o", "42"], "42", &[26, 202, 15], QueueReply::Denied(15)).await;
    reset_queue(&["-o", "42"], "42", &[26, 202, 15, 222], QueueReply::Denied(222)).await;
}

#[tokio::test]
async fn a_missing_queue_or_an_offset_outside_the_retained_range_blocks_the_first_write() {
    for (option, queue, min, max) in [("-s", 4, 0, 100), ("-o", 4, 0, 100), ("-o", 3, 0, 8), ("-o", 3, 11, 20)] {
        let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = broker.local_addr().unwrap().to_string();
        let mut cli = loopback::command(RESET, &address);
        cli.args(["-b", &address, "-q", "3", option, "10"]);
        let calls = RefCell::new(Vec::new());
        let respond = |cmd: RemotingCommand| {
            calls.borrow_mut().push(cmd.code());
            match cmd.code() {
                26 => RemotingCommand::create_success_response_command().set_body("useServerSideResetOffset=true"),
                202 => queue_stats(queue, min, max),
                _ => panic!("invalid queue position was sent to the Broker"),
            }
        };
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = loopback::serve(&broker, respond) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
        };
        assert_eq!(calls.into_inner(), [26, 202], "{output:?}");
        assert_eq!(output.status.code(), Some(64), "{output:?}");
        assert!(output.stdout.is_empty());
    }
}

#[tokio::test]
async fn a_broker_that_might_apply_a_queue_request_to_the_whole_topic_gets_no_write() {
    for setting in [
        "useServerSideResetOffset=false",
        "",
        "useServerSideResetOffset=unknown",
        "useServerSideResetOffset=true\nbrokerRole=SLAVE",
    ] {
        let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = broker.local_addr().unwrap().to_string();
        let mut cli = loopback::command(RESET, &address);
        cli.args(["-b", &address, "-q", "5", "-o", "11"]);
        let calls = RefCell::new(Vec::new());
        let respond = |cmd: RemotingCommand| {
            calls.borrow_mut().push(cmd.code());
            assert_eq!(cmd.code(), 26);
            RemotingCommand::create_success_response_command()
                .set_body(format!("{setting}\nother=sensitive-config-detail"))
        };
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = loopback::serve(&broker, respond) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
        };
        assert_eq!(calls.into_inner(), [26], "{output:?}");
        assert_eq!(output.status.code(), Some(78), "{output:?}");
        assert!(output.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&output.stderr).contains("sensitive-"));
    }
}

#[tokio::test]
async fn incomplete_scope_cannot_turn_a_queue_reset_into_a_topic_reset() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    for options in [
        &["-b", addr.as_str()][..],
        &["-q", "2"],
        &["-o", "9"],
        &["-b", &addr, "-q", "-1"],
        &["-b", &addr, "-q", "1", "-o", "9223372036854775808"],
        &["-b", &addr, "-q", "1", "-c", "east"],
        &["-b", &addr, "-q", "1", "-f", "true"],
        &["-c", "  "],
    ] {
        let mut cli = loopback::command(RESET, &addr);
        cli.args(["-s", "1234"]).args(options);
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = listener.accept() => panic!("invalid selection connected to an endpoint"),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
        };
        assert_eq!(output.status.code(), Some(64), "{output:?}");
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[tokio::test]
async fn enter_declines_the_exact_broker_queue_and_offset_before_any_rpc() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let mut cli = loopback::command(RESET, &addr);
    cli.args(["--broker", &addr, "--queue", "3", "--offset", "19"]);
    let (status, stderr) = tokio::select! {
        run = confirmation::run_in_terminal(cli, b"\n") => run,
        _ = listener.accept() => panic!("unconfirmed queue reset reached a service"),
    };
    assert!(status.success(), "{stderr}");
    for term in ["billing", "Orders", &addr, "queue 3", "offset 19", "[y/N]"] {
        assert!(stderr.contains(term), "{stderr}");
    }
}

async fn reset_cluster(cluster: &str, force: &str, expected_exit: i32, expected_calls: &[i32]) {
    let nameserver = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let east = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let west = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let calls = RefCell::new(Vec::new());
    let route = |cmd: RemotingCommand| {
        assert_eq!(cmd.code(), 105);
        assert_eq!(cmd.ext_field("topic"), Some("Orders"));
        calls.borrow_mut().push(105);
        let route = json!({
            "brokerDatas":[
                {"brokerName":"b","brokerAddrs":{"0":west.local_addr().unwrap().to_string()},"cluster":"west","enableActingMaster":false},
                {"brokerName":"a","brokerAddrs":{"0":east.local_addr().unwrap().to_string()},"cluster":"east","enableActingMaster":false}
            ],
            "queueDatas":[
                {"brokerName":"a","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0},
                {"brokerName":"b","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0}
            ],
            "filterServerTable":{}
        });
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&route).unwrap())
    };
    let respond = |cmd: RemotingCommand| {
        calls.borrow_mut().push(cmd.code());
        let mut reply = RemotingCommand::create_success_response_command();
        match cmd.code() {
            222 => {
                assert_eq!(cmd.ext_field("topic"), Some("Orders"));
                assert_eq!(cmd.ext_field("group"), Some("billing"));
                assert_eq!(cmd.ext_field("isForce"), Some(force));
                return RemotingCommand::create_response_command_with_code(206);
            }
            208 => {
                assert_eq!(cmd.ext_field("consumerGroup"), Some("billing"));
                let queue = json!({"topic":"Orders","brokerName":"a","queueId":0}).to_string();
                let stats = json!({"brokerOffset":10,"consumerOffset":1,"pullOffset":1,"lastTimestamp":0});
                let body = json!({"offsetTable":{(queue):stats},"consumeTps":1.0});
                return reply.set_body(serde_json::to_vec(&body).unwrap());
            }
            29 => {
                assert_eq!(cmd.ext_field("timestamp"), Some("1234"));
                reply.add_ext_field("offset", "8");
            }
            15 => {
                assert_eq!(cmd.ext_field("commitOffset"), Some("8"));
                assert_eq!(cmd.ext_field("queueId"), Some("0"));
                assert_eq!(cmd.ext_field("consumerGroup"), Some("billing"));
            }
            code => panic!("unexpected legacy request {code}"),
        }
        reply
    };
    let mut cli = loopback::command(RESET, &nameserver.local_addr().unwrap().to_string());
    cli.args(["-s", "1234", "-c", cluster, "-f", force]);
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = loopback::serve(&nameserver, route) => unreachable!(),
        _ = loopback::serve(&east, respond) => unreachable!(),
        _ = loopback::serve(&west, |_| panic!("reset crossed the cluster boundary")) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    assert_eq!(calls.into_inner(), expected_calls, "{output:?}");
    assert_eq!(output.status.code(), Some(expected_exit), "{output:?}");
}

#[tokio::test]
async fn cluster_and_force_are_retained_through_checked_legacy_fallback() {
    reset_cluster("east", "true", 0, &[105, 222, 105, 208, 29, 15]).await;
    reset_cluster("east", "false", 0, &[105, 222, 105, 208, 29]).await;
}

#[tokio::test]
async fn missing_cluster_does_not_reset_another_cluster() {
    reset_cluster("missing", "true", 66, &[105]).await;
}
