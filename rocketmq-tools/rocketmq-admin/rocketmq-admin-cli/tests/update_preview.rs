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

//! Run the CLI against a loopback Broker and check reads, warnings, and the original write payload.

use std::cell::RefCell;
use std::time::Duration;

use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
mod loopback;
use loopback::{command, serve};

fn diagnostics(output: std::process::Output) -> String {
    assert!(output.status.success(), "{output:?}");
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stderr.contains("sensitive-remote-detail"), "{stderr}");
    assert!(!stderr.contains("[y/N]"), "unexpected prompt on a pipe: {stderr}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(!stdout.contains("WARNING"));
    assert!(!stdout.contains("sensitive-remote-detail"));
    stderr.split_whitespace().collect::<Vec<_>>().join(" ")
}

async fn run(args: &[&str], response: (ResponseCode, Value)) -> (String, Vec<RemotingCommand>) {
    run_with_read(args, |_| {
        RemotingCommand::create_response_command_with_code(response.0)
            .set_body(serde_json::to_vec(&response.1).unwrap())
    })
    .await
}

async fn run_with_read(
    args: &[&str],
    read: impl Fn(&RemotingCommand) -> RemotingCommand,
) -> (String, Vec<RemotingCommand>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let requests = RefCell::new(Vec::new());
    let respond = |request: RemotingCommand| {
        let reply = match request.code() {
            201 | 351 => read(&request),
            200 | 17 => RemotingCommand::create_success_response_command(),
            352 => panic!("reading a missing group can create it on Java Brokers"),
            code => panic!("unexpected request {code}"),
        };
        requests.borrow_mut().push(request);
        reply
    };
    let mut cli = command(args, &address);
    cli.args(["-b", &address]);
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&listener, respond) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    (diagnostics(output), requests.into_inner())
}

fn codes(requests: &[RemotingCommand]) -> Vec<i32> {
    requests.iter().map(RemotingCommand::code).collect()
}

const GROUP: &[&str] = &["consumer", "updateSubGroup", "-g", "billing", "-s", "false"];

fn groups(table: Value) -> (ResponseCode, Value) {
    (
        ResponseCode::Success,
        json!({
            "subscriptionGroupTable": table,
            "forbiddenTable": {},
            "dataVersion": {"timestamp": 1, "counter": 1, "stateVersion": 0}
        }),
    )
}

fn existing_group() -> (ResponseCode, Value) {
    groups(json!({
        "billing": {
            "groupName": "billing",
            "retryMaxTimes": 3,
            "retryQueueNums": 2,
            "consumeBroadcastEnable": false,
            "consumeFromMinEnable": false
        }
    }))
}

#[tokio::test]
async fn disabling_consumption_warns_about_both_retry_defaults_without_changing_the_request() {
    let (stderr, requests) = run(GROUP, existing_group()).await;
    // Exact bytes sent by the pre-preview CLI for this command.
    let expected = concat!(
        r#"{"groupName":"billing","consumeEnable":false,"consumeFromMinEnable":false,"consumeBroadcastEnable":false,"#,
        r#""consumeMessageOrderly":false,"retryQueueNums":1,"retryMaxTimes":16,"groupRetryPolicy":{"type":"CUSTOMIZED","#,
        r#""exponentialRetryPolicy":null,"customizedRetryPolicy":null},"brokerId":0,"whichBrokerWhenConsumeSlowly":1,"#,
        r#""notifyConsumerIdsChangedEnable":true,"groupSysFlag":0,"consumeTimeoutMinute":15,"#,
        r#""subscriptionDataSet":null,"attributes":{}}"#,
    );
    assert_eq!(requests.last().unwrap().body().unwrap().as_ref(), expected.as_bytes());
    assert_eq!(codes(&requests), [201, 200], "{stderr}");
    assert!(stderr.contains("WARNING"), "{stderr}");
    assert!(stderr.contains("retry-max-times 3 -> 16"), "{stderr}");
    assert!(stderr.contains("retry-queue-nums 2 -> 1"), "{stderr}");
    assert!(!stderr.contains("consume-enable"), "{stderr}");
}

#[tokio::test]
async fn the_last_group_on_a_single_entry_page_still_needs_a_warning() {
    let (stderr, requests) = run_with_read(GROUP, |request| {
        let seq = request.ext_fields().unwrap().get("groupSeq").unwrap();
        let body = match seq.as_str() {
            "0" => groups(json!({"another": {"groupName": "another"}})).1,
            "1" => existing_group().1,
            _ => panic!("unexpected group page"),
        };
        let mut reply = RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap());
        reply.add_ext_field("totalGroupNum", "2");
        reply
    })
    .await;
    assert_eq!(codes(&requests), [201, 201, 200], "{stderr}");
    assert!(stderr.contains("retry-max-times 3 -> 16"), "{stderr}");
    assert!(stderr.contains("retry-queue-nums 2 -> 1"), "{stderr}");
}

const TOPIC: &[&str] = &["topic", "updateTopic", "-t", "Orders", "-p", "4"];

fn existing_topic() -> (ResponseCode, Value) {
    (
        ResponseCode::Success,
        json!({
            "topicName": "Orders",
            "readQueueNums": 4,
            "writeQueueNums": 4,
            "perm": 6,
            "topicFilterType": "SINGLE_TAG",
            "topicSysFlag": 0,
            "order": false,
            "attributes": {}
        }),
    )
}

#[tokio::test]
async fn changing_permissions_preserves_the_wire_defaults_and_warns_about_both_queue_counts() {
    let (stderr, requests) = run(TOPIC, existing_topic()).await;
    let write = requests.last().unwrap();
    for (key, value) in [
        ("topic", "Orders"),
        ("defaultTopic", "TBW102"),
        ("perm", "4"),
        ("readQueueNums", "8"),
        ("writeQueueNums", "8"),
        ("topicFilterType", "SINGLE_TAG"),
        ("topicSysFlag", "0"),
        ("order", "false"),
    ] {
        assert_eq!(write.ext_field(key), Some(value), "{key}");
    }
    assert!(write.body().is_none_or(|body| body.is_empty()));
    assert_eq!(codes(&requests), [351, 17], "{stderr}");
    assert!(stderr.contains("WARNING"), "{stderr}");
    assert!(stderr.contains("read-queue-nums 4 -> 8"), "{stderr}");
    assert!(stderr.contains("write-queue-nums 4 -> 8"), "{stderr}");
    assert!(!stderr.contains("perm 6 -> 4"), "{stderr}");
}

#[tokio::test]
async fn warn_even_if_only_unrepresented_topic_flags_will_reset() {
    let (code, mut body) = existing_topic();
    body["readQueueNums"] = json!(8);
    body["writeQueueNums"] = json!(8);
    body["topicSysFlag"] = json!(16);
    let (stderr, requests) = run(TOPIC, (code, body)).await;
    assert_eq!(codes(&requests), [351, 17], "{stderr}");
    assert!(stderr.contains("other-topic-sys-flags 16 -> 0"), "{stderr}");
}

#[tokio::test]
async fn group_preview_redacts_subscription_expressions_and_schedules() {
    let response = groups(json!({
        "billing": {
            "groupName": "billing",
            "groupRetryPolicy":{"type":"CUSTOMIZED","customizedRetryPolicy":{"next":[7123456]}},
            "subscriptionDataSet":[{"topic":"Orders","expressionType":"TAG","expression":"sensitive-remote-detail","version":1}],
            "attributes":{"example":"sensitive-remote-detail"}
        }
    }));
    let (stderr, requests) = run(GROUP, response).await;
    assert_eq!(codes(&requests), [201, 200], "{stderr}");
    assert!(stderr.contains("subscription-data-set configured -> unset"), "{stderr}");
    assert!(stderr.contains("group-retry-policy configured -> default"), "{stderr}");
    assert!(
        !stderr.contains("7123456") && !stderr.contains("attributes"),
        "{stderr}"
    );
}

#[tokio::test]
async fn read_failures_warn_without_echoing_remote_details_and_do_not_block_scripts() {
    for (args, expected) in [(GROUP, [201, 200]), (TOPIC, [351, 17])] {
        let (stderr, requests) = run(
            args,
            (ResponseCode::NoPermission, json!({"detail":"sensitive-remote-detail"})),
        )
        .await;
        assert_eq!(codes(&requests), expected, "{stderr}");
        assert!(stderr.contains("WARNING"), "{stderr}");
        assert!(stderr.contains("unknown"), "{stderr}");
        assert!(stderr.contains("default"), "{stderr}");
    }
}

#[tokio::test]
async fn creates_are_silent_and_do_not_read_the_missing_group_directly() {
    let (stderr, requests) = run(GROUP, groups(json!({"other":{"groupName":"other"}}))).await;
    assert_eq!(codes(&requests), [201, 200], "{stderr}");
    assert!(!stderr.contains("WARNING"), "{stderr}");
    let (stderr, requests) = run(TOPIC, (ResponseCode::TopicNotExist, json!({}))).await;
    assert_eq!(codes(&requests), [351, 17], "{stderr}");
    assert!(!stderr.contains("WARNING"), "{stderr}");
}

#[tokio::test]
async fn explicitly_supplied_defaults_do_not_trigger_reset_warnings() {
    let mut args = GROUP.to_vec();
    args.extend([
        "-m",
        "false",
        "-d",
        "false",
        "-o",
        "false",
        "-q",
        "1",
        "-r",
        "16",
        "-i",
        "0",
        "-w",
        "1",
        "-a",
        "true",
        "-p",
        r#"{"type":"CUSTOMIZED"}"#,
        "--attributes",
        "+priorityFactor=1",
    ]);
    let (stderr, requests) = run(&args, existing_group()).await;
    assert_eq!(requests.last().unwrap().code(), 200);
    assert!(!stderr.contains("WARNING"), "{stderr}");

    let mut args = TOPIC.to_vec();
    args.extend([
        "-r",
        "8",
        "-w",
        "8",
        "-u",
        "false",
        "-s",
        "false",
        "-o",
        "false",
        "-a",
        "+message.type=NORMAL",
    ]);
    let (stderr, requests) = run(&args, existing_topic()).await;
    assert_eq!(requests.last().unwrap().code(), 17);
    assert!(!stderr.contains("WARNING"), "{stderr}");
}

#[tokio::test]
async fn yes_does_not_suppress_warnings_for_omitted_fields() {
    let mut args = GROUP.to_vec();
    args.extend(["-y", "-r", "16"]);
    let (stderr, _) = run(&args, existing_group()).await;
    assert!(!stderr.contains("retry-max-times"), "{stderr}");
    assert!(stderr.contains("retry-queue-nums 2 -> 1"), "{stderr}");

    let mut args = TOPIC.to_vec();
    args.extend(["-y", "-r", "8"]);
    let (stderr, _) = run(&args, existing_topic()).await;
    assert!(!stderr.contains("read-queue-nums"), "{stderr}");
    assert!(stderr.contains("write-queue-nums 4 -> 8"), "{stderr}");
}

/// Update a cluster in which Broker b has only a replica. Never contact it.
async fn update_without_a_master(args: &[&str], previews: (ResponseCode, Value)) -> (std::process::Output, Vec<i32>) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let broker = |name: &str, id: &str, listener: &TcpListener| json!({"cluster":"east","brokerName":name,"brokerAddrs":{id:addr(listener)},"enableActingMaster":false});
    let inventory = json!({
        "clusterAddrTable":{"east":["a","b"]},
        "brokerAddrTable":{"a":broker("a","0",&a),"b":broker("b","1",&replica)}
    });
    let lookup = |request: RemotingCommand| {
        assert_eq!(request.code(), 106);
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&inventory).unwrap())
    };
    let calls = RefCell::new(Vec::new());
    let respond = |request: RemotingCommand| {
        calls.borrow_mut().push(request.code());
        match request.code() {
            201 | 351 => RemotingCommand::create_response_command_with_code(previews.0)
                .set_body(serde_json::to_vec(&previews.1).unwrap()),
            200 | 17 => RemotingCommand::create_success_response_command(),
            code => panic!("unexpected request {code}"),
        }
    };
    let mut cli = command(args, &addr(&ns));
    cli.args(["-c", "east"]);
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&ns, lookup) => unreachable!(),
        _ = serve(&a, respond) => unreachable!(),
        _ = replica.accept() => panic!("a replica never receives a configuration update"),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    (output, calls.into_inner())
}

#[tokio::test]
async fn a_broker_without_a_master_does_not_block_updates_to_the_others() {
    let mut topic = TOPIC.to_vec();
    topic.extend(["-r", "8", "-w", "8"]);
    for (args, previews, expected) in [
        (GROUP, existing_group(), [201, 200]),
        (&topic, existing_topic(), [351, 17]),
    ] {
        let (output, calls) = update_without_a_master(args, previews).await;
        let stderr = diagnostics(output);
        assert_eq!(calls, expected, "{stderr}");
        let notice = format!(
            "WARNING {} will not change b, because it has no registered master.",
            args[1]
        );
        assert_eq!(stderr.matches(&notice).count(), 1, "{stderr}");
    }
    // One order entry per Broker goes to the NameServer, so none may be missing.
    topic.extend(["-o", "true"]);
    let (output, calls) = update_without_a_master(&topic, existing_topic()).await;
    assert!(!output.status.success());
    assert!(calls.is_empty(), "{calls:?}");
}

#[tokio::test]
async fn cluster_update_previews_both_masters_before_writing_and_retains_a_failed_read() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let broker = |name: &str, listener: &TcpListener| json!({"cluster":"east","brokerName":name,"brokerAddrs":{"0":addr(listener)},"enableActingMaster":false});
    let calls = RefCell::new(Vec::new());
    let lookup = |request: RemotingCommand| {
        assert_eq!(request.code(), 106);
        assert!(calls.borrow().is_empty(), "write must not rediscover different targets");
        calls.borrow_mut().push(('n', 106));
        let body =
            json!({"clusterAddrTable":{"east":["a","b"]},"brokerAddrTable":{"a":broker("a",&a),"b":broker("b",&b)}});
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
    };
    let respond = |name, request: RemotingCommand| {
        calls.borrow_mut().push((name, request.code()));
        match (name, request.code()) {
            ('a', 201) => RemotingCommand::create_success_response_command()
                .set_body(serde_json::to_vec(&existing_group().1).unwrap()),
            ('b', 201) => RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission),
            (_, 200) => RemotingCommand::create_success_response_command(),
            other => panic!("unexpected RPC {other:?}"),
        }
    };
    let mut cli = command(GROUP, &addr(&ns));
    cli.args(["-c", "east"]);
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&ns, lookup) => unreachable!(),
        _ = serve(&a, |cmd| respond('a', cmd)) => unreachable!(),
        _ = serve(&b, |cmd| respond('b', cmd)) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    let stderr = diagnostics(output);
    assert_eq!(stderr.matches("WARNING").count(), 2, "{stderr}");
    assert!(stderr.contains(&addr(&a)) && stderr.contains(&addr(&b)), "{stderr}");
    assert!(
        stderr.contains("retry-max-times 3 -> 16") && stderr.contains("unknown"),
        "{stderr}"
    );
    let mut calls = calls.into_inner();
    assert_eq!(calls.len(), 5);
    calls[1..3].sort_unstable();
    calls[3..].sort_unstable();
    assert_eq!(calls, [('n', 106), ('a', 201), ('b', 201), ('a', 200), ('b', 200)]);
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[path = "support/confirmation.rs"]
mod confirmation;

async fn delete_topic(run_cli: impl AsyncFnOnce(Command) -> String) -> (String, Vec<RemotingCommand>) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = broker.local_addr().unwrap().to_string();
    let cluster = json!({
        "clusterAddrTable": {"east": ["a"]},
        "brokerAddrTable": {"a": {
            "cluster": "east", "brokerName": "a", "brokerAddrs": {"0": address}, "enableActingMaster": false
        }}
    });
    let writes = RefCell::new(Vec::new());
    let nameserver = |request: RemotingCommand| match request.code() {
        106 => RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&cluster).unwrap()),
        216 => {
            writes.borrow_mut().push(request);
            RemotingCommand::create_success_response_command()
        }
        code => panic!("unexpected NameServer request {code}"),
    };
    let delete = |request: RemotingCommand| {
        assert_eq!(request.code(), 5002);
        writes.borrow_mut().push(request);
        RemotingCommand::create_success_response_command()
    };
    let cli = command(
        &["topic", "deleteTopic", "-c", "east", "-t", "Orders"],
        &ns.local_addr().unwrap().to_string(),
    );
    let stderr = tokio::select! {
        result = run_cli(cli) => result,
        _ = serve(&ns, nameserver) => unreachable!(),
        _ = serve(&broker, delete) => unreachable!(),
    };
    (stderr, writes.into_inner())
}

fn assert_topic_deleted(writes: &[RemotingCommand]) {
    assert_eq!(codes(writes), [5002, 216]);
    let body: Value = serde_json::from_slice(writes[0].body().unwrap()).unwrap();
    assert_eq!(body, json!({"topicList": ["Orders"]}));
    assert_eq!(writes[1].ext_field("topic"), Some("Orders"));
    assert_eq!(writes[1].ext_field("clusterName"), Some("east"));
}

#[tokio::test]
async fn delete_topic_in_a_script_sends_the_original_requests_without_prompting() {
    let (_, writes) = delete_topic(async |mut cli| {
        let output = tokio::time::timeout(Duration::from_secs(15), cli.output())
            .await
            .unwrap()
            .unwrap();
        diagnostics(output)
    })
    .await;
    assert_topic_deleted(&writes);
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[tokio::test]
async fn delete_topic_in_a_terminal_requires_explicit_confirmation() {
    for (answer, yes, allowed) in [
        (b"\n".as_slice(), false, false),
        (b"no\n", false, false),
        (b"yes\n", false, true),
        (b"", true, true),
    ] {
        let (stderr, writes) = delete_topic(async |mut cli| {
            if yes {
                cli.arg("-y");
            }
            let (status, stderr) = confirmation::run_in_terminal(cli, answer).await;
            assert!(status.success(), "{status}: {stderr}");
            stderr
        })
        .await;
        if allowed {
            assert_topic_deleted(&writes);
        } else {
            assert!(writes.is_empty(), "unexpected deletes: {:?}", codes(&writes));
        }
        if yes {
            assert!(!stderr.contains("[y/N]"), "{stderr}");
        } else {
            assert!(
                stderr.contains("Orders") && stderr.contains("east") && stderr.contains("[y/N]"),
                "{stderr}"
            );
        }
    }
}
