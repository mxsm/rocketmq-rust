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

//! Run the read-only preview binary against a NameServer and a pinned Broker.
//! Allow only discovery, stats, optional time searches, one index page and physical reads.

use std::cell::{Cell, RefCell};
use std::io::ErrorKind;
use std::net::SocketAddr;
use std::process::Output;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::message::frame::encode_frame;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

const QUEUE: &str = "queue/Orders@a:0";
const START: i64 = 1_800_000_000_000;
const BODY: &str = "explicit-body-marker";

fn command(args: &[&str], nameserver: SocketAddr) -> Command {
    let mut cli = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    cli.kill_on_drop(true)
        .arg("tail")
        .args(args)
        .arg("-n")
        .arg(nameserver.to_string())
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("NAMESRV_ADDR")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    cli
}

fn response(value: Value) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&value).unwrap())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Valid,
    Budget,
    ExtraIndexEntry,
    OversizedPage,
    Truncated,
    BadCrc,
    WrongTopic,
    WrongQueue,
    WrongLogicalOffset,
    WrongPhysicalOffset,
    WrongOwner,
}

fn physical(offset: i64) -> i64 {
    10_000 + offset * 10 * 1024 * 1024
}

fn frame(addr: SocketAddr, offset: i64, binary: bool, case: Case) -> Bytes {
    let mut message = StoredMessage {
        topic: "Orders".into(),
        body: Some(Bytes::from_static(if binary { &[0xff, 1] } else { BODY.as_bytes() })),
        ..Default::default()
    };
    message.meta.store_host = addr.into();
    message.meta.store_timestamp = START + offset * 1000;
    message.meta.queue_offset = offset;
    message.meta.commit_log_offset = physical(offset);
    message.properties.set("KEYS", "key-secret-marker").unwrap();
    message.properties.set("UNIQ_KEY", "uid-secret-marker").unwrap();
    message.properties.set("Private", "property-secret-marker").unwrap();
    match case {
        Case::WrongTopic => message.topic = "Others".into(),
        Case::WrongQueue => message.meta.queue_id = 1,
        Case::WrongLogicalOffset => message.meta.queue_offset += 1,
        Case::WrongPhysicalOffset => message.meta.commit_log_offset += 1,
        Case::WrongOwner => message.meta.store_host = SocketAddr::new(addr.ip(), addr.port() ^ 1).into(),
        _ => {}
    }
    let mut bytes = BytesMut::new();
    encode_frame(&message, &mut bytes).unwrap();
    match case {
        Case::Truncated => bytes.truncate(bytes.len() - 1),
        Case::BadCrc => bytes[8] ^= 1, // First byte of the stored body checksum.
        _ => {}
    }
    bytes.freeze()
}

fn index(addr: SocketAddr, offset: i64, count: i64, case: Case) -> RemotingCommand {
    let count = count + i64::from(case == Case::ExtraIndexEntry);
    let entries = (0..count)
        .map(|i| {
            let size = if case == Case::OversizedPage {
                // Each entry fits individually but together they exceed 16 MiB.
                9 * 1024 * 1024
            } else {
                frame(addr, offset + i, i == 1, Case::Valid).len()
            };
            json!({"physicOffset":physical(offset+i),"physicSize":size,"tagsCode":0,"eval":false})
        })
        .collect::<Vec<_>>();
    response(json!({"minQueueIndex":10,"maxQueueIndex":50,"queueData":entries}))
}

async fn run(args: &[&str], offset: i64, limit: i64, case: Case) -> Output {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = broker.local_addr().unwrap();
    let calls = RefCell::new(Vec::new());
    let inventory = |request: RemotingCommand| {
        calls.borrow_mut().push(request.code());
        assert_eq!(request.code(), 106);
        response(json!({
            "clusterAddrTable":{"East":["a"]},
            "brokerAddrTable":{"a":{
                "cluster":"East","brokerName":"a","brokerAddrs":{"0":addr.to_string()},"enableActingMaster":false
            }}
        }))
    };
    let next = Cell::new(offset);
    let read = |request: RemotingCommand| {
        calls.borrow_mut().push(request.code());
        let field = |key: &str| request.ext_field(key).unwrap();
        assert_eq!(field("topic"), "Orders");
        assert_eq!(request.ext_field("consumerGroup"), None);
        assert_eq!(request.ext_field("commitOffset"), None);
        match request.code() {
            202 => {
                let queue = json!({"topic":"Orders","brokerName":"a","queueId":0}).to_string();
                let stats = json!({"minOffset":10,"maxOffset":50,"lastUpdateTimestamp":START + 49_000});
                response(json!({"offsetTable":{(queue):stats},"topicPutTps":0.0}))
            }
            29 => {
                assert_eq!(field("queueId"), "0");
                let found = match field("timestamp") {
                    "1800000037000" => "37",
                    "1800000038001" => "39",
                    _ => panic!("unexpected search timestamp"),
                };
                let mut reply = RemotingCommand::create_success_response_command();
                reply.add_ext_field("offset", found);
                reply
            }
            321 => {
                assert_eq!(field("queueId"), "0");
                assert_eq!(field("index"), offset.to_string());
                assert_eq!(field("count"), limit.to_string());
                index(addr, offset, limit, case)
            }
            33 => {
                let logical = next.get();
                assert_eq!(field("offset"), physical(logical).to_string());
                next.set(logical + 1);
                // Corrupt the last message so we can detect partial output.
                let condition = if logical + 1 == offset + limit {
                    case
                } else {
                    Case::Valid
                };
                let bytes = frame(addr, logical, logical == offset + 1, condition);
                RemotingCommand::create_success_response_command().set_body(bytes)
            }
            code => panic!("unexpected tail RPC {code}"),
        }
    };
    let mut cli = command(args, ns.local_addr().unwrap());
    let output = tokio::select! {
        output = cli.output() => output.unwrap(),
        _ = loopback::serve(&ns, inventory) => unreachable!(),
        _ = loopback::serve(&broker, read) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("tail did not finish"),
    };
    let mut expected = vec![106, 202];
    if args.contains(&"--from") {
        expected.push(29);
    }
    if args.contains(&"--to") {
        expected.push(29);
    }
    if case != Case::Budget && limit > 0 {
        expected.push(321);
        if !matches!(case, Case::ExtraIndexEntry | Case::OversizedPage) {
            expected.extend(std::iter::repeat_n(33, limit as usize));
        }
    }
    assert_eq!(calls.into_inner(), expected, "{case:?} {output:?}");
    let code = match case {
        Case::Valid => 0,
        Case::Budget => 64,
        _ => 70,
    };
    assert_eq!(output.status.code(), Some(code), "{case:?} {output:?}");
    for stream in [&output.stdout, &output.stderr] {
        let text = String::from_utf8_lossy(stream);
        assert!(!text.contains("secret-marker") && !text.contains("sensitive-remote-detail"));
        if case != Case::Valid || !args.contains(&"--body") {
            assert!(!text.contains(BODY) && !text.contains("hex:ff01"));
        }
    }
    output
}

fn rows(output: Output) -> Vec<Value> {
    assert!(output.stderr.is_empty());
    let doc: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(doc["schema"], "rocketmq.admin/v1");
    assert_eq!(doc["operation"], "tail");
    doc["data"]["rows"].as_array().unwrap().clone()
}

#[tokio::test]
async fn explicit_topic_offset_returns_only_message_metadata() {
    let args = [
        "topic/Orders",
        "--broker",
        "a",
        "--queue",
        "0",
        "--offset",
        "37",
        "--limit",
        "2",
        "--output=json",
    ];
    let rows = rows(run(&args, 37, 2, Case::Valid).await);
    assert_eq!(rows.len(), 2);
    for (row, offset) in rows.iter().zip(37_i64..39) {
        assert_eq!(row["address"], format!("msg/Orders@a:0#{offset}"));
        let fields = &row["fields"];
        assert_eq!(fields.as_object().unwrap().len(), 6);
        assert_eq!(fields["topic"], "Orders");
        assert_eq!(fields["broker"], "a");
        assert_eq!(fields["queue_id"], 0);
        assert_eq!(fields["offset"], offset);
        assert_eq!(fields["stored_at"], START + offset * 1000);
        assert!(fields["size"].as_u64().unwrap() > 0);
    }
}

#[tokio::test]
async fn newest_window_is_bounded_and_body_requires_opt_in() {
    let table = run(&[QUEUE], 40, 10, Case::Valid).await;
    assert!(String::from_utf8(table.stdout).unwrap().contains("Orders"));
    let maximum = run(
        &[QUEUE, "--limit", "32", "--max-calls", "35", "--output=json"],
        18,
        32,
        Case::Valid,
    )
    .await;
    assert_eq!(rows(maximum).len(), 32);
    let args = [QUEUE, "--limit", "2", "--body", "--output=json"];
    let rows = rows(run(&args, 48, 2, Case::Valid).await);
    assert_eq!(rows[0]["fields"]["body"], BODY);
    assert_eq!(rows[1]["fields"]["body"], "hex:ff01");
}

#[tokio::test]
async fn inclusive_time_window_charges_for_both_searches_the_index_and_each_position() {
    let args = [
        QUEUE,
        "--from",
        "2027-01-15T08:00:37Z",
        "--to",
        "2027-01-15T08:00:38Z",
        "--max-calls",
        "7",
        "--output=json",
    ];
    let bounded = rows(run(&args, 37, 2, Case::Valid).await);
    assert_eq!(bounded.len(), 2);
    assert_eq!(bounded[0]["fields"]["offset"], 37);
    assert_eq!(bounded[1]["fields"]["offset"], 38);
    for (flag, instant) in [("--from", args[2]), ("--to", args[4])] {
        let one_search = [
            QUEUE,
            flag,
            instant,
            "--limit",
            "2",
            "--max-calls",
            "6",
            "--output=json",
        ];
        assert_eq!(rows(run(&one_search, 37, 2, Case::Valid).await), bounded);
    }
}

#[tokio::test]
async fn budget_is_reserved_for_the_selected_page_before_reading_the_index() {
    let args = [QUEUE, "--limit", "32", "--max-calls", "34", "--output=json"];
    run(&args, 18, 32, Case::Budget).await;

    // Retention and the queue end can reduce the page below the requested limit.
    let args = [
        QUEUE,
        "--offset",
        "49",
        "--limit",
        "32",
        "--max-calls",
        "4",
        "--output=json",
    ];
    assert_eq!(rows(run(&args, 49, 1, Case::Valid).await).len(), 1);
    let args = [QUEUE, "--offset", "50", "--max-calls", "2", "--output=json"];
    assert!(rows(run(&args, 50, 0, Case::Valid).await).is_empty());
}

#[tokio::test]
async fn malformed_pages_and_mismatched_physical_reads_disclose_no_prior_rows() {
    for case in [
        Case::ExtraIndexEntry,
        Case::OversizedPage,
        Case::Truncated,
        Case::BadCrc,
        Case::WrongTopic,
        Case::WrongQueue,
        Case::WrongLogicalOffset,
        Case::WrongPhysicalOffset,
        Case::WrongOwner,
    ] {
        let args = [QUEUE, "--limit", "2", "--body", "--output=json"];
        let output = run(&args, 48, 2, case).await;
        let doc: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(doc["operation"], "tail");
        assert_eq!(doc["status"], "failed");
        assert!(doc["data"].is_null());
    }
}

#[tokio::test]
async fn invalid_selectors_limits_and_group_overrides_fail_before_connecting() {
    let ns = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    ns.set_nonblocking(true).unwrap();
    for args in [
        &[QUEUE, "--limit", "0"][..],
        &[QUEUE, "--limit", "33"],
        &[QUEUE, "--max-calls", "0"],
        &[QUEUE, "--broker", "a"],
        &[QUEUE, "--queue", "0"],
        &[QUEUE, "--offset", "-1"],
        &[QUEUE, "--offset", "37", "--from", "08:00"],
        &[QUEUE, "--from", "secret-marker"],
        &[QUEUE, "--consumer-group", "secret-marker"],
        &[QUEUE, "--at", "secret-marker"],
    ] {
        let mut cli = command(args, ns.local_addr().unwrap());
        let output = tokio::time::timeout(Duration::from_secs(5), cli.output())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(ns.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        assert_eq!(output.status.code(), Some(64), "{args:?} {output:?}");
        for stream in [output.stdout, output.stderr] {
            assert!(!String::from_utf8_lossy(&stream).contains("secret-marker"));
        }
    }
}
