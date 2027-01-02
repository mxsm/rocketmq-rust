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

//! Check query, direct delivery and resend at the CLI's RPC boundary.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::{Properties, StoreMeta, StoredMessage, SystemKey};
use rocketmq_model::utils::message_utils::build_message_id_cheetah;
use rocketmq_protocol::message::frame::encode_frame;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::json;
use tokio::net::TcpListener;

#[path = "support/loopback.rs"]
mod loopback;

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[path = "support/confirmation.rs"]
mod confirmation;

const BASE: &[&str] = &["message", "queryMsgById", "-t", "Orders"];
const DIRECT: &[&str] = &["-g", "billing", "-d", "client-a"];
const RESEND: &[&str] = &["-s", "true", "-u", "east-unit"];
const PAYLOAD: &[u8] = b"caf\xe9";
const VIP: &str = "%LMQ%$Orders$vip";

#[derive(Clone, Copy)]
enum Case {
    Normal,
    Denied(i32),
    NoMaster,
    DuplicateName,
    DuplicateAddress,
    WrongOffset,
    Dispatched {
        destinations: &'static str,
        lite: Option<&'static str>,
        offset: i64,
    },
    NonPush,
    Unacknowledged,
}

fn response(cmd: &RemotingCommand, broker: SocketAddr, requested: &str, topic: &str, case: Case) -> RemotingCommand {
    if matches!(case,Case::Denied(code) if cmd.code()==code) {
        return RemotingCommand::create_response_command_with_code(16);
    }
    let mut reply = RemotingCommand::create_success_response_command();
    match cmd.code() {
        105 => {
            let mut peers=vec![json!({"cluster":"east","brokerName":"a","enableActingMaster":false,"brokerAddrs":{"0":broker.to_string()}})];
            match case {
                Case::NoMaster=>peers[0]["brokerAddrs"]=json!({"1":broker.to_string()}),
                Case::DuplicateName|Case::DuplicateAddress=>{
                    let mut other=peers[0].clone();
                    other["cluster"]=json!("west");
                    if matches!(case,Case::DuplicateName) {
                        other["brokerAddrs"]=json!({"0":"127.0.0.1:1"});
                    } else { other["brokerName"]=json!("b"); }
                    peers.push(other);
                }
                _=>{}
            }
            reply.set_body(serde_json::to_vec(&json!({
                "queueDatas": [{"brokerName":"a","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0}],
                "brokerDatas": peers,
                "filterServerTable": {}
            })).unwrap())
        }
        33 => {
            assert_eq!(cmd.ext_field("offset"), Some("7"));
            assert_eq!(cmd.ext_field("topic"), Some(requested));
            let mut properties = Properties::default();
            let offset = match case {
                Case::WrongOffset => 8,
                Case::Dispatched { destinations, lite, offset } => {
                    properties.set(SystemKey::InnerMultiDispatch, destinations).unwrap();
                    if let Some(lite) = lite {
                        properties.set(MessageConst::PROPERTY_LITE_TOPIC, lite).unwrap();
                    } else if destinations.contains(',') {
                        properties.set(SystemKey::InnerMultiQueueOffset, "17,23,42").unwrap();
                    }
                    offset
                }
                _ => 7,
            };
            let msg = StoredMessage {
                topic: topic.into(),
                body: Some(Bytes::from_static(PAYLOAD)),
                properties,
                meta: StoreMeta {
                    store_host: broker.into(),
                    commit_log_offset: offset,
                    ..Default::default()
                },
            };
            let mut frame = BytesMut::new();
            encode_frame(&msg, &mut frame).unwrap();
            reply.set_body(frame.freeze())
        }
        307 => reply.set_body(serde_json::to_vec(&json!({"properties":{"PROP_CONSUME_TYPE":if matches!(case,Case::NonPush){"CONSUME_ACTIVELY"}else{"CONSUME_PASSIVELY"}}})).unwrap()),
        203 => reply.set_body(serde_json::to_vec(&json!({
            "connectionSet":[{"clientId":"client-a","clientAddr":"127.0.0.1:8888","language":"JAVA","version":1}]
        })).unwrap()),
        309 => reply.set_body(serde_json::to_vec(&json!({
            "order":false,"autoCommit":true,"consumeResult":if matches!(case,Case::Unacknowledged){"CR_LATER"}else{"CR_SUCCESS"},"remark":"private-client-detail","spentTimeMills":2
        })).unwrap()),
        10 | 310 => {
            reply.add_ext_field("msgId","7F00000100002A9F0000000000000009");
            reply.add_ext_field("queueId","0");
            reply.add_ext_field("queueOffset","1");
            reply
        }
        34 | 35 => reply,
        code => panic!("unexpected RPC {code}"),
    }
}

async fn run(options: &[&str], stored_topic: &str, expected_code: i32) -> (String, Vec<RemotingCommand>) {
    run_case(options, stored_topic, expected_code, Case::Normal).await
}

async fn run_case(
    options: &[&str],
    stored_topic: &str,
    expected_code: i32,
    case: Case,
) -> (String, Vec<RemotingCommand>) {
    query("Orders", options, stored_topic, expected_code, case).await
}

async fn query(
    requested: &str,
    options: &[&str],
    stored_topic: &str,
    expected_code: i32,
    case: Case,
) -> (String, Vec<RemotingCommand>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let id = build_message_id_cheetah(address, 7);
    let mut cli = loopback::command(&["message", "queryMsgById", "-t", requested], &address.to_string());
    cli.args(["-i", id.as_str()]).args(options);
    let calls = RefCell::new(Vec::new());
    let reply = |cmd: RemotingCommand| {
        let result = response(&cmd, address, requested, stored_topic, case);
        calls.borrow_mut().push(cmd);
        result
    };
    let out = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = loopback::serve(&listener,reply) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(25)) => panic!("queryMsgById timed out"),
    };
    let stderr = String::from_utf8(out.stderr).unwrap();
    let stdout = String::from_utf8(out.stdout).unwrap();
    let requests = calls.into_inner();
    assert_eq!(
        out.status.code(),
        Some(expected_code),
        "{stderr:?} codes {:?}",
        requests.iter().map(|cmd| cmd.code()).collect::<Vec<_>>()
    );
    for secret in ["private-client-detail", "sensitive-remote-detail", "[y/N]"] {
        assert!(!stderr.contains(secret) && !stdout.contains(secret));
    }
    (stdout, requests)
}

#[tokio::test]
async fn query_by_key_resumes_key_and_tag_pages_with_at_signs_in_unique_ids() {
    use rocketmq_store_rocksdb::RocksDbConfig;
    use rocketmq_store_rocksdb::message::{IndexRocksDbRecord, MessageRocksDbStorage};

    let dir = tempfile::tempdir().unwrap();
    let storage = MessageRocksDbStorage::open(RocksDbConfig {
        enabled: true,
        path: dir.path().join("index"),
        ..Default::default()
    })
    .unwrap()
    .unwrap();
    let timestamp = 3_600_123;
    let records = [("4@b", 100), ("8@b", 200)];
    for (id, offset) in records {
        storage
            .write_records_for_index(&[
                IndexRocksDbRecord::normal_key("TopicA", "KeyA", id, timestamp, offset),
                IndexRocksDbRecord::tag_key("TopicA", "KeyA", id, timestamp, offset),
            ])
            .unwrap();
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let reply = |kind: &str, cmd: RemotingCommand| {
        if cmd.code() == 105 {
            return response(&cmd, address, "TopicA", "TopicA", Case::Normal);
        }
        assert_eq!(cmd.code(), 12);
        assert_eq!(cmd.ext_field("maxNum"), Some("1"));
        assert_eq!(cmd.ext_field("indexType"), Some(kind));
        let last_key = cmd.ext_field("lastKey");
        let offsets = storage
            .query_offsets_for_index("TopicA", kind, "KeyA", timestamp, timestamp, 1, last_key)
            .expect("the printed cursor should be readable");
        assert_eq!(offsets.len(), 1);
        let (id, offset) = records.into_iter().find(|(_, offset)| *offset == offsets[0]).unwrap();
        let mut message = StoredMessage {
            topic: "TopicA".into(),
            body: Some(Bytes::from_static(PAYLOAD)),
            ..Default::default()
        };
        message.meta.store_host = address.into();
        message.meta.store_timestamp = timestamp;
        message.meta.commit_log_offset = offset;
        message.properties.set(SystemKey::Keys, "KeyA").unwrap();
        message.properties.set(SystemKey::Tags, "KeyA").unwrap();
        message.properties.set(SystemKey::UniqueClientMsgId, id).unwrap();
        let mut frame = BytesMut::new();
        encode_frame(&message, &mut frame).unwrap();
        let mut result = RemotingCommand::create_success_response_command().set_body(frame.freeze());
        result
            .add_ext_field("indexLastUpdateTimestamp", timestamp.to_string())
            .add_ext_field("indexLastUpdatePhyoffset", "200");
        result
    };

    for kind in ["K", "T"] {
        let mut cursor = None;
        for (id, offset) in records {
            let mut cli = loopback::command(&["message", "queryMsgByKey"], &address.to_string());
            cli.args(["-t", "TopicA", "-k", "KeyA", "-p", kind, "-m", "1"]);
            if let Some(last_key) = cursor {
                cli.arg("--lastKey").arg(last_key);
            }
            let out = tokio::select! {
                result = cli.output() => result.unwrap(),
                _ = loopback::serve(&listener, |cmd| reply(kind, cmd)) => unreachable!(),
                _ = tokio::time::sleep(Duration::from_secs(25)) => panic!("queryMsgByKey timed out"),
            };
            assert!(out.status.success(), "{out:?}");
            let stdout = String::from_utf8(out.stdout).unwrap();
            let mut row = stdout.lines().nth(1).unwrap().split_whitespace();
            assert_eq!(row.next().unwrap(), build_message_id_cheetah(address, offset).as_str());
            let printed = row.next_back().unwrap();
            assert_eq!(printed, format!("3600000@TopicA@{kind}@KeyA@{id}@{offset}"));
            cursor = Some(printed.to_owned());
        }
    }
}

#[tokio::test]
async fn body_format_decodes_the_queried_bytes_and_cluster_limits_the_source() {
    let (output, requests) = run(&["-c", "east", "-f", "ISO-8859-1"], "Orders", 0).await;
    assert!(output.contains("café"));
    assert_eq!(requests.iter().map(|cmd| cmd.code()).collect::<Vec<_>>(), [105, 33]);
    assert_eq!(requests[0].ext_field("topic"), Some("Orders"));
    for option in ["--charset", "--bodyFormat", "-c"] {
        let (output, requests) = run(&[option, "ISO-8859-1"], "Orders", 0).await;
        assert!(output.contains("café"));
        assert_eq!(requests.len(), 1);
    }
}

#[tokio::test]
async fn direct_delivery_names_the_exact_group_client_topic_and_message() {
    let (output, requests) = run(DIRECT, "Orders", 0).await;
    assert!(output.contains("CR_SUCCESS"));
    let deliveries: Vec<_> = requests.iter().filter(|r| r.code() == 309).collect();
    assert_eq!(deliveries.len(), 1);
    let delivery = deliveries[0];
    assert_eq!(delivery.ext_field("consumerGroup"), Some("billing"));
    assert_eq!(delivery.ext_field("clientId"), Some("client-a"));
    assert_eq!(delivery.ext_field("topic"), Some("Orders"));
    assert!(delivery.ext_field("msgId").unwrap().ends_with("0000000000000007"));
    assert!(
        requests
            .iter()
            .any(|r| r.code() == 307 && r.ext_field("clientId") == Some("client-a"))
    );
    assert!(!requests.iter().any(|r| matches!(r.code(), 10 | 310)));
}

#[tokio::test]
async fn resend_preserves_non_utf8_body_and_selects_the_configured_producer_unit() {
    let (output, requests) = run(RESEND, "Orders", 0).await;
    assert!(output.contains("SEND_OK"));
    assert!(!output.contains("Message Body"));
    let sends: Vec<_> = requests.iter().filter(|r| matches!(r.code(), 10 | 310)).collect();
    assert_eq!(sends.len(), 1);
    let send = sends[0];
    assert_eq!(send.ext_field("topic").or_else(|| send.ext_field("b")), Some("Orders"));
    assert_eq!(
        send.ext_field("producerGroup").or_else(|| send.ext_field("a")),
        Some("ReSendMsgById")
    );
    assert_eq!(send.get_body().unwrap().as_ref(), PAYLOAD);
    assert!(!requests.iter().any(|r| r.code() == 309));
}

#[tokio::test]
async fn incomplete_or_conflicting_writes_are_rejected_before_network_access() {
    for args in [
        &["-g", "billing"][..],
        &["-d", "client-a"],
        &["-u", "east"],
        &["-g", "billing", "-d", "client-a", "-s", "true"],
        &["-s", "true", "-u", " "],
    ] {
        let (out, requests) = run(args, "Orders", 64).await;
        assert!(out.is_empty() && requests.is_empty());
    }
}

#[tokio::test]
async fn a_different_cluster_or_stored_topic_cannot_receive_a_resend() {
    let (_, requests) = run(&["-s", "true", "-c", "west"], "Orders", 70).await;
    assert_eq!(requests.iter().map(|cmd| cmd.code()).collect::<Vec<_>>(), [105]);
    let (_, requests) = run(RESEND, "Payments", 70).await;
    assert_eq!(requests.iter().map(|cmd| cmd.code()).collect::<Vec<_>>(), [33]);
}

#[cfg(any(target_os = "linux", target_os = "macos", target_os = "freebsd"))]
#[tokio::test]
async fn declining_either_write_does_not_even_look_up_the_message() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let id = build_message_id_cheetah(address, 7);
    for options in [DIRECT, RESEND] {
        let mut cli = loopback::command(BASE, &address.to_string());
        cli.args(["-i", id.as_str()]).args(options);
        let (status, question) = tokio::select! {
            result=confirmation::run_in_terminal(cli,b"\n")=>result,
            _=listener.accept()=>panic!("contacted Broker before confirmation"),
        };
        assert!(status.success(), "{question}");
        assert!(question.contains("Orders") && question.ends_with("? [y/N] "));
        if options == DIRECT {
            assert!(question.contains("client-a") && question.contains("billing"));
        }
    }
}

#[tokio::test]
async fn explicitly_disabling_resend_neither_reads_nor_prints_the_message() {
    for opts in [&["-s", "false"][..], &["--sendMessage", "false", "-u", "east-unit"]] {
        let (stdout, requests) = run(opts, "Orders", 0).await;
        assert!(stdout.is_empty() && requests.is_empty());
    }
}

#[tokio::test]
async fn explain_distinguishes_printing_from_delivery() {
    for (options, expected) in [
        ("--flags=-f", "READ"),
        ("--flags=-s", "READ / WRITE"),
        ("--flags=-g,-d", "DIRECT DELIVERY"),
    ] {
        let out = loopback::command(
            &["explain", "message", "queryMsgById", options, "--output=json"],
            "127.0.0.1:1",
        )
        .output()
        .await
        .unwrap();
        assert!(out.status.success());
        let data: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(data["data"]["effects"][0]["risk"], expected, "{data}");
    }
}

#[tokio::test]
async fn scoped_reads_require_the_returned_topic_and_physical_offset() {
    for (case, topic) in [(Case::Normal, "Other"), (Case::WrongOffset, "Orders")] {
        let (out, requests) = run_case(&["-c", "east"], topic, 70, case).await;
        assert!(!out.contains("Message Body"));
        assert_eq!(requests.iter().map(|cmd| cmd.code()).collect::<Vec<_>>(), [105, 33]);
    }
}

#[tokio::test]
async fn lmq_lookup_checks_the_parent_dispatch_member_and_physical_offset() {
    let dispatched = |destinations, offset| Case::Dispatched {
        destinations,
        lite: Some("vip"),
        offset,
    };
    let record = dispatched(VIP, 7);
    for (requested, scope) in [("Orders", "east"), (VIP, "Orders")] {
        let (out, calls) = query(requested, &["-c", scope, "-p", "false"], "Orders", 0, record).await;
        assert!(out.contains("Topic: Orders") && out.contains("Physical Offset: 7"));
        assert_eq!(calls.iter().map(|r| r.code()).collect::<Vec<_>>(), [105, 33]);
        assert_eq!(calls[0].ext_field("topic"), Some("Orders"));
    }
    let options = ["-c", "Orders"];
    for (topic, case) in [
        ("Orders", dispatched("%LMQ%$Orders$vip-extra", 7)),
        ("Orders", dispatched("%LMQ%$Orders$other", 7)),
        ("Orders", Case::Normal),
        ("Payments", record),
        ("Orders", dispatched(VIP, 8)),
        (
            "Orders",
            Case::Dispatched {
                destinations: VIP,
                lite: Some("other"),
                offset: 7,
            },
        ),
    ] {
        for mode in [&[][..], RESEND, DIRECT] {
            let (out, calls) = query(VIP, &[&options[..], mode].concat(), topic, 70, case).await;
            assert!(out.is_empty());
            assert_eq!(calls.iter().map(|r| r.code()).collect::<Vec<_>>(), [105, 33]);
        }
    }
}

#[tokio::test]
async fn lmq_rejects_invalid_queue_and_parent_pairs_before_lookup() {
    for (requested, options) in [
        (VIP, &["-c", "Payments"][..]),
        ("%LMQ%123", &[]),
        ("%LMQ%$Orders$", &["-c", "Orders"]),
        ("%LMQ%123,%LMQ%456", &["-c", "Orders"]),
        ("%LMQ%123", &["-c", "%LMQ%456"]),
    ] {
        let (out, calls) = query(requested, options, "Orders", 64, Case::Normal).await;
        assert!(out.is_empty() && calls.is_empty());
    }
}

#[tokio::test]
async fn lmq_direct_delivery_preserves_the_verified_logical_topic() {
    let record = Case::Dispatched {
        destinations: VIP,
        lite: Some("vip"),
        offset: 7,
    };
    let (out, calls) = query(
        VIP,
        &["-c", "Orders", "-g", "billing", "-d", "client-a"],
        "Orders",
        0,
        record,
    )
    .await;
    assert!(out.contains("CR_SUCCESS"));
    let direct: Vec<_> = calls.iter().filter(|r| r.code() == 309).collect();
    assert_eq!(direct.len(), 1);
    assert_eq!(direct[0].ext_field("topic"), Some(VIP));
    assert_eq!(direct[0].ext_field("clientId"), Some("client-a"));
    assert!(!calls.iter().any(|r| matches!(r.code(), 10 | 310)));
}

#[tokio::test]
async fn lmq_scope_survives_a_parent_named_like_a_legacy_charset() {
    let record = Case::Dispatched {
        destinations: "%LMQ%123",
        lite: None,
        offset: 7,
    };
    let (out, calls) = query("%LMQ%123", &["-c", "ASCII", "-p", "false"], "ASCII", 0, record).await;
    assert!(out.contains("Topic: ASCII"));
    assert_eq!(calls.iter().map(|r| r.code()).collect::<Vec<_>>(), [105, 33]);
    assert_eq!(calls[0].ext_field("topic"), Some("ASCII"));
}

#[tokio::test]
async fn lmq_parent_alone_does_not_select_a_resend_destination() {
    let record = Case::Dispatched {
        destinations: "%LMQ%123,%LMQ%456",
        lite: None,
        offset: 7,
    };
    let (out, calls) = query("Orders", RESEND, "Orders", 64, record).await;
    assert!(out.is_empty());
    assert_eq!(calls.iter().map(|r| r.code()).collect::<Vec<_>>(), [33]);
}

#[tokio::test]
async fn lmq_resend_targets_only_the_selected_destination_on_the_physical_parent() {
    for (requested, destinations, lite) in [
        (VIP, VIP, Some("vip")),
        ("%LMQ%456", "%LMQ%123,%LMQ%456,%LMQ%789", None),
    ] {
        let case = Case::Dispatched {
            destinations,
            lite,
            offset: 7,
        };
        let (out, calls) = query(requested, &["-c", "Orders", "-s", "true"], "Orders", 0, case).await;
        assert!(out.contains("SEND_OK"));
        let sends: Vec<_> = calls.iter().filter(|r| matches!(r.code(), 10 | 310)).collect();
        assert_eq!(sends.len(), 1);
        let send = sends[0];
        assert_eq!(send.ext_field("topic").or_else(|| send.ext_field("b")), Some("Orders"));
        assert_eq!(send.get_body().unwrap().as_ref(), PAYLOAD);
        let props = send.ext_field("properties").or_else(|| send.ext_field("i")).unwrap();
        assert_eq!(
            Properties::get_from_text(props, MessageConst::PROPERTY_INNER_MULTI_DISPATCH),
            Some(requested)
        );
        assert_eq!(
            Properties::get_from_text(props, MessageConst::PROPERTY_LITE_TOPIC),
            lite
        );
        assert_eq!(
            Properties::get_from_text(props, MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET),
            None
        );
    }
}

#[tokio::test]
async fn scoped_resends_require_an_unambiguous_route_and_master_before_lookup() {
    let options = ["-s", "true", "-c", "east"];
    for case in [Case::NoMaster, Case::DuplicateName, Case::DuplicateAddress] {
        let (_, requests) = run_case(&options, "Orders", 70, case).await;
        assert_eq!(requests.iter().map(|cmd| cmd.code()).collect::<Vec<_>>(), [105]);
    }
    let (_, requests) = run(&options, "Orders", 0).await;
    let send = requests.iter().find(|cmd| matches!(cmd.code(), 10 | 310)).unwrap();
    assert_eq!(send.ext_field("queueId").or_else(|| send.ext_field("e")), Some("0"));
}

#[tokio::test]
async fn direct_delivery_requires_a_push_client_and_a_successful_result() {
    for case in [Case::NonPush, Case::Unacknowledged] {
        let (out, requests) = run_case(DIRECT, "Orders", 70, case).await;
        assert!(out.is_empty());
        assert_eq!(
            requests.iter().filter(|cmd| cmd.code() == 309).count(),
            usize::from(matches!(case, Case::Unacknowledged))
        );
    }
}

#[tokio::test]
async fn delivery_preserves_permission_denials_without_leaking_remote_details() {
    for code in [33, 105, 307, 309] {
        let (out, requests) = run_case(DIRECT, "Orders", 77, Case::Denied(code)).await;
        assert!(out.is_empty());
        assert_eq!(requests.last().unwrap().code(), code);
    }
}
