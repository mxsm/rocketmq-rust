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

//! Exercise the preview binary, including physical ID verification, against
//! two masters that can both host queue 0. Only one owns the stored frame.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::process::Output;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_model::message::StoredMessage;
use rocketmq_model::utils::message_utils::build_message_id;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::message::frame::encode_frame;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

const A: &str = "broker-east-a";
const B: &str = "broker-east-b";
const NS: &str = "nameserver";
const CLUSTER: &str = "BillingEast";
const GROUP: &str = "ledger-workers";
const TOPIC: &str = "InvoiceCreated";
const PHYSICAL: i64 = 123_456;
const OFFSET: i64 = 42;

type Rpc = (&'static str, i32);
const DISCOVER: Rpc = (NS, 106);
const LOOKUP: Rpc = (A, 33);
// With no business Topic, only the independent group reads remain.
const GROUP_ONLY: &[Rpc] = &[DISCOVER, LOOKUP, (A, 201), (B, 201), (A, 203), (B, 203)];
const TOPIC_READS: &[Rpc] = &[(NS, 105), (A, 208), (B, 208), (A, 202), (B, 202)];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Waiting,
    Consumed,
    Disagree,
    OwnerEmpty,
    Ordered,
    Missing,
    StoreError,
}

fn command(args: &[&str]) -> Command {
    let mut cli = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    cli.kill_on_drop(true)
        .args(args)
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

fn why(target: &str, group: &str) -> Command {
    command(&["why", target, "--group", group, "--all", "--output=json"])
}

fn addr(listener: &TcpListener) -> SocketAddr {
    listener.local_addr().unwrap()
}

fn target(listener: &TcpListener) -> String {
    format!("msg/{}", build_message_id(addr(listener), PHYSICAL))
}

fn reply(body: Value) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
}

struct Cluster {
    ns: TcpListener,
    a: TcpListener,
    b: TcpListener,
    replica: TcpListener,
}

impl Cluster {
    async fn new() -> Self {
        async fn bind() -> TcpListener {
            TcpListener::bind("127.0.0.1:0").await.unwrap()
        }
        Self {
            ns: bind().await,
            a: bind().await,
            b: bind().await,
            replica: bind().await,
        }
    }

    fn live(&self) -> Command {
        let mut cli = why(&target(&self.a), GROUP);
        cli.arg("-n").arg(addr(&self.ns).to_string());
        cli
    }

    fn nameserver(&self, request: RemotingCommand, case: Case) -> RemotingCommand {
        let broker = |name, listener: &TcpListener| {
            let mut endpoints = json!({"0":addr(listener)});
            if name == A {
                endpoints["1"] = json!(addr(&self.replica));
            }
            json!({"brokerName":name,"cluster":CLUSTER,"brokerAddrs":endpoints,"enableActingMaster":false})
        };
        let a = broker(A, &self.a);
        let b = broker(B, &self.b);
        match RequestCode::from(request.code()) {
            RequestCode::GetBrokerClusterInfo => reply(json!({
                "clusterAddrTable":{(CLUSTER):[A,B]}, "brokerAddrTable":{(A):a,(B):b}
            })),
            RequestCode::GetRouteinfoByTopic => {
                assert_eq!(request.ext_field("topic"), Some(TOPIC));
                let queues = [A, B].map(|name| {
                    json!({
                        "brokerName":name,"readQueueNums":4,"writeQueueNums":4,"perm":if case == Case::Ordered {0} else {6},"topicSysFlag":0
                    })
                });
                reply(json!({"brokerDatas":[a,b],"queueDatas":queues,"filterServerTable":{}}))
            }
            code => panic!("unexpected NameServer RPC {code:?}"),
        }
    }

    fn frame(&self, case: Case) -> RemotingCommand {
        match case {
            Case::Missing => {
                return RemotingCommand::create_response_command_with_code(ResponseCode::QueryNotFound.to_i32());
            }
            Case::StoreError => {
                return RemotingCommand::create_response_command_with_code(ResponseCode::SystemError.to_i32());
            }
            _ => {}
        }
        let mut msg = StoredMessage {
            topic: TOPIC.into(),
            body: Some(Bytes::from_static(b"body-secret-marker")),
            ..Default::default()
        };
        msg.meta.store_host = addr(&self.a).into();
        msg.meta.store_timestamp = 1_700_000_000_000;
        msg.meta.queue_offset = OFFSET;
        msg.meta.commit_log_offset = PHYSICAL;
        msg.properties.set("KEYS", "key-secret-marker").unwrap();
        msg.properties.set("UNIQ_KEY", "uid-secret-marker").unwrap();
        let mut frame = BytesMut::new();
        encode_frame(&msg, &mut frame).unwrap();
        RemotingCommand::create_success_response_command().set_body(frame.freeze())
    }

    fn broker(&self, name: &str, request: RemotingCommand, case: Case) -> RemotingCommand {
        let queue = json!({"topic":TOPIC, "brokerName":name, "queueId":0}).to_string();
        match RequestCode::from(request.code()) {
            RequestCode::ViewMessageById => {
                assert_eq!(name, A);
                assert_eq!(request.ext_field("offset").unwrap(), PHYSICAL.to_string());
                self.frame(case)
            }
            RequestCode::GetAllSubscriptionGroupConfig => reply(json!({
                "subscriptionGroupTable":{(GROUP):{"groupName":GROUP,"consumeEnable":case != Case::Ordered}},
                "forbiddenTable":{},"dataVersion":{"counter":1,"timestamp":1,"stateVersion":0}
            })),
            RequestCode::GetConsumerConnectionList => {
                assert_eq!(request.ext_field("consumerGroup"), Some(GROUP));
                if case == Case::Ordered {
                    return RemotingCommand::create_response_command_with_code(
                        ResponseCode::ConsumerNotOnline.to_i32(),
                    );
                }
                reply(json!({
                    "connectionSet":[{"clientId":"client-secret-marker","clientAddr":"loopback","language":"RUST","version":1}],
                    "consumeType":"CONSUME_PASSIVELY","messageModel":"CLUSTERING","subscriptionTable":{}
                }))
            }
            RequestCode::GetConsumeStats => {
                assert_eq!(request.ext_field("topic"), Some(TOPIC));
                assert_eq!(request.ext_field("consumerGroup"), Some(GROUP));
                if case == Case::Ordered || (case == Case::OwnerEmpty && name == A) {
                    return reply(json!({"consumeTps":0.0,"offsetTable":{}}));
                }
                let passed = case == Case::Consumed || (matches!(case, Case::Disagree | Case::OwnerEmpty) && name == B);
                let offset = OFFSET + i64::from(passed);
                reply(json!({"consumeTps":1.0,"offsetTable":{(queue):{
                    "brokerOffset":50,"consumerOffset":offset,"pullOffset":offset,"lastTimestamp":0
                }}}))
            }
            RequestCode::GetTopicStatsInfo => {
                assert_eq!(request.ext_field("topic"), Some(TOPIC));
                reply(json!({"topicPutTps":0.0,"offsetTable":{(queue):{
                    "minOffset":0,"maxOffset":if case == Case::Ordered {0} else {50},"lastUpdateTimestamp":0
                }}}))
            }
            code => panic!("unexpected Broker RPC {code:?}"),
        }
    }

    async fn run(&self, cli: &mut Command, case: Case, expected: &[Rpc], exit: i32) -> Output {
        let calls = RefCell::new(Vec::new());
        let respond = |peer: &'static str, request: RemotingCommand| {
            let rpc = (peer, request.code());
            assert!(expected.contains(&rpc), "unexpected RPC {rpc:?}");
            calls.borrow_mut().push(rpc);
            if peer == NS {
                self.nameserver(request, case)
            } else {
                self.broker(peer, request, case)
            }
        };
        let serve = async |peer, listener: &TcpListener| {
            if !expected.iter().any(|(name, _)| *name == peer) {
                let _ = listener.accept().await.unwrap();
                panic!("unexpected connection to {peer}");
            }
            loopback::serve(listener, |request| respond(peer, request)).await;
        };
        let output = tokio::select! {
            biased;
            _ = self.replica.accept() => panic!("contacted a replica"),
            _ = serve(NS, &self.ns) => unreachable!(),
            _ = serve(A, &self.a) => unreachable!(),
            _ = serve(B, &self.b) => unreachable!(),
            result = cli.output() => result.unwrap(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("message diagnosis stalled"),
        };
        let ids = cli
            .as_std()
            .get_args()
            .filter_map(|arg| arg.to_str()?.strip_prefix("msg/"))
            .collect::<Vec<_>>();
        for stream in [&output.stdout, &output.stderr] {
            let text = String::from_utf8_lossy(stream);
            assert!(!text.contains("secret-marker") && !text.contains("sensitive-remote-detail"));
            for id in &ids {
                assert!(
                    !text.to_ascii_lowercase().contains(&id.to_ascii_lowercase()),
                    "printed physical message ID"
                );
            }
            for listener in [&self.a, &self.b, &self.replica] {
                assert!(!text.contains(&addr(listener).to_string()), "printed Broker address");
            }
        }
        let mut actual = calls.into_inner();
        let mut expected = expected.to_vec();
        actual.sort_unstable();
        expected.sort_unstable();
        assert_eq!(actual, expected, "{case:?} {output:?}");
        assert_eq!(output.status.code(), Some(exit), "{case:?} {output:?}");
        output
    }

    async fn report(&self, cli: &mut Command, case: Case, expected: &[Rpc], exit: i32) -> Value {
        let output = self.run(cli, case, expected, exit).await;
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["schema"], "rocketmq.admin/v1");
        assert_eq!(report["operation"], "why");
        assert_eq!(report["exitCode"], exit);
        assert!(report["data"].get("message").is_some());
        report
    }
}

fn rules<'a>(report: &'a Value, field: &str) -> Vec<&'a str> {
    report["data"][field]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["rule"].as_str().unwrap())
        .collect()
}

#[tokio::test]
async fn selectors_pins_and_the_whole_call_budget_are_checked_before_reading_the_frame() {
    let c = Cluster::new().await;
    let nameserver = addr(&c.ns).to_string();
    let id = target(&c.a);
    let mut missing_group = command(&["why", &id, "-n", &nameserver]);
    c.run(&mut missing_group, Case::Waiting, &[], 64).await;
    c.run(c.live().args(["--topic", TOPIC]), Case::Waiting, &[], 64).await;
    c.run(
        why(&target(&c.replica), GROUP).args(["-n", &nameserver]),
        Case::Waiting,
        &[DISCOVER],
        64,
    )
    .await;

    // Discovery, one physical read, one route, then four reads per master.
    let expected = [GROUP_ONLY, TOPIC_READS].concat();
    assert_eq!(expected.len(), 1 + 1 + 1 + 4 * 2);
    c.run(c.live().args(["--max-calls", "10"]), Case::Waiting, &[DISCOVER], 64)
        .await;
    let report = c
        .report(c.live().args(["--max-calls", "11"]), Case::Waiting, &expected, 0)
        .await;
    assert_eq!(report["status"], "complete");
    assert_eq!(report["data"]["group"], GROUP);
    assert_eq!(
        report["data"]["message"],
        json!({"topic":TOPIC,"queueId":0,"offset":OFFSET})
    );
    assert_eq!(rules(&report, "causes"), ["message_waiting"]);
    assert_eq!(
        report["data"]["causes"][0]["evidence"],
        json!(["message_metadata", "consumer_lag"])
    );
    assert!(rules(&report, "ruledOut").contains(&"message_delivered"));
    assert_eq!(report["unknown"], json!([]));
}

#[tokio::test]
async fn only_agreement_across_eligible_masters_settles_delivery() {
    let c = Cluster::new().await;
    let expected = [GROUP_ONLY, TOPIC_READS].concat();
    let passed = c.report(&mut c.live(), Case::Consumed, &expected, 0).await;
    assert_eq!(rules(&passed, "causes"), ["message_delivered"]);
    assert!(rules(&passed, "ruledOut").contains(&"message_waiting"));

    let empty = c.report(&mut c.live(), Case::OwnerEmpty, &expected, 70).await;
    assert_eq!(rules(&empty, "causes"), ["message_position_undetermined"]);

    for (extra, exit) in [(&[][..], 70), (&["--fail-on", "cause"][..], 1)] {
        let mixed = c.report(c.live().args(extra), Case::Disagree, &expected, exit).await;
        assert_eq!(mixed["status"], "partial");
        assert_eq!(rules(&mixed, "causes"), ["message_position_undetermined"]);
        for id in ["message_waiting", "message_delivered"] {
            assert!(!rules(&mixed, "ruledOut").contains(&id));
            assert!(mixed["unknown"].as_array().unwrap().iter().any(|u| u["subject"] == id));
        }
    }
}

#[tokio::test]
async fn all_seven_findings_keep_the_order_reasons_and_evidence_from_mcp() {
    let query = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../rocketmq-ai/rocketmq-mcp-query");
    if !query.join("Cargo.toml").exists() {
        return; // The published CLI crate stands alone.
    }
    let raw = std::fs::read(query.join("tests/fixtures/message_delivery/ordered_findings.json")).unwrap();
    let saved: Value = serde_json::from_slice(&raw).unwrap();
    let expected = saved["root_causes"].as_array().unwrap();
    let c = Cluster::new().await;
    let observed = c
        .report(&mut c.live(), Case::Ordered, &[GROUP_ONLY, TOPIC_READS].concat(), 70)
        .await;
    let causes = observed["data"]["causes"].as_array().unwrap();
    assert_eq!(expected.len(), 7);
    assert_eq!(causes.len(), expected.len());
    for (actual, original) in causes.iter().zip(expected) {
        let reason = original["reasoning"]
            .as_str()
            .unwrap()
            .replace("broker-a", A)
            .replace("broker-b", B)
            .replace("order-service", GROUP)
            .replace("orders", TOPIC);
        assert_eq!(actual["rule"], original["rule_id"]);
        assert_eq!(actual["evidence"], original["evidence_refs"]);
        assert_eq!(actual["reason"], reason);
    }
}

#[tokio::test]
async fn store_failure_does_not_prove_message_absence_or_trigger_topic_reads() {
    let c = Cluster::new().await;
    let failed = c.report(&mut c.live(), Case::StoreError, GROUP_ONLY, 70).await;
    assert_eq!(failed["status"], "partial");
    assert_eq!(failed["data"]["group"], GROUP);
    assert!(failed["data"]["message"].is_null());
    assert!(rules(&failed, "causes").is_empty());
    assert!(!rules(&failed, "ruledOut").contains(&"message_not_found"));
    assert!(
        failed["unknown"]
            .as_array()
            .unwrap()
            .iter()
            .any(|u| u["subject"] == "message_not_found")
    );

    let missing = c.report(&mut c.live(), Case::Missing, GROUP_ONLY, 0).await;
    assert_eq!(missing["status"], "complete");
    assert!(missing["data"]["message"].is_null());
    assert_eq!(rules(&missing, "causes"), ["message_not_found"]);
    assert_eq!(missing["unknown"], json!([]));
}

#[cfg(unix)]
#[tokio::test]
async fn captured_message_and_redacted_pair_replay_the_same_offsets_without_connections() {
    use std::fs::{self, DirBuilder};
    use std::os::unix::fs::DirBuilderExt;
    use std::path::PathBuf;

    struct Scratch(PathBuf);
    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
    let path = std::env::temp_dir()
        .canonicalize()
        .unwrap()
        .join(format!("why-message-{}", uuid::Uuid::new_v4()));
    DirBuilder::new().mode(0o700).create(&path).unwrap();
    let home = Scratch(path);
    let source = home.0.join("private.rmqrec");
    let packed = home.0.join("packed.rmqrec");
    let c = Cluster::new().await;
    let id = target(&c.a);
    let mut record = command(&["record", &id, "--group", GROUP, "--once", "-n"]);
    record.arg(addr(&c.ns).to_string()).arg("-o").arg(&source);
    // A recording also captures the independent get of this same message.
    let capture = [GROUP_ONLY, TOPIC_READS, &[LOOKUP]].concat();
    c.run(&mut record, Case::Waiting, &capture, 0).await;
    let saved = c
        .report(why(&id, GROUP).arg("--at").arg(&source), Case::Waiting, &[], 0)
        .await;
    assert_eq!(saved["data"]["group"], GROUP);
    assert_eq!(saved["data"]["message"]["topic"], TOPIC);
    assert_eq!(rules(&saved, "causes"), ["message_waiting"]);
    assert!(saved["scope"]["recordedAt"].is_string());

    let mut pack = command(&["record", "pack"]);
    pack.arg(&source).args(["--redact", "-o"]).arg(&packed);
    c.run(&mut pack, Case::Waiting, &[], 0).await;
    let archive = fs::read_to_string(&packed).unwrap();
    for original in [
        CLUSTER,
        GROUP,
        TOPIC,
        A,
        B,
        id.strip_prefix("msg/").unwrap(),
        "127.0.0.1",
        "secret-marker",
        "sensitive-remote-detail",
    ] {
        assert!(!archive.contains(original), "original identifier in pack");
    }
    let mut lines = archive.lines();
    let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    let round: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
    assert_eq!(round["rpc_calls"], capture.len());
    let alias = header["targets"][0].as_str().unwrap();
    let group = header["message_group"].as_str().unwrap();
    assert!(alias.starts_with("msg/"));
    let replay = c
        .report(why(alias, group).arg("--at").arg(&packed), Case::Waiting, &[], 0)
        .await;
    assert_eq!(replay["data"]["group"], group);
    assert_eq!(replay["data"]["message"]["queueId"], 0);
    assert_eq!(replay["data"]["message"]["offset"], OFFSET);
    assert_eq!(rules(&replay, "causes"), rules(&saved, "causes"));
    assert_eq!(rules(&replay, "ruledOut"), rules(&saved, "ruledOut"));
}
