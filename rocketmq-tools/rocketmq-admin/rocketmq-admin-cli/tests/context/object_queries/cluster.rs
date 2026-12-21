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

//! A signed NameServer and pinned masters. Refuse unrecognized RPCs and unsafe group reads.

use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use futures::future::join_all;
use rocketmq_model::message::{StoredMessage, SysFlag};
use rocketmq_protocol::message::frame::encode_frame;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use rocketmq_protocol::protocol::body::process_queue_info::ProcessQueueInfo;
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpSocket};
use tokio::process::Command;

use super::super::{Fixture, REFERENCES, lag::serve_frames, verify};

const MASTERS: [&str; 10] = [
    "broker-a", "broker-b", "broker-c", "broker-d", "broker-e", "broker-f", "broker-g", "broker-h", "broker-i",
    "broker-j",
];
pub(super) const CLIENT: &str = "host@orders#7";
pub(super) const SECOND_COMMIT: i64 = 1_700_000_000_123;

#[derive(PartialEq, Eq, Clone, Copy)]
pub(super) enum Case {
    Healthy,
    Different,
    GroupOnlyOnA,
    Down,
    /// Broker B is registered with its replica only, as during a failover.
    NoMaster,
    EmptyQueue,
    ManyGroups,
}

#[derive(Clone, Copy)]
pub(super) enum Outcome {
    Complete,
    Partial,
    Invalid,
    NotFound,
    Failed,
}

impl Outcome {
    fn status_and_exit(self, allow_unknown: bool) -> (&'static str, i32) {
        match self {
            Self::Complete => ("complete", 0),
            Self::Partial => ("partial", if allow_unknown { 0 } else { 70 }),
            Self::Invalid => ("invalid", 64),
            Self::NotFound => ("not_found", 66),
            Self::Failed => ("failed", 70),
        }
    }
}

pub(super) struct Cluster {
    fixture: Fixture,
    nameserver: TcpListener,
    brokers: Vec<TcpListener>,
    _stopped: Option<TcpSocket>,
    addresses: Vec<SocketAddr>,
    groups: Vec<String>,
    case: Case,
}

pub(super) struct Run {
    pub(super) result: Value,
    pub(super) discovery: Vec<i32>,
    pub(super) calls: Vec<Vec<i32>>,
}

impl Run {
    fn check_envelope(&self, operation: &str, status: &str) {
        let result = &self.result;
        assert_eq!(result["schema"], "rocketmq.admin/v1");
        assert_eq!(result["operation"], operation);
        assert_eq!(result["status"], status, "{operation}");
        let coverage = &result["coverage"];
        for key in ["expectedSources", "observedSources"] {
            assert!(
                coverage.get(key).is_some_and(|v| v.is_null() || v.is_u64()),
                "{coverage}"
            );
        }
        assert!(coverage["truncated"].is_boolean());
        assert_eq!(result["warnings"], json!([]));
        let failures = result["failures"].as_array().unwrap();
        let unknown = result["unknown"].as_array().unwrap();
        let next = result["next"].as_array().unwrap();
        assert_eq!(!unknown.is_empty(), status == "partial");
        for item in unknown {
            for key in ["subject", "reason"] {
                assert!(item[key].as_str().is_some_and(|s| !s.trim().is_empty()), "{item}");
            }
        }
        if matches!(status, "complete" | "partial") {
            assert!(failures.is_empty());
            assert_eq!(result["scope"]["context"], "east-test");
            assert_eq!(result["scope"]["cluster"], "EastTestCluster");
            assert_eq!(result["scope"]["registered"], true);
            let data = &result["data"];
            assert!(data["unmatched"].is_u64());
            let matched = data["matched"].as_u64().unwrap();
            assert!(matched <= self.rows().len() as u64);
            if status == "complete" {
                assert_eq!(matched, self.rows().len() as u64);
            }
        } else {
            assert!(!failures.is_empty());
            assert!(result["error"].as_str().is_some_and(|s| !s.is_empty()));
            assert_eq!(result.get("data"), Some(&Value::Null));
            assert!(next.is_empty());
        }
        for hint in next {
            assert_eq!(hint["effect"], "read");
            assert!(hint["why"].as_str().is_some_and(|s| !s.trim().is_empty()));
            let argv = hint["argv"].as_array().unwrap();
            assert!(argv.iter().all(Value::is_string));
            assert_eq!(argv[0], "rocketmq-rs");
            assert!(
                argv.windows(2)
                    .any(|args| args[0] == "--context" && args[1] == "east-test")
            );
            assert!(argv.iter().any(|arg| arg == "--context-file"));
        }
    }

    pub(super) fn rows(&self) -> &[Value] {
        self.result["data"]["rows"].as_array().unwrap()
    }

    pub(super) fn row(&self, address: &str) -> &Value {
        self.rows()
            .iter()
            .find(|r| r["address"] == address)
            .unwrap_or_else(|| panic!("missing {address} in {:?}", self.result))
    }
}

impl Cluster {
    pub(super) async fn new(case: Case) -> Self {
        let count = if case == Case::ManyGroups { MASTERS.len() } else { 2 };
        let nameserver = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut brokers = Vec::new();
        for _ in 0..count - usize::from(case == Case::Down) {
            brokers.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let mut addresses = brokers
            .iter()
            .map(|peer| peer.local_addr().unwrap())
            .collect::<Vec<_>>();
        // Reserve the unavailable master's port without listening. Parallel
        // tests cannot accidentally revive it while the CLI reconnects.
        let stopped = (case == Case::Down).then(|| {
            let socket = TcpSocket::new_v4().unwrap();
            socket.bind(SocketAddr::from(([127, 0, 0, 1], 0))).unwrap();
            addresses.push(socket.local_addr().unwrap());
            socket
        });
        let masters = addresses
            .iter()
            .zip(MASTERS)
            .map(|(addr, name)| format!(r#"{name} = "{addr}""#))
            .collect::<Vec<_>>()
            .join(", ");
        let config = format!(
            r#"[contexts.east-test]
expected_cluster = "EastTestCluster"
nameserver = "{}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ {masters} }}
{REFERENCES}"#,
            nameserver.local_addr().unwrap()
        );
        let fixture = Fixture::new(&config);
        let groups = if case == Case::ManyGroups {
            (0..500).map(|i| format!("orders-{i}")).collect()
        } else {
            vec!["orders".into()]
        };
        Self {
            fixture,
            nameserver,
            brokers,
            _stopped: stopped,
            addresses,
            groups,
            case,
        }
    }

    pub(super) fn physical_id(&self) -> String {
        format!("7F000001{:08X}{:016X}", self.addresses[0].port(), 42)
    }

    pub(super) async fn run(&self, args: &[&str], outcome: Outcome) -> Run {
        let (status, exit) = outcome.status_and_exit(args.contains(&"--allow-unknown"));
        let (text, discovery, calls) = self.invoke(args, exit).await;
        let result: Value = serde_json::from_str(&text).unwrap_or_else(|_| panic!("invalid JSON for {args:?}"));
        assert_eq!(result["exitCode"], exit, "{args:?}");
        let run = Run {
            result,
            discovery,
            calls,
        };
        run.check_envelope(args[0], status);
        run
    }

    pub(super) async fn invoke(&self, args: &[&str], exit: i32) -> (String, Vec<i32>, Vec<Vec<i32>>) {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        command.kill_on_drop(true).args(args);
        if !args.contains(&"--context") {
            command
                .args(["--context", "east-test", "--context-file"])
                .arg(&self.fixture.file);
        }
        if !args.iter().any(|arg| arg.starts_with("--output")) {
            command.args(["--output", "json"]);
        }
        command
            .env_remove("NAMESRV_ADDR")
            .env_remove("ROCKETMQ_ADMIN_CONTEXT")
            .env("ROCKETMQ_ADMIN_CEILING", "read")
            .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
            .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
            .env("DOCTOR_TEST_TOKEN", "token-secret-marker");

        let mut discovery = Vec::new();
        let mut calls = vec![Vec::new(); self.brokers.len()];
        let output = tokio::select! {
            child = command.output() => child.unwrap(),
            _ = serve_frames(&self.nameserver, &mut discovery, 24, |request, _| {
                if request.code() == 224 {
                    assert_eq!(request.ext_field("cluster"), Some("EastTestCluster"));
                }
                Some(response(self.names(request.code())))
            }) => unreachable!(),
            _ = join_all(self.brokers.iter().zip(calls.iter_mut()).enumerate().map(|(index, (peer, seen))| {
                serve_frames(peer, seen, 24, move |request, _| {
                    assert_ne!(request.code(),352,"a read must not create a group on Java Brokers");
                    Some(self.broker(index, request))
                })
            })) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("query stalled {args:?}"),
        };
        let text = verify(output, exit);
        assert!(!text.contains("127.0.0.1") && !text.contains(&self.physical_id()));
        (text, discovery, calls)
    }

    fn names(&self, code: i32) -> Value {
        let broker = |i: usize| {
            let id = if self.case == Case::NoMaster && i == 1 {
                "1"
            } else {
                "0"
            };
            json!({
                "cluster":"EastTestCluster", "brokerName":MASTERS[i], "enableActingMaster":false,
                "brokerAddrs":{(id):self.addresses[i].to_string()}
            })
        };
        match code {
            206 => panic!("a global inventory can include unrelated clusters"),
            224 => {
                let mut topics = vec!["Orders".to_owned(), "%DLQ%orders".to_owned()];
                topics.extend(self.groups.iter().map(|name| format!("%RETRY%{name}")));
                json!({"topicList":topics})
            }
            105 => {
                let queues = |i: usize| {
                    json!({
                        "brokerName":MASTERS[i],"readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0
                    })
                };
                json!({"brokerDatas":[broker(0),broker(1)], "queueDatas":[queues(0),queues(1)],"filterServerTable":{}})
            }
            106 => json!({"clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]},
                "brokerAddrTable":{"broker-a":broker(0),"broker-b":broker(1)}}),
            _ => panic!("unexpected NameServer RPC {code}"),
        }
    }

    fn broker(&self, index: usize, request: &RemotingCommand) -> RemotingCommand {
        let queue = match request.code() {
            202 => queue_key(index, request.ext_field("topic").unwrap()),
            _ => queue_key(index, "Orders"),
        };
        let read_queues = if self.case == Case::Different && index == 1 {
            2
        } else {
            1
        };
        let topic = |name: &str| {
            json!({"topicName":name,"readQueueNums":read_queues,"writeQueueNums":1,"perm":6,
            "topicFilterType":"SINGLE_TAG","topicSysFlag":0,"order":false,
            "attributes":{"message.type":"NORMAL"}})
        };
        let group = json!({"groupName":"orders","consumeEnable":true,"subscriptionDataSet":[
            {"topic":"Orders","expressionType":"TAG","expression":"*","version":0}
        ]});
        let version = json!({"counter":1,"timestamp":1,"stateVersion":0});
        let subscription = json!({"classFilterMode":false,"topic":"Orders","subString":"*",
            "tagsSet":[],"codeSet":[],"subVersion":1,"expressionType":"TAG"});
        let stats = || {
            json!({"consumeTps":1.0,"offsetTable":{(queue.clone()):{
                "brokerOffset":12006,"consumerOffset":5,"pullOffset":6,
                "lastTimestamp":if index==0 { SECOND_COMMIT-1 } else { SECOND_COMMIT }
            }}})
        };
        let body = match request.code() {
            21 => json!({"topicConfigTable":{
                "Orders":topic("Orders"), "%RETRY%orders":topic("%RETRY%orders"), "%DLQ%orders":topic("%DLQ%orders")
            },"dataVersion":version}),
            28 => {
                let ratio = if index == 0 { "0.7" } else { "0.9" };
                json!({"table":{"brokerVersionDesc":"V5_3_1","commitLogDiskRatio":ratio,"brokerRole":"ASYNC_MASTER"}})
            }
            33 => {
                assert_eq!(index, 0);
                assert_eq!(request.ext_field("offset"), Some("42"));
                return message(self.addresses[0]);
            }
            201 => {
                let groups = match self.case {
                    Case::GroupOnlyOnA if index == 1 => json!({}),
                    Case::ManyGroups => self
                        .groups
                        .iter()
                        .map(|name| (name.clone(), json!({"groupName":name,"consumeEnable":true})))
                        .collect::<serde_json::Map<_, _>>()
                        .into(),
                    _ => json!({"orders":group,"fresh":{"groupName":"fresh","consumeEnable":false,"retryMaxTimes":7}}),
                };
                json!({"subscriptionGroupTable":groups,"forbiddenTable":{},"dataVersion":version})
            }
            202 if self.case == Case::EmptyQueue => {
                json!({"topicPutTps":0.0,"offsetTable":{(queue):{"minOffset":0,"maxOffset":0,"lastUpdateTimestamp":0}}})
            }
            202 => {
                json!({"topicPutTps":1.0,"offsetTable":{(queue):{
                    "minOffset":0,"maxOffset":12006,"lastUpdateTimestamp":SECOND_COMMIT
                }}})
            }
            203 => json!({"connectionSet":[{"clientId":CLIENT,"clientAddr":"loopback","language":"RUST",
                "version":rocketmq_model::version::CURRENT_VERSION.ordinal() as i32}],
                "subscriptionTable":{"Orders":subscription}}),
            208 => stats(),
            300 if request.ext_field("topic") == Some("%DLQ%orders") => json!({"groupList":[]}),
            300 => json!({"groupList":["orders"]}),
            307 => {
                let process = ProcessQueueInfo {
                    commit_offset: 5,
                    ..Default::default()
                };
                json!({"properties":{"PROP_CLIENT_VERSION":"V5_3_1","PROP_CONSUME_TYPE":"CONSUME_PASSIVELY",
                    "PROP_CONSUMER_START_TIMESTAMP":"1700000000000","private":"secret-marker"},
                    "subscriptionSet":[subscription],"mqTable":{(queue_key(0,"Orders")):process,(queue_key(1,"Orders")):process}})
            }
            317 => {
                let observation = stats();
                let groups = self
                    .groups
                    .iter()
                    .map(|group| json!({(group):[&observation]}))
                    .collect::<Vec<_>>();
                json!({"consumeStatsList":groups,"totalDiff":self.groups.len()*12001,"totalInflightDiff":self.groups.len()})
            }
            321 => {
                assert_eq!(request.ext_field("topic"), Some("Orders"));
                assert_eq!(request.ext_field("index"), Some("5"));
                assert_eq!(request.ext_field("count"), Some("1"));
                assert!(request.ext_field("consumerGroup").is_none());
                json!({"minQueueIndex":0,"maxQueueIndex":12006,"queueData":[
                    {"physicOffset":42,"physicSize":100,"tagsCode":0,"eval":false}]})
            }
            351 => topic("Orders"),
            907 => json!(HARuntimeInfo {
                master: true,
                ..Default::default()
            }),
            code => panic!("unexpected Broker RPC {code}"),
        };
        let mut reply = response(body);
        if request.code() == 351 {
            reply.add_ext_field("topicVersion", (index + 1).to_string());
        }

        reply
    }
}

fn queue_key(index: usize, topic: &str) -> String {
    json!({"topic":topic,"brokerName":MASTERS[index],"queueId":0}).to_string()
}

fn response(body: Value) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&body).unwrap())
}

fn message(endpoint: SocketAddr) -> RemotingCommand {
    let mut message = StoredMessage {
        topic: "Orders".into(),
        body: Some(Bytes::from_static(b"invalid-compression-secret-marker")),
        ..Default::default()
    };
    message.meta.queue_id = 0;
    message.meta.store_host = endpoint.into();
    message.meta.store_timestamp = SECOND_COMMIT;
    message.meta.queue_offset = 5;
    message.meta.commit_log_offset = 42;
    message.meta.sys_flag = SysFlag::from_bits(1);
    message.properties.set("UNIQ_KEY", "uid-secret-marker").unwrap();
    let mut body = BytesMut::new();
    encode_frame(&message, &mut body).unwrap();
    RemotingCommand::create_response_command_with_code(0).set_body(body.freeze())
}
