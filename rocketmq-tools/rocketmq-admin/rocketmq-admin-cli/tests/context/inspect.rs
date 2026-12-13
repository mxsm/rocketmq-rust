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

//! Real signed process requests, with binary stored frames and no live cluster.
use std::net::SocketAddr;
use std::process::Stdio;
use std::time::Duration;

use bytes::{Bytes, BytesMut};
use rocketmq_model::message::{StoredMessage, SysFlag};
use rocketmq_protocol::message::frame::encode_frame;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::TcpListener;

use super::{Fixture, REFERENCES, example, lag::serve_frames, machine, settings, verify};

#[path = "inspect/evidence.rs"]
mod evidence;
use evidence::Probe;

const ARGS: &[&str] = &[
    "inspect",
    "message",
    "--context",
    "east-test",
    "--topic",
    "OrderCreated",
];
const KEY: &str = "key-secret-marker";
const ID: &str = "uid-secret-marker";
const TRACE: &str = "RMQ_SYS_TRACE_TOPIC";

#[test]
fn selectors_and_windows_are_local_and_redacted() {
    let fixture = Fixture::new(&(example() + REFERENCES));
    let run = |args: &[&str]| fixture.command(ARGS).args(args).arg("--output=json").output().unwrap();
    for args in [
        &[][..],
        &["--key", KEY, "--unique-id", ID],
        &["--unique-id", ID, "--physical-id", ID],
        &["--key", KEY, "--since", "0s"],
        &["--key", KEY, "--since", "86401s"],
        &["--key", KEY, "--since", "1.5h"],
        &["--key", KEY, "--since", "secret-marker"],
        &["--key", KEY, "--output=ndjson"],
    ] {
        assert!(verify(run(args), 64).is_empty());
    }
    for args in [
        &["--key", " "][..],
        &["--unique-id", "two secret-marker"],
        &["--physical-id", "secret-marker"],
        &["--physical-id", "7F00000100002A9F0000000000000001"],
    ] {
        assert_eq!(machine(run(args), 64)["failures"][0]["stage"], "options");
    }
    for time in ["1s", "30m", "24h"] {
        assert_eq!(
            machine(run(&["--key", KEY, "--since", time]), 64)["failures"][0]["stage"],
            "credentials"
        );
    }
    let help = verify(fixture.command(&["inspect", "message", "--help"]).output().unwrap(), 0);
    assert!(help.contains("--unique-id") && help.contains("24h"));
    for shell in ["bash", "fish", "zsh", "powershell"] {
        let script = verify(fixture.command(&["--generate-completion", shell]).output().unwrap(), 0);
        assert!(
            script.contains("inspect") && script.contains("unique-id") && script.contains("physical-id"),
            "{shell}"
        );
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Case {
    Evidence(Probe),
    Multiple,
    Single,
    Ungrouped,
    Unique,
    Physical,
    WrongTopic,
    WrongPhysical,
    PhysicalFailure,
    Missing,
    Partial,
    Denied,
    MissingTopic,
    Mismatch,
    Many,
    TraceLimit,
    NoTrace,
    Timeout,
    AcrossBrokers,
    Uncommitted,
    Equal,
    Closed,
    #[cfg(unix)]
    Interrupt,
}

fn frame(addr: SocketAddr, offset: i64, at: i64) -> StoredMessage {
    let mut m = StoredMessage {
        topic: "OrderCreated".into(),
        body: Some(Bytes::from_static(b"not-compressed-body-secret-marker")),
        ..Default::default()
    };
    m.meta.queue_id = 4;
    m.meta.store_host = addr.into();
    m.meta.store_timestamp = at;
    m.meta.queue_offset = offset;
    m.meta.commit_log_offset = 42;
    // Any attempt to decompress the application payload must fail.
    m.meta.sys_flag = SysFlag::from_bits(1);
    m.properties.set("KEYS", &format!("other {KEY}")).unwrap();
    m.properties.set("UNIQ_KEY", ID).unwrap();
    m.properties.set("Private", "property-secret-marker").unwrap();
    m
}

fn response(code: i32) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(code)
}
fn encoded(batch: &[StoredMessage]) -> RemotingCommand {
    let mut body = BytesMut::new();
    for m in batch {
        encode_frame(m, &mut body).unwrap();
    }
    let mut reply = response(0).set_body(body.freeze());
    reply
        .add_ext_field("indexLastUpdateTimestamp", "1")
        .add_ext_field("indexLastUpdatePhyoffset", "1");
    reply
}

fn broker_reply(request: &RemotingCommand, case: Case, a: bool, addr: SocketAddr, time: i64) -> RemotingCommand {
    let h = request.ext_fields().unwrap();
    let field = |name: &str| h.get(name).unwrap().as_str();
    let mut m = frame(addr, if a { 11963 } else { 3201 }, if a { time } else { time - 221000 });
    if case == Case::Multiple && !a {
        m.properties.set("UNIQ_KEY", "other-secret-marker").unwrap();
    }
    match request.code() {
        33 => {
            assert!(a);
            assert_eq!(field("offset"), "42");
            if case == Case::PhysicalFailure {
                return response(1);
            }
            if case == Case::WrongTopic {
                m.topic = "Other".into();
            }
            if case == Case::WrongPhysical {
                m.meta.commit_log_offset = 43;
            }
            encoded(&[m])
        }
        12 if field("topic") == TRACE => {
            assert_eq!(field("key"), ID);
            assert_eq!(field("indexType"), "K");
            if case == Case::NoTrace {
                return response(22);
            }
            assert_eq!(case, Case::TraceLimit);
            m.topic = TRACE.into();
            m.meta.sys_flag = SysFlag::from_bits(0);
            m.meta.store_timestamp = time + 5;
            m.properties.set("KEYS", ID).unwrap();
            let wire = format!(
                "SubBefore\x01{}\x01R\x01order-service\x01request\x01{ID}\x010\x02",
                time + 2
            );
            m.body = Some(wire.repeat(129).into());
            encoded(&[m])
        }
        12 => {
            assert_eq!(field("topic"), "OrderCreated");
            assert_eq!(field("maxNum"), "32");
            assert_eq!(
                field("endTimestamp").parse::<i64>().unwrap() - field("beginTimestamp").parse::<i64>().unwrap(),
                1800999
            );
            if case == Case::Unique {
                assert_eq!(field("indexType"), "U");
                assert_eq!(field("_UNIQUE_KEY_QUERY"), "true");
                assert_eq!(field("key"), ID);
                if a {
                    m.properties.set("KEYS", ID).unwrap();
                    m.properties.set("UNIQ_KEY", "different").unwrap();
                }
                return encoded(&[m]);
            }
            assert_eq!(field("key"), KEY);
            assert_eq!(field("indexType"), "K");
            assert!(!h.contains_key("_UNIQUE_KEY_QUERY"));
            if case == Case::Missing {
                return response(22);
            }
            if case == Case::AcrossBrokers {
                let mut rows = Vec::new();
                for _ in 0..17 {
                    m.meta.queue_offset += 1;
                    m.meta.commit_log_offset += 1;
                    rows.push(m.clone());
                }
                return encoded(&rows);
            }
            if !a && case != Case::Multiple {
                return response(match case {
                    Case::Partial => 1,
                    Case::Denied => 16,
                    _ => 22,
                });
            }
            if case == Case::Many {
                return encoded(&vec![m; 33]);
            }
            let mut collision = m.clone();
            collision.properties.set("KEYS", &format!("{KEY}-suffix")).unwrap();
            collision.properties.set("UNIQ_KEY", KEY).unwrap();
            let mut old = m.clone();
            old.meta.store_timestamp = field("beginTimestamp").parse::<i64>().unwrap() + 998;
            encoded(&[collision, old, m.clone(), m])
        }
        14 => {
            assert_eq!(field("consumerGroup"), "order-service");
            assert_eq!(field("topic"), "OrderCreated");
            assert_eq!(field("queueId"), "4");
            assert_eq!(field("setZeroIfNotFound"), "false");
            if case == Case::Uncommitted {
                return response(22);
            }
            let mut commit = response(0);
            commit.add_ext_field(
                "offset",
                if !a {
                    "3240"
                } else if case == Case::Equal {
                    "11963"
                } else {
                    "11800"
                },
            );
            commit
        }
        203 => {
            assert_eq!(field("consumerGroup"), "order-service");
            response(206)
        }
        code => panic!("unexpected broker operation {code}"),
    }
}

fn namespace(case: Case, a: &TcpListener, b: &TcpListener, request: &RemotingCommand) -> Option<RemotingCommand> {
    let addr = |l: &TcpListener| l.local_addr().unwrap();
    let broker = |name: &str, l: &TcpListener| json!({"cluster":"EastTestCluster","brokerName":name,"brokerAddrs":{"0":addr(l).to_string()},"enableActingMaster":false});
    let queue = |name: &str| json!({"brokerName":name,"readQueueNums":5,"writeQueueNums":5,"perm":6,"topicSysFlag":0});

    if case == Case::Timeout {
        return None;
    }
    let body = match request.code() {
        106 => {
            json!({"brokerAddrTable":{"broker-a":broker("broker-a",a),"broker-b":broker("broker-b",b)},"clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]}})
        }
        105 => {
            let topic = request.ext_fields().unwrap().get("topic").unwrap().as_str();
            if (topic == TRACE && !matches!(case, Case::TraceLimit | Case::NoTrace | Case::Evidence(_)))
                || case == Case::MissingTopic
            {
                return Some(response(17));
            }
            assert!(matches!(topic, "OrderCreated" | TRACE));
            let mut route = json!({"brokerDatas":[broker("broker-a",a),broker("broker-b",b)],"queueDatas":[queue("broker-a"),queue("broker-b")],"filterServerTable":{}});
            if case == Case::Mismatch {
                route["brokerDatas"][1]["brokerAddrs"] = json!({"0":addr(a).to_string()});
            }
            route
        }
        code => panic!("unexpected discovery request {code}"),
    };
    Some(response(0).set_body(serde_json::to_vec(&body).unwrap()))
}

async fn run(case: Case, table: bool, exit: i32) -> Value {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |l: &TcpListener| l.local_addr().unwrap();
    let fixture =
        Fixture::new(&(settings(&addr(&ns).to_string(), &addr(&a).to_string(), &addr(&b).to_string()) + REFERENCES));
    let physical = format!("7F000001{:08X}{:016X}", addr(&a).port(), 42);
    let mut command = tokio::process::Command::from(fixture.command(ARGS));
    command
        .current_dir(&fixture.home)
        .kill_on_drop(true)
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker")
        .env("COLUMNS", "54")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if !table {
        command.arg("--output=json");
    }
    if case != Case::Ungrouped {
        command.args(["--group", "order-service"]);
    }
    let is_physical = matches!(
        case,
        Case::Physical
            | Case::WrongTopic
            | Case::WrongPhysical
            | Case::PhysicalFailure
            | Case::Evidence(Probe::WrongPubOffset)
    );
    if is_physical {
        command.args(["--physical-id", &physical]);
    } else if let Case::Evidence(probe) = case {
        command.args(probe.selector());
    } else if case == Case::Unique {
        command.args(["--unique-id", ID]);
    } else {
        command.args(["--key", KEY]);
    }
    let mut reader = if case == Case::Closed {
        let (r, w) = std::io::pipe().unwrap();
        command.stdout(w);
        Some(r)
    } else {
        None
    };
    let child = command.spawn().unwrap();
    #[cfg(unix)]
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    let time = chrono::Utc::now().timestamp_millis() - 2000;
    let (mut names, mut first, mut second) = (vec![], vec![], vec![]);
    let first_reply = |request: &RemotingCommand, _: usize| {
        drop(reader.take());
        #[cfg(unix)]
        if case == Case::Interrupt {
            rustix::process::kill_process(pid, rustix::process::Signal::INT).unwrap();
            return None;
        }
        if let Case::Evidence(probe) = case {
            return Some(probe.reply(request, true, addr(&a), addr(&b), time));
        }
        Some(broker_reply(request, case, true, addr(&a), time))
    };
    let second_reply = |request: &RemotingCommand, _: usize| {
        if let Case::Evidence(probe) = case {
            return Some(probe.reply(request, false, addr(&a), addr(&b), time));
        }
        Some(broker_reply(request, case, false, addr(&b), time))
    };
    let output = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::select! {
            output = child.wait_with_output() => output.unwrap(),
            _ = serve_frames(&ns, &mut names, 3, |req, _| namespace(case, &a, &b, req)) => unreachable!(),
            _ = serve_frames(&a, &mut first, 4, first_reply) => unreachable!(),
            _ = serve_frames(&b, &mut second, 3, second_reply) => unreachable!(),
        }
    })
    .await
    .unwrap();
    assert_eq!(std::fs::read_dir(&fixture.home).unwrap().count(), 1, "no payload files");
    assert!(!String::from_utf8_lossy(&output.stdout).contains(&physical));
    let expected = match case {
        Case::Evidence(probe) => probe.expected(),
        Case::Multiple | Case::Partial | Case::Denied | Case::Many | Case::Missing => (vec![12], vec![12], 2),
        Case::Single | Case::Equal | Case::Uncommitted => (vec![12, 14, 203], vec![12], 3),
        Case::AcrossBrokers => (vec![12], vec![12], 2),
        Case::Timeout => (vec![], vec![], 1),
        Case::NoTrace => (vec![12, 14, 203, 12], vec![12, 12], 3),
        Case::TraceLimit => (vec![12, 14, 203, 12], vec![12], 3),
        Case::Unique => (vec![12], vec![12, 14, 203], 3),
        Case::Physical => (vec![33, 14, 203], vec![], 3),
        Case::WrongTopic | Case::WrongPhysical | Case::PhysicalFailure => (vec![33], vec![], 2),
        Case::MissingTopic | Case::Mismatch => (vec![], vec![], 2),
        Case::Ungrouped => (vec![12], vec![12], 3),
        Case::Closed => (vec![12], vec![], 2),
        #[cfg(unix)]
        Case::Interrupt => (vec![12], vec![], 2),
    };
    assert_eq!((first, second, names.len()), expected, "{case:?} {output:?}");
    if case == Case::Closed {
        assert!(verify(output, 70).is_empty());
        return Value::Null;
    }
    if table {
        let text = verify(output, exit);
        assert!(text.lines().all(|line| line.len() <= 54), "{text}");
        assert!(text.contains("msg-01") && !text.contains("Select a message"));
        return Value::String(text);
    }
    let out = machine(output, exit);
    assert_eq!(out["operation"], "inspect.message");
    out
}

#[tokio::test]
async fn ambiguous_key_returns_only_sorted_masked_candidates() {
    let result = run(Case::Multiple, false, 0).await;
    let data = &result["data"];
    assert!(data["selected"].is_null() && data.get("progress").is_none());
    assert_eq!(data["candidates"][0]["offset"], "11963");
    assert_eq!(data["candidates"][1]["offset"], "3201");
    assert_eq!(data["candidates"].as_array().unwrap().len(), 2);
    assert!(run(Case::Multiple, true, 0).await.as_str().unwrap().contains("msg-02"));
}

#[tokio::test]
async fn only_exact_selected_queue_gets_evidence() {
    for case in [Case::Single, Case::Physical] {
        let out = run(case, false, 0).await;
        assert_eq!(out["data"]["selected"], 1);
        assert_eq!(out["data"]["progress"]["gap"], "163");
        assert_eq!(out["data"]["progress"]["subscription"], "offline");
        assert_eq!(out["data"]["trace"], "topic_missing");
    }
    let b = run(Case::Unique, false, 0).await;
    assert_eq!(b["data"]["progress"]["passed"], true);
    assert_eq!(b["data"]["businessResult"], "unknown");
    assert_eq!(run(Case::Equal, false, 0).await["data"]["progress"]["gap"], "0");
    assert_eq!(
        run(Case::Uncommitted, false, 0).await["data"]["progress"]["commit"],
        "uncommitted"
    );
    assert!(run(Case::Ungrouped, false, 0).await["data"].get("progress").is_none());
    assert!(
        run(Case::Single, true, 0)
            .await
            .as_str()
            .unwrap()
            .contains("163 offsets")
    );
}

#[tokio::test]
async fn incomplete_or_untrusted_lookups_do_not_select() {
    for (case, code) in [
        (Case::WrongTopic, 70),
        (Case::WrongPhysical, 70),
        (Case::PhysicalFailure, 70),
        (Case::Partial, 70),
        (Case::Denied, 77),
        (Case::MissingTopic, 66),
        (Case::Missing, 66),
        (Case::Mismatch, 70),
        (Case::Many, 70),
    ] {
        let result = run(case, false, code).await;
        assert_eq!(result["coverage"]["truncated"], case == Case::Many);
        assert!(result["data"]["selected"].is_null());
    }
    let limit = run(Case::AcrossBrokers, false, 70).await;
    assert_eq!(limit["data"]["candidates"].as_array().unwrap().len(), 32);
    assert_eq!(limit["data"]["lookupTruncated"], true);
    assert!(limit["data"]["selected"].is_null());
    let timeout = run(Case::Timeout, false, 75).await;
    assert_eq!(timeout["failures"][0]["stage"], "identity");
    let missing = run(Case::NoTrace, false, 0).await;
    assert_eq!(missing["data"]["trace"], "not_found");
    let trace = run(Case::TraceLimit, false, 70).await;
    assert_eq!(trace["data"]["traceRecords"], 128);
    assert_eq!(trace["data"]["traceTruncated"], true);
    assert_eq!(trace["data"]["trace"], "consumption_observed");
}

#[tokio::test]
async fn cancellation_stops_new_reads() {
    run(Case::Closed, false, 70).await;
    #[cfg(unix)]
    run(Case::Interrupt, false, 130).await;
}

#[test]
fn each_explicit_pick_reads_only_its_broker_and_current_list() {
    use rocketmq_admin_core::core::security::AdminCredentials;
    use rocketmq_admin_core::read_client_adapter::{
        ClientRuntime, ClientRuntimeConfig, DoctorRequest, ReadAdminBuilder, TelemetryHandle,
        inspect::{Choice, Commit, InspectionRequest, Lookup, Trace},
    };
    use rocketmq_model::common::mq_version::CURRENT_VERSION;
    use rocketmq_protocol::protocol::remoting_command_facade::initialize_remoting_defaults;
    use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};

    initialize_remoting_defaults(CURRENT_VERSION as i32).unwrap();
    let owner = RuntimeOwner::plan(RuntimeConfig::default()).unwrap().build().unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("inspection"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    owner.block_on(async {
        for choice in [
            Choice::Select(1), Choice::Select(2), Choice::Select(0), Choice::Select(3), Choice::Cancelled,
        ] {
            let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = |l: &TcpListener| l.local_addr().unwrap();
            let pins = DoctorRequest::try_new(
                addr(&ns).to_string(),
                "EastTestCluster".into(),
                "Orders".into(),
                [("broker-a".into(), addr(&a).to_string()), ("broker-b".into(), addr(&b).to_string())].into(),
            ).unwrap();
            let request = InspectionRequest::try_new(
                &pins, "OrderCreated", Lookup::Key(KEY.into()), Some("order-service".into()), Duration::from_secs(1800),
            ).unwrap();
            let builder = ReadAdminBuilder::new(runtime.clone())
                .namesrv_addr(pins.nameserver())
                .vip_channel_enabled(false)
                .instance_name(format!("test-{}", addr(&ns).port()))
                .credentials(AdminCredentials::try_new("test", "test", None).unwrap());
            let mut session = Box::pin(builder.build_and_start()).await.unwrap();
            let time = chrono::Utc::now().timestamp_millis() - 1000;
            let (mut names, mut first, mut second) = (vec![], vec![], vec![]);
            let case = Case::Multiple;
            let lookup = Box::pin(session.inspect_message(&pins, &request, |rows| async move {
                assert_eq!(rows.len(), 2);
                assert_eq!((rows[0].offset, rows[1].offset), (11963, 3201));
                choice
            }, std::future::pending()));
            let result = tokio::time::timeout(Duration::from_secs(12), async {
                tokio::select! {
                    r = lookup => r.unwrap(),
                    _ = serve_frames(&ns, &mut names, 3, |req, _| namespace(case, &a, &b, req)) => unreachable!(),
                    _ = serve_frames(&a, &mut first, 3, |r, _| Some(broker_reply(r, case, true, addr(&a), time))) => unreachable!(),
                    _ = serve_frames(&b, &mut second, 3, |r, _| Some(broker_reply(r, case, false, addr(&b), time))) => unreachable!(),
                }
            }).await.unwrap();
            Box::pin(session.shutdown()).await;
            assert!(result.failures.is_empty(), "{result:?}");
            let checked = match choice {
                Choice::Select(1) => Some(11800),
                Choice::Select(2) => Some(3240),
                _ => None,
            };
            assert_eq!(result.commit, checked.map(Commit::Recorded));
            assert_eq!(result.trace, checked.map(|_| Trace::NoTopic));
            assert_eq!(names.len(), if checked.is_some() { 3 } else { 2 });
            assert_eq!(first, if choice == Choice::Select(1) { vec![12,14,203] } else { vec![12] });
            assert_eq!(second, if choice == Choice::Select(2) { vec![12,14,203] } else { vec![12] });
        }
    });
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.shutdown_runtime_blocking().unwrap().is_healthy());
}
