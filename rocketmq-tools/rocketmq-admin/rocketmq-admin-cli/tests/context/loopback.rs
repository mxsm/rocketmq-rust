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

//! A real CLI process speaks only the three approved RPCs to loopback sockets.
use std::time::Duration;

use bytes::BytesMut;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::{Fixture, REFERENCES, machine, settings, verify};

pub(super) async fn serve(
    listener: &TcpListener,
    seen: &mut Vec<i32>,
    signed: bool,
    reply: impl Fn(i32) -> Option<(i32, Value)>,
) {
    loop {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut input = BytesMut::new();
        while stream.read_buf(&mut input).await.unwrap() != 0 {
            while let Some(command) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                seen.push(command.code());
                assert!(seen.len() <= 2);
                let headers = command.ext_fields();
                assert_eq!(headers.is_some_and(|h| h.contains_key("Signature")), signed);
                if command.code() == 105 {
                    assert!(headers.is_some_and(|h| h.get("topic").is_some_and(|name| name.as_str() == "Orders")));
                }
                let Some((code, body)) = reply(command.code()) else {
                    std::future::pending::<()>().await;
                    return;
                };
                let response = RemotingCommand::create_response_command_with_code(code)
                    .set_opaque(command.opaque())
                    .set_remark("backend-secret-marker")
                    .set_body(serde_json::to_vec(&body).unwrap());
                stream
                    .write_all(&EncodedFrame::from_command(response).unwrap().into_bytes())
                    .await
                    .unwrap();
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Scenario {
    Complete,
    Denied(i32),
    Replica,
    TopicMissing,
    MissingMaster,
    #[cfg(unix)]
    LateInterrupt,
}

async fn check(scenario: Scenario, signed: bool, json: bool) {
    let denied = match scenario {
        Scenario::Denied(code) => Some(code),
        _ => None,
    };

    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let fixture = Fixture::new(&(settings(&addr(&ns), &addr(&a), &addr(&b)) + if signed { REFERENCES } else { "" }));
    let broker = |name: &str, listener: &TcpListener| json!({"cluster":"EastTestCluster","brokerName":name,"brokerAddrs":{"0":addr(listener)},"enableActingMaster":false});
    let queue = |name: &str| json!({"brokerName":name,"readQueueNums":4,"writeQueueNums":4,"perm":6,"topicSysFlag":0});
    let namespace = |code| {
        if scenario == Scenario::TopicMissing && code == 105 {
            return (17, json!({}));
        }

        let mut body = match code {
            106 => json!({"brokerAddrTable":{"broker-a":broker("broker-a",&a),"broker-b":broker("broker-b",&b)},
                "clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]}}),
            105 => json!({"brokerDatas":[broker("broker-a",&a),broker("broker-b",&b)],
                "queueDatas":[queue("broker-a"),queue("broker-b")],"filterServerTable":{}}),
            _ => panic!("unexpected NameServer request {code}"),
        };
        if scenario == Scenario::MissingMaster && code == 106 {
            body["brokerAddrTable"]["broker-b"]["brokerAddrs"] = json!({"1":addr(&b)});
        }
        (if Some(code) == denied { 16 } else { 0 }, body)
    };
    let runtime = |code| {
        assert_eq!(code, 28);
        (
            0,
            json!({"table":{"bootTimestamp":"1","sensitive":"stats-secret-marker"}}),
        )
    };
    let (mut discovery, mut first, mut second) = (Vec::new(), Vec::new(), Vec::new());
    let mut command =
        tokio::process::Command::from(fixture.command(&["doctor", "--context", "east-test", "--verbose"]));
    if json {
        command.arg("--output=json");
    }
    command
        .kill_on_drop(true)
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker");
    let child = command.spawn().unwrap();
    #[cfg(unix)]
    let pid = rustix::process::Pid::from_raw(child.id().unwrap() as i32).unwrap();
    let other = |code| {
        let (_, mut body) = runtime(code);
        if scenario == Scenario::Replica {
            body["table"]["brokerRole"] = json!("SLAVE");
        }
        (if Some(code) == denied { 16 } else { 0 }, body)
    };

    // All three server futures are scoped to this select. No listener or task
    // survives the child and the outer deadline also bounds a failed startup.
    let output = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::select! {
            result = child.wait_with_output() => result.unwrap(),
            _ = serve(&ns,&mut discovery,signed,|code|Some(namespace(code))) => unreachable!(),
            _ = serve(&a,&mut first,signed,|code|Some(runtime(code))) => unreachable!(),
            _ = serve(&b,&mut second,signed,|code|{
                #[cfg(unix)]
                if scenario==Scenario::LateInterrupt {
                    rustix::process::kill_process(pid,rustix::process::Signal::INT).unwrap();
                    return None;
                }
                Some(other(code))
            }) => unreachable!(),
        }
    })
    .await
    .unwrap();
    if denied == Some(106) || scenario == Scenario::MissingMaster {
        assert_eq!(discovery, [106]);
    } else {
        assert_eq!(discovery, [106, 105]);
    }
    if matches!(denied, Some(106 | 105)) || matches!(scenario, Scenario::TopicMissing | Scenario::MissingMaster) {
        assert!(first.is_empty() && second.is_empty());
    } else {
        assert_eq!(first, [28]);
        assert_eq!(second, [28]);
    }

    let (status, exit) = match scenario {
        Scenario::Complete => ("complete", 0),
        Scenario::Denied(_) => ("denied", 77),
        Scenario::Replica => ("partial", 70),
        Scenario::TopicMissing => ("not_found", 66),
        Scenario::MissingMaster => ("failed", 70),
        #[cfg(unix)]
        Scenario::LateInterrupt => ("cancelled", 130),
    };
    if json {
        let value = machine(output, exit);
        assert_eq!(value["status"], status);
        assert_eq!(value["data"]["writeAccess"], "not_tested");
        assert_eq!(value["data"]["probeMessagesSent"], "0");
        match scenario {
            Scenario::Complete => {
                assert_eq!(value["coverage"]["observedSources"], 2);
                assert_eq!(value["failures"], json!([]));
            }
            Scenario::Denied(_) => assert_eq!(value["warnings"], json!(["permission_denied"])),
            Scenario::TopicMissing => {
                assert_eq!(value["data"]["succeeded"], 1);
                assert_eq!(value["failures"][0]["stage"], "route");
            }
            Scenario::MissingMaster => {
                assert_eq!(value["data"]["attempted"], 1);
                assert_eq!(value["data"]["route"], "not_checked");
                let failures = value["failures"].as_array().unwrap();
                assert!(failures.iter().any(|f| f["target"] == "broker-b"));
                assert!(failures.iter().all(|f| f["stage"] == "identity"));
            }
            #[cfg(unix)]
            Scenario::LateInterrupt => {
                assert_eq!(value["coverage"]["observedSources"], 1);
                assert_eq!(value["data"]["identity"], "passed");
                assert_eq!(value["data"]["route"], "passed");
                assert_eq!(value["data"]["masters"]["broker-a"], "passed");
                assert_eq!(value["data"]["masters"]["broker-b"], "interrupted");
                assert_eq!(value["data"]["attempted"], 4);
                assert_eq!(value["data"]["succeeded"], 3);
                assert_eq!(value["failures"][0]["target"], "broker-b");
            }
            Scenario::Replica => {
                assert_eq!(
                    value["coverage"],
                    json!({"expectedSources":2,"observedSources":1,"truncated":false})
                );
                assert_eq!(value["data"]["succeeded"], 4);
                assert_eq!(
                    value["failures"],
                    json!([{"target":"broker-b","stage":"runtime","retryable":false}])
                );
                let sample: Value =
                    serde_json::from_str(include_str!("../../schema/examples/doctor-partial.json")).unwrap();
                assert_eq!(value, sample);
            }
        }
    } else {
        let text = verify(output, exit);
        assert!(text.contains("NOT TESTED") && text.contains("Probe messages sent  0"));
        assert_eq!(text.contains("PERMISSION DENIED"), denied.is_some());
        if scenario == Scenario::Denied(28) {
            assert!(text.contains("1 of 2 expected masters") && text.contains("3 successful"));
            assert!(text.contains("broker-b") && text.contains("[Incomplete]"));
        } else if scenario == Scenario::Complete {
            assert!(text.contains("[Matched]") && text.contains("2 of 2 expected masters"));
            assert!(text.contains("4 of 4 attempted, 4 successful"));
        }
    }
}

#[tokio::test]
async fn machine_coverage_is_verified_masters_not_successful_rpcs() {
    for scenario in [
        Scenario::Complete,
        Scenario::Denied(28),
        Scenario::Replica,
        Scenario::TopicMissing,
    ] {
        check(scenario, false, true).await;
    }
}

#[tokio::test]
async fn missing_before_route_is_an_identity_failure() {
    check(Scenario::MissingMaster, false, true).await;
}

#[cfg(unix)]
#[tokio::test]
async fn interrupt_during_second_master_keeps_first_master_evidence() {
    check(Scenario::LateInterrupt, false, true).await;
}

#[tokio::test]
async fn doctor_only_reads_expected_targets_with_isolated_credentials() {
    check(Scenario::Complete, false, false).await;
    check(Scenario::Complete, true, false).await;
}

#[tokio::test]
async fn doctor_reports_denial_at_each_source_without_sending_a_probe() {
    for code in [106, 105, 28] {
        check(Scenario::Denied(code), false, false).await;
    }
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn required_tls_starts_with_a_handshake_and_never_retries_in_plaintext() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config = settings(
        &ns.local_addr().unwrap().to_string(),
        "a.example.test:10911",
        "b.example.test:10911",
    );
    let fixture = Fixture::new(&config.replace("disabled", "required"));
    let mut command = tokio::process::Command::from(fixture.command(&["doctor", "--context", "east-test"]));
    command.kill_on_drop(true);
    let mut handshakes = 0;
    let output = tokio::time::timeout(Duration::from_secs(12), async {
        tokio::select! {
            result = command.output() => result.unwrap(),
            _ = async {
                loop {
                    let (mut stream,_) = ns.accept().await.unwrap();
                    let mut prefix = [0; 3];
                    stream.read_exact(&mut prefix).await.unwrap();
                    assert_eq!(prefix[..2],[0x16,0x03]);
                    handshakes += 1;
                    // Deliberately terminate the handshake before an RPC.
                }
            } => unreachable!(),
        }
    })
    .await
    .unwrap();
    assert!(handshakes >= 1);
    assert!(matches!(output.status.code(), Some(70 | 75)));
    assert!(String::from_utf8_lossy(&output.stdout).contains("[Incomplete]"));
}

// Hold the first response until timeout or interrupt. The interrupt is sent only
// to our child after its first request, never to the shell's process group.
#[tokio::test]
async fn unfinished_read_has_one_terminal_document() {
    for interrupt in [false, true] {
        if interrupt && !cfg!(unix) {
            continue;
        }
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let fixture = Fixture::new(&settings(
            &ns.local_addr().unwrap().to_string(),
            "a.example.test:10911",
            "b.example.test:10911",
        ));
        let mut command =
            tokio::process::Command::from(fixture.command(&["doctor", "--context", "east-test", "--output=json"]));
        command
            .kill_on_drop(true)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let child = command.spawn().unwrap();
        let output = tokio::time::timeout(Duration::from_secs(12), async {
            let (mut stream, _) = ns.accept().await.unwrap();
            let mut input = BytesMut::new();
            let first = loop {
                assert_ne!(stream.read_buf(&mut input).await.unwrap(), 0);
                if let Some(frame) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                    break frame;
                }
            };
            assert_eq!(first.code(), 106);
            #[cfg(unix)]
            if interrupt {
                use rustix::process::{Pid, Signal, kill_process};
                kill_process(Pid::from_raw(child.id().unwrap() as i32).unwrap(), Signal::INT).unwrap();
            }
            child.wait_with_output().await.unwrap()
        })
        .await
        .unwrap();
        if interrupt {
            let value = machine(output, 130);
            assert_eq!(value["status"], "cancelled");
            assert_eq!(value["data"]["identity"], "interrupted");
            assert_eq!(value["data"]["route"], "not_checked");
            assert_eq!(value["data"]["masters"]["broker-a"], "not_checked");
            assert_eq!(value["data"]["attempted"], 1);
            assert_eq!(value["data"]["succeeded"], 0);
            assert!(value["coverage"]["observedSources"].is_null());
        } else {
            let value = machine(output, 75);
            assert_eq!(value["status"], "timeout");
            assert_eq!(value["failures"][0]["retryable"], true);
            assert_eq!(value["data"]["attempted"], 1);
        }
    }
}
