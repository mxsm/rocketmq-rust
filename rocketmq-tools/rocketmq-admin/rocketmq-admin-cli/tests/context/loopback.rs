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

use super::{Fixture, REFERENCES, settings, verify};

async fn serve(listener: &TcpListener, seen: &mut Vec<i32>, signed: bool, reply: impl Fn(i32) -> (i32, Value)) {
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
                let (code, body) = reply(command.code());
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

async fn check(denied: Option<i32>, signed: bool) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let fixture = Fixture::new(&(settings(&addr(&ns), &addr(&a), &addr(&b)) + if signed { REFERENCES } else { "" }));
    let broker = |name: &str, listener: &TcpListener| json!({"cluster":"EastTestCluster","brokerName":name,"brokerAddrs":{"0":addr(listener)},"enableActingMaster":false});
    let queue = |name: &str| json!({"brokerName":name,"readQueueNums":4,"writeQueueNums":4,"perm":6,"topicSysFlag":0});
    let namespace = |code| {
        let body = match code {
            106 => json!({"brokerAddrTable":{"broker-a":broker("broker-a",&a),"broker-b":broker("broker-b",&b)},
                "clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]}}),
            105 => json!({"brokerDatas":[broker("broker-a",&a),broker("broker-b",&b)],
                "queueDatas":[queue("broker-a"),queue("broker-b")],"filterServerTable":{}}),
            _ => panic!("unexpected NameServer request {code}"),
        };
        (if Some(code) == denied { 16 } else { 0 }, body)
    };
    let runtime = |code| {
        assert_eq!(code, 28);
        (
            0,
            json!({"table":{"bootTimestamp":"1","sensitive":"stats-secret-marker"}}),
        )
    };
    let other = |code| {
        let (_, body) = runtime(code);
        (if Some(code) == denied { 16 } else { 0 }, body)
    };

    let (mut discovery, mut first, mut second) = (Vec::new(), Vec::new(), Vec::new());
    let mut command =
        tokio::process::Command::from(fixture.command(&["doctor", "--context", "east-test", "--verbose"]));
    command
        .kill_on_drop(true)
        .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
        .env("DOCTOR_TEST_SECRET", "acl-secret-marker")
        .env("DOCTOR_TEST_TOKEN", "token-secret-marker");
    // All three server futures are scoped to this select. No listener or task
    // survives the child and the outer deadline also bounds a failed startup.
    let output = tokio::time::timeout(Duration::from_secs(15), async {
        tokio::select! {
            result = command.output() => result.unwrap(),
            _ = serve(&ns,&mut discovery,signed,namespace) => unreachable!(),
            _ = serve(&a,&mut first,signed,runtime) => unreachable!(),
            _ = serve(&b,&mut second,signed,other) => unreachable!(),
        }
    })
    .await
    .unwrap();
    let text = verify(output, if denied.is_some() { 77 } else { 0 });
    assert!(text.contains("NOT TESTED") && text.contains("Probe messages sent  0"));
    assert_eq!(text.contains("PERMISSION DENIED"), denied.is_some());
    if denied == Some(106) {
        assert_eq!(discovery, [106]);
    } else {
        assert_eq!(discovery, [106, 105]);
    }
    if matches!(denied, Some(106 | 105)) {
        assert!(first.is_empty() && second.is_empty());
    } else {
        assert_eq!(first, [28]);
        assert_eq!(second, [28]);
        if denied.is_some() {
            assert!(text.contains("1 of 2 expected masters") && text.contains("3 successful"));
            assert!(text.contains("broker-b") && text.contains("[Incomplete]"));
        } else {
            assert!(text.contains("[Matched]") && text.contains("2 of 2 expected masters"));
            assert!(text.contains("4 of 4 attempted, 4 successful"));
        }
    }
}

#[tokio::test]
async fn doctor_only_reads_expected_targets_with_isolated_credentials() {
    check(None, false).await;
    check(None, true).await;
}

#[tokio::test]
async fn doctor_reports_denial_at_each_source_without_sending_a_probe() {
    for code in [106, 105, 28] {
        check(Some(code), false).await;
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
