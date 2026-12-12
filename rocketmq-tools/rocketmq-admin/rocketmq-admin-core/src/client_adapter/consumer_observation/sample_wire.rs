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

//! Production read-only session against two bounded, scoped loopback servers.

use bytes::BytesMut;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;
use crate::read_client_adapter::{ClientRuntime, ClientRuntimeConfig, ReadAdminBuilder, TelemetryHandle};

async fn serve(listener: &TcpListener, respond: impl FnMut(&RemotingCommand) -> RemotingCommand) {
    use futures::stream::{FuturesUnordered, StreamExt};
    // The SDK may connect an idle channel before opening the request channel.
    // Scope both connections to this future, including when the test is cancelled.
    let responder = &RefCell::new(respond);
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
                            let response = responder.borrow_mut()(&command).set_opaque(command.opaque()).set_remark("remote-secret-marker");
                            stream.write_all(&EncodedFrame::from_command(response).unwrap().into_bytes()).await.unwrap();
                        }
                    }
                });
            }
            _ = sockets.next(), if !sockets.is_empty() => {}
        }
    }
}

#[test]
fn session_pins_every_rpc_and_verifies_zero_without_synthesizing_a_commit() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("queue-sample"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    owner.block_on(check(&runtime));
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

async fn check(runtime: &std::sync::Arc<ClientRuntime>) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = broker.local_addr().unwrap().to_string();
    let endpoint = ns.local_addr().unwrap().to_string();
    let pins = DoctorRequest::try_new(
        endpoint.clone(),
        "east".into(),
        "probe".into(),
        BTreeMap::from([("b00".into(), address.clone())]),
    )
    .unwrap();
    let request = QueueSampleRequest::try_new("east", "billing", "Orders", 100).unwrap();
    for vip in [false, true] {
        let mut session = ReadAdminBuilder::new(runtime.clone())
            .namesrv_addr(&endpoint)
            .vip_channel_enabled(vip)
            .instance_name(format!("queue-sample-{vip}"))
            .build_and_start()
            .await
            .unwrap();
        if vip {
            assert!(session.sample_queues(&pins, &request, pending()).await.is_err());
        } else {
            let member =
                json!({"brokerName":"b00","cluster":"east","brokerAddrs":{"0":address},"enableActingMaster":false});
            let queue = json!({"brokerName":"b00","readQueueNums":4,"writeQueueNums":1,"perm":6,"topicSysFlag":0});
            let route = json!({"brokerDatas":[member],"queueDatas":[queue],"filterServerTable":{}});
            let info = json!({"brokerAddrTable":{"b00":member},"clusterAddrTable":{"east":["b00"]}});
            let mut names = Vec::new();
            let mut calls = Vec::new();

            let nameserver_reply = |cmd: &RemotingCommand| {
                names.push(cmd.code());
                let body = match (cmd.code(), names.len()) {
                    (106, 1) => &info,
                    (105, n @ (2 | 3)) => {
                        assert_eq!(
                            cmd.ext_field("topic").unwrap(),
                            if n == 2 { "%RETRY%billing" } else { "Orders" }
                        );
                        &route
                    }
                    _ => panic!("unexpected NameServer request"),
                };
                RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(body).unwrap())
            };
            let broker_reply = |cmd: &RemotingCommand| {
                calls.push(cmd.code());
                assert!(calls.len() <= 9);
                assert_eq!(cmd.ext_field("topic").unwrap(), "Orders");
                if cmd.code() != 30 {
                    assert_eq!(cmd.ext_field("consumerGroup").unwrap(), "billing");
                }
                if cmd.code() == 208 {
                    return RemotingCommand::create_response_command_with_code(0)
                        .set_body(stats("b00", 4, 0, 0).encode_java_compatible().unwrap());
                }
                let code = match cmd.code() {
                    14 => {
                        assert_eq!(cmd.ext_field("setZeroIfNotFound").unwrap(), "false");
                        match cmd.ext_field("queueId").unwrap() {
                            "0" => 0,
                            "1" => 22,
                            "2" => 16,
                            "3" => 3,
                            _ => panic!("unexpected queue"),
                        }
                    }
                    30 => 0,
                    _ => panic!("unexpected broker request"),
                };
                let mut reply = RemotingCommand::create_response_command_with_code(code);
                if code == 0 {
                    reply.add_ext_field("offset", "0");
                }
                reply
            };
            let report = tokio::select! {
                _ = serve(&ns, nameserver_reply) => unreachable!(),
                _ = serve(&broker, broker_reply) => unreachable!(),
                result = session.sample_queues(&pins, &request, pending()) => result.unwrap(),
                _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("sample did not stop"),
            };
            assert_eq!(names, [106, 105, 105], "{report:?}");
            assert_eq!(calls, [208, 14, 30, 14, 30, 14, 30, 14, 30]);
            assert_eq!(
                report.total_reads(),
                SampleReads {
                    attempted: 12,
                    succeeded: 9
                }
            );
            assert_eq!(report.queues[0].lag(), Some(0));
            assert_eq!(report.queues[1].commit, CommitEvidence::Uncommitted);
            assert_eq!(report.queues[2].commit, CommitEvidence::Unknown);
            assert_eq!(report.queues[3].commit, CommitEvidence::Unknown);
            assert_eq!(report.failures[0].kind, Failure::Denied);
            assert_eq!(report.failures[1].kind, Failure::Unsupported);
            assert_eq!(report.state, SampleState::Partial);
            let view = format!("{report:?}");
            assert!(!view.contains("127.0.0.1") && !view.contains("remote-secret-marker"));
        }
        session.shutdown().await;
        assert!(session.sample_queues(&pins, &request, pending()).await.is_err());
    }
}
