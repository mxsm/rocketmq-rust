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

use std::sync::Arc;
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::net::TcpListener;

use crate::core::broker_lag::{BrokerLagQueryAdmin, GroupLag, QueryBrokerLagRequest};
use crate::core::query::{AdminQueryFailureCode, AdminQuerySource};
use crate::read_client_adapter::{
    ClientRuntime, ClientRuntimeConfig, ReadAdminBuilder, ReadAdminSession, TelemetryHandle,
};
use crate::test_server::serve_optional;

fn with_client<F: AsyncFnOnce(&Arc<ClientRuntime>)>(check: F) {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("broker-lag"))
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

async fn session(runtime: &Arc<ClientRuntime>, ns: &TcpListener) -> ReadAdminSession {
    ReadAdminBuilder::new(runtime.clone())
        .namesrv_addr(ns.local_addr().unwrap().to_string())
        .vip_channel_enabled(false)
        .timeout_millis(5_000)
        .build_and_start()
        .await
        .unwrap()
}

fn stats(broker: &str, topic: &str, offset: i64) -> serde_json::Value {
    let key = json!({"topic":topic,"brokerName":broker,"queueId":0}).to_string();
    json!({"consumeTps":0.0,"offsetTable":{(key):{
        "brokerOffset":offset,"consumerOffset":4,"pullOffset":0,"lastTimestamp":0
    }}})
}

fn batch(broker: &str) -> RemotingCommand {
    let body = json!({
        "consumeStatsList":[
            {"busy":[stats(broker, "Orders", 9),stats(broker, "Events", 7)]},
            {"caught-up":[stats(broker,"Orders",4)]},
            {"idle":[]}
        ],"totalDiff":8,"totalInflightDiff":0
    });
    RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&body).unwrap())
}

fn verify_batch(command: &RemotingCommand) {
    assert_eq!(command.code(), 317);
    assert_eq!(command.ext_field("isOrder").unwrap(), "false");
}

#[test]
fn three_brokers_cost_three_calls_and_distinguish_unknown_absent_and_zero() {
    with_client(async |runtime| {
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let c = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut session = session(runtime, &ns).await;
        let brokers = [("a", &a), ("b", &b), ("c", &c)]
            .into_iter()
            .map(|(name, socket)| (name.to_owned(), socket.local_addr().unwrap().to_string()))
            .collect();
        let groups = ["busy", "caught-up", "idle"].map(str::to_owned).into();
        let request = QueryBrokerLagRequest::try_new(brokers, groups, Duration::from_secs(1)).unwrap();
        let mut remaining = 3;
        let (mut ca, mut cb, mut cc) = (0, 0, 0);
        let result = tokio::select! {
            _ = serve_optional(&ns, |_| panic!("unexpected NameServer lookup")) => unreachable!(),
            _ = serve_optional(&a, |cmd| { verify_batch(cmd); ca+=1; Some(batch("a")) }) => unreachable!(),
            _ = serve_optional(&b, |cmd| { verify_batch(cmd); cb+=1; Some(batch("b")) }) => unreachable!(),
            _ = serve_optional(&c, |cmd| { verify_batch(cmd); cc+=1; None }) => unreachable!(),
            result = session.query_broker_lag(&request, &mut remaining) => result.unwrap(),
            _ = tokio::time::sleep(Duration::from_secs(8)) => panic!("query stalled"),
        };
        session.shutdown().await;
        assert_eq!((ca, cb, cc, remaining), (1, 1, 1, 0));
        assert!(result.partial);
        assert_eq!(result.source_failures.len(), 1);
        let failure = &result.source_failures[0];
        assert_eq!(failure.logical_target(), "c");
        assert_eq!(failure.source(), AdminQuerySource::ConsumerStatistics);
        assert_eq!(failure.code(), AdminQueryFailureCode::Timeout);
        let rows: Vec<_> = result
            .data
            .iter()
            .map(|row| (row.broker_name.as_str(), row.consumer_group.as_str(), row.lag))
            .collect();
        use GroupLag::{Known, NoOffsets, Unknown};
        assert_eq!(
            rows,
            [
                ("a", "busy", Known(8)),
                ("a", "caught-up", Known(0)),
                ("a", "idle", NoOffsets),
                ("b", "busy", Known(8)),
                ("b", "caught-up", Known(0)),
                ("b", "idle", NoOffsets),
                ("c", "busy", Unknown),
                ("c", "caught-up", Unknown),
                ("c", "idle", Unknown),
            ]
        );
    });
}

#[derive(Clone, Copy, Debug)]
enum Reply {
    Unsupported,
    Oversized,
    PermissionDenied,
    Malformed,
}

#[test]
fn only_size_and_unsupported_fall_back_and_only_with_sufficient_budget() {
    with_client(async |runtime| {
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut session = session(runtime, &ns).await;
        for (reply, initial, expected) in [
            (Reply::Unsupported, 3, 3),
            (Reply::Oversized, 3, 3),
            (Reply::Unsupported, 2, 1),
            (Reply::Oversized, 0, 0),
            (Reply::PermissionDenied, 3, 1),
            (Reply::Malformed, 3, 1),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let brokers = [("a".to_owned(), listener.local_addr().unwrap().to_string())].into();
            let groups = ["busy", "idle"].map(str::to_owned).into();
            let request = QueryBrokerLagRequest::try_new(brokers, groups, Duration::from_secs(3)).unwrap();
            let mut remaining = initial;
            let mut codes = Vec::new();
            let respond = |cmd: &RemotingCommand| {
                use rocketmq_protocol::protocol::EncodedFrame;
                codes.push(cmd.code());
                let response = match codes.len() {
                    1 => {
                        verify_batch(cmd);
                        match reply {
                            Reply::Oversized => {
                                // The decoder must reject a frame one byte over the limit
                                // as soon as its four-byte length arrives.
                                let limit = rocketmq_transport::api::FrameLimits::java_compatibility().max_frame_bytes;
                                let declared = (limit + 1 - 4) as u32;
                                return Some(bytes::Bytes::copy_from_slice(&declared.to_be_bytes()));
                            }
                            Reply::Unsupported => RemotingCommand::create_response_command_with_code(3),
                            Reply::PermissionDenied => RemotingCommand::create_response_command_with_code(16),
                            Reply::Malformed => {
                                RemotingCommand::create_response_command_with_code(0).set_body(b"invalid".to_vec())
                            }
                        }
                    }
                    2 | 3 => {
                        assert_eq!(cmd.code(), 208);
                        let group = cmd.ext_field("consumerGroup").unwrap();
                        let body = match group {
                            "busy" => stats("a", "Orders", 9),
                            "idle" => json!({"consumeTps":0.0,"offsetTable":{}}),
                            _ => panic!("unexpected group"),
                        };
                        RemotingCommand::create_response_command_with_code(0)
                            .set_body(serde_json::to_vec(&body).unwrap())
                    }
                    _ => panic!("unexpected extra read"),
                };
                Some(
                    EncodedFrame::from_command(response.set_opaque(cmd.opaque()))
                        .unwrap()
                        .into_bytes(),
                )
            };
            let result = tokio::select! {
                _ = serve_optional(&ns, |_| panic!("unexpected route lookup")) => unreachable!(),
                _ = crate::test_server::serve_frames(&listener, respond) => unreachable!(),
                result = session.query_broker_lag(&request, &mut remaining) => result,
                _ = tokio::time::sleep(Duration::from_secs(8)) => panic!("fallback stalled"),
            };
            assert_eq!(codes.len(), expected, "{reply:?} {codes:?} {result:?}");
            assert_eq!(initial - remaining, expected);
            if expected == 3 {
                let result = result.unwrap();
                assert!(!result.partial);
                assert_eq!(result.data[0].lag, GroupLag::Known(5));
                assert_eq!(result.data[1].lag, GroupLag::NoOffsets);
            } else if initial < 3 {
                assert_eq!(result.unwrap_err().field(), Some("remaining_calls"));
            } else {
                assert!(result.is_err());
            }
        }
        session.shutdown().await;
    });
}

#[test]
fn cancellation_before_the_ninth_broker_charges_only_eight_started_requests() {
    with_client(async |runtime| {
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut session = session(runtime, &ns).await;
        let mut sockets = Vec::new();
        for _ in 0..9 {
            sockets.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let brokers = sockets
            .iter()
            .enumerate()
            .map(|(i, socket)| (format!("broker-{i}"), socket.local_addr().unwrap().to_string()))
            .collect();
        let request =
            QueryBrokerLagRequest::try_new(brokers, ["busy".to_owned()].into(), Duration::from_secs(30)).unwrap();
        let (sent, mut arrived) = tokio::sync::mpsc::channel(9);
        let servers = futures::future::join_all(sockets.iter().enumerate().map(|(index, listener)| {
            let sent = sent.clone();
            serve_optional(listener, move |cmd| {
                verify_batch(cmd);
                sent.try_send(index).unwrap();
                None
            })
        }));
        let mut remaining = 9;
        tokio::select! {
            _ = servers => unreachable!(),
            _ = session.query_broker_lag(&request,&mut remaining) => panic!("all replies withheld"),
            _ = async {
                let mut seen = std::collections::BTreeSet::new();
                for _ in 0..8 {
                    assert!(seen.insert(arrived.recv().await.unwrap()));
                }
                assert_eq!(seen,(0..8).collect());
            } => {}
            _ = tokio::time::sleep(Duration::from_secs(8)) => panic!("did not start eight concurrent requests"),
        }
        assert_eq!(remaining, 1);
        session.shutdown().await;
        let error = session.query_broker_lag(&request, &mut remaining).await.unwrap_err();
        assert_eq!(error.failure(), crate::core::AdminFailure::SessionClosed);
        assert_eq!(remaining, 1);
    });
}

#[test]
fn a_fallback_never_spends_the_budget_of_another_broker() {
    with_client(async |runtime| {
        use crate::core::broker_lag::BROKER_LAG_BUDGET_WARNING;
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut session = session(runtime, &ns).await;
        let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let brokers = [("a", &a), ("b", &b)]
            .into_iter()
            .map(|(name, socket)| (name.to_owned(), socket.local_addr().unwrap().to_string()))
            .collect();
        let groups = ["busy", "idle"].map(str::to_owned).into();
        let request = QueryBrokerLagRequest::try_new(brokers, groups, Duration::from_secs(3)).unwrap();
        let mut remaining = 3;
        let result = tokio::select! {
            _ = serve_optional(&a,|cmd| {
                verify_batch(cmd);
                Some(RemotingCommand::create_response_command_with_code(3))
            }) => unreachable!(),
            _ = serve_optional(&b,|cmd| {verify_batch(cmd);Some(batch("b"))}) => unreachable!(),
            result = session.query_broker_lag(&request,&mut remaining) => result.unwrap(),
        };
        session.shutdown().await;
        assert_eq!(remaining, 1);
        assert!(result.partial);
        assert!(result.warnings.iter().any(|w| w == BROKER_LAG_BUDGET_WARNING));
        assert_eq!(result.source_failures.len(), 1);
        assert_eq!(result.source_failures[0].logical_target(), "a");
        assert_eq!(
            result.data.iter().map(|r| r.lag).collect::<Vec<_>>(),
            [
                GroupLag::Unknown,
                GroupLag::Unknown,
                GroupLag::Known(8),
                GroupLag::NoOffsets
            ]
        );
        let serialized = serde_json::to_string(&result).unwrap();
        assert!(!serialized.contains("127.0.0.1") && !serialized.contains("secret-marker"));
    });
}

#[test]
fn malformed_and_denied_replies_are_distinct_from_timeouts() {
    with_client(async |runtime| {
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut session = session(runtime, &ns).await;
        let mut sockets = Vec::new();
        for _ in 0..4 {
            sockets.push(TcpListener::bind("127.0.0.1:0").await.unwrap());
        }
        let brokers = sockets
            .iter()
            .enumerate()
            .map(|(i, socket)| (format!("b{i}"), socket.local_addr().unwrap().to_string()))
            .collect();
        let groups = ["busy".to_owned()].into();
        let request = QueryBrokerLagRequest::try_new(brokers, groups, Duration::from_secs(3)).unwrap();
        let servers = futures::future::join_all(sockets.iter().enumerate().map(|(i, listener)| {
            serve_optional(listener, move |cmd| {
                verify_batch(cmd);
                let response = RemotingCommand::create_response_command_with_code(0);
                Some(match i {
                    0 => batch("b0"),
                    1 => response.set_body(b"malformed".to_vec()),
                    2 => response,
                    _ => RemotingCommand::create_response_command_with_code(16),
                })
            })
        }));
        let mut remaining = 8;
        let result = tokio::select! {
            _ = servers => unreachable!(),
            result = session.query_broker_lag(&request, &mut remaining) => result.unwrap(),
        };
        session.shutdown().await;
        assert_eq!(remaining, 4);
        assert_eq!(result.data[0].lag, GroupLag::Known(8));
        assert!(result.data[1..].iter().all(|row| row.lag == GroupLag::Unknown));
        let codes = result
            .source_failures
            .iter()
            .map(|failure| (failure.logical_target(), failure.code()))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(codes["b1"], AdminQueryFailureCode::InvalidResponse);
        assert_eq!(codes["b2"], AdminQueryFailureCode::InvalidResponse);
        assert_eq!(codes["b3"], AdminQueryFailureCode::PermissionDenied);
    });
}
