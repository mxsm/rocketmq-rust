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

use std::cell::RefCell;
use std::time::Duration;

use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::net::TcpListener;

use super::*;
use crate::client_adapter::services::topic::TopicUpdateStatus;
use crate::read_client_adapter::{ClientRuntimeConfig, TelemetryHandle};
use crate::test_server::{serve, serve_optional};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Success,
    Refusal,
    LostReply,
    Mixed,
    ServerError,
    CancelBeforeWrite,
    CancelAfterSend,
    MissingMaster,
    OrderDenied,
    OrderLost,
    OrderReadLost,
    Direct,
}

#[test]
fn topic_update_tracks_signed_writes_without_retries_or_lost_rows() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("topic-report"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    for case in [
        Case::Success,
        Case::Refusal,
        Case::LostReply,
        Case::Mixed,
        Case::ServerError,
        Case::CancelBeforeWrite,
        Case::CancelAfterSend,
        Case::MissingMaster,
        Case::OrderDenied,
        Case::OrderLost,
        Case::OrderReadLost,
        Case::Direct,
    ] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

async fn check(runtime: &Arc<ClientRuntime>, case: Case) {
    use TopicUpdateOutcome::*;
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let c = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |l: &TcpListener| l.local_addr().unwrap().to_string();
    let member = |name: &str, l: &TcpListener| json!({"brokerName":name,"cluster":"east","brokerAddrs":{"0":addr(l)},"enableActingMaster":false});
    let mut discovery = json!({
        "brokerAddrTable":{"a":member("a",&a),"b":member("b",&b),"c":member("c",&c)},
        "clusterAddrTable":{"east":["c","a","b"]}
    });
    if case == Case::MissingMaster {
        discovery["brokerAddrTable"]["b"]["brokerAddrs"] = json!({"1":addr(&b)});
    }
    let tracker = TopicUpdateTracker::default();
    let calls = RefCell::new(Vec::new());
    let signed = |command: &RemotingCommand| {
        assert!(command.ext_field("Signature").is_some());
        assert_eq!(command.ext_field("AccessKey"), Some("test-user"));
    };
    let nameserver = |command: &RemotingCommand| {
        signed(command);
        match RequestCode::from(command.code()) {
            RequestCode::GetBrokerClusterInfo => {
                calls.borrow_mut().push("discover");
                Some(
                    RemotingCommand::create_success_response_command()
                        .set_body(serde_json::to_vec(&discovery).unwrap()),
                )
            }
            RequestCode::GetKvConfig if case == Case::OrderReadLost => {
                calls.borrow_mut().push("read-order");
                None
            }
            RequestCode::PutKvConfig => {
                calls.borrow_mut().push("order");
                assert_eq!(command.ext_field("value"), Some("a:3;b:3;c:3"));
                match case {
                    Case::OrderLost => None,
                    Case::OrderDenied => Some(RemotingCommand::create_response_command_with_code(
                        ResponseCode::NoPermission,
                    )),
                    _ => Some(RemotingCommand::create_success_response_command()),
                }
            }
            other => panic!("unexpected NameServer request {other:?}"),
        }
    };
    let write = |name: &'static str, command: &RemotingCommand| {
        signed(command);
        assert_eq!(RequestCode::from(command.code()), RequestCode::UpdateAndCreateTopic);
        assert_eq!(command.ext_field("topic"), Some("Orders"));
        assert_eq!(command.ext_field("writeQueueNums"), Some("3"));
        assert_eq!(command.ext_field("readQueueNums"), Some("2"));
        calls.borrow_mut().push(name);
        match (name, case) {
            ("b", Case::Refusal | Case::Mixed) => Some(RemotingCommand::create_response_command_with_code(
                ResponseCode::NoPermission,
            )),
            ("b", Case::ServerError) => Some(RemotingCommand::create_response_command_with_code(
                ResponseCode::SystemError,
            )),
            ("b", Case::LostReply) | ("c", Case::Mixed) => None,
            ("b", Case::CancelAfterSend) => {
                let snapshot = tracker.cancel().unwrap();
                assert_eq!(snapshot.brokers[0].result.outcome, Applied);
                assert_eq!(snapshot.brokers[1].result.outcome, Unknown);
                assert_eq!(snapshot.brokers[2].result, NOT_SENT);
                Some(RemotingCommand::create_success_response_command())
            }
            _ => Some(RemotingCommand::create_success_response_command()),
        }
    };
    let direct = case == Case::Direct;
    let target = if direct || case == Case::OrderReadLost {
        TopicTarget::Broker(addr(&a).into())
    } else {
        TopicTarget::Cluster("east".into())
    };
    let request = UpdateTopicRequest::try_new("Orders", target, 2, 3, None, Some(!direct), None, None)
        .unwrap()
        .with_optional_namesrv_addr(Some(addr(&ns)));
    let credentials = AdminCredentials::try_new("test-user", "private-test-secret", None).unwrap();
    let mut admin = request
        .admin_builder()
        .timeout_millis(750)
        .client_runtime(runtime.clone())
        .rpc_hook(tracker.hook(Some(&credentials)))
        .build_and_start()
        .await
        .unwrap();
    if case == Case::CancelBeforeWrite {
        assert!(tracker.cancel().is_none());
    }
    let result = tokio::select! {
        biased;
        _=serve_optional(&ns,nameserver)=>unreachable!(),
        _=serve(&a,|cmd| write("a",cmd).unwrap())=>unreachable!(),
        _=serve_optional(&b,|cmd| write("b",cmd))=>unreachable!(),
        _=serve_optional(&c,|cmd| write("c",cmd))=>unreachable!(),
        result=tokio::time::timeout(Duration::from_secs(8),Box::pin(update(&mut admin,&request,&tracker)))=>result.unwrap().unwrap(),
    };
    admin.shutdown().await;
    let calls = calls.into_inner();
    assert!(!format!("{result:?}").contains("secret"));
    if case == Case::OrderReadLost {
        assert_eq!(calls, ["discover", "a", "read-order"]);
        assert_eq!(result.brokers[0].result.outcome, Applied);
        assert_eq!(result.order, Some(NOT_SENT));
        assert_eq!(result.status(), TopicUpdateStatus::Partial);
        return;
    }
    if direct {
        assert_eq!(calls, ["a"]);
        assert_eq!(result.order, None);
        assert_eq!(result.brokers[0].broker, addr(&a));
        assert_eq!(result.status(), TopicUpdateStatus::Succeeded);
        return;
    }
    let expected = match case {
        Case::Success | Case::OrderDenied | Case::OrderLost => vec!["discover", "a", "b", "c", "order"],
        Case::CancelBeforeWrite => vec!["discover"],
        Case::CancelAfterSend => vec!["discover", "a", "b"],
        Case::MissingMaster => vec!["discover", "a", "c"],
        _ => vec!["discover", "a", "b", "c"],
    };
    assert_eq!(calls, expected, "{case:?}");
    let (outcomes, order, status) = match case {
        Case::Success => ([Applied, Applied, Applied], Applied, "succeeded"),
        Case::Refusal | Case::MissingMaster => ([Applied, Failed, Applied], Failed, "partial"),
        Case::ServerError | Case::LostReply => ([Applied, Unknown, Applied], Failed, "unknown"),
        Case::Mixed => ([Applied, Failed, Unknown], Failed, "unknown"),
        Case::CancelBeforeWrite => ([Failed, Failed, Failed], Failed, "failed"),
        Case::CancelAfterSend => ([Applied, Unknown, Failed], Failed, "unknown"),
        Case::OrderDenied => ([Applied, Applied, Applied], Failed, "partial"),
        Case::OrderLost => ([Applied, Applied, Applied], Unknown, "unknown"),
        Case::Direct | Case::OrderReadLost => unreachable!(),
    };
    assert_eq!(
        result.brokers.iter().map(|b| b.broker.as_str()).collect::<Vec<_>>(),
        ["a", "b", "c"]
    );
    assert_eq!(
        result.brokers.iter().map(|b| b.result.outcome).collect::<Vec<_>>(),
        outcomes,
        "{case:?}"
    );
    assert_eq!(result.order.unwrap().outcome, order, "{case:?}");
    assert_eq!(result.status().as_str(), status, "{case:?}");
    assert_eq!(
        tracker.snapshot(),
        (case != Case::CancelBeforeWrite).then_some(result.clone())
    );
    assert!(tracker.install(result).is_err());
}

#[test]
fn topic_update_never_writes_twice_to_a_shared_socket_or_builds_a_truncated_order_map() {
    let mut info: ClusterInfo = serde_json::from_value(json!({
        "clusterAddrTable":{"east":["a","b"]},
        "brokerAddrTable":{
            "a":{"cluster":"east","brokerName":"a","brokerAddrs":{"0":"127.0.0.1:10911"},"enableActingMaster":false},
            "b":{"cluster":"east","brokerName":"b","brokerAddrs":{"0":"[::ffff:127.0.0.1]:10911"},"enableActingMaster":false}
        }
    })).unwrap();
    assert!(cluster_targets(&info, "east")
        .unwrap()
        .iter()
        .all(|t| t.address.is_none()));
    assert_eq!(endpoint_owners(&info)["127.0.0.1:10911"], None);
    info.cluster_addr_table
        .as_mut()
        .unwrap()
        .get_mut("east")
        .unwrap()
        .remove("b");
    assert!(cluster_targets(&info, "east").is_err());
}
