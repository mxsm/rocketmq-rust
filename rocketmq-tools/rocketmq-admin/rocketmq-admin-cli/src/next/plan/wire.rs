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

//! Run the read-only preview against two pinned masters. Every RPC must be
//! accounted for, including the order of the capability probe and group read.

#![cfg(any(unix, windows))]

use std::cell::RefCell;
use std::io::Write;
use std::net::TcpListener;
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_model::topic::TopicConfig;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use rocketmq_runtime::RuntimeConfig;
use serde::Serialize;
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::{Plan, Request};
use crate::next::target::Target;
use crate::rocketmq_cli::with_preview_client;

type Reply = (i32, RemotingCommand);

fn ok(body: impl Serialize) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&body).unwrap())
}

fn capability() -> Reply {
    (
        339,
        ok(json!({
            "generation": 1, "autoCreateTopicEnable": true, "autoCreateSubscriptionGroup": true,
            "brokerPermission": 6, "defaultTopicQueueNums": 8, "messageIndexEnable": true, "traceTopicEnable": false
        })),
    )
}

fn topic(permission: u32) -> Reply {
    let mut response = ok(TopicConfig::with_perm("Orders", 4, 4, permission));
    response.add_ext_field("topicVersion", "0");
    (351, response)
}

async fn serve(listener: TcpListener, remaining: &mut std::vec::IntoIter<Reply>) {
    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
    let replies = &RefCell::new(remaining);
    // The SDK may open an idle connection before the one carrying requests.
    let mut sockets = FuturesUnordered::new();
    loop {
        let (mut stream, _) = tokio::select! {
            connection = listener.accept() => connection.unwrap(),
            _ = sockets.next(), if !sockets.is_empty() => continue,
        };
        sockets.push(async move {
            let mut input = BytesMut::new();
            while let Ok(1..) = stream.read_buf(&mut input).await {
                while let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                    let (code, response) = replies.borrow_mut().next().expect("unexpected extra RPC");
                    assert_eq!(request.code(), code);
                    match code {
                        351 => {
                            assert_eq!(request.ext_field("topic"), Some("Orders"));
                            assert_eq!(request.ext_field("lo"), Some("true"));
                        }
                        352 => assert_eq!(request.ext_field("group"), Some("orders")),
                        403 => assert_eq!(
                            serde_json::from_slice::<serde_json::Value>(request.get_body().unwrap()).unwrap(),
                            json!({"topic":"Orders", "consumerGroup":"orders"})
                        ),
                        106 | 339 => {}
                        _ => panic!("unexpected RPC {code}"),
                    }
                    let response = response.set_opaque(request.opaque()).set_remark("remote-secret-marker");
                    let frame = EncodedFrame::from_command(response).unwrap();
                    stream.write_all(&frame.into_bytes()).await.unwrap();
                }
            }
        });
    }
}

fn preview(request: Request, a: Vec<Reply>, b: Vec<Reply>) -> Plan {
    let [nameserver, first, second] = std::array::from_fn(|_| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    });
    let addr_a = first.local_addr().unwrap().to_string();
    let addr_b = second.local_addr().unwrap().to_string();
    let context = registered(&nameserver, &addr_a, &addr_b);
    exercise(request, [nameserver, first, second], context, a, b)
}

pub(in crate::next) fn registered(nameserver: &TcpListener, addr_a: &str, addr_b: &str) -> NamedContext {
    let path = std::env::temp_dir().join(format!("plan-{}.toml", uuid::Uuid::new_v4()));
    #[cfg(unix)]
    let mut file = {
        use std::os::unix::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap()
    };
    #[cfg(windows)]
    let mut file = rocketmq_admin_core::private_file::windows::create_private(&path).unwrap();
    writeln!(
        file,
        r#"[contexts.prod]
expected_cluster = "East"
nameserver = "{}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{addr_a}", broker-b = "{addr_b}" }}"#,
        nameserver.local_addr().unwrap()
    )
    .unwrap();
    drop(file);
    let context = NamedContext::load("prod", Some(&path));
    std::fs::remove_file(path).unwrap();
    context.unwrap()
}

#[test]
fn budget_context_and_pins_are_checked_before_connecting() {
    let [ns, a, b] = std::array::from_fn(|_| TcpListener::bind("127.0.0.1:0").unwrap());
    let a = a.local_addr().unwrap().to_string();
    let b = b.local_addr().unwrap().to_string();
    let context = registered(&ns, &a, &b);
    let scope = |name: &str, brokers: &[String], budget| {
        let request = Request::new(&name.parse().unwrap(), None, brokers, &[("perm", "4")]).unwrap();
        request.scope(&context, budget)
    };
    assert!(matches!(scope("topic/Orders", &[], 4), Err(super::Error::Budget)));
    assert_eq!(scope("topic/Orders", &[], 5).unwrap().len(), 2);
    assert_eq!(scope("topic/Orders", &["broker-b".into()], 3).unwrap()["broker-b"], b);
    assert!(scope("topic/Orders", &["broker-c".into()], 20).is_err());
    assert!(scope("other:topic/Orders", &[], 20).is_err());

    for (object, topic, field, needed) in [
        ("broker/broker-a/config", None, ("default-topic-queues", "2"), 12),
        ("group/orders", None, ("retry-max-times", "8"), 15),
        ("topic/Orders", None, ("perm", "4"), 17),
        ("group/orders", Some("Orders"), ("mode", "pop"), 21),
    ] {
        let request = Request::new(&object.parse().unwrap(), topic, &["broker-a".into()], &[field]).unwrap();
        let error = request.reserve_apply(&context, needed - 1).unwrap_err().to_string();
        assert!(error.contains(&format!("--max-calls to {needed}")), "{error}");
        request.reserve_apply(&context, needed).unwrap();
    }
}

fn exercise(
    request: Request,
    [nameserver, first, second]: [TcpListener; 3],
    context: NamedContext,
    a: Vec<Reply>,
    b: Vec<Reply>,
) -> Plan {
    let addr_a = first.local_addr().unwrap().to_string();
    let addr_b = second.local_addr().unwrap().to_string();
    let target = Target::Registered(context);
    let broker = |name: &str, address: &str| {
        json!({
            "cluster":"East", "brokerName":name, "enableActingMaster":false, "brokerAddrs":{"0":address}
        })
    };
    let identity = ok(json!({
        "clusterAddrTable":{"East":["broker-a", "broker-b"]},
        "brokerAddrTable":{"broker-a":broker("broker-a", &addr_a), "broker-b":broker("broker-b", &addr_b)}
    }));
    let runtime = RuntimeConfig {
        worker_threads: 1,
        ..RuntimeConfig::server_default("plan-preview")
    };
    with_preview_client(runtime, |client| async move {
        let mut discovery = vec![(106, identity)].into_iter();
        let mut a = a.into_iter();
        let mut b = b.into_iter();
        let plan = tokio::select! {
            result = Box::pin(Plan::preview(client, &target, &request, 20)) => result.unwrap(),
            _ = serve(nameserver, &mut discovery) => unreachable!(),
            _ = serve(first, &mut a) => unreachable!(),
            _ = serve(second, &mut b) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(10)) => panic!("plan read stalled"),
        };
        assert_eq!((discovery.len(), a.len(), b.len()), (0, 0, 0));
        assert!(!plan.to_string().contains("remote-secret-marker"));
        plan
    })
    .unwrap()
}

// Exercise the same allowlisted read as an operation writer, including
// untrusted attributes and a server remark that must never reach disk.
pub(in crate::next) fn operation_plan(consume_a: bool, consume_b: bool) -> Plan {
    let request = Request::new(
        &"prod:group/orders".parse().unwrap(),
        None,
        &[],
        &[("consume-enable", "false")],
    )
    .unwrap();
    let group = |enabled| {
        let mut config = serde_json::to_value(SubscriptionGroupConfig::new("orders".into())).unwrap();
        config["consumeEnable"] = json!(enabled);
        config["attributes"] = json!({"owner":"attribute-value-marker","acl.secret":"acl-value-marker"});
        let mut reply = ok(config);
        reply.add_ext_field("subscriptionGroupVersion", "2");
        vec![capability(), (352, reply)]
    };
    preview(request, group(consume_a), group(consume_b))
}

#[test]
fn pinned_masters_keep_different_permissions_and_allow_an_explicit_zero_version() {
    let request = Request::new(&"prod:topic/Orders".parse().unwrap(), None, &[], &[("perm", "4")]).unwrap();
    let plan = preview(request, vec![capability(), topic(6)], vec![capability(), topic(2)]);
    assert!(plan.is_executable(), "{plan}");
    let display = plan.to_string().split_whitespace().collect::<Vec<_>>().join(" ");
    for expected in ["broker-a", "broker-b", "perm 6 -> 4", "perm 2 -> 4"] {
        assert!(display.contains(expected), "{display}");
    }
}

#[test]
fn unsupported_master_blocks_everyone_without_probing_a_group_that_java_could_create() {
    let request = Request::new(
        &"prod:group/orders".parse().unwrap(),
        None,
        &[],
        &[("consume-enable", "false")],
    )
    .unwrap();
    let mut group = ok(SubscriptionGroupConfig::new("orders".into()));
    group.add_ext_field("subscriptionGroupVersion", "2");
    let plan = preview(
        request,
        vec![(339, RemotingCommand::create_response_command_with_code(3))],
        vec![capability(), (352, group)],
    );
    assert!(!plan.is_executable());
    assert!(plan.to_string().contains("updateSubGroup"), "{plan}");
    assert!(plan.to_string().contains("true -> false"), "{plan}");
}

#[test]
fn unsupported_and_permission_denied_are_distinct_even_if_every_master_failed() {
    for (rpc, code, legacy) in [(339, 3, true), (351, 3, true), (339, 16, false), (351, 16, false)] {
        let rejected = || {
            let failure = (rpc, RemotingCommand::create_response_command_with_code(code));
            if rpc == 339 {
                vec![failure]
            } else {
                vec![capability(), failure]
            }
        };
        let request = Request::new(&"prod:topic/Orders".parse().unwrap(), None, &[], &[("perm", "4")]).unwrap();
        let plan = preview(request, rejected(), rejected());
        assert!(!plan.is_executable());
        assert_eq!(plan.to_string().contains("updateTopicPerm"), legacy, "{plan}");
        assert_eq!(
            plan.to_string().contains("access to conditional state was denied"),
            code == 16,
            "{plan}"
        );
    }
}

#[test]
fn static_mapping_blocks_replacement_and_mode_rejects_lite_topics() {
    let with_mapping = || {
        let mut value = serde_json::to_value(TopicConfig::with_perm("Orders", 4, 4, 6)).unwrap();
        value["mappingDetail"] = json!({"epoch":5});
        let mut response = ok(value);
        response.add_ext_field("topicVersion", "1");
        (351, response)
    };
    let request = Request::new(&"topic/Orders".parse().unwrap(), None, &[], &[("perm", "4")]).unwrap();
    let plan = preview(
        request,
        vec![capability(), topic(6)],
        vec![capability(), with_mapping()],
    );
    assert!(!plan.is_executable());
    assert!(plan.to_string().contains("updateStaticTopic"));
    let mut lite = serde_json::to_value(TopicConfig::with_perm("Orders", 4, 4, 6)).unwrap();
    lite["attributes"]["message.type"] = json!("LITE");
    let mut response = ok(lite);
    response.add_ext_field("topicVersion", "7");
    let mode = || (403, ok(json!({"current":null})));
    let request = Request::new(
        &"group/orders".parse().unwrap(),
        Some("Orders"),
        &[],
        &[("mode", "pop")],
    )
    .unwrap();
    let plan = preview(request, vec![mode(), topic(6)], vec![mode(), (351, response)]);
    assert!(!plan.is_executable());
    assert!(plan.to_string().contains("setConsumeMode"));
}

#[test]
fn request_mode_uses_the_read_rpc_for_the_exact_topic_and_group() {
    let request = Request::new(
        &"prod:group/orders".parse().unwrap(),
        Some("Orders"),
        &[],
        &[("mode", "pop")],
    )
    .unwrap();
    let mode = || {
        vec![
            (403, ok(json!({"current":{"mode":"PULL","popShareQueueNum":0}}))),
            topic(6),
        ]
    };
    let plan = preview(request, mode(), mode());
    assert!(plan.is_executable(), "{plan}");
}
