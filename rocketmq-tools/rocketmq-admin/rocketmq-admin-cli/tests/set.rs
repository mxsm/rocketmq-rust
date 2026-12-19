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

//! Exercise the public preview against loopback peers and account for every RPC.

#![cfg(any(unix, windows))]

use std::cell::RefCell;
use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::time::Duration;

use rocketmq_model::topic::TopicConfig;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

#[path = "set/apply.rs"]
mod apply;

struct Context(PathBuf);

impl Drop for Context {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

impl Context {
    fn create([ns, a, b]: &[String; 3]) -> Self {
        let root = std::env::temp_dir().join(format!("set-preview-marker-{}", uuid::Uuid::new_v4()));
        fs::create_dir(&root).unwrap();
        let file = root.join("contexts.toml");
        #[cfg(unix)]
        let mut config = {
            use std::os::unix::fs::OpenOptionsExt;
            fs::OpenOptions::new()
                .create_new(true)
                .write(true)
                .mode(0o600)
                .open(file)
                .unwrap()
        };
        #[cfg(windows)]
        let mut config = rocketmq_admin_core::private_file::windows::create_private(&file).unwrap();
        writeln!(
            config,
            r#"[contexts.prod]
expected_cluster = "East"
nameserver = "{ns}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{a}", broker-b = "{b}" }}"#
        )
        .unwrap();
        Self(root)
    }
}

fn ok(body: impl serde::Serialize) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
}

fn broker(request: RemotingCommand, permission: u32, rejected: Option<ResponseCode>) -> RemotingCommand {
    match request.code() {
        339 => {
            if let Some(code) = rejected {
                return RemotingCommand::create_response_command_with_code(code);
            }
            ok(
                json!({"generation":1,"autoCreateTopicEnable":true,"autoCreateSubscriptionGroup":true,
                "brokerPermission":6,"defaultTopicQueueNums":8,"messageIndexEnable":true,"traceTopicEnable":false}),
            )
        }
        351 => {
            assert_eq!(request.ext_field("topic"), Some("Orders"));
            assert_eq!(request.ext_field("lo"), Some("true"));
            let mut reply = ok(TopicConfig::with_perm("Orders", 4, 4, permission));
            reply.add_ext_field("topicVersion", "89");
            reply
        }
        352 => {
            assert_eq!(request.ext_field("group"), Some("orders"));
            let mut config = serde_json::to_value(SubscriptionGroupConfig::new("orders".into())).unwrap();
            config["attributes"] = json!({"key-marker":"value-marker"});
            let mut reply = ok(config);
            reply.add_ext_field("subscriptionGroupVersion", "8");
            reply
        }
        403 => {
            assert_eq!(
                serde_json::from_slice::<Value>(request.get_body().unwrap()).unwrap(),
                json!({"topic":"Orders","consumerGroup":"orders"})
            );
            ok(json!({"current":null}))
        }
        code => panic!("unexpected Broker RPC {code}"),
    }
}

async fn preview(args: &[&str], rejected_b: Option<ResponseCode>, code: i32, expected: &[(&str, i32)]) -> Value {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pins = [&ns, &a, &b].map(|s| s.local_addr().unwrap().to_string());
    let context = Context::create(&pins);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    cmd.kill_on_drop(true)
        .arg("set")
        .args(args)
        .arg("--context-file")
        .arg(context.0.join("contexts.toml"))
        .args(["--output", "json"])
        .env("HOME", &context.0)
        .env("USERPROFILE", &context.0)
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env("ROCKETMQ_ADMIN_CONTEXT", "wrong")
        .env("NAMESRV_ADDR", "invalid")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    let identity = |name: &str, endpoint: &str| {
        json!({
            "cluster": "East",
            "brokerName": name,
            "enableActingMaster": false,
            "brokerAddrs": {"0": endpoint}
        })
    };
    let calls = RefCell::new(Vec::new());
    let out = tokio::select! {
        result = tokio::time::timeout(Duration::from_secs(15), cmd.output()) => result.unwrap().unwrap(),
        _ = loopback::serve(&ns, |req| {
            calls.borrow_mut().push(("ns", req.code()));
            ok(json!({
                "clusterAddrTable": {"East": ["broker-a", "broker-b"]},
                "brokerAddrTable": {
                    "broker-a": identity("broker-a", &pins[1]),
                    "broker-b": identity("broker-b", &pins[2])
                }
            }))
        }) => unreachable!(),
        _ = loopback::serve(&a, |req| {
            calls.borrow_mut().push(("a", req.code()));
            broker(req, 6, None)
        }) => unreachable!(),
        _ = loopback::serve(&b, |req| {
            calls.borrow_mut().push(("b", req.code()));
            broker(req, 2, rejected_b)
        }) => unreachable!(),
    };
    assert_eq!(out.status.code(), Some(code), "{args:?} {out:?}");
    assert_eq!(calls.into_inner(), expected);
    assert!(!context.0.join("ops").exists());
    assert!(!context.0.join(".config/rocketmq/ops").exists());
    assert!(out.stderr.is_empty(), "{out:?}");
    let text = String::from_utf8(out.stdout).unwrap();
    for hidden in [
        "127.0.0.1",
        "sensitive-remote-detail",
        "marker",
        "topicVersion",
        "subscriptionGroupVersion",
    ] {
        assert!(!text.contains(hidden), "{text}");
    }
    let result: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(result["schema"], "rocketmq.admin/v1");
    assert_eq!(result["operation"], "set");
    assert_eq!(
        result["scope"],
        json!({"context":"prod","cluster":"East","registered":true})
    );
    assert_eq!(result["exitCode"], code);
    assert_eq!(result["data"]["applyAvailable"], false);
    result
}

#[test]
fn invalid_assignments_and_incomplete_execution_requests_never_connect() {
    let listeners: [_; 3] = std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let pins = listeners
        .each_ref()
        .map(|socket| socket.local_addr().unwrap().to_string());
    let context = Context::create(&pins);
    for args in [
        &["prod:topic/Orders", "perm=4", "--apply"][..],
        &["prod:topic/Orders", "perm=4", "--apply=marker"],
        &["prod:topic/Orders", "perm=4", "--apply", "--expect", "12345"],
        &["prod:topic/Orders", "perm=4", "--apply", "--expect", "zzzzzz"],
        &[
            "prod:topic/Orders",
            "perm=4",
            "--apply",
            "--expect",
            "abcdef",
            "--max-calls=5",
        ],
        &[
            "prod:topic/Orders",
            "perm=4",
            "--apply",
            "--expect",
            "abcdef",
            "--note",
            "password marker",
        ],
        &[
            "prod:topic/Orders",
            "perm=4",
            "--apply",
            "--expect",
            "abcdef",
            "--allow-unknown",
        ],
        &["prod:topic/Orders", "perm=4", "--help", "--apply"],
        &["prod:topic/Orders", "perm=4", "--", "--apply=marker"],
        &["prod:topic/Orders", "perm=4", "--expect", "abcdef"],
        &["prod:topic/Orders", "perm=4", "--note", "marker"],
        &["prod:topic/Orders", "perm=4", "--at", "marker"],
        &["prod:topic/Orders", "perm=4", "--broker", "marker"],
        &["prod:topic/Orders", "perm=4", "--max-calls", "4"],
        &["prod:topic/Orders", "perm=4", "--context", "marker"],
        &["prod:topic/Orders", "perm=4", "--cluster", "marker"],
        &["prod:topic/Orders", "perm=4", "perm=6"],
        &["prod:topic/Orders", "marker=1", "marker=2"],
        &["prod:topic/Orders", "perm=marker"],
        &["prod:topic/Orders", "marker"],
        &["prod:topic/Orders", "marker="],
        &["prod:topic/Orders", "=marker"],
        &["prod:group/orders", "mode=pop"],
        &[
            "prod:group/orders",
            "mode=pop",
            "consume-enable=true",
            "--topic",
            "Orders",
        ],
        &["prod:group/orders", "consume-enable=true", "--topic", "Orders"],
    ] {
        let out = std::process::Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
            .args(["set", "--output", "json", "--context-file"])
            .arg(context.0.join("contexts.toml"))
            .args(args)
            .env_remove("ROCKETMQ_ADMIN_CEILING")
            .env("NAMESRV_ADDR", &pins[0])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(64), "{args:?} {out:?}");
        assert!(out.stderr.is_empty(), "{out:?}");
        assert!(!String::from_utf8_lossy(&out.stdout).contains("marker"));
        let response: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(response["status"], "invalid");
        // The global replay guard handles --at before command parsing.
        let operation = if args.contains(&"--at") { "preview" } else { "set" };
        assert_eq!(response["operation"], operation, "{args:?}");
        let error = response["error"].as_str().unwrap();
        if args.last() == Some(&"--apply") && !args.contains(&"--help") {
            assert!(error.contains("--expect"));
        }
        if args.contains(&"--max-calls=5") {
            assert!(error.contains("--max-calls"));
        }
    }
    assert!(!context.0.join("ops").exists());
    for socket in listeners {
        socket.set_nonblocking(true).unwrap();
        assert_eq!(socket.accept().unwrap_err().kind(), std::io::ErrorKind::WouldBlock);
    }
}

#[tokio::test]
async fn preview_keeps_distinct_permissions_and_projects_only_requested_fields() {
    let result = preview(
        &["prod:topic/Orders", "perm=4", "--max-calls", "5"],
        None,
        0,
        &[("ns", 106), ("a", 339), ("a", 351), ("b", 339), ("b", 351)],
    )
    .await;
    assert_eq!(result["status"], "complete");
    let plan = &result["data"];
    assert_eq!(plan["blocked"], false);
    assert_eq!(plan["object"], "topic/Orders");
    let digest = plan["digest"].as_str().unwrap();
    assert!(digest.len() == 6 && digest.bytes().all(|b| b.is_ascii_hexdigit()));
    for (name, current) in [("broker-a", 6), ("broker-b", 2)] {
        assert_eq!(
            plan["brokers"][name],
            json!({"fields":{"perm":{"current":current,"target":4}},"blocked":null})
        );
    }
}

#[tokio::test]
async fn published_plan_matches_the_two_broker_preview_in_either_field_order() {
    let published: Value = serde_json::from_str(include_str!("../schema/examples/preview-set.json")).unwrap();
    for fields in [["order=true", "perm=4"], ["perm=04", "order=true"]] {
        let actual = preview(
            &[
                "topic/Orders",
                fields[0],
                fields[1],
                "--context",
                "prod",
                "--cluster",
                "East",
            ],
            None,
            0,
            &[("ns", 106), ("a", 339), ("a", 351), ("b", 339), ("b", 351)],
        )
        .await;
        assert_eq!(actual, published);
    }
}

#[tokio::test]
async fn unsupported_and_denied_reads_keep_other_evidence_but_give_distinct_guidance() {
    for (failure, code, status, reason) in [
        (
            ResponseCode::RequestCodeNotSupported,
            0,
            "complete",
            "unsupported_broker",
        ),
        (ResponseCode::NoPermission, 70, "partial", "denied"),
    ] {
        let result = preview(
            &["prod:topic/Orders", "perm=4"],
            Some(failure),
            code,
            &[("ns", 106), ("a", 339), ("a", 351), ("b", 339)],
        )
        .await;
        let plan = &result["data"];
        assert_eq!(result["status"], status);
        assert_eq!(plan["blocked"], true);
        assert_eq!(plan["brokers"]["broker-a"]["fields"]["perm"]["current"], 6);
        assert_eq!(plan["brokers"]["broker-b"]["blocked"], reason);
        assert_eq!(result["unknown"].as_array().unwrap().len(), usize::from(code != 0));
        assert_eq!(plan["legacyCommand"].as_str(), (code == 0).then_some("updateTopicPerm"));
    }
}

#[tokio::test]
async fn arbitrary_properties_cannot_enter_the_preview_with_a_supported_field() {
    let result = preview(
        &[
            "prod:topic/Orders",
            "perm=4",
            "marker-key=marker-value",
            "--broker",
            "broker-a",
        ],
        None,
        0,
        &[("ns", 106), ("a", 339), ("a", 351)],
    )
    .await;
    let data = &result["data"];
    assert_eq!(data["blocked"], true);
    assert_eq!(data["unsupportedFields"], true);
    assert_eq!(data["legacyCommand"], "updateTopic");
    assert_eq!(
        data["brokers"]["broker-a"]["fields"],
        json!({"perm":{"current":6,"target":4}})
    );
}

#[tokio::test]
async fn narrow_previews_use_only_the_selected_master_and_the_right_kind_of_read() {
    let group = preview(
        &["prod:group/orders", "consume-enable=false", "--broker", "broker-a"],
        None,
        0,
        &[("ns", 106), ("a", 339), ("a", 352)],
    )
    .await;
    assert_eq!(
        group["data"]["brokers"]["broker-a"]["fields"],
        json!({"consume-enable":{"current":true,"target":false}})
    );
    let mode = preview(
        &[
            "prod:group/orders",
            "mode=pop",
            "--topic",
            "Orders",
            "--broker",
            "broker-b",
        ],
        None,
        0,
        &[("ns", 106), ("b", 403), ("b", 351)],
    )
    .await;
    assert_eq!(mode["data"]["topic"], "Orders");
    assert_eq!(
        mode["data"]["brokers"],
        json!({"broker-b": {"blocked": null, "fields": {
            "mode": {"current": null, "target": "pop"},
            "pop-share-queue-num": {"current": null, "target": 0}
        }}})
    );
    let broker = preview(
        &[
            "prod:broker/broker-b/config",
            "trace-topic-enable=true",
            "--max-calls=2",
        ],
        None,
        0,
        &[("ns", 106), ("b", 339)],
    )
    .await;
    assert_eq!(broker["data"]["runtimeOnly"], true);
    assert_eq!(
        broker["data"]["brokers"]["broker-b"]["fields"],
        json!({"trace-topic-enable":{"current":false,"target":true}})
    );
}
