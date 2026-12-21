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

//! Exercise creation, removal and one-off operations on two pinned loopback Brokers.

#![cfg(any(unix, windows))]

use std::cell::RefCell;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

const NEW: &[&str] = &["new", "prod:group/orders", "retry-max-times=8"];
const RM: &[&str] = &["rm", "prod:group/orders"];

fn sanitized(text: &str) {
    for private in [
        "private-attribute",
        "private-client",
        "sensitive-remote-detail",
        "127.0.0.1",
    ] {
        assert!(!text.contains(private), "leaked {private}");
    }
}

fn ok(body: Value) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
}

#[derive(Default)]
enum Activity {
    #[default]
    Idle,
    Online,
    Unavailable,
    ConnectOnLookup(usize),
    ConnectAfterIntent,
}

#[derive(Default)]
struct Broker {
    retries: Option<i32>,
    template_retries: Option<i32>,
    activity: Activity,
    clean_log_reply: Option<ResponseCode>,
    lookups: usize,
    sent: bool,
    read_back: bool,
}

impl Broker {
    fn connections(&mut self, log: &Path) -> RemotingCommand {
        self.lookups += 1;
        let online = match self.activity {
            Activity::Idle => false,
            Activity::Online => true,
            Activity::Unavailable => {
                return RemotingCommand::create_response_command_with_code(ResponseCode::SystemError);
            }
            Activity::ConnectOnLookup(n) => self.lookups >= n,
            Activity::ConnectAfterIntent => log.is_dir(),
        };
        if !online {
            return RemotingCommand::create_response_command_with_code(ResponseCode::ConsumerNotOnline);
        }
        ok(json!({
            "connectionSet":[{"clientId":"private-client","clientAddr":"loopback","language":"RUST","version":1}],
            "consumeType":"CONSUME_PASSIVELY","messageModel":"CLUSTERING","subscriptionTable":{}
        }))
    }

    fn begin_write(&mut self, log: &Path) {
        assert!(!self.sent, "a mutation must never be retried");
        self.sent = true;
        let intent = fs::read_dir(log)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.to_str().unwrap().ends_with(".plan.json"))
            .expect("the intent must be published before dispatch");
        let record: Value = serde_json::from_slice(&fs::read(intent).unwrap()).unwrap();
        assert_eq!(record["note"], "CHG-44");
        assert_eq!(record["plan"]["review"]["undo"], "unavailable");
    }

    fn respond(&mut self, request: RemotingCommand, log: &Path) -> RemotingCommand {
        let body = || serde_json::from_slice::<Value>(request.get_body().unwrap()).unwrap();
        match RequestCode::from(request.code()) {
            RequestCode::GetBrokerMutationConfig => ok(json!({
                "generation":1,"autoCreateTopicEnable":true,"autoCreateSubscriptionGroup":true,
                "brokerPermission":6,"defaultTopicQueueNums":8,"messageIndexEnable":true,"traceTopicEnable":false
            })),
            RequestCode::GetSubscriptionGroupConfig => {
                let group = request.ext_field("group").unwrap();
                let retries = match group {
                    "orders" => {
                        self.read_back |= self.sent;
                        self.retries
                    }
                    "template" => self.template_retries,
                    _ => panic!("unexpected group"),
                };
                let Some(retries) = retries else {
                    return RemotingCommand::create_response_command_with_code(ResponseCode::SubscriptionGroupNotExist);
                };
                let mut config = serde_json::to_value(SubscriptionGroupConfig::new(group.into())).unwrap();
                config["retryMaxTimes"] = json!(retries);
                config["attributes"] = json!({"owner":"private-attribute"});
                let mut reply = ok(config);
                reply.add_ext_field("subscriptionGroupVersion", "8");
                reply
            }
            RequestCode::GetAllSubscriptionGroupConfig => {
                let mut table = json!({});
                if self.retries.is_some() {
                    table["orders"] = json!({"groupName":"orders","consumeEnable":true});
                }
                ok(json!({
                    "subscriptionGroupTable":table,
                    "forbiddenTable":{},"dataVersion":{"counter":1,"timestamp":1,"stateVersion":0}
                }))
            }
            RequestCode::GetConsumerConnectionList => {
                assert_eq!(request.ext_field("consumerGroup"), Some("orders"));
                self.connections(log)
            }
            RequestCode::UpdateSubscriptionGroupConfigStateCas => {
                assert_eq!(request.ext_field("group"), Some("orders"));
                assert!(self.retries.is_none());
                self.begin_write(log);
                let body = body();
                assert_eq!(body["expectedState"], json!({"kind":"absent"}));
                assert_eq!(body["replacement"]["retryMaxTimes"], 8);
                assert!(body["replacement"].get("attributes").is_none());
                self.retries = Some(8);
                ok(
                    json!({"applied":true,"changed":true,"persistence":"persisted","state":{"kind":"present","version":8}}),
                )
            }
            RequestCode::DeleteSubscriptionGroupList => {
                self.begin_write(log);
                assert_eq!(body(), json!({"groupNameList":["orders"],"cleanOffset":true}));
                assert!(self.retries.take().is_some());
                RemotingCommand::create_success_response_command()
            }
            RequestCode::DeleteExpiredCommitlog => {
                self.begin_write(log);
                RemotingCommand::create_response_command_with_code(self.clean_log_reply.take().expect("wrong Broker"))
            }
            other => panic!("unexpected Broker RPC {other:?}"),
        }
    }
}

struct Cluster {
    root: PathBuf,
    sockets: [TcpListener; 3],
    brokers: [RefCell<Broker>; 2],
}

impl Drop for Cluster {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.root).unwrap();
    }
}

impl Cluster {
    async fn start(retries: [Option<i32>; 2]) -> Self {
        let bind = || TcpListener::bind("127.0.0.1:0");
        let sockets = [bind().await.unwrap(), bind().await.unwrap(), bind().await.unwrap()];
        let [ns, a, b] = sockets.each_ref().map(|s| s.local_addr().unwrap());
        let brokers = retries.map(|retries| {
            RefCell::new(Broker {
                retries,
                ..Broker::default()
            })
        });
        let root = std::env::temp_dir().join(format!("changes-{}", uuid::Uuid::new_v4()));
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
expected_masters = {{ broker-a = "{a}", broker-b = "{b}" }}

[contexts.library]
expected_cluster = "East"
nameserver = "{ns}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{a}", broker-b = "{b}" }}"#
        )
        .unwrap();
        Self { root, sockets, brokers }
    }

    async fn invoke(&self, args: &[&str], digest: Option<&str>, code: i32) -> Value {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        cmd.kill_on_drop(true)
            .args(args)
            .args(["--output", "json", "--context-file"])
            .arg(self.root.join("contexts.toml"))
            .stdin(Stdio::null())
            .env("HOME", &self.root)
            .env("USERPROFILE", &self.root)
            .env_remove("ROCKETMQ_ADMIN_CEILING")
            .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
            .env_remove("rocketmq.serialize.type")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE");
        if let Some(digest) = digest {
            cmd.args(["--apply", "--expect", digest, "--note", "CHG-44"]);
        }
        let [ns, a, b] = &self.sockets;
        let entry = |name: &str, socket: &TcpListener| {
            json!({"cluster":"East","brokerName":name,"enableActingMaster":false,
                "brokerAddrs":{"0":socket.local_addr().unwrap().to_string()}})
        };
        let log = self.root.join("ops");
        let out = tokio::select! {
            out = tokio::time::timeout(Duration::from_secs(30), cmd.output()) => out.unwrap().unwrap(),
            _ = loopback::serve(ns, |req| {
                assert_eq!(RequestCode::from(req.code()), RequestCode::GetBrokerClusterInfo);
                ok(json!({
                    "clusterAddrTable":{"East":["broker-a","broker-b"]},
                    "brokerAddrTable":{"broker-a":entry("broker-a",a),"broker-b":entry("broker-b",b)}
                }))
            }) => unreachable!(),
            _ = loopback::serve(a, |req| self.brokers[0].borrow_mut().respond(req,&log)) => unreachable!(),
            _ = loopback::serve(b, |req| self.brokers[1].borrow_mut().respond(req,&log)) => unreachable!(),
        };
        assert_eq!(out.status.code(), Some(code), "{out:?}");
        sanitized(&String::from_utf8(out.stderr).unwrap());
        let text = String::from_utf8(out.stdout).unwrap();
        sanitized(&text);
        let result: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(result["exitCode"], code);
        if args[0] != "get" && (digest.is_none() || code == 64) {
            self.assert_no_writes();
            assert!(!log.exists());
        } else if digest.is_some() {
            assert_eq!(result["status"], if code == 0 { "complete" } else { "partial" });
            let data = &result["data"];
            assert_eq!(data["receiptSaved"], true);
            assert_eq!(self.record(data, "result")["brokers"], data["brokers"]);
        }
        result["data"].clone()
    }

    fn record(&self, data: &Value, kind: &str) -> Value {
        let id = data["operationId"].as_str().unwrap();
        let text = fs::read_to_string(self.root.join("ops").join(format!("{id}.{kind}.json"))).unwrap();
        sanitized(&text);
        serde_json::from_str(&text).unwrap()
    }

    fn assert_no_writes(&self) {
        assert!(self.brokers.iter().all(|broker| !broker.borrow().sent));
    }

    async fn verified(&self, args: &[&str]) -> Value {
        let preview = self.invoke(args, None, 0).await;
        assert_eq!(preview["applyAvailable"], true);
        let digest = preview["digest"].as_str().unwrap();
        assert_eq!(digest.len(), 6);
        let result = self.invoke(args, Some(digest), 0).await;
        assert_eq!(result["changed"], json!(["broker-a", "broker-b"]));
        assert_eq!(result["undo"], "unavailable");
        for (broker, name) in self.brokers.iter().zip(["broker-a", "broker-b"]) {
            assert!(broker.borrow().read_back);
            assert_eq!(result["brokers"][name]["outcome"], "verified");
        }
        let plan = self.record(&result, "plan")["plan"].clone();
        assert_eq!(plan["review"]["action"]["kind"], args[0]);
        assert_eq!(plan["review"]["brokers"], preview["brokers"]);
        plan
    }
}

#[tokio::test]
async fn guidance_never_grants_authority_to_apply_or_discloses_inputs() {
    let cluster = Cluster::start([None, None]).await;
    for (args, command) in [
        (
            &["set", "prod:topic/orders/order", "a=private-attribute"][..],
            "updateOrderConf",
        ),
        (&["set", "prod:ns/config", "a=private-attribute"], "updateNamesrvConfig"),
        (
            &["new", "prod:user/private-client", "--like", "library:user/other"],
            "copyUser",
        ),
        (&["rm", "prod:acl/private-client"], "deleteAcl"),
        (&["run", "elect", "prod:broker/broker-a"], "electMaster"),
        (
            &["run", "clean-metadata", "prod:controller/ctrl"],
            "cleanBrokerMetadata",
        ),
    ] {
        let preview = cluster.invoke(args, None, 0).await;
        assert_eq!(preview["legacyCommand"], command);
        assert_eq!(preview["blocked"], true);
        assert_eq!(preview["applyAvailable"], false);
        cluster
            .invoke(args, Some(preview["digest"].as_str().unwrap()), 64)
            .await;
    }
}

#[tokio::test]
async fn new_refuses_a_group_that_appeared_on_one_master_after_preview() {
    let mut cluster = Cluster::start([None, None]).await;
    let preview = cluster.invoke(NEW, None, 0).await;
    cluster.brokers[1].get_mut().retries = Some(3);
    cluster.invoke(NEW, None, 64).await;
    cluster.invoke(NEW, Some(preview["digest"].as_str().unwrap()), 64).await;
}

#[tokio::test]
async fn new_like_tracks_each_logical_broker_and_rejects_a_changed_template() {
    let mut cluster = Cluster::start([None, None]).await;
    cluster.brokers[0].get_mut().template_retries = Some(3);
    cluster.brokers[1].get_mut().template_retries = Some(9);
    let args = &["new", "prod:group/orders", "--like", "library:group/template"];
    let plan = cluster.invoke(args, None, 0).await;
    for (broker, retries) in [("broker-a", 3), ("broker-b", 9)] {
        assert_eq!(plan["brokers"][broker]["fields"]["retry-max-times"]["target"], retries);
    }
    cluster.brokers[1].get_mut().template_retries = Some(6);
    cluster.invoke(args, Some(plan["digest"].as_str().unwrap()), 64).await;
    let mut override_args = args.to_vec();
    override_args.push("retry-max-times=8");
    let review = cluster.verified(&override_args).await;
    assert_eq!(review["review"]["action"]["like"], "library:group/template");
}

#[tokio::test]
async fn new_requires_absence_and_reads_back_each_group() {
    let cluster = Cluster::start([None, None]).await;
    let plan = cluster.verified(NEW).await;
    assert_eq!(
        plan["review"]["brokers"]["broker-a"]["fields"]["retry-max-times"],
        json!({"current":null,"target":8})
    );
}

#[tokio::test]
async fn rm_blocks_online_and_incomplete_usage_on_one_master() {
    for (activity, unknown) in [(Activity::Online, false), (Activity::Unavailable, true)] {
        let mut cluster = Cluster::start([Some(3), Some(5)]).await;
        cluster.brokers[1].get_mut().activity = activity;
        let preview = cluster.invoke(RM, None, 0).await;
        assert_eq!(preview["usage"]["unknown"], unknown);
        if !unknown {
            assert_eq!(preview["usage"]["groups"]["orders"]["clients"], 1);
        }
        assert_eq!(preview["blocked"], true);
        assert_eq!(preview["applyAvailable"], false);
        cluster.invoke(RM, Some(preview["digest"].as_str().unwrap()), 64).await;
    }
}

#[tokio::test]
async fn rm_requires_a_fresh_digest_for_an_in_use_override() {
    let mut cluster = Cluster::start([Some(3), Some(5)]).await;
    cluster.brokers[1].get_mut().activity = Activity::Online;
    let blocked = cluster.invoke(RM, None, 0).await;
    let args = &["rm", "prod:group/orders", "--even-if-in-use"];
    cluster
        .invoke(args, Some(blocked["digest"].as_str().unwrap()), 64)
        .await;
    let plan = cluster.verified(args).await;
    assert_eq!(plan["review"]["action"]["evenIfInUse"], true);
}

#[tokio::test]
async fn rm_rechecks_usage_after_confirmation_and_before_dispatch() {
    for (activity, code) in [
        // The preview and the initial --apply observation precede confirmation.
        (Activity::ConnectOnLookup(3), 64),
        (Activity::ConnectAfterIntent, 70),
    ] {
        let mut cluster = Cluster::start([Some(3), Some(5)]).await;
        cluster.brokers[1].get_mut().activity = activity;
        let preview = cluster.invoke(RM, None, 0).await;
        assert_eq!(preview["blocked"], false);
        let result = cluster
            .invoke(RM, Some(preview["digest"].as_str().unwrap()), code)
            .await;
        cluster.assert_no_writes();
        assert!(cluster.brokers[1].borrow().lookups >= 3);
        if code == 70 {
            assert_eq!(result["unchanged"], json!(["broker-a", "broker-b"]));
        }
    }
}

#[tokio::test]
async fn rm_stops_before_the_next_master_if_a_client_connects_after_the_first_deletion() {
    let mut cluster = Cluster::start([Some(3), Some(5)]).await;
    // Preview, initial apply, confirmation and durable intent are idle. The
    // next check is after broker-a's verified removal, before deleting on b.
    cluster.brokers[1].get_mut().activity = Activity::ConnectOnLookup(5);
    let preview = cluster.invoke(RM, None, 0).await;
    let result = cluster.invoke(RM, Some(preview["digest"].as_str().unwrap()), 70).await;
    let [a, b] = cluster.brokers.each_ref().map(|broker| broker.borrow());
    assert!(a.read_back && a.retries.is_none());
    assert_eq!(b.lookups, 5);
    assert!(!b.sent);
    assert_eq!(result["changed"], json!(["broker-a"]));
    assert_eq!(result["unchanged"], json!(["broker-b"]));
    assert_eq!(result["brokers"]["broker-a"]["outcome"], "verified");
    assert_eq!(result["brokers"]["broker-b"]["outcome"], "not_attempted");
}

#[tokio::test]
async fn rm_records_original_fields_per_master_and_verifies_absence() {
    let cluster = Cluster::start([Some(3), Some(5)]).await;
    let plan = cluster.verified(RM).await;
    for (name, retries) in [("broker-a", 3), ("broker-b", 5)] {
        assert_eq!(
            plan["review"]["brokers"][name]["fields"]["retry-max-times"],
            json!({"current":retries,"target":null})
        );
        assert_eq!(plan["group_attribute_keys"][name], json!(["owner"]));
    }
}

#[tokio::test]
async fn run_clean_log_records_the_selected_master_response() {
    let args = &["run", "clean-log", "prod:broker/broker-b"];
    for (reply, state, code, get_code) in [
        (ResponseCode::Success, "verified", 0, 0),
        (ResponseCode::NoPermission, "failed", 70, 0),
        (ResponseCode::SystemError, "unknown", 70, 70),
    ] {
        let mut cluster = Cluster::start([None, None]).await;
        cluster.brokers[1].get_mut().clean_log_reply = Some(reply);
        let preview = cluster.invoke(args, None, 0).await;
        assert_eq!(preview["applyAvailable"], true);
        assert_eq!(preview["undo"], "unavailable");
        let result = cluster
            .invoke(args, Some(preview["digest"].as_str().unwrap()), code)
            .await;
        assert!(!cluster.brokers[0].borrow().sent);
        assert!(cluster.brokers[1].borrow().sent);
        assert_eq!(result["undo"], "unavailable");
        assert_eq!(result["brokers"]["broker-b"]["outcome"], state);
        let selected = |condition| if condition { json!(["broker-b"]) } else { json!([]) };
        assert_eq!(result["changed"], selected(state == "verified"));
        assert_eq!(result["uncertain"], selected(state == "unknown"));
        let address = format!("op/{}", result["operationId"].as_str().unwrap());
        let detail = cluster.invoke(&["get", &address], None, get_code).await;
        let rows = detail["rows"].as_array().unwrap();
        assert_eq!(rows.len(), 1);
        let fields = &rows[0]["fields"];
        assert_eq!(fields["object"], "broker/broker-b");
        assert_eq!(fields["action"], "run clean-log");
        assert_eq!(fields["notice"], preview["notice"]);
        assert_eq!(fields["state"], state);
        assert_eq!(fields["undo"], "unavailable");
    }
}
