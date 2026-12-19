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

//! Drive the public command through conditional writes and a distinct read-back RPC.

use std::path::Path;
use std::process::Stdio;

use super::*;

#[path = "undo.rs"]
mod undo;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    RestoreAfterRead,
    ChangeDuringPreflight,
    Conflict,
    BadReadback,
    Unsupported,
    Unconfirmed,
}

struct Peer {
    retries: i32,
    expected_retries: i32,
    queues: i32,
    version: u64,
    fault: Fault,
    sent: bool,
    read_back: bool,
}

impl Peer {
    fn new(retries: i32, queues: i32, version: u64) -> Self {
        Self {
            retries,
            expected_retries: 8,
            queues,
            version,
            fault: Fault::None,
            sent: false,
            read_back: false,
        }
    }

    fn respond(&mut self, request: RemotingCommand, log: &Path) -> RemotingCommand {
        if request.code() == 339 {
            let rejection = (self.fault == Fault::Unsupported).then_some(ResponseCode::RequestCodeNotSupported);
            return broker(request, 6, rejection);
        }
        assert_eq!(request.ext_field("group"), Some("orders"));
        match request.code() {
            352 => {
                if log.is_dir() && self.fault == Fault::ChangeDuringPreflight {
                    self.retries = 42;
                }
                self.read_back |= self.sent;
                let mut config = serde_json::to_value(SubscriptionGroupConfig::new("orders".into())).unwrap();
                config["retryMaxTimes"] = json!(self.retries);
                config["retryQueueNums"] = json!(self.queues);
                config["attributes"] = json!({"key-marker": "value-marker"});
                let mut response = ok(config);
                response.add_ext_field("subscriptionGroupVersion", self.version.to_string());
                if self.fault == Fault::RestoreAfterRead {
                    self.retries = self.expected_retries;
                    self.version += 1;
                    self.fault = Fault::None;
                }
                response
            }
            337 => {
                assert!(!self.sent, "conditional writes must never be retried");
                self.sent = true;
                let plan = fs::read_dir(log)
                    .unwrap()
                    .map(|entry| entry.unwrap().path())
                    .find(|path| {
                        let Some(id) = path.file_name().unwrap().to_str().unwrap().strip_suffix(".plan.json") else {
                            return false;
                        };
                        !log.join(format!("{id}.result.json")).exists()
                    })
                    .expect("a published intent must precede CAS");
                let intent: Value = serde_json::from_slice(&fs::read(plan).unwrap()).unwrap();
                assert_eq!(intent["note"], "CHG-43");
                let body: Value = serde_json::from_slice(request.get_body().unwrap()).unwrap();
                assert_eq!(body["expectedState"], json!({"kind":"present", "version":self.version}));
                assert_eq!(body["replacement"]["retryMaxTimes"], self.expected_retries);
                assert_eq!(body["replacement"]["retryQueueNums"], self.queues);
                assert!(body["replacement"].get("attributes").is_none());

                self.version += 1;
                let state = json!({"kind":"present", "version":self.version});
                if self.fault == Fault::Conflict {
                    self.retries = 12;
                    return ok(json!({"applied":false, "changed":false, "persistence":"not_required", "state":state}))
                        .set_code(ResponseCode::InvalidParameter);
                }
                if self.fault != Fault::BadReadback {
                    self.retries = self.expected_retries;
                }
                let persistence = if self.fault == Fault::Unconfirmed {
                    "unconfirmed"
                } else {
                    "persisted"
                };
                ok(json!({"applied":true, "changed":true, "persistence":persistence, "state":state}))
            }
            code => panic!("unexpected Broker RPC {code}"),
        }
    }
}

struct Cluster {
    context: Context,
    listeners: [TcpListener; 3],
    a: RefCell<Peer>,
    b: RefCell<Peer>,
}

impl Cluster {
    async fn new() -> Self {
        let bind = || TcpListener::bind("127.0.0.1:0");
        let listeners = [bind().await.unwrap(), bind().await.unwrap(), bind().await.unwrap()];
        let pins = listeners
            .each_ref()
            .map(|listener| listener.local_addr().unwrap().to_string());
        Self {
            context: Context::create(&pins),
            listeners,
            a: RefCell::new(Peer::new(3, 2, 7)),
            b: RefCell::new(Peer::new(5, 4, 10)),
        }
    }

    fn log(&self) -> PathBuf {
        self.context.0.join("ops")
    }

    async fn run(&self, digest: Option<&str>, code: i32) -> Value {
        self.command(&["set", "prod:group/orders", "retry-max-times=8"], digest, code)
            .await
    }

    async fn command(&self, args: &[&str], digest: Option<&str>, code: i32) -> Value {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        cmd.kill_on_drop(true)
            .args(args)
            .args(["--output", "json", "--context-file"])
            .arg(self.context.0.join("contexts.toml"))
            .stdin(Stdio::null())
            .env("HOME", &self.context.0)
            .env("USERPROFILE", &self.context.0)
            .env_remove("ROCKETMQ_ADMIN_CEILING")
            .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
            .env_remove("rocketmq.serialize.type")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE");
        if let Some(expected) = digest {
            cmd.args(["--apply", "--expect", expected, "--note", "CHG-43"]);
        }
        let [ns, a, b] = &self.listeners;
        let entry = |name: &str, socket: &TcpListener| {
            json!({"cluster":"East","brokerName":name,"enableActingMaster":false,
                "brokerAddrs":{"0":socket.local_addr().unwrap().to_string()}})
        };
        let log = self.log();
        let out = tokio::select! {
            out = tokio::time::timeout(Duration::from_secs(30), cmd.output()) => out.unwrap().unwrap(),
            _ = loopback::serve(ns, |req| {
                assert_eq!(req.code(), 106);
                ok(json!({
                    "clusterAddrTable":{"East":["broker-a","broker-b"]},
                    "brokerAddrTable":{"broker-a":entry("broker-a", a), "broker-b":entry("broker-b", b)}
                }))
            }) => unreachable!(),
            _ = loopback::serve(a, |req| self.a.borrow_mut().respond(req, &log)) => unreachable!(),
            _ = loopback::serve(b, |req| self.b.borrow_mut().respond(req, &log)) => unreachable!(),
        };
        assert_eq!(out.status.code(), Some(code), "{out:?}");
        let output = String::from_utf8(out.stdout).unwrap();
        let result: Value = serde_json::from_str(&output).unwrap();
        assert_eq!(result["operation"], args[0]);
        assert_eq!(result["exitCode"], code);
        for text in [&output, &String::from_utf8(out.stderr).unwrap()] {
            assert!(!text.contains("value-marker") && !text.contains("sensitive-remote-detail"));
        }
        result
    }

    async fn preview(&self) -> String {
        let plan = &self.run(None, 0).await["data"];
        assert_eq!(plan["applyAvailable"], true);
        assert!(!self.log().exists());
        plan["digest"].as_str().unwrap().to_owned()
    }

    async fn apply(&self, digest: &str, code: i32, outcomes: [&str; 2]) -> Value {
        let result = self.run(Some(digest), code).await;
        let data = &result["data"];
        assert_eq!(result["status"], if code == 0 { "complete" } else { "partial" });
        assert_eq!(
            result["unknown"].as_array().unwrap().len(),
            data["uncertain"].as_array().unwrap().len()
        );
        let id = data["operationId"].as_str().unwrap();
        assert_eq!(id.len(), 8);
        let record = |kind| {
            let text = fs::read_to_string(self.log().join(format!("{id}.{kind}.json"))).unwrap();
            for hidden in ["value-marker", "sensitive-remote-detail", "127.0.0.1"] {
                assert!(!text.contains(hidden));
            }
            serde_json::from_str::<Value>(&text).unwrap()
        };
        assert_eq!(
            record("plan")["plan"]["group_attribute_keys"]["broker-a"],
            json!(["key-marker"])
        );
        let receipt = record("result");
        for (name, outcome) in ["broker-a", "broker-b"].into_iter().zip(outcomes) {
            assert_eq!(receipt["brokers"][name]["outcome"], outcome);
            assert_eq!(data["brokers"][name]["outcome"], outcome);
        }
        data.clone()
    }
}

#[tokio::test]
async fn digest_guards_fields_while_cas_uses_fresh_per_broker_versions() {
    let mut cluster = Cluster::new().await;
    let digest = cluster.preview().await;
    cluster.b.get_mut().retries += 1;
    cluster.run(Some(&digest), 64).await;
    assert!(!cluster.log().exists());
    assert!(!cluster.a.borrow().sent && !cluster.b.borrow().sent);

    // Restore the reviewed value. Unrelated edits advanced both group tables.
    cluster.b.get_mut().retries -= 1;
    cluster.a.get_mut().version += 3;
    cluster.b.get_mut().version += 7;
    let data = cluster.apply(&digest, 0, ["verified", "verified"]).await;
    assert_eq!(data["changed"], json!(["broker-a", "broker-b"]));
    assert!(cluster.a.borrow().read_back && cluster.b.borrow().read_back);
}

#[tokio::test]
async fn an_unsupported_peer_blocks_all_writes_without_falling_back() {
    let mut cluster = Cluster::new().await;
    let digest = cluster.preview().await;
    cluster.b.get_mut().fault = Fault::Unsupported;
    let result = cluster.run(Some(&digest), 64).await;
    assert!(result["error"].as_str().unwrap().contains("updateSubGroup"));
    assert!(!cluster.log().exists() && !cluster.a.borrow().sent && !cluster.b.borrow().sent);
}

#[tokio::test]
async fn an_already_matching_master_does_not_receive_a_write() {
    let mut cluster = Cluster::new().await;
    cluster.b.get_mut().retries = 8;
    let digest = cluster.preview().await;
    let data = cluster.apply(&digest, 0, ["verified", "unchanged"]).await;
    assert_eq!(data["changed"], json!(["broker-a"]));
    assert_eq!(data["unchanged"], json!(["broker-b"]));
    assert!(cluster.a.borrow().sent && !cluster.b.borrow().sent);
}

#[tokio::test]
async fn matching_readback_cannot_prove_persistence_after_an_unconfirmed_write() {
    let mut cluster = Cluster::new().await;
    cluster.a.get_mut().fault = Fault::Unconfirmed;
    let digest = cluster.preview().await;
    let data = cluster.apply(&digest, 70, ["unknown", "not_attempted"]).await;
    assert_eq!(cluster.a.borrow().retries, 8);
    assert_eq!(data["uncertain"], json!(["broker-a"]));
    assert!(cluster.a.borrow().read_back && !cluster.b.borrow().sent);
}

#[tokio::test]
async fn a_changed_preflight_stops_before_writing_any_broker() {
    let mut cluster = Cluster::new().await;
    cluster.a.get_mut().fault = Fault::ChangeDuringPreflight;
    let digest = cluster.preview().await;
    cluster.apply(&digest, 70, ["failed", "not_attempted"]).await;
    assert!(!cluster.a.borrow().sent && !cluster.b.borrow().sent);
}

#[tokio::test]
async fn equal_bases_are_preflighted_together_before_the_first_write() {
    let mut cluster = Cluster::new().await;
    cluster.b.get_mut().retries = cluster.a.get_mut().retries;
    cluster.b.get_mut().queues = cluster.a.get_mut().queues;
    cluster.b.get_mut().fault = Fault::ChangeDuringPreflight;
    let digest = cluster.preview().await;
    cluster.apply(&digest, 70, ["not_attempted", "failed"]).await;
    assert!(!cluster.a.borrow().sent && !cluster.b.borrow().sent);
}

#[tokio::test]
async fn a_successful_cas_reply_without_matching_readback_stops_the_next_group() {
    let mut cluster = Cluster::new().await;
    cluster.a.get_mut().fault = Fault::BadReadback;
    let digest = cluster.preview().await;
    let data = cluster.apply(&digest, 70, ["unknown", "not_attempted"]).await;
    assert!(cluster.a.borrow().read_back && !cluster.b.borrow().sent);
    assert_eq!(data["uncertain"], json!(["broker-a"]));
    assert_eq!(data["unchanged"], json!(["broker-b"]));
}

#[tokio::test]
async fn second_cas_conflict_leaves_the_first_change_in_place() {
    let mut cluster = Cluster::new().await;
    cluster.b.get_mut().fault = Fault::Conflict;
    let digest = cluster.preview().await;
    let data = cluster.apply(&digest, 70, ["verified", "failed"]).await;
    assert_eq!(data["changed"], json!(["broker-a"]));
    assert_eq!(data["unchanged"], json!(["broker-b"]));
    assert_eq!(data["uncertain"], json!([]));
    assert_eq!(
        data["undoCommand"],
        format!("rocketmq-rs undo op/{}", data["operationId"].as_str().unwrap())
    );
    assert_eq!(cluster.a.borrow().retries, 8);
    assert_eq!(cluster.b.borrow().retries, 12);
}
