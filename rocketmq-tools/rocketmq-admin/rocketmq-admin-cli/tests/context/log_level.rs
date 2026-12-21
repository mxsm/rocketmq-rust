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

//! Exercise the real client against two pinned primaries. Only the selected
//! primary may see the temporary filter, even if discovery changes mid-apply.

use std::fs;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;

use rocketmq_model::common::mix_all::string_to_properties;
use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

use super::{Fixture, REFERENCES, lag::serve_frames, loopback, machine, settings};

const LOGGER: &str = "rocketmq_broker::processor";
const FILTER: &str = "info,rocketmq_broker::processor=debug";
const SET: &[&str] = &[
    "set",
    "east-test:broker/broker-a",
    "log-level=debug",
    "--logger",
    LOGGER,
    "--for",
    "1m",
];

struct Cluster {
    fixture: Fixture,
    peers: [TcpListener; 3],
    discovery: Value,
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(self.ops());
    }
}

impl Cluster {
    async fn new(references: &str) -> Self {
        let bind = || TcpListener::bind("127.0.0.1:0");
        let peers = [bind().await.unwrap(), bind().await.unwrap(), bind().await.unwrap()];
        let [ns, a, b] = peers.each_ref().map(|peer| peer.local_addr().unwrap().to_string());
        let fixture = Fixture::new(&(settings(&ns, &a, &b) + references));
        let primary = |name: &str, address: &str| {
            json!({
                "cluster":"EastTestCluster", "brokerName":name, "enableActingMaster":false, "brokerAddrs":{"0":address}
            })
        };
        let discovery = json!({
            "clusterAddrTable":{"EastTestCluster":["broker-a","broker-b"]},
            "brokerAddrTable":{"broker-a":primary("broker-a",&a),"broker-b":primary("broker-b",&b)}
        });
        Self {
            fixture,
            peers,
            discovery,
        }
    }

    fn ops(&self) -> PathBuf {
        self.fixture.file.parent().unwrap().join("ops")
    }

    fn command(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        command
            .kill_on_drop(true)
            .stdin(Stdio::null())
            .env("HOME", &self.fixture.home)
            .env("USERPROFILE", &self.fixture.home)
            .env_remove("ROCKETMQ_ADMIN_CONTEXT")
            .env_remove("ROCKETMQ_ADMIN_CEILING")
            .env_remove("ROCKETMQ_SERIALIZE_TYPE")
            .env_remove("rocketmq.serialize.type")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "legacy-secret-marker")
            .env("ROCKETMQ_ACL_SECRET_KEY", "legacy-secret-marker")
            .env("DOCTOR_TEST_ACCESS", "access-secret-marker")
            .env("DOCTOR_TEST_SECRET", "auth-secret-marker")
            .env("DOCTOR_TEST_TOKEN", "token-secret-marker")
            .args(args)
            .arg("--output=json");
        command
    }

    async fn local(&self, command: &mut Command, exit: i32) -> Value {
        let [ns, a, b] = &self.peers;
        tokio::select! {
            biased;
            _ = ns.accept() => panic!("unexpected discovery"),
            _ = a.accept() => panic!("unexpected primary call"),
            _ = b.accept() => panic!("unexpected call to broker-b"),
            result = tokio::time::timeout(Duration::from_secs(15), command.output()) => machine(result.unwrap().unwrap(), exit),
        }
    }
}

#[tokio::test]
async fn validate_the_entire_request_before_resolving_credentials_or_connecting() {
    let cluster = Cluster::new(REFERENCES).await;
    let mut invalid = Vec::new();
    for (index, text) in [
        (1, "east-test:broker/broker-a/config"),
        (1, "east-test:group/g"),
        (2, "log-level=trace"),
        (4, "rocketmq_broker::auth"),
        (4, "rocketmq_broker::processor::"),
        (4, "rocketmq_broker::processor,other=debug"),
        (6, "59s"),
        (6, "901s"),
        (6, "1.5m"),
        (6, "18446744073709551616m"),
    ] {
        let mut args = SET.to_vec();
        args[index] = text;
        invalid.push(args);
    }
    invalid.push(SET[..3].to_vec());
    invalid.push(SET[..5].to_vec());
    for extra in [
        &["--topic", "Orders"][..],
        &["--broker", "broker-a"],
        &["--review", "file"],
        &["perm=4"],
        &["--max-calls", "1"],
        &["--apply"],
        &["--apply", "--expect", "abcde"],
        &["--note", "incident"],
        &["--apply", "--expect", "abcdef", "--max-calls", "7"],
    ] {
        invalid.push([SET, extra].concat());
    }
    for args in invalid {
        let mut command = cluster.command(&args);
        let document = cluster.local(command.env_remove("DOCTOR_TEST_ACCESS"), 64).await;
        assert_eq!(document["status"], "invalid", "{args:?}");
    }
    let mut command = cluster.command(SET);
    command
        .args(["--apply", "--expect", "abcdef"])
        .env_remove("DOCTOR_TEST_ACCESS");
    let denied = cluster.local(&mut command, 77).await;
    assert!(denied["error"].as_str().unwrap().contains("AccessKey"));
    let mut command = cluster.command(SET);
    command
        .args(["--apply", "--expect", "abcdef"])
        .env("ROCKETMQ_ADMIN_CEILING", "read");
    assert_eq!(cluster.local(&mut command, 77).await["status"], "denied");
    assert!(!cluster.ops().exists());
}

fn available() -> Value {
    json!({
        "authDiagnosticsSupported":"true", "authAuthenticationEnabled":"true", "authAuthorizationEnabled":"true",
        "sreLogFilterControlSupported":"true", "sreLogFilterEffective":"info", "private":"runtime-secret-marker"
    })
}

#[tokio::test]
async fn an_anonymous_context_never_uses_the_ambient_acl_identity() {
    let cluster = Cluster::new("").await;
    let [ns, a, b] = &cluster.peers;
    let (mut names, mut reads) = (vec![], vec![]);
    let mut command = cluster.command(SET);
    command.args(["--apply", "--expect", "abcdef"]);
    let output = tokio::select! {
        _ = loopback::serve(ns, &mut names, false, |code| {
            assert_eq!(code, 106);
            Some((0, cluster.discovery.clone()))
        }) => unreachable!(),
        _ = loopback::serve(a, &mut reads, false, |code| {
            assert_eq!(code, 28);
            Some((0, json!({"table": available()})))
        }) => unreachable!(),
        _ = b.accept() => panic!("unexpected call to broker-b"),
        result = tokio::time::timeout(Duration::from_secs(15), command.output()) => result.unwrap().unwrap(),
    };
    let denied = machine(output, 77);
    assert!(denied["error"].as_str().unwrap().contains("AccessKey"));
    assert_eq!(names, [106]);
    assert_eq!(reads, [28]);
    assert!(!cluster.ops().exists());
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Case {
    Ready,
    ReadCeiling,
    Unsupported,
    AuthenticationOff,
    AuthorizationOff,
    ReloadDisabled,
    WrongDigest,
    ActiveOn(usize),
    Repinned,
    FilterDrift,
    ReadDenied,
    WriteDenied,
    LostAck,
    WriteSystemError,
    WrongHolder,
    WrongFilter,
}

fn reply(code: i32) -> RemotingCommand {
    RemotingCommand::create_response_command_with_code(code)
}

#[derive(Default)]
struct Effect {
    holder: Option<String>,
    expiry: Option<i64>,
}

impl Effect {
    fn respond(&mut self, cluster: &Cluster, case: Case, req: &RemotingCommand, n: usize) -> Option<RemotingCommand> {
        assert_eq!(req.ext_field("AccessKey"), Some("access-secret-marker"));
        if req.code() == 25 {
            assert_eq!(n, 4, "a write requires three fresh runtime reads");
            let log = cluster.ops();
            let files = fs::read_dir(log)
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .filter(|n| n.to_str().unwrap().ends_with(".json"))
                .collect::<Vec<_>>();
            assert_eq!(files.len(), 1);
            assert!(
                files[0].to_str().unwrap().ends_with(".plan.json"),
                "durable intent before dispatch"
            );
            let body = std::str::from_utf8(req.body().unwrap()).unwrap();
            let properties = string_to_properties(body).unwrap();
            assert_eq!(properties.len(), 4);
            assert_eq!(properties["logFilter"].as_str(), FILTER);
            assert_eq!(properties["logFilterTtlSeconds"].as_str(), "60");
            assert!(properties.contains_key("logFilterReason"));
            let holder = properties["logFilterRequestId"].to_string();
            assert_eq!(holder.len(), 32);
            assert!(self.holder.replace(holder).is_none(), "never replay an uncertain write");
            return match case {
                Case::WriteDenied => Some(reply(16)),
                Case::LostAck => None,
                Case::WriteSystemError => Some(reply(1)),
                _ => Some(reply(0)),
            };
        }
        assert_eq!(req.code(), 28);
        let mut table = available();
        match case {
            Case::Unsupported => table = json!({"brokerVersionDesc":"V5_5_0"}),
            Case::ReadDenied => return Some(reply(16)),
            Case::FilterDrift if n == 2 => table["sreLogFilterEffective"] = json!("info,another=debug"),
            Case::ReloadDisabled => table["sreLogFilterControlSupported"] = json!("false"),
            Case::AuthenticationOff => table["authAuthenticationEnabled"] = json!("false"),
            Case::AuthorizationOff => table["authAuthorizationEnabled"] = json!("false"),
            Case::ActiveOn(read) if read == n => {
                table["sreLogFilterActiveOperationId"] = json!("holder-secret-marker");
                // An elapsed deadline alone does not prove that the Broker has restored the filter.
                table["sreLogFilterExpiresAtMillis"] = json!("1");
            }
            _ => {}
        }
        if let Some(holder) = &self.holder {
            let expiry = chrono::Utc::now().timestamp_millis() + 60_000;
            self.expiry = Some(expiry);
            table["sreLogFilterActiveOperationId"] = json!(if case == Case::WrongHolder {
                "holder-secret-marker"
            } else {
                holder.as_str()
            });
            table["sreLogFilterExpiresAtMillis"] = json!(expiry.to_string());
            table["sreLogFilterEffective"] = json!(if case == Case::WrongFilter { "debug" } else { FILTER });
        }
        Some(reply(0).set_body(serde_json::to_vec(&json!({"table":table})).unwrap()))
    }
}

impl Cluster {
    async fn request(&self, case: Case, digest: Option<&str>, exit: i32) -> Value {
        let [ns, a, b] = &self.peers;
        let mut command = self.command(SET);
        if let Some(digest) = digest {
            command.args(["--apply", "--expect", digest, "--max-calls", "8"]);
        } else {
            command.args(["--max-calls", "2"]);
            if case == Case::ReadCeiling {
                command.env("ROCKETMQ_ADMIN_CEILING", "read");
            }
        }
        let (mut discovery, mut calls) = (vec![], vec![]);
        let mut effect = Effect::default();
        let output = tokio::select! {
            _ = serve_frames(ns, &mut discovery, 3, |req, n| {
                assert_eq!(req.code(), 106);
                let mut inventory = self.discovery.clone();
                if case == Case::Repinned && n == 3 {
                    // A new alias on the other primary must block this write to A.
                    inventory["brokerAddrTable"]["broker-b"]["brokerAddrs"]["0"] = json!(a.local_addr().unwrap().to_string());
                }
                Some(reply(0).set_body(serde_json::to_vec(&inventory).unwrap()))
            }) => unreachable!(),
            _ = serve_frames(a, &mut calls, 5, |req, n| effect.respond(self, case, req, n)) => unreachable!(),
            _ = b.accept() => panic!("unexpected call to broker-b"),
            result = tokio::time::timeout(Duration::from_secs(15), command.output()) => result.unwrap().unwrap(),
        };
        let doc = machine(output, exit);
        let data = &doc["data"];
        let (discoveries, expected_calls) = match (digest, case) {
            (None, _)
            | (
                _,
                Case::ReadCeiling
                | Case::AuthenticationOff
                | Case::AuthorizationOff
                | Case::WrongDigest
                | Case::ReloadDisabled
                | Case::ReadDenied
                | Case::Unsupported
                | Case::ActiveOn(1),
            ) => (1, &[28][..]),
            (_, Case::ActiveOn(2) | Case::FilterDrift) => (2, &[28, 28][..]),
            (_, Case::Repinned) => (3, &[28, 28][..]),
            (_, Case::ActiveOn(_)) => (3, &[28, 28, 28][..]),
            (_, Case::WriteDenied | Case::LostAck | Case::WriteSystemError) => (3, &[28, 28, 28, 25][..]),
            (_, Case::Ready | Case::WrongFilter | Case::WrongHolder) => (3, &[28, 28, 28, 25, 28][..]),
        };
        assert_eq!(discovery, vec![106; discoveries], "{case:?}");
        assert_eq!(calls, expected_calls, "{case:?}");
        if discoveries < 3 {
            assert!(!self.ops().exists());
        } else {
            let id = data["operationId"].as_str().unwrap();
            assert_eq!(id.len(), 8);
            assert_eq!(data["receiptSaved"], true);
            assert_eq!(data["shutdownClean"], true);
            let plan = fs::read_to_string(self.ops().join(format!("{id}.plan.json"))).unwrap();
            let receipt = fs::read_to_string(self.ops().join(format!("{id}.result.json"))).unwrap();
            for saved in [&plan, &receipt] {
                assert!(!saved.contains("secret-marker") && !saved.contains("127.0.0.1"));
            }
            if let Some(holder) = effect.holder {
                assert!(!doc.to_string().contains(&holder) && !plan.contains(&holder) && !receipt.contains(&holder));
            }
            if exit == 0 {
                assert_eq!(data["expiresAtMillis"], effect.expiry.unwrap().to_string());
            } else {
                assert_eq!(data.get("expiresAtMillis"), Some(&Value::Null));
            }
        }
        doc
    }

    async fn apply(&self, case: Case, exit: i32) -> Value {
        let preview = self.request(Case::Ready, None, 0).await;
        let data = &preview["data"];
        assert_eq!(data["applyAvailable"], true);
        assert_eq!(data["object"], "broker/broker-a");
        assert_eq!(data["field"], "log-level");
        assert_eq!(data["logger"], LOGGER);
        assert_eq!(data["current"], "info");
        assert_eq!(data["level"], "debug");
        assert_eq!(data["ttlSeconds"], 60);
        let digest = data["digest"].as_str().unwrap();
        assert_eq!(digest.len(), 6);
        if case == Case::WrongDigest {
            let wrong = if digest == "abcdef" { "123abc" } else { "abcdef" };
            return self.request(case, Some(wrong), exit).await;
        }
        self.request(case, Some(digest), exit).await
    }
}

#[tokio::test]
async fn one_signed_write_is_verified_by_the_exact_holder_filter_and_deadline() {
    let cluster = Cluster::new(REFERENCES).await;
    let doc = cluster.apply(Case::Ready, 0).await;
    assert_eq!(doc["status"], "complete");
    let data = &doc["data"];
    assert_eq!(data["result"], "verified");
    let expiry = data["expiresAtMillis"].as_str().unwrap().parse::<i64>().unwrap();
    let op = format!("op/{}", data["operationId"].as_str().unwrap());
    for args in [&["ls", "ops"][..], &["get", &op]] {
        let report = cluster.local(&mut cluster.command(args), 0).await;
        let fields = &report["data"]["rows"][0]["fields"];
        assert_eq!(fields["logger"], LOGGER);
        assert_eq!(fields["expires_at_millis"], expiry);
        assert_eq!(fields["result"], "verified");
    }
    cluster.local(&mut cluster.command(&["undo", &op]), 64).await;
}

#[tokio::test]
async fn refuse_without_authority_and_redact_every_remote_remark() {
    for (case, reason) in [
        (Case::AuthenticationOff, "authentication"),
        (Case::AuthorizationOff, "authorization"),
        (Case::ReadDenied, "accesskey"),
        (Case::ReloadDisabled, "reload"),
        (Case::WriteDenied, "accesskey"),
    ] {
        let cluster = Cluster::new(REFERENCES).await;
        let doc = cluster.apply(case, 77).await;
        assert_eq!(doc["status"], "denied");
        assert!(
            doc["error"].as_str().unwrap().to_lowercase().contains(reason),
            "{case:?}"
        );
        if case == Case::WriteDenied {
            assert_eq!(doc["data"]["result"], "failed");
        }
    }
}

#[tokio::test]
async fn no_legacy_write_and_no_replacement_at_any_observation() {
    let preview = Cluster::new(REFERENCES).await.request(Case::ReadCeiling, None, 0).await;
    assert_eq!(preview["data"]["applyAvailable"], false);
    assert!(preview["data"]["reason"].as_str().unwrap().contains("ceiling"));
    for case in [Case::Unsupported, Case::ActiveOn(1)] {
        let cluster = Cluster::new(REFERENCES).await;
        let preview = cluster.request(case, None, 0).await;
        assert_eq!(preview["data"]["applyAvailable"], false);
        assert!(preview["data"]["reason"].is_string());
        cluster.request(case, Some("abcdef"), 64).await;
    }
    for case in [Case::WrongDigest, Case::ActiveOn(2), Case::FilterDrift] {
        Cluster::new(REFERENCES).await.apply(case, 64).await;
    }
    for (case, reason) in [(Case::ActiveOn(3), "active"), (Case::Repinned, "inventory")] {
        let doc = Cluster::new(REFERENCES).await.apply(case, 70).await;
        assert_eq!(doc["status"], "partial");
        assert_eq!(doc["data"]["result"], "not attempted");
        assert!(doc["data"]["reason"].as_str().unwrap().to_lowercase().contains(reason));
    }
}

#[tokio::test]
async fn a_lost_ack_or_mismatched_verification_never_replays_or_promises_restoration() {
    for case in [
        Case::LostAck,
        Case::WriteSystemError,
        Case::WrongHolder,
        Case::WrongFilter,
    ] {
        let doc = Cluster::new(REFERENCES).await.apply(case, 70).await;
        assert_eq!(doc["status"], "partial");
        assert_eq!(doc["data"]["result"], "unknown");
    }
}
