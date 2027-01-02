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

//! Exercise the real CLI and RocketMQ request codes with a master and a replica.

use std::cell::Cell;
use std::time::Duration;

use clap::Parser;
use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::auth_write_scope::{AUTH_WRITE_SCOPE, DIRECT_ONLY, LOCAL_ONLY};
use serde_json::json;
use tokio::net::TcpListener;

#[path = "support/loopback.rs"]
mod loopback;
use loopback::{command, serve};

const PASSWORD: &str = "sensitive-password-marker";
const USER: &[&str] = &["-u", "alice", "-p", PASSWORD];
const ACL: &[&str] = &["-s", "User:alice", "-r", "Topic:Orders", "-a", "Pub", "-d", "Allow"];
const WRITES: &[(&str, i32, &[&str])] = &[
    ("createUser", 3001, USER),
    ("updateUser", 3002, USER),
    ("deleteUser", 3003, &["-u", "alice", "--yes"]),
    ("createAcl", 3006, ACL),
    ("updateAcl", 3007, ACL),
    ("deleteAcl", 3008, &["-s", "User:alice", "-r", "Topic:Orders", "--yes"]),
];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Cluster,
    Direct,
    FirstDenied,
    AllDenied,
    Missing,
}

async fn exercise(operation: &str, code: i32, args: &[&str], case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let absent = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let brokers = [addr(&master), addr(&replica)];
    let discover = |request: RemotingCommand| {
        assert!(case != Case::Direct, "direct write must skip discovery");
        assert_eq!(request.code(), 106);
        let info = json!({
            "clusterAddrTable": {"east": ["a"]},
            "brokerAddrTable": {"a": {
                "cluster": "east", "brokerName": "a", "enableActingMaster": false,
                "brokerAddrs": {"0": brokers[0], "1": brokers[1]}
            }}
        });
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&info).unwrap())
    };
    let mut cli = command(&["auth", operation], &addr(&ns));
    cli.args(args);
    if case == Case::Direct {
        cli.args(["-b", &brokers[1]]);
    } else {
        cli.args(["-c", "east"]);
    }
    if case == Case::Missing {
        // The expected set is a lower bound. The unlisted replica must still receive the write.
        cli.arg("--expect-broker")
            .arg(format!("{},{}", brokers[0], addr(&absent)))
            .arg("--expect-broker")
            .arg(&brokers[0]);
    }
    let seen = [Cell::new(None), Cell::new(None)];
    let reply = |index: usize, request: RemotingCommand| {
        assert_eq!(request.code(), code, "{operation}");
        assert_eq!(
            request.ext_field(AUTH_WRITE_SCOPE),
            (case == Case::Direct).then_some(DIRECT_ONLY)
        );
        let first = seen.iter().all(|slot| slot.get().is_none());
        let denied = case == Case::AllDenied || (first && case == Case::FirstDenied);
        assert!(seen[index].replace(Some(denied)).is_none(), "duplicate {operation}");
        RemotingCommand::create_response_command_with_code(if denied { 16 } else { 0 })
    };
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&ns, discover) => unreachable!(),
        _ = serve(&master, |cmd| reply(0, cmd)) => unreachable!(),
        _ = serve(&replica, |cmd| reply(1, cmd)) => unreachable!(),
        _ = absent.accept() => panic!("--expect-broker must never add unadvertised destinations"),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("{operation} did not finish"),
    };
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    for secret in [PASSWORD, "sensitive-remote-detail"] {
        assert!(!stdout.contains(secret) && !stderr.contains(secret));
    }
    let expected = match case {
        Case::Direct | Case::Cluster => 0,
        Case::FirstDenied | Case::Missing => 70,
        Case::AllDenied => 77,
    };
    assert_eq!(output.status.code(), Some(expected), "{operation}: {stderr}");
    for (index, broker) in brokers.iter().enumerate() {
        if case == Case::Direct && index == 0 {
            assert!(seen[index].get().is_none());
            assert!(!stdout.contains(broker));
            continue;
        }
        let denied = seen[index].get().expect("broker did not receive write");
        if expected == 0 {
            assert!(stdout.contains(broker), "{operation}: {stdout}");
        } else {
            let status = if denied { "denied" } else { "applied" };
            assert!(stderr.contains(&format!("{operation} {broker} {status}")), "{stderr}");
        }
    }
    if case == Case::Missing {
        assert!(stderr.contains(&format!("{operation} {} missing", addr(&absent))));
    }
}

#[tokio::test]
async fn all_six_cluster_writes_reach_master_and_replica_once() {
    for &(operation, code, args) in WRITES {
        exercise(operation, code, args, Case::Cluster).await;
    }
}

#[tokio::test]
async fn cluster_keeps_writing_after_denial_and_distinguishes_all_denied() {
    for case in [Case::FirstDenied, Case::AllDenied] {
        exercise("updateUser", 3002, USER, case).await;
    }
}

#[tokio::test]
async fn missing_expected_member_is_reported_without_contacting_it() {
    exercise("updateAcl", 3007, ACL, Case::Missing).await;
}

#[tokio::test]
async fn java_signing_is_explicit_and_a_denial_never_changes_the_algorithm() {
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = broker.local_addr().unwrap().to_string();
    for (algorithm, encoded_len) in [(None, 44), (Some("HmacSHA1"), 28), (Some("HmacSHA256"), 44)] {
        let mut cli = command(&["auth", "updateUser", "-b", &addr], &addr);
        cli.args(USER)
            .env("ROCKETMQ_ACL_ACCESS_KEY", "operator")
            .env("ROCKETMQ_ACL_SECRET_KEY", "synthetic-secret");
        if let Some(name) = algorithm {
            cli.args(["--signature-algorithm", name]);
        }
        let attempted = Cell::new(false);
        let deny = |request: RemotingCommand| {
            assert!(!attempted.replace(true), "unexpected retry after denial");
            assert_eq!(request.code(), 3002);
            let fields = request.ext_fields().unwrap();
            assert_eq!(fields.get("Signature").unwrap().len(), encoded_len);
            RemotingCommand::create_response_command_with_code(16)
        };
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = serve(&broker, deny) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("no signed result"),
        };
        assert!(attempted.get());
        assert_eq!(output.status.code(), Some(77));
        for stream in [output.stdout, output.stderr] {
            let text = String::from_utf8(stream).unwrap();
            assert!(!text.contains("synthetic-secret") && !text.contains(PASSWORD));
        }
    }
}

#[tokio::test]
async fn explicit_signing_requires_keys_and_a_supported_algorithm_before_connecting() {
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = broker.local_addr().unwrap().to_string();
    for algorithm in ["HmacSHA1", "HmacSHA256", "automatic"] {
        let mut cli = command(
            &["auth", "updateUser", "-b", &addr, "--signature-algorithm", algorithm],
            &addr,
        );
        cli.args(USER);
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = broker.accept() => panic!("refuse invalid or unsigned requests before connecting"),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("invalid settings did not fail promptly"),
        };
        assert!(!output.status.success());
    }
}

#[tokio::test]
async fn uncertain_write_requires_a_known_local_scope_before_readback_and_is_never_replayed() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = broker.local_addr().unwrap().to_string();
    let discover = |request: RemotingCommand| {
        assert_eq!(request.code(), 106);
        let info = json!({
            "clusterAddrTable": {"east": ["a"]},
            "brokerAddrTable": {"a": {
                "cluster": "east", "brokerName": "a", "enableActingMaster": false,
                "brokerAddrs": {"0": addr}
            }}
        });
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&info).unwrap())
    };
    let master = r#"{"cluster":"east","group":"a","master":1,"epoch":3,"revision":7}"#;
    for (direct, scope, readback, failure) in [
        (false, Ok(None), Some(PASSWORD), None),
        (false, Ok(None), Some("previous"), Some("unconfirmed")),
        (false, Ok(None), Some("****"), Some("unconfirmed")),
        (false, Ok(Some(master)), None, Some("replication_unconfirmed")),
        (true, Ok(Some(master)), None, Some("replication_unconfirmed")),
        (false, Ok(Some("unavailable")), None, Some("replication_unconfirmed")),
        (false, Err(16), None, Some("unconfirmed")),
        (false, Err(-1006), None, Some("unconfirmed")),
    ] {
        let requests = Cell::new(0);
        let java = scope == Ok(None);
        let reply = |request: RemotingCommand| {
            if java {
                assert_eq!(request.ext_field("Signature").unwrap().len(), 28);
            }
            let index = requests.replace(requests.get() + 1);
            match (index, request.code()) {
                (0, 3002) => {
                    assert_eq!(request.ext_field(AUTH_WRITE_SCOPE), direct.then_some(DIRECT_ONLY));
                    RemotingCommand::create_response_command_with_code(-1006)
                }
                (1, 28) => {
                    assert!(request.ext_field(AUTH_WRITE_SCOPE).is_none());
                    let table = match scope {
                        Ok(Some(value)) => json!({"authWriteScope":value}),
                        Ok(None) => json!({}),
                        Err(code) => return RemotingCommand::create_response_command_with_code(code),
                    };
                    RemotingCommand::create_success_response_command()
                        .set_body(serde_json::to_vec(&json!({"table":table})).unwrap())
                }
                (2, 3004) => {
                    let observed = readback.expect("local state cannot confirm replication");
                    let body = json!({"username": "alice", "password": observed, "userType": "Normal", "userStatus": "enable"});
                    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
                }
                _ => panic!("unexpected write or readback"),
            }
        };
        let mut cli = command(&["auth", "updateUser"], &ns.local_addr().unwrap().to_string());
        cli.args(if direct { ["-b", addr.as_str()] } else { ["-c", "east"] })
            .args(USER);
        if java {
            cli.args(["--signature-algorithm", "HmacSHA1"])
                .env("ROCKETMQ_ACL_ACCESS_KEY", "operator")
                .env("ROCKETMQ_ACL_SECRET_KEY", "synthetic-secret");
        }
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = serve(&ns, discover) => unreachable!(),
            _ = serve(&broker, reply) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("no readback result"),
        };
        assert_eq!(requests.get(), 2 + usize::from(readback.is_some()));
        let stderr = String::from_utf8(output.stderr).unwrap();
        let stdout = String::from_utf8(output.stdout).unwrap();
        for secret in [PASSWORD, "sensitive-remote-detail", "synthetic-secret", master] {
            assert!(!stdout.contains(secret) && !stderr.contains(secret));
        }
        assert_eq!(
            output.status.code(),
            Some(if failure.is_some() { 70 } else { 0 }),
            "{stderr}"
        );
        if let Some(status) = failure {
            assert!(stderr.contains(&format!("updateUser {addr} {status}")), "{stderr}");
        }
    }
}

#[tokio::test]
async fn direct_write_only_contacts_the_selected_replica() {
    exercise("updateUser", 3002, USER, Case::Direct).await;
}

#[test]
fn expected_members_require_a_cluster_for_each_write() {
    for &(operation, _, args) in WRITES {
        let mut command = vec!["rocketmq-admin-cli", "auth", operation];
        command.extend_from_slice(args);
        command.extend(["--expect-broker", "a:10911,b:10911", "--expect-broker", "c:10911"]);
        assert!(RocketMQCli::try_parse_from(command.iter().copied().chain(["-c", "east"])).is_ok());
        assert!(RocketMQCli::try_parse_from(command.into_iter().chain(["-b", "a:10911"])).is_err());
    }
}

#[tokio::test]
async fn reconcile_reports_drift_then_repairs_only_the_target_with_explicit_apply() {
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let from = source.local_addr().unwrap().to_string();
    let to = target.local_addr().unwrap().to_string();
    let read = |request: RemotingCommand, password: &str| {
        let body = match request.code() {
            3004 => json!({"username":"alice","password":password,"userType":"Normal","userStatus":"enable"}),
            3010 => json!([]),
            other => panic!("unexpected request in read-only comparison: {other}"),
        };
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
    };
    let target_password = Cell::new("target-secret");
    for (flags, exit, status, user, writes) in [
        (&["--yes"][..], 70, "Drift", "Update", 0),
        (&["--apply", "--yes"], 0, "Repaired", "Update", 1),
        (&[], 0, "Consistent", "Unchanged", 0),
    ] {
        let mut cli = command(&["auth", "reconcile", "-f", &from, "-t", &to, "-u", "alice"], &from);
        cli.args(flags);
        let update = |request: RemotingCommand| {
            if request.code() != 3002 {
                return read(request, target_password.get());
            }
            assert_eq!(writes, 1, "a check must not update the user");
            assert_eq!(request.ext_field(AUTH_WRITE_SCOPE), Some(LOCAL_ONLY));
            assert!(
                target_password.replace("source-secret") == "target-secret",
                "duplicate write"
            );
            let body: serde_json::Value = serde_json::from_slice(request.body().unwrap().as_ref()).unwrap();
            assert!(body["username"] == "alice" && body["password"] == "source-secret");
            RemotingCommand::create_success_response_command()
        };
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = serve(&source, |cmd| read(cmd, "source-secret")) => unreachable!(),
            _ = serve(&target, update) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("reconcile did not finish"),
        };
        let stdout = String::from_utf8(output.stdout).unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        for secret in ["source-secret", "target-secret", "sensitive-remote-detail"] {
            assert!(!stdout.contains(secret) && !stderr.contains(secret));
        }
        assert_eq!(output.status.code(), Some(exit), "{stderr}");
        let expected = format!("status={status} user={user} aclUpserts=0 aclRemovals=0 confirmedWrites={writes}");
        assert!(stdout.contains(&expected), "{stdout}");
    }
}

#[tokio::test]
async fn replicated_repair_requires_a_different_group_and_the_selected_master() {
    let source = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let from = source.local_addr().unwrap().to_string();
    let to = target.local_addr().unwrap().to_string();
    let publication =
        |revision: u64| json!({"cluster":"east","group":"a","master":1,"epoch":3,"revision":revision}).to_string();
    for (source_scope, target_scope, selected, expected_write) in [
        (Some(publication(9)), publication(7), "east/a", None),
        (None, "unavailable".to_string(), "east/a", None),
        (None, publication(7), "east/b", None),
        (None, publication(7), "east/a", Some(-1006)),
        (None, publication(7), "east/a", Some(0)),
    ] {
        let allowed = expected_write.is_some();
        let written = Cell::new(false);
        let respond = |request: RemotingCommand, destination: bool| {
            let mut reply = RemotingCommand::create_success_response_command();
            let body = match request.code() {
                28 => {
                    let scope = if destination {
                        Some(&target_scope)
                    } else {
                        source_scope.as_ref()
                    };
                    match scope {
                        Some(v) => json!({"table":{"authWriteScope":v}}),
                        None => json!({"table":{}}),
                    }
                }
                3004 if allowed => {
                    let pwd = if !destination || written.get() {
                        "source-secret"
                    } else {
                        "target-secret"
                    };
                    json!({"username":"alice","password":pwd,"userType":"Normal","userStatus":"enable"})
                }
                3010 if allowed => json!([]),
                3002 if allowed && destination => {
                    assert!(!written.replace(true));
                    let scope: serde_json::Value =
                        serde_json::from_str(request.ext_field(AUTH_WRITE_SCOPE).unwrap()).unwrap();
                    assert_eq!(
                        scope,
                        serde_json::from_str::<serde_json::Value>(&publication(7)).unwrap()
                    );
                    if expected_write == Some(-1006) {
                        return RemotingCommand::create_response_command_with_code(-1006);
                    }
                    reply.add_ext_field(AUTH_WRITE_SCOPE, publication(8));
                    return reply;
                }
                other => panic!("unexpected request {other} outside the confirmed scope"),
            };
            reply.set_body(serde_json::to_vec(&body).unwrap())
        };
        let mut cli = command(
            &[
                "auth",
                "reconcile",
                "-f",
                &from,
                "-t",
                &to,
                "-u",
                "alice",
                "--apply",
                "--yes",
                "--target-group",
                selected,
            ],
            &from,
        );
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = serve(&source, |cmd| respond(cmd, false)) => unreachable!(),
            _ = serve(&target, |cmd| respond(cmd, true)) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("group repair did not finish"),
        };
        assert_eq!(written.get(), allowed);
        assert_eq!(output.status.success(), expected_write == Some(0));
        if expected_write == Some(-1006) {
            let stdout = String::from_utf8(output.stdout).unwrap();
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(output.status.code(), Some(70));
            assert!(stdout.contains("status=ReplicationUnconfirmed") && stdout.contains("confirmedWrites=0"));
            for secret in ["source-secret", "target-secret", "sensitive-remote-detail"] {
                assert!(!stdout.contains(secret) && !stderr.contains(secret));
            }
        }
    }
}
