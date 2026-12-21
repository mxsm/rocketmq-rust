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

//! Check the observable CLI contract before any remoting or runtime setup.

use std::io::ErrorKind;
use std::net::TcpListener;
use std::process::{Command, Output};

const ADMIN: &str = env!("CARGO_BIN_EXE_rocketmq-admin-cli");
const RS: &str = env!("CARGO_BIN_EXE_rocketmq-rs");

fn command(bin: &str) -> Command {
    let mut cmd = Command::new(bin);
    cmd.env("NO_COLOR", "1")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("NAMESRV_ADDR");
    cmd
}

fn invoke(bin: &str, args: &[&str]) -> Output {
    command(bin).args(args).output().unwrap()
}

#[test]
fn preview_help_teaches_pasteable_addresses_without_changing_legacy_help() {
    let preview = invoke(RS, &["--help"]);
    assert!(preview.status.success() && preview.stderr.is_empty());
    assert_eq!(invoke(RS, &["-h"]), preview);
    let help = String::from_utf8(preview.stdout).unwrap();
    for example in [
        "[env:]kind/name[/facet]",
        "rocketmq-rs why group/NAME",
        "rocketmq-rs why broker/NAME",
        "rocketmq-rs why cluster/NAME",
        "rocketmq-rs why msg/ID --group NAME",
        "rocketmq-rs why msg/TOPIC@BROKER:QUEUE#OFFSET --group NAME",
        "rocketmq-rs record msg/ID --group NAME",
        "prod:msg/7F00000100002A9F000000000000002A",
        "prod:cluster/prod-a",
        "rocketmq-rs record cluster/prod-a",
        "--cluster must match",
        "prod:broker/broker-a",
        "all broker IDs",
        "--fail-on cause",
        "rocketmq-rs wait <ADDRESS>",
        "--until",
        "--hold",
        "--timeout",
        "rocketmq-rs watch <ADDRESS>",
        "rocketmq-rs record <ADDRESS>... -o DIR",
        "watch lag",
        "NDJSON",
        "prod:group/order-service/config",
        "queue/OrderCreated@broker-b:4",
        "msg/OrderCreated@broker-b:4#3201",
        "lite/Orders/eu",
    ] {
        assert!(help.contains(example), "missing {example}");
    }
    for target in ["broker/NAME", "cluster/NAME", "msg/ID"] {
        let usage = help
            .lines()
            .find(|line| line.contains(&format!("why {target}")))
            .unwrap();
        assert!(!usage.contains("--topic"));
        assert_eq!(usage.contains("--group"), target == "msg/ID");
        for flag in ["--all", "--fail-on cause", "--at"] {
            assert!(usage.contains(flag), "{target} missing {flag}");
        }
    }
    let admin = invoke(ADMIN, &["--help"]);
    assert!(admin.status.success());
    assert!(!String::from_utf8(admin.stdout).unwrap().contains("[/facet]"));
}

#[test]
fn lab_and_rehearsal_argument_failures_keep_their_operation_and_redact_input() {
    for args in [
        &["lab", "--context", "secret-marker"][..],
        &["lab", "--from", "prod:topic/secret-marker", "--apply"],
        &["set", "prod:topic/secret-marker", "perm=4", "--help", "--rehearse"],
        &["set", "prod:topic/secret-marker", "perm=4", "--rehearse", "--apply"],
    ] {
        let output = command(RS)
            .args(args)
            .args(["--output", "json"])
            .env_remove("ROCKETMQ_ADMIN_CEILING")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert!(output.stderr.is_empty());
        let result: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(result["operation"], args[0]);
        assert_eq!(result["status"], "invalid");
        assert!(result["error"].as_str().unwrap().contains("rebalancing"));
        assert!(!result.to_string().contains("secret-marker"));
    }
}

#[test]
fn polling_help_distinguishes_a_final_result_from_a_stream() {
    for (verb, example) in [("wait", "lag < 100"), ("watch", "NDJSON")] {
        let output = invoke(RS, &[verb, "--help"]);
        assert!(output.status.success() && output.stderr.is_empty());
        let help = String::from_utf8(output.stdout).unwrap();
        for hint in ["group/order-service", "minimum 2s", "default: 10s", example] {
            assert!(help.contains(hint), "{verb} missing {hint}");
        }
    }
}

#[test]
fn shared_entry_keeps_task_output_byte_identical() {
    for args in [
        &["diagnose", "lag", "--help"][..],
        &["watch", "lag", "--help"],
        &["inspect", "--help"],
        &["plan", "--help"],
        &["snapshot", "--help"],
        &["find", "lag", "--output=json"],
        &["explain", "--help"],
        &["context", "--help"],
        &["doctor", "--help"],
    ] {
        let legacy = invoke(ADMIN, args);
        assert_eq!(invoke(RS, args), legacy, "{args:?}");
        assert!(legacy.status.success() && !legacy.stdout.is_empty(), "{legacy:?}");
    }
}

#[test]
fn diagnose_lag_preserves_structured_failures() {
    let args = [
        "diagnose",
        "lag",
        "--topic",
        "Orders",
        "--group",
        "orders",
        "--context",
        "local",
        "--context-file",
        "missing-context-file",
        "--output=json",
    ];
    let legacy = invoke(ADMIN, &args);
    assert_eq!(legacy.status.code(), Some(64));
    assert!(String::from_utf8_lossy(&legacy.stdout).contains("diagnose.lag"));
    assert_eq!(invoke(RS, &args), legacy);
}

#[test]
fn legacy_names_are_never_dispatched_implicitly() {
    let listener = TcpListener::bind(("127.0.0.1", 0)).unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = listener.local_addr().unwrap().to_string();
    for (path, expected) in [
        (&["cOnSuMeRpRoGrEsS"][..], "consumerProgress"),
        (&["consumer", "consumerProgress"], "consumerProgress"),
        (&["mqadmin", "consumerProgress"], "consumerProgress"),
        (&["deleteTopic"], "deleteTopic"),
        (&["topic", "deleteTopic"], "deleteTopic"),
    ] {
        let output = command(RS)
            .args(path)
            .args([
                "-n",
                &address,
                if expected == "deleteTopic" { "-t" } else { "-g" },
                "secret-marker",
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(64), "{path:?}: {output:?}");
        assert!(output.stdout.is_empty());
        let diagnostic = String::from_utf8(output.stderr).unwrap();
        assert!(diagnostic.contains(&format!("Use    rocketmq-rs mqadmin-rs {expected} <same options>")));
        let new_form = if expected == "consumerProgress" {
            "ls queues --on group/<group>"
        } else {
            "rm topic/<name>"
        };
        assert!(diagnostic.contains(&format!("New    rocketmq-rs {new_form}")));
        assert!(!diagnostic.contains("secret-marker") && !diagnostic.contains(&address));
    }
    assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

#[test]
fn help_and_legacy_guidance_are_scoped_to_the_requested_entry() {
    let help = invoke(RS, &["--help"]);
    assert!(help.status.success());
    let page = String::from_utf8(help.stdout).unwrap();
    assert!(page.contains("Usage: rocketmq-rs") && page.contains("mqadmin-rs"));
    let version = invoke(RS, &["--verbose", "--version"]);
    assert!(version.status.success());
    assert!(version.stdout.starts_with(b"rocketmq-rs\nversion="));
    for name in [
        "mqadmin",
        "topic",
        "dumpCompactionLog",
        "release-checkpoint",
        "verify-set",
    ] {
        let result = invoke(RS, &[name, "--help", "secret-marker"]);
        assert_eq!(result.status.code(), Some(64), "{name}");
        assert!(result.stdout.is_empty());
        let text = String::from_utf8(result.stderr).unwrap();
        assert!(text.contains("Use    rocketmq-rs mqadmin-rs") && !text.contains("New    "));
        assert!(!text.contains("secret-marker"));
    }
    for args in [["unknown-secret-marker"], ["--bad=secret-marker"]] {
        let result = invoke(RS, &args);
        assert_eq!(result.status.code(), Some(64));
        assert!(result.stdout.is_empty());
        let text = String::from_utf8(result.stderr).unwrap();
        assert!(text.contains("unknown verb") && !text.contains("secret-marker") && !text.contains("mqadmin-rs"));
    }
}

#[test]
fn flat_prefix_preserves_help_diagnostics_and_versions() {
    let root = std::path::Path::new(ADMIN)
        .parent()
        .unwrap()
        .join(format!("flat-{}", std::process::id()));
    std::fs::create_dir(&root).unwrap();
    let alias = root.join(format!("mqadmin-rs{}", std::env::consts::EXE_SUFFIX));
    std::fs::hard_link(ADMIN, &alias).unwrap();
    for args in [
        &["--version", "--verbose"][..],
        &["--help"],
        &["help", "TOPICLIST"],
        &["-n", "topic", "consumer", "consumerProgress", "--help"],
        &["consumerProgress", "--groupNme=secret-marker"],
        &["printMsgByQueue", "-p", "false", "-d", "true", "--help"],
        &["addBroker", "--help"],
        &["help", "removeBroker"],
        &["find", "lag", "--output=json"],
    ] {
        let direct = command(alias.to_str().unwrap()).args(args).output().unwrap();
        let prefixed = command(RS).arg("mqadmin-rs").args(args).output().unwrap();
        assert_eq!(prefixed, direct, "{args:?}");
        assert!(!String::from_utf8_lossy(&direct.stderr).contains("secret-marker"));
    }
    std::fs::remove_file(alias).unwrap();
    std::fs::remove_dir(root).unwrap();
}
