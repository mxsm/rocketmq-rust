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

//! Process-level checks for the shared entry boundary. Keep the test process's
//! own environment unchanged, including when passing malformed OS values.

use std::ffi::OsStr;
use std::io::ErrorKind;
use std::net::TcpListener;
use std::process::{Command, Output};

use serde_json::Value;

const ADMIN: &str = env!("CARGO_BIN_EXE_rocketmq-admin-cli");
const RS: &str = env!("CARGO_BIN_EXE_rocketmq-rs");

fn run(bin: &str, ceiling: impl AsRef<OsStr>, args: &[&str], code: i32) -> Output {
    let ns = TcpListener::bind("127.0.0.1:0").unwrap();
    ns.set_nonblocking(true).unwrap();
    let endpoint = ns.local_addr().unwrap().to_string();
    let output = Command::new(bin)
        .args(args)
        .env("ROCKETMQ_ADMIN_CEILING", ceiling)
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env("NAMESRV_ADDR", &endpoint)
        // Invalid credentials would fail setup if a full session were attempted.
        .env("ROCKETMQ_ACL_ACCESS_KEY", "credential-secret-marker")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .output()
        .unwrap();
    assert_eq!(ns.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(output.status.code(), Some(code), "{args:?}: {output:?}");
    for stream in [&output.stdout, &output.stderr] {
        let text = String::from_utf8_lossy(stream);
        assert!(!text.contains("secret-marker") && !text.contains(&endpoint), "{text}");
    }
    output
}

#[test]
fn read_refuses_legacy_tasks_aliases_and_writes_before_dispatch() {
    for (bin, args) in [
        (ADMIN, &["topic", "topicList"][..]),
        (ADMIN, &["topic", "deleteTopic", "-t", "secret-marker", "-y"]),
        (RS, &["mqadmin-rs", "topicList"]),
        (RS, &["mqadmin-rs", "deleteTopic", "-t", "secret-marker", "-y"]),
        (RS, &["watch", "lag", "--help"]),
        (RS, &["find", "lag"]),
        (RS, &["set", "group/secret-marker", "--apply", "--allow-unknown"]),
        (RS, &["set", "topic/secret-marker", "perm=4", "--apply=true"]),
        (RS, &["lab", "--from", "prod:topic/secret-marker"]),
        (RS, &["set", "prod:topic/secret-marker", "perm=4", "--rehearse"]),
        (RS, &["set", "--rehearse=true", "prod:topic/secret-marker", "perm=4"]),
        (RS, &["undo", "op/7e91", "--apply", "--expect", "secret-marker"]),
        (RS, &["undo", "op/7e91", "--apply=true"]),
        (RS, &["rm", "topic/secret-marker", "--apply"]),
        (RS, &["new", "group/secret-marker", "--apply=true"]),
        (RS, &["run", "deliver", "--apply"]),
        (
            RS,
            &[
                "run",
                "send",
                "topic/secret-marker",
                "--body",
                "secret-marker",
                "--apply",
            ],
        ),
        (RS, &["run", "clean-ops", "--context-file", "secret-marker"]),
        (RS, &["--verbose", "mqadmin-rs", "topicList"]),
    ] {
        let result = run(bin, "read", args, 77);
        assert!(result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("ROCKETMQ_ADMIN_CEILING=read"));
    }
}

#[test]
fn invalid_ceiling_fails_closed_without_echoing_the_value() {
    for value in ["", "READ", "read ", " write", "private-secret-marker"] {
        for bin in [ADMIN, RS] {
            let result = run(bin, value, &["--version"], 64);
            assert!(result.stdout.is_empty());
            assert!(String::from_utf8_lossy(&result.stderr).contains("ROCKETMQ_ADMIN_CEILING"));
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        run(RS, OsStr::from_bytes(b"read\xff"), &["ls", "topics"], 64);
    }
    let output = run(RS, "invalid", &["__complete", "group/ord"], 64);
    assert!(output.stdout.is_empty() && output.stderr.is_empty());
}

#[test]
fn denied_preview_json_preserves_failure_even_with_allow_unknown() {
    for (level, args, code, status) in [
        (
            "read",
            &[
                "set",
                "topic/secret-marker",
                "perm=4",
                "--apply",
                "--allow-unknown",
                "--output=json",
            ][..],
            77,
            "denied",
        ),
        (
            "secret-marker",
            &["ls", "groups", "--allow-unknown", "--output", "json"],
            64,
            "invalid",
        ),
    ] {
        let output = run(RS, level, args, code);
        assert!(output.stderr.is_empty());
        let response: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(response["schema"], "rocketmq.admin/v1");
        assert_eq!(response["status"], status);
        assert_eq!(response["exitCode"], code);
    }
}

#[test]
fn permitted_preview_commands_stay_local_when_no_read_is_needed() {
    for args in [
        &["--help"][..],
        &["--version", "--verbose"],
        &["ls", "groups", "--explain", "--where", "lag > 10000"],
        &["get", "--help"],
        &["set", "--help"],
        &["lab", "--help"],
        &["new", "--help"],
        &["undo", "--help"],
        &["rm", "--help"],
        &["run", "send", "--help"],
        &["refs", "--help"],
        &["why", "--help"],
        &["wait", "--help"],
        &["watch", "--help"],
        &["record", "--help"],
        &["--show-target", "--help"],
        &["catalog", "--output", "json"],
        &["--generate-completion=bash"],
        &["completion", "powershell"],
    ] {
        let output = run(RS, "read", args, 0);
        assert!(
            output.stderr.is_empty() && !output.stdout.is_empty(),
            "{args:?}: {output:?}"
        );
    }
}

#[test]
fn set_requires_a_registered_context_and_rejects_unknown_evidence_overrides() {
    for args in [
        &["set", "topic/secret-marker", "perm=4"][..],
        &["new", "group/secret-marker"],
        &["rm", "topic/secret-marker"],
        &["run", "deliver"],
        &["set", "topic/secret-marker", "perm=4", "-n", "127.0.0.1:9876"],
        &["set", "topic/secret-marker", "perm=4", "--allow-unknown"],
    ] {
        let result = run(RS, "read", args, 64);
        assert!(result.stdout.is_empty() && !result.stderr.is_empty());
    }
}

#[test]
fn recording_rejects_missing_destinations_and_write_flags_before_discovery() {
    for args in [
        &["record", "group/secret-marker", "--once"][..],
        &["record", "group/orders", "-o", "secret-marker", "--apply"],
        &["record", "group/orders", "-o", "secret-marker", "--every", "0s"],
    ] {
        let result = run(RS, "read", args, 64);
        assert!(result.stdout.is_empty() && !result.stderr.is_empty());
    }
}

#[test]
fn polling_rejects_unsupported_options_before_discovery() {
    for args in [
        &[
            "wait",
            "group/secret-marker",
            "--until",
            "lag < 1",
            "--timeout",
            "1m",
            "--allow-unknown",
        ][..],
        &["watch", "group/secret-marker", "--allow-unknown"],
        &["watch", "group/secret-marker", "--apply"],
        &["watch", "group/secret-marker", "--rounds", "3"],
    ] {
        let output = run(RS, "read", &[args, &["--output=json"]].concat(), 64);
        assert!(output.stderr.is_empty());
        let response: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(response["operation"], args[0]);
        assert_eq!(response["status"], "invalid");
    }
}

#[test]
fn why_rejects_unsupported_targets_and_options_before_discovery() {
    for args in [
        &["why", "topic/secret-marker"][..],
        &["why", "group/secret-marker/config"],
        &["why", "broker/secret-marker:0"],
        &["why", "broker/127.0.0.1"],
        &["why", "broker/token=secret-marker"],
        &["record", "broker/token=secret-marker", "--once", "-o", "absent.rmqrec"],
        &["why", "prod:broker/secret-marker:1"],
        &["why", "broker/secret-marker/replicas"],
        &["why", "broker/secret-marker", "--topic", "Orders"],
        &["why", "broker/secret-marker", "--apply"],
        &["why", "prod:cluster/secret-marker/replicas"],
        &["why", "cluster/secret-marker", "--topic", "Orders"],
        &["why", "cluster/secret-marker", "--cluster", "other"],
        &[
            "record",
            "cluster/secret-marker",
            "--cluster",
            "other",
            "-o",
            "absent.rmqrec",
            "--once",
        ],
        &["why", "group/orders", "--topic", "topic/secret-marker"],
        &["why", "group/secret-marker", "--apply"],
        &["why", "group/orders", "--fail-on", "secret-marker"],
        &["why", "group/orders", "--group", "secret-marker"],
        &["why", "broker/broker-a", "--group", "secret-marker"],
        &["why", "cluster/prod-a", "--group", "secret-marker"],
        &["why", "msg/7F00000100002A9F000000000000002A"],
        &[
            "why",
            "msg/7F00000100002A9F000000000000002A/trace",
            "--group",
            "secret-marker",
        ],
        &["why", "msg/Orders@broker-a:0#1", "--group", "group/secret-marker"],
        &[
            "why",
            "msg/Orders@broker-a:0#1",
            "--group",
            "secret-marker",
            "--topic",
            "Orders",
        ],
        &[
            "record",
            "group/orders",
            "--group",
            "secret-marker",
            "-o",
            "absent.rmqrec",
            "--once",
        ],
    ] {
        let output = run(RS, "read", args, 64);
        assert!(output.stdout.is_empty() && !output.stderr.is_empty());
    }
}
