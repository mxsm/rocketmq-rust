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

//! A real preview invocation must not need a working cluster to plan a query.

use std::io::ErrorKind;
use std::net::TcpListener;
use std::process::Command;

const RS: &str = env!("CARGO_BIN_EXE_rocketmq-rs");

fn offline(args: &[&str], status: i32) -> String {
    let nameserver = TcpListener::bind("127.0.0.1:0").unwrap();
    nameserver.set_nonblocking(true).unwrap();
    let output = Command::new(RS)
        .args(args)
        .env("NAMESRV_ADDR", nameserver.local_addr().unwrap().to_string())
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .output()
        .unwrap();
    assert_eq!(nameserver.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(output.status.code(), Some(status), "{args:?} {output:?}");
    if status == 0 {
        assert!(output.stderr.is_empty());
        String::from_utf8(output.stdout).unwrap()
    } else {
        assert!(output.stdout.is_empty());
        String::from_utf8(output.stderr).unwrap()
    }
}

#[test]
fn offline_tables_cover_every_list_kind() {
    for (kind, names) in [
        (
            "groups",
            ["lag", "topics", "consume_enabled", "clients", "owner"].as_slice(),
        ),
        ("topics", &["queues", "perm", "type", "groups", "idle_days", "rate"]),
        ("queues", &["lag", "offset", "idle", "growth", "owner"]),
        ("brokers", &["disk", "version", "role", "in_sync"]),
        ("clients", &["client_id", "group", "online"]),
    ] {
        let table = offline(&["ls", kind, "--columns"], 0);
        for column in names {
            assert!(
                table.lines().any(|row| row.split_whitespace().next() == Some(*column)),
                "{table}"
            );
        }
    }
}

#[test]
fn invalid_live_queries_are_rejected_before_discovery() {
    for args in [
        &["ls", "queues"][..],
        &["ls", "clients", "--on", "topic/private-literal"],
        &["ls", "groups", "--where", "lag = 'private-literal' AND )"],
        &["get", "topic/private-literal", "--on", "group/orders"],
        &["get", "client/private-literal", "--on", "topic/Orders"],
        &["get", "a:client/private-literal", "--on", "b:group/orders"],
        &["refs", "client/private-literal"],
        &["refs", "group/private-literal/config"],
    ] {
        assert!(!offline(args, 64).contains("private-literal"));
    }
}

#[test]
fn one_lag_batch_per_broker_and_one_inventory_call() {
    let plan = offline(
        &[
            "ls",
            "groups",
            "--explain",
            "--where",
            "lag > 10000",
            "--broker-count",
            "10",
            "--object-count",
            "500",
        ],
        0,
    );
    assert!(plan.contains("query_broker_lag") && plan.contains("11 calls"), "{plan}");
    assert!(plan.contains("200"));
    assert!(!plan.contains("consumer_connection_at"));
}

#[test]
fn budget_failures_and_typo_suggestions_are_local() {
    let mut args = vec![
        "ls",
        "groups",
        "--explain",
        "--where",
        "clients > 0",
        "--object-count",
        "200",
    ];
    let error = offline(&args, 64);
    assert!(
        error.contains("201") && error.contains("200") && error.contains("--max-calls"),
        "{error}"
    );
    args.extend(["--broker-count", "1", "--max-calls", "201"]);
    assert!(offline(&args, 0).contains("201 calls"));

    let typo = offline(
        &[
            "ls",
            "topics",
            "--explain",
            "--where",
            "idle_dyas > 3 AND type = 'private-literal'",
        ],
        64,
    );
    assert!(typo.contains("idle_days"), "{typo}");
    assert!(!typo.contains("private-literal"));
    let plain = offline(&["ls", "groups", "--explain", "--broker-count", "2"], 0);
    assert!(
        plain.contains("get_all_subscription_group") && plain.contains("2 calls"),
        "{plain}"
    );
    let zero = offline(
        &["ls", "groups", "--explain", "--broker-count", "1", "--max-calls", "0"],
        64,
    );
    assert!(
        zero.contains("needs 1 call,") && zero.contains("--max-calls to 1"),
        "{zero}"
    );
    for args in [
        &["ls", "groups", "--object-count", "1", "--where", "lag = 0"][..],
        &["ls", "groups", "--columns", "--explain"],
        &["ls", "groups", "--columns", "--where", "lag = 0"],
        &["ls", "groups", "--columns", "--max-calls", "1"],
        &["ls", "groups", "--explain", "--broker-count", "0"],
        &["ls", "groups", "--explain", "--where", "lag = 'private-literal' AND )"],
        &["ls", "queues", "--explain", "--on", "bad/private-literal"],
        &["ls", "groups", "--explain", "--max-calls", "private-literal"],
    ] {
        assert!(!offline(args, 64).contains("private-literal"));
    }
}

#[test]
fn unresolved_counts_never_use_nameserver_count_or_assume_zero_clients() {
    let plan = offline(
        &[
            "ls",
            "queues",
            "--on",
            "group/orders",
            "--explain",
            "--where",
            "growth > 0 AND owner IS NULL",
            "-n",
            "127.0.0.1:9876;127.0.0.1:9877",
        ],
        0,
    );
    assert!(plan.contains("1 + B + B + B + C calls"), "{plan}");
    assert!(plan.contains("--broker-count") && plan.contains("--client-count"));
    let plan = offline(
        &[
            "ls",
            "groups",
            "--explain",
            "--where",
            "owner IS NULL",
            "--object-count",
            "0",
        ],
        0,
    );
    assert!(plan.contains("Upper bound: 1 call"), "{plan}");
    assert!(!plan.contains("consumer_running_info_at"));
}

#[test]
fn broker_object_multiplication_is_visible_and_checked_before_dispatch() {
    let mut args = vec![
        "ls",
        "topics",
        "--explain",
        "--where",
        "idle_days > 0 AND rate > 1",
        "--broker-count",
        "2",
    ];
    assert!(offline(&args, 0).contains("1 + 2*O + 2*O calls"));
    args.extend(["--object-count", "50"]);
    assert!(offline(&args, 64).contains("201 calls"));
    args.extend(["--max-calls", "201"]);
    assert!(offline(&args, 0).contains("201 calls"));
}
