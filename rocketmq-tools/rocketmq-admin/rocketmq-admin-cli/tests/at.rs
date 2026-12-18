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

//! Start a fresh process with a real private recording and no usable live target.

#![cfg(unix)]

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{ErrorKind, Write};
use std::net::TcpListener;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, symlink};
use std::path::PathBuf;
use std::process::{Command, Output};

use chrono::DateTime;
use rocketmq_admin_core::core::client_connection::{
    MAX_CLIENT_CONNECTION_ROWS, PinnedConsumerConnections, QueryConsumerConnectionsRequest,
};
use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::query::AdminQueryResult;
use serde_json::{Value, json};
use uuid::Uuid;

const START: i64 = 1_800_000_000_000;
const GROUP: &str = "group/orders";

struct Fixture {
    dir: PathBuf,
    segment: PathBuf,
    listener: TcpListener,
}

impl Fixture {
    fn new() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let dir = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("private-marker {}", Uuid::new_v4()));
        DirBuilder::new().mode(0o700).create(&dir).unwrap();
        let segment = dir.join("20270115T080000.000Z.jsonl");
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&segment)
            .unwrap();
        let masters = json!({"a":listener.local_addr().unwrap().to_string()});
        let header = json!({
            "format":"v1", "cli_version":"1.2.0", "environment":"east", "cluster":"East",
            "interval_ms":10_000, "targets":[GROUP], "masters":masters
        });
        writeln!(file, "{header}").unwrap();
        for (time, enabled) in [(START, false), (START + 10_000, true)] {
            let config = GroupConfigSummary {
                consume_enabled: enabled,
                topics: Some(["Orders".to_owned()].into()),
                ..Default::default()
            };
            let tables = AdminQueryResult::complete(json!({"a":{"orders":config}}));
            let marker = json!({"t":time, "calls":4, "rpc_calls":4, "skipped":0});
            writeln!(file, "{marker}").unwrap();
            for verb in ["get", "ls", "refs"] {
                let mut call = json!({
                    "q":"get_all_subscription_group","req":{"masters":masters},"ok":tables,
                    "t":time+2,"ms":1,"verb":verb,"target":0
                });
                if verb == "ls" {
                    call["kind"] = json!("groups");
                }
                writeln!(file, "{call}").unwrap();
            }
            let request =
                QueryConsumerConnectionsRequest::try_new("East", "orders", MAX_CLIENT_CONNECTION_ROWS).unwrap();
            let clients = json!({
                "q":"query_consumer_connections_pinned","req":{"request":request,"masters":masters},
                "ok":AdminQueryResult::complete(PinnedConsumerConnections::default()),
                "t":time+5,"ms":1,"verb":"refs","target":0
            });
            writeln!(file, "{clients}").unwrap();
        }
        Self { dir, segment, listener }
    }

    fn run(&self, args: &[&str], code: i32) -> Output {
        let endpoint = self.listener.local_addr().unwrap().to_string();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
        cmd.current_dir(&self.dir)
            .args(args)
            .env("HOME", &self.dir)
            .env("TZ", "UTC")
            .env("NAMESRV_ADDR", &endpoint)
            .env("ROCKETMQ_ADMIN_CONTEXT", "unusable-marker")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "credential-marker")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .env_remove("ROCKETMQ_ADMIN_CEILING");
        if code == 77 || matches!(args[0], "get" | "refs" | "ls" | "why") {
            cmd.env("ROCKETMQ_ADMIN_CEILING", "read");
        }
        let output = cmd.output().unwrap();
        assert_eq!(self.listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        assert_eq!(output.status.code(), Some(code), "{args:?} {output:?}");
        for stream in [&output.stdout, &output.stderr] {
            let text = String::from_utf8_lossy(stream);
            assert!(
                !text.contains(&endpoint) && !text.contains("credential-marker") && !text.contains("unusable-marker")
            );
            if code != 0 {
                assert!(!text.contains("private-marker"), "{text}");
            }
        }
        output
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
fn replay_uses_the_observation_clock_and_keeps_one_json_envelope() {
    let fixture = Fixture::new();
    let dir = fixture.dir.to_str().unwrap();
    let earlier = format!("{dir}@2027-01-15T10:00:04+02:00");
    for (at, expected, enabled) in [(earlier.as_str(), START, false), (dir, START + 10_000, true)] {
        let out = fixture.run(&["get", "east:group/orders", "--at", at, "--output=json"], 0);
        assert!(out.stderr.is_empty());
        let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["schema"], "rocketmq.admin/v1");
        assert_eq!(doc["operation"], "get");
        assert_eq!(doc["scope"]["cluster"], "East");
        let at = DateTime::parse_from_rfc3339(doc["scope"]["recordedAt"].as_str().unwrap()).unwrap();
        assert_eq!(at.timestamp_millis(), expected);
        assert_eq!(doc["data"]["rows"][0]["fields"]["consume_enabled"], enabled);
    }
    let out = fixture.run(&["ls", "groups", &format!("--at={dir}@08:00:04")], 0);
    let table = String::from_utf8(out.stdout).unwrap();
    let first = table.lines().next().unwrap();
    assert!(
        first.starts_with("AT 2027-01-15 08:00:00") && first.ends_with("(recorded)"),
        "{first}"
    );
    assert!(table.contains(GROUP));
}

#[test]
fn a_single_file_supports_refs_and_cannot_silently_fill_a_missing_diagnosis() {
    let fixture = Fixture::new();
    let file = fixture.dir.join("incident.rmqrec");
    fs::rename(&fixture.segment, &file).unwrap();
    let path = file.to_str().unwrap();
    let out = fixture.run(&["refs", GROUP, "--at", &format!("{path}@-10s")], 0);
    assert!(String::from_utf8(out.stdout).unwrap().contains("topic/Orders"));
    let out = fixture.run(&["why", GROUP, "--at", path, "--allow-unknown", "--output", "json"], 70);
    assert!(out.stderr.is_empty());
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(doc["exitCode"], 70);
    assert!(doc["error"].as_str().unwrap().contains("not recorded:"));
}

#[test]
fn a_torn_last_round_is_ignored_but_a_corrupt_line_and_a_symlink_fail_closed() {
    let fixture = Fixture::new();
    let path = fixture.dir.to_str().unwrap();
    let mut file = OpenOptions::new().append(true).open(&fixture.segment).unwrap();
    write!(
        file,
        "{{\"t\":1800000020000,\"calls\":1,\"rpc_calls\":1,\"skipped\":0}}\n{{\"t\":"
    )
    .unwrap();
    let out = fixture.run(&["get", GROUP, "--at", path], 0);
    assert!(
        String::from_utf8(out.stdout)
            .unwrap()
            .starts_with("AT 2027-01-15 08:00:10")
    );
    let link = fixture.dir.join("linked.rmqrec");
    symlink(&fixture.segment, &link).unwrap();
    fixture.run(&["get", GROUP, "--at", link.to_str().unwrap()], 70);
    writeln!(file, "private-marker").unwrap();
    fixture.run(&["get", GROUP, "--at", path], 70);
}

#[test]
fn conflicting_live_targets_and_writes_reject_at_before_dispatch() {
    let fixture = Fixture::new();
    let path = fixture.dir.to_str().unwrap();
    let endpoint = fixture.listener.local_addr().unwrap().to_string();
    for args in [
        &["get", GROUP, "--at", path, "-n", &endpoint][..],
        &["get", GROUP, "--at", path, "--context-file", "private-marker"],
        &["set", GROUP, "--at", path],
        &["mqadmin-rs", "updateTopic", "--at", path],
        &["record", GROUP, "--at", path, "-o", "private-marker"],
    ] {
        fixture.run(args, 64);
    }
    fixture.run(&["mqadmin-rs", "updateTopic", &format!("--at={path}")], 77);
}
