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

//! Offline comparisons across actual v1 rounds, without a registered context.

#![cfg(unix)]

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{ErrorKind, Write};
use std::net::TcpListener;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::PathBuf;
use std::process::{Command, Output};

use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::query::{AdminQueryFailureCode, AdminQueryResult, AdminQuerySource, AdminSourceFailure};
use serde_json::{Value, json};
use uuid::Uuid;

const ADDRESS: &str = "group/orders/config";
const FIRST: &str = "flight.rmqrec@08:00:01";
const SECOND: &str = "flight.rmqrec@08:00:11";
const LAST: &str = "flight.rmqrec@08:00:31";

struct Fixture {
    home: PathBuf,
    listeners: [TcpListener; 2],
}

impl Fixture {
    fn new() -> Self {
        let home = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("diff-private-{}", Uuid::new_v4()));
        DirBuilder::new().mode(0o700).create(&home).unwrap();
        let listeners = std::array::from_fn(|_| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            listener
        });
        let fixture = Self { home, listeners };
        fixture.record("flight.rmqrec", false);
        fixture
    }

    fn record(&self, name: &str, partial: bool) {
        self.record_until(name, partial, usize::MAX);
    }

    /// The group is gone from both Brokers from round `deleted` on.
    fn record_until(&self, name: &str, partial: bool, deleted: usize) {
        let mut file = OpenOptions::new()
            .write(true)
            .mode(0o600)
            .create_new(true)
            .open(self.home.join(name))
            .unwrap();
        let masters = json!({
            "a":self.listeners[0].local_addr().unwrap().to_string(),
            "b":self.listeners[1].local_addr().unwrap().to_string()
        });
        let header = json!({
            "format":"v1","cli_version":"1.2.0","environment":"east","cluster":"East",
            "interval_ms":10000,"targets":[ADDRESS],"masters":masters
        });
        writeln!(file, "{header}").unwrap();
        for (index, enabled) in [false, false, true, true].into_iter().enumerate() {
            let time = 1_800_000_000_000_i64 + (index as i64) * 10_000;
            let config = GroupConfigSummary {
                consume_enabled: enabled,
                topics: Some(["Orders".to_owned()].into()),
                ..Default::default()
            };
            let mut data = json!({"a":{"orders":config}});
            let failures = if partial {
                vec![AdminSourceFailure::new(
                    AdminQuerySource::SubscriptionGroups,
                    AdminQueryFailureCode::Timeout,
                    true,
                    "b",
                )]
            } else {
                data["b"] = json!({"orders":config});
                Vec::new()
            };
            if index >= deleted {
                for broker in data.as_object_mut().unwrap().values_mut() {
                    *broker = json!({});
                }
            }
            let tables = AdminQueryResult::from_sources(data, 2 - failures.len(), failures).unwrap();
            let marker = json!({"t":time,"calls":1,"rpc_calls":2,"skipped":0});
            let read = json!({"t":time+3,"ms":2,"target":0,"verb":"get","q":"get_all_subscription_group",
                "req":{"masters":masters},"ok":tables});
            writeln!(file, "{marker}\n{read}").unwrap();
        }
    }

    fn run(&self, args: &[&str], code: i32) -> Output {
        let endpoint = self.listeners[0].local_addr().unwrap().to_string();
        let out = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
            .current_dir(&self.home)
            .args(["diff", ADDRESS])
            .args(args)
            .env("TZ", "UTC")
            .env("HOME", &self.home)
            .env("ROCKETMQ_ADMIN_CEILING", "read")
            .env("NAMESRV_ADDR", &endpoint)
            .env_remove("ROCKETMQ_ADMIN_CONTEXT")
            .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .output()
            .unwrap();
        for listener in &self.listeners {
            assert_eq!(listener.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
        }
        assert_eq!(out.status.code(), Some(code), "{args:?}: {out:?}");
        for stream in [&out.stdout, &out.stderr] {
            let text = String::from_utf8_lossy(stream);
            assert!(
                !text.contains("127.0.0.1:") && !text.contains("diff-private-"),
                "{text}"
            );
        }
        out
    }

    fn compare(&self, to: &str, code: i32) -> Value {
        let out = self.run(&["--from", FIRST, "--to", to, "--output", "json"], code);
        assert!(out.stderr.is_empty());
        let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(doc["schema"], "rocketmq.admin/v1");
        assert_eq!(doc["operation"], "diff");
        assert_eq!(doc["exitCode"], code);
        assert_eq!(doc["next"], json!([]));
        doc
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.home);
    }
}

fn enabled(doc: &Value) -> &Value {
    doc["data"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["field"] == "consume_enabled")
        .expect("missing enablement comparison")
}

#[test]
fn each_change_is_bracketed_by_adjacent_observations_inside_the_range() {
    let fixture = Fixture::new();
    let doc = fixture.compare(LAST, 1);
    assert_eq!(doc["data"]["address"], ADDRESS);
    assert_eq!(doc["scope"]["from"]["recordedAt"], "2027-01-15T08:00:00.000Z");
    assert_eq!(doc["scope"]["to"]["recordedAt"], "2027-01-15T08:00:30.000Z");
    let row = enabled(&doc);
    assert_eq!(row["status"], "changed");
    assert_eq!(row["before"], false);
    assert_eq!(row["after"], true);
    assert_eq!(
        row["between"],
        json!({
            "from":"2027-01-15T08:00:10.000Z",
            "to":"2027-01-15T08:00:20.000Z"
        })
    );
    let out = fixture.run(&["--from", FIRST, "--at", LAST], 1);
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("CHANGED") && text.contains("consume_enabled"));
}

#[test]
fn a_deleted_object_is_a_difference_with_the_time_it_disappeared() {
    let fixture = Fixture::new();
    fixture.record_until("deleted.rmqrec", false, 2);
    let compare = |from: &str, to: &str, code| {
        let out = fixture.run(&["--from", from, "--to", to, "--output", "json"], code);
        serde_json::from_slice::<Value>(&out.stdout).unwrap()
    };
    let (first, last) = ("deleted.rmqrec@08:00:01", "deleted.rmqrec@08:00:31");
    let doc = compare(first, last, 1);
    let row = &doc["data"]["rows"][0];
    assert_eq!((&row["field"], &row["status"]), (&json!("exists"), &json!("changed")));
    assert_eq!((&row["before"], &row["after"]), (&json!(true), &json!(false)));
    let between = json!({"from":"2027-01-15T08:00:10.000Z","to":"2027-01-15T08:00:20.000Z"});
    assert_eq!(row["between"], between);
    assert_eq!(enabled(&doc)["after"], Value::Null);
    let table = fixture.run(&["--from", first, "--to", last], 1);
    assert!(String::from_utf8(table.stdout).unwrap().contains("exists"));

    // Nothing to compare on either side is most likely a wrong name.
    let doc = compare("deleted.rmqrec@08:00:21", last, 70);
    assert!(doc["error"].as_str().unwrap().contains("cannot compare"), "{doc}");
    // An incomplete read cannot prove that the group is gone.
    fixture.record_until("unread.rmqrec", true, 2);
    compare("unread.rmqrec@08:00:01", "unread.rmqrec@08:00:31", 70);
}

#[test]
fn identical_values_are_equal_and_distinct_files_have_no_shared_timeline() {
    let fixture = Fixture::new();
    let same = fixture.compare(SECOND, 0);
    assert_eq!(enabled(&same)["status"], "same");
    let table = fixture.run(&["--from", FIRST, "--to", SECOND], 0);
    assert!(String::from_utf8(table.stdout).unwrap().contains("SAME"));
    fixture.record("another.rmqrec", false);
    let cross = fixture.compare("another.rmqrec@08:00:31", 1);
    assert_eq!(enabled(&cross)["status"], "changed");
    assert!(enabled(&cross).get("between").is_none());
}

#[test]
fn long_gaps_do_not_invent_an_adjacent_transition() {
    let fixture = Fixture::new();
    let path = fixture.home.join("flight.rmqrec");
    let file = fs::read_to_string(&path).unwrap();
    let lines: Vec<_> = file.lines().collect();
    // Retain only the endpoint rounds, three intervals apart.
    let without_middle = lines[..3]
        .iter()
        .chain(&lines[7..])
        .copied()
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(&path, format!("{without_middle}\n")).unwrap();
    let doc = fixture.compare(LAST, 1);
    assert_eq!(enabled(&doc)["status"], "changed");
    assert!(enabled(&doc).get("between").is_none());
}

#[test]
fn incomplete_or_expired_evidence_cannot_establish_equality() {
    let fixture = Fixture::new();
    fixture.record("partial.rmqrec", true);
    for to in ["partial.rmqrec@08:00:11", "flight.rmqrec@08:01:00"] {
        let out = fixture.run(&["--from", FIRST, "--to", to], 70);
        let table = String::from_utf8([out.stdout, out.stderr].concat()).unwrap();
        assert!(table.contains("cannot compare"), "{table}");
        let doc = fixture.compare(to, 70);
        if doc["status"] == "failed" {
            assert!(doc["error"].as_str().unwrap().contains("cannot compare"));
        } else {
            assert!(
                doc["data"]["rows"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|row| row["status"] == "unknown")
            );
        }
    }
}

#[test]
fn invalid_diff_selectors_are_rejected_before_any_connection() {
    let fixture = Fixture::new();
    for args in [
        &["--to", LAST][..],
        &["--from", FIRST, "--to", SECOND, "--at", LAST],
        &["--from", "diff-private-marker.rmqrec@bad-time", "--to", LAST],
        &["--from", FIRST, "--to", LAST, "--apply"],
    ] {
        fixture.run(args, 64);
    }
}
