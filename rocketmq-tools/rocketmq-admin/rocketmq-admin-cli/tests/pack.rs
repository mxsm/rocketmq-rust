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

//! Pack real private v1 files and replay with an empty profile.

#![cfg(unix)]

use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::process::{Command, Output};

use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::query::AdminQueryResult;
use serde_json::{Value, json};
use uuid::Uuid;

const ORDER: &str = "order-private";
const BROKER: &str = "east-master";
const TARGET: &str = "eastern:group/order-private";
const START: i64 = 1_800_000_000_000;

struct Fixture(PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Fixture {
    fn new() -> Self {
        let home = std::env::temp_dir()
            .canonicalize()
            .unwrap()
            .join(format!("private-pack-{}", Uuid::new_v4()));
        DirBuilder::new().mode(0o700).create(&home).unwrap();
        let source = home.join("flight.rmqrec");
        DirBuilder::new().mode(0o700).create(&source).unwrap();
        let masters = json!({(BROKER):"127.0.0.1:19191"});
        let header = json!({
            "format":"v1","cli_version":"1.2.0","cluster":"PrivateCluster","environment":"eastern",
            "targets":[TARGET],"masters":masters,"interval_ms":10000
        });
        for (i, enabled) in [true, false, false].into_iter().enumerate() {
            let t = START + i as i64 * 10_000;
            let mut file = OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(source.join(format!("20270115T0800{:02}.000Z.jsonl", 10 * i)))
                .unwrap();
            let config = GroupConfigSummary {
                consume_enabled: enabled,
                topics: Some(["CheckoutPrivate".into(), format!("%RETRY%{ORDER}")].into()),
                ..Default::default()
            };
            let groups = AdminQueryResult::complete(json!({(BROKER):{(ORDER):config}}));
            let marker = json!({"t":t,"calls":1,"rpc_calls":1,"skipped":0});
            let get = json!({"q":"get_all_subscription_group","req":{"masters":masters},"t":t+1,"ms":0,"target":0,"verb":"get","ok":groups});
            writeln!(file, "{header}\n{marker}\n{get}").unwrap();
            if i == 2 {
                write!(file, "{{\"t\":").unwrap();
            }
        }
        Self(home)
    }

    fn run(&self, args: &[&str], code: i32) -> Output {
        let result = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
            .args(args)
            .current_dir(&self.0)
            .env_clear()
            .env("HOME", &self.0)
            .env("TZ", "UTC")
            .env("ROCKETMQ_ADMIN_CEILING", "read")
            .env("ROCKETMQ_ADMIN_CONTEXT", "not-registered")
            .output()
            .unwrap();
        assert_eq!(result.status.code(), Some(code), "{args:?} {result:?}");
        result
    }

    fn read(&self, source: &str, target: &str) -> Value {
        let out = self.run(&["get", target, "--at", source, "--output", "json"], 0);
        serde_json::from_slice(&out.stdout).unwrap()
    }
}

#[test]
fn combine_private_segments_preserving_round_boundaries_and_refuse_overwrites() {
    let dir = Fixture::new();
    let args = ["record", "pack", "flight.rmqrec", "-o", "bundle.rmqrec"];
    dir.run(&args, 0);
    let file = dir.0.join("bundle.rmqrec");
    assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
    let data = fs::read_to_string(&file).unwrap();
    assert_eq!(data.lines().count(), 7);
    let saved = dir.read("bundle.rmqrec", TARGET);
    assert_eq!(saved["data"], dir.read("flight.rmqrec", TARGET)["data"]);
    assert_eq!(saved["scope"]["recordedAt"], "2027-01-15T08:00:20.000Z");
    dir.run(&args, 70);
    assert_eq!(fs::read_to_string(file).unwrap(), data);
    dir.run(&["record", "pack", "bundle.rmqrec", "-o", "copy.rmqrec"], 70);
    assert!(!dir.0.join("copy.rmqrec").exists());
}

#[test]
fn cuts_are_inclusive_on_the_round_clock_and_empty_or_reversed_windows_publish_nothing() {
    let dir = Fixture::new();
    dir.run(
        &[
            "record",
            "pack",
            "flight.rmqrec",
            "-o",
            "short",
            "--from",
            "08:00:10",
            "--to",
            "2027-01-15T09:00:10+01:00",
        ],
        0,
    );
    assert_eq!(fs::read_to_string(dir.0.join("short")).unwrap().lines().count(), 3);
    assert_eq!(
        dir.read("short", TARGET)["scope"]["recordedAt"],
        "2027-01-15T08:00:10.000Z"
    );
    dir.run(&["record", "pack", "flight.rmqrec", "-o", "last", "--from", "-10s"], 0);
    assert_eq!(fs::read_to_string(dir.0.join("last")).unwrap().lines().count(), 3);
    for (from, to, code) in [("08:00:20", "08:00:10", 64), ("08:00:02", "08:00:08", 70)] {
        dir.run(
            &[
                "record",
                "pack",
                "flight.rmqrec",
                "-o",
                "bad",
                "--from",
                from,
                "--to",
                to,
            ],
            code,
        );
        assert!(!dir.0.join("bad").exists());
    }
}

#[test]
fn stable_aliases_cover_map_keys_endpoints_topics_and_prefixes_and_can_replay() {
    let dir = Fixture::new();
    let pack = |name: &str| {
        let output = dir.run(&["record", "pack", "flight.rmqrec", "--redact", "-o", name], 0);
        let text = fs::read_to_string(dir.0.join(name)).unwrap();
        for value in [
            ORDER,
            "PrivateCluster",
            "eastern",
            BROKER,
            "127.0.0.1",
            "CheckoutPrivate",
        ] {
            assert!(!text.contains(value));
            assert!(!String::from_utf8_lossy(&output.stdout).contains(value));
            assert!(!String::from_utf8_lossy(&output.stderr).contains(value));
        }
        let lines: Vec<Value> = text.lines().map(|s| serde_json::from_str(s).unwrap()).collect();
        let head = &lines[0];
        let target = head["targets"][0].as_str().unwrap();
        let broker = head["masters"].as_object().unwrap().keys().next().unwrap();
        let (context, group) = target.split_once(":group/").unwrap();
        assert_eq!(head["environment"], context);
        assert!(String::from_utf8_lossy(&output.stdout).contains(target));
        for line in lines.iter().skip(2).step_by(2) {
            assert_eq!(line["req"]["masters"], head["masters"]);
            assert!(
                line["ok"]["data"][broker][group]["topics"]
                    .as_array()
                    .unwrap()
                    .contains(&json!(format!("%RETRY%{group}")))
            );
        }
        let replay = dir.read(name, target);
        assert_eq!(replay["data"]["rows"][0]["fields"]["consume_enabled"], false);
        target.to_string()
    };
    assert_ne!(pack("one"), pack("two"));
}

#[test]
fn invalid_input_cannot_publish_or_leave_staging_files() {
    let dir = Fixture::new();
    let malformed = dir.0.join("flight.rmqrec/20270115T080010.000Z.jsonl");
    let mut source = OpenOptions::new().append(true).open(malformed).unwrap();
    writeln!(source, "invalid").unwrap();
    drop(source);
    dir.run(
        &["record", "pack", "flight.rmqrec", "-o", "unpublished", "--redact"],
        70,
    );
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
}

#[test]
fn a_name_still_present_in_the_serialized_file_blocks_publication_and_removes_staging() {
    let dir = Fixture::new();
    // The raw identifier also occurs in the fixed "cluster" field name.
    // Typed replacement alone cannot detect that collision.
    for entry in fs::read_dir(dir.0.join("flight.rmqrec")).unwrap() {
        let path = entry.unwrap().path();
        let contents = fs::read_to_string(&path).unwrap().replace("PrivateCluster", "cluster");
        fs::write(path, contents).unwrap();
    }
    let output = dir.run(&["record", "pack", "flight.rmqrec", "-o", "share", "--redact"], 70);
    let text = String::from_utf8(output.stderr).unwrap() + &String::from_utf8(output.stdout).unwrap();
    assert!(text.contains("original identifier"));
    assert!(!text.contains(ORDER));
    assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    dir.run(&["record", "pack", "flight.rmqrec", "-o", "private"], 0);
}
