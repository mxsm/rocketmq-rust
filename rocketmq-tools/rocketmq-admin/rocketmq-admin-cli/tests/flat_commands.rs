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

//! Exercise the real process boundary, including the executable name and Clap's help path.

use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use serde_json::Value;
use uuid::Uuid;

const CLI: &str = env!("CARGO_BIN_EXE_rocketmq-admin-cli");

struct Alias(PathBuf);

impl Alias {
    fn new(name: &str) -> Self {
        // Hard links must live on the same volume as the binary. Use a private
        // directory per test so aliases never shadow an installed Java command.
        let dir = Path::new(CLI).parent().unwrap().join(Uuid::new_v4().to_string());
        fs::create_dir(&dir).unwrap();
        let mut path = dir.join(name);
        if cfg!(windows) && path.extension().is_none() {
            path.set_extension("exe");
        }
        let alias = Self(path);
        fs::hard_link(CLI, &alias.0).unwrap();
        alias
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(&self.0)
            .args(args)
            .env("NO_COLOR", "1")
            .env("rocketmq.serialize.type", "invalid")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "secret-marker")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .output()
            .unwrap()
    }

    fn assert_help(&self, args: &[&str], domain: &str, command: &str) {
        let output = self.run(args);
        assert!(
            output.status.success() && output.stderr.is_empty(),
            "{args:?}: {output:?}"
        );
        let stdout = String::from_utf8(output.stdout).unwrap();
        let usage = stdout.lines().find_map(|line| line.strip_prefix("Usage: ")).unwrap();
        let path: Vec<_> = usage.split_whitespace().skip(1).take(2).collect();
        assert_eq!(path, [domain, command], "{args:?}: {usage}");
    }
}

impl Drop for Alias {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
        let _ = fs::remove_dir(self.0.parent().unwrap());
    }
}

#[test]
fn all_active_java_operations_resolve_to_their_exact_cli_routes() {
    let alias = Alias::new("mqadmin-rs");
    let matrix: Value = serde_json::from_str(include_str!("../../../../scripts/admin-operation-matrix.json")).unwrap();
    assert_eq!(matrix["java_version"], "5.5.0");
    let mut seen = HashSet::new();
    for operation in matrix["operations"].as_array().unwrap() {
        if operation["classification"] != "active" {
            continue;
        }
        let name = operation["java_command"].as_str().unwrap();
        let route = operation["cli_command_id"].as_str().unwrap();
        let (domain, command) = route.split_once('.').unwrap();
        assert!(seen.insert(name.to_ascii_lowercase()), "ambiguous command: {name}");
        alias.assert_help(&[name, "--help"], domain, command);
    }
    assert_eq!(seen.len(), 94);
}

#[test]
fn only_the_two_compatibility_basenames_enable_flat_help() {
    for name in ["mqadmin-rs", "mqadmin", "MQADMIN-RS.exe"] {
        let alias = Alias::new(name);
        alias.assert_help(&["--verbose", "ClUsTeRlIsT", "--help"], "cluster", "clusterList");
        alias.assert_help(&["help", "TOPICROUTE"], "topic", "topicRoute");
        alias.assert_help(&["topic", "topicRoute", "--help"], "topic", "topicRoute");
    }
    for name in ["rocketmq-admin-cli", "mqadmin-rs-helper"] {
        let alias = Alias::new(name);
        let output = alias.run(&["clusterList", "--help"]);
        assert_eq!(output.status.code(), Some(64), "{name}: {output:?}");
        assert!(output.stdout.is_empty());
        let output = alias.run(&["addBroker", "--help"]);
        assert_eq!(output.status.code(), Some(64));
        assert!(!String::from_utf8(output.stderr).unwrap().contains("BrokerContainer"));
        alias.assert_help(&["cluster", "clusterList", "--help"], "cluster", "clusterList");
    }
}

#[test]
fn command_domain_collisions_keep_explicit_paths_and_allow_flat_queries() {
    let alias = Alias::new("mqadmin-rs");
    for name in ["consumer", "producer"] {
        alias.assert_help(&[name, "--help"], name, name);
        alias.assert_help(&[name, name, "--help"], name, name);
    }
    alias.assert_help(
        &["consumer", "consumerProgress", "--help"],
        "consumer",
        "consumerProgress",
    );
}

#[test]
fn flat_print_by_queue_still_accepts_separate_java_boolean_values() {
    let alias = Alias::new("mqadmin-rs");
    alias.assert_help(
        &["printMsgByQueue", "-p", "false", "-d", "true", "--help"],
        "message",
        "printMsgByQueue",
    );
}

#[test]
fn broker_container_commands_offer_a_local_alternative() {
    let alias = Alias::new("mqadmin-rs");
    for name in ["addBroker", "removeBroker"] {
        for args in [&[name, "--help"][..], &["help", name], &[name, "-c", "secret-marker"]] {
            let output = alias.run(args);
            assert_eq!(output.status.code(), Some(64), "{args:?}: {output:?}");
            assert!(output.stdout.is_empty());
            let stderr = String::from_utf8(output.stderr).unwrap();
            assert_eq!(
                stderr.trim_end(),
                format!(
                    "NOT AVAILABLE  {name} needs BrokerContainer, which RocketMQ-Rust does not include.\n\
                     Instead        run each Broker as its own process"
                )
            );
        }
    }
}
