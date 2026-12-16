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

use clap::{Command, CommandFactory};
use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;

#[path = "../../tests/command_inventory.rs"]
mod command_inventory;

// Walk the whole tree, including standalone tasks outside the CLI's domain
// catalog. get_name() returns the declared name, never a visible or hidden alias.
fn canonical_leaves(root: &Command) -> Vec<String> {
    fn visit(parent: &Command, prefix: &str, leaves: &mut Vec<String>) {
        for child in parent.get_subcommands() {
            if child.get_name() == "help" && !parent.is_disable_help_subcommand_set() {
                continue;
            }
            let path = if prefix.is_empty() {
                child.get_name().to_owned()
            } else {
                format!("{prefix} {}", child.get_name())
            };
            if child.has_subcommands() {
                visit(child, &path, leaves);
            } else {
                leaves.push(path);
            }
        }
    }

    let mut leaves = Vec::new();
    visit(root, "", &mut leaves);
    leaves
}

#[test]
fn every_cli_leaf_has_a_tui_inventory_entry() {
    let paths = canonical_leaves(&RocketMQCli::command());
    command_inventory::inventory()
        .cli
        .assert_matches(paths.iter().map(String::as_str));
}

#[test]
fn traversal_includes_standalone_and_deep_leaves_without_aliases_or_generated_help() {
    let mut root = Command::new("admin")
        .subcommand(Command::new("doctor").visible_alias("check"))
        .subcommand(
            Command::new("manual")
                .disable_help_subcommand(true)
                .subcommand(Command::new("help")),
        )
        .subcommand(
            Command::new("outer")
                .alias("o")
                .subcommand(Command::new("inner").subcommand(Command::new("leaf").visible_alias("alias"))),
        );
    let declared = canonical_leaves(&root);
    root.build();
    assert_eq!(canonical_leaves(&root), declared);
    assert_eq!(declared, ["doctor", "manual help", "outer inner leaf"]);
}
