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

use super::*;

#[test]
fn inventory_matches_active_java_routes_and_nine_rust_routes() {
    let matrix: serde_json::Value =
        serde_json::from_str(include_str!("../../../../../../scripts/admin-operation-matrix.json")).unwrap();
    let mut expected = matrix["operations"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|item| item["classification"] == "active")
        .map(|item| item["cli_command_id"].as_str().unwrap().to_owned())
        .collect::<BTreeSet<_>>();
    assert_eq!(expected.len(), 94);
    expected.extend(
        [
            "auth.reconcile",
            "consumer.consumer",
            "message.decodeMessageId",
            "offset.getConsumerStatus",
            "offset.resetOffsetByTimeOld",
            "release-checkpoint.capabilities",
            "release-checkpoint.create-set",
            "release-checkpoint.verify-set",
            "release-checkpoint.restore-verify",
        ]
        .map(str::to_owned),
    );
    let entries = entries().unwrap();
    assert_eq!(entries.len(), 103);
    assert_eq!(
        entries
            .iter()
            .map(|item| item.row().category)
            .collect::<BTreeSet<_>>()
            .len(),
        17
    );
    assert_eq!(
        entries.into_iter().map(|entry| entry.path).collect::<BTreeSet<_>>(),
        expected
    );
}

#[test]
fn task_routes_and_generated_help_do_not_expand_the_domain_inventory() {
    let command = RocketMQCli::command().subcommand(Command::new("task").subcommand(Command::new("inspect")));
    let scoped = domain_entries(command).unwrap();
    assert_eq!(scoped.len(), 103);
    assert!(
        !scoped
            .iter()
            .any(|item| item.path.starts_with("task.") || item.path.ends_with(".help"))
    );
}

#[test]
fn aliases_flags_and_selection_rules_come_from_clap() {
    let entries = entries().unwrap();
    let find = |path: &str| entries.iter().find(|item| item.path == path).unwrap();
    assert_eq!(find("message.printMsg").aliases, ["printMessage"]);
    assert_eq!(find("auth.listUser").aliases, ["listUsers"]);
    let update = find("broker.updateBrokerConfig");
    assert!(update.flags["dry_run"].contains(&"--dry-run".to_owned()));
    assert!(update.flags["dry_run"].contains(&"--dryRun".to_owned()));
    assert!(update.flags["verbose"].contains(&"--verbose".to_owned()));
    assert!(update.conflicts.contains(&("key".into(), "properties".into())));
    let group = update.groups.iter().find(|g| g.name == "target").unwrap();
    assert!(group.required && !group.multiple);
    assert_eq!(group.members, ["broker_addr", "cluster_name"]);
    assert!(find("broker.cleanExpiredCQ").rules().contains("target (at most one)"));
    assert!(find("topic.updateTopicList").rules().contains("-b conflicts with -c"));
    assert!(
        find("controller.electMaster")
            .flags
            .values()
            .any(|names| names.iter().any(|name| name == "-bn"))
    );
    assert!(
        find("consumer.updateSubGroupList")
            .flags
            .values()
            .any(|names| names.iter().any(|name| name == "--file"))
    );
}

#[test]
fn catalog_distinguishes_side_effects_that_command_names_hide() {
    for (path, expected) in [
        ("auth.copyUser", "Remote change"),
        ("auth.copyAcl", "Remote change"),
        ("auth.reconcile", "--apply changes"),
        ("cluster.clusterRT", "Send messages"),
        ("message.queryMsgByUniqueKey", "deliver directly"),
        ("message.queryMsgByUniqueKey", "local body file"),
        ("consumer.consumerStatus", "local files"),
        ("release-checkpoint.create-set", "Create local file"),
        ("export.rocksDBConfigToJson", "broker export"),
    ] {
        assert!(effect(path).unwrap().summary.contains(expected), "{path}");
    }
    assert!(effect("future.copyUser").is_none());
}
