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

//! Local, metadata-only discovery. Keep user text out of output and errors.
use std::collections::BTreeSet;

use rocketmq_error::Result as CanonicalResult;

use super::Entry;
use super::entries;
use crate::commands::task::{Data, Effect, Inspection, Operation, Report, Search, Status, Suggestion};
use crate::errors::argument_invalid;

// Task order starts with a narrow inspection where possible. Only paths that
// still exist in Clap can become results, and even an exact match only shows help.
const TASKS: &[(&[&str], &[&str])] = &[
    (
        &["lag", "consumer lag", "backlog", "积压", "堆积", "消费堆积", "消费积压"],
        &[
            "consumer.consumerProgress",
            "consumer.startMonitoring",
            "offset.skipAccumulatedMessage",
        ],
    ),
    (
        &["route", "routing", "topic route", "路由", "主题路由"],
        &["topic.topicRoute", "topic.topicClusterList"],
    ),
    (
        &["topic", "topics", "主题"],
        &["topic.topicList", "topic.topicStatus", "topic.topicRoute"],
    ),
    (
        &["cluster", "clusters", "集群"],
        &["cluster.clusterList", "stats.statsAll"],
    ),
    (
        &["broker", "broker status", "节点", "节点状态"],
        &["broker.brokerStatus", "broker.getBrokerConfig"],
    ),
    (
        &["consumer", "consumer group", "消费组", "消费者"],
        &[
            "consumer.consumerProgress",
            "connection.consumerConnection",
            "consumer.getConsumerConfig",
        ],
    ),
    (
        &["offset", "offsets", "位点", "消费位点"],
        &[
            "consumer.consumerProgress",
            "offset.getConsumerStatus",
            "offset.resetOffsetByTime",
        ],
    ),
    (
        &["reset", "reset offset", "重置位点", "回溯"],
        &["offset.resetOffsetByTime", "offset.resetOffsetByTimeOld"],
    ),
    (
        &["message", "messages", "查消息", "消息", "消息查询"],
        &[
            "message.queryMsgById",
            "message.queryMsgByKey",
            "message.queryMsgByUniqueKey",
        ],
    ),
    (
        &["trace", "message trace", "轨迹", "消息轨迹"],
        &["message.queryMsgTraceById"],
    ),
    (
        &["acl", "permissions", "权限"],
        &["auth.listAcl", "auth.getAcl", "auth.copyAcl"],
    ),
    (
        &["users", "user", "用户"],
        &["auth.listUser", "auth.getUser", "auth.copyUser"],
    ),
    (&["acl drift", "user drift", "权限差异"], &["auth.reconcile"]),
    (
        &["config", "configuration", "配置"],
        &[
            "broker.getBrokerConfig",
            "nameserver.getNamesrvConfig",
            "broker.updateBrokerConfig",
        ],
    ),
    (
        &["cleanup", "clean", "清理"],
        &["broker.cleanExpiredCQ", "broker.cleanUnusedTopic"],
    ),
    (
        &["checkpoint", "检查点"],
        &[
            "release-checkpoint.capabilities",
            "release-checkpoint.verify-set",
            "release-checkpoint.create-set",
        ],
    ),
];

impl Entry {
    fn rank(&self, query: &str) -> Option<(u8, usize)> {
        let (domain, name) = self.path.split_once('.')?;
        let leaf = query
            .strip_prefix(domain)
            .and_then(|s| s.strip_prefix(' '))
            .unwrap_or(query);
        if name.eq_ignore_ascii_case(leaf) {
            return Some((0, 0));
        }
        if self.aliases.iter().any(|alias| alias.eq_ignore_ascii_case(leaf)) {
            return Some((1, 0));
        }
        for (terms, paths) in TASKS {
            if terms.contains(&query)
                && let Some(index) = paths.iter().position(|&path| path == self.path)
            {
                return Some((2, index));
            }
        }
        self.remark.to_ascii_lowercase().contains(query).then_some((3, 0))
    }

    fn purpose_and_scope(&self) -> (&str, &str) {
        match self.path.as_str() {
            "consumer.consumerProgress" => ("Check lag by queue", "One group with -g (nonblank)"),
            "consumer.startMonitoring" => ("Scan consumer groups", self.effect.summary),
            "offset.skipAccumulatedMessage" => ("Skip pending messages", "Changes offsets"),
            _ => (&self.remark, self.effect.summary),
        }
    }
}

pub(in crate::commands) fn find(words: &[String]) -> CanonicalResult<Report> {
    let query = words.join(" ").trim().to_ascii_lowercase().replace('.', " ");
    if query.trim().is_empty() {
        return Err(argument_invalid("empty search"));
    }
    let entries = entries()?;
    let mut matches = entries
        .iter()
        .filter_map(|entry| entry.rank(&query).map(|rank| (rank, &entry.path, entry)))
        .collect::<Vec<_>>();
    matches.sort_unstable_by_key(|&(rank, path, _)| (rank, path));
    let search = Search {
        catalog_size: entries.len(),
        match_count: matches.len(),
        matches: matches
            .into_iter()
            .take(3)
            .map(|((kind, _), _, entry)| {
                let (purpose, scope) = entry.purpose_and_scope();
                Suggestion {
                    command: entry.path.clone(),
                    risk: entry.effect.risk,
                    purpose: purpose.to_owned(),
                    scope: scope.to_owned(),
                    matched_by: match kind {
                        0 => "name",
                        1 => "alias",
                        2 => "task",
                        _ => "description",
                    },
                }
            })
            .collect(),
    };
    let scan = search
        .matches
        .iter()
        .any(|item| item.command == "consumer.consumerProgress");
    let mut report = Report::new(Operation::Find, Status::Local, Data::Find(search));
    if scan {
        report.warnings.push("blank_group_can_scan");
    }
    Ok(report)
}

impl Entry {
    // Inspect names only. Full execution parsing would require values, targets
    // and mandatory options that do not belong in a local inspection.
    fn selected_ids(&self, flags: Option<&str>) -> CanonicalResult<BTreeSet<&str>> {
        let mut selected = BTreeSet::new();
        let Some(flags) = flags else { return Ok(selected) };
        for token in flags.split(',') {
            let (id, _) = self
                .flags
                .iter()
                .find(|(_, names)| names.iter().any(|name| name == token))
                .ok_or_else(|| argument_invalid("expected a known option name"))?;
            if !selected.insert(id.as_str()) {
                return Err(argument_invalid("duplicate option"));
            }
        }
        if self
            .conflicts
            .iter()
            .any(|(a, b)| selected.contains(a.as_str()) && selected.contains(b.as_str()))
            || self.groups.iter().any(|group| {
                !group.multiple
                    && group
                        .members
                        .iter()
                        .filter(|id| selected.contains(id.as_str()))
                        .nth(1)
                        .is_some()
            })
        {
            return Err(argument_invalid("conflicting options"));
        }
        Ok(selected)
    }
}

pub(in crate::commands) fn explain(domain: &str, command: &str, flags: Option<&str>) -> CanonicalResult<Report> {
    let entry = entries()?
        .into_iter()
        .find(|entry| {
            entry.path.split_once('.').is_some_and(|(group, name)| {
                group == domain && (name == command || entry.aliases.iter().any(|alias| alias == command))
            })
        })
        .ok_or_else(|| argument_invalid("unknown command path"))?;
    let ids = entry.selected_ids(flags)?;
    let has = |id: &str| ids.contains(id);
    let dry_run = has("dry_run");
    let mut inspection = Inspection {
        selected_flags: ids.iter().map(|id| entry.option_name(id).to_owned()).collect(),
        effects: Vec::new(),
        notes: Vec::new(),
        rules: entry.constraints(),
    };
    let mut warnings = Vec::new();
    if entry.path == "message.queryMsgByUniqueKey" && !has("help") {
        let group = has("consumer_group");
        let client = has("client_id");
        inspection.effects = unique_key_matrix(group, client);
        inspection.notes = vec![
            "Direct delivery requires both values to be nonblank.",
            "Blank values can fall back to a query and leave a temporary body file.",
        ];
        if group && client {
            warnings.push("direct_consumption_possible");
        }
        warnings.push("temporary_body_file_possible");
    } else {
        let effect = match entry.path.as_str() {
            _ if has("help") => Effect::new("LOCAL", "Display help only."),
            "auth.reconcile" if has("prune") && !has("apply") => {
                return Err(argument_invalid("--prune requires --apply"));
            }
            "auth.reconcile" if has("prune") => Effect::new(
                "WRITE",
                "Repair one user and ACL. May delete a user or ACL entries present only on the target broker.",
            ),
            "auth.reconcile" if has("apply") => Effect::new("WRITE", "Repair one user and ACL on the target broker."),
            "auth.reconcile" => Effect::new("READ", "Compare one user and ACL on two brokers. No writes."),
            "message.queryMsgById" if has("consumer_group") || has("client_id") => Effect::new(
                "DIRECT DELIVERY",
                "With both -g and -d, deliver each selected message to the named push client.",
            ),
            "message.queryMsgById" if has("send_message") || has("unit_name") => Effect::new(
                "READ / WRITE",
                "With -s true, resend each message to its topic. -u selects the producer unit.",
            ),
            "message.queryMsgById" => Effect::new(
                "READ",
                "Prints message bodies by default. --printBody depends on its boolean value.",
            ),
            "message.queryMsgByOffset" => Effect::new("READ", "Results can print message bodies."),
            "message.consumeMessage" => Effect::new("PULL", "Results can print message bodies."),
            "message.printMsg" => Effect::new(
                "PULL",
                "Prints message bodies by default. --printBody depends on its boolean value.",
            ),
            "message.printMsgByQueue" => Effect::new(
                "PULL",
                "Enabling both -p and -d can print message bodies. Both default to false.",
            ),
            "consumer.consumer" | "consumer.consumerStatus" if has("client_id") => Effect::new(
                "READ",
                "-i prints running information to the terminal. A blank -i can query all clients in the group.",
            ),
            "consumer.consumer" | "consumer.consumerStatus" => Effect::new(
                "LOCAL FILE",
                "Read running information and write per-client files. -i prints to the terminal.",
            ),
            "consumer.consumerProgress" if has("consumer_group") => Effect::new(
                "READ",
                "One group with -g and a nonblank name. A blank -g can scan groups.",
            ),
            "consumer.consumerProgress" => Effect::new(
                "SCAN",
                "Without -g the command can scan groups. -t, -s and -c require -g.",
            ),
            "topic.updateOrderConf" => Effect::new(
                "READ / WRITE",
                "With -m, get reads the order configuration while put and delete change it.",
            ),
            "topic.updateTopicList" if dry_run => Effect::new("LOCAL", "Validate the batch file. Cluster not checked."),
            "topic.updateTopicList" => Effect::new("WRITE", "Update topics from a file. --dry-run validates locally."),
            "broker.updateBrokerConfig" if dry_run => {
                Effect::new("READ", "Read broker settings. No updates, even with --yes.")
            }
            "broker.updateBrokerConfig" => Effect::new(
                "WRITE",
                "Change broker settings. --dryRun reads settings without updating them.",
            ),
            "broker.cleanExpiredCQ" if dry_run && has("broker_addr") && !has("topic") => {
                Effect::new("LOCAL", "Preview one broker address without checking it. No cleanup.")
            }
            "broker.cleanExpiredCQ" if dry_run => Effect::new(
                "READ",
                "Resolve brokers using cluster or route metadata. No cleanup. -t only filters brokers.",
            ),
            "broker.cleanExpiredCQ" => Effect::new(
                "WRITE",
                "Broker-wide cleanup. -t only filters brokers. --dryRun previews targets without cleanup.",
            ),
            "export.exportPopRecord" if dry_run => Effect::new(
                "READ",
                "Read cluster membership or broker configuration. No POP export.",
            ),
            "export.exportPopRecord" => Effect::new(
                "EXPORT",
                "Ask brokers to export POP records. -d previews targets without export.",
            ),
            "broker.setCommitLogReadAheadMode" => {
                let update = ["enable", "disable", "commit_log_read_ahead_mode", "read_ahead_size"]
                    .iter()
                    .any(|id| has(id));
                if update && has("show_only") {
                    return Err(argument_invalid("showOnly conflicts with updates"));
                }
                if update {
                    Effect::new("WRITE", "Change broker read-ahead settings.")
                } else {
                    Effect::new(
                        "READ",
                        "Inspect settings. A mode or size update changes broker configuration.",
                    )
                }
            }
            "export.rocksDBConfigToJson" if has("namesrv_addr") || has("broker_addr") => {
                let remote = Effect::new("EXPORT", "Nonblank -n (requires -c) or -b selects broker export.");
                if has("config_path") {
                    inspection.effects.push(remote);
                    if has("export_file") {
                        Effect::new(
                            "LOCAL FILE",
                            "If all remote addresses are blank, -p and -t can read local RocksDB. A nonblank -e can overwrite a JSON file.",
                        )
                    } else {
                        Effect::new(
                            "LOCAL",
                            "If all remote addresses are blank, -p and -t can read local RocksDB.",
                        )
                    }
                } else {
                    remote
                }
            }
            "export.rocksDBConfigToJson" if has("config_path") && has("export_file") => Effect::new(
                "LOCAL FILE",
                "Read local RocksDB with -p and -t. A nonblank -e can overwrite a JSON file.",
            ),
            "export.rocksDBConfigToJson" if has("config_path") => Effect::new(
                "LOCAL",
                "Read local RocksDB with -p and -t. Adding -e can overwrite a JSON file.",
            ),
            "export.rocksDBConfigToJson" => Effect::new(
                "EXPORT",
                "-n with -c or -b requests broker export. Otherwise -p and -t read locally and -e can overwrite a file.",
            ),
            _ => Effect::new(entry.effect.risk, entry.effect.summary),
        };
        inspection.effects.push(effect);
    }
    let mut report = Report::new(Operation::Explain, Status::Local, Data::Explain(inspection));
    report.scope.command = Some(entry.path);
    report.warnings = warnings;
    Ok(report)
}

fn unique_key_matrix(group: bool, client: bool) -> Vec<Effect> {
    [
        ("Neither flag", false, false),
        ("-g only", true, false),
        ("-d only", false, true),
        ("-g and -d", true, true),
    ]
    .into_iter()
    .map(|(options, g, d)| {
        let mut effect = if g && d {
            Effect::new("DIRECT DELIVERY", "A push consumer may process the message.")
        } else {
            Effect::new("LOCAL FILE", "May save a body to a temporary file.")
        };
        effect.options = Some(options);
        effect.selected = (g, d) == (group, client);
        effect
    })
    .collect()
}
