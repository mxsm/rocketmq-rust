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
use crate::errors::argument_invalid;
use crate::rocketmq_cli::write_local_output;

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

    fn display_name(&self) -> String {
        self.path.replace('.', " ")
    }

    fn help_path(&self) -> String {
        format!("Help  rocketmq-admin-cli {} --help", self.display_name())
    }
}

fn write_lines(lines: &[String]) -> CanonicalResult<()> {
    let mut text = lines.join("\n");
    text.push('\n');
    write_local_output(text.as_bytes())
}

pub(in crate::commands) fn find(words: &[String]) -> CanonicalResult<()> {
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
    let count = matches.len();
    let noun = if count == 1 { "match" } else { "matches" };
    let mut lines = vec![format!(
        "Local catalog | {count} {noun} across {} commands | No network access",
        entries.len()
    )];
    if count == 0 {
        lines.push("Try a command name or task. Use rocketmq-admin-cli show for all commands.".to_owned());
        return write_lines(&lines);
    }
    if count > 3 {
        lines.push("Showing the first 3 results.".to_owned());
    }
    lines.push(format!("{:<36} {:<26} Effect", "Command", "Use it to"));
    for (_, _, entry) in matches.iter().take(3) {
        let (purpose, scope) = entry.purpose_and_scope();
        lines.push(format!(
            "{:<36} {:<26} {:<6} {scope}",
            entry.display_name(),
            purpose,
            entry.effect.risk
        ));
    }
    if let Some((_, _, first)) = matches.first() {
        lines.push(first.help_path());
    }
    if matches
        .iter()
        .take(3)
        .any(|(_, _, entry)| entry.path == "consumer.consumerProgress")
    {
        lines.push("For consumerProgress, a blank or omitted -g can scan groups.".to_owned());
    }
    write_lines(&lines)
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

pub(in crate::commands) fn explain(domain: &str, command: &str, flags: Option<&str>) -> CanonicalResult<()> {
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
    let mut lines = vec![
        "Local inspection | Option names only | No requests sent".to_owned(),
        entry.display_name(),
    ];
    let default_effect = format!("{}  {}", entry.effect.risk, entry.effect.summary);
    let effect = match entry.path.as_str() {
        _ if has("help") => "LOCAL  Display help only.",
        "message.queryMsgByUniqueKey" => {
            unique_key_matrix(&mut lines, has("consumer_group"), has("client_id"));
            return write_lines(&lines);
        }
        "message.queryMsgById" => "READ  Prints message bodies by default. --printBody depends on its boolean value.",
        "message.queryMsgByOffset" => "READ  Results can print message bodies.",
        "message.consumeMessage" => "PULL  Results can print message bodies.",
        "message.printMsg" => "PULL  Prints message bodies by default. --printBody depends on its boolean value.",
        "message.printMsgByQueue" => "PULL  Enabling both -p and -d can print message bodies. Both default to false.",
        "consumer.consumer" | "consumer.consumerStatus" if has("client_id") => {
            "READ  -i prints running information to the terminal. A blank -i can query all clients in the group."
        }
        "consumer.consumer" | "consumer.consumerStatus" => {
            "LOCAL FILE  Read running information and write per-client files. -i prints to the terminal."
        }
        "consumer.consumerProgress" if has("consumer_group") => {
            "READ  One group with -g and a nonblank name. A blank -g can scan groups."
        }
        "consumer.consumerProgress" => "SCAN  Without -g the command can scan groups. -t, -s and -c require -g.",
        "topic.updateOrderConf" => {
            "READ / WRITE  With -m, get reads the order configuration while put and delete change it."
        }
        "topic.updateTopicList" if dry_run => "LOCAL  Validate the batch file. Cluster not checked.",
        "topic.updateTopicList" => "WRITE  Update topics from a file. --dry-run validates locally.",
        "broker.updateBrokerConfig" if dry_run => "READ  Read broker settings. No updates, even with --yes.",
        "broker.updateBrokerConfig" => "WRITE  Change broker settings. --dryRun reads settings without updating them.",
        "broker.cleanExpiredCQ" if dry_run && has("broker_addr") && !has("topic") => {
            "LOCAL  Preview one broker address without checking it. No cleanup."
        }
        "broker.cleanExpiredCQ" if dry_run => {
            "READ  Resolve brokers using cluster or route metadata. No cleanup. -t only filters brokers."
        }
        "broker.cleanExpiredCQ" => {
            "WRITE  Broker-wide cleanup. -t only filters brokers. --dryRun previews targets without cleanup."
        }
        "export.exportPopRecord" if dry_run => "READ  Read cluster membership or broker configuration. No POP export.",
        "export.exportPopRecord" => "EXPORT  Ask brokers to export POP records. -d previews targets without export.",
        "broker.setCommitLogReadAheadMode" => {
            let update = ["enable", "disable", "commit_log_read_ahead_mode", "read_ahead_size"]
                .iter()
                .any(|id| has(id));
            if update && has("show_only") {
                return Err(argument_invalid("showOnly conflicts with updates"));
            }
            if update {
                "WRITE  Change broker read-ahead settings."
            } else {
                "READ  Inspect settings. A mode or size update changes broker configuration."
            }
        }
        "export.rocksDBConfigToJson" if has("nameserver_addr") || has("broker_addr") => {
            let remote = "EXPORT  Nonblank -n (requires -c) or -b selects broker export.";
            if has("config_path") {
                lines.push(remote.to_owned());
                if has("export_file") {
                    "LOCAL FILE  If all remote addresses are blank, -p and -t can read local RocksDB.\n\
                     A nonblank -e can overwrite a JSON file."
                } else {
                    "LOCAL  If all remote addresses are blank, -p and -t can read local RocksDB."
                }
            } else {
                remote
            }
        }
        "export.rocksDBConfigToJson" if has("config_path") && has("export_file") => {
            "LOCAL FILE  Read local RocksDB with -p and -t. A nonblank -e can overwrite a JSON file."
        }
        "export.rocksDBConfigToJson" if has("config_path") => {
            "LOCAL  Read local RocksDB with -p and -t. Adding -e can overwrite a JSON file."
        }
        "export.rocksDBConfigToJson" => {
            "EXPORT  -n with -c or -b requests broker export. Otherwise -p and -t read locally and -e can overwrite a file."
        }
        _ => &default_effect,
    };
    lines.push(effect.to_owned());
    let rules = entry.rules();
    if !rules.is_empty() {
        lines.push(rules);
    }
    lines.push(entry.help_path());
    write_lines(&lines)
}

fn unique_key_matrix(lines: &mut Vec<String>, group: bool, client: bool) {
    let selected = match (group, client) {
        (false, false) => "Neither flag",
        (true, false) => "-g only",
        (false, true) => "-d only",
        (true, true) => "-g and -d",
    };
    if group && client {
        lines.push("[Caution] These options can trigger direct consumption.".to_owned());
    }
    lines.push(format!("  {:<14} {:<17} Behavior", "Options", "Effect"));
    for options in ["Neither flag", "-g only", "-d only", "-g and -d"] {
        let marker = if options == selected { '>' } else { ' ' };
        let (effect, behavior) = if options == "-g and -d" {
            ("DIRECT DELIVERY", "A push consumer may process the message.")
        } else {
            ("LOCAL FILE", "A result can save its message body to a temporary file.")
        };
        lines.push(format!("{marker} {options:<14} {effect:<17} {behavior}"));
    }
    lines.push(
        "The arrow marks the selected option names. Direct delivery requires both values to be nonblank.".to_owned(),
    );
    lines.push(
        "Blank values can fall back to the query path and leave a body file in the temporary directory.".to_owned(),
    );
}
