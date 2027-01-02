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

//! Discover names and constraints from Clap. Effects are reviewed separately:
//! a command named "query" may still write a file or deliver a message.
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use clap::Command;
use clap::CommandFactory;
use rocketmq_error::Result as CanonicalResult;
use tabled::Table;
use tabled::Tabled;
use tabled::settings::Style;
use tabled::settings::Width;
use tabled::settings::object::Columns;

use crate::rocketmq_cli::RocketMQCli;

mod discovery;
pub(super) use discovery::explain;
pub(super) use discovery::find;

struct Entry {
    path: String,
    aliases: Vec<String>,
    flags: BTreeMap<String, Vec<String>>,
    conflicts: BTreeSet<(String, String)>,
    groups: Vec<Group>,
    effect: Effect,
    remark: String,
}

struct Group {
    name: String,
    members: Vec<String>,
    required: bool,
    multiple: bool,
}

fn entries() -> CanonicalResult<Vec<Entry>> {
    domain_entries(RocketMQCli::command())
}

pub(crate) fn domain_commands(root: &Command) -> impl Iterator<Item = (&Command, &Command)> {
    // This inventory covers existing domain commands only. Standalone helpers
    // and future task-oriented entry points have separate coverage.
    const DOMAINS: &[&str] = &[
        "auth",
        "broker",
        "cluster",
        "connection",
        "consumer",
        "controller",
        "export",
        "ha",
        "lite",
        "message",
        "nameserver",
        "offset",
        "producer",
        "queue",
        "release-checkpoint",
        "stats",
        "topic",
    ];
    root.get_subcommands()
        .filter(|cmd| DOMAINS.contains(&cmd.get_name()))
        .flat_map(|domain| {
            domain
                .get_subcommands()
                .filter(|cmd| cmd.get_name() != "help")
                .map(move |leaf| (domain, leaf))
        })
}

fn domain_entries(mut root: Command) -> CanonicalResult<Vec<Entry>> {
    // Propagate global arguments and let Clap resolve groups before inspection.
    root.build();
    domain_commands(&root)
        .map(|(domain, leaf)| Entry::from_command(format!("{}.{}", domain.get_name(), leaf.get_name()), leaf))
        .collect()
}

pub(crate) fn option_names(arg: &clap::Arg) -> Vec<String> {
    let mut names = Vec::new();
    for short in arg
        .get_short()
        .into_iter()
        .chain(arg.get_all_short_aliases().into_iter().flatten())
    {
        names.push(format!("-{short}"));
    }
    for long in arg
        .get_long()
        .into_iter()
        .chain(arg.get_all_aliases().into_iter().flatten())
    {
        names.push(format!("--{long}"));
    }
    if arg.get_long() == Some("brokerName") {
        names.push("-bn".to_owned());
    }
    names
}

impl Entry {
    fn from_command(path: String, command: &Command) -> CanonicalResult<Self> {
        let effect = effect(&path).ok_or_else(|| crate::errors::configuration_missing("admin command effect"))?;
        let mut flags = BTreeMap::new();
        let mut conflicts = BTreeSet::new();
        for arg in command.get_arguments() {
            let id = arg.get_id().as_str();
            flags.insert(id.to_owned(), option_names(arg));
            for other in command.get_arg_conflicts_with(arg) {
                let other = other.get_id().as_str();
                conflicts.insert((id.min(other).to_owned(), id.max(other).to_owned()));
            }
        }
        let groups = command
            .get_groups()
            .filter_map(|group| {
                let multiple = group.clone().is_multiple();
                let required = group.is_required_set();
                // Derive also creates unconstrained groups for flattened structs.
                (required || !multiple).then(|| Group {
                    name: group.get_id().to_string(),
                    members: group.get_args().map(ToString::to_string).collect(),
                    required,
                    multiple,
                })
            })
            .collect();
        Ok(Self {
            path,
            aliases: command.get_all_aliases().map(str::to_owned).collect(),
            flags,
            conflicts,
            groups,
            effect,
            remark: command.get_about().map(ToString::to_string).unwrap_or_default(),
        })
    }

    fn option_name<'a>(&'a self, id: &'a str) -> &'a str {
        self.flags
            .get(id)
            .and_then(|names| names.first())
            .map_or(id, String::as_str)
    }

    fn rules(&self) -> String {
        self.constraints().join("\n")
    }

    fn constraints(&self) -> Vec<String> {
        let groups = self.groups.iter().map(|group| {
            let kind = match (group.required, group.multiple) {
                (true, false) => "exactly one",
                (true, true) => "at least one",
                (false, false) => "at most one",
                (false, true) => "optional",
            };
            let members = group
                .members
                .iter()
                .map(|id| self.option_name(id))
                .collect::<Vec<_>>()
                .join(", ");
            format!("{} ({kind}) {members}", group.name)
        });
        let conflicts = self
            .conflicts
            .iter()
            .map(|(left, right)| format!("{} conflicts with {}", self.option_name(left), self.option_name(right)));
        groups.chain(conflicts).collect()
    }
}

// Describe the strongest supported behavior, including conditional branches.
// This is display metadata only. It must never authorize execution.
struct Effect {
    risk: &'static str,
    summary: &'static str,
}

fn effect(path: &str) -> Option<Effect> {
    let (risk, summary) = match path {
        "message.decodeMessageId" => ("LOCAL", "Local computation"),
        "message.dumpCompactionLog"
        | "export.exportMetadataInRocksDB"
        | "release-checkpoint.capabilities"
        | "release-checkpoint.verify-set"
        | "release-checkpoint.restore-verify" => ("LOCAL", "Read local files"),
        "release-checkpoint.create-set" => ("LOCAL FILE", "Create local file"),
        "export.exportConfigs"
        | "export.exportMetadata"
        | "export.exportMetrics"
        | "consumer.consumer"
        | "consumer.consumerStatus" => ("LOCAL FILE", "Remote read, may write local files"),
        "export.rocksDBConfigToJson" => ("EXPORT", "Local file read/write or broker export"),
        "export.exportPopRecord" => ("EXPORT", "Broker export or remote preview"),
        "message.queryMsgById" => ("READ / WRITE", "Read by ID, deliver to a client or resend to the topic"),
        "message.queryMsgByUniqueKey" => (
            "DIRECT DELIVERY",
            "May write a local body file or deliver directly to a consumer",
        ),
        "cluster.clusterRT" | "broker.sendMsgStatus" | "message.sendMessage" | "message.checkMsgSendRT" => {
            ("SEND", "Send messages")
        }
        "message.consumeMessage" | "message.printMsg" | "message.printMsgByQueue" => ("PULL", "Pull messages"),
        "topic.updateStaticTopic" | "topic.remappingStaticTopic" => ("WRITE", "Remote change and local mapping files"),
        "topic.updateTopicList" => ("WRITE", "Remote change or local file preview"),
        "broker.setCommitLogReadAheadMode" => ("WRITE", "Read or change broker configuration"),
        "broker.cleanExpiredCQ" => ("WRITE", "Broker-wide cleanup or preview"),
        "broker.updateBrokerConfig" => ("WRITE", "Remote change or remote preview"),
        "auth.reconcile" => ("WRITE", "Compare one user and ACL. --apply changes the target broker"),
        "auth.createAcl" | "auth.createUser" | "auth.deleteAcl" | "auth.deleteUser" | "auth.updateAcl"
        | "auth.updateUser" => (
            "WRITE",
            "Remote change. With -c, writes to all registered masters and replicas even with --expect-broker.",
        ),
        "auth.copyAcl"
        | "auth.copyUser"
        | "broker.cleanUnusedTopic"
        | "broker.deleteExpiredCommitLog"
        | "broker.resetMasterFlushOffset"
        | "broker.updateColdDataFlowCtrGroupConfig"
        | "broker.removeColdDataFlowCtrGroupConfig"
        | "broker.switchTimerEngine"
        | "consumer.deleteSubGroup"
        | "consumer.setConsumeMode"
        | "consumer.updateSubGroup"
        | "consumer.updateSubGroupList"
        | "controller.cleanBrokerMetadata"
        | "controller.electMaster"
        | "controller.updateControllerConfig"
        | "lite.triggerLiteDispatch"
        | "nameserver.addWritePerm"
        | "nameserver.deleteKvConfig"
        | "nameserver.updateKvConfig"
        | "nameserver.updateNamesrvConfig"
        | "nameserver.wipeWritePerm"
        | "offset.cloneGroupOffset"
        | "offset.resetOffsetByTime"
        | "offset.resetOffsetByTimeOld"
        | "offset.skipAccumulatedMessage"
        | "topic.deleteTopic"
        | "topic.updateOrderConf"
        | "topic.updateTopic"
        | "topic.updateTopicPerm" => ("WRITE", "Remote change"),
        "consumer.startMonitoring" => ("SCAN", "One round by default"),
        "auth.getAcl"
        | "auth.getUser"
        | "auth.listAcl"
        | "auth.listUser"
        | "broker.brokerConsumeStats"
        | "broker.brokerStatus"
        | "broker.getBrokerConfig"
        | "broker.getBrokerEpoch"
        | "broker.getColdDataFlowCtrInfo"
        | "cluster.clusterList"
        | "connection.consumerConnection"
        | "connection.producerConnection"
        | "consumer.consumerProgress"
        | "consumer.getConsumerConfig"
        | "controller.getControllerConfig"
        | "controller.getControllerMetaData"
        | "ha.getSyncStateSet"
        | "ha.haStatus"
        | "lite.getBrokerLiteInfo"
        | "lite.getLiteClientInfo"
        | "lite.getLiteGroupInfo"
        | "lite.getLiteTopicInfo"
        | "lite.getParentTopicInfo"
        | "message.queryMsgByKey"
        | "message.queryMsgByOffset"
        | "message.queryMsgTraceById"
        | "nameserver.getNamesrvConfig"
        | "offset.getConsumerStatus"
        | "producer.producer"
        | "queue.checkRocksdbCqWriteProgress"
        | "queue.queryCq"
        | "stats.statsAll"
        | "topic.allocateMQ"
        | "topic.topicClusterList"
        | "topic.topicList"
        | "topic.topicRoute"
        | "topic.topicStatus" => ("READ", "Remote read"),
        _ => return None,
    };
    Some(Effect { risk, summary })
}

#[derive(Tabled)]
#[tabled(rename_all = "Upper Title Case")]
struct Row<'a> {
    category: &'a str,
    command: &'a str,
    effect: &'a str,
    remark: String,
}

impl Entry {
    fn row(&self) -> Row<'_> {
        let (category, command) = self.path.split_once('.').unwrap_or_default();
        let mut remark = self.remark.clone();
        if !self.aliases.is_empty() {
            remark.push_str("\nAliases ");
            remark.push_str(&self.aliases.join(", "));
        }
        let rules = self.rules();
        if !rules.is_empty() {
            remark.push('\n');
            remark.push_str(&rules);
        }
        Row {
            category,
            command,
            effect: self.effect.summary,
            remark,
        }
    }
}

pub(super) fn print() -> CanonicalResult<()> {
    let entries = entries()?;
    let mut table = Table::new(entries.iter().map(Entry::row));
    table
        .with(Style::extended())
        .modify(Columns::new(2..3), Width::wrap(22).keep_words(true))
        .modify(Columns::new(3..4), Width::wrap(34).keep_words(true));
    println!("{table}");
    Ok(())
}

#[cfg(test)]
mod tests;
