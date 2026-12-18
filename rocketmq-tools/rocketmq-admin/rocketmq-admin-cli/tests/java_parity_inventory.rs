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

use std::collections::HashMap;
use std::collections::HashSet;
use std::process::Command;

use clap::Arg;
use clap::CommandFactory;
use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;
use serde::Deserialize;

#[derive(Deserialize)]
struct Inventory {
    operations: Vec<Operation>,
}

#[derive(Deserialize)]
struct Operation {
    classification: String,
    cli_command_id: Option<String>,
    java_options: Vec<JavaOption>,
}

#[derive(Debug, Deserialize)]
struct JavaOption {
    short: Option<String>,
    long: String,
    takes_value: bool,
    cli_option: Option<String>,
    cli_takes_value: Option<bool>,
    compatibility_note: Option<String>,
}

impl JavaOption {
    fn matches(&self, arg: &Arg) -> bool {
        // Match both spellings on one argument. A short spelling alone can
        // conceal a collision, such as -c meaning charset instead of cluster.
        let long = match &self.cli_option {
            Some(name) => name.strip_prefix("--").expect("expected a long CLI option"),
            None => &self.long,
        };
        if arg.get_long() != Some(long) && !arg.get_all_aliases().is_some_and(|names| names.contains(&long)) {
            return false;
        }
        if let Some(short) = &self.short {
            if let Ok(letter) = short.parse::<char>() {
                if arg.get_short() != Some(letter)
                    && !arg.get_all_short_aliases().is_some_and(|names| names.contains(&letter))
                {
                    return false;
                }
            } else if self.cli_option.is_none() {
                // Multi-letter Java tokens require an explicit CLI mapping.
                return false;
            }
        }
        let range = arg.get_num_args().unwrap();
        let values = usize::from(self.cli_takes_value.unwrap_or(self.takes_value));
        (range.min_values()..=range.max_values()).contains(&values)
    }
}

#[test]
fn every_active_java_option_has_a_matching_argument_or_a_documented_alternative() {
    let inventory: Inventory =
        serde_json::from_str(include_str!("../../../../scripts/admin-operation-matrix.json")).unwrap();
    let mut root = RocketMQCli::command();
    // Building propagates global options and resolves implicit flag arity.
    root.build();
    let mut routes = HashSet::new();
    let mut checked = 0;
    let mut gaps = Vec::new();
    for operation in inventory.operations.iter().filter(|row| row.classification == "active") {
        let route = operation.cli_command_id.as_deref().unwrap();
        assert!(routes.insert(route), "duplicate route {route}");
        let (domain, command) = route.split_once('.').unwrap();
        let leaf = root
            .find_subcommand(domain)
            .and_then(|domain| domain.find_subcommand(command))
            .unwrap_or_else(|| panic!("missing command {route}"));
        for option in &operation.java_options {
            checked += 1;
            if option.cli_option.is_some() || option.cli_takes_value.is_some() {
                assert!(
                    option
                        .compatibility_note
                        .as_ref()
                        .is_some_and(|note| !note.trim().is_empty()),
                    "{route} requires a reason for {option:?}"
                );
            }
            if !leaf.get_arguments().any(|arg| option.matches(arg)) {
                gaps.push(format!("{route} {option:?}"));
            }
        }
    }
    assert!(gaps.is_empty(), "Java option gaps:\n{}", gaps.join("\n"));
    assert_eq!(routes.len(), 94);
    assert_eq!(checked, 356);
}

#[test]
fn java_broker_name_token_reaches_both_controller_commands() {
    // The process rewrites -bn before Clap sees the controller options.
    for command in ["electMaster", "cleanBrokerMetadata"] {
        let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
            .args(["controller", command, "-bn", "broker-a", "--help"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{command}: {output:?}");
        assert!(String::from_utf8(output.stdout).unwrap().contains("--brokerName"));
    }
}

#[test]
fn java_core_commands_exclude_broker_container_and_keep_active_operations_reachable() {
    let command = RocketMQCli::command();
    let domains = command
        .get_subcommands()
        .map(|domain| {
            (
                domain.get_name().to_string(),
                domain
                    .get_subcommands()
                    .map(|subcommand| subcommand.get_name().to_string())
                    .collect::<HashSet<_>>(),
            )
        })
        .collect::<HashMap<_, _>>();

    let java_raw_operations = [
        ("container", "addBroker"),
        ("nameserver", "addWritePerm"),
        ("topic", "allocateMQ"),
        ("broker", "brokerConsumeStats"),
        ("broker", "brokerStatus"),
        ("message", "checkMsgSendRT"),
        ("queue", "checkRocksdbCqWriteProgress"),
        ("controller", "cleanBrokerMetadata"),
        ("broker", "cleanExpiredCQ"),
        ("broker", "cleanUnusedTopic"),
        ("offset", "cloneGroupOffset"),
        ("cluster", "clusterList"),
        ("cluster", "clusterRT"),
        ("message", "consumeMessage"),
        ("connection", "consumerConnection"),
        ("consumer", "consumerProgress"),
        ("consumer", "consumerStatus"),
        ("auth", "copyAcl"),
        ("auth", "copyUser"),
        ("auth", "createAcl"),
        ("auth", "createUser"),
        ("auth", "deleteAcl"),
        ("broker", "deleteExpiredCommitLog"),
        ("nameserver", "deleteKvConfig"),
        ("consumer", "deleteSubGroup"),
        ("topic", "deleteTopic"),
        ("auth", "deleteUser"),
        ("message", "dumpCompactionLog"),
        ("controller", "electMaster"),
        ("export", "exportConfigs"),
        ("export", "exportMetadata"),
        ("export", "exportMetadataInRocksDB"),
        ("export", "exportMetrics"),
        ("export", "exportPopRecord"),
        ("auth", "getAcl"),
        ("broker", "getBrokerConfig"),
        ("broker", "getBrokerEpoch"),
        ("lite", "getBrokerLiteInfo"),
        ("broker", "getColdDataFlowCtrInfo"),
        ("consumer", "getConsumerConfig"),
        ("controller", "getControllerConfig"),
        ("controller", "getControllerMetaData"),
        ("lite", "getLiteClientInfo"),
        ("lite", "getLiteGroupInfo"),
        ("lite", "getLiteTopicInfo"),
        ("nameserver", "getNamesrvConfig"),
        ("lite", "getParentTopicInfo"),
        ("ha", "getSyncStateSet"),
        ("auth", "getUser"),
        ("ha", "haStatus"),
        ("auth", "listAcl"),
        ("auth", "listUser"),
        ("message", "printMsg"),
        ("message", "printMsgByQueue"),
        ("producer", "producer"),
        ("connection", "producerConnection"),
        ("queue", "queryCq"),
        ("message", "queryMsgById"),
        ("message", "queryMsgByKey"),
        ("message", "queryMsgByOffset"),
        ("message", "queryMsgByUniqueKey"),
        ("message", "queryMsgTraceById"),
        ("topic", "remappingStaticTopic"),
        ("container", "removeBroker"),
        ("broker", "removeColdDataFlowCtrGroupConfig"),
        ("broker", "resetMasterFlushOffset"),
        ("offset", "resetOffsetByTime"),
        ("export", "rocksDBConfigToJson"),
        ("message", "sendMessage"),
        ("broker", "sendMsgStatus"),
        ("broker", "setCommitLogReadAheadMode"),
        ("consumer", "setConsumeMode"),
        ("offset", "skipAccumulatedMessage"),
        ("consumer", "startMonitoring"),
        ("stats", "statsAll"),
        ("broker", "switchTimerEngine"),
        ("topic", "topicClusterList"),
        ("topic", "topicList"),
        ("topic", "topicRoute"),
        ("topic", "topicStatus"),
        ("lite", "triggerLiteDispatch"),
        ("auth", "updateAcl"),
        ("broker", "updateBrokerConfig"),
        ("broker", "updateColdDataFlowCtrGroupConfig"),
        ("controller", "updateControllerConfig"),
        ("nameserver", "updateKvConfig"),
        ("nameserver", "updateNamesrvConfig"),
        ("topic", "updateOrderConf"),
        ("topic", "updateStaticTopic"),
        ("consumer", "updateSubGroup"),
        ("consumer", "updateSubGroupList"),
        ("topic", "updateTopic"),
        ("topic", "updateTopicList"),
        ("topic", "updateTopicPerm"),
        ("auth", "updateUser"),
        ("nameserver", "wipeWritePerm"),
    ];

    let excluded_operations = HashSet::from([("container", "addBroker"), ("container", "removeBroker")]);
    assert_eq!(java_raw_operations.len(), 96);
    assert_eq!(excluded_operations.len(), 2);

    let mut active_count = 0;
    for (domain, command_name) in java_raw_operations {
        if excluded_operations.contains(&(domain, command_name)) {
            assert!(
                domains
                    .get(domain)
                    .is_none_or(|commands| !commands.contains(command_name)),
                "excluded BrokerContainer command {domain}.{command_name} must not be reachable"
            );
            continue;
        }
        active_count += 1;
        let commands = domains
            .get(domain)
            .unwrap_or_else(|| panic!("expected Rust CLI domain {domain} to exist"));
        assert!(
            commands.contains(command_name),
            "expected Java command {command_name} to be reachable under Rust domain {domain}"
        );
    }
    assert_eq!(active_count, 94);
    assert!(!domains.contains_key("container"));
}
