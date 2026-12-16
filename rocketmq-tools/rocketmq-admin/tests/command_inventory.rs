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

//! Test-only coverage of the two Admin entry points. A mapping does not
//! promise identical options, grant agent access or change either dispatcher.

use std::collections::BTreeSet;

use self::Entry::{Excluded, Mapped, Planned, TuiOnly};

enum Entry {
    /// Canonical CLI path and all its current TUI actions. Different CLI
    /// paths can share an action, but each path must have a single entry.
    Mapped(&'static str, &'static [&'static str]),
    /// Reserved TUI ID. Move this row to Mapped when the action ships.
    Planned(&'static str, &'static str),
    /// CLI path and the reason it has no TUI equivalent.
    Excluded(&'static str, &'static str),
    /// TUI action and the reason it has no standalone CLI equivalent.
    TuiOnly(&'static str, &'static str),
}

const INVENTORY: &[Entry] = &[
    Mapped("auth copyAcl", &["auth.acl.copy"]),
    Mapped("auth copyUser", &["auth.user.copy"]),
    Mapped("auth createAcl", &["auth.acl.create"]),
    Mapped("auth createUser", &["auth.user.create"]),
    Mapped("auth deleteAcl", &["auth.acl.delete"]),
    Mapped("auth deleteUser", &["auth.user.delete"]),
    Mapped("auth getAcl", &["auth.acl.get"]),
    Mapped("auth getUser", &["auth.user.get"]),
    Mapped("auth listAcl", &["auth.acl.list"]),
    Mapped("auth listUser", &["auth.user.list"]),
    Mapped("auth updateAcl", &["auth.acl.update"]),
    Mapped("auth updateUser", &["auth.user.update"]),
    Mapped("broker brokerConsumeStats", &["broker.consume_stats"]),
    Mapped("broker brokerStatus", &["broker.runtime_stats"]),
    Mapped("broker cleanExpiredCQ", &["broker.clean_expired_cq"]),
    Mapped("broker cleanUnusedTopic", &["broker.clean_unused_topic"]),
    Mapped("broker deleteExpiredCommitLog", &["broker.delete_expired_commit_log"]),
    Mapped("broker getBrokerConfig", &["broker.config.query"]),
    Mapped("broker getBrokerEpoch", &["broker.epoch"]),
    Mapped("broker getColdDataFlowCtrInfo", &["broker.cold_data_flow_ctr_info"]),
    Mapped(
        "broker removeColdDataFlowCtrGroupConfig",
        &["broker.cold_data_flow_ctr_remove"],
    ),
    Mapped("broker resetMasterFlushOffset", &["broker.reset_master_flush_offset"]),
    Mapped("broker sendMsgStatus", &["producer.send_message_status"]),
    Mapped("broker setCommitLogReadAheadMode", &["broker.commit_log_read_ahead"]),
    Mapped("broker switchTimerEngine", &["broker.switch_timer_engine"]),
    Mapped(
        "broker updateBrokerConfig",
        &["broker.config.update_plan", "broker.config.update_apply"],
    ),
    Mapped(
        "broker updateColdDataFlowCtrGroupConfig",
        &["broker.cold_data_flow_ctr_update"],
    ),
    Mapped("cluster clusterList", &["cluster.list"]),
    Mapped("cluster clusterRT", &["cluster.send_message_rt"]),
    Mapped("connection consumerConnection", &["connection.consumer"]),
    Mapped("connection producerConnection", &["connection.producer"]),
    Mapped("consumer consumer", &["consumer.running_info"]),
    Mapped("consumer consumerProgress", &["consumer.progress"]),
    Mapped("consumer consumerStatus", &["consumer.running_info"]),
    Mapped("consumer deleteSubGroup", &["consumer.delete_subscription_group"]),
    Mapped("consumer getConsumerConfig", &["consumer.config"]),
    Mapped("consumer setConsumeMode", &["consumer.set_consume_mode"]),
    Mapped("consumer startMonitoring", &["consumer.start_monitoring"]),
    Mapped("consumer updateSubGroup", &["consumer.update_subscription_group"]),
    Mapped(
        "consumer updateSubGroupList",
        &["consumer.update_subscription_group_list"],
    ),
    Excluded(
        "context show",
        "The TUI header already shows the selected context alias.",
    ),
    Mapped("controller cleanBrokerMetadata", &["controller.metadata.clean"]),
    Mapped("controller electMaster", &["controller.elect_master"]),
    Mapped("controller getControllerConfig", &["controller.config.query"]),
    Mapped("controller getControllerMetaData", &["controller.metadata.query"]),
    Mapped("controller updateControllerConfig", &["controller.config.update"]),
    Mapped("diagnose lag", &["diagnose.lag"]),
    Mapped("doctor", &["doctor"]),
    Excluded(
        "explain",
        "Describes CLI flags and their effects, which are specific to the CLI.",
    ),
    Mapped("export exportConfigs", &["export.configs"]),
    Mapped("export exportMetadata", &["export.metadata"]),
    Mapped("export exportMetadataInRocksDB", &["export.metadata_rocksdb"]),
    Mapped("export exportMetrics", &["export.metrics"]),
    Mapped("export exportPopRecord", &["export.pop_record"]),
    Mapped(
        "export rocksDBConfigToJson",
        &["export.metadata_rocksdb", "export.metadata_rocksdb_rpc"],
    ),
    Excluded("find", "The TUI provides its own command search."),
    Mapped("ha getSyncStateSet", &["ha.sync_state_set"]),
    Mapped("ha haStatus", &["ha.status"]),
    Planned("inspect message", "inspect.message"),
    Mapped("lite getBrokerLiteInfo", &["lite.broker_info"]),
    Mapped("lite getLiteClientInfo", &["lite.client_info"]),
    Mapped("lite getLiteGroupInfo", &["lite.group_info"]),
    Mapped("lite getLiteTopicInfo", &["lite.topic_info"]),
    Mapped("lite getParentTopicInfo", &["lite.parent_topic_info"]),
    Mapped("lite triggerLiteDispatch", &["lite.trigger_dispatch"]),
    Mapped("message checkMsgSendRT", &["producer.check_message_send_rt"]),
    Mapped("message consumeMessage", &["message.consume"]),
    Mapped("message decodeMessageId", &["message.decode_id"]),
    Mapped("message dumpCompactionLog", &["message.dump_compaction_log"]),
    Mapped("message printMsg", &["message.print"]),
    Mapped("message printMsgByQueue", &["message.print_by_queue"]),
    Mapped("message queryMsgById", &["message.query_by_id"]),
    Mapped("message queryMsgByKey", &["message.query_by_key"]),
    Mapped("message queryMsgByOffset", &["message.query_by_offset"]),
    Mapped(
        "message queryMsgByUniqueKey",
        &["message.query_by_unique_key", "message.direct_consume"],
    ),
    Mapped("message queryMsgTraceById", &["message.query_trace_by_id"]),
    Mapped("message sendMessage", &["producer.send_message"]),
    Mapped("nameserver addWritePerm", &["namesrv.write_perm.add"]),
    Mapped("nameserver deleteKvConfig", &["namesrv.kv.delete"]),
    Mapped("nameserver getNamesrvConfig", &["namesrv.config.query"]),
    Mapped("nameserver updateKvConfig", &["namesrv.kv.update"]),
    Mapped("nameserver updateNamesrvConfig", &["namesrv.config.update"]),
    Mapped("nameserver wipeWritePerm", &["namesrv.write_perm.wipe"]),
    Mapped("offset cloneGroupOffset", &["offset.clone_group"]),
    Mapped("offset getConsumerStatus", &["offset.consumer_status"]),
    Mapped("offset resetOffsetByTime", &["offset.reset_by_time"]),
    Mapped("offset resetOffsetByTimeOld", &["offset.reset_by_time_old"]),
    Mapped("offset skipAccumulatedMessage", &["offset.skip_accumulated"]),
    Planned("plan offset", "plan.offset"),
    Mapped("producer producer", &["producer.info"]),
    Mapped("queue checkRocksdbCqWriteProgress", &["queue.rocksdb_cq_progress"]),
    Mapped("queue queryCq", &["queue.consume_queue"]),
    Excluded(
        "release-checkpoint capabilities",
        "Inspects local checkpoint capabilities offline.",
    ),
    Excluded(
        "release-checkpoint create-set",
        "Creates a checkpoint manifest on the local filesystem.",
    ),
    Excluded(
        "release-checkpoint restore-verify",
        "Verifies a restored checkpoint from local files.",
    ),
    Excluded(
        "release-checkpoint verify-set",
        "Checks a saved checkpoint manifest offline.",
    ),
    Excluded("show", "The TUI already lists commands in its command tree."),
    Excluded("snapshot diff", "Compares saved snapshots offline."),
    Excluded("snapshot replay", "Replays a saved snapshot without a live cluster."),
    Mapped("stats statsAll", &["stats.all"]),
    Mapped("topic allocateMQ", &["topic.allocate_mq"]),
    Mapped("topic deleteTopic", &["topic.delete"]),
    Mapped("topic remappingStaticTopic", &["static_topic.remap"]),
    Mapped("topic topicClusterList", &["topic.cluster"]),
    Mapped("topic topicList", &["topic.list"]),
    Mapped("topic topicRoute", &["topic.route"]),
    Mapped("topic topicStatus", &["topic.status"]),
    Mapped("topic updateOrderConf", &["topic.order_conf"]),
    Mapped("topic updateStaticTopic", &["static_topic.update"]),
    Mapped("topic updateTopic", &["topic.update"]),
    Excluded(
        "topic updateTopicList",
        "Bulk changes from JSON or YAML files have no TUI batch form.",
    ),
    Mapped("topic updateTopicPerm", &["topic.update_perm"]),
    Mapped("watch lag", &["watch.lag"]),
    TuiOnly(
        "cluster.broker_names",
        "Lists broker names without requesting runtime statistics or sending probes.",
    ),
    TuiOnly(
        "message.track_by_id",
        "Looks up consumer tracking details separately from message and trace queries.",
    ),
];

pub(super) struct Inventory {
    pub(super) cli: Catalog,
    pub(super) tui: Catalog,
}

pub(super) struct Catalog {
    label: &'static str,
    expected: BTreeSet<&'static str>,
}

impl Catalog {
    fn new(label: &'static str) -> Self {
        Self {
            label,
            expected: BTreeSet::new(),
        }
    }

    pub(super) fn assert_matches<'a>(&self, names: impl IntoIterator<Item = &'a str>) {
        let mut actual = BTreeSet::new();
        for name in names {
            assert!(actual.insert(name), "duplicate {} command: {name}", self.label);
        }
        let undeclared: Vec<_> = actual.difference(&self.expected).collect();
        let stale: Vec<_> = self.expected.difference(&actual).collect();
        assert!(
            undeclared.is_empty() && stale.is_empty(),
            "{} inventory mismatch: undeclared {undeclared:?}, stale references {stale:?}. Update {}",
            self.label,
            file!(),
        );
    }
}

/// Validate both sides of the declaration even when testing just one package.
pub(super) fn inventory() -> Inventory {
    let mut inventory = Inventory {
        cli: Catalog::new("CLI"),
        tui: Catalog::new("TUI"),
    };
    let mut standalone = BTreeSet::new();
    let mut planned = BTreeSet::new();
    for entry in INVENTORY {
        let path = match *entry {
            Mapped(path, ids) => {
                assert!(!ids.is_empty(), "missing TUI mapping for {path}");
                let mut targets = BTreeSet::new();
                for &id in ids {
                    assert!(targets.insert(id), "duplicate TUI mapping for {path}: {id}");
                    inventory.tui.expected.insert(id);
                }
                path
            }
            Planned(path, id) => {
                assert!(!id.trim().is_empty(), "missing planned TUI ID for {path}");
                planned.insert(id);
                path
            }
            Excluded(path, reason) => {
                assert!(!reason.trim().is_empty(), "missing exclusion reason for {path}");
                path
            }
            TuiOnly(id, reason) => {
                assert!(!reason.trim().is_empty(), "missing TUI-only reason for {id}");
                assert!(standalone.insert(id), "duplicate TUI-only entry: {id}");
                continue;
            }
        };
        assert!(inventory.cli.expected.insert(path), "duplicate CLI declaration: {path}");
    }
    for id in standalone {
        assert!(
            inventory.tui.expected.insert(id),
            "mapped TUI command also declared TUI-only: {id}"
        );
    }
    for id in planned {
        assert!(
            !inventory.tui.expected.contains(id),
            "implemented TUI command still declared planned: {id}"
        );
    }
    inventory
}
