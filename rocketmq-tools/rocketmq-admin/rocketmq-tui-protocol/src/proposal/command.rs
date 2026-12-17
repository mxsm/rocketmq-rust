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

//! Exact proposal IDs and their public input fields. Never derive this list
//! from a form, which can also contain credentials, paths and raw endpoints.

use std::str::FromStr;

use schemars::{json_schema, JsonSchema, Schema};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use super::field::Kind::{self, *};
use super::TopicProposalParams;
use crate::ErrorCode;

type Field = (&'static str, Kind);
const BROKER: Field = ("broker_name", Name);
const CLUSTER: Field = ("cluster_name", Name);
const TOPIC: Field = ("topic", Topic);
const TARGET: Field = ("target", Name);
const TARGET_TYPE: Field = ("target_type", Choice(&["broker", "cluster"]));
const GROUP: Field = ("group", Topic);
const GROUP_NAME: Field = ("group_name", Topic);
const CONSUMER_GROUP: Field = ("consumer_group", Topic);
const USER: Field = ("username", Name);
const USER_TYPE: Field = ("user_type", Choice(&["NORMAL", "SUPER"]));
const SUBJECT: Field = ("subject", Subject);
const SOURCE: Field = ("from_broker", Name);
const DEST: Field = ("to_broker", Name);
const KEY: Field = ("key", Name);
const NAMESPACE: Field = ("namespace", Name);
const OVERWRITE: Field = ("overwrite", Flag);
const DRY_RUN: Field = ("dry_run", Flag);
const TIMEOUT: Field = ("timeout_millis", Number(1, 60_000));
const TIMESTAMP: Field = ("timestamp", Number(0, i64::MAX as u64));
const BEGIN: Field = ("begin_timestamp", Number(0, i64::MAX as u64));
const END: Field = ("end_timestamp", Number(0, i64::MAX as u64));
const MAX_EVENTS: Field = ("max_events", Number(1, 128));
const QUEUE_ID: Field = ("queue_id", Number(0, i32::MAX as u64));
const FORCE: Field = ("force", Flag);
const CONFIG_TYPES: &[&str] = &["topics", "subscriptionGroups", "consumerOffsets"];
const ACL: &[Field] = &[
    BROKER,
    CLUSTER,
    SUBJECT,
    ("resources", Resources),
    ("actions", Actions),
    ("decision", Choice(&["ALLOW", "DENY"])),
];

macro_rules! subscription {
    ($group:expr) => {
        &[
            BROKER,
            CLUSTER,
            $group,
            ("consume_enable", Flag),
            ("consume_from_min_enable", Flag),
            ("consume_broadcast_enable", Flag),
            ("consume_message_orderly", Flag),
            ("retry_queue_nums", Number(0, 128)),
            ("retry_max_times", Number(0, i32::MAX as u64)),
            ("broker_id", Number(0, i64::MAX as u64)),
            ("which_broker_when_consume_slowly", Number(0, i64::MAX as u64)),
            ("notify_consumer_ids_changed_enable", Flag),
            ("group_sys_flag", Number(0, i32::MAX as u64)),
            ("consume_timeout_minute", Number(1, i32::MAX as u64)),
        ]
    };
}

macro_rules! commands {
    (@local $key:ident) => { false };
    (@local $key:ident, $($local:literal),+) => { matches!($key, $($local)|+) };
    ($($variant:ident $id:literal => $fields:expr $(, local [$($local:literal),+])? ;)+) => {
        /// Draft identifiers only. The paired TUI chooses which commands it exposes.
        #[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize, JsonSchema)]
        pub enum ProposalCommand {
            $(#[serde(rename = $id)] $variant),+
        }

        impl ProposalCommand {
            pub const ALL: &'static [Self] = &[$(Self::$variant),+];

            pub const fn as_str(self) -> &'static str {
                match self {
                    $(Self::$variant => $id),+
                }
            }

            pub(super) fn spec(self) -> &'static [Field] {
                match self {
                    $(Self::$variant => $fields),+
                }
            }

            pub(crate) fn accepts_field_name(self, key: &str) -> bool {
                self.fields().any(|name| name == key) || match self {
                    $(Self::$variant => commands!(@local key $(, $($local),+ )?)),+
                }
            }
        }

        impl FromStr for ProposalCommand {
            type Err = ErrorCode;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($id => Ok(Self::$variant),)+
                    _ => Err(ErrorCode::InvalidArgument),
                }
            }
        }
    };
}

commands! {
    TopicUpdate "topic.update" => &[TOPIC, TARGET_TYPE, TARGET, ("read_queue_nums", Number(1, 128)),
        ("write_queue_nums", Number(1, 128)), ("perm", Number(2, 7)), ("order", Flag),
        ("message_type", Choice(&["normal", "fifo", "delay", "transaction", "unspecified"]))];
    TopicUpdatePerm "topic.update_perm" => &[TOPIC, TARGET_TYPE, TARGET, ("perm", Number(2, 7))];
    TopicDelete "topic.delete" => &[TOPIC, CLUSTER];
    TopicOrderConf "topic.order_conf" => &[TOPIC, ("method", Choice(&["get", "put", "delete"])), ("order_conf", Order)];
    StaticTopicUpdate "static_topic.update" => &[TOPIC, ("broker_names", Names), ("queue_num", Number(1, 128)), ("cluster_names", Names)];
    StaticTopicRemap "static_topic.remap" => &[TOPIC, ("broker_names", Names), ("cluster_names", Names), ("force_replace", Flag)];

    NamesrvConfigUpdate "namesrv.config.update" => &[KEY], local ["value"];
    NamesrvKvUpdate "namesrv.kv.update" => &[NAMESPACE, KEY], local ["value"];
    NamesrvKvDelete "namesrv.kv.delete" => &[NAMESPACE, KEY];
    NamesrvWritePermAdd "namesrv.write_perm.add" => &[BROKER];
    NamesrvWritePermWipe "namesrv.write_perm.wipe" => &[BROKER];

    AuthUserCreate "auth.user.create" => &[BROKER, CLUSTER, USER, USER_TYPE], local ["broker_addr", "password"];
    AuthUserUpdate "auth.user.update" => &[BROKER, CLUSTER, USER, USER_TYPE, ("user_status", Choice(&["ENABLE", "DISABLE"]))], local ["broker_addr", "password"];
    AuthUserDelete "auth.user.delete" => &[BROKER, CLUSTER, USER], local ["broker_addr"];
    AuthUserCopy "auth.user.copy" => &[SOURCE, DEST, ("usernames", Names)];
    AuthAclCreate "auth.acl.create" => ACL, local ["broker_addr", "source_ip"];
    AuthAclUpdate "auth.acl.update" => ACL, local ["broker_addr", "source_ip"];
    AuthAclDelete "auth.acl.delete" => &[BROKER, CLUSTER, SUBJECT, ("resource", Resource)], local ["broker_addr"];
    AuthAclCopy "auth.acl.copy" => &[SOURCE, DEST, ("subjects", Subjects)];

    BrokerConfigUpdateApply "broker.config.update_apply" => &[BROKER, CLUSTER, ("rollback_enabled", Flag)], local ["broker_addr", "entries"];
    BrokerCleanExpiredCq "broker.clean_expired_cq" => &[BROKER, CLUSTER, TOPIC, DRY_RUN], local ["broker_addr"];
    BrokerDeleteExpiredCommitLog "broker.delete_expired_commit_log" => &[BROKER, CLUSTER], local ["broker_addr"];
    BrokerCleanUnusedTopic "broker.clean_unused_topic" => &[BROKER, CLUSTER], local ["broker_addr"];
    // This is a replica address. A master name cannot stand in for it.
    BrokerResetMasterFlushOffset "broker.reset_master_flush_offset" => &[("offset", Number(0, i64::MAX as u64))], local ["broker_addr"];
    BrokerColdDataFlowCtrUpdate "broker.cold_data_flow_ctr_update" => &[BROKER, CLUSTER, CONSUMER_GROUP, ("threshold", Decimal)], local ["broker_addr"];
    BrokerColdDataFlowCtrRemove "broker.cold_data_flow_ctr_remove" => &[BROKER, CLUSTER, CONSUMER_GROUP], local ["broker_addr"];
    BrokerCommitLogReadAhead "broker.commit_log_read_ahead" => &[BROKER, CLUSTER, ("mode", Choice(&["0", "1"])), ("enable", Flag), ("disable", Flag), ("read_ahead_size", PositiveDecimal), ("show_only", Flag)], local ["broker_addr", "read_ahead_size_key"];
    BrokerSwitchTimerEngine "broker.switch_timer_engine" => &[BROKER, CLUSTER, ("engine_type", Choice(&["R", "F"]))], local ["broker_addr"];
    ClusterSendMessageRt "cluster.send_message_rt" => &[("amount", Number(1, 64)), ("size", Number(0, 4096)), CLUSTER];

    ControllerConfigUpdate "controller.config.update" => &[KEY], local ["controller_address", "value"];
    ControllerElectMaster "controller.elect_master" => &[CLUSTER, BROKER, ("broker_id", Number(0, i64::MAX as u64))], local ["controller_address"];
    ControllerMetadataClean "controller.metadata.clean" => &[BROKER, ("broker_controller_ids", Ids), CLUSTER, ("clean_living_broker", Flag)], local ["controller_address"];

    ConsumerDeleteSubscriptionGroup "consumer.delete_subscription_group" => &[BROKER, CLUSTER, GROUP_NAME, ("remove_offset", Flag)], local ["broker_addr"];
    ConsumerSetConsumeMode "consumer.set_consume_mode" => &[BROKER, CLUSTER, ("topic_name", Topic), GROUP_NAME, ("mode", Choice(&["pull", "pop"])), ("pop_share_queue_num", Number(0, 128))], local ["broker_addr"];
    ConsumerUpdateSubscriptionGroup "consumer.update_subscription_group" => subscription!(GROUP_NAME), local ["broker_addr"];
    ConsumerUpdateSubscriptionGroupList "consumer.update_subscription_group_list" => subscription!(("group_names", Topics)), local ["broker_addr"];

    OffsetCloneGroup "offset.clone_group" => &[("src_group", Topic), ("dest_group", Topic), TOPIC, ("offline", Flag)];
    OffsetSkipAccumulated "offset.skip_accumulated" => &[GROUP, TOPIC, ("cluster", Name), FORCE];
    OffsetResetByTime "offset.reset_by_time" => &[GROUP, TOPIC, TIMESTAMP];
    OffsetResetByTimeOld "offset.reset_by_time_old" => &[GROUP, TOPIC, TIMESTAMP, FORCE, ("cluster", Name)];

    ProducerSendMessage "producer.send_message" => &[TOPIC, BROKER, QUEUE_ID, ("msg_trace_enable", Flag)], local ["body", "keys", "tags"];
    ProducerSendMessageStatus "producer.send_message_status" => &[BROKER, ("message_size", Number(1, 4096)), ("count", Number(1, 64))];
    ProducerCheckMessageSendRt "producer.check_message_send_rt" => &[TOPIC, ("amount", Number(2, 64)), ("size", Number(1, 4096))];
    LiteTriggerDispatch "lite.trigger_dispatch" => &[("parent_topic", Topic), GROUP, BROKER], local ["client_id"];
    MessageDirectConsume "message.direct_consume" => &[TOPIC, CONSUMER_GROUP, ("cluster", Name)], local ["msg_id", "client_id"];
    MessageDumpCompactionLog "message.dump_compaction_log" => &[], local ["file"];
    MessagePrint "message.print" => &[TOPIC, BEGIN, END, MAX_EVENTS, ("lmq_parent_topic", Topic)], local ["sub_expression"];
    MessagePrintByQueue "message.print_by_queue" => &[TOPIC, BEGIN, END, MAX_EVENTS, BROKER, QUEUE_ID, ("print_messages", Flag), ("calculate_by_tag", Flag)], local ["sub_expression"];
    MessageConsume "message.consume" => &[TOPIC, BROKER, QUEUE_ID, ("offset", Number(0, i64::MAX as u64)), CONSUMER_GROUP, BEGIN, END, ("message_number", Number(1, 128)), MAX_EVENTS];

    ExportConfigs "export.configs" => &[CLUSTER, OVERWRITE], local ["output_path"];
    ExportMetrics "export.metrics" => &[CLUSTER, TIMEOUT, OVERWRITE], local ["output_path"];
    ExportMetadata "export.metadata" => &[CLUSTER, BROKER, ("topic_only", Flag), ("subscription_group_only", Flag), ("special_topic", Flag), OVERWRITE], local ["broker_addr", "output_path"];
    ExportMetadataRocksdb "export.metadata_rocksdb" => &[("config_type", Choice(CONFIG_TYPES)), ("json_enable", Flag), OVERWRITE], local ["path", "output_path"];
    ExportMetadataRocksdbRpc "export.metadata_rocksdb_rpc" => &[CLUSTER, BROKER, ("config_types", List(CONFIG_TYPES)), TIMEOUT], local ["broker_addr"];
    ExportPopRecord "export.pop_record" => &[CLUSTER, BROKER, DRY_RUN, TIMEOUT, OVERWRITE], local ["broker_addr", "output_path"];
}

impl ProposalCommand {
    /// Public field names in form order. Local fields can only appear by name in receipts.
    pub fn fields(self) -> impl ExactSizeIterator<Item = &'static str> {
        self.spec().iter().map(|&(key, _)| key)
    }

    pub(super) fn kind(self, name: &str) -> Option<Kind> {
        self.spec()
            .iter()
            .find_map(|&(key, kind)| (name == key).then_some(kind))
    }

    /// Parameter schema for the individual command advertised by a paired window.
    pub fn schema(self) -> Schema {
        if self == Self::TopicUpdate {
            return TopicProposalParams::schema();
        }
        let properties: Map<String, Value> = self
            .spec()
            .iter()
            .map(|&(name, kind)| (name.to_owned(), kind.schema()))
            .collect();
        json_schema!({
            "type":"object",
            "properties":properties,
            "additionalProperties":false
        })
    }
}
