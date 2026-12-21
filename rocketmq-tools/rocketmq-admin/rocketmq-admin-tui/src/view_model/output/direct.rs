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

use rocketmq_admin_core::client_adapter::services::{broker, consumer, controller, ha, lite};
use rocketmq_protocol::protocol::body::broker_replicas_info::{BrokerReplicasInfo, ReplicasInfo};
use rocketmq_protocol::protocol::body::get_broker_lite_info_response_body::GetBrokerLiteInfoResponseBody;
use rocketmq_protocol::protocol::body::get_lite_topic_info_response_body::GetLiteTopicInfoResponseBody;
use rocketmq_protocol::protocol::body::get_parent_topic_info_response_body::GetParentTopicInfoResponseBody;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use rocketmq_protocol::protocol::body::lite_lag_info::LiteLagInfo;
use rocketmq_protocol::protocol::header::get_meta_data_response_header::GetMetaDataResponseHeader;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;

use super::{assert_json, assert_text};
use crate::commands::CommandOutput;

// Compute the old executor's representation directly from the service result.
fn check_json<T: serde::Serialize>(result: T, wrap: fn(T) -> CommandOutput) {
    let expected = serde_json::to_string_pretty(&result).unwrap();
    assert_json(wrap(result), &expected);
}

#[test]
fn broker_runtime_keeps_successes_and_failures_in_pretty_debug_text() {
    let output = CommandOutput::BrokerRuntimeStats(broker::BrokerRuntimeStatsResult {
        sections: vec![broker::BrokerRuntimeStatsSection {
            broker_addr: "a:10911".into(),
            entries: vec![broker::BrokerRuntimeStatsEntry {
                key: "brokerRole".into(),
                value: "SYNC_MASTER".into(),
            }],
        }],
        failures: vec![broker::BrokerRuntimeStatsFailure {
            broker_addr: "b:10911".into(),
            error_code: "TIMEOUT".into(),
            error: "timed out".into(),
        }],
    });
    let CommandOutput::BrokerRuntimeStats(stats) = &output else {
        panic!("expected broker statistics");
    };
    assert_eq!((stats.sections.len(), stats.failures.len()), (1, 1));
    assert_text(
        output,
        r#"BrokerRuntimeStatsResult {
    sections: [
        BrokerRuntimeStatsSection {
            broker_addr: "a:10911",
            entries: [
                BrokerRuntimeStatsEntry {
                    key: "brokerRole",
                    value: "SYNC_MASTER",
                },
            ],
        },
    ],
    failures: [
        BrokerRuntimeStatsFailure {
            broker_addr: "b:10911",
            error_code: "TIMEOUT",
            error: "timed out",
        },
    ],
}"#,
    );
}

#[test]
fn cold_data_preserves_the_target_and_escaped_payload_in_pretty_json() {
    let output = CommandOutput::ColdDataFlowCtrInfo(broker::ColdDataFlowCtrInfoQueryResult {
        sections: vec![broker::ColdDataFlowCtrInfoSection {
            target: broker::BrokerConfigSectionTarget::Master("a:10911".into()),
            broker_addr: "a:10911".into(),
            raw_info: r#"{"orders":42}"#.into(),
        }],
    });
    let CommandOutput::ColdDataFlowCtrInfo(info) = &output else {
        panic!("expected cold data sections");
    };
    assert_eq!(info.sections.len(), 1);
    assert_json(
        output,
        r#"{
  "sections": [
    {
      "target": {
        "Master": "a:10911"
      },
      "broker_addr": "a:10911",
      "raw_info": "{\"orders\":42}"
    }
  ]
}"#,
    );
}

#[test]
fn broker_epoch_preserves_large_offsets() {
    let result = broker::BrokerEpochQueryResult {
        sections: vec![broker::BrokerEpochSection {
            cluster_name: "East".into(),
            broker_name: "a".into(),
            broker_addr: "a:10911".into(),
            broker_id: 0,
            epochs: vec![broker::BrokerEpochEntry {
                epoch: 3,
                start_offset: i64::MAX - 20,
                end_offset: i64::MAX,
            }],
        }],
    };
    let epoch = &result.sections[0].epochs[0];
    assert_eq!(epoch.end_offset - epoch.start_offset, 20);
    check_json(result, CommandOutput::BrokerEpoch);
}

#[test]
fn consumer_config_and_ha_status_keep_their_debug_layout() {
    let config = consumer::ConsumerConfigQueryResult {
        entries: vec![consumer::ConsumerConfigEntry {
            cluster_name: "East".into(),
            broker_name: "a".into(),
            subscription_group_config: SubscriptionGroupConfig::new("orders".into()),
        }],
    };
    let expected = format!("{config:#?}");
    assert_text(CommandOutput::ConsumerConfig(config), &expected);

    let status = ha::HaStatusQueryResult {
        entries: vec![ha::HaStatusEntry {
            broker_addr: "a:10911".into(),
            runtime_info: HARuntimeInfo {
                master: true,
                in_sync_slave_nums: 2,
                ..Default::default()
            },
        }],
    };
    let expected = format!("{status:#?}");
    assert_text(CommandOutput::HaStatus(status), &expected);
}

#[test]
fn controller_and_sync_state_keep_nested_protocol_fields_in_json() {
    let result = controller::ControllerMetadataQueryResult {
        meta_data: GetMetaDataResponseHeader {
            group: Some("controllers".into()),
            is_leader: Some(false),
            committed_log_index: Some(42),
            ..Default::default()
        },
    };
    check_json(result, CommandOutput::ControllerMetadata);

    let mut replicas = BrokerReplicasInfo::new();
    replicas.add_replica_info("a".into(), ReplicasInfo::new(1, "a:10911", 7, 3, vec![], vec![]));
    let result = ha::SyncStateSetQueryResult {
        broker_replicas_info: Some(replicas),
    };
    check_json(result, CommandOutput::SyncStateSet);
}

#[test]
fn lite_broker_and_parent_topic_keep_bodies_and_partial_errors() {
    let mut broker = GetBrokerLiteInfoResponseBody::new();
    broker.set_current_lmq_num(6);
    let result = lite::BrokerLiteInfoQueryResult {
        entries: vec![lite::BrokerLiteInfoEntry {
            broker_addr: "a:10911".into(),
            body: Some(broker),
            error: None,
        }],
    };
    check_json(result, CommandOutput::BrokerLiteInfo);

    let mut parent = GetParentTopicInfoResponseBody::new();
    parent.set_topic("Orders".into());
    parent.set_lite_topic_count(4);
    let result = lite::ParentTopicInfoQueryResult {
        parent_topic: "Orders".into(),
        entries: vec![
            lite::ParentTopicInfoEntry {
                broker_name: "a".into(),
                body: Some(parent),
                error: None,
            },
            lite::ParentTopicInfoEntry {
                broker_name: "b".into(),
                body: None,
                error: Some("timeout".into()),
            },
        ],
    };
    check_json(result, CommandOutput::ParentTopicInfo);
}

#[test]
fn lite_topic_and_group_keep_sharding_and_ranked_lag() {
    let mut topic = GetLiteTopicInfoResponseBody::new();
    topic
        .with_parent_topic("Orders".into())
        .with_lite_topic("East".into())
        .with_sharding_to_broker(true);
    let result = lite::LiteTopicInfoQueryResult {
        parent_topic: "Orders".into(),
        lite_topic: "East".into(),
        entries: vec![lite::LiteTopicInfoEntry {
            broker_name: "a".into(),
            body: Some(topic),
            error: None,
        }],
    };
    check_json(result, CommandOutput::LiteTopicInfo);

    let mut lag = LiteLagInfo::new();
    lag.with_lite_topic("East".into()).with_lag_count(17);
    let result = lite::LiteGroupInfoQueryResult {
        parent_topic: "Orders".into(),
        group: "billing".into(),
        lite_topic: None,
        total_lag_count: 23,
        earliest_unconsumed_timestamp: 1_700_000_000_000,
        lag_count_top_k: vec![lag],
        lag_timestamp_top_k: vec![],
        entries: vec![],
    };
    assert_eq!(
        (result.total_lag_count, result.lag_count_top_k[0].lag_count()),
        (23, 17)
    );
    check_json(result, CommandOutput::LiteGroupInfo);
}
