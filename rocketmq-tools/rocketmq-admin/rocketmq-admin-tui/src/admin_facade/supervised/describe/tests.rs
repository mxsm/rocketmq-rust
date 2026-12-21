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
use rocketmq_admin_core::core::supervised_mutation::{
    BrokerMutationConfigPatch, BrokerMutationConfigState, OffsetResetPreviewRow, RequestModeValue,
};

#[test]
fn group_shows_all_fields_for_existing_and_new_brokers() {
    let desired = SubscriptionGroupReplacement {
        consume_enable: true,
        consume_from_min_enable: true,
        consume_broadcast_enable: false,
        consume_message_orderly: false,
        retry_queue_nums: 1,
        retry_max_times: 16,
        broker_id: 0,
        which_broker_when_consume_slowly: 1,
        notify_consumer_ids_changed_enable: true,
        group_sys_flag: 0,
        consume_timeout_minute: 15,
    };
    let mut before = desired.clone();
    before.retry_max_times = 4;
    let output = lines(&[
        ChangeDiff::Group {
            broker: "first".into(),
            current: Some(before),
            desired: desired.clone(),
        },
        ChangeDiff::Group {
            broker: "second".into(),
            current: None,
            desired,
        },
    ])
    .join("\n");
    assert!(output.contains("defaults"));
    let (first, second) = output.split_once("Broker second").unwrap();
    assert!(first.contains("Broker first"));
    assert_eq!(first.matches(" -> ").count(), 11);
    assert!(first.contains("retry_max_times  4 -> 16"));
    assert!(first.contains("consume_timeout_minute  15 -> 15"));
    assert_eq!(second.matches("absent -> ").count(), 11);
    assert!(second.contains("notify_consumer_ids_changed_enable  absent -> true"));
}

#[test]
fn config_shows_generation_and_requested_keys_only_and_warns_about_rollback() {
    let output = lines(&[ChangeDiff::Config {
        broker: "broker-a".into(),
        current: BrokerMutationConfigState {
            generation: 43,
            auto_create_topic_enable: true,
            auto_create_subscription_group: true,
            broker_permission: 6,
            default_topic_queue_nums: 8,
            message_index_enable: true,
            trace_topic_enable: false,
        },
        patch: BrokerMutationConfigPatch {
            auto_create_subscription_group: Some(false),
            default_topic_queue_nums: Some(16),
            ..Default::default()
        },
    }])
    .join("\n");
    assert!(output.contains("No automatic rollback"));
    assert!(output.contains("Broker broker-a  generation 43"));
    assert!(output.contains("autoCreateSubscriptionGroup  true -> false"));
    assert!(output.contains("defaultTopicQueueNums  8 -> 16"));
    assert!(!output.contains("brokerPermission"));
    assert_eq!(output.matches(" -> ").count(), 2);
}

#[test]
fn mode_identifies_absence_and_renders_the_share_count_without_raw_remote_text() {
    let desired = RequestModeValue {
        mode: RequestMode::Pop,
        pop_share_queue_num: 4,
    };
    let output = lines(&[
        ChangeDiff::Mode {
            broker: "broker-a".into(),
            current: Some(RequestModeValue {
                mode: RequestMode::Pull,
                pop_share_queue_num: 0,
            }),
            desired,
        },
        ChangeDiff::Mode {
            broker: "bad\n\x1b[2Jsecret".into(),
            current: None,
            desired,
        },
    ])
    .join("\n");
    assert!(output.contains("mode  pull -> pop"));
    assert!(output.contains("pop_share_queue_num  0 -> 4"));
    assert!(output.contains("mode  absent -> pop"));
    assert!(!output.contains("secret"));
    assert!(!output.contains('\x1b'));
}

#[test]
fn every_queue_keeps_its_broker_and_exact_offsets_including_unchanged_rows() {
    let output = lines(&[
        ChangeDiff::Offset(OffsetResetPreviewRow {
            broker_name: "broker-a".into(),
            queue_id: 0,
            current_offset: 9_007_199_254_740_993,
            planned_offset: 9_007_199_254_740_991,
            delta: -2,
            changed: true,
        }),
        ChangeDiff::Offset(OffsetResetPreviewRow {
            broker_name: "broker-b".into(),
            queue_id: 0,
            current_offset: 1,
            planned_offset: 1,
            delta: 0,
            changed: false,
        }),
    ])
    .join("\n");
    assert!(output.contains("Force is off"));
    assert!(output.contains("broker-a  queue 0  9007199254740993 -> 9007199254740991 (delta -2)"));
    assert!(output.contains("broker-b  queue 0  1 -> 1 (unchanged)"));
}
