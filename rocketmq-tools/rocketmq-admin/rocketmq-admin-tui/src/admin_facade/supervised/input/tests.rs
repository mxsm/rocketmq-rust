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
use crate::admin_facade::test_client_runtime;
use crate::commands::command_catalog;

const GROUP: &str = "consumer.update_subscription_group";
const MODE: &str = "consumer.set_consume_mode";
const CONFIG: &str = "broker.config.update_apply";
const OFFSET: &str = "offset.reset_by_time";

fn form(id: &str, edits: &[(&str, &str)]) -> CommandFormState {
    let command = command_catalog().into_iter().find(|c| c.id == id).unwrap();
    let mut form = CommandFormState::for_command(&command);
    for &(name, value) in edits {
        assert!(form.raw_value(name).is_some(), "{id} has no {name} field");
        form.set_value(name, value.to_owned());
    }
    form
}

fn review(form: &CommandFormState) -> Result<ReviewInput> {
    classify(&TuiAdminFacade::new(test_client_runtime()), form.command_id(), form)
}

#[test]
fn group_replaces_every_form_setting_including_untouched_defaults() {
    let form = form(
        GROUP,
        &[
            ("cluster_name", " cluster-a "),
            ("group_name", " group-a "),
            ("consume_enable", "false"),
            ("retry_queue_nums", "3"),
            ("which_broker_when_consume_slowly", "8"),
            ("group_sys_flag", "5"),
        ],
    );
    let ReviewInput::Supervised(ReviewTarget::Cluster(name), ReviewChange::Group { group, replacement }) =
        review(&form).unwrap()
    else {
        panic!("expected a cluster group review");
    };
    assert_eq!(name, "cluster-a");
    assert_eq!(group, "group-a");
    assert_eq!(
        replacement,
        SubscriptionGroupReplacement {
            consume_enable: false,
            consume_from_min_enable: true,
            consume_broadcast_enable: true,
            consume_message_orderly: false,
            retry_queue_nums: 3,
            retry_max_times: 16,
            broker_id: 0,
            which_broker_when_consume_slowly: 8,
            notify_consumer_ids_changed_enable: true,
            group_sys_flag: 5,
            consume_timeout_minute: 15,
        }
    );
}

#[test]
fn mode_keeps_the_broker_and_preserves_default_and_explicit_pop_counts() {
    let mut form = form(
        MODE,
        &[
            ("broker_addr", " 127.0.0.1:10911 "),
            ("group_name", "g"),
            ("topic_name", "t"),
        ],
    );
    for (mode, queues, expected) in [
        ("pull", "", (RequestMode::Pull, 0)),
        ("pop", "5", (RequestMode::Pop, 5)),
    ] {
        form.set_value("mode", mode.into());
        form.set_value("pop_share_queue_num", queues.into());
        let ReviewInput::Supervised(
            ReviewTarget::Broker(addr),
            ReviewChange::Mode {
                topic,
                group,
                replacement,
            },
        ) = review(&form).unwrap()
        else {
            panic!("expected a broker mode review");
        };
        assert_eq!(addr, "127.0.0.1:10911");
        assert_eq!((topic.as_str(), group.as_str()), ("t", "g"));
        assert_eq!((replacement.mode, replacement.pop_share_queue_num), expected);
    }
    form.set_value("pop_share_queue_num", "-1".into());
    assert!(review(&form).is_err());
}

#[test]
fn missing_and_ambiguous_targets_are_never_inferred() {
    for id in [GROUP, MODE, CONFIG] {
        let mut input = form(id, &[]);
        input.set_value("group_name", "g".into());
        input.set_value("topic_name", "t".into());
        input.set_value("entries", "brokerPermission=6".into());
        assert!(review(&input).is_err());
        input.set_value("broker_addr", "broker-a".into());
        assert!(matches!(
            review(&input),
            Ok(ReviewInput::Supervised(ReviewTarget::Broker(_), _))
        ));
        input.set_value("cluster_name", "a".into());
        assert!(review(&input).is_err());
    }
    let group = form(GROUP, &[("cluster_name", "a"), ("group_name", "two groups")]);
    assert!(review(&group).is_err());
    assert!(classify(&TuiAdminFacade::new(test_client_runtime()), MODE, &group).is_err());
}

#[test]
fn all_six_wire_keys_are_supervised_with_or_without_the_legacy_rollback_flag() {
    let mut input = form(
        CONFIG,
        &[
            ("cluster_name", "a"),
            (
                "entries",
                "autoCreateTopicEnable=true;autoCreateSubscriptionGroup=false\nbrokerPermission=2;\
                     defaultTopicQueueNums=128; messageIndexEnable=false; traceTopicEnable=true",
            ),
        ],
    );
    assert!(input.bool_value("rollback_enabled").unwrap());
    for flag in ["true", "false"] {
        input.set_value("rollback_enabled", flag.into());
        let ReviewInput::Supervised(ReviewTarget::Cluster(cluster), ReviewChange::Config(patch)) =
            review(&input).unwrap()
        else {
            panic!("expected a full config review");
        };
        assert_eq!(cluster, "a");
        assert_eq!(
            patch,
            BrokerMutationConfigPatch {
                auto_create_topic_enable: Some(true),
                auto_create_subscription_group: Some(false),
                broker_permission: Some(2),
                default_topic_queue_nums: Some(128),
                message_index_enable: Some(false),
                trace_topic_enable: Some(true),
            }
        );
    }
}

#[test]
fn malformed_config_never_falls_back_even_if_the_batch_includes_unsupported_keys() {
    let mut input = form(CONFIG, &[("broker_addr", "broker-a")]);
    for entries in [
        "brokerPermission=1",
        "brokerPermission=8",
        "defaultTopicQueueNums=0",
        "defaultTopicQueueNums=129",
        "defaultTopicQueueNums=01",
        "brokerPermission=+6",
        "autoCreateTopicEnable=TRUE",
        "messageIndexEnable=1",
        "traceTopicEnable=false;traceTopicEnable=true",
        "arbitrary=value;traceTopicEnable=secret",
        "traceTopicEnable=secret;traceTopicEnable=true",
    ] {
        input.set_value("entries", entries.into());
        let Err(error) = review(&input) else {
            panic!("invalid config must stop before review")
        };
        assert!(!format!("{error:?}").contains("secret"));
    }
    for entries in ["broker_permission=6", "autoCreateTopicEnable=true;arbitrary=secret"] {
        input.set_value("entries", entries.into());
        let ReviewInput::Unsupported(reason) = review(&input).unwrap() else {
            panic!("no partial reviews")
        };
        assert!(reason.contains("entire batch"));
        assert!(!reason.contains("secret"));
    }
}

#[test]
fn reset_uses_the_topic_route_and_never_forces_or_wraps_a_timestamp() {
    let mut input = form(
        OFFSET,
        &[("topic", " t "), ("group", " g "), ("timestamp", "9007199254740993")],
    );
    assert!(
        matches!(review(&input), Ok(ReviewInput::Supervised(ReviewTarget::TopicRoute,
        ReviewChange::Offset { topic, group, timestamp: 9_007_199_254_740_993, force: false }
    )) if topic == "t" && group == "g")
    );
    input.set_value("timestamp", "9223372036854775808".into());
    assert!(review(&input).is_err());
}

#[test]
fn unsupported_forms_have_a_reason_and_unrelated_commands_keep_their_path() {
    for id in ["offset.reset_by_time_old", "consumer.update_subscription_group_list"] {
        assert!(matches!(review(&form(id, &[])), Ok(ReviewInput::Unsupported(_))));
    }
    for flag in ["unit", "has_unit_sub"] {
        assert!(matches!(
            review(&form("topic.update", &[(flag, "true")])),
            Ok(ReviewInput::Unsupported(_))
        ));
    }
    assert!(matches!(review(&form("topic.update", &[])), Ok(ReviewInput::Direct)));
    assert!(matches!(
        review(&form("offset.consumer_status", &[])),
        Ok(ReviewInput::Direct)
    ));
}
