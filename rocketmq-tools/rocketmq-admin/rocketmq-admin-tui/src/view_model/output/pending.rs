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

use rocketmq_admin_core::client_adapter::services::auth::{
    GetAclResult, GetUserResult, ListAclResult, ListUsersResult,
};
use rocketmq_admin_core::client_adapter::services::broker::{
    BrokerConfigEntry, BrokerConfigQueryResult, BrokerConfigSection, BrokerConfigSectionTarget,
    BrokerConfigUpdatePlanResult,
};
use rocketmq_admin_core::client_adapter::services::controller::ControllerConfigQueryResult;
use rocketmq_admin_core::client_adapter::services::lite::{LiteClientInfoEntry, LiteClientInfoQueryResult};
use rocketmq_admin_core::client_adapter::services::namesrv::NamesrvConfigQueryResult;
use rocketmq_protocol::protocol::body::acl_info::AclInfo;
use rocketmq_protocol::protocol::body::get_lite_client_info_response_body::GetLiteClientInfoResponseBody;
use rocketmq_protocol::protocol::body::user_info::UserInfo;

use super::{assert_json, assert_text};
use crate::commands::CommandOutput;

#[test]
fn user_queries_keep_json_and_partial_failures() {
    let reader = UserInfo {
        username: Some("reader".into()),
        ..Default::default()
    };
    let get = GetUserResult {
        users: vec![reader.clone()],
        failed_broker_addrs: vec!["broker-b".into()],
    };
    assert_eq!((get.users.len(), get.failed_broker_addrs.len()), (1, 1));
    assert_json(
        CommandOutput::GetUser(get),
        r#"{
  "users": [
    {
      "username": "reader",
      "password": null,
      "userType": null,
      "userStatus": null
    }
  ],
  "failed_broker_addrs": [
    "broker-b"
  ]
}"#,
    );

    let list = ListUsersResult {
        users: vec![
            reader,
            UserInfo {
                username: Some("observer".into()),
                ..Default::default()
            },
        ],
        failed_broker_addrs: vec![],
    };
    let expected = serde_json::to_string_pretty(&list).unwrap();
    let output = CommandOutput::ListUsers(list);
    assert!(matches!(&output, CommandOutput::ListUsers(result) if result.users.len() == 2));
    assert_json(output, &expected);
}

#[test]
fn acl_queries_keep_json_for_the_same_subject() {
    let get = GetAclResult {
        acl_infos: vec![AclInfo {
            subject: Some("User:reader".into()),
            policies: None,
        }],
        failed_broker_addrs: vec![],
    };
    let list = ListAclResult {
        acl_infos: get.acl_infos.clone(),
        failed_broker_addrs: vec!["broker-b".into()],
    };
    assert_eq!((list.acl_infos.len(), list.failed_broker_addrs.len()), (1, 1));
    let expected_get = serde_json::to_string_pretty(&get).unwrap();
    let expected_list = serde_json::to_string_pretty(&list).unwrap();
    assert_json(CommandOutput::GetAcl(get), &expected_get);
    assert_json(CommandOutput::ListAcl(list), &expected_list);
}

#[test]
fn broker_config_and_plan_keep_debug_text_and_distinguish_unchanged_brokers() {
    let query = BrokerConfigQueryResult {
        sections: vec![BrokerConfigSection {
            target: BrokerConfigSectionTarget::Master("broker-a".into()),
            entries: vec![BrokerConfigEntry {
                key: "flushIntervalCommitLog".into(),
                value: "500".into(),
            }],
        }],
        key_pattern: Some("^flush".into()),
    };
    let expected = format!("{query:#?}");
    assert_text(CommandOutput::BrokerConfig(query), &expected);

    // The Core service exposes the plan but does not re-export its change type.
    let plan: BrokerConfigUpdatePlanResult = serde_json::from_value(serde_json::json!({
        "plans": [
            {"broker_addr": "broker-a", "changes": [
                {"key": "flushIntervalCommitLog", "old_value": "500", "new_value": "400"}
            ]},
            {"broker_addr": "broker-b", "changes": []}
        ]
    }))
    .unwrap();
    let expected = format!("{plan:#?}");
    let output = CommandOutput::BrokerConfigPlan(plan);
    assert!(matches!(&output, CommandOutput::BrokerConfigPlan(result) if result.changed_broker_count() == 1));
    assert_text(output, &expected);
}

#[test]
fn controller_uses_json_and_nameserver_uses_debug_text() {
    let controller = ControllerConfigQueryResult {
        controller_configs: [("controller-a".into(), [("listenPort".into(), "9878".into())].into())].into(),
    };
    let expected = serde_json::to_string_pretty(&controller).unwrap();
    assert_json(CommandOutput::ControllerConfig(controller), &expected);

    let namesrv = NamesrvConfigQueryResult {
        configs: [(
            "namesrv-a".into(),
            [("orderMessageEnable".into(), "true".into())].into(),
        )]
        .into(),
    };
    assert_text(
        CommandOutput::NamesrvConfig(namesrv),
        r#"NamesrvConfigQueryResult {
    configs: {
        "namesrv-a": {
            "orderMessageEnable": "true",
        },
    },
}"#,
    );
}

#[test]
fn lite_client_json_keeps_topic_counts_and_broker_errors() {
    let mut body = GetLiteClientInfoResponseBody::new();
    body.with_parent_topic("Orders".into())
        .with_group("readers".into())
        .with_client_id("client-a".into())
        .with_lite_topic_count(1)
        .add_lite_topic("region-a".into());
    let result = LiteClientInfoQueryResult {
        parent_topic: "Orders".into(),
        group: "readers".into(),
        client_id: "client-a".into(),
        entries: vec![
            LiteClientInfoEntry {
                broker_name: "broker-a".into(),
                body: Some(body),
                error: None,
            },
            LiteClientInfoEntry {
                broker_name: "broker-b".into(),
                body: None,
                error: Some("unavailable".into()),
            },
        ],
    };
    let topics: u32 = result
        .entries
        .iter()
        .filter_map(|entry| entry.body.as_ref())
        .map(|body| body.lite_topic_count())
        .sum();
    assert_eq!(topics, 1);
    let expected = serde_json::to_string_pretty(&result).unwrap();
    assert_json(CommandOutput::LiteClientInfo(result), &expected);
}
