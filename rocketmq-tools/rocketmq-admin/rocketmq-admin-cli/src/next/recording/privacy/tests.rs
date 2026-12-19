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

use rocketmq_admin_core::core::broker_lag::{BROKER_LAG_BUDGET_WARNING, GroupLag, GroupLagRow};
use rocketmq_admin_core::core::consumer::GroupConfigSummary;
use rocketmq_admin_core::core::consumer_runtime::{ConsumerClientRuntime, ConsumerClientSubscription};
use rocketmq_admin_core::core::message::MessageMetadata;
use rocketmq_admin_core::core::query::{AdminQueryResult, SOURCE_FAILURE_WARNING};
use rocketmq_admin_core::core::topic::TopicConfigSummary;
use serde_json::{Value, json};

use super::scrub;

const SECRET: &str = "never-record-this-marker";

fn call(method: &str, request: Value, ok: Value) -> Value {
    json!({
        "q":method, "req":request, "ok":ok, "t":1800000000000_i64, "ms":3,
        "verb":"get", "target":0
    })
}

fn clean(mut call: Value) -> Value {
    scrub(&mut call).unwrap();
    assert!(!call.to_string().contains(SECRET));
    call
}

#[test]
fn a_physical_message_keeps_its_identity_without_properties_or_credential_material() {
    let metadata = MessageMetadata {
        topic: "Orders".into(),
        message_id: "7F00000100002A9F0000000000000000".into(),
        unique_message_id: None,
        born_timestamp: 10,
        store_timestamp: 20,
        queue_id: 0,
        queue_offset: 11,
        store_size: 8,
        reconsume_times: 0,
        sys_flag: 0,
        flag: 0,
        prepared_transaction_offset: 0,
    };
    let expected = call(
        "query_message_metadata_pinned",
        json!({"request":{"cluster":"East","message_id":metadata.message_id},"masters":{"a":"127.0.0.1:10911"}}),
        json!(metadata),
    );
    let mut input = expected.clone();
    input["req"]["request"]["tls"] = json!({"privateKey":SECRET});
    input["req"]["credential"] = json!(SECRET);
    input["ok"]["body"] = json!(SECRET);
    input["ok"]["properties"] = json!({"KEYS":SECRET, "TAGS":SECRET});
    input["ok"]["unique_message_id"] = json!(SECRET);
    input["ok"]["accessKey"] = json!(SECRET);
    input["diagnostic"] = json!({"header":{"Authorization":SECRET}});
    assert_eq!(clean(input), expected);

    let missing = call(
        "query_queue_message_metadata",
        json!({"queue":{"topic":"Orders","broker_name":"a","queue_id":0},"offset":11,"masters":{"a":"127.0.0.1:10911"}}),
        Value::Null,
    );
    assert_eq!(clean(missing.clone()), missing);
}

#[test]
fn maps_preserve_sensitive_looking_object_names_but_never_extra_config_fields() {
    for (name, value) in [
        ("get_all_subscription_group", json!(GroupConfigSummary::default())),
        (
            "get_all_topic_config",
            json!(TopicConfigSummary {
                read_queue_nums: 4,
                write_queue_nums: 4,
                perm: 6,
                message_type: "NORMAL".into(),
                order: false
            }),
        ),
    ] {
        let mut input = call(
            name,
            json!({"masters":{"token":"127.0.0.1:10911"}}),
            json!(AdminQueryResult::complete(json!({"token":{"password":value}}))),
        );
        input["ok"]["data"]["token"]["password"]["attributes"] = json!({"secret_key":SECRET});
        input["ok"]["data"]["token"]["password"]["credential"] = json!([SECRET]);
        input["ok"]["warnings"] = json!([SOURCE_FAILURE_WARNING, SECRET]);
        let output = clean(input);
        assert_eq!(output["ok"]["data"]["token"]["password"], value);
        assert_eq!(output["ok"]["warnings"], json!([SOURCE_FAILURE_WARNING]));
        assert_eq!(output["req"]["masters"]["token"], "127.0.0.1:10911");
    }
}

#[test]
fn client_subscription_filters_are_excluded_but_topic_and_version_survive() {
    let runtime = ConsumerClientRuntime {
        subscriptions: vec![ConsumerClientSubscription {
            topic: "body".into(),
            expression_type: "SQL92".into(),
            expression: Some(SECRET.into()),
            sub_version: 17,
        }],
        ..Default::default()
    };
    let input = call(
        "query_consumer_client_runtime_pinned",
        json!({"request":{"cluster":"East","consumer_group":"orders","broker_name":"a","client_id":"c"},"masters":{"a":"127.0.0.1:10911"}}),
        json!(runtime),
    );
    let data: ConsumerClientRuntime = serde_json::from_value(clean(input)["ok"].take()).unwrap();
    assert_eq!(data.subscriptions[0].topic, "body");
    assert_eq!(data.subscriptions[0].sub_version, 17);
    assert!(data.subscriptions[0].expression.is_none());
}

#[test]
fn inventory_and_budgeted_reads_keep_the_exact_lookup_key_and_partial_evidence() {
    let inventory = call(
        "cluster_consumer_inventory",
        json!({"cluster":"East"}),
        json!({"groups":["orders"],"topics":["%RETRY%orders"]}),
    );
    assert_eq!(clean(inventory.clone()), inventory);
    let mut result = AdminQueryResult::complete(vec![GroupLagRow {
        broker_name: "a".into(),
        consumer_group: "orders".into(),
        lag: GroupLag::Unknown,
    }]);
    result.partial = true;
    result.warnings.push(BROKER_LAG_BUDGET_WARNING.into());
    let mut batch = call(
        "query_broker_lag",
        json!({"brokers":{"a":"127.0.0.1:10911"},"groups":["orders"],"timeout":{"secs":5,"nanos":0}}),
        json!(result),
    );
    batch["verb"] = json!("ls");
    batch["kind"] = json!("groups");
    batch["cost"] = json!(1);
    assert_eq!(clean(batch.clone()), batch);
    let mut missing_cost = batch.clone();
    missing_cost.as_object_mut().unwrap().remove("cost");
    assert!(scrub(&mut missing_cost).is_err());
    batch["kind"] = json!(SECRET);
    assert!(scrub(&mut batch).is_err());
}

#[test]
fn only_the_catalog_code_survives_failures_and_unsupported_reads_fail_closed() {
    let mut error = call("cluster_consumer_inventory", json!({"cluster":"East"}), Value::Null);
    error.as_object_mut().unwrap().remove("ok");
    error["err"] = json!("client.component.unavailable");
    error["detail"] = json!(SECRET);
    assert_eq!(clean(error.clone())["err"], "client.component.unavailable");
    error["err"] = json!(SECRET);
    for mut input in [
        error,
        call("new_unreviewed_read", json!({}), json!({"password":SECRET})),
        call("find_messages_by_key", json!({"request":{"key":SECRET}}), json!({})),
        call(
            "query_acl_users",
            json!({"request":{"cluster":"East"}}),
            json!({
                "users":[{"broker_name":"a","username":SECRET,"user_type":null,"user_status":null}],
                "user_count":1,"truncated":false,"queried_broker_count":1,"unanswered_brokers":[]
            }),
        ),
        call(
            "get_all_subscription_group",
            json!({"masters":{}}),
            json!({"token":SECRET}),
        ),
    ] {
        let failure = scrub(&mut input).unwrap_err();
        assert!(!failure.to_string().contains(SECRET));
        assert!(input.is_null());
    }
}

#[test]
fn trace_records_keep_steps_but_not_keys_tags_or_free_form_errors() {
    let record = call(
        "query_message_trace",
        json!({"request":{"cluster":"East","message_id":"id","trace_topic":null}}),
        json!({
            "trace_topic":"Trace","trace_topic_found":true,"truncated":false,
            "unanswered_brokers":[],"queried_broker_count":1,
            "records":[{
                "step":"publish","timestamp":42,"group":"g","cost_time_ms":7,"success":true,
                "topic":"Orders","message_id":"id","offset_message_id":"offset",
                "tags":SECRET,"keys":[SECRET],"store_broker_name":"a","client_host":null,
                "retry_times":0,"body_length":32,"from_transaction_check":false,
                "properties":{"password":SECRET}
            }]
        }),
    );
    let safe = clean(record);
    assert_eq!(safe["ok"]["records"][0]["keys"], json!([]));
    assert_eq!(safe["ok"]["records"][0]["tags"], Value::Null);
    assert_eq!(safe["ok"]["records"][0]["step"], "publish");

    let stats = call(
        "get_topic_current_stats",
        json!({}),
        json!({"items":[],"failures":[{"topic":"Orders","error":SECRET}]}),
    );
    assert_eq!(clean(stats)["ok"]["failures"][0]["topic"], "Orders");
}

#[test]
fn route_maps_preserve_numeric_ids_but_reject_user_info_in_an_endpoint() {
    let route = call(
        "get_topic_route",
        json!({"request":{"topic":"Orders"}}),
        json!({"brokers":[{"cluster":"East","broker_name":"a","enable_acting_master":false,
                  "broker_addrs":{"0":"[::1]:10911"},"zone_name":null}],"queues":[]}),
    );
    assert_eq!(clean(route.clone()), route);
    let mut contaminated = route;
    contaminated["ok"]["brokers"][0]["broker_addrs"]["0"] = json!(format!("user:{SECRET}@broker:10911"));
    assert!(scrub(&mut contaminated).is_err());
    assert!(contaminated.is_null());
}

#[test]
fn health_reads_retain_typed_measurements_and_validate_every_pin() {
    let broker = json!({"broker_name":"broker-a", "broker_addrs":{"0":"[::1]:10911","1":"broker-b:10911"}});
    let mut inventory = clean(call(
        "query_health_inventory",
        json!({"cluster":"East"}),
        json!([broker]),
    ));
    let mut health = clean(call(
        "query_health_ha",
        json!({"cluster":"East", "broker":broker}),
        json!({"broker_name":"broker-a", "broker_id":0, "master_commit_log_max_offset":10, "in_sync_slave_count":0,
            "pending_group_transfer_request_count":1, "pending_group_transfer_oldest_wait_millis":5000,
            "group_transfer_ack_notify_count":0, "connections":[], "extra":SECRET}),
    ));
    let mut config = clean(call(
        "query_health_config",
        json!({"instance":{"broker_name":"broker-a", "broker_id":0, "broker_addr":"[::1]:10911"}}),
        json!({"broker_id":0, "send_message_thread_pool_nums":16, "other_setting":SECRET}),
    ));
    assert_eq!(inventory["ok"][0], health["req"]["broker"]);
    assert_eq!(health["ok"]["pending_group_transfer_oldest_wait_millis"], 5000);
    assert_eq!(config["ok"]["send_message_thread_pool_nums"], 16);
    let invalid = json!(format!("user:{SECRET}@broker:10911"));
    inventory["ok"][0]["broker_addrs"]["1"] = invalid.clone();
    health["req"]["broker"]["broker_addrs"]["1"] = invalid.clone();
    config["req"]["instance"]["broker_addr"] = invalid;
    for mut input in [inventory, health, config] {
        assert!(scrub(&mut input).is_err());
        assert!(input.is_null());
    }
}

#[test]
fn typed_config_attributes_and_nested_json_never_reach_recording() {
    let request = json!({"request":{"consumer_group":"orders","address":null}});
    let config = json!({
        "consumer_group":"orders","broker_name":"a","broker_address":"127.0.0.1:10911",
        "consume_enable":false,"consume_from_min_enable":false,"consume_broadcast_enable":true,
        "consume_message_orderly":false,"retry_queue_nums":1,"retry_max_times":16,"broker_id":0,
        "which_broker_when_consume_slowly":0,"notify_consumer_ids_changed_enable":true,
        "group_sys_flag":0,"consume_timeout_minute":15,"subscription_topics":["Orders"],
        "group_retry_policy_json":json!({"access_key":SECRET}).to_string(),
        "attributes":[{"key":"tls_private_key","value":SECRET}]
    });
    let safe = clean(call("query_dashboard_consumer_config", request, config));
    assert_eq!(safe["ok"]["consume_enable"], false);
    assert_eq!(safe["ok"]["subscription_topics"], json!(["Orders"]));
    assert_eq!(safe["ok"]["attributes"], json!([]));
}
