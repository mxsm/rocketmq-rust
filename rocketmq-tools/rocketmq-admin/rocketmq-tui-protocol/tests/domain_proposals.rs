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

//! Public fields are a positive allowlist. Never fall back to serializing a manual form.

use std::collections::BTreeSet;

use rocketmq_tui_protocol::frame::{decode, decode_payload, encode};
use rocketmq_tui_protocol::{
    ErrorCode, ProposalCommand, ProposalOutcome, ProposalParams, ProposalReceipt, ProposalTargetResult, Reply, Request,
    Tool,
};
use serde_json::{json, Value};

fn draft(command: &str, params: Value) -> Value {
    json!({"name":"tui_propose_change","arguments":{
        "session_id":"s_00112233445566778899aabbccddeeff","request_key":"draft-1",
        "command":command,"params":params,"reason":"Review the proposed change"
    }})
}

fn proposed(fields: Value) -> Value {
    json!({"name":"tui_propose_change","result":{
        "execution_id":"e_1","status":"proposed","seq":1,"result_seq":0,"rendered_seq":0,
        "user_fields":fields
    }})
}

fn executed(command: &str, params: Value, local: Value) -> Value {
    json!({"name":"tui_get_result","result":{
        "execution_id":"e_1","status":"succeeded","seq":3,"result_seq":1,"rendered_seq":1,
        "executed_by":"user","params_changed":true,"proposal_command":command,
        "user_fields":local,"final_params":params,"targets":[{"broker_name":"a","result":"applied"}]
    }})
}

#[test]
fn all_drafts_are_optional_closed_and_never_executable() {
    let mut names = BTreeSet::new();
    let descriptor = json!(Tool::TuiProposeChange.input_schema());
    let variants = descriptor["oneOf"].as_array().unwrap();
    assert_eq!(variants.len(), 55);
    assert_eq!(ProposalCommand::ALL.len(), variants.len());
    assert!(descriptor.to_string().len() < 32 * 1024);
    for &command in ProposalCommand::ALL {
        let id = command.as_str();
        assert!(names.insert(id));
        assert_eq!(id.parse::<ProposalCommand>(), Ok(command));
        let schema = json!(command.schema());
        let properties = schema["properties"].as_object().unwrap();
        assert_eq!(schema["additionalProperties"], false);
        assert!(schema.get("required").is_none());
        assert_eq!(properties.len(), command.fields().len());
        assert!(command.fields().all(|key| properties.contains_key(key)));
        let variant = variants
            .iter()
            .find(|v| v["properties"]["command"]["const"] == id)
            .unwrap();
        if command != ProposalCommand::TopicUpdate {
            assert_eq!(variant["properties"]["params"], schema);
        }

        let mut wire = draft(id, json!({}));
        let request: Request = decode(&encode(&wire).unwrap()).unwrap();
        assert_eq!(json!(request), wire);
        wire["name"] = json!("tui_execute");
        wire["arguments"].as_object_mut().unwrap().remove("reason");
        assert!(serde_json::from_value::<Request>(wire).is_err(), "{id}");
        for private in [
            "password",
            "access_key",
            "secret_key",
            "body",
            "source_ip",
            "entries",
            "value",
            "output_path",
            "file",
            "path",
            "controller_address",
            "broker_addr",
            "client_id",
            "msg_id",
            "keys",
            "tags",
            "sub_expression",
            "read_ahead_size_key",
            "confirm",
            "execute",
        ] {
            assert!(!properties.contains_key(private), "{id} {private}");
            let bad = draft(id, json!({(private):"never-forward"}));
            assert!(serde_json::from_value::<Request>(bad).is_err(), "{id} {private}");
        }
    }
}

#[test]
fn long_drafts_preserve_scalar_types_and_round_trip_operator_edits() {
    let params = json!({
        "cluster_name":"East","group_names":"GroupA,GroupB",
        "consume_enable":false,"consume_from_min_enable":true,"consume_broadcast_enable":false,
        "consume_message_orderly":true,"retry_queue_nums":4,"retry_max_times":7,
        "broker_id":0,"which_broker_when_consume_slowly":1,"notify_consumer_ids_changed_enable":true,
        "group_sys_flag":0,"consume_timeout_minute":15
    });
    let command = ProposalCommand::ConsumerUpdateSubscriptionGroupList;
    let Request::TuiProposeChange(change) = serde_json::from_value(draft(command.as_str(), params.clone())).unwrap()
    else {
        panic!("expected draft");
    };
    assert_eq!(change.params.get("broker_id"), Some("0"));
    assert_eq!(change.params.get("consume_enable"), Some("false"));
    assert_eq!(change.params.iter().len(), 13);
    assert!(change.params.topic_params().is_err());
    assert!(change
        .params
        .validate(ProposalCommand::ConsumerUpdateSubscriptionGroup)
        .is_err());
    assert!(!format!("{:?}", change.params).contains("GroupB"));
    let copied =
        ProposalParams::from_fields(command, change.params.iter().map(|(k, v)| (k.to_owned(), v.to_owned()))).unwrap();
    assert_eq!(copied, change.params);
    assert_eq!(json!(copied), params);
    for bad in [
        json!({"retry_queue_nums":"4"}),
        json!({"retry_queue_nums":4.0}),
        json!({"retry_queue_nums":null}),
        json!({"consume_enable":1}),
        json!({"group_names":["g"]}),
        json!({"group_names":"g,g"}),
        json!({"group_name":"wrong"}),
        json!({"group_names":"a,,b"}),
        json!({"group_names":(0..65).map(|n| format!("a{n}")).collect::<Vec<_>>().join(",")}),
        json!({"broker_name":"a","cluster_name":"East"}),
    ] {
        assert!(serde_json::from_value::<Request>(draft(command.as_str(), bad)).is_err());
    }
    let duplicate = draft(command.as_str(), params).to_string().replace(
        r#""retry_queue_nums":4"#,
        r#""retry_queue_nums":4,"retry_queue_nums":5"#,
    );
    assert!(decode_payload::<Request>(duplicate.as_bytes()).is_err());
    assert_eq!(
        ProposalParams::from_fields(
            command,
            [("broker_id".into(), "0".into()), ("broker_id".into(), "1".into())]
        ),
        Err(ErrorCode::InvalidArgument)
    );
}

#[test]
fn individual_domains_accept_only_bounded_logical_values() {
    for (id, fields) in [
        (
            "auth.acl.create",
            json!({"broker_name":"a","subject":"User:alice","resources":"Topic:Orders,Group:Workers","actions":"PUB,SUB","decision":"ALLOW"}),
        ),
        (
            "auth.user.copy",
            json!({"from_broker":"a","to_broker":"b","usernames":"alice,bob"}),
        ),
        (
            "topic.order_conf",
            json!({"topic":"t","order_conf":"a:4;b:2","method":"put"}),
        ),
        (
            "export.metadata_rocksdb_rpc",
            json!({"config_types":"topics;subscriptionGroups","timeout_millis":60000}),
        ),
        (
            "controller.metadata.clean",
            json!({"broker_name":"b","broker_controller_ids":"1;2"}),
        ),
        (
            "broker.commit_log_read_ahead",
            json!({"mode":"0","read_ahead_size":"4096"}),
        ),
        ("offset.reset_by_time", json!({"timestamp":9_007_199_254_740_993_u64})),
        ("producer.check_message_send_rt", json!({"amount":64,"size":4096})),
        ("static_topic.update", json!({"broker_names":"a,b","queue_num":128})),
    ] {
        let wire = draft(id, fields);
        let decoded: Request = decode(&encode(&wire).unwrap()).unwrap();
        assert_eq!(json!(decoded), wire);
    }
    for (id, fields) in [
        ("auth.user.copy", json!({"from_broker":"10.20.30.40"})),
        ("auth.user.copy", json!({"to_broker":"a:10911"})),
        ("auth.user.copy", json!({"from_broker":"a","to_broker":"a"})),
        ("auth.user.create", json!({"username":"../private"})),
        ("auth.acl.update", json!({"subject":"User:host:10911"})),
        ("auth.acl.create", json!({"resources":"Topic:t,Group:../file"})),
        ("namesrv.kv.update", json!({"key":"C:\\private"})),
        ("topic.order_conf", json!({"order_conf":"127.0.0.1:4"})),
        ("static_topic.update", json!({"broker_names":"a,b:10911"})),
        (
            "controller.metadata.clean",
            json!({"broker_controller_ids":"1;127.0.0.1"}),
        ),
        ("consumer.set_consume_mode", json!({"mode":"0"})),
        ("broker.commit_log_read_ahead", json!({"mode":"pop"})),
        ("broker.commit_log_read_ahead", json!({"mode":"0","disable":true})),
        ("broker.commit_log_read_ahead", json!({"disable":true,"enable":true})),
        ("broker.commit_log_read_ahead", json!({"read_ahead_size":"0"})),
        (
            "broker.commit_log_read_ahead",
            json!({"read_ahead_size":"1","show_only":true}),
        ),
        ("controller.metadata.clean", json!({"broker_controller_ids":"1,2"})),
        ("topic.order_conf", json!({"order_conf":"a:1,b:1"})),
        (
            "export.metadata_rocksdb_rpc",
            json!({"config_types":"topics,consumerOffsets"}),
        ),
        ("broker.switch_timer_engine", json!({"engine_type":"other"})),
        ("producer.check_message_send_rt", json!({"amount":1})),
        ("producer.send_message_status", json!({"count":65})),
        ("producer.send_message_status", json!({"message_size":4097})),
        ("message.consume", json!({"max_events":129})),
        ("message.consume", json!({"begin_timestamp":2,"end_timestamp":1})),
        ("cluster.send_message_rt", json!({"size":4097})),
        ("export.metrics", json!({"timeout_millis":60001})),
        ("static_topic.update", json!({"queue_num":129})),
    ] {
        assert!(serde_json::from_value::<Request>(draft(id, fields)).is_err(), "{id}");
    }
}

#[test]
fn an_auth_receipt_names_a_local_field_and_never_contains_its_value() {
    let pending = proposed(json!(["password"]));
    let decoded: Reply = decode(&encode(&pending).unwrap()).unwrap();
    assert_eq!(json!(decoded), pending);
    let final_params = ProposalParams::from_fields(
        ProposalCommand::AuthUserCreate,
        [("broker_name".into(), "a".into()), ("username".into(), "alice".into())],
    )
    .unwrap();
    let receipt = ProposalReceipt::executed(
        final_params,
        true,
        vec![ProposalTargetResult {
            broker_name: "a".into(),
            result: ProposalOutcome::Applied,
        }],
        None,
        vec!["password".into()],
    );
    let value = json!(receipt);
    assert_eq!(value["proposal_command"], "auth.user.create");
    assert_eq!(value["user_fields"], json!(["password"]));
    assert_eq!(value["final_params"], json!({"broker_name":"a","username":"alice"}));
    let wire = executed("auth.user.create", value["final_params"].clone(), json!(["password"]));
    let decoded: Reply = decode(&encode(&wire).unwrap()).unwrap();
    assert_eq!(json!(decoded), wire);
    for fields in [
        json!(["password", "password"]),
        json!(["alice-secret"]),
        json!(["password", "file"]),
    ] {
        assert!(serde_json::from_value::<Reply>(proposed(fields)).is_err());
    }
    for bad in [
        executed("auth.user.create", json!({"password":"secret"}), json!([])),
        executed("auth.user.create", json!({"broker_name":"a:10911"}), json!([])),
        executed("auth.user.create", json!({"username":"alice"}), json!(["file"])),
        executed("auth.user.create", json!({"topic":"WrongCommand"}), json!([])),
        executed("export.metadata_rocksdb", json!({"path":"private"}), json!([])),
        executed("broker.config.update_apply", json!({"entries":"secret"}), json!([])),
        executed("producer.send_message", json!({"body":"private"}), json!([])),
    ] {
        assert!(serde_json::from_value::<Reply>(bad).is_err());
    }
    assert!(encode(&ProposalReceipt::proposed(vec!["/local/file".into()])).is_err());
}

#[test]
fn partial_is_valid_for_mixed_batch_results_but_not_for_a_single_topic() {
    let mut wire = executed(
        "offset.reset_by_time",
        json!({"topic":"t","group":"g","timestamp":1}),
        json!([]),
    );
    wire["result"]["status"] = json!("partial");
    wire["result"]["targets"][0]["result"] = json!("partial");
    let decoded: Reply = decode(&encode(&wire).unwrap()).unwrap();
    assert_eq!(json!(decoded), wire);
    wire["result"]["proposal_command"] = json!("consumer.update_subscription_group_list");
    wire["result"]["final_params"] = json!({"group_names":"g1,g2","cluster_name":"east"});
    assert!(serde_json::from_value::<Reply>(wire.clone()).is_ok());
    wire["result"]["proposal_command"] = json!("topic.update");
    wire["result"]["final_params"] = json!({"topic":"t","target_type":"cluster","target":"east"});
    wire["result"].as_object_mut().unwrap().remove("user_fields");
    assert!(serde_json::from_value::<Reply>(wire).is_err());
}

#[test]
fn complete_batches_and_all_master_outcomes_fit_one_ipc_frame() {
    let list = (0..64).map(|n| format!("broker{n:056}")).collect::<Vec<_>>().join(",");
    let params = json!({"topic":"t","cluster_names":list,"broker_names":list,"queue_num":128});
    let mut receipt = executed("static_topic.update", params, json!([]));
    receipt["result"]["targets"] = json!((0..64)
        .map(|i| { json!({"broker_name": format!("b{i:0127}"), "result":"unchanged"}) })
        .collect::<Vec<_>>());
    let bytes = encode(&receipt).unwrap();
    assert!(bytes.len() < rocketmq_tui_protocol::limits::MAX_FRAME_BYTES / 2);
    let decoded: Reply = decode(&bytes).unwrap();
    assert_eq!(json!(decoded), receipt);
    let mut targets = receipt["result"]["targets"].as_array().unwrap().clone();
    targets.push(json!({"broker_name":"nameserver","result":"applied"}));
    let mut delete = executed("topic.delete", json!({"topic":"t","cluster_name":"east"}), json!([]));
    delete["result"]["targets"] = json!(targets);
    assert!(decode::<Reply>(&encode(&delete).unwrap()).is_ok());
    let mut export = executed("export.configs", json!({"cluster_name":"east"}), json!(["output_path"]));
    export["result"]["targets"] = json!(targets);
    assert!(serde_json::from_value::<Reply>(export.clone()).is_err());
    export["result"]["targets"][64]["broker_name"] = json!("local");
    assert!(decode::<Reply>(&encode(&export).unwrap()).is_ok());
    assert!(serde_json::from_value::<Reply>(json!({"name":"tui_get_result","result":{
        "execution_id":"e_1","status":"succeeded","seq":1,"result_seq":1,"rendered_seq":1,
        "executed_by":"user","params_changed":false,"final_params":{"topic":"t","target_type":"cluster","target":"east"},
        "targets":targets
    }})).is_err());
    let commands = ProposalCommand::ALL
        .iter()
        .map(|command| {
            json!({
                "command":command.as_str(),"purpose":"x".repeat(128),
                "tool":"tui_propose_change","needs_approval":true
            })
        })
        .chain((0..10).map(|n| {
            json!({
                "command":format!("query.id{n}"),"purpose":"x".repeat(128),
                "tool":"tui_execute","needs_approval":false
            })
        }))
        .collect::<Vec<_>>();
    let list = json!({"name":"tui_list_commands","result":{"commands":commands}});
    let decoded: Reply = decode(&encode(&list).unwrap()).unwrap();
    assert_eq!(json!(decoded), list);
}
