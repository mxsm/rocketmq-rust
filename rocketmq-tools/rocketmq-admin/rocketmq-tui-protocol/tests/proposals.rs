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

use rocketmq_tui_protocol::frame::{decode, decode_payload, encode};
use rocketmq_tui_protocol::{
    ErrorCode, ExecutionStatus, ProposalCommand, ProposalMessageType, ProposalOutcome, ProposalReceipt, ProposalTarget,
    ProposalTargetResult, Reply, Request, Tool, TopicProposalParams,
};
use serde_json::{json, Value};

fn draft(params: Value) -> Value {
    json!({"name":"tui_propose_change","arguments":{
        "session_id":"s_00112233445566778899aabbccddeeff","request_key":"c-1",
        "command":"topic.update","params":params,"reason":"Review order capacity"
    }})
}

fn params() -> Value {
    json!({"topic":"Orders","target_type":"broker","target":"broker-a","write_queue_nums":12})
}

#[test]
fn drafts_are_distinct_from_executions_and_missing_fields_stay_missing() {
    let wire = draft(params());
    let request: Request = decode(&encode(&wire).unwrap()).unwrap();
    assert_eq!(json!(request), wire);
    let debug = format!("{request:?}");
    for private in ["capacity", "Orders", "broker-a", "c-1"] {
        assert!(!debug.contains(private));
    }
    let Request::TuiProposeChange(change) = request else {
        panic!("expected a proposal")
    };
    assert_eq!(change.command, ProposalCommand::TopicUpdate);
    let topic = change.params.topic_params().unwrap();
    assert_eq!(topic.target_type, Some(ProposalTarget::Broker));
    assert_eq!(topic.write_queue_nums, Some(12));
    assert_eq!(topic.read_queue_nums, None);
    assert_eq!(topic.order, None);
    assert!(topic.user_fields().is_empty());
    let mut partial = TopicProposalParams::default();
    assert_eq!(partial.user_fields(), ["topic", "target_type", "target"]);
    partial.perm = Some(0);
    assert_eq!(partial.validate(), Err(ErrorCode::InvalidArgument));
    for target in [ProposalTarget::Cluster, ProposalTarget::Broker] {
        assert_eq!(target.as_str().parse(), Ok(target));
    }
    for kind in [
        ProposalMessageType::Normal,
        ProposalMessageType::Delay,
        ProposalMessageType::Fifo,
        ProposalMessageType::Transaction,
        ProposalMessageType::Unspecified,
    ] {
        assert_eq!(kind.as_str().parse(), Ok(kind));
        let mut fields = params();
        fields["message_type"] = json!(kind);
        assert!(decode::<Request>(&encode(&draft(fields)).unwrap()).is_ok());
    }
    let mut execute = wire;
    execute["name"] = json!("tui_execute");
    assert!(decode::<Request>(&encode(&execute).unwrap()).is_err());
}

#[test]
fn only_the_closed_topic_draft_can_cross_the_boundary() {
    let schema = json!(Tool::TuiProposeChange.input_schema());
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["required"].as_array().unwrap().len(), 5);
    let detail = json!(TopicProposalParams::schema());
    for fields in [&schema["$defs"]["TopicProposalParams"], &detail] {
        assert_eq!(fields["additionalProperties"], false);
        assert_eq!(fields["properties"].as_object().unwrap().len(), 8);
        assert_eq!(fields["properties"]["read_queue_nums"]["minimum"], 1);
        assert_eq!(fields["properties"]["write_queue_nums"]["maximum"], 128);
        assert_eq!(fields["properties"]["perm"]["minimum"], 2);
        assert_eq!(fields["properties"]["perm"]["maximum"], 7);
        assert!(fields.get("required").is_none());
    }
    for key in [
        "password",
        "path",
        "unit",
        "has_unit_sub",
        "broker_addr",
        "confirm",
        "execute",
    ] {
        assert!(detail["properties"].get(key).is_none());
        let mut fields = params();
        fields[key] = json!("private");
        assert!(decode::<Request>(&encode(&draft(fields)).unwrap()).is_err());
    }
    for invalid in [
        json!([]),
        json!(null),
        json!({"topic":"a b"}),
        json!({"topic":"T".repeat(128)}),
        json!({"topic":null}),
        json!({"target":"../other"}),
        json!({"target":"10.1.1.1"}),
        json!({"target":"broker-a:10911"}),
        json!({"target_type":0}),
        json!({"target_type":{"cluster":null}}),
        json!({"read_queue_nums":0}),
        json!({"write_queue_nums":129}),
        json!({"perm":1}),
        json!({"perm":8}),
        json!({"order":null}),
        json!({"order":1}),
        json!({"message_type":0}),
        json!({"message_type":"fifo "}),
    ] {
        let wire = draft(invalid);
        assert!(serde_json::from_value::<Request>(wire.clone()).is_err(), "{wire}");
        assert!(decode::<Request>(&encode(&wire).unwrap()).is_err());
    }
    for (key, invalid) in [
        ("command", json!("topic.delete")),
        ("command", json!(0)),
        ("command", json!({"topic.update":null})),
        ("reason", json!("  ")),
        ("reason", json!("a\u{1b}[2J")),
        ("reason", json!("a\u{202e}abc")),
        ("reason", json!("a".repeat(513))),
        ("wait_ms", json!(0)),
        ("confirmed", json!(true)),
    ] {
        let mut wire = draft(params());
        wire["arguments"][key] = invalid;
        assert!(serde_json::from_value::<Request>(wire).is_err());
    }
    let duplicate = draft(params())
        .to_string()
        .replace(r#""topic":"Orders""#, r#""topic":"Orders","topic":"Other""#);
    assert!(decode_payload::<Request>(duplicate.as_bytes()).is_err());
}

#[test]
fn proposal_receipts_are_flat_typed_and_exclude_local_data() {
    let proposed = json!({"name":"tui_propose_change","result":{
        "execution_id":"e_5","status":"proposed","seq":1,"result_seq":0,"rendered_seq":0,
        "user_fields":["topic"]
    }});
    let Reply::TuiProposeChange(mut receipt) = decode(&encode(&proposed).unwrap()).unwrap() else {
        panic!("expected a proposal")
    };
    assert_eq!(receipt.proposal, Some(ProposalReceipt::proposed(vec!["topic".into()])));
    assert_eq!(json!(receipt), proposed["result"]);
    receipt.status = ExecutionStatus::Unknown;
    receipt.seq = 3;
    receipt.proposal = Some(ProposalReceipt::executed(
        rocketmq_tui_protocol::ProposalParams::try_from(
            serde_json::from_value::<TopicProposalParams>(params()).unwrap(),
        )
        .unwrap(),
        true,
        vec![ProposalTargetResult {
            broker_name: "broker-a".into(),
            result: ProposalOutcome::Applied,
        }],
        Some(ProposalOutcome::Unknown),
        vec![],
    ));
    let result = Reply::TuiGetResult(receipt);
    assert_eq!(decode::<Reply>(&encode(&result).unwrap()).unwrap(), result);
    let value = json!(result)["result"].clone();
    assert_eq!(value["executed_by"], "user");
    assert_eq!(value["params_changed"], true);
    assert_eq!(value["final_params"], params());
    assert_eq!(value["targets"], json!([{"broker_name":"broker-a","result":"applied"}]));
    assert_eq!(value["nameserver_order"], "unknown");
    let schema = json!(Tool::TuiGetResult.output_schema());
    assert_eq!(schema["additionalProperties"], false);
    for key in [
        "user_fields",
        "executed_by",
        "params_changed",
        "final_params",
        "targets",
        "nameserver_order",
    ] {
        assert!(schema["properties"].get(key).is_some(), "{key}");
    }
    for key in ["proposal", "reason", "user_fields", "summary"] {
        assert!(value.get(key).is_none());
    }
    for (key, bad) in [
        ("note", json!("private")),
        ("user_fields", json!(["topic"])),
        ("executed_by", json!("agent")),
        ("final_params", json!({"password":"private"})),
        ("targets", json!([["broker-a", "failed"]])),
        ("targets", json!([{"broker_name":"other:10911","result":"applied"}])),
        (
            "targets",
            json!([{"broker_name":"broker-a","result":"applied","address":"private"}]),
        ),
        ("nameserver_order", json!(0)),
        ("params_changed", json!(null)),
    ] {
        let mut invalid = json!(result);
        invalid["result"][key] = bad;
        assert!(decode::<Reply>(&encode(&invalid).unwrap()).is_err(), "{key}");
    }
    let mut extra = proposed;
    extra["result"]["user_fields"] = json!(["private"]);
    assert!(decode::<Reply>(&encode(&extra).unwrap()).is_err());
}
