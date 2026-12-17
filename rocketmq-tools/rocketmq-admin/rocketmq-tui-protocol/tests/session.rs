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

// Exercise the public wire boundary, including the adapter's original JSON bytes.
use rocketmq_tui_protocol::frame::{decode, decode_payload, encode, FrameError};
use rocketmq_tui_protocol::limits::{DEFAULT_WAIT_MS, MAX_WAIT_MS};
use rocketmq_tui_protocol::{
    ClusterListParams, ErrorCode, Execute, ExecutionStatus, GetResult, Hello, MonitoringParams, Reply, Request,
    RequestKey, SessionId, SetView, Tool, TopicParams, View, ViewMode, WaitMs, PROTOCOL_VERSION,
};
use serde_json::{json, Value};

const SESSION: &str = "s_00112233445566778899aabbccddeeff";

fn request(name: &str, arguments: &Value) -> Result<Request, FrameError> {
    let value = json!({"name":name,"arguments":arguments});
    let parsed = decode::<Request>(&encode(&value)?)?;
    assert_eq!(decode::<Request>(&encode(&parsed)?)?, parsed);
    Ok(parsed)
}

fn execute() -> Value {
    json!({"session_id":SESSION,"request_key":"q_01-x","command":"cluster.list","params":{}})
}

fn query(args: &Value) -> Execute {
    let Request::TuiExecute(call) = request("tui_execute", args).unwrap() else {
        panic!("wrong tool")
    };
    call
}

#[test]
fn handshake_is_bound_to_version_and_instance() {
    let id = SessionId::from_bytes(0x00112233445566778899aabbccddeeff_u128.to_be_bytes());
    assert_eq!(id.as_str(), SESSION);
    let mut hello = decode::<Hello>(&encode(&Hello::new(id.clone())).unwrap()).unwrap();
    assert_eq!(hello.protocol_version, 3);
    assert_eq!(hello.verify(&id), Ok(()));
    assert_eq!(
        hello.verify(&SessionId::from_bytes([9; 16])),
        Err(ErrorCode::SessionGone)
    );
    for incompatible in [1, 2, PROTOCOL_VERSION + 1] {
        hello.protocol_version = incompatible;
        assert_eq!(hello.verify(&id), Err(ErrorCode::VersionMismatch));
    }
    for bad in [
        "",
        "s_7f42",
        "demo",
        "../instance",
        "s_00112233445566778899aabbccddeefg",
    ] {
        assert!(request("tui_connect", &json!({"session_id":bad})).is_err());
    }
}

#[test]
fn eight_typed_calls_reject_unknown_fields_and_positional_arguments() {
    for (name, args) in [
        ("tui_list_sessions", json!({})),
        ("tui_connect", json!({"session_id":SESSION})),
        (
            "tui_list_commands",
            json!({"session_id":SESSION,"command":"cluster.list"}),
        ),
        ("tui_execute", execute()),
        (
            "tui_propose_change",
            json!({"session_id":SESSION,"request_key":"c","command":"topic.update","params":{},"reason":"User review"}),
        ),
        ("tui_get_result", json!({"session_id":SESSION,"execution_id":"e_42"})),
        ("tui_cancel", json!({"session_id":SESSION,"execution_id":"e_42"})),
        (
            "tui_set_view",
            json!({"session_id":SESSION,"execution_id":"e_42","view":"chart"}),
        ),
    ] {
        let tool: Tool = serde_json::from_value(json!(name)).unwrap();
        let call = request(name, &args).unwrap();
        assert_eq!(serde_json::to_value(call).unwrap()["name"], name);
        assert_eq!(tool.input_schema().get("type"), Some(&json!("object")));
        assert_eq!(tool.output_schema().get("type"), Some(&json!("object")));
        let mut invalid = args;
        invalid["extra"] = json!(true);
        assert!(request(name, &invalid).is_err(), "{name}");
        assert!(request(name, &json!([])).is_err(), "{name}");
    }
    assert!(request("tui_set_view", &json!({})).is_err());
    assert!(request("tui_propose_change", &json!({})).is_err());
    assert!(request("tui_connect", &json!([SESSION, 0])).is_err());
    assert!(request("tui_list_commands", &json!({"session_id":SESSION,"command":null})).is_err());
    assert!(decode_payload::<Request>(br#"{"name":"tui_list_sessions","arguments":{},"extra":1}"#).is_err());
    assert!(decode_payload::<Request>(br#"{"name":"tui_list_sessions","arguments":{},"name":"tui_connect"}"#).is_err());
}

#[test]
fn set_view_requires_an_execution_and_a_generic_view_mode() {
    let mut args = json!({"session_id":SESSION,"execution_id":"e_42"});
    assert!(request("tui_set_view", &args).is_err());
    for (name, mode) in [("chart", ViewMode::Chart), ("table", ViewMode::Table)] {
        args["view"] = json!(name);
        let expected = Request::TuiSetView(SetView {
            session_id: SESSION.to_owned().try_into().unwrap(),
            execution_id: "e_42".to_owned().try_into().unwrap(),
            view: mode,
        });
        assert_eq!(request("tui_set_view", &args).unwrap(), expected);
        assert_eq!(json!(expected)["arguments"], args);
    }
    for bad in [
        json!("broker_map"),
        json!("queue_lag"),
        json!("lag_history"),
        json!("Chart"),
        json!(" chart "),
        json!(0),
        json!(null),
        json!({"chart":null}),
    ] {
        args["view"] = bad;
        assert!(request("tui_set_view", &args).is_err());
        assert!(serde_json::from_value::<Request>(json!({"name":"tui_set_view","arguments":args})).is_err());
    }
    for invalid in [
        json!({"session_id":SESSION,"request_key":"q","view":"chart"}),
        json!({"session_id":SESSION,"execution_id":"e_42","view":"table","wait_ms":0}),
        json!({"session_id":SESSION,"execution_id":"e_42","view":"chart","after_seq":1}),
        json!([SESSION, "e_42", "chart"]),
    ] {
        assert!(request("tui_set_view", &invalid).is_err());
    }
    let input = json!(Tool::TuiSetView.input_schema());
    assert_eq!(input["additionalProperties"], false);
    assert_eq!(input["$defs"]["ViewMode"]["enum"], json!(["chart", "table"]));
    let required = input["required"].as_array().unwrap();
    assert_eq!(required.len(), 3);
    for name in ["session_id", "execution_id", "view"] {
        assert!(required.contains(&json!(name)));
    }
}

#[test]
fn set_view_success_reports_a_concrete_view_even_on_table_fallback() {
    let schema = json!(Tool::TuiSetView.output_schema());
    assert!(schema["required"].as_array().unwrap().contains(&json!("view")));
    let mut receipt = json!({"name":"tui_set_view","result":{
        "execution_id":"e_42", "status":"succeeded", "seq":3, "result_seq":1, "rendered_seq":1
    }});
    for view in [View::BrokerMap, View::QueueLag, View::LagHistory, View::Table] {
        receipt["result"]["view"] = json!(view);
        let Reply::TuiSetView(result) = decode::<Reply>(&encode(&receipt).unwrap()).unwrap() else {
            panic!("wrong tool")
        };
        assert!(result.is_rendered());
        assert_eq!(result.view, Some(view));
    }
    receipt["result"]["view"] = json!("chart");
    assert!(decode::<Reply>(&encode(&receipt).unwrap()).is_err());
}

#[test]
fn result_lookup_is_exclusive_and_does_not_require_a_receipt() {
    let mut args = json!({"session_id":SESSION,"after_seq":5,"wait_ms":0});
    assert!(request("tui_get_result", &args).is_err());
    args["request_key"] = json!("q-001");
    assert!(matches!(
        request("tui_get_result", &args).unwrap(),
        Request::TuiGetResult(GetResult::ByRequest { after_seq: Some(5), .. })
    ));
    args["execution_id"] = json!("e_42");
    assert!(request("tui_get_result", &args).is_err());
    args.as_object_mut().unwrap().remove("request_key");
    assert!(matches!(
        request("tui_get_result", &args).unwrap(),
        Request::TuiGetResult(GetResult::ByExecution { .. })
    ));
    for bad in [json!(-1), json!("5"), json!(null), json!(true)] {
        args["after_seq"] = bad;
        assert!(request("tui_get_result", &args).is_err());
    }
}

#[test]
fn normalized_retry_ignores_only_wait_and_never_logs_the_key() {
    let mut args = execute();
    args["params"] = json!({"cluster_name":" East "});
    let original = query(&args);
    assert_eq!(original.wait_ms().get(), DEFAULT_WAIT_MS);
    assert!(!format!("{original:?}").contains("q_01-x"));
    args["params"]["cluster_name"] = json!("East");
    for wait in [0, MAX_WAIT_MS] {
        args["wait_ms"] = json!(wait);
        assert!(original.same_request(&query(&args)));
    }
    for (key, changed) in [
        ("params", json!({"cluster_name":"east"})),
        ("request_key", json!("q-002")),
        ("session_id", json!(SessionId::from_bytes([1; 16]))),
    ] {
        let mut other = args.clone();
        other[key] = changed;
        assert!(!original.same_request(&query(&other)));
    }
    for bad in [
        json!(-1),
        json!(20001),
        json!(3.5),
        json!("0"),
        json!(null),
        json!(false),
    ] {
        args["wait_ms"] = bad;
        assert!(request("tui_execute", &args).is_err());
    }
    assert!(WaitMs::try_from(MAX_WAIT_MS + 1).is_err());
    assert!(RequestKey::try_from("x".repeat(64)).is_ok());
    for bad in ["", " ", "x.y", "中文", "a/b", "line\n", &"x".repeat(65)] {
        assert!(RequestKey::try_from(bad.to_owned()).is_err());
    }
}

#[test]
fn cluster_list_accepts_only_basic_mode_and_bounds_names_in_bytes() {
    let mut args = execute();
    let Execute::ClusterList { params, .. } = query(&args) else {
        panic!("wrong command")
    };
    assert_eq!(params, ClusterListParams::default());
    args["params"] = json!({"cluster_name":"集".repeat(42)});
    assert!(request("tui_execute", &args).is_ok());
    for bad in [
        json!({"cluster_name":"集".repeat(43)}),
        json!({"cluster_name":"  "}),
        json!({"cluster_name":"East*"}),
        json!({"cluster_name":"East?"}),
        json!({"cluster_name":"\nEast"}),
        json!({"cluster_name":null}),
        json!({"cluster_name":7}),
        json!({"more_stats":false}),
        json!({"namesrv_addr":"local"}),
        json!([]),
        json!(["East"]),
        json!(null),
    ] {
        args["params"] = bad;
        assert!(request("tui_execute", &args).is_err());
    }
    args["params"] = json!({});
    for bad in [
        "topic.delete",
        "cluster.send_message_rt",
        "cluster.list --help",
        "unknown",
    ] {
        args["command"] = json!(bad);
        assert!(request("tui_execute", &args).is_err());
    }
}

#[test]
fn topic_reads_share_a_closed_schema_and_keep_distinct_request_identities() {
    let input = json!(Tool::TuiExecute.input_schema());
    let detail = json!(TopicParams::schema());
    for schema in [&detail, &input["$defs"]["TopicParams"]] {
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["required"], json!(["topic"]));
        assert_eq!(schema["properties"].as_object().unwrap().len(), 1);
        let name = &schema["properties"]["topic"];
        assert_eq!(name["type"], "string");
        assert!(name["pattern"].as_str().unwrap().contains("{1,127}"));
    }

    let name = "private%Orders|A_0-v2";
    let mut args = execute();
    for (command, other) in [("topic.route", "topic.cluster"), ("topic.cluster", "topic.route")] {
        args["command"] = json!(command);
        args["params"] = json!({"topic":format!("  {name}  ")});
        args["wait_ms"] = json!(0);
        let original = query(&args);
        let (Execute::TopicRoute { params, .. } | Execute::TopicCluster { params, .. }) = &original else {
            panic!("expected a topic query")
        };
        assert_eq!(json!(original)["command"], command);
        assert_eq!(params.topic(), name);
        assert_eq!(params, &TopicParams::try_new(name).unwrap());
        assert!(!format!("{original:?}").contains("private"));
        args["params"] = json!({"topic":name});
        args["wait_ms"] = json!(MAX_WAIT_MS);
        assert!(original.same_request(&query(&args)));
        args["command"] = json!(other);
        assert!(!original.same_request(&query(&args)));
        args["command"] = json!(command);
        args["params"] = json!({"topic":name.to_ascii_lowercase()});
        assert!(!original.same_request(&query(&args)));
    }
}

#[test]
fn topic_reads_reject_non_exact_names_and_target_overrides() {
    let mut args = execute();
    for command in ["topic.route", "topic.cluster"] {
        args["command"] = json!(command);
        for valid in ["A", "%RETRY%orders", &"t".repeat(127)] {
            args["params"] = json!({"topic":valid});
            assert!(request("tui_execute", &args).is_ok());
        }
        for invalid in [
            "",
            "  ",
            "a b",
            "a.b",
            "a/b",
            "a*",
            "a?",
            "a,b",
            "主题",
            "\torders",
            "orders\n",
            "a\u{7f}",
            &"t".repeat(128),
        ] {
            assert_eq!(TopicParams::try_new(invalid), Err(ErrorCode::InvalidArgument));
            args["params"] = json!({"topic":invalid});
            assert_eq!(request("tui_execute", &args), Err(FrameError::InvalidMessage));
        }
        for bad in [
            json!({}),
            json!(null),
            json!(["private"]),
            json!({"topic":false}),
            json!({"topic":null}),
            json!({"topic":["private"]}),
            json!({"topic_name":"private"}),
            json!({"topic":"private","cluster":"other"}),
            json!({"topic":"private","broker_addr":"other"}),
            json!({"topic":"private","namesrv_addr":"other"}),
        ] {
            assert!(serde_json::from_value::<TopicParams>(bad.clone()).is_err());
            args["params"] = bad;
            assert_eq!(request("tui_execute", &args), Err(FrameError::InvalidMessage));
        }
    }
}

#[test]
fn progress_normalizes_one_group_and_rejects_ambiguous_or_unbounded_inputs() {
    let mut args = execute();
    args["command"] = json!("consumer.progress");
    args["params"] = json!({"consumer_group":" orders ", "topic_name":" events "});
    let original = query(&args);
    assert!(!format!("{original:?}").contains("orders"));
    args["params"] = json!({"consumer_group":"orders","topic_name":"events"});
    args["wait_ms"] = json!(0);
    assert!(original.same_request(&query(&args)));
    assert!(!original.same_request(&query(&execute())));
    for valid in [
        json!({"consumer_group":"orders"}),
        json!({"consumer_group":"other","topic_name":"events"}),
        json!({"consumer_group":"orders","topic_name":"other"}),
        json!({"consumer_group":"a".repeat(128),"topic_name":"b".repeat(128)}),
    ] {
        args["params"] = valid;
        assert!(!original.same_request(&query(&args)));
    }
    for invalid in [
        json!({}),
        json!([]),
        json!({"topic_name":"events"}),
        json!({"consumer_group":"orders","show_client_ip":false}),
        json!({"consumer_group":"orders","cluster":"east"}),
        json!({"consumer_group":"orders","broker_addr":"somewhere"}),
    ] {
        args["params"] = invalid;
        assert!(request("tui_execute", &args).is_err());
    }
    for field in ["consumer_group", "topic_name"] {
        for invalid in [
            json!("  "),
            json!("\torders"),
            json!("a*"),
            json!("a?"),
            json!("组".repeat(43)),
            json!(null),
            json!(42),
        ] {
            args["params"] = json!({"consumer_group":"orders", "topic_name":"events"});
            args["params"][field] = invalid;
            assert!(request("tui_execute", &args).is_err());
        }
    }
}

#[test]
fn monitoring_defaults_and_retries_preserve_the_exact_approved_parameters() {
    let mut args = execute();
    args["command"] = json!("consumer.start_monitoring");
    let original = query(&args);
    let Execute::ConsumerStartMonitoring { params, .. } = &original else {
        panic!("wrong command")
    };
    assert_eq!(*params, MonitoringParams::default());
    assert_eq!(params.round_count(), 3);
    assert_eq!(params.round_interval_millis(), 5000);
    assert_eq!(params.max_events(), 128);
    args["params"] = json!({"round_count":3, "round_interval_millis":5000, "max_events":128});
    args["wait_ms"] = json!(0);
    assert!(original.same_request(&query(&args)));
    assert!(!original.same_request(&query(&execute())));
    for changed in [
        json!({"round_count":1}),
        json!({"round_interval_millis":60000}),
        json!({"max_events":1}),
        json!({"round_count":10, "round_interval_millis":13333, "max_events":256}),
        json!({"round_count":4, "round_interval_millis":40000}),
        json!({"round_count":10, "round_interval_millis":1000}),
    ] {
        args["params"] = changed;
        assert!(!original.same_request(&query(&args)));
    }
}

#[test]
fn monitoring_rejects_unknown_fields_and_waits_over_the_execution_budget() {
    let mut args = execute();
    args["command"] = json!("consumer.start_monitoring");
    for invalid in [
        json!(null),
        json!([3, 5000, 128]),
        json!({"round_count":0}),
        json!({"round_count":11}),
        json!({"round_count":null}),
        json!({"round_interval_millis":999}),
        json!({"round_interval_millis":60001}),
        json!({"round_interval_millis":"5000"}),
        json!({"round_count":4,"round_interval_millis":40001}),
        json!({"round_count":10,"round_interval_millis":13334}),
        json!({"max_events":0}),
        json!({"max_events":257}),
        json!({"max_events":1.5}),
        json!({"consumer_group":"private"}),
        json!({"include_running_info":true}),
        json!({"approved":true}),
    ] {
        args["params"] = invalid;
        assert!(request("tui_execute", &args).is_err(), "{args}");
    }
    assert_eq!(
        MonitoringParams::try_new(u32::MAX, u64::MAX, usize::MAX),
        Err(ErrorCode::InvalidArgument)
    );
}

#[test]
fn monitoring_schema_advertises_defaults_ranges_and_combined_wait_limit() {
    let detail = json!(MonitoringParams::schema());
    let tool = json!(Tool::TuiExecute.input_schema());
    for schema in [&detail, &tool["$defs"]["MonitoringParams"]] {
        assert_eq!(schema["additionalProperties"], false);
        for (field, default, min, max) in [
            ("round_count", 3, 1, 10),
            ("round_interval_millis", 5000, 1000, 60000),
            ("max_events", 128, 1, 256),
        ] {
            let property = &schema["properties"][field];
            assert_eq!(property["default"], default);
            assert_eq!(property["minimum"], min);
            assert_eq!(property["maximum"], max);
        }
        let limits = schema["allOf"].as_array().unwrap();
        assert_eq!(limits.len(), 7);
        for (rounds, limit) in (4..=10).zip(limits) {
            assert_eq!(limit["if"]["required"], json!(["round_count"]));
            assert_eq!(limit["if"]["properties"]["round_count"]["const"], rounds);
            assert_eq!(
                limit["then"]["properties"]["round_interval_millis"]["maximum"],
                120000 / (rounds - 1)
            );
        }
    }
}

#[test]
fn monitoring_summary_accepts_only_progress_counts_and_the_truncation_flag() {
    let mut reply = json!({"name":"tui_get_result","result":{
        "execution_id":"e_8","status":"running","seq":5,"result_seq":2,"rendered_seq":2,"view":"lag_history",
        "summary":{"rounds_completed":2,"error_count":1,"truncated":true}
    }});
    let roundtrip = |value: &Value| decode::<Reply>(&encode(value).unwrap());
    assert_eq!(json!(roundtrip(&reply).unwrap()), reply);
    reply["result"]["summary"]["consumer_groups"] = json!(["private"]);
    assert!(roundtrip(&reply).is_err());
}

#[test]
fn progress_output_schema_requires_the_aggregate_keys_and_accepts_explicit_null() {
    for tool in [Tool::TuiExecute, Tool::TuiGetResult, Tool::TuiCancel, Tool::TuiSetView] {
        let schema = json!(tool.output_schema());
        let summary = &schema["$defs"]["ConsumerProgressSummary"];
        for key in ["diff_total", "max_diff", "max_diff_queue"] {
            assert!(summary["required"].as_array().unwrap().contains(&json!(key)));
            let field = &summary["properties"][key];
            let nullable = field["type"]
                .as_array()
                .is_some_and(|types| types.contains(&json!("null")))
                || field["anyOf"]
                    .as_array()
                    .is_some_and(|variants| variants.iter().any(|v| v["type"] == "null"));
            assert!(nullable, "{key} schema must allow null, got {field}");
        }
    }
}

#[test]
fn queue_summary_is_an_exact_closed_object_even_for_null_samples() {
    let mut reply = json!({"name":"tui_execute","result":{
        "execution_id":"e_7","status":"succeeded","seq":3,"result_seq":1,"rendered_seq":1,"view":"queue_lag",
        "summary":{"queue_count":2,"no_rows":false,"diff_total":"18446744073709551614","max_diff":"9223372036854775807",
                   "max_diff_queue":{"topic":"Events","broker_name":"b","queue_id":0}}
    }});
    let roundtrip = |value: &Value| decode::<Reply>(&encode(value).unwrap());
    assert_eq!(json!(roundtrip(&reply).unwrap()), reply);
    for (field, value) in [
        ("diff_total", json!(42)),
        ("max_diff", json!("1.5")),
        ("max_diff_queue", json!(["Events", "b", 0])),
        (
            "max_diff_queue",
            json!({"topic":"Events","broker_name":"b","queue_id":0,"address":"blocked"}),
        ),
        ("client_ip", json!("blocked")),
    ] {
        let mut bad = reply.clone();
        bad["result"]["summary"][field] = value;
        assert!(roundtrip(&bad).is_err());
    }
    reply["result"]["summary"] =
        json!({"queue_count":0,"no_rows":true,"diff_total":null,"max_diff":null,"max_diff_queue":null});
    assert_eq!(json!(roundtrip(&reply).unwrap()), reply);
}

#[test]
fn lookup_success_is_independent_of_execution_success_and_drawing() {
    let mut reply = json!({"name":"tui_get_result","result":{
        "execution_id":"e_42","status":"succeeded","seq":2,"result_seq":1,"rendered_seq":0,
        "view":"broker_map","summary":{"brokers":3,"instances":3,"missing_stats":1}
    }});
    let lookup = |value: &Value| {
        let Reply::TuiGetResult(result) = decode::<Reply>(&encode(value).unwrap()).unwrap() else {
            panic!("expected a successful lookup")
        };
        result
    };
    let hidden = lookup(&reply);
    assert!(!hidden.is_rendered());
    reply["result"]["seq"] = json!(3);
    reply["result"]["rendered_seq"] = json!(1);
    let visible = lookup(&reply);
    assert!(visible.is_rendered() && visible.seq > hidden.seq);
    assert_eq!(visible.summary, hidden.summary);
    assert_eq!(visible.result_seq, hidden.result_seq);
    reply["result"]["summary"]["address"] = json!("blocked");
    assert!(decode::<Reply>(&encode(&reply).unwrap()).is_err());

    let failed = json!({"name":"tui_get_result","result":{
        "execution_id":"e_43","status":"failed","code":"RPC_FAILED","seq":2,"result_seq":0,"rendered_seq":0
    }});
    let result = lookup(&failed);
    assert_eq!(result.status, ExecutionStatus::Failed);
    assert_eq!(result.code, Some(ErrorCode::RpcFailed));
    assert!(!result.is_rendered());
    for code in [
        "NOT_FOUND",
        "RESULT_EXPIRED",
        "KEY_CONFLICT",
        "ADMISSION_UNKNOWN",
        "OUT_OF_SCOPE",
        "BACKPRESSURE",
    ] {
        let error = json!({"name":"error","result":{"code":code}});
        let Reply::Error(failure) = decode::<Reply>(&encode(&error).unwrap()).unwrap() else {
            panic!("expected tool error")
        };
        assert!(!failure.code.retry_within_wait());
    }
    assert!(ErrorCode::Busy.retry_within_wait() && ErrorCode::UserBusy.retry_within_wait());
    assert!(decode_payload::<Reply>(br#"{"name":"error","result":{"code":"UNKNOWN"}}"#).is_err());
}

#[test]
fn enum_tags_are_strings_regardless_of_wire_field_order() {
    for input in [
        r#"{"name":{"tui_list_sessions":null},"arguments":{}}"#.to_owned(),
        format!(
            r#"{{"name":"tui_execute","arguments":{{"command":0,"params":{{}},"session_id":"{SESSION}","request_key":"k"}}}}"#
        ),
        format!(
            r#"{{"arguments":{{"command":0,"params":{{}},"session_id":"{SESSION}","request_key":"k"}},"name":"tui_execute"}}"#
        ),
    ] {
        assert!(decode_payload::<Request>(input.as_bytes()).is_err());
    }
    assert!(decode_payload::<Reply>(br#"{"name":"error","result":{"code":{"RPC_FAILED":null}}}"#).is_err());
    assert!(decode_payload::<Reply>(br#"{"result":{"code":0},"name":"error"}"#).is_err());
}

#[test]
fn lists_require_named_objects_and_preserve_generated_schema_properties() {
    let positional = json!({"name":"tui_list_sessions","result":{"sessions":[["demo", SESSION, 1, true]]}});
    assert!(decode::<Reply>(&encode(&positional).unwrap()).is_err());
    let mut commands = json!({"name":"tui_list_commands","result":{"commands":[{
        "command":"cluster.list","purpose":"Topology","tool":"tui_execute","needs_approval":false,
        "params_schema":{"type":"object","properties":{"name":{"type":"string"}}}
    }]}});
    assert!(decode::<Reply>(&encode(&commands).unwrap()).is_ok());
    commands["result"]["commands"][0]["params_schema"] = json!(false);
    assert!(decode::<Reply>(&encode(&commands).unwrap()).is_err());
    commands["result"]["commands"][0] = json!(["cluster.list", "Topology", "tui_execute", false, {}]);
    assert!(decode::<Reply>(&encode(&commands).unwrap()).is_err());
}

#[test]
fn call_ids_correlate_errors_and_retries_independently_of_execution() {
    use rocketmq_tui_protocol::{Call, Failure, Response};
    let original = Call {
        call_id: 1,
        request: request("tui_execute", &execute()).unwrap(),
    };
    let retry = Call {
        call_id: 2,
        request: original.request.clone(),
    };
    for call in [retry, original] {
        let decoded: Call = decode(&encode(&call).unwrap()).unwrap();
        assert_eq!(decoded, call);
        let reply = Response {
            call_id: decoded.call_id,
            reply: Reply::Error(Failure {
                code: ErrorCode::Busy,
                retry_after_ms: Some(100),
            }),
        };
        assert_eq!(
            decode::<Response>(&encode(&reply).unwrap()).unwrap().call_id,
            call.call_id
        );
    }
}

#[test]
fn monitoring_budget_covers_the_longest_accepted_pauses_plus_the_scans() {
    use rocketmq_tui_protocol::limits::{MONITORING_SCAN_ALLOWANCE, MONITORING_TIMEOUT};
    use std::time::Duration;

    let budget = |rounds, interval| MonitoringParams::try_new(rounds, interval, 1).unwrap().run_budget();
    assert_eq!(budget(3, 5_000), MONITORING_TIMEOUT);
    assert_eq!(budget(1, 60_000), MONITORING_TIMEOUT);
    // Exactly 120 s of pauses is accepted, so the scans need room on top.
    assert_eq!(budget(3, 60_000), MONITORING_TIMEOUT + MONITORING_SCAN_ALLOWANCE);
    assert_eq!(
        budget(10, 13_333),
        Duration::from_millis(9 * 13_333) + MONITORING_SCAN_ALLOWANCE
    );
}
