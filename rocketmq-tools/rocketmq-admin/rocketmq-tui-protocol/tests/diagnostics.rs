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

use rocketmq_tui_protocol::frame::{decode, encode, FrameError};
use rocketmq_tui_protocol::{
    CommandId, DiagnoseLagParams, DoctorParams, ErrorCode, Execute, InspectMessageParams, MessageLookup,
    PlanOffsetParams, QuerySummary, Reply, Request, Tool, WatchLagParams,
};
use serde_json::{json, Value};

const SESSION: &str = "s_00112233445566778899aabbccddeeff";

fn execute(command: &str, params: Value, wait_ms: u16) -> Result<Execute, FrameError> {
    let call = json!({"name":"tui_execute","arguments":{
        "session_id":SESSION,"request_key":"check","command":command,"params":params,"wait_ms":wait_ms
    }});
    let decoded = decode::<Request>(&encode(&call)?)?;
    assert_eq!(decode::<Request>(&encode(&decoded)?)?, decoded);
    let Request::TuiExecute(command) = decoded else {
        panic!("expected a query")
    };
    Ok(command)
}

#[test]
fn doctor_is_the_only_single_word_id_and_uses_only_the_paired_target() {
    for invalid in [
        "Doctor",
        "doctor ",
        "doctor.",
        "watch",
        "unknown",
        "doctor --context east",
    ] {
        assert!(CommandId::try_from(invalid.to_owned()).is_err());
    }
    let request = json!({"name":"tui_list_commands","arguments":{"session_id":SESSION,"command":"doctor"}});
    assert_eq!(json!(decode::<Request>(&encode(&request).unwrap()).unwrap()), request);
    let call = execute("doctor", json!({}), 0).unwrap();
    assert!(matches!(&call, Execute::Doctor { .. }));
    assert!(call.same_request(&execute("doctor", json!({}), 10_000).unwrap()));
    assert!(!call.same_request(&execute("cluster.list", json!({}), 0).unwrap()));
    for bad in [
        json!({"context":"other"}),
        json!({"topic":"other"}),
        json!([]),
        Value::Null,
    ] {
        assert!(execute("doctor", bad, 0).is_err());
    }
}

#[test]
fn diagnostics_normalize_only_defaults_and_keep_targets_out_of_debug() {
    let target = json!({"group":"sample-group","topic":"billing%Orders"});
    let diagnosis = execute("diagnose.lag", target.clone(), 0).unwrap();
    let watch = execute("watch.lag", target.clone(), 0).unwrap();
    let Execute::DiagnoseLag { params, .. } = &diagnosis else {
        panic!("expected diagnosis")
    };
    assert_eq!(
        *params,
        DiagnoseLagParams::try_new("sample-group", "billing%Orders", 10).unwrap()
    );
    let Execute::WatchLag { params, .. } = &watch else {
        panic!("expected watch")
    };
    assert_eq!(
        *params,
        WatchLagParams::try_new("sample-group", "billing%Orders", 10, 6).unwrap()
    );
    assert!(!diagnosis.same_request(&watch));
    for (command, query) in [("diagnose.lag", diagnosis), ("watch.lag", watch)] {
        let debug = format!("{query:?}");
        assert!(!debug.contains("sample-group") && !debug.contains("billing%Orders"));
        let mut explicit = target.clone();
        explicit["interval_seconds"] = json!(10);
        if command == "watch.lag" {
            explicit["rounds"] = json!(6);
        }
        assert!(query.same_request(&execute(command, explicit, 20_000).unwrap()));
        for (field, value) in [
            ("group", json!("other")),
            ("topic", json!("other")),
            ("interval_seconds", json!(1)),
        ] {
            let mut changed = target.clone();
            changed[field] = value;
            assert!(!query.same_request(&execute(command, changed, 0).unwrap()));
        }
    }
}

#[test]
fn lag_reads_allow_one_group_and_one_business_topic_without_overrides() {
    for command in ["diagnose.lag", "watch.lag"] {
        let boundary = json!({"group":"a".repeat(127), "topic":"b".repeat(127), "interval_seconds":60});
        assert!(execute(command, boundary, 0).is_ok());
        for invalid in [
            json!({}),
            json!(["g", "t", 1]),
            json!({"topic":"t"}),
            json!({"group":"g"}),
            json!({"group":"g","topic":"%RETRY%g"}),
            json!({"group":"g","topic":"%DLQ%g"}),
        ] {
            assert!(execute(command, invalid, 0).is_err());
        }
        for field in ["group", "topic"] {
            for invalid in [
                json!(""),
                json!("*"),
                json!("x?"),
                json!("a,b"),
                json!("name "),
                json!("x\n"),
                json!("订单"),
                json!("a".repeat(128)),
                json!(["a"]),
                Value::Null,
            ] {
                let mut params = json!({"group":"g","topic":"t"});
                params[field] = invalid;
                assert!(execute(command, params, 0).is_err());
            }
        }
        for field in ["save", "cluster", "broker_addr", "samples", "context", "output", "why"] {
            let mut params = json!({"group":"g","topic":"t"});
            params[field] = json!("override");
            assert!(execute(command, params, 0).is_err());
        }
        for invalid in [json!(0), json!(61), json!(1.5), json!("10s"), Value::Null] {
            assert!(execute(command, json!({"group":"g","topic":"t","interval_seconds":invalid}), 0).is_err());
        }
    }
    assert!(execute("diagnose.lag", json!({"group":"g","topic":"t","rounds":2}), 0).is_err());
}

#[test]
fn watch_limits_reserve_the_final_eight_second_sample() {
    let watch = |rounds: usize, interval_seconds: u64| {
        execute(
            "watch.lag",
            json!({"group":"g","topic":"t","rounds":rounds,"interval_seconds":interval_seconds}),
            0,
        )
    };
    let two = watch(2, 60).unwrap();
    assert!(!two.same_request(&watch(3, 60).unwrap()));
    for (rounds, maximum) in [(10, 60), (11, 59), (12, 53)] {
        assert!(watch(rounds, maximum).is_ok());
        assert!(watch(rounds, maximum + 1).is_err());
    }
    for rounds in [0, 1, 13, usize::MAX] {
        assert!(watch(rounds, 1).is_err());
    }
    assert_eq!(
        WatchLagParams::try_new("g", "t", u64::MAX, usize::MAX),
        Err(ErrorCode::InvalidArgument)
    );
}

#[test]
fn detail_and_tool_schemas_advertise_the_same_closed_targets_and_windows() {
    let tool = json!(Tool::TuiExecute.input_schema());
    let doctor = json!(DoctorParams::schema());
    for schema in [&doctor, &tool["$defs"]["DoctorParams"]] {
        assert_eq!(schema["additionalProperties"], false);
        assert!(schema["properties"].as_object().is_none_or(|fields| fields.is_empty()));
    }
    for (name, detail) in [
        ("DiagnoseLagParams", json!(DiagnoseLagParams::schema())),
        ("WatchLagParams", json!(WatchLagParams::schema())),
    ] {
        for schema in [&detail, &tool["$defs"][name]] {
            assert_eq!(schema["additionalProperties"], false);
            let fields = &schema["properties"];
            let required = schema["required"].as_array().unwrap();
            assert_eq!(required.len(), 2);
            for field in ["group", "topic"] {
                assert!(required.contains(&json!(field)));
                assert_eq!(fields[field]["pattern"], "^[a-zA-Z0-9._%-]{1,127}$");
            }
            assert_eq!(fields["topic"]["not"]["pattern"], "^%(RETRY|DLQ)%");
            let interval = &fields["interval_seconds"];
            assert_eq!(interval["default"], 10);
            assert_eq!(interval["minimum"], 1);
            assert_eq!(interval["maximum"], 60);
            if name == "WatchLagParams" {
                assert_eq!(fields["rounds"]["default"], 6);
                assert_eq!(fields["rounds"]["minimum"], 2);
                assert_eq!(fields["rounds"]["maximum"], 12);
                assert_eq!(schema["allOf"].as_array().unwrap().len(), 2);
                for (index, rounds) in [11, 12].into_iter().enumerate() {
                    let rule = &schema["allOf"][index];
                    assert_eq!(rule["if"]["properties"]["rounds"]["const"], rounds);
                    assert_eq!(
                        rule["then"]["properties"]["interval_seconds"]["maximum"],
                        592 / (rounds - 1)
                    );
                }
            } else {
                assert!(fields.get("rounds").is_none());
            }
        }
    }
}

const REWIND: &str = "2026-12-01T08:32:01.023-08:00";
const PHYSICAL: &str = "7F00000100002A9F0000000000000001";

#[test]
fn preview_accepts_only_the_business_target_and_a_bounded_zoned_time() {
    let request = json!({"topic":"Orders","group":"invoice-worker","rewind_to":REWIND});
    let call = execute("plan.offset", request.clone(), 0).unwrap();
    let Execute::PlanOffset { params, .. } = &call else {
        panic!("expected a preview")
    };
    assert_eq!(
        *params,
        PlanOffsetParams::try_new("invoice-worker", "Orders", REWIND).unwrap()
    );
    assert_eq!(
        (params.group(), params.topic(), params.rewind_to()),
        ("invoice-worker", "Orders", REWIND)
    );
    assert!(call.same_request(&execute("plan.offset", request.clone(), 500).unwrap()));
    for local in ["invoice-worker", "Orders", REWIND] {
        assert!(!format!("{call:?}").contains(local));
    }
    for time in [
        "2026-01-01T00:00:00Z",
        "2026-01-01t00:00:00.1z",
        "2026-12-01T08:32:01.02+05:30",
    ] {
        let mut other = request.clone();
        other["rewind_to"] = json!(time);
        assert!(!call.same_request(&execute("plan.offset", other, 0).unwrap()));
    }
    for group in [
        "",
        "invalid.group",
        "bad|group",
        "DEFAULT_CONSUMER",
        "%SYS%worker",
        "CID_RMQ_SYS_TRANS",
        "CID_DefaultHeartBeatSyncerTopic",
    ] {
        assert!(PlanOffsetParams::try_new(group, "Orders", REWIND).is_err());
    }
    for topic in [
        "%RETRY%a",
        "%DLQ%a",
        "TBW102",
        "RMQ_SYS_TRACE_TOPIC",
        "rmq_sys_private",
        "bad.topic",
    ] {
        assert!(PlanOffsetParams::try_new("g", topic, REWIND).is_err());
    }
    for time in [
        "2026-01-01 00:00:00Z",
        "2026-01-01T00:00:00",
        "2026-01-01T00:00:00-00:00",
        "2026-01-01T00:00:00.0000Z",
        "2026-01-01T00:00:00.Z",
        "2026-01-01T00:00:60Z",
        "2026-01-01T24:00:00Z",
        "2026-01-01T00:00:00+24:00",
        "2026-01-01T00:00:00+02:60",
        "2026-01-01T00:00:00Z\n",
        "2026-01-01T00:00:00中",
    ] {
        let mut bad = request.clone();
        bad["rewind_to"] = json!(time);
        assert!(execute("plan.offset", bad, 0).is_err(), "{time}");
    }
    for key in ["save", "force", "cluster", "expected_cluster", "timestamp", "apply"] {
        let mut bad = request.clone();
        bad[key] = json!(false);
        assert!(execute("plan.offset", bad, 0).is_err());
    }
    assert!(execute("plan.offset", json!(["g", "t", REWIND]), 0).is_err());
}

#[test]
fn inspection_preserves_lookup_kind_and_normalizes_only_the_default_window() {
    let read = |params| execute("inspect.message", params, 0);
    let key = read(json!({"topic":"Orders","key":PHYSICAL})).unwrap();
    for (field, lookup) in [
        ("key", MessageLookup::Key(PHYSICAL)),
        ("unique_id", MessageLookup::UniqueId(PHYSICAL)),
        ("physical_id", MessageLookup::PhysicalId(PHYSICAL)),
    ] {
        let args = json!({"topic":"Orders",field:PHYSICAL,"since_seconds":1800});
        let call = execute("inspect.message", args.clone(), 1000).unwrap();
        let Execute::InspectMessage { params, .. } = &call else {
            panic!("expected a metadata lookup")
        };
        assert_eq!(
            *params,
            InspectMessageParams::try_new("Orders", lookup, None, 1800).unwrap()
        );
        assert_eq!(
            (params.topic(), params.group(), params.since_seconds()),
            ("Orders", None, 1800)
        );
        assert_eq!(params.lookup(), lookup);
        assert_eq!(json!(params), args);
        assert_eq!(key.same_request(&call), field == "key");
        assert!(!format!("{call:?} {lookup:?}").contains(PHYSICAL));
    }
    let ipv6 = "20010db800000000000000000000000100002A9F7FFFFFFFFFFFFFFF";
    let scoped = read(json!({"topic":"t","physical_id":ipv6,"group":"g.1","since_seconds":86400})).unwrap();
    assert!(matches!(scoped, Execute::InspectMessage { params, .. }
        if params.group() == Some("g.1") && params.lookup() == MessageLookup::PhysicalId(ipv6)));
    for other in [
        json!({"topic":"Orders","key":PHYSICAL,"group":"g"}),
        json!({"topic":"Orders","key":PHYSICAL,"since_seconds":1}),
        json!({"topic":"Orders","key":"different"}),
    ] {
        assert!(!key.same_request(&read(other).unwrap()));
    }
}

#[test]
fn inspection_rejects_ambiguous_lookups_selection_or_delivery_options_and_invalid_ids() {
    for bad in [
        json!({}),
        json!(["t", "k"]),
        json!({"topic":"t"}),
        json!({"key":"k"}),
        json!({"topic":"t","key":"k","unique_id":"u"}),
        json!({"topic":"t","unique_id":"u","physical_id":PHYSICAL}),
        json!({"topic":"t","physical_id":PHYSICAL,"key":"k"}),
        json!({"topic":"t","key":"k","group":null}),
        json!({"topic":"t","key":null,"unique_id":"u"}),
        json!({"topic":"%RETRY%g","key":"k"}),
        json!({"topic":"%DLQ%g","unique_id":"u"}),
        json!({"topic":"t","key":"k","group":" "}),
    ] {
        assert!(execute("inspect.message", bad, 0).is_err());
    }
    for name in ["key", "unique_id"] {
        for bad in ["", " x", "x ", "x y", "x\n", "x\u{85}", "x\u{7f}", &"界".repeat(86)] {
            assert!(execute("inspect.message", json!({"topic":"t",name:bad}), 0).is_err());
        }
        execute("inspect.message", json!({"topic":"t",name:"界".repeat(85)}), 0).unwrap();
    }
    for id in [
        "not-an-id",
        "7F00000100002A9F000000000000000Z",
        "7F00000100012A9F0000000000000000",
        "7F00000100002A9F8000000000000000",
    ] {
        assert!(execute("inspect.message", json!({"topic":"t","physical_id":id}), 0).is_err());
    }
    for seconds in [json!(null), json!(0), json!(1.5), json!("1800"), json!(86401)] {
        assert!(execute(
            "inspect.message",
            json!({"topic":"t","key":"k","since_seconds":seconds}),
            0
        )
        .is_err());
    }
    for name in [
        "choice",
        "selected",
        "cluster",
        "save",
        "body",
        "deliver",
        "broker",
        "client_addr",
    ] {
        assert!(execute("inspect.message", json!({"topic":"t","key":"k",name:1}), 0).is_err());
    }
}

#[test]
fn preview_and_inspection_detail_schemas_match_the_execute_constraints() {
    let tool = json!(Tool::TuiExecute.input_schema());
    let plan = json!(PlanOffsetParams::schema());
    for schema in [&plan, &tool["$defs"]["PlanOffsetParams"]] {
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["required"].as_array().unwrap().len(), 3);
        let fields = &schema["properties"];
        assert_eq!(fields.as_object().unwrap().len(), 3);
        assert_eq!(fields["rewind_to"]["maxLength"], 29);
        assert_eq!(fields["rewind_to"]["not"]["pattern"], "-00:00$");
        assert!(fields["topic"]["not"].to_string().contains("RMQ_SYS_TRACE_TOPIC"));
        assert!(fields["group"]["not"].to_string().contains("DEFAULT_CONSUMER"));
    }
    let inspect = json!(InspectMessageParams::schema());
    for schema in [&inspect, &tool["$defs"]["InspectMessageParams"]] {
        assert_eq!(schema["additionalProperties"], false);
        assert_eq!(schema["required"], json!(["topic"]));
        assert_eq!(
            schema["oneOf"],
            json!([
                {"required":["key"]},{"required":["unique_id"]},{"required":["physical_id"]}
            ])
        );
        let fields = &schema["properties"];
        assert_eq!(fields.as_object().unwrap().len(), 6);
        assert_eq!(fields["key"]["maxLength"], 255);
        assert_eq!(fields["unique_id"]["maxLength"], 255);
        assert!(fields["physical_id"]["pattern"].is_string());
        assert_eq!(fields["since_seconds"]["default"], 1800);
        assert_eq!(fields["since_seconds"]["minimum"], 1);
        assert_eq!(fields["since_seconds"]["maximum"], 86400);
    }
}

fn receipt(summary: &Value) -> Result<Reply, FrameError> {
    let wire = json!({"name":"tui_get_result","result":{
        "execution_id":"e_1","status":"succeeded","seq":3,"result_seq":1,"rendered_seq":1,"view":"table",
        "summary":summary
    }});
    let received = decode::<Reply>(&encode(&wire)?)?;
    assert_eq!(json!(received), wire);
    Ok(received)
}

#[test]
fn diagnostic_receipts_keep_exact_totals_and_explicit_missing_evidence() {
    let doctor =
        json!({"status":"partial","identity":"passed","route":"passed","expected_masters":3,"passed_masters":2});
    let diagnosis = json!({"status":"complete","samples":2,"first_total_lag":u128::MAX.to_string(),
        "total_lag":i128::MAX.to_string(),"observed_lag":i128::MAX.to_string(),
        "lag_delta":i128::MIN.to_string(),"truncated":false});
    let watch = json!({"status":"partial","rounds":3,"recorded_rounds":3,"complete_rounds":1,
        "missing_rounds":1,"first_total_lag":"0","total_lag":null,"lag_delta":null,"trend":null});
    let plan = json!({"status":"blocked","eligible":false,"rewind_queues":1,"skipped_queues":1,
        "blocked_queues":1,"impact_offsets":null,"remote_writes":0});
    let inspect = json!({"status":"complete","candidates":2,"selected":null,"lookup_truncated":false,
        "passed":null,"gap":null,"trace_records":0,"trace_truncated":false});
    let Reply::TuiGetResult(execution) = receipt(&diagnosis).unwrap() else {
        panic!("expected a receipt")
    };
    assert!(matches!(execution.summary, Some(QuerySummary::DiagnoseLag(data))
        if data.first_total_lag == Some(u128::MAX) && data.lag_delta == Some(i128::MIN)));
    for (name, summary) in [
        ("DoctorSummary", doctor),
        ("DiagnoseLagSummary", diagnosis),
        ("WatchLagSummary", watch),
        ("PlanOffsetSummary", plan),
        ("InspectMessageSummary", inspect),
    ] {
        receipt(&summary).unwrap();
        let schema = json!(Tool::TuiGetResult.output_schema());
        let schema = &schema["$defs"][name];
        assert_eq!(schema["additionalProperties"], false);
        for key in summary.as_object().unwrap().keys() {
            assert!(schema["required"].as_array().unwrap().contains(&json!(key)));
            let mut missing = summary.clone();
            missing.as_object_mut().unwrap().remove(key);
            assert!(receipt(&missing).is_err(), "{key}");
        }
        for (key, value) in [
            ("status", json!("unknown")),
            ("status", json!(0)),
            ("status", json!({"complete":null})),
            ("nameserver", json!("hidden")),
            ("group", json!("hidden")),
            ("raw", json!("hidden")),
            ("body", json!("hidden")),
            ("client_address", json!("hidden")),
            ("physical_id", json!("hidden")),
            ("key", json!("hidden")),
            ("rewind_to", json!(REWIND)),
        ] {
            let mut invalid = summary.clone();
            invalid[key] = value;
            assert!(receipt(&invalid).is_err());
        }
    }
}

#[test]
fn preview_and_inspection_summaries_preserve_large_counts_and_reject_writes() {
    let plan = json!({"status":"planned","eligible":true,"rewind_queues":2,"skipped_queues":1,
        "blocked_queues":0,"impact_offsets":u128::MAX.to_string(),"remote_writes":0});
    let inspect = json!({"status":"partial","candidates":32,"selected":2,"lookup_truncated":true,
        "passed":false,"gap":u64::MAX.to_string(),"trace_records":128,"trace_truncated":true});
    let Reply::TuiGetResult(preview) = receipt(&plan).unwrap() else {
        panic!("expected a preview receipt")
    };
    let Some(QuerySummary::PlanOffset(mut data)) = preview.summary else {
        panic!("expected a preview summary")
    };
    assert_eq!(data.impact_offsets, Some(u128::MAX));
    data.remote_writes = 1;
    assert!(encode(&data).is_err());
    let Reply::TuiGetResult(metadata) = receipt(&inspect).unwrap() else {
        panic!("expected an inspection receipt")
    };
    assert!(matches!(metadata.summary, Some(QuerySummary::InspectMessage(m))
        if m.gap == Some(u64::MAX) && m.selected == Some(2) && m.passed == Some(false)));
    for (summary, field, value) in [
        (&plan, "remote_writes", json!(1)),
        (&plan, "impact_offsets", json!("01")),
        (&plan, "impact_offsets", json!(1)),
        (&inspect, "gap", json!("-1")),
        (&inspect, "gap", json!(0)),
        (&inspect, "gap", json!(format!("{}0", u64::MAX))),
        (&inspect, "passed", json!("true")),
        (&inspect, "candidates", json!(33)),
        (&inspect, "candidates", json!(1)),
        (&inspect, "selected", json!(0)),
        (&inspect, "trace_records", json!(129)),
    ] {
        let mut invalid = summary.clone();
        invalid[field] = value;
        assert!(receipt(&invalid).is_err());
    }
}

#[test]
fn aggregate_fields_reject_noncanonical_or_untyped_evidence() {
    let mut watch = json!({"status":"complete","rounds":2,"recorded_rounds":2,"complete_rounds":2,
        "missing_rounds":0,"first_total_lag":"12","total_lag":"0","lag_delta":"-12","trend":"recovering"});
    receipt(&watch).unwrap();
    for (field, value) in [
        ("total_lag", json!("01")),
        ("total_lag", json!("-1")),
        ("total_lag", json!(0)),
        ("lag_delta", json!("-0")),
        ("lag_delta", json!("1e3")),
        ("lag_delta", json!("+2")),
        ("trend", json!("unknown")),
        ("trend", json!(0)),
        ("trend", json!({"steady":null})),
    ] {
        let mut bad = watch.clone();
        bad[field] = value;
        assert!(receipt(&bad).is_err());
    }
    watch["lag_delta"] = json!(format!("{}0", i128::MAX));
    assert!(receipt(&watch).is_err());
}
