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
    CommandId, DiagnoseLagParams, DoctorParams, ErrorCode, Execute, QuerySummary, Reply, Request, Tool, WatchLagParams,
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
    let Reply::TuiGetResult(execution) = receipt(&diagnosis).unwrap() else {
        panic!("expected a receipt")
    };
    assert!(matches!(execution.summary, Some(QuerySummary::DiagnoseLag(data))
        if data.first_total_lag == Some(u128::MAX) && data.lag_delta == Some(i128::MIN)));
    for (name, summary) in [
        ("DoctorSummary", doctor),
        ("DiagnoseLagSummary", diagnosis),
        ("WatchLagSummary", watch),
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
        ] {
            let mut invalid = summary.clone();
            invalid[key] = value;
            assert!(receipt(&invalid).is_err());
        }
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
