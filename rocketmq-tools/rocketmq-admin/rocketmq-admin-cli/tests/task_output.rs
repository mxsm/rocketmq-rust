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

use std::process::{Command, Output};

use serde_json::{Value, json};

fn invoke(args: &[&str], columns: &str) -> Output {
    let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
        .args(args)
        .env("COLUMNS", columns)
        .env("rocketmq.serialize.type", "remote-secret-marker")
        .env("ROCKETMQ_ACL_ACCESS_KEY", "acl-secret-marker")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .output()
        .unwrap();
    for stream in [&output.stdout, &output.stderr] {
        let text = String::from_utf8_lossy(stream);
        assert!(!text.contains("secret-marker") && !text.contains('\x1b') && !text.contains("panicked"));
    }
    output
}

fn document(output: Output, code: i32) -> Value {
    assert_eq!(output.status.code(), Some(code), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["schema"], "rocketmq.admin/v1");
    assert_eq!(value["exitCode"], code);
    assert_eq!(value.as_object().unwrap().len(), 9);
    for key in [
        "operation",
        "status",
        "scope",
        "coverage",
        "data",
        "warnings",
        "failures",
    ] {
        assert!(value.get(key).is_some());
    }
    value
}

#[test]
fn parsed_discovery_has_one_redacted_versioned_result() {
    let args = ["find", "lag", "--output", "json"];
    let value = document(invoke(&args, "48"), 0);
    assert_eq!(value, document(invoke(&args, "160"), 0));
    let sample: Value = serde_json::from_str(include_str!("../schema/examples/find-lag.json")).unwrap();
    assert_eq!(value, sample);
    assert_eq!(value["operation"], "find");
    assert_eq!(value["status"], "local");
    assert_eq!(value["data"]["matches"][0]["command"], "consumer.consumerProgress");
    assert_eq!(value["coverage"]["truncated"], false);
    let empty = document(invoke(&["find", "argument-secret-marker", "--output=json"], "80"), 0);
    assert_eq!(empty["data"]["matches"], json!([]));
    let invalid = document(
        invoke(
            &[
                "explain",
                "message",
                "queryMsgByUniqueKey",
                "--flags=argument-secret-marker",
                "--output=json",
            ],
            "100",
        ),
        64,
    );
    assert_eq!(invalid["status"], "invalid");
    assert_eq!(invalid["coverage"]["observedSources"], Value::Null);
    assert_eq!(invalid["failures"][0]["stage"], "catalog");
}

#[test]
fn clap_rejects_unknown_formats_before_any_task_output() {
    for args in [
        &["find", "lag", "--output", "yaml-secret-marker"][..],
        &["explain", "message", "queryMsgById", "--output=ndjson"],
        &["context", "show", "--context", "east-test", "--output=invalid"],
        &["doctor", "--context", "east-test", "--output=csv"],
        &["doctor", "--output=json"],
        &["show", "--output=json"],
        &["message", "decodeMessageId", "--output=json"],
    ] {
        let output = invoke(args, "80");
        assert_eq!(output.status.code(), Some(64));
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("core.argument.invalid"));
    }
}

#[test]
fn explain_uses_catalog_names_and_structured_effects() {
    let value = document(
        invoke(
            &[
                "explain",
                "message",
                "queryMsgByUniqueKey",
                "--flags=--clientId,-g",
                "--output=json",
                "--why",
            ],
            "48",
        ),
        0,
    );
    assert_eq!(value["scope"]["command"], "message.queryMsgByUniqueKey");
    let sample: Value = serde_json::from_str(include_str!("../schema/examples/explain-unique-key.json")).unwrap();
    assert_eq!(value, sample);
    let effects = value["data"]["effects"].as_array().unwrap();
    assert_eq!(effects.len(), 4);
    assert_eq!(effects.iter().filter(|e| e["selected"] == true).count(), 1);
    assert_eq!(effects[3]["risk"], "DIRECT DELIVERY");
    assert_eq!(effects[3]["selected"], true);
    assert!(value["data"]["notes"].to_string().contains("nonblank"));
    for bad in [
        "secret-marker\u{1b}[31m",
        "-g,secret-marker\nline",
        "-g,--consumerGroup",
    ] {
        document(
            invoke(
                &[
                    "explain",
                    "message",
                    "queryMsgByUniqueKey",
                    &format!("--flags={bad}"),
                    "--output=json",
                    "--verbose",
                ],
                "160",
            ),
            64,
        );
    }
}

#[test]
fn narrow_stacked_and_wide_tables_keep_evidence_after_the_summary() {
    for width in [44, 80, 160] {
        for command in [
            &["find", "lag"][..],
            &["explain", "message", "queryMsgByUniqueKey", "--flags=-g,-d"],
        ] {
            let args = [command, &["--output=table", "--why"]].concat();
            let output = invoke(&args, &width.to_string());
            assert!(output.status.success() && output.stderr.is_empty());
            let table = String::from_utf8(output.stdout).unwrap();
            assert!(table.lines().all(|line| line.chars().count() <= width), "{table}");
            let (summary, why) = table.split_once("Why").unwrap();
            if command[0] == "find" {
                assert!(summary.contains("consumer consumerProgress") && why.contains("Matched by"));
                assert_eq!(summary.contains("Command\n  consumer consumerProgress"), width < 80);
            } else {
                assert!(summary.contains("DIRECT DELIVERY") && why.contains("Selected options"));
                if width >= 80 {
                    assert_eq!(
                        summary
                            .lines()
                            .filter(|line| line.contains("LOCAL FILE") && line.contains("temporary file."))
                            .count(),
                        3
                    );
                }
            }
        }
    }
}

#[test]
fn closed_json_pipe_reports_once_without_retry() {
    for args in [
        &["find", "lag", "--output=json"][..],
        &["explain", "unknown", "secret-marker", "--output=json"],
    ] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
            .args(args)
            .stdout(writer)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(70));
        assert_eq!(
            String::from_utf8(output.stderr).unwrap().trim(),
            "ERROR core.io.failed: I/O operation failed"
        );
    }
}

#[test]
fn schema_and_scene_ten_keep_unknown_distinct_from_measured_zero() {
    let schema: Value = serde_json::from_str(include_str!("../schema/rocketmq.admin-v1.schema.json")).unwrap();
    let sample: Value = serde_json::from_str(include_str!("../schema/examples/diagnose-lag-partial.json")).unwrap();
    assert_eq!(schema["properties"]["schema"]["const"], sample["schema"]);
    assert_eq!(sample["exitCode"], 70);
    assert_eq!(sample["status"], "partial");
    assert_eq!(sample["data"]["observedLag"], "300");
    assert!(sample["data"]["totalLag"].is_null() && sample["data"]["ratePerSecond"].is_null());
    let pattern = regex::Regex::new(schema["$defs"]["decimal"]["pattern"].as_str().unwrap()).unwrap();
    for number in [0_u64, i64::MAX as u64, 10_u64.pow(19), u64::MAX - 1, u64::MAX] {
        assert!(pattern.is_match(&number.to_string()));
    }
    for invalid in [
        "00",
        "-1",
        "1.0",
        "NaN",
        "1e6",
        "18446744073709551616",
        "99999999999999999999",
        "100000000000000000000",
    ] {
        assert!(!pattern.is_match(invalid), "{invalid}");
    }
    // Exercise both sides of every 20-digit prefix boundary.
    let max = u64::MAX.to_string();
    for i in 1..max.len() {
        for digit in 0..=9 {
            let number = format!("{}{digit}", &max[..i]);
            for tail in ['0', '9'] {
                let value = format!("{number}{}", tail.to_string().repeat(max.len() - number.len()));
                assert_eq!(pattern.is_match(&value), value.parse::<u64>().is_ok(), "{value}");
            }
        }
    }
    let decimal = &schema["$defs"]["decimal"];
    assert_eq!(decimal["type"], json!(["string", "null"]));
    assert_eq!(decimal["not"]["type"], "string");
    let non_digit = regex::Regex::new(decimal["not"]["pattern"].as_str().unwrap()).unwrap();
    for invalid in ["1\n", "1\r\n", "1\u{2028}", "1\u{2029}"] {
        assert!(non_digit.is_match(invalid));
    }
    let aggregate = regex::Regex::new(schema["$defs"]["aggregate"]["pattern"].as_str().unwrap()).unwrap();
    for number in [0, u128::from(u64::MAX) + 1, u128::MAX - 1, u128::MAX] {
        assert!(aggregate.is_match(&number.to_string()));
    }
    for invalid in ["00", "-1", "340282366920938463463374607431768211456", "1e100"] {
        assert!(!aggregate.is_match(invalid), "{invalid}");
    }
    let output = invoke(&["diagnose", "lag", "--output=json"], "80");
    assert!(output.stdout.is_empty());
    assert_eq!(output.status.code(), Some(64));
}

#[test]
fn mixed_completion_never_writes_a_script_for_a_task() {
    for task in [
        &["find", "lag"][..],
        &["explain", "message", "queryMsgById"],
        &["context", "show", "--context", "east-test"],
        &["doctor", "--context", "east-test"],
        &[
            "diagnose",
            "lag",
            "--context",
            "east-test",
            "--topic",
            "OrderCreated",
            "--group",
            "order-service",
        ],
    ] {
        let args = [&["--generate-completion", "bash"], task, &["--output=json"]].concat();
        let output = invoke(&args, "80");
        assert_eq!(output.status.code(), Some(64));
        let value = document(output, 64);
        assert_eq!(value["status"], "invalid");
        assert_eq!(value["failures"][0]["stage"], "options");
    }
    let legacy = invoke(&["--generate-completion", "bash", "topic", "topicList"], "80");
    assert!(legacy.status.success() && String::from_utf8_lossy(&legacy.stdout).contains("_rocketmq__admin__cli()"));
}

#[test]
fn a_closed_error_pipe_preserves_the_exit_status() {
    for (close_output, expected) in [(true, 70), (false, 64)] {
        let (reader, stderr) = std::io::pipe().unwrap();
        drop(reader);
        let mut process = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
        process.stderr(stderr);
        if close_output {
            let (reader, stdout) = std::io::pipe().unwrap();
            drop(reader);
            process.stdout(stdout).args(["find", "lag", "--output=json"]);
        } else {
            process.args(["find", "lag", "--output=unsupported"]);
        }
        let output = process.output().unwrap();
        assert_eq!(output.status.code(), Some(expected));
    }
}
