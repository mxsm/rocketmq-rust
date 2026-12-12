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

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use clap::CommandFactory;
use clap::Parser;
use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;
use rocketmq_error::CliErrorView;
use rocketmq_error::CliVerbosity;
use rocketmq_error::Error as CanonicalError;
use rocketmq_error::ErrorContext;
use rocketmq_error::fields;
use serde::Deserialize;

const GOLDENS: &str = include_str!("../../../../scripts/fixtures/admin-java-55/operation-goldens.json");

#[derive(Debug, Deserialize)]
struct GoldenFixture {
    operations: Vec<GoldenOperation>,
}

#[derive(Debug, Deserialize)]
struct GoldenOperation {
    operation_id: String,
    cli_command_id: String,
    scenarios: Vec<GoldenScenario>,
}

#[derive(Debug, Deserialize)]
struct GoldenScenario {
    outcome: String,
    error_kind: Option<String>,
    expected_error_code: Option<String>,
    expected_exit_code: i32,
}

fn fixture() -> GoldenFixture {
    serde_json::from_str(GOLDENS).expect("committed Admin golden fixture must be valid JSON")
}

#[test]
fn local_rocksdb_export_reports_invalid_input_once_with_an_output_file() {
    let directory = std::env::temp_dir();
    let output_path = directory.join(format!("rocketmq-export-invalid-{}.json", std::process::id()));
    let missing = std::env::current_exe().unwrap().join("missing-directory");
    for (path, config_type, diagnostic) in [
        (&missing, "topics", "Rocksdb path is invalid."),
        (
            &directory,
            "unknown",
            "Invalid configType: unknown please input topics/subscriptionGroups/consumerOffsets",
        ),
    ] {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
            .args(["export", "rocksDBConfigToJson", "-t", config_type, "-p"])
            .arg(path)
            .arg("-e")
            .arg(&output_path)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        let stdout = String::from_utf8(output.stdout).unwrap();
        assert_eq!(stdout.lines().filter(|line| *line == diagnostic).count(), 1, "{stdout}");
        assert!(!output_path.exists());
    }
}

fn error_for(kind: &str) -> CanonicalError {
    match kind {
        "invalid-input" => CanonicalError::new(&rocketmq_error::CORE_ARGUMENT_INVALID)
            .with_context(ErrorContext::new().with_secret_presence(fields::MESSAGE_PRESENT)),
        "not-found" => CanonicalError::new(&rocketmq_error::BROKER_QUERY_NOT_FOUND)
            .with_context(ErrorContext::new().with_text(fields::RESOURCE, "Admin golden target")),
        "partial-failure" => CanonicalError::new(&rocketmq_error::BROKER_OPERATION_FAILED).with_context(
            ErrorContext::new()
                .with_text(fields::OPERATION_DIAGNOSTIC, "ADMIN_GOLDEN")
                .with_i64(fields::BROKER_CODE, -1),
        ),
        "timeout" => CanonicalError::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT).with_context(
            ErrorContext::new()
                .with_text(fields::OPERATION_DIAGNOSTIC, "ADMIN_GOLDEN")
                .with_u64(fields::TIMEOUT_MS, 1),
        ),
        "permission" => CanonicalError::new(&rocketmq_error::AUTH_PERMISSION_DENIED)
            .with_context(ErrorContext::new().with_text(fields::OPERATION, "ADMIN_GOLDEN")),
        other => panic!("unsupported Admin golden error kind: {other}"),
    }
}

#[test]
fn active_golden_routes_remain_reachable_from_the_real_cli_catalog() {
    let command = RocketMQCli::command();
    let routes = command
        .get_subcommands()
        .map(|domain| {
            (
                domain.get_name().to_string(),
                domain
                    .get_subcommands()
                    .map(|command| command.get_name().to_string())
                    .collect::<BTreeSet<_>>(),
            )
        })
        .collect::<BTreeMap<_, _>>();

    for operation in fixture().operations {
        let (domain, command) = operation
            .cli_command_id
            .split_once('.')
            .unwrap_or_else(|| panic!("invalid CLI command id for {}", operation.operation_id));
        assert!(
            routes.get(domain).is_some_and(|commands| commands.contains(command)),
            "{} is not reachable as {}",
            operation.operation_id,
            operation.cli_command_id,
        );
    }
}

#[test]
fn golden_error_classes_use_the_real_cli_exit_and_error_code_mappings() {
    let mut error_kinds = BTreeSet::new();
    for operation in fixture().operations {
        for scenario in operation.scenarios {
            if scenario.outcome == "success" {
                assert_eq!(scenario.expected_exit_code, 0);
                assert!(scenario.expected_error_code.is_none());
                continue;
            }
            let error_kind = scenario
                .error_kind
                .as_deref()
                .expect("error golden must declare an error kind");
            error_kinds.insert(error_kind.to_string());
            let error = error_for(error_kind);
            assert_eq!(
                error.descriptor().code().as_str(),
                scenario.expected_error_code.as_deref().unwrap()
            );
            assert_eq!(
                CliErrorView::from_error(&error)
                    .output(CliVerbosity::Default)
                    .exit_code()
                    .as_i32(),
                scenario.expected_exit_code,
                "{} error mapping drifted for {}",
                error_kind,
                operation.operation_id,
            );
        }
    }
    assert_eq!(
        error_kinds,
        BTreeSet::from([
            "invalid-input".to_string(),
            "not-found".to_string(),
            "partial-failure".to_string(),
            "permission".to_string(),
            "timeout".to_string(),
        ]),
    );
}

#[test]
fn copy_and_reset_examples_parse_and_help_describes_the_mutations() {
    for (command, flag, selection) in [
        ("copyUser", "-u", "alice,bob"),
        ("copyAcl", "-s", "User:alice,User:bob"),
    ] {
        RocketMQCli::try_parse_from([
            "rocketmq-admin-cli",
            "auth",
            command,
            "-f",
            "source.example:10911",
            "-t",
            "target.example:10911",
            flag,
            selection,
        ])
        .unwrap();
        let mut catalog = RocketMQCli::command();
        let help = catalog
            .find_subcommand_mut("auth")
            .unwrap()
            .find_subcommand_mut(command)
            .unwrap()
            .render_long_help()
            .to_string();
        assert!(help.contains("Create or update"));
    }
    RocketMQCli::try_parse_from([
        "rocketmq-admin-cli",
        "offset",
        "resetOffsetByTime",
        "-g",
        "orderGroup",
        "-t",
        "orderTopic",
        "-s",
        "1708330800000",
        "-n",
        "namesrv.example:9876",
    ])
    .unwrap();
    let mut catalog = RocketMQCli::command();
    let help = catalog
        .find_subcommand_mut("offset")
        .unwrap()
        .find_subcommand_mut("resetOffsetByTime")
        .unwrap()
        .render_long_help()
        .to_string();
    assert!(help.contains("ConsumerNotOnline (206)"));
    assert!(!help.contains("consumer group is offline"));
    assert!(help.contains("may retain existing offsets"));
    assert!(!help.to_lowercase().contains("skip all"));
}
