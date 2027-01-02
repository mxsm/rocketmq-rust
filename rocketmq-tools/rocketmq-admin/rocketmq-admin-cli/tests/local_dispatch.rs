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

use std::process::Command;
use std::process::Output;

fn invoke(args: &[&str], broken_remoting: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
    command
        .args(args)
        .env("ROCKETMQ_ACL_ACCESS_KEY", "acl-secret-marker")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    if broken_remoting {
        command.env("rocketmq.serialize.type", "invalid-serialization-marker");
    } else {
        command.env_remove("rocketmq.serialize.type");
    }
    let output = command.output().unwrap();
    for stream in [&output.stdout, &output.stderr] {
        let text = String::from_utf8_lossy(stream);
        for marker in [
            "acl-secret-marker",
            "invalid-serialization-marker",
            "argument-secret-marker",
        ] {
            assert!(!text.contains(marker));
        }
    }
    output
}

fn local_success(args: &[&str], expected: &str) {
    let output = invoke(args, true);
    assert!(
        output.status.success(),
        "{args:?} {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(String::from_utf8_lossy(&output.stdout).contains(expected), "{args:?}");
}

#[test]
fn discovery_skips_remoting_and_credentials() {
    for (args, expected) in [
        (&["--help"][..], "Rocketmq Rust admin commands"),
        (&["topic"], "Topic commands"),
        (&["topic", "updateTopic", "--help"], "updateTopic"),
        (&["show"], "create-set"),
        (&["--verbose", "--version"], "artifact_id="),
        (&["--generate-completion", "bash"], "rocketmq-admin-cli"),
        (&["--generate-completion", "zsh"], "rocketmq-admin-cli"),
        (&["--generate-completion", "fish"], "rocketmq-admin-cli"),
    ] {
        local_success(args, expected);
    }
    assert!(invoke(&["show"], false).status.success());
}

#[test]
fn missing_or_invalid_commands_do_not_load_remote_configuration() {
    for args in [
        &[][..],
        &["--verbose", "--argument-secret-marker"],
        &["--generate-completion", "argument-secret-marker"],
    ] {
        let output = invoke(args, true);
        assert_eq!(output.status.code(), Some(64));
        assert!(String::from_utf8_lossy(&output.stderr).contains("core.argument.invalid"));
    }
}

#[test]
fn local_file_commands_and_decode_do_not_start_a_client() {
    local_success(
        &["message", "decodeMessageId", "-i", "7F0000010000D8260BF075769D36C348"],
        "Broker IP",
    );
    local_success(&["message", "dumpCompactionLog"], "miss dump log file name");
    local_success(
        &["broker", "cleanExpiredCQ", "-b", "broker.invalid:10911", "--dry-run"],
        "DRY RUN",
    );
    let missing = std::env::current_exe().unwrap().join("missing");
    let path = missing.to_str().unwrap();
    local_success(
        &["export", "exportMetadataInRocksDB", "-p", path, "-t", "topics"],
        "RocksDB path is invalid",
    );
    local_success(
        &["export", "rocksDBConfigToJson", "-p", path, "-t", "topics"],
        "local mode",
    );
    for args in [
        &["capabilities", "--input", path][..],
        &["verify-set", "--manifest", path],
        &[
            "create-set",
            "--controller-manifest",
            path,
            "--store-manifest",
            path,
            "--release-id",
            "r1",
            "--policy-version",
            "1",
            "--fencing-token",
            "42",
            "--max-store-members",
            "1",
            "--output",
            path,
        ],
        &["restore-verify", "--manifest", path, "--proof", path],
    ] {
        let args = [&["release-checkpoint"][..], args].concat();
        let output = invoke(&args, true);
        assert!(
            String::from_utf8_lossy(&output.stderr).contains("storage.read.failed"),
            "{output:?}"
        );
    }
}

#[test]
fn only_topic_list_previews_skip_remote_setup() {
    use rocketmq_model::common::config::TopicConfig;
    use std::io::Write;

    let path = std::env::temp_dir().join(format!("admin-topic-preview-{}.json", std::process::id()));
    let mut file = std::fs::File::create_new(&path).unwrap();
    file.write_all(&serde_json::to_vec(&[TopicConfig::with_perm("Orders", 1, 1, 6)]).unwrap())
        .unwrap();
    drop(file);
    let args = [
        "topic",
        "updateTopicList",
        "-c",
        "DefaultCluster",
        "-f",
        path.to_str().unwrap(),
    ];
    let preview = invoke(&[&args[..], &["--dry-run"]].concat(), true);
    let live = invoke(&args, true);
    std::fs::remove_file(path).unwrap();
    assert!(preview.status.success());
    assert!(String::from_utf8_lossy(&preview.stdout).contains("Validated locally. Cluster not checked."));
    assert!(String::from_utf8_lossy(&live.stderr).contains("core.configuration.parse_failed"));
}

#[test]
fn acl_environment_rejects_a_token_with_blank_keys_before_remote_dispatch() {
    let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
        .args(["topic", "topicList"])
        .env_remove("ROCKETMQ_SERIALIZE_TYPE")
        .env_remove("rocketmq.serialize.type")
        .env("ROCKETMQ_ACL_ACCESS_KEY", " ")
        .env("ROCKETMQ_ACL_SECRET_KEY", "")
        .env("ROCKETMQ_ACL_SECURITY_TOKEN", "token-only-marker")
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(64));
    assert!(String::from_utf8_lossy(&output.stderr).contains("core.argument.invalid"));
    for stream in [&output.stdout, &output.stderr] {
        assert!(!String::from_utf8_lossy(stream).contains("token-only-marker"));
    }
}

#[test]
fn remote_paths_still_check_remoting_defaults_and_acl() {
    for args in [
        &["topic", "topicList"][..],
        &[
            "broker",
            "cleanExpiredCQ",
            "-b",
            "broker.invalid:10911",
            "-t",
            "Orders",
            "--dryRun",
        ],
        &["broker", "cleanExpiredCQ", "-c", "DefaultCluster", "--dry-run"],
        &["broker", "cleanExpiredCQ", "-b", "broker.invalid:10911"],
        &[
            "export",
            "rocksDBConfigToJson",
            "-p",
            "missing",
            "-t",
            "topics",
            "-b",
            "broker.invalid:10911",
        ],
        &[
            "export",
            "rocksDBConfigToJson",
            "-p",
            "missing",
            "-t",
            "topics",
            "-n",
            "namesrv.invalid:9876",
            "-c",
            "DefaultCluster",
        ],
    ] {
        let remoting = invoke(args, true);
        assert!(
            String::from_utf8_lossy(&remoting.stderr).contains("core.configuration.parse_failed"),
            "{remoting:?}"
        );
        let acl = invoke(args, false);
        assert_eq!(acl.status.code(), Some(64));
        assert!(String::from_utf8_lossy(&acl.stderr).contains("core.argument.invalid"));
    }
}

#[test]
fn checkpoint_capabilities_validate_a_local_file_with_broken_remote_settings() {
    use std::io::Write;
    let path = std::env::temp_dir().join(format!("admin-capabilities-{}.json", std::process::id()));
    let mut file = std::fs::File::create_new(&path).unwrap();
    let response = serde_json::json!({
        "schemaVersion": 1, "policyId": "test-policy", "policyVersion": 1,
        "operations": ["capabilities", "verify_checkpoint", "restore_verify", "create_controller_snapshot"],
        "maxCheckpointBytes": 1024, "maxStoreMembers": 2, "maxConcurrentOperations": 1
    });
    file.write_all(&serde_json::to_vec(&response).unwrap()).unwrap();
    drop(file);
    let output = invoke(
        &["release-checkpoint", "capabilities", "--input", path.to_str().unwrap()],
        true,
    );
    std::fs::remove_file(&path).unwrap();
    assert!(output.status.success(), "{output:?}");
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap(),
        response
    );
}

#[test]
fn show_lists_each_canonical_path_once_with_bounded_columns() {
    use clap::CommandFactory;
    use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;
    use std::collections::BTreeSet;

    let output = invoke(&["show"], true);
    assert!(output.status.success());
    let text = String::from_utf8(output.stdout).unwrap();
    let mut paths = BTreeSet::new();
    for line in text.lines() {
        assert!(line.chars().count() <= 120, "overwide table line: {line}");
        let mut cells = line.split('║').skip(1).map(str::trim);
        if let (Some(domain), Some(command)) = (cells.next(), cells.next())
            && !domain.is_empty()
            && domain != "Category"
        {
            assert!(paths.insert((domain, command)));
        }
    }
    assert_eq!(paths.len(), 103);
    let root = RocketMQCli::command();
    for (domain, command) in paths {
        let leaf = root.find_subcommand(domain).unwrap().find_subcommand(command).unwrap();
        assert_eq!(leaf.get_name(), command);
    }
}

fn catalog_output(args: &[&str]) -> String {
    let output = invoke(args, true);
    assert!(
        output.status.success(),
        "{args:?} {:?}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn find_lag_is_local_stable_and_never_offers_an_offset_write_example() {
    let text = catalog_output(&["find", "lag"]);
    assert!(text.contains("Local catalog") && text.contains("3 matches across 103 commands"));
    let mut lines = text.lines();
    for (name, risk, scope) in [
        ("consumer consumerProgress", "READ", "One group with -g"),
        ("consumer startMonitoring", "SCAN", "One round by default"),
        ("offset skipAccumulatedMessage", "WRITE", "Changes offsets"),
    ] {
        let line = lines.find(|line| line.contains(name)).unwrap();
        assert!(line.contains(risk) && line.contains(scope), "{line}");
    }
    assert!(text.contains("consumer consumerProgress --help"));
    assert!(text.contains("nonblank") && text.contains("blank or omitted -g can scan groups"));
    assert!(!text.contains("rocketmq-admin-cli offset skipAccumulatedMessage "));
    for term in ["积压", "消费堆积", "LAG", "backlog"] {
        assert_eq!(text, catalog_output(&["find", term]));
    }
    assert!(catalog_output(&["find", "argument-secret-marker"]).contains("0 matches"));
}

#[test]
fn explain_unique_key_distinguishes_all_four_effects_locally() {
    for (flags, options, effect) in [
        (None, "Neither flag", "LOCAL FILE"),
        (Some("--flags=-g"), "-g only", "LOCAL FILE"),
        (Some("--flags=--clientId"), "-d only", "LOCAL FILE"),
        (Some("--flags=-g,-d"), "-g and -d", "DIRECT DELIVERY"),
        (
            Some("--flags=--clientId,--consumerGroup"),
            "-g and -d",
            "DIRECT DELIVERY",
        ),
    ] {
        let mut args = vec!["explain", "message", "queryMsgByUniqueKey"];
        args.extend(flags);
        let text = catalog_output(&args);
        assert!(text.contains("Local inspection") && text.contains("No requests sent"));
        let selected = text.lines().find(|line| line.starts_with('>')).unwrap();
        assert!(selected.contains(options) && selected.contains(effect), "{text}");
        assert!(text.contains("push consumer") && text.contains("temporary") && text.contains("body"));
        assert_eq!(text.matches("LOCAL FILE").count(), 3);
        assert!(!text.contains("inspect message"));
    }
}

#[test]
fn powershell_completion_is_static_and_supports_options_and_values() {
    let text = catalog_output(&["--generate-completion", "PowerShell"]);
    assert!(text.contains("Register-ArgumentCompleter -Native"));
    // The path continues after a global address and its argument. The address
    // itself remains free-form and is never interpreted as a command.
    assert!(text.contains("$previous -cin '-n','--namesrvAddr'"));
    assert!(text.contains("if ($skipAddress)"));
    assert!(text.contains("'^(--namesrvAddr=|-n.)'"));
    for item in [
        "'rocketmq-admin-cli'",
        "'rocketmq-admin-cli.exe'",
        "'find'",
        "'explain'",
        "'--flags'",
        "'--perm'",
        "'2'",
        "'4'",
        "'6'",
        "'powershell'",
    ] {
        assert!(text.contains(item), "{item}");
    }
    for forbidden in [
        "Invoke-Expression",
        "Invoke-WebRequest",
        "Start-Process",
        "& rocketmq-admin-cli",
    ] {
        assert!(!text.contains(forbidden));
    }
}

#[test]
fn find_prefers_canonical_names_then_aliases_tasks_and_descriptions() {
    for (args, expected) in [
        (&["find", "topic", "topicRoute"][..], "topic topicRoute"),
        (&["find", "consumer"], "consumer consumer"),
        (&["find", "consumerProgress"], "consumer consumerProgress"),
        (&["find", "auth.listUsers"], "auth listUser"),
        (&["find", "printMessage"], "message printMsg"),
        (&["find", "topic"], "topic topicList"),
        (&["find", "路由"], "topic topicRoute"),
        (&["find", "Examine topic route info"], "topic topicRoute"),
        (&["find", "copyUser"], "auth copyUser"),
        (&["find", "权限差异"], "auth reconcile"),
    ] {
        let text = catalog_output(args);
        let mut lines = text.lines().skip_while(|line| !line.starts_with("Command")).skip(1);
        let top = lines.next().unwrap();
        assert!(top.starts_with(&format!("{expected} ")), "{text}");
        assert!(lines.take_while(|line| !line.starts_with("Help")).count() <= 2);
        if expected == "auth copyUser" {
            assert!(top.contains("WRITE"));
            assert!(
                text.lines()
                    .filter(|line| line.contains("rocketmq-admin-cli"))
                    .all(|line| line.ends_with("--help"))
            );
        }
    }
}

#[test]
fn explain_rejects_raw_values_duplicates_conflicts_and_unavailable_paths_without_echo() {
    for args in [
        &["find", " "][..],
        &["explain", "argument-secret-marker", "copyUser"],
        &["explain", "auth", "argument-secret-marker"],
        &["explain", "auth", "updateUser", "--flags=-b,--expect-broker"],
        &["explain", "auth", "reconcile", "--flags=--prune"],
        &["explain", "message", "queryMsgByUniqueKey", "argument-secret-marker"],
        &[
            "explain",
            "message",
            "queryMsgByUniqueKey",
            "--flags=-g=argument-secret-marker",
        ],
        &[
            "explain",
            "message",
            "queryMsgByUniqueKey",
            "--flags=-g,argument-secret-marker",
        ],
        &[
            "explain",
            "message",
            "queryMsgByUniqueKey",
            "--flags=--argument-secret-marker",
        ],
        &["explain", "message", "queryMsgByUniqueKey", "--flags=-g, --clientId"],
        &["explain", "message", "queryMsgByUniqueKey", "--flags="],
        &["explain", "message", "queryMsgByUniqueKey", "--flags=-g,,-d"],
        &["explain", "message", "queryMsgByUniqueKey", "--flags=-d,"],
        &[
            "explain",
            "message",
            "queryMsgByUniqueKey",
            "--flags=-g,--consumerGroup",
        ],
        &["explain", "message", "queryMsgByUniqueKey", "--flags=--dryRun"],
        &["explain", "broker", "updateBrokerConfig", "--flags=--dryRun,--dry-run"],
        &["explain", "broker", "updateBrokerConfig", "--flags=-b,--clusterName"],
        &["explain", "broker", "updateBrokerConfig", "--flags=-v,--property"],
        &[
            "explain",
            "broker",
            "setCommitLogReadAheadMode",
            "--flags=--enable,--show-only",
        ],
        &["explain", "controller", "electMaster", "--flags=-bn,--brokerName"],
        &["explain", "consumer", "updateSubGroupList", "--flags=--file,-f"],
        &["explain", "topic", "updateTopicList", "--flags=-b,-c"],
    ] {
        let output = invoke(&[&["--verbose"][..], args].concat(), true);
        assert_eq!(output.status.code(), Some(64), "{args:?}");
        assert!(output.stdout.is_empty());
        assert!(String::from_utf8_lossy(&output.stderr).contains("core.argument.invalid"));
    }
}

#[test]
fn explain_accepts_aliases_and_partial_selections_without_inferring_values() {
    for (group, command, flags, expected) in [
        ("auth", "listUsers", "--verbose", "auth listUser"),
        ("auth", "updateUser", "-c,--expect-broker", "masters and replicas"),
        ("auth", "reconcile", "--yes", "No writes"),
        ("auth", "reconcile", "--apply", "WRITE"),
        ("auth", "reconcile", "--apply,--prune", "May delete"),
        ("controller", "electMaster", "-bn", "WRITE"),
        ("consumer", "updateSubGroupList", "--file", "WRITE"),
        ("consumer", "consumer", "-i", "READ"),
        ("consumer", "consumerStatus", "-g", "LOCAL FILE"),
        ("message", "printMessage", "--printBody", "boolean value"),
        ("topic", "updateTopicList", "--dry-run", "LOCAL"),
        ("broker", "updateBrokerConfig", "--dry-run,--yes", "READ"),
        ("broker", "cleanExpiredCQ", "--dryRun,-b", "LOCAL"),
        ("broker", "cleanExpiredCQ", "--dryRun,-b,-t", "READ"),
        ("broker", "cleanExpiredCQ", "-t", "Broker-wide"),
        ("broker", "setCommitLogReadAheadMode", "--show-only", "READ"),
        ("broker", "setCommitLogReadAheadMode", "--disable", "WRITE"),
        ("export", "exportPopRecord", "-d", "No POP export"),
        ("export", "rocksDBConfigToJson", "-p,--exportFile", "LOCAL FILE"),
        ("export", "rocksDBConfigToJson", "-p,-b", "EXPORT"),
        ("export", "rocksDBConfigToJson", "-p,--namesrvAddr", "EXPORT"),
        ("cluster", "clusterRT", "--verbose", "SEND"),
    ] {
        local_success(&["explain", group, command, &format!("--flags={flags}")], expected);
    }
}

#[test]
fn explain_warns_when_blank_values_can_expand_the_read_scope() {
    for flags in ["--flags=-g", "--flags=--groupName,-t"] {
        let text = catalog_output(&["explain", "consumer", "consumerProgress", flags]);
        assert!(
            text.contains("nonblank") && text.contains("blank -g can scan groups"),
            "{text}"
        );
    }
    for command in ["consumer", "consumerStatus"] {
        local_success(
            &["explain", "consumer", command, "--flags=-i"],
            "blank -i can query all clients",
        );
    }
}

#[test]
fn explain_includes_local_overwrite_when_remote_addresses_may_be_blank() {
    for flags in [
        "--flags=-b,-p,-t,-e",
        "--flags=-n,-p,-t,-e",
        "--flags=--namesrvAddr,--brokerAddr,-p,-t,--exportFile",
    ] {
        let text = catalog_output(&["explain", "export", "rocksDBConfigToJson", flags]);
        for detail in [
            "broker export",
            "remote addresses are blank",
            "read local RocksDB",
            "nonblank -e can overwrite a JSON file",
        ] {
            assert!(text.contains(detail), "{text}");
        }
    }
}

#[test]
fn explain_order_config_distinguishes_read_and_write_methods_without_accepting_values() {
    let text = catalog_output(&["explain", "topic", "updateOrderConf", "--flags=-m"]);
    assert!(text.contains("get reads") && text.contains("put and delete change"));
    assert_eq!(
        invoke(&["explain", "topic", "updateOrderConf", "--flags=-m=get"], true)
            .status
            .code(),
        Some(64)
    );
}

#[test]
fn bash_completion_transitions_reach_nested_options_and_values() {
    let script = catalog_output(&["--generate-completion", "bash"]);
    assert!(script.contains("_rocketmq__admin__cli()"));
    assert!(script.lines().any(
        |line| line.trim_start().starts_with("complete -F _rocketmq__admin__cli ")
            && line.ends_with(" rocketmq-admin-cli")
    ));
    let cases = script
        .lines()
        .map(str::trim)
        .filter_map(|line| line.strip_suffix(')'))
        .collect::<std::collections::BTreeSet<_>>();
    for transition in script.lines().map(str::trim).filter_map(|line| {
        line.strip_prefix("cmd=\"")
            .and_then(|s| s.strip_suffix('"'))
            .filter(|name| !name.is_empty())
    }) {
        assert!(cases.contains(transition), "No case for {transition}");
    }
    assert!(cases.contains("rocketmq__admin__cli__subcmd__message,printMessage"));
    assert!(cases.contains("rocketmq__admin__cli__subcmd__release__subcmd__checkpoint,create-set"));
    let mut topic = script
        .lines()
        .map(str::trim)
        .skip_while(|line| *line != "rocketmq__admin__cli__subcmd__topic__subcmd__updateTopic)")
        .skip(1)
        .take_while(|line| !line.starts_with("rocketmq__admin__cli"));
    assert!(topic.any(|line| line == "--perm)"));
    assert!(topic.next().unwrap().contains("compgen -W \"2 4 6\""));
}

#[test]
fn discovery_closed_stdout_reports_one_sanitized_io_error() {
    for args in [
        &["find", "lag"][..],
        &["explain", "message", "queryMsgByUniqueKey", "--flags=-g,-d"],
        &["--generate-completion", "bash"],
        &["--generate-completion", "fish"],
        &["--generate-completion", "zsh"],
        &["--generate-completion", "powershell"],
    ] {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"))
            .args(args)
            .stdout(writer)
            .env("rocketmq.serialize.type", "invalid-serialization-marker")
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(70), "{args:?}");
        assert_eq!(
            String::from_utf8_lossy(&output.stderr).trim(),
            "ERROR core.io.failed: I/O operation failed",
            "{args:?}"
        );
    }
}
