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
    assert_eq!(paths.len(), 102);
    let root = RocketMQCli::command();
    for (domain, command) in paths {
        let leaf = root.find_subcommand(domain).unwrap().find_subcommand(command).unwrap();
        assert_eq!(leaf.get_name(), command);
    }
}
