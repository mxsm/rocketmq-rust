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

//! Exercise discovery through the installed parser, without a live cluster.

use std::io::ErrorKind;
use std::net::TcpListener;
use std::process::Command;

use serde_json::Value;

fn offline(args: &[&str]) -> String {
    let nameserver = TcpListener::bind("127.0.0.1:0").unwrap();
    nameserver.set_nonblocking(true).unwrap();
    let endpoint = nameserver.local_addr().unwrap().to_string();
    let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
        .args(args)
        .env("NAMESRV_ADDR", &endpoint)
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env("ROCKETMQ_ADMIN_CONTEXT", "private-context-marker")
        .env("ROCKETMQ_ACL_ACCESS_KEY", "private-credential-marker")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .output()
        .unwrap();
    assert_eq!(nameserver.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    assert_eq!(output.status.code(), Some(0), "{args:?} {output:?}");
    assert!(output.stderr.is_empty());
    let text = String::from_utf8(output.stdout).unwrap();
    for hidden in [
        &endpoint[..],
        "private-context-marker",
        "private-credential-marker",
        "__complete",
    ] {
        assert!(!text.contains(hidden));
    }
    text
}

fn catalog() -> Value {
    let mut report: Value = serde_json::from_str(&offline(&["catalog", "--output", "json"])).unwrap();
    assert_eq!(report["schema"], "rocketmq.admin/v1");
    assert_eq!(report["operation"], "catalog");
    assert_eq!(report["status"], "local");
    assert_eq!(report["exitCode"], 0);
    report["data"].take()
}

fn named<'a>(items: &'a Value, name: &str) -> &'a Value {
    items
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["name"] == name)
        .unwrap_or_else(|| panic!("missing {name}"))
}

fn has_flag(command: &Value, flag: &str) -> bool {
    command["arguments"]
        .as_array()
        .unwrap()
        .iter()
        .any(|arg| arg["flags"].as_array().unwrap().iter().any(|value| value == flag))
}

#[test]
fn discovery_lists_public_arguments_effects_and_status_codes() {
    let data = catalog();
    for flag in ["--show-target", "--generate-completion", "--version", "--verbose"] {
        assert!(has_flag(&data, flag), "{flag}");
    }
    for name in ["ls", "get", "refs", "why"] {
        let verb = named(&data["verbs"], name);
        assert_eq!(verb["effect"], "read");
        let at = named(&verb["arguments"], "at");
        assert_eq!(at["flags"], serde_json::json!(["--at"]));
        assert_eq!(at["takesValue"], true);
        assert_eq!(at["required"], false);
        for flag in ["--output", "--allow-unknown", "--max-calls", "-n", "--namesrvAddr"] {
            assert!(has_flag(verb, flag), "{name} {flag}");
        }
    }
    let ls = named(&data["verbs"], "ls");
    assert!(has_flag(ls, "--where"));
    assert_eq!(named(&ls["arguments"], "kind")["required"], true);
    let why = named(&data["verbs"], "why");
    assert_eq!(named(&why["arguments"], "address")["required"], true);
    let help = offline(&["why", "--help"]);
    for target in ["group/", "broker/", "cluster/", "msg/"] {
        assert!(help.contains(target), "{target}");
    }
    for flag in ["--topic", "--group", "--all", "--fail-on", "--cluster", "--at"] {
        assert!(has_flag(why, flag), "{flag}");
        assert!(help.contains(flag), "{flag}");
    }
    assert!(!has_flag(why, "--apply"));
    for name in ["catalog", "completion"] {
        assert_eq!(named(&data["verbs"], name)["effect"], "local");
    }
    assert_eq!(named(&data["verbs"], "mqadmin-rs")["effect"], "compatibility");
    assert_eq!(data["defaultMaxCalls"], 200);
    assert_eq!(data["exitCodes"]["0"], "success");
    assert!(data["exitCodes"]["1"].as_str().unwrap().contains("--fail-on cause"));
    assert!(data["exitCodes"]["70"].as_str().unwrap().contains("unknown"));
    assert_eq!(data["exitCodes"]["77"], "denied");
}

#[test]
fn undo_uses_the_recorded_scope_and_offers_only_guarded_changes() {
    let data = catalog();
    let undo = named(&data["verbs"], "undo");
    let help = offline(&["undo", "--help"]);
    assert_eq!(undo["effect"], "write");
    assert_eq!(named(&undo["arguments"], "address")["required"], true);
    for flag in [
        "--context",
        "--cluster",
        "--context-file",
        "--step",
        "--apply",
        "--expect",
        "--note",
        "--max-calls",
        "--output",
    ] {
        assert!(has_flag(undo, flag) && help.contains(flag), "{flag}");
    }
    for flag in ["-n", "--broker", "--at", "--allow-unknown", "--force"] {
        assert!(!has_flag(undo, flag), "{flag}");
    }
}

#[test]
fn set_advertises_conditional_execution_and_requires_a_registered_context() {
    let data = catalog();
    let set = named(&data["verbs"], "set");
    let help = offline(&["set", "--help"]);
    assert_eq!(set["effect"], "write");
    for positional in ["address", "fields"] {
        assert_eq!(named(&set["arguments"], positional)["required"], true);
    }
    for flag in [
        "--context",
        "--context-file",
        "--cluster",
        "--topic",
        "--review",
        "--broker",
        "--rehearse",
        "--apply",
        "--expect",
        "--note",
        "--max-calls",
        "--output",
    ] {
        assert!(has_flag(set, flag) && help.contains(flag), "{flag}");
    }
    for flag in ["-n", "--namesrvAddr", "--at", "--allow-unknown"] {
        assert!(!has_flag(set, flag), "{flag}");
        assert!(!help.split_whitespace().any(|word| word == flag), "{flag}");
    }
    for term in [
        "FIELD=VALUE",
        "message-type",
        "retry-max-times",
        "broker-permission",
        "pop-share-queue-num",
        "offset=",
        "GROUP DIGEST",
    ] {
        assert!(help.contains(term), "{term}");
    }
}

#[test]
fn lab_starts_a_local_cluster_from_registered_objects_without_live_write_flags() {
    let data = catalog();
    let lab = named(&data["verbs"], "lab");
    assert_eq!(lab["effect"], "write");
    let help = offline(&["lab", "--help"]);
    for flag in [
        "--from",
        "--context",
        "--context-file",
        "--cluster",
        "--broker",
        "--max-calls",
        "--output",
    ] {
        assert!(has_flag(lab, flag) && help.contains(flag), "{flag}");
    }
    assert_eq!(named(&lab["arguments"], "from")["required"], true);
    for flag in ["-n", "--at", "--apply", "--expect", "--rehearse"] {
        assert!(!has_flag(lab, flag), "{flag}");
    }
    let overview = offline(&["--help"]);
    assert!(overview.contains("rocketmq-rs lab --from prod:topic/Orders,prod:group/orders"));
    assert!(overview.contains("perm=4 --rehearse"));
    assert!(offline(&["ls", "--help"]).contains("rocketmq-rs ls topics --on lab:"));
}

#[test]
fn diff_is_a_read_with_a_required_left_source_and_distinct_exit_codes() {
    let data = catalog();
    let diff = named(&data["verbs"], "diff");
    assert_eq!(diff["effect"], "read");
    assert_eq!(named(&diff["arguments"], "address")["required"], true);
    let help = offline(&["diff", "--help"]);
    for flag in [
        "--from",
        "--to",
        "--at",
        "--output",
        "--max-calls",
        "--context",
        "-n",
        "--cluster",
    ] {
        assert!(has_flag(diff, flag), "{flag}");
        assert!(help.contains(flag), "{flag}");
    }
    for flag in ["--allow-unknown", "--apply"] {
        assert!(!has_flag(diff, flag), "{flag}");
    }
    for flag in ["--from", "--to", "--at"] {
        let argument = diff["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .find(|arg| arg["flags"].as_array().unwrap().iter().any(|value| value == flag))
            .unwrap();
        assert_eq!(argument["required"], flag == "--from", "{flag}");
        assert_eq!(argument["takesValue"], true, "{flag}");
    }
    assert!(data["exitCodes"]["1"].as_str().unwrap().contains("differences"));
    assert!(data["exitCodes"]["70"].as_str().unwrap().contains("cannot compare"));
    let overview = offline(&["--help"]);
    assert!(overview.contains("rocketmq-rs diff <ADDRESS> --from SOURCE"));
    assert!(overview.contains("context:NAME"));
}

#[test]
fn recording_is_a_read_with_a_required_private_destination() {
    let data = catalog();
    let record = named(&data["verbs"], "record");
    assert_eq!(record["effect"], "read");
    let help = offline(&["record", "--help"]);
    for flag in [
        "--every",
        "--keep",
        "--max-size",
        "--once",
        "--group",
        "--cluster",
        "--max-calls",
        "-n",
        "--context",
        "-o",
        "--directory",
    ] {
        assert!(has_flag(record, flag), "{flag}");
        assert!(help.contains(flag), "{flag}");
    }
    assert!(
        record["arguments"]
            .as_array()
            .unwrap()
            .iter()
            .any(|arg| { arg["required"] == true && arg["flags"].as_array().unwrap().iter().any(|flag| flag == "-o") })
    );
    for flag in ["--output", "--apply", "--allow-unknown", "--at"] {
        assert!(!has_flag(record, flag), "{flag}");
    }
}

#[test]
fn pack_is_local_and_requires_a_source_directory_and_destination_file() {
    let data = catalog();
    let record = named(&data["verbs"], "record");
    let pack = named(&record["subcommands"], "pack");
    assert_eq!(pack["effect"], "local");
    let help = offline(&["record", "pack", "--help"]);
    for flag in ["-o", "--output", "--from", "--to", "--redact"] {
        assert!(has_flag(pack, flag), "{flag}");
        assert!(help.contains(flag), "{flag}");
    }
    let arguments = pack["arguments"].as_array().unwrap();
    assert!(
        arguments
            .iter()
            .any(|arg| arg["required"] == true && arg["flags"].as_array().unwrap().is_empty())
    );
    assert!(
        arguments.iter().any(
            |arg| arg["required"] == true && arg["flags"].as_array().unwrap().iter().any(|flag| flag == "--output")
        )
    );
    for flag in [
        "--at",
        "--apply",
        "-n",
        "--context",
        "--every",
        "--directory",
        "--group",
    ] {
        assert!(!has_flag(pack, flag), "{flag}");
    }
    assert!(offline(&["--help"]).contains("rocketmq-rs record pack <DIR> -o <FILE>"));
}

#[test]
fn tail_exposes_a_bounded_live_read_on_topics_and_queues() {
    let data = catalog();
    let tail = named(&data["verbs"], "tail");
    assert_eq!(tail["effect"], "read");
    assert_eq!(named(&tail["arguments"], "address")["required"], true);
    assert_eq!(named(&tail["arguments"], "body")["takesValue"], false);
    assert_eq!(
        named(&tail["arguments"], "output")["values"],
        serde_json::json!(["table", "json"])
    );
    let help = offline(&["tail", "--help"]);
    for flag in [
        "--broker",
        "--queue",
        "--offset",
        "--limit",
        "--body",
        "--from",
        "--to",
        "--output",
        "--max-calls",
        "--context",
        "-n",
        "--cluster",
    ] {
        assert!(has_flag(tail, flag), "{flag}");
        assert!(help.contains(flag), "{flag}");
    }
    for flag in ["--at", "--apply", "--allow-unknown"] {
        assert!(!has_flag(tail, flag), "{flag}");
    }
    let overview = offline(&["--help"]);
    assert!(overview.contains("rocketmq-rs tail topic/NAME"));
    assert!(overview.contains("rocketmq-rs tail queue/NAME@BROKER:ID"));
}

#[test]
fn remote_actions_expose_review_flags_and_distinguish_local_and_preview_only_commands() {
    let data = catalog();
    let verbs = &data["verbs"];
    let run = &named(verbs, "run")["subcommands"];
    for command in [named(verbs, "new"), named(verbs, "rm"), named(run, "send")] {
        assert_eq!(command["effect"], "write");
        for flag in [
            "--apply",
            "--expect",
            "--note",
            "--context",
            "--context-file",
            "--max-calls",
        ] {
            assert!(has_flag(command, flag), "{flag}");
        }
        assert!(!has_flag(command, "-n"));
    }
    assert!(has_flag(named(verbs, "new"), "--like"));
    assert!(has_flag(named(verbs, "rm"), "--even-if-in-use"));
    assert_eq!(named(run, "clean-ops")["effect"], "local");
    for name in ["clean-metadata", "elect"] {
        assert_eq!(named(run, name)["effect"], "read");
    }
    for name in [
        "clean-cq",
        "clean-topics",
        "clean-log",
        "reset-flush-offset",
        "switch-timer",
        "lite-dispatch",
        "send",
        "deliver",
        "send-check",
    ] {
        assert_eq!(named(run, name)["effect"], "write");
    }
}

#[test]
fn polling_verbs_and_the_forwarded_watch_task_have_separate_contracts() {
    let data = catalog();
    let verbs = &data["verbs"];
    for name in ["wait", "watch"] {
        let entries = verbs.as_array().unwrap().iter().filter(|item| item["name"] == name);
        assert_eq!(entries.count(), 1, "{name}");
        let verb = named(verbs, name);
        assert_eq!(verb["effect"], "read");
        assert_eq!(named(&verb["arguments"], "address")["required"], true);
        for flag in ["--output", "--interval", "--max-calls", "--context", "-n"] {
            assert!(has_flag(verb, flag), "{name} {flag}");
        }
        for flag in ["--until", "--hold", "--timeout"] {
            assert_eq!(has_flag(verb, flag), name == "wait", "{name} {flag}");
        }
        for flag in ["--allow-unknown", "--rounds", "--apply", "--at"] {
            assert!(!has_flag(verb, flag), "{name} {flag}");
        }
    }
    let lag = named(&named(verbs, "watch")["subcommands"], "lag");
    assert_eq!(lag["effect"], "compatibility");
    assert!(has_flag(lag, "--rounds"));
    assert_eq!(data["exitCodes"]["75"], "timeout");
    assert_eq!(data["exitCodes"]["130"], "cancelled");
}

#[test]
fn list_columns_match_catalog_for_every_advertised_kind() {
    let data = catalog();
    let ls = named(&data["verbs"], "ls");
    let kinds = named(&ls["arguments"], "kind")["values"].as_array().unwrap();
    assert!(!kinds.is_empty());
    assert_eq!(kinds.len(), data["columns"].as_object().unwrap().len());
    for kind in kinds {
        let name = kind.as_str().unwrap();
        let report: Value = serde_json::from_str(&offline(&["ls", name, "--columns", "--output", "json"])).unwrap();
        assert_eq!(report["data"]["columns"], data["columns"][name], "{name}");
    }
    let groups = &data["columns"]["groups"];
    assert_eq!(named(groups, "lag")["type"], "integer");
    assert_eq!(named(groups, "lag")["reads"][0]["method"], "query_broker_lag (317)");
    assert_eq!(named(groups, "owner")["cost"], "B*O + C");
    assert_eq!(named(&data["columns"]["queues"], "growth")["cost"], "B + B");
    assert_eq!(data["inventory"]["groups"]["plain"][0]["cost"], "B");
    assert_eq!(
        data["inventory"]["groups"]["filtered"],
        data["inventory"]["groups"]["plain"]
    );
}

#[test]
fn table_includes_commands_costs_and_exit_codes() {
    let text = offline(&["catalog"]);
    for item in [
        "--show-target",
        "--allow-unknown",
        "--at",
        "watch lag",
        "group/NAME|broker/NAME|cluster/NAME|msg/ID",
        "record pack",
        "tail",
        "query_broker_lag (317)",
        "B*O + C",
        "denied",
    ] {
        assert!(text.contains(item), "{item}");
    }
}
