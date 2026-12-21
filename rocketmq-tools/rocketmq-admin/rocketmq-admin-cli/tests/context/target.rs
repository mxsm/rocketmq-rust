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

//! Exercise the preview in a separate process so no test changes its own environment.
use std::process::{Command, Output};

use serde_json::{Value, json};

use super::{Fixture, REFERENCES, example, verify};

fn preview(fixture: &Fixture) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    command
        .arg("--show-target")
        .env("HOME", &fixture.home)
        .env("USERPROFILE", &fixture.home)
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("NAMESRV_ADDR")
        .env_remove("rocketmq.namesrv.addr")
        .env_remove("rocketmq.rocketmq-namesrv.addr")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE")
        .env("ROCKETMQ_ACL_ACCESS_KEY", "legacy-secret-marker")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY");
    command
}

fn document(output: Output, code: i32) -> Value {
    assert!(output.stderr.is_empty(), "{output:?}");
    let text = verify(output, code);
    for forbidden in [
        "127.0.0.1",
        "example.test",
        "sensitive-remote-detail",
        ".config",
        "secret-marker",
    ] {
        assert!(!text.contains(forbidden), "{text}");
    }
    serde_json::from_str(&text).unwrap()
}

#[test]
fn named_targets_are_local_and_keep_the_legacy_context_file_unchanged() {
    let contents = example().replace("disabled", "required") + REFERENCES;
    let fixture = Fixture::new(&contents);
    let expected = json!({"context":"east-test","cluster":"EastTestCluster","registered":true});
    for args in [
        &["east-test:group/orders/config"][..],
        &["east-test:"],
        &["--context", "east-test"],
        &[
            "east-test:topic/Orders",
            "--context",
            "east-test",
            "--cluster",
            "EastTestCluster",
        ],
    ] {
        let output = preview(&fixture)
            .args(args)
            .args(["--output", "json"])
            .env("ROCKETMQ_ADMIN_CONTEXT", "shadow-secret-marker")
            .env("NAMESRV_ADDR", "invalid-secret-marker")
            .env("rocketmq.serialize.type", "broken-remote")
            .output()
            .unwrap();
        assert_eq!(document(output, 0)["scope"], expected);
    }
    let output = preview(&fixture)
        .env("ROCKETMQ_ADMIN_CONTEXT", "east-test")
        .env("NAMESRV_ADDR", "invalid-secret-marker")
        .output()
        .unwrap();
    let text = verify(output, 0);
    let first = text.lines().next().unwrap();
    assert!(
        first.contains("east-test") && first.contains("EastTestCluster"),
        "{text}"
    );
    assert_eq!(std::fs::read_to_string(&fixture.file).unwrap(), contents);
    verify(fixture.show().output().unwrap(), 0);
}

#[test]
fn missing_selection_lists_only_validated_names_and_respects_explicit_files() {
    let two = example()
        + &example()
            .replace("east-test", "a-west")
            .replace("EastTestCluster", "WestCluster");
    let file = Fixture::new(&two);
    let other = Fixture::new(&example());
    let output = preview(&other).arg("--context-file").arg(&file.file).output().unwrap();
    let err = String::from_utf8(output.stderr.clone()).unwrap();
    assert!(verify(output, 64).is_empty());
    assert!(
        err.contains("a-west, east-test") && err.contains("--context") && err.contains("-n"),
        "{err}"
    );
    assert!(!err.contains("Cluster") && !err.contains("example.test"));
    let json = document(preview(&file).arg("--output=json").output().unwrap(), 64);
    assert!(json["error"].as_str().unwrap().contains("a-west, east-test"));

    // The same parser must validate every definition before publishing any name.
    let invalid = Fixture::new(&(two + "\nsecret_marker = \"secret-marker\"\n"));
    let output = preview(&invalid).output().unwrap();
    assert!(!String::from_utf8_lossy(&output.stderr).contains("east-test"));
    verify(output, 64);
    let unknown = Fixture::new(&("default = \"east-test\"\n".to_owned() + &example()));
    verify(preview(&unknown).arg("east-test:").output().unwrap(), 64);
}

#[test]
fn explicit_conflicts_and_unusable_sources_never_fall_back() {
    let file = Fixture::new(&example());
    for args in [
        &["--context", "east-test", "-n", "127.0.0.1:1"][..],
        &["east-test:", "--context", "unknown-secret-marker"],
        &["east-test:topic/Orders", "-n", "127.0.0.1:1"],
        &["--context", "east-test", "--cluster", "Other"],
        &["--context", "secret-marker"],
        &["--context", ""],
        &["-n", ""],
        &["-n", "secret-marker"],
        &["-n", "127.0.0.1:9876;secret-marker"],
        &["-n", "ns.example.test:9876;NS.example.test:9876"],
        &["-n", "127.0.0.1:1;127.0.0.1:01"],
        &["group/secret-marker:config"],
        &["--unknown-secret-marker"],
    ] {
        let output = preview(&file)
            .args(args)
            .env("ROCKETMQ_ADMIN_CONTEXT", "east-test")
            .output()
            .unwrap();
        verify(output, 64);
    }
    for invalid in ["unknown-secret-marker", ""] {
        let output = preview(&file)
            .env("ROCKETMQ_ADMIN_CONTEXT", invalid)
            .env("NAMESRV_ADDR", "127.0.0.1:1")
            .output()
            .unwrap();
        verify(output, 64);
    }
}

#[test]
fn rejected_arguments_respect_json_output_without_echoing_input() {
    let file = Fixture::new(&example());
    for args in [
        &["--unknown-secret-marker", "--output", "json"][..],
        &["--output=json", "--unknown-secret-marker"],
    ] {
        let error = document(preview(&file).args(args).output().unwrap(), 64);
        assert!(error["error"].as_str().unwrap().contains("--help"));
    }
}

async fn run_discovery(via_env: bool, clusters: &[&str], args: &[&str]) -> Output {
    use tokio::net::TcpListener;
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shadow = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ns.local_addr().unwrap().to_string();
    let fixture = Fixture::new(&example());
    let mut child = preview(&fixture);
    child.args(args);
    if via_env {
        child.env("NAMESRV_ADDR", &addr);
    } else {
        child
            .args(["-n", &addr])
            .env("ROCKETMQ_ADMIN_CONTEXT", "east-test")
            .env("NAMESRV_ADDR", shadow.local_addr().unwrap().to_string());
    }
    let mut child = tokio::process::Command::from(child);
    child.kill_on_drop(true);
    let mut seen = vec![];
    let table: serde_json::Map<_, _> = clusters.iter().map(|s| (s.to_string(), json!(["broker-a"]))).collect();
    let output = tokio::select! {
        biased;
        _ = shadow.accept() => panic!("connected to a shadowed endpoint"),
        _ = super::loopback::serve(&ns, &mut seen, false, |request| {
            assert_eq!(request,106);
            Some((0,json!({"clusterAddrTable":table,"brokerAddrTable":{}})))
        }) => unreachable!(),
        out = child.output() => out.unwrap(),
        _ = tokio::time::sleep(std::time::Duration::from_secs(15)) => panic!("target selection stalled"),
    };
    assert_eq!(seen, [106], "{output:?}");
    output
}

async fn discover(via_env: bool, clusters: &[&str], args: &[&str], code: i32) -> Value {
    let args = [args, &["--output", "json"]].concat();
    document(run_discovery(via_env, clusters, &args).await, code)
}

#[tokio::test]
async fn ad_hoc_targets_require_an_exact_cluster_and_never_claim_registration() {
    let table = verify(run_discovery(false, &["East"], &[]).await, 0);
    let first = table.lines().next().unwrap();
    assert!(first.contains("ad-hoc") && first.contains("read-only") && first.contains("East"));
    let expected = json!({"context":null,"cluster":"East","registered":false});
    assert_eq!(discover(true, &["East"], &[], 0).await["scope"], expected);
    assert_eq!(
        discover(false, &["West", "East"], &["--cluster", "East"], 0).await["scope"],
        expected
    );
    let ambiguous = discover(false, &["West", "East"], &[], 64).await;
    let hint = ambiguous["error"].as_str().unwrap();
    assert!(hint.contains("East, West") && hint.contains("--cluster"), "{hint}");
    discover(true, &["East"], &["--cluster", "secret-marker"], 64).await;
    discover(false, &[], &[], 64).await;
    discover(false, &["East", "secret-marker\n"], &[], 70).await;
}

/// The NameServer is the only peer. A Broker must never be contacted.
async fn query_inventory(inventory: &Value, args: &[&str]) -> Output {
    let ns = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = ns.local_addr().unwrap().to_string();
    let mut child = tokio::process::Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    child
        .kill_on_drop(true)
        .args(args)
        .args(["-n", &addr, "--output", "json"])
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT");
    let mut seen = vec![];
    let output = tokio::select! {
        _ = super::loopback::serve(&ns, &mut seen, false, |request| {
            assert_eq!(request,106);
            Some((0,inventory.clone()))
        }) => unreachable!(),
        out = child.output() => out.unwrap(),
        _ = tokio::time::sleep(std::time::Duration::from_secs(15)) => panic!("broker inventory stalled"),
    };
    assert_eq!(seen, [106], "{output:?}");
    output
}

#[tokio::test]
async fn an_ad_hoc_listing_shows_the_broker_that_lost_its_master() {
    let broker = |name, id: &str, endpoint| {
        json!({
            "cluster":"East", "brokerName":name, "brokerAddrs":{(id):endpoint}, "enableActingMaster":false
        })
    };
    let inventory = |a_id| {
        json!({
            "clusterAddrTable":{"East":["a", "b"]},
            "brokerAddrTable":{
                "a":broker("a", a_id, "127.0.0.1:10911"),
                "b":broker("b", "1", "127.0.0.1:20911")
            }
        })
    };
    // The same holds when no Broker has a master left.
    for (a_id, lost) in [("0", 1), ("1", 2)] {
        let output = query_inventory(&inventory(a_id), &["ls", "brokers"]).await;
        let listed: Value = serde_json::from_str(&verify(output, 70)).unwrap();
        assert_eq!(listed["status"], "partial");
        assert_eq!(listed["data"]["rows"].as_array().unwrap().len(), 2);
        let unknown = listed["unknown"].as_array().unwrap();
        assert_eq!(unknown.len(), lost);
        // Without a filter there are no fields to miss, but the row is not OK.
        assert_eq!(listed["data"]["matched"], 2 - lost);
        assert!(unknown.iter().all(|item| item["reason"] == "No master is registered"));
        assert_eq!(listed["next"].as_array().unwrap().len(), usize::from(lost == 1));
    }
    // A total without that Broker would look complete. Point to the listing.
    let refused = document(query_inventory(&inventory("0"), &["ls", "groups"]).await, 70);
    assert!(refused["error"].as_str().unwrap().contains("ls brokers"), "{refused}");
}

#[tokio::test]
async fn ad_hoc_brokers_reuse_one_discovery_and_respect_cluster_selection() {
    let broker = |cluster, name, endpoint| {
        json!({
            "cluster":cluster, "brokerName":name, "brokerAddrs":{"0":endpoint}, "enableActingMaster":false
        })
    };
    let inventory = json!({
        "clusterAddrTable":{"East":["a"], "West":["b"]},
        "brokerAddrTable":{
            "a":broker("East", "a", "127.0.0.1:10911"),
            "b":broker("West", "b", "127.0.0.1:20911")
        }
    });
    for (selection, code) in [(&["--cluster", "East"][..], 0), (&[][..], 64)] {
        let args = [&["ls", "brokers", "--max-calls", "1"][..], selection].concat();
        let output = query_inventory(&inventory, &args).await;
        let reply: Value = serde_json::from_str(&verify(output, code)).unwrap();
        if code == 0 {
            assert_eq!(
                reply["scope"],
                json!({"context":null,"cluster":"East","registered":false})
            );
            let rows = reply["data"]["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0]["address"], "broker/a");
        } else {
            assert!(reply["error"].as_str().unwrap().contains("--cluster"));
        }
    }
}
