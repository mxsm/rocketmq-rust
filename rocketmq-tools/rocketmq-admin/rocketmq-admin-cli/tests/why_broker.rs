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

//! Exercise the preview executable against a NameServer, two instances of
//! the selected Broker and an unrelated master that must never be contacted.

use std::cell::{Cell, RefCell};
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Pair,
    ReplicaUnavailable,
    MasterOnly,
    UnmeasuredActivity(Option<&'static str>),
    ReplicaOnly,
    Missing,
    #[cfg(unix)]
    Pinned,
}

fn response(body: Value) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
}

fn runtime(case: Case) -> RemotingCommand {
    let mut table = json!({
        "sreDiagnosticsSchemaVersion":"rocketmq.broker-diagnostics.v1",
        "brokerReady":"true", "brokerShutdown":"false",
        "brokerRegistrationAccepting":"true", "brokerRegistrationConfigured":"true",
        "storeWriteable":"true", "storeLastFlushError":"false", "storeOsPageCacheBusy":"false",
        "storeTransientPoolDeficient":"false", "storeDispatchBehindBytes":"0", "storeShutdown":"false",
        "storeHaPendingRequestCount":"0", "storeHaPendingOldestWaitMillis":"0",
        "storeSyncFlushQueueDepth":"0", "storeSyncFlushTimeoutTotal":"0", "storeSyncFlushOldestWaitMillis":"0",
        "recoveryReportAvailable":"true", "recoveryFailedPhaseCount":"0",
        "backgroundIndexRebuildState":"idle", "backgroundIndexRebuildEffectiveEnable":"false",
        "backgroundIndexRebuildGrayMode":"false", "backgroundIndexRebuildCurrentSafeOffset":"0",
        "backgroundIndexRebuildTargetOffset":"0", "backgroundIndexRebuildBacklogBytes":"0",
        "backgroundIndexRebuildRebuiltBytes":"0", "backgroundIndexRebuildRebuiltMessages":"0",
        "backgroundIndexRebuildFailureCount":"0", "backgroundIndexRebuildBytesPerSecond":"0",
        "secretAccessKey":"runtime-secret-marker"
    });
    let active = match case {
        Case::MasterOnly => Some("false"),
        Case::UnmeasuredActivity(value) => {
            // An unknown activity flag must not discard independent measurements.
            table["storeWriteable"] = "false".into();
            value
        }
        _ => Some("true"),
    };
    if let Some(value) = active {
        table["brokerActive"] = value.into();
    }
    response(json!({"table":table}))
}

fn config(threads: u32) -> RemotingCommand {
    let mut reply = RemotingCommand::create_success_response_command().set_body(format!(
        "sendMessageThreadPoolNums={threads}\npullMessageThreadPoolNums=32\nflushDelayOffsetInterval=10000\n\
         maxClientEventCount=100\naccessKey=config-secret-marker\n"
    ));
    reply.add_ext_field("configGeneration", "7");
    reply
}

#[cfg(unix)]
struct Pins(std::path::PathBuf);

#[cfg(unix)]
impl Pins {
    fn new(nameserver: std::net::SocketAddr, master: &str, other: &str) -> Self {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;

        let path = std::env::temp_dir().join(format!("why-broker-{}.toml", uuid::Uuid::new_v4()));
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .unwrap();
        let pins = Self(path);
        writeln!(
            file,
            r#"[contexts.east]
expected_cluster = "East"
nameserver = "{nameserver}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{master}", broker-b = "{other}" }}"#
        )
        .unwrap();
        pins
    }
}

#[cfg(unix)]
impl Drop for Pins {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

async fn run(case: Case, args: &[&str], exit: i32, expected: &[(u8, i32)]) -> Value {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master_addr = master.local_addr().unwrap().to_string();
    let replica_addr = replica.local_addr().unwrap().to_string();
    let other_addr = other.local_addr().unwrap().to_string();
    let nameserver = ns.local_addr().unwrap();

    let mut cli = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    cli.kill_on_drop(true)
        .args(["why", "broker/broker-a", "--output", "json", "--all"])
        .args(args)
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("NAMESRV_ADDR")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    #[cfg(unix)]
    let pins;
    match case {
        #[cfg(unix)]
        Case::Pinned => {
            pins = Pins::new(nameserver, &master_addr, &other_addr);
            cli.args(["--context", "east", "--context-file"]).arg(&pins.0);
        }
        _ => {
            cli.arg("-n").arg(nameserver.to_string());
        }
    }

    let discovered = Cell::new(false);
    let inventory = |request: RemotingCommand| {
        assert_eq!(request.code(), 106);
        assert!(!discovered.replace(true), "duplicate discovery");
        let broker = |name: &str, addresses: Value| {
            json!({
                "cluster":"East", "brokerName":name, "brokerAddrs":addresses, "enableActingMaster":false
            })
        };
        let mut brokers = json!({"broker-b":broker("broker-b", json!({"0":other_addr}))});
        if case != Case::Missing {
            let addresses = match case {
                Case::MasterOnly | Case::UnmeasuredActivity(_) => json!({"0":master_addr}),
                Case::ReplicaOnly => json!({"1":replica_addr}),
                _ => json!({"0":master_addr,"1":replica_addr}),
            };
            brokers["broker-a"] = broker("broker-a", addresses);
        }
        let names = brokers.as_object().unwrap().keys().collect::<Vec<_>>();
        response(json!({"clusterAddrTable":{"East":names},"brokerAddrTable":brokers}))
    };
    let calls = RefCell::new(Vec::new());
    let read = |id: u8, request: RemotingCommand| {
        calls.borrow_mut().push((id, request.code()));
        match request.code() {
            28 if id == 1 && case == Case::ReplicaUnavailable => RemotingCommand::create_response_command_with_code(1),
            28 => runtime(case),
            26 => config(if case == Case::Pair && id == 1 { 32 } else { 16 }),
            907 if id == 0 => response(json!(HARuntimeInfo {
                master: true,
                ..Default::default()
            })),
            code => panic!("unexpected Broker RPC {code} on instance {id}"),
        }
    };
    let output = tokio::select! {
        output = cli.output() => output.unwrap(),
        _ = loopback::serve(&ns, inventory) => unreachable!(),
        _ = loopback::serve(&master, |request| read(0, request)) => unreachable!(),
        _ = loopback::serve(&replica, |request| read(1, request)) => unreachable!(),
        _ = other.accept() => panic!("contacted unrelated broker-b"),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("why broker did not finish"),
    };
    for stream in [&output.stdout, &output.stderr] {
        let text = String::from_utf8_lossy(stream);
        for forbidden in [
            "secret-marker",
            "sensitive-remote-detail",
            &master_addr,
            &replica_addr,
            &other_addr,
        ] {
            assert!(!text.contains(forbidden), "leaked {forbidden}");
        }
    }
    assert!(discovered.get(), "{case:?} {output:?}");
    assert_eq!(calls.into_inner(), expected, "{case:?} {output:?}");
    assert_eq!(output.status.code(), Some(exit), "{case:?} {output:?}");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(report["schema"], "rocketmq.admin/v1");
    assert_eq!(report["operation"], "why");
    assert_eq!(report["exitCode"], exit);
    if exit != 64 {
        assert_eq!(report["data"]["broker"], "broker-a");
    }
    report
}

fn causes(report: &Value) -> Vec<&str> {
    report["data"]["causes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["rule"].as_str().unwrap())
        .collect()
}

fn assert_unknown(report: &Value, rule: &str) {
    let unknown = report["unknown"].as_array().unwrap();
    assert!(unknown.iter().any(|row| row["subject"] == rule), "{rule}: {report}");
}

const PAIR: &[(u8, i32)] = &[(0, 28), (0, 26), (1, 28), (1, 26), (0, 907)];

#[tokio::test]
async fn one_runtime_read_per_instance_and_one_master_ha_read_fit_the_exact_budget() {
    let report = run(Case::Pair, &["--max-calls", "6"], 0, PAIR).await;
    assert_eq!(report["status"], "complete");
    assert_eq!(report["unknown"], json!([]));
    assert_eq!(causes(&report), ["no_in_sync_replica", "config_inconsistent"]);
    assert_eq!(report["data"]["ruledOutTotal"], 8);
    assert_eq!(report["data"]["ruledOut"].as_array().unwrap().len(), 8);

    let short = run(Case::Pair, &["--max-calls", "5"], 64, &[]).await;
    assert_eq!(short["status"], "invalid");
}

#[tokio::test]
async fn single_instances_skip_config_and_only_a_registered_master_has_an_ha_view() {
    let master = run(Case::MasterOnly, &["--max-calls", "3"], 0, &[(0, 28), (0, 907)]).await;
    assert_eq!(master["status"], "complete");
    assert_eq!(causes(&master), ["broker_instance_inactive", "broker_not_ready"]);

    let replica = run(Case::ReplicaOnly, &["--max-calls", "2"], 70, &[(1, 28)]).await;
    assert_eq!(replica["status"], "partial");
    assert_eq!(causes(&replica), ["master_missing"]);
    assert_eq!(replica["unknown"][0]["subject"], "sync_replication_stalled");
}

#[tokio::test]
async fn missing_name_is_a_finding_from_discovery_alone() {
    let report = run(Case::Missing, &["--max-calls", "1"], 0, &[]).await;
    assert_eq!(report["status"], "complete");
    assert_eq!(causes(&report), ["target_not_found"]);
    assert_eq!(report["data"]["ruledOutTotal"], 0);
    assert_eq!(report["next"][0]["argv"][1], "ls");
    assert_eq!(report["next"][0]["argv"][2], "brokers");
}

#[tokio::test]
async fn failed_runtime_is_unknown_and_fail_on_cause_takes_precedence_over_partial() {
    for (args, exit) in [(&[][..], 70), (&["--fail-on", "cause"][..], 1)] {
        let report = run(Case::ReplicaUnavailable, args, exit, PAIR).await;
        assert_eq!(report["status"], "partial");
        assert_eq!(causes(&report), ["no_in_sync_replica"]);
        assert_unknown(&report, "broker_instance_inactive");
    }
}

#[tokio::test]
async fn absent_or_invalid_activity_is_unknown_but_does_not_hide_a_store_failure() {
    for value in [None, Some("invalid")] {
        let report = run(Case::UnmeasuredActivity(value), &[], 70, &[(0, 28), (0, 907)]).await;
        assert_eq!(report["status"], "partial");
        assert_eq!(causes(&report), ["store_not_writeable"]);
        assert_unknown(&report, "broker_instance_inactive");
        assert_unknown(&report, "broker_not_ready");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn registered_context_reads_only_the_selected_pinned_master() {
    let report = run(Case::Pinned, &["--max-calls", "4"], 70, &[(0, 28), (0, 26), (0, 907)]).await;
    assert_eq!(report["scope"]["context"], "east");
    assert_eq!(report["status"], "partial");
    assert_eq!(causes(&report), ["no_in_sync_replica"]);
    assert_unknown(&report, "config_inconsistent");
}
