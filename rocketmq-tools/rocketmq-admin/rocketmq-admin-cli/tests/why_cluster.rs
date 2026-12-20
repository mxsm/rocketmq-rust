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

//! Real preview client, two advertised clusters. Each test grants a precise
//! set of RPCs and also rejects idle connections to unselected instances.

use std::cell::RefCell;
use std::process::Output;
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_protocol::protocol::body::ha_connection_runtime_info::HAConnectionRuntimeInfo;
use rocketmq_protocol::protocol::body::ha_runtime_info::HARuntimeInfo;
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::process::Command;

#[path = "support/loopback.rs"]
#[expect(dead_code, reason = "the shared command builder targets the other binary")]
mod loopback;

const TARGET: &str = "cluster/prod-a";
type Rpc = (&'static str, i32);
const DISCOVERY: &[Rpc] = &[("ns", 106)];
const ALL: &[Rpc] = &[
    ("a", 28),
    ("a", 907),
    ("b", 28),
    ("b", 907),
    ("ns", 106),
    ("replica", 28),
];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Case {
    Skew,
    Inactive,
    Partial,
    Unmeasured,
    ReplicaOnly,
    Empty,
    /// broker-a keeps only its replica. broker-b is unchanged.
    #[cfg(unix)]
    Lost,
    /// The replica of broker-a became its master, at its own address.
    #[cfg(unix)]
    Promoted,
}

fn command(args: &[&str]) -> Command {
    let mut cli = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"));
    cli.kill_on_drop(true)
        .args(args)
        .env("ROCKETMQ_ADMIN_CEILING", "read")
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("NAMESRV_ADDR")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    cli
}

fn why(target: &str) -> Command {
    command(&["why", target, "--all", "--output", "json"])
}

fn response(body: Value) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&body).unwrap())
}

async fn serve(
    listener: &TcpListener,
    name: &'static str,
    expected: &[Rpc],
    reply: impl Fn(RemotingCommand) -> RemotingCommand,
) {
    if !expected.iter().any(|(peer, _)| *peer == name) {
        let _ = listener.accept().await.unwrap();
        panic!("unexpected connection to {name}");
    }
    loopback::serve(listener, reply).await;
}

struct Cluster {
    ns: TcpListener,
    a: TcpListener,
    replica: TcpListener,
    b: TcpListener,
    other: TcpListener,
}

fn address(listener: &TcpListener) -> String {
    listener.local_addr().unwrap().to_string()
}

impl Cluster {
    async fn new() -> Self {
        async fn bind() -> TcpListener {
            TcpListener::bind("127.0.0.1:0").await.unwrap()
        }
        Self {
            ns: bind().await,
            a: bind().await,
            replica: bind().await,
            b: bind().await,
            other: bind().await,
        }
    }

    fn direct(&self, target: &str) -> Command {
        let mut cli = why(target);
        cli.arg("-n").arg(address(&self.ns));
        cli
    }

    fn inventory(&self, case: Case) -> Value {
        let broker = |cluster: &str, name: &str, addresses: Value| {
            json!({
                "cluster":cluster, "brokerName":name, "brokerAddrs":addresses, "enableActingMaster":false
            })
        };
        let mut brokers = json!({
            "unrelated":broker("prod-b", "unrelated", json!({"0":address(&self.other)}))
        });
        let names = match case {
            Case::Empty => vec![],
            Case::ReplicaOnly => {
                brokers["broker-a"] = broker("prod-a", "broker-a", json!({"1":address(&self.replica)}));
                vec!["broker-a"]
            }
            _ => {
                let addresses = match case {
                    #[cfg(unix)]
                    Case::Lost => json!({"1":address(&self.replica)}),
                    #[cfg(unix)]
                    Case::Promoted => json!({"0":address(&self.replica)}),
                    _ => json!({"0":address(&self.a),"1":address(&self.replica)}),
                };
                brokers["broker-a"] = broker("prod-a", "broker-a", addresses);
                brokers["broker-b"] = broker("prod-a", "broker-b", json!({"0":address(&self.b)}));
                vec!["broker-b", "broker-a"]
            }
        };
        json!({"clusterAddrTable":{"prod-a":names,"prod-b":["unrelated"]},"brokerAddrTable":brokers})
    }

    fn reply(&self, case: Case, rpc: Rpc) -> RemotingCommand {
        match rpc {
            ("ns", 106) => response(self.inventory(case)),
            ("replica", 28) | ("b", 907) if case == Case::Partial => {
                RemotingCommand::create_response_command_with_code(1)
            }
            ("replica", 28) if case == Case::Unmeasured => response(json!({"table":{
                "brokerVersionDesc":"invalid version / secret-marker", "secretAccessKey":"secret-marker"
            }})),
            ("a" | "replica" | "b", 28) => {
                let version = if rpc.0 == "replica" && case == Case::Skew {
                    "V5_3_2"
                } else {
                    "V5_3_1"
                };
                let active = if case == Case::Inactive && matches!(rpc.0, "replica" | "b") {
                    "false"
                } else {
                    "true"
                };
                response(json!({"table":{
                    "brokerActive":active,"brokerVersionDesc":version,"commitLogDiskRatio":"0.4",
                    "secretAccessKey":"secret-marker"
                }}))
            }
            ("a" | "b" | "replica", 907) => {
                let mut view = HARuntimeInfo {
                    master: true,
                    ..Default::default()
                };
                if rpc.0 == "a" && case != Case::Partial {
                    view.in_sync_slave_nums = 1;
                    view.ha_connection_info.push(HAConnectionRuntimeInfo {
                        addr: address(&self.replica),
                        in_sync: true,
                        ..Default::default()
                    });
                }
                response(json!(view))
            }
            _ => panic!("unexpected health RPC {rpc:?}"),
        }
    }

    async fn run(&self, cli: &mut Command, case: Case, expected: &[Rpc], exit: i32) -> Output {
        let calls = RefCell::new(Vec::new());
        let reply = |name: &'static str, request: RemotingCommand| {
            let rpc = (name, request.code());
            calls.borrow_mut().push(rpc);
            self.reply(case, rpc)
        };
        let output = tokio::select! {
            biased;
            _ = serve(&self.ns, "ns", expected, |r| reply("ns", r)) => unreachable!(),
            _ = serve(&self.a, "a", expected, |r| reply("a", r)) => unreachable!(),
            _ = serve(&self.replica, "replica", expected, |r| reply("replica", r)) => unreachable!(),
            _ = serve(&self.b, "b", expected, |r| reply("b", r)) => unreachable!(),
            _ = self.other.accept() => panic!("contacted another cluster"),
            output = cli.output() => output.unwrap(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("cluster command did not finish"),
        };
        for stream in [&output.stdout, &output.stderr] {
            let text = String::from_utf8_lossy(stream);
            assert!(!text.contains("secret-marker") && !text.contains("sensitive-remote-detail"));
            for listener in [&self.a, &self.replica, &self.b, &self.other] {
                assert!(!text.contains(&address(listener)), "exposed a Broker endpoint");
            }
        }
        let mut calls = calls.into_inner();
        calls.sort_unstable();
        assert_eq!(calls, expected, "{case:?} {output:?}");
        assert_eq!(output.status.code(), Some(exit), "{case:?} {output:?}");
        output
    }

    async fn report(&self, cli: &mut Command, case: Case, expected: &[Rpc], exit: i32) -> Value {
        let output = self.run(cli, case, expected, exit).await;
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["schema"], "rocketmq.admin/v1");
        assert_eq!(report["operation"], "why");
        assert_eq!(report["exitCode"], exit);
        assert_eq!(report["data"]["cluster"], report["scope"]["cluster"]);
        report
    }
}

fn rules<'a>(report: &'a Value, field: &str) -> Vec<&'a str> {
    report["data"][field]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row["rule"].as_str().unwrap())
        .collect()
}

fn assert_unknown(report: &Value, missing: &[&str]) {
    assert_eq!(report["status"], "partial");
    for &rule in missing {
        assert!(
            report["unknown"]
                .as_array()
                .unwrap()
                .iter()
                .any(|u| u["subject"] == rule),
            "{report}"
        );
        assert!(!rules(report, "ruledOut").contains(&rule));
        assert!(!rules(report, "causes").contains(&rule));
    }
}

#[tokio::test]
async fn exact_cluster_selects_all_its_instances_and_reserves_the_whole_budget() {
    let cluster = Cluster::new().await;
    let report = cluster
        .report(cluster.direct(TARGET).args(["--max-calls", "6"]), Case::Skew, ALL, 0)
        .await;
    assert_eq!(report["data"]["cluster"], "prod-a");
    assert_eq!(report["status"], "complete");
    assert_eq!(report["unknown"], json!([]));
    assert_eq!(rules(&report, "causes"), ["master_without_replica", "version_skew"]);
    assert!(
        report["data"]["causes"][0]["reason"]
            .as_str()
            .unwrap()
            .contains("broker-b")
    );
    assert!(
        report["data"]["causes"][1]["reason"]
            .as_str()
            .unwrap()
            .contains("V5_3_2")
    );
    let excluded = rules(&report, "ruledOut");
    assert!(excluded.contains(&"master_missing") && excluded.contains(&"no_in_sync_replica"));
    assert_eq!(report["data"]["ruledOutTotal"], excluded.len());
    assert_eq!(
        report["next"][0]["argv"],
        json!([
            "rocketmq-rs",
            "why",
            "broker/broker-b",
            "-n",
            address(&cluster.ns),
            "--cluster",
            "prod-a"
        ])
    );

    let mut short = cluster.direct(TARGET);
    short.args(["--cluster", "prod-a", "--max-calls", "5"]);
    cluster.run(&mut short, Case::Skew, DISCOVERY, 64).await;
}

#[tokio::test]
async fn critical_inactive_master_is_the_first_follow_up_even_when_a_replica_sorts_first() {
    let cluster = Cluster::new().await;
    let report = cluster
        .report(&mut cluster.direct(TARGET), Case::Inactive, ALL, 0)
        .await;
    assert_eq!(rules(&report, "causes")[0], "broker_instance_inactive");
    assert_eq!(report["next"][0]["argv"][2], "broker/broker-b");
}

#[tokio::test]
async fn selectors_must_agree_before_discovery_and_names_match_exactly() {
    let cluster = Cluster::new().await;
    for (target, extra) in [
        (TARGET, &["--cluster", "prod-b"][..]),
        (TARGET, &["--topic", "Orders"][..]),
        ("cluster/prod-a/replicas", &[][..]),
    ] {
        cluster
            .run(cluster.direct(target).args(extra), Case::Skew, &[], 64)
            .await;
    }
    cluster
        .run(&mut cluster.direct("cluster/Prod-a"), Case::Skew, DISCOVERY, 64)
        .await;
}

#[tokio::test]
async fn a_missing_master_and_an_empty_cluster_are_distinct_observations() {
    let cluster = Cluster::new().await;
    let report = cluster
        .report(
            &mut cluster.direct(TARGET),
            Case::ReplicaOnly,
            &[("ns", 106), ("replica", 28)],
            0,
        )
        .await;
    assert_eq!(rules(&report, "causes"), ["master_missing"]);
    assert_eq!(report["status"], "complete");
    let empty = cluster
        .report(&mut cluster.direct(TARGET), Case::Empty, DISCOVERY, 0)
        .await;
    assert_eq!(rules(&empty, "causes"), ["no_broker_registered"]);
}

#[tokio::test]
async fn partial_replies_retain_proven_faults_and_fail_on_cause_wins() {
    let cluster = Cluster::new().await;
    for (args, exit) in [(&[][..], 70), (&["--fail-on", "cause"][..], 1)] {
        let report = cluster
            .report(cluster.direct(TARGET).args(args), Case::Partial, ALL, exit)
            .await;
        assert_eq!(
            rules(&report, "causes"),
            ["no_in_sync_replica", "master_without_replica"]
        );
        assert_unknown(
            &report,
            &["broker_instance_inactive", "version_skew", "replica_not_in_sync"],
        );
    }
    let invalid = cluster
        .report(&mut cluster.direct(TARGET), Case::Unmeasured, ALL, 70)
        .await;
    assert_eq!(rules(&invalid, "causes"), ["master_without_replica"]);
    assert_unknown(&invalid, &["broker_instance_inactive", "version_skew"]);
}

#[cfg(unix)]
mod private {
    use std::fs::{self, DirBuilder, OpenOptions};
    use std::io::Write;
    use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
    use std::path::PathBuf;

    use super::*;

    const PINNED: &[Rpc] = &[("a", 28), ("a", 907), ("b", 28), ("b", 907), ("ns", 106)];

    struct Scratch(PathBuf);

    impl Scratch {
        fn new() -> Self {
            let path = std::env::temp_dir()
                .canonicalize()
                .unwrap()
                .join(format!("why-cluster-{}", uuid::Uuid::new_v4()));
            DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn context_must_match_and_only_pinned_masters_receive_requests() {
        let cluster = Cluster::new().await;
        let home = Scratch::new();
        let file = home.0.join("contexts.toml");
        let mut settings = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&file)
            .unwrap();
        writeln!(
            settings,
            r#"[contexts.east]
expected_cluster = "prod-a"
nameserver = "{}"
route_topic = "Orders"
tls = "disabled"
expected_masters = {{ broker-a = "{}", broker-b = "{}" }}"#,
            address(&cluster.ns),
            address(&cluster.a),
            address(&cluster.b)
        )
        .unwrap();
        drop(settings);
        let pinned = |target: &str| {
            let mut cli = why(target);
            cli.args(["--context", "east", "--context-file"]).arg(&file);
            cli
        };
        cluster.run(&mut pinned("cluster/prod-b"), Case::Skew, &[], 64).await;
        let report = cluster
            .report(pinned(TARGET).args(["--max-calls", "5"]), Case::Skew, PINNED, 0)
            .await;
        assert_eq!(report["scope"]["context"], "east");
        assert_eq!(report["status"], "complete");
        assert_eq!(rules(&report, "causes"), ["master_without_replica"]);
        // The replica runs another version, which this context cannot see.
        let skipped = ["broker_instance_inactive", "version_skew"];
        assert_eq!(report["data"]["replicasNotChecked"], json!(skipped));
        assert!(rules(&report, "ruledOut").iter().all(|rule| !skipped.contains(rule)));
        let mut table = command(&["why", TARGET, "--context", "east", "--context-file"]);
        let text = cluster.run(table.arg(&file), Case::Skew, PINNED, 0).await;
        assert!(String::from_utf8_lossy(&text.stdout).contains("REPLICAS   not checked"));
    }

    /// Record every second while broker-a loses its master, until the CLI
    /// has saved a round that shows it. Returns the diagnostics.
    async fn record_a_lost_master(cluster: &Cluster, source: &std::path::Path) -> String {
        use std::cell::Cell;

        use rustix::process::{Pid, Signal, kill_process};
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

        let discoveries = Cell::new(0);
        let case = || if discoveries.get() > 3 { Case::Lost } else { Case::Skew };
        let reply = |name: &'static str, request: RemotingCommand| {
            let rpc = (name, request.code());
            if rpc == ("ns", 106) {
                discoveries.set(discoveries.get() + 1);
            }
            cluster.reply(case(), rpc)
        };
        let mut record = command(&["record", TARGET, "--every", "1s", "-n"]);
        record.arg(address(&cluster.ns)).arg("-o").arg(source);
        record
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        let mut child = record.spawn().unwrap();
        let mut stderr = BufReader::new(child.stderr.take().unwrap());
        let session = async {
            let mut text = String::new();
            while !text.contains("WARNING") {
                assert_ne!(stderr.read_line(&mut text).await.unwrap(), 0, "stopped early: {text}");
            }
            let pid = Pid::from_raw(child.id().unwrap() as i32).unwrap();
            kill_process(pid, Signal::INT).unwrap();
            stderr.read_to_string(&mut text).await.unwrap();
            assert_eq!(child.wait().await.unwrap().code(), Some(130), "{text}");
            text
        };
        tokio::select! {
            biased;
            _ = serve(&cluster.ns, "ns", ALL, |r| reply("ns", r)) => unreachable!(),
            _ = serve(&cluster.a, "a", ALL, |r| reply("a", r)) => unreachable!(),
            _ = serve(&cluster.replica, "replica", ALL, |r| reply("replica", r)) => unreachable!(),
            _ = serve(&cluster.b, "b", ALL, |r| reply("b", r)) => unreachable!(),
            text = session => text,
            _ = tokio::time::sleep(Duration::from_secs(20)) => panic!("the recorder never reported the lost master"),
        }
    }

    #[tokio::test]
    async fn a_lost_master_is_recorded_and_the_same_directory_follows_the_next_one() {
        let cluster = Cluster::new().await;
        let home = Scratch::new();
        let source = home.0.join("source.rmqrec");
        let text = record_a_lost_master(&cluster, &source).await;
        assert!(
            text.contains("The registered masters changed: broker-a. Recording continues"),
            "{text}"
        );
        assert_eq!(text.matches("WARNING").count(), 1, "{text}");
        assert!(!text.contains(&address(&cluster.replica)), "{text}");

        // The saved round answers like a live check at the same moment.
        let replay = || {
            let mut cli = why(TARGET);
            cli.arg("--at").arg(&source);
            cli
        };
        let saved = cluster.report(&mut replay(), Case::Lost, &[], 0).await;
        let calls = &[("b", 28), ("b", 907), ("ns", 106), ("replica", 28)];
        let live = cluster.report(&mut cluster.direct(TARGET), Case::Lost, calls, 0).await;
        assert!(rules(&live, "causes").contains(&"master_missing"));
        for field in ["causes", "ruledOut"] {
            assert_eq!(rules(&saved, field), rules(&live, field));
        }

        // A restart pins the new master and continues the same recording.
        let mut record = command(&["record", TARGET, "--once", "--every", "1s", "-n"]);
        record.arg(address(&cluster.ns)).arg("-o").arg(&source);
        let promoted = [
            ("b", 28),
            ("b", 28),
            ("b", 907),
            ("b", 907),
            ("ns", 106),
            ("ns", 106),
            ("replica", 28),
            ("replica", 28),
            ("replica", 907),
            ("replica", 907),
        ];
        cluster.run(&mut record, Case::Promoted, &promoted, 0).await;
        let saved = cluster.report(&mut replay(), Case::Promoted, &[], 0).await;
        assert!(!rules(&saved, "causes").contains(&"master_missing"));

        // One packed file has one set of masters. Say where to split.
        let mut pack = command(&["record", "pack"]);
        pack.arg(&source).arg("-o").arg(home.0.join("packed.rmqrec"));
        let refused = cluster.run(&mut pack, Case::Promoted, &[], 64).await;
        let refused = String::from_utf8(refused.stderr).unwrap();
        let bound = |option: &str| {
            let (_, rest) = refused.split_once(option).unwrap();
            rest.split_whitespace().next().unwrap().trim_end_matches('.').to_owned()
        };
        // Both bounds are UTC timestamps of the same length.
        assert!(bound("--to") < bound("--from"), "{refused}");
    }

    #[tokio::test]
    async fn recorded_cluster_and_redacted_alias_replay_without_connections() {
        let cluster = Cluster::new().await;
        let home = Scratch::new();
        let source = home.0.join("source.rmqrec");
        let packed = home.0.join("packed.rmqrec");
        let mut mixed = command(&["record", TARGET, "cluster/prod-b", "--once", "-n"]);
        mixed.arg(address(&cluster.ns)).arg("-o").arg(&source);
        cluster.run(&mut mixed, Case::Skew, &[], 64).await;
        assert!(!source.exists());

        let mut record = command(&["record", TARGET, "--once", "-n"]);
        record.arg(address(&cluster.ns)).arg("-o").arg(&source);
        // The recorder also resolves its master pins and captures ls brokers.
        let mut capture = [ALL, PINNED].concat();
        capture.sort_unstable();
        cluster.run(&mut record, Case::Skew, &capture, 0).await;

        cluster
            .run(why("cluster/prod-b").arg("--at").arg(&source), Case::Skew, &[], 64)
            .await;
        let saved = cluster
            .report(why(TARGET).arg("--at").arg(&source), Case::Skew, &[], 0)
            .await;
        assert_eq!(rules(&saved, "causes"), ["master_without_replica", "version_skew"]);
        assert!(saved["scope"]["recordedAt"].is_string());
        let mut pack = command(&["record", "pack"]);
        pack.arg(&source).args(["--redact", "-o"]).arg(&packed);
        cluster.run(&mut pack, Case::Skew, &[], 0).await;
        let archive = fs::read_to_string(&packed).unwrap();
        for private in [
            "prod-a",
            "broker-a",
            "broker-b",
            "127.0.0.1",
            "secret-marker",
            "sensitive-remote-detail",
        ] {
            assert!(!archive.contains(private), "leaked {private}");
        }
        let mut lines = archive.lines();
        let header: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
        let round: Value = serde_json::from_str(lines.next().unwrap()).unwrap();
        assert_eq!(round["rpc_calls"], capture.len());
        let target = header["targets"][0].as_str().unwrap();
        assert_eq!(target.strip_prefix("cluster/"), header["cluster"].as_str());
        let replay = cluster
            .report(why(target).arg("--at").arg(&packed), Case::Skew, &[], 0)
            .await;
        assert_eq!(replay["data"]["cluster"], header["cluster"]);
        assert_eq!(rules(&replay, "causes"), rules(&saved, "causes"));
        assert_eq!(rules(&replay, "ruledOut"), rules(&saved, "ruledOut"));

        let next = replay["next"][0]["argv"].as_array().unwrap();
        let args = next.iter().map(|part| part.as_str().unwrap()).collect::<Vec<_>>();
        assert_eq!(args[..4], ["rocketmq-rs", "ls", "brokers", "--at"]);
        cluster.run(&mut command(&args[1..]), Case::Skew, &[], 0).await;
    }
}
