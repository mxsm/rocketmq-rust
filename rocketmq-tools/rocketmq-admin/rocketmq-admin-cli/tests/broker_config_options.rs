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

//! Verify the exact targets of the read-only plan and the subsequent Broker config update.

use std::cell::RefCell;
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::json;
use tokio::net::TcpListener;

#[path = "support/loopback.rs"]
mod loopback;
use loopback::{command, serve};

#[derive(Clone, Copy, PartialEq, Eq)]
enum Topology {
    Healthy,
    NoMaster,
    MissingReplicaConfig,
    MasterInOtherCluster,
    ReplicaInOtherCluster,
    MasterAlsoReplica,
    SharedMembership,
}

struct Observed {
    master: String,
    replica: String,
    calls: Vec<(char, i32)>,
    stdout: String,
}

fn config_response(request: &RemotingCommand) -> RemotingCommand {
    let response = RemotingCommand::create_success_response_command();
    match request.code() {
        26 => response.set_body("testKey=old-marker"),
        25 => {
            assert_eq!(request.body().unwrap().as_ref(), b"testKey=new-marker");
            response
        }
        code => panic!("unexpected broker request {code}"),
    }
}

async fn run(flags: &[&str], cluster: Topology) -> Observed {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let master = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replica = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let addrs = if cluster == Topology::NoMaster {
        json!({"1":addr(&replica)})
    } else {
        json!({"0":addr(&master),"1":addr(&replica)})
    };
    let mut info = json!({
        "clusterAddrTable":{"east":["a"]},
        "brokerAddrTable":{"a":{"cluster":"east","brokerName":"a","brokerAddrs":addrs,"enableActingMaster":false}}
    });
    let mapped = |node: &TcpListener| format!("[::ffff:127.0.0.1]:{}", node.local_addr().unwrap().port());
    match cluster {
        Topology::MasterInOtherCluster | Topology::ReplicaInOtherCluster => {
            let shared = if cluster == Topology::MasterInOtherCluster {
                &master
            } else {
                &replica
            };
            info["clusterAddrTable"]["west"] = json!(["b"]);
            info["brokerAddrTable"]["b"] = json!({
                "cluster":"west","brokerName":"b","brokerAddrs":{"0":mapped(shared)},"enableActingMaster":false
            });
        }
        Topology::SharedMembership => info["clusterAddrTable"]["west"] = json!(["a"]),
        Topology::MasterAlsoReplica => {
            info["brokerAddrTable"]["a"]["brokerAddrs"]["1"] = json!(mapped(&master));
        }
        Topology::Healthy | Topology::NoMaster | Topology::MissingReplicaConfig => {}
    }
    let calls = RefCell::new(Vec::new());
    let lookup = |request: RemotingCommand| {
        assert_eq!(request.code(), 106);
        assert!(calls.borrow().is_empty(), "never rediscover targets after preview");
        calls.borrow_mut().push(('n', 106));
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&info).unwrap())
    };
    let respond = |role, request: RemotingCommand| {
        calls.borrow_mut().push((role, request.code()));
        if role == 'r' && cluster == Topology::MissingReplicaConfig && request.code() == 26 {
            return RemotingCommand::create_success_response_command();
        }
        config_response(&request)
    };
    let mut cli = command(
        &[
            "broker",
            "updateBrokerConfig",
            "-c",
            "east",
            "-k",
            "testKey",
            "-v",
            "new-marker",
            "-y",
        ],
        &addr(&ns),
    );
    cli.args(flags);
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&ns, lookup) => unreachable!(),
        _ = serve(&master, |request| respond('m', request)) => unreachable!(),
        _ = serve(&replica, |request| respond('r', request)) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("updateBrokerConfig did not finish"),
    };
    assert_eq!(output.status.success(), cluster == Topology::Healthy, "{output:?}");
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stdout.contains("marker") && !stderr.contains("marker"));
    assert!(!stderr.contains("sensitive-remote-detail"));
    Observed {
        master: addr(&master),
        replica: addr(&replica),
        calls: calls.into_inner(),
        stdout,
    }
}

#[tokio::test]
async fn masters_only_by_default_and_when_update_all_is_false() {
    for flags in [&[][..], &["-a", "false"], &["--updateAllBroker=false"]] {
        let result = run(flags, Topology::Healthy).await;
        assert!(result.stdout.contains(&result.master) && !result.stdout.contains(&result.replica));
        assert_eq!(result.calls, [('n', 106), ('m', 26), ('m', 25)]);
    }
}

#[tokio::test]
async fn all_brokers_are_previewed_before_any_config_write() {
    for flags in [&["-a"][..], &["-a", "true"], &["--updateAllBroker", "true", "--dryRun"]] {
        let mut result = run(flags, Topology::Healthy).await;
        for addr in [result.master, result.replica] {
            assert!(result.stdout.contains(&format!("============{addr}============")));
        }
        assert_eq!(result.stdout.matches("<redacted> -> <redacted>").count(), 2);
        result.calls[1..3].sort_unstable();
        assert_eq!(result.calls[..3], [('n', 106), ('m', 26), ('r', 26)]);
        if flags.contains(&"--dryRun") {
            assert_eq!(result.calls.len(), 3);
        } else {
            result.calls[3..].sort_unstable();
            assert_eq!(result.calls[3..], [('m', 25), ('r', 25)]);
        }
    }
}

#[tokio::test]
async fn incomplete_discovery_or_missing_replica_config_prevents_writes() {
    let absent = run(&[], Topology::NoMaster).await;
    assert_eq!(absent.calls, [('n', 106)]);
    let incomplete = run(&["-a"], Topology::MissingReplicaConfig).await;
    assert!(incomplete.calls.contains(&('r', 26)));
    assert!(!incomplete.calls.iter().any(|(_, code)| *code == 25));
}

#[tokio::test]
async fn ambiguous_endpoints_are_rejected_before_reading_or_writing_any_config() {
    for (flags, cluster) in [
        (&[][..], Topology::MasterInOtherCluster),
        (&["-a"], Topology::ReplicaInOtherCluster),
        (&[], Topology::MasterAlsoReplica),
        (&[], Topology::SharedMembership),
        (&["-a"], Topology::MasterAlsoReplica),
    ] {
        assert_eq!(run(flags, cluster).await.calls, [('n', 106)]);
    }
}

#[tokio::test]
async fn an_explicit_address_never_expands_to_cluster_targets() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = broker.local_addr().unwrap().to_string();
    let mut cli = command(
        &[
            "broker",
            "updateBrokerConfig",
            "-a",
            "-b",
            &address,
            "-p",
            "testKey=new-marker",
            "-y",
        ],
        &ns.local_addr().unwrap().to_string(),
    );
    let codes = RefCell::new(Vec::new());
    let respond = |request: RemotingCommand| {
        codes.borrow_mut().push(request.code());
        config_response(&request)
    };
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&broker, respond) => unreachable!(),
        // The SDK can open an idle NameServer connection during client startup.
        _ = serve(&ns, |request| panic!("unexpected NameServer RPC {}", request.code())) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("updateBrokerConfig did not finish"),
    };
    assert!(output.status.success());
    assert_eq!(codes.into_inner(), [26, 25]);
}
