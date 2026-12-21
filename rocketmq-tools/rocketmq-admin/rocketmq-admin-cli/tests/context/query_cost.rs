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

//! Compare the offline estimate with the requests observed by independent loopback peers.

use std::collections::{BTreeMap, BTreeSet};
use std::io::ErrorKind;
use std::net::TcpListener;
use std::process::Command;
use std::time::Duration;

use rocketmq_admin_core::core::broker_lag::{BrokerLagQueryAdmin, GroupLag, QueryBrokerLagRequest};
use rocketmq_admin_core::core::config_state::ConfigStateQueryAdmin;
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::read_client_adapter::{ClientRuntime, ClientRuntimeConfig, ReadAdminBuilder, TelemetryHandle};
use rocketmq_model::common::mq_version::CURRENT_VERSION;
use rocketmq_protocol::protocol::remoting_command_facade::initialize_remoting_defaults;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::{Value, json};

use super::lag::serve_with_limit;
use super::{Fixture, settings, verify};

const GROUPS: usize = 500;

fn batch(broker: &str) -> Value {
    let queue = json!({"topic": "Orders", "brokerName": broker, "queueId": 0}).to_string();
    let stats = json!({"consumeTps": 0.0, "offsetTable": {(queue): {
        "brokerOffset": 10005, "consumerOffset": 4, "pullOffset": 0, "lastTimestamp": 0
    }}});
    let groups: Vec<_> = (0..GROUPS).map(|i| json!({(format!("group-{i}")): [&stats]})).collect();
    json!({"consumeStatsList": groups, "totalDiff": GROUPS * 10001, "totalInflightDiff": 0})
}

#[test]
fn offline_group_lag_bound_matches_the_broker_rpcs() {
    let peers: [_; 3] = std::array::from_fn(|_| {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        listener
    });
    let [ns_addr, a_addr, b_addr] = peers.each_ref().map(|peer| peer.local_addr().unwrap().to_string());
    let fixture = Fixture::new(&settings(&ns_addr, &a_addr, &b_addr));
    let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
        .args(["ls", "groups", "--explain", "--where", "lag > 10000"])
        .args(["--context", "east-test", "--context-file"])
        .arg(&fixture.file)
        .env_remove("ROCKETMQ_ADMIN_CONTEXT")
        .env_remove("NAMESRV_ADDR")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .output()
        .unwrap();
    let plan = verify(output, 0);
    for peer in &peers {
        assert_eq!(peer.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
    }

    initialize_remoting_defaults(CURRENT_VERSION as i32).unwrap();
    let owner = RuntimeOwner::plan(RuntimeConfig::default()).unwrap().build().unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("query-cost"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    let observed = owner.block_on(async {
        let [ns, a, b] = peers.map(|peer| tokio::net::TcpListener::from_std(peer).unwrap());
        let builder = ReadAdminBuilder::new(runtime.clone())
            .namesrv_addr(ns_addr)
            .vip_channel_enabled(false)
            .instance_name(format!("query-cost-{}", ns.local_addr().unwrap().port()))
            .credentials(AdminCredentials::try_new("test", "test", None).unwrap());
        let mut session = Box::pin(builder.build_and_start()).await.unwrap();
        let tables: serde_json::Map<_, _> = (0..GROUPS)
            .map(|i| format!("group-{i}"))
            .map(|name| (name.clone(), json!({"groupName": name, "consumeEnable": true})))
            .collect();
        let tables = json!({"subscriptionGroupTable": tables, "forbiddenTable": {},
            "dataVersion": {"counter": 1, "timestamp": 1, "stateVersion": 0}});
        let reply = |code, broker| match code {
            201 => Some((0, tables.clone())),
            317 => Some((0, batch(broker))),
            _ => None,
        };
        let (mut names, mut first, mut second) = (vec![], vec![], vec![]);
        let reads = async {
            let brokers = BTreeMap::from([("broker-a".to_owned(), a_addr), ("broker-b".to_owned(), b_addr)]);
            let inventory = session.get_all_subscription_group(&brokers).await.unwrap();
            assert!(!inventory.partial);
            let groups: BTreeSet<_> = inventory.data.into_values().flat_map(BTreeMap::into_keys).collect();
            assert_eq!(groups.len(), GROUPS);
            let query = QueryBrokerLagRequest::try_new(brokers, groups, Duration::from_secs(5)).unwrap();
            let mut remaining = 2;
            let result = session.query_broker_lag(&query, &mut remaining).await.unwrap();
            assert_eq!(remaining, 0);
            assert!(!result.partial);
            assert_eq!(result.data.len(), GROUPS * 2);
            assert!(result.data.iter().all(|row| row.lag == GroupLag::Known(10001)));
        };
        tokio::select! {
            () = reads => (),
            _ = serve_with_limit(&ns, &mut names, 1, |_, _| None) => unreachable!(),
            _ = serve_with_limit(&a, &mut first, 2, |r, _| reply(r.code(), "broker-a")) => unreachable!(),
            _ = serve_with_limit(&b, &mut second, 2, |r, _| reply(r.code(), "broker-b")) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(12)) => panic!("inventory or lag query stalled"),
        }
        Box::pin(session.shutdown()).await;
        assert!(names.is_empty());
        assert_eq!(first, [201, 317]);
        assert_eq!(second, [201, 317]);
        names.len() + first.len() + second.len()
    });
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.shutdown_runtime_blocking().unwrap().is_healthy());
    let expected = format!("Upper bound: {observed} calls  |  Budget: 200 (--max-calls)");
    assert_eq!(plan.lines().last(), Some(expected.as_str()));
}

#[test]
fn topic_inventory_accepts_a_lab_prefix_and_rejects_conflicting_targets() {
    let fixture = Fixture::new(&super::example().replace("contexts.east-test", "contexts.lab"));
    let run = |args: &[&str], status| {
        let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
            .args(["ls", "topics", "--context-file"])
            .arg(&fixture.file)
            .args(args)
            .env("ROCKETMQ_ADMIN_CONTEXT", "broken-remote")
            .env("ROCKETMQ_ADMIN_CEILING", "read")
            .output()
            .unwrap();
        verify(output, status)
    };
    let plan = run(&["--on", "lab:", "--explain"], 0);
    assert_eq!(plan, run(&["--context", "lab", "--explain"], 0));
    run(&["--on", "lab:", "--explain", "--broker-count", "1"], 64);
    run(&["--on", "lab:", "--context", "other"], 64);
    run(&["--on", "lab:", "-n", "127.0.0.1:9876"], 64);
    run(&["--on", "lab:", "--cluster", "OtherCluster"], 64);
}

#[test]
fn an_explicit_prefix_pins_the_broker_count_and_rejects_underestimates_offline() {
    let fixture = Fixture::new(&super::example());
    let run = |args: &[&str], status| {
        let output = Command::new(env!("CARGO_BIN_EXE_rocketmq-rs"))
            .args(["ls", "queues", "--on", "east-test:group/orders", "--context-file"])
            .arg(&fixture.file)
            .args(args)
            .env("ROCKETMQ_ADMIN_CONTEXT", "broken-remote")
            .env("ROCKETMQ_ACL_ACCESS_KEY", "secret-marker")
            .env_remove("ROCKETMQ_ACL_SECRET_KEY")
            .output()
            .unwrap();
        verify(output, status)
    };
    let plan = run(&["--explain", "--where", "growth > 0"], 0);
    assert!(plan.contains("Upper bound: 5 calls"), "{plan}");
    run(&["--explain", "--broker-count", "1"], 64);
    run(&["--explain", "--context", "other"], 64);
    run(&["--explain", "--max-calls", "2"], 64);
    std::fs::remove_file(&fixture.file).unwrap();
    assert!(run(&["--columns"], 0).contains("growth"));
}
