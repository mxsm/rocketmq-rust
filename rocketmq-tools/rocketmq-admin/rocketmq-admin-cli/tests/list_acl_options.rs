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

//! Verify the filters in the actual listAcl request on each selected Broker.

use std::cell::Cell;
use std::time::Duration;

use rocketmq_protocol::protocol::RemotingCommand;
use serde_json::json;
use tokio::net::TcpListener;

#[path = "support/loopback.rs"]
mod loopback;
use loopback::{command, serve};

fn list_acl(request: RemotingCommand, subject: &str, resource: &str) -> RemotingCommand {
    assert_eq!(request.code(), 3010);
    let fields = request.ext_fields().unwrap();
    assert_eq!(fields.get("subjectFilter").unwrap().as_str(), subject);
    assert_eq!(fields.get("resourceFilter").unwrap().as_str(), resource);
    RemotingCommand::create_success_response_command().set_body(b"[]".to_vec())
}

#[tokio::test]
async fn broker_accepts_each_filter_independently() {
    for (flag, subject, resource) in [("-r", "", "Topic:Orders"), ("-s", "User:alice", "")] {
        let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = broker.local_addr().unwrap().to_string();
        let value = if flag == "-r" { resource } else { subject };
        let mut cli = command(&["auth", "listAcl", "-b", &addr, flag, value], &addr);
        let seen = Cell::new(false);
        let reply = |request| {
            assert!(!seen.replace(true));
            list_acl(request, subject, resource)
        };
        let output = tokio::select! {
            result = cli.output() => result.unwrap(),
            _ = serve(&broker, reply) => unreachable!(),
            _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("listAcl did not finish"),
        };
        assert!(output.status.success());
        assert!(seen.get());
    }
}

#[tokio::test]
async fn cluster_sends_both_trimmed_filters_to_each_broker() {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = |name, listener: &TcpListener| {
        json!({
            "cluster":"east", "brokerName":name,
            "brokerAddrs":{"0":listener.local_addr().unwrap().to_string()}, "enableActingMaster":false
        })
    };
    let discover = |request: RemotingCommand| {
        assert_eq!(request.code(), 106);
        let info = json!({
            "clusterAddrTable":{"east":["a","b"]},
            "brokerAddrTable":{"a":broker("a",&a), "b":broker("b",&b)}
        });
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&info).unwrap())
    };
    let mut cli = command(
        &[
            "auth",
            "listAcl",
            "-c",
            "east",
            "-s",
            " User:alice ",
            "--resource",
            " Topic:Orders ",
        ],
        &ns.local_addr().unwrap().to_string(),
    );
    let seen = [Cell::new(false), Cell::new(false)];
    let reply = |index: usize, request| {
        assert!(!seen[index].replace(true));
        list_acl(request, "User:alice", "Topic:Orders")
    };
    let output = tokio::select! {
        result = cli.output() => result.unwrap(),
        _ = serve(&ns, discover) => unreachable!(),
        _ = serve(&a, |cmd| reply(0, cmd)) => unreachable!(),
        _ = serve(&b, |cmd| reply(1, cmd)) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("listAcl did not finish"),
    };
    assert!(output.status.success());
    assert!(seen.iter().all(Cell::get));
}
