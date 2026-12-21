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

//! Verify the selected NameServer on the wire, including commands without a local -n option.

use std::cell::Cell;
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_protocol::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::Command;

#[derive(Debug, Clone, Copy)]
enum Source {
    Environment,
    Root,
    Trailing,
    ChildOverridesRoot,
}

// The client can open an idle connection before sending a request on a second one.
// Reject discovery so even updateSubGroup cannot discover or write to a Broker.
async fn deny_discovery(listener: &TcpListener, expected: RequestCode, received: &Cell<bool>) {
    let mut sockets = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (mut stream, _) = accepted.unwrap();
                sockets.push(async move {
                    let mut input = BytesMut::new();
                    while stream.read_buf(&mut input).await.unwrap() != 0 {
                        while let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                            assert_eq!(request.code(), expected.to_i32());
                            received.set(true);
                            let response = RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission)
                                .set_opaque(request.opaque());
                            stream.write_all(&EncodedFrame::from_command(response).unwrap().into_bytes()).await.unwrap();
                        }
                    }
                });
            }
            _ = sockets.next(), if !sockets.is_empty() => {}
        }
    }
}

async fn check(args: &[&str], source: Source, expected: RequestCode) {
    let selected = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let shadowed = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = selected.local_addr().unwrap().to_string();
    let ignored = shadowed.local_addr().unwrap().to_string();
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
    command
        .kill_on_drop(true)
        .env("NAMESRV_ADDR", &ignored)
        .env_remove("rocketmq.namesrv.addr")
        .env_remove("rocketmq.rocketmq-namesrv.addr")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    match source {
        Source::Environment => command.env("NAMESRV_ADDR", &address).args(args),
        Source::Root => command.arg("--namesrvAddr").arg(&address).args(args),
        Source::Trailing => command.args(args).arg("-n").arg(&address),
        Source::ChildOverridesRoot => command
            .arg("--namesrvAddr")
            .arg(&ignored)
            .args(args)
            .arg("-n")
            .arg(&address),
    };

    let received = Cell::new(false);
    let output = tokio::select! {
        biased;
        _ = shadowed.accept() => panic!("{args:?} connected to the shadowed NameServer ({source:?})"),
        _ = deny_discovery(&selected, expected, &received) => unreachable!(),
        result = command.output() => result.unwrap(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("{args:?} did not finish ({source:?})"),
    };
    assert!(
        received.get(),
        "{args:?} did not query the selected NameServer ({source:?}): {output:?}"
    );
    assert!(!output.status.success(), "discovery was denied: {output:?}");
}

#[tokio::test]
async fn trailing_namesrv_wins_over_the_environment_for_legacy_commands() {
    for args in [
        &["cluster", "clusterList"][..],
        &["consumer", "updateSubGroup", "-c", "east", "-g", "billing"],
        &["broker", "brokerStatus", "-c", "east"],
    ] {
        check(args, Source::Trailing, RequestCode::GetBrokerClusterInfo).await;
    }
}

#[tokio::test]
async fn root_namesrv_wins_over_the_environment_which_remains_the_fallback() {
    for source in [Source::Root, Source::Environment] {
        check(&["cluster", "clusterList"], source, RequestCode::GetBrokerClusterInfo).await;
    }
}

#[tokio::test]
async fn existing_child_namesrv_takes_precedence_over_root() {
    for source in [Source::Root, Source::ChildOverridesRoot] {
        check(
            &["topic", "topicRoute", "-t", "Orders"],
            source,
            RequestCode::GetRouteinfoByTopic,
        )
        .await;
    }
}

#[test]
fn every_leaf_parses_the_same_namesrv_option() {
    use clap::CommandFactory;
    use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;

    fn walk(node: &clap::Command) -> usize {
        if node.has_subcommands() {
            return node
                .get_subcommands()
                .filter(|child| child.get_name() != "help")
                .map(walk)
                .sum();
        }
        // Ignore missing, unrelated required arguments. Check the value itself
        // so ignoring an unknown option cannot pass the test.
        for flag in ["-n", "--namesrvAddr"] {
            let matches = node
                .clone()
                .ignore_errors(true)
                .try_get_matches_from([node.get_name(), flag, "127.0.0.1:12345"])
                .unwrap();
            assert_eq!(
                matches.get_one::<String>("namesrv_addr").map(String::as_str),
                Some("127.0.0.1:12345"),
                "{} {flag}",
                node.get_name()
            );
        }
        1
    }

    let mut root = RocketMQCli::command();
    root.build();
    assert!(walk(&root) >= 102);
}

#[test]
fn both_rocksdb_spellings_accept_a_nameserver_and_root_can_supply_it() {
    use clap::Parser;
    use rocketmq_admin_cli::rocketmq_cli::RocketMQCli;

    for (domain, command) in [
        ("queue", "checkRocksdbCqWriteProgress"),
        ("export", "rocksDBConfigToJson"),
    ] {
        for flag in ["--namesrvAddr", "--nameserverAddr", "-n"] {
            assert!(
                RocketMQCli::try_parse_from(["cli", domain, command, "-c", "east", flag, "127.0.0.1:9876"]).is_ok()
            );
        }
        assert!(RocketMQCli::try_parse_from(["cli", "-n", "127.0.0.1:9876", domain, command, "-c", "east"]).is_ok());
    }
    assert!(RocketMQCli::try_parse_from(["cli", "queue", "checkRocksdbCqWriteProgress", "-c", "east"]).is_err());
}
