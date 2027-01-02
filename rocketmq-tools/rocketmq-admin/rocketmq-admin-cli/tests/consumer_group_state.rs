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

//! Exercise both group diagnostics using the real CLI and a two-master cluster on loopback.

use std::cell::Cell;
use std::cell::RefCell;
use std::time::Duration;

use bytes::BytesMut;
use futures::stream::{FuturesUnordered, StreamExt};
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::process::Command;

async fn serve(listener: &TcpListener, total: Option<usize>, respond: impl Fn(&RemotingCommand) -> (i32, Value)) {
    let next = &Cell::new(0_usize);
    let respond = &respond;
    let mut sockets = FuturesUnordered::new();
    loop {
        tokio::select! {
            accepted = listener.accept() => {
                let (mut socket, _) = accepted.unwrap();
                sockets.push(async move {
                    let mut input = BytesMut::new();
                    while socket.read_buf(&mut input).await.unwrap() != 0 {
                        while let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 65536).unwrap() {
                            assert_ne!(request.code(), 352, "reading a missing group can create it on a Java Broker");
                            let (code, body) = respond(&request);
                            let mut reply = RemotingCommand::create_response_command_with_code(code)
                                .set_opaque(request.opaque())
                                .set_remark("private-broker-detail")
                                .set_body(serde_json::to_vec(&body).unwrap());
                            if request.code() == 201 && let Some(total) = total {
                                let seq = request.ext_fields().unwrap().get("groupSeq").unwrap().parse::<usize>().unwrap();
                                assert_eq!(seq, next.get());
                                next.set(seq + body["subscriptionGroupTable"].as_object().unwrap().len());
                                reply.add_ext_field("totalGroupNum", total.to_string());
                            }
                            socket.write_all(&EncodedFrame::from_command(reply).unwrap().into_bytes()).await.unwrap();
                        }
                    }
                });
            }
            _ = sockets.next(), if !sockets.is_empty() => {}
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Missing,
    Present,
    Partial,
    PartialPresent,
    NoRetryTopic,
    MissingClientRoute,
    AllRunningInfoRequestsFail,
    Active,
    ConnectionError,
    NoCluster,
    UntrustedBroker,
    LastPage,
    EmptyPage,
    RepeatedPage,
    Filtered,
    Direct,
    OutsideCluster,
}

const PROGRESS: [&str; 2] = ["consumer", "consumerProgress"];
const CONNECTION: [&str; 2] = ["connection", "consumerConnection"];

async fn run(args: [&str; 2], state: State, exit: i32) -> (String, String) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let outside = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = |name: &str, listener: &TcpListener| {
        json!({
            "cluster":"east", "brokerName":name, "enableActingMaster":false,
            "brokerAddrs":{"0":listener.local_addr().unwrap().to_string()}
        })
    };
    // Only A owns the retry topic. B must still be checked for the group.
    let second_name = if state == State::UntrustedBroker {
        "malformed\r\nprivate-broker-detail"
    } else {
        "broker-b"
    };
    let discovery = |request: &RemotingCommand| match request.code() {
        105 if matches!(state, State::NoRetryTopic | State::MissingClientRoute) => (17, json!({})),
        105 => (
            0,
            json!({"brokerDatas":[broker("broker-a",&first)],"filterServerTable":{},
            "queueDatas":[{"brokerName":"broker-a","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0}]}),
        ),
        106 if state == State::NoCluster => (0, json!({"clusterAddrTable":{},"brokerAddrTable":{}})),
        106 => (
            0,
            json!({"clusterAddrTable":{"east":["broker-a",second_name]},
            "brokerAddrTable":{"broker-a":broker("broker-a",&first),(second_name):broker(second_name,&second)}}),
        ),
        _ => panic!("unexpected NameServer request {}", request.code()),
    };
    let paged = matches!(state, State::LastPage | State::EmptyPage | State::RepeatedPage);
    let reads = [Cell::new(0), Cell::new(0)];
    let queried_clients = RefCell::new(Vec::new());
    let reply = |index: usize, request: &RemotingCommand| match request.code() {
        208 if state == State::Active => {
            let queue = json!({"topic":"Orders", "brokerName":"broker-a", "queueId":0}).to_string();
            let offsets = json!({"brokerOffset":10, "consumerOffset":4,"pullOffset":6,"lastTimestamp":0});
            (0, json!({"offsetTable":{(queue):offsets}, "consumeTps":1.25}))
        }
        208 => (0, json!({"offsetTable":{},"consumeTps":0})),
        203 if matches!(state, State::Active | State::MissingClientRoute) => (
            0,
            json!({
                "connectionSet":[{"clientId":"billing","clientAddr":"loopback","language":"RUST","version":0}]
            }),
        ),
        203 if state == State::AllRunningInfoRequestsFail => (
            0,
            json!({"connectionSet":[
                {"clientId":"billing","clientAddr":"one","language":"RUST","version":0},
                {"clientId":"shipping","clientAddr":"two","language":"RUST","version":0}
            ]}),
        ),
        307 if state == State::AllRunningInfoRequestsFail => {
            queried_clients
                .borrow_mut()
                .push(request.ext_field("clientId").unwrap().to_owned());
            (1, json!({}))
        }
        203 if state == State::ConnectionError => (1, json!({})),
        203 => (206, json!({})),
        201 => {
            let page = reads[index].get();
            reads[index].set(page + 1);
            let table = match (index, state) {
                (1, _) if paged && page == 0 => json!({"another":{"groupName":"another"}}),
                (1, State::RepeatedPage) => json!({"another":{"groupName":"another"}}),
                (1, State::Partial | State::PartialPresent | State::UntrustedBroker) => return (16, json!({})),
                (1, State::Present | State::NoRetryTopic | State::LastPage | State::Filtered | State::Direct)
                | (0, State::PartialPresent) => {
                    json!({"order-service":{"groupName":"order-service"}})
                }
                _ => json!({}),
            };
            (
                0,
                json!({"subscriptionGroupTable":table, "forbiddenTable":{},
                "dataVersion":{"stateVersion":0,"counter":1,"timestamp":1}}),
            )
        }
        _ => panic!("unexpected Broker request {}", request.code()),
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_rocketmq-admin-cli"));
    command
        .kill_on_drop(true)
        .args(args)
        .args(["-g", "order-service"])
        .env("NAMESRV_ADDR", ns.local_addr().unwrap().to_string())
        .env_remove("rocketmq.namesrv.addr")
        .env_remove("rocketmq.rocketmq-namesrv.addr")
        .env_remove("ROCKETMQ_ACL_ACCESS_KEY")
        .env_remove("ROCKETMQ_ACL_SECRET_KEY")
        .env_remove("ROCKETMQ_ACL_SECURITY_TOKEN")
        .env_remove("rocketmq.serialize.type")
        .env_remove("ROCKETMQ_SERIALIZE_TYPE");
    match state {
        State::MissingClientRoute => {
            command
                .args(["-i", "billing", "-b"])
                .arg(first.local_addr().unwrap().to_string());
        }
        State::Filtered => {
            command.args(["-t", "OtherTopic"]);
        }
        State::Direct | State::OutsideCluster => {
            let target = if state == State::Direct { &first } else { &outside };
            command.arg("-b").arg(target.local_addr().unwrap().to_string());
        }
        _ => {}
    }
    let output = tokio::select! {
        result = command.output() => result.unwrap(),
        _ = serve(&ns, None, discovery) => unreachable!(),
        _ = serve(&first, None, |request| reply(0, request)) => unreachable!(),
        _ = serve(&second, paged.then_some(2), |request| reply(1, request)) => unreachable!(),
        _ = serve(&outside, None, |request| {
            assert_eq!(request.code(), 203);
            (206, json!({}))
        }) => unreachable!(),
        _ = tokio::time::sleep(Duration::from_secs(15)) => panic!("CLI did not finish"),
    };
    assert_eq!(output.status.code(), Some(exit), "{args:?} {state:?} {output:?}");
    assert_eq!(
        reads.map(Cell::into_inner),
        match state {
            State::Active
            | State::ConnectionError
            | State::NoCluster
            | State::OutsideCluster
            | State::AllRunningInfoRequestsFail
            | State::MissingClientRoute => [0, 0],
            _ if paged => [1, 2],
            _ => [1, 1],
        },
        "{args:?} {state:?}"
    );
    if state == State::AllRunningInfoRequestsFail {
        let mut clients = queried_clients.into_inner();
        clients.sort_unstable();
        assert_eq!(clients, ["billing", "shipping"]);
    }
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(!stdout.contains("private-broker-detail"));
    assert!(!stderr.contains("private-broker-detail"));
    (stdout, stderr)
}

#[tokio::test]
async fn missing_group_is_not_reported_as_zero_lag_or_offline() {
    for args in [PROGRESS, CONNECTION] {
        let (out, err) = run(args, State::Missing, 66).await;
        assert!(out.is_empty(), "{out}");
        assert!(
            err.contains("group order-service does not exist on any of 2 Brokers"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn empty_progress_requires_evidence_of_an_existing_group() {
    for state in [State::Present, State::NoRetryTopic] {
        let (out, _) = run(PROGRESS, state, 0).await;
        assert_eq!(out.trim(), "group order-service exists, no committed offsets yet");
    }
}

#[tokio::test]
async fn only_a_complete_group_list_can_establish_membership() {
    let (out, _) = run(PROGRESS, State::LastPage, 0).await;
    assert_eq!(out.trim(), "group order-service exists, no committed offsets yet");
    for state in [State::EmptyPage, State::RepeatedPage] {
        let (out, err) = run(CONNECTION, state, 70).await;
        assert!(out.is_empty());
        assert!(err.contains("cannot tell whether the group exists"), "{err}");
    }
}

#[tokio::test]
async fn a_progress_filter_does_not_establish_the_absence_of_all_offsets() {
    let (out, _) = run(PROGRESS, State::Filtered, 0).await;
    assert_eq!(
        out.trim(),
        "group order-service exists, no offsets returned for this query"
    );
}

#[tokio::test]
async fn a_direct_broker_must_belong_to_the_discovered_cluster() {
    let (_, err) = run(CONNECTION, State::Direct, 66).await;
    assert!(err.contains("no client of group order-service is online"), "{err}");
    let (out, err) = run(CONNECTION, State::OutsideCluster, 70).await;
    assert!(out.is_empty());
    assert!(err.contains("cannot tell whether the group exists"), "{err}");
}

#[tokio::test]
async fn offline_group_is_not_an_argument_error() {
    for state in [State::Present, State::NoRetryTopic] {
        let (out, err) = run(CONNECTION, state, 66).await;
        assert!(out.is_empty(), "{out}");
        assert!(err.contains("no client of group order-service is online"), "{err}");
        assert!(!err.contains("Argument is invalid"));
    }
}

#[tokio::test]
async fn a_failed_master_prevents_a_missing_group_verdict() {
    for args in [PROGRESS, CONNECTION] {
        for state in [State::Partial, State::PartialPresent] {
            let (out, err) = run(args, state, 70).await;
            assert!(out.is_empty(), "{out}");
            assert!(
                err.contains("cannot tell whether the group exists: broker-b did not answer"),
                "{err}"
            );
        }
    }
}

#[tokio::test]
async fn incomplete_discovery_and_untrusted_broker_names_cannot_claim_absence() {
    for state in [State::NoCluster, State::UntrustedBroker] {
        for args in [PROGRESS, CONNECTION] {
            let (out, err) = run(args, state, 70).await;
            assert!(out.is_empty());
            assert!(err.contains("cannot tell whether the group exists"), "{err}");
            assert_eq!(err.lines().count(), 1);
            assert!(!err.contains("malformed"));
        }
    }
}

#[tokio::test]
async fn consumer_status_reports_a_missing_route_for_the_selected_client() {
    let (out, err) = run(["consumer", "consumerStatus"], State::MissingClientRoute, 66).await;
    assert!(out.is_empty());
    assert!(err.contains("route.topic.not_found"), "{err}");
}

#[tokio::test]
async fn consumer_status_reports_when_all_running_info_requests_fail() {
    let (out, err) = run(["consumer", "consumerStatus"], State::AllRunningInfoRequestsFail, 70).await;
    assert!(out.is_empty());
    assert!(err.contains("broker.operation.failed"), "{err}");
}

#[tokio::test]
async fn other_connection_errors_do_not_trigger_a_group_lookup() {
    let (out, err) = run(CONNECTION, State::ConnectionError, 70).await;
    assert!(out.is_empty());
    assert!(err.contains("broker.operation.failed"), "{err}");
}

#[tokio::test]
async fn nonempty_progress_preserves_the_table_without_extra_group_lookups() {
    let (out, _) = run(PROGRESS, State::Active, 0).await;
    let expected = format!(
        concat!(
            "{:<64}  {:<32}  {:<4}  {:<20}  {:<20}  {:<20} {:<20} #LastTime\n",
            "{:<64}  {:<32}  {:<4}  {:<20}  {:<20}  {:<20} {:<20} N/A\n",
            "\nConsume TPS: 1.25\nConsume Diff Total: 6\nConsume Inflight Total: 2\n"
        ),
        "#Topic",
        "#Broker Name",
        "#QID",
        "#Broker Offset",
        "#Consumer Offset",
        "#Diff",
        "#Inflight",
        "Orders",
        "broker-a",
        0,
        10,
        4,
        6,
        2
    );
    assert_eq!(out, expected);
}

#[tokio::test]
async fn online_connection_preserves_the_table_without_extra_group_lookups() {
    let (out, _) = run(CONNECTION, State::Active, 0).await;
    let expected = format!(
        concat!(
            "{:<36} {:<22} {:<10} #Version\n",
            "{:<36} {:<22} RUST V3_0_0_SNAPSHOT\n",
            "\nBelow is subscription:\n{:<20} #SubExpression\n\n"
        ),
        "#ClientId", "#ClientAddr", "#Language", "billing", "loopback", "#Topic"
    );
    assert_eq!(out, expected);
}
