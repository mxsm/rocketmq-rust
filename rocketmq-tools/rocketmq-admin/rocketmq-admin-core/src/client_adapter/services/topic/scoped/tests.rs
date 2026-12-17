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

use std::collections::BTreeMap;
use std::time::Duration;

use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::net::TcpListener;

use super::*;
use crate::client_adapter::services::cluster::ClusterService;
use crate::read_client_adapter::{ClientRuntimeConfig, TelemetryHandle};
use crate::test_server::serve;

#[test]
fn scoped_topic_validates_the_exact_name_before_discovery() {
    for invalid in [
        "",
        "  ",
        "\tOrders",
        "Orders\n",
        "*",
        "a?",
        "a/b",
        "a.b",
        "a b",
        "订单",
        &"t".repeat(128),
    ] {
        let error = ScopedTopicRequest::try_new(invalid).unwrap_err();
        assert_eq!(error.code(), rocketmq_error::CORE_ARGUMENT_INVALID.code());
    }
    for valid in ["Orders", "orders-A_1|B%", &"t".repeat(127)] {
        let request = ScopedTopicRequest::try_new(&format!("  {valid}  ")).unwrap();
        assert_eq!(request.topic(), valid);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Shared,
    Subset,
    DiscoveryDrift,
    AmbiguousMembership,
    DuplicateMembership,
    ForeignOnly,
    MissingForeignMembership,
    AmbiguousForeignMembership,
    RouteDrift,
    ForeignDrift,
    AliasedBrokerId,
    WrongCluster,
    DuplicateQueue,
    OrphanQueue,
    InvalidRead,
    InvalidWrite,
    Static,
    Missing,
    DiscoveryDenied,
    RouteDenied,
}

#[test]
fn scoped_topic_reads_only_the_pinned_nameserver_and_checks_the_entire_route() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("scoped-topic"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    for case in [
        Case::Shared,
        Case::Subset,
        Case::DiscoveryDrift,
        Case::AmbiguousMembership,
        Case::DuplicateMembership,
        Case::ForeignOnly,
        Case::MissingForeignMembership,
        Case::AmbiguousForeignMembership,
        Case::RouteDrift,
        Case::ForeignDrift,
        Case::AliasedBrokerId,
        Case::WrongCluster,
        Case::DuplicateQueue,
        Case::OrphanQueue,
        Case::InvalidRead,
        Case::InvalidWrite,
        Case::Static,
        Case::Missing,
        Case::DiscoveryDenied,
        Case::RouteDenied,
    ] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

async fn check(runtime: &Arc<ClientRuntime>, case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let replacement = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = |socket: &TcpListener| socket.local_addr().unwrap().to_string();
    let pins = DoctorRequest::try_new(
        endpoint(&ns),
        "east".into(),
        "probe".into(),
        BTreeMap::from([("a".into(), endpoint(&a)), ("b".into(), endpoint(&b))]),
    )
    .unwrap();
    let member = |name: &str, cluster: &str, socket: &TcpListener| json!({"brokerName":name,"cluster":cluster,"brokerAddrs":{"0":endpoint(socket)},"enableActingMaster":false});
    let first = member("a", "east", &a);
    let second = member("b", "east", &b);
    let other = member("foreign", "west", &foreign);
    let mut info = json!({
        "brokerAddrTable":{"a":first,"b":second,"foreign":other},
        "clusterAddrTable":{"east":["a","b"],"west":["foreign"]}
    });
    let queue = |name: &str, read: u32, write: u32, perm: u32| json!({"brokerName":name,"readQueueNums":read,"writeQueueNums":write,"perm":perm,"topicSysFlag":0});
    let mut route = json!({
        "brokerDatas":[other,second,first],
        "queueDatas":[queue("b",4,0,4),queue("foreign",90,90,6),queue("a",2,3,6)],
        "filterServerTable":{"foreign":["private-address"]},
        "orderTopicConf":"private-config"
    });
    match case {
        Case::Shared | Case::Missing | Case::DiscoveryDenied | Case::RouteDenied => {}
        Case::Subset => {
            route["brokerDatas"] = json!([first]);
            route["queueDatas"] = json!([queue("a", 2, 3, 6)]);
        }
        Case::DiscoveryDrift => info["brokerAddrTable"]["b"]["brokerAddrs"]["0"] = json!(endpoint(&replacement)),
        Case::AmbiguousMembership => info["clusterAddrTable"]["west"] = json!(["foreign", "b"]),
        Case::DuplicateMembership => info["clusterAddrTable"]["east"] = json!(["a", "b", "a"]),
        Case::MissingForeignMembership => info["clusterAddrTable"]["west"] = json!([]),
        Case::AmbiguousForeignMembership => info["clusterAddrTable"]["north"] = json!(["foreign"]),
        Case::ForeignOnly => {
            route["brokerDatas"] = json!([other]);
            route["queueDatas"] = json!([queue("foreign", 90, 90, 6)]);
        }
        Case::RouteDrift => route["brokerDatas"][2]["brokerAddrs"]["0"] = json!(endpoint(&replacement)),
        Case::ForeignDrift => route["brokerDatas"][0]["brokerAddrs"]["0"] = json!(endpoint(&replacement)),
        Case::AliasedBrokerId => route["brokerDatas"][2]["brokerAddrs"]["00"] = json!(endpoint(&a)),
        Case::WrongCluster => route["brokerDatas"][2]["cluster"] = json!("west"),
        Case::DuplicateQueue => route["queueDatas"][2]["brokerName"] = json!("b"),
        Case::OrphanQueue => route["queueDatas"][2]["brokerName"] = json!("unknown"),
        Case::InvalidRead => route["queueDatas"][2]["readQueueNums"] = json!(0),
        Case::InvalidWrite => route["queueDatas"][2]["writeQueueNums"] = json!(u32::MAX),
        Case::Static => {
            route["topicQueueMappingByBroker"] = json!({"a":{
                "topic":"Orders","scope":"east","totalQueues":2,"bname":"a","epoch":1,"dirty":false,"currIdMap":{"0":0}
            }});
        }
    }

    let mut calls = Vec::new();
    let respond = |command: &RemotingCommand| {
        assert_eq!(command.ext_field("AccessKey"), Some("selected-user"));
        assert_eq!(command.ext_field("SecurityToken"), Some("session-marker"));
        assert!(command.ext_field("Signature").is_some());
        let code = RequestCode::from(command.code());
        calls.push(code);
        let body = match code {
            RequestCode::GetBrokerClusterInfo if case == Case::DiscoveryDenied => {
                return RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission);
            }
            RequestCode::GetBrokerClusterInfo => &info,
            RequestCode::GetRouteinfoByTopic => {
                assert_eq!(command.ext_field("topic"), Some("Orders"));
                if case == Case::RouteDenied {
                    return RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission);
                }
                if case == Case::Missing {
                    return RemotingCommand::create_response_command_with_code(ResponseCode::TopicNotExist);
                }
                &route
            }
            _ => panic!("unexpected request: {code:?}"),
        };
        RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(body).unwrap())
    };
    let credentials =
        AdminCredentials::try_new("selected-user", "secret-marker", Some("session-marker".into())).unwrap();
    let request = ScopedTopicRequest::try_new(" Orders ").unwrap();
    let query = TopicService::query_scoped_topic_route(request, &pins, Some(credentials), runtime.clone());
    let result = tokio::select! {
        biased;
        _ = a.accept() => panic!("broker a contacted"),
        _ = b.accept() => panic!("broker b contacted"),
        _ = foreign.accept() => panic!("foreign broker contacted"),
        _ = replacement.accept() => panic!("unverified endpoint contacted"),
        _ = serve(&ns, respond) => unreachable!(),
        value = tokio::time::timeout(Duration::from_secs(10), Box::pin(query)) => value.unwrap(),
    };
    if matches!(
        case,
        Case::DiscoveryDrift | Case::AmbiguousMembership | Case::DuplicateMembership | Case::DiscoveryDenied
    ) {
        assert_eq!(calls, [RequestCode::GetBrokerClusterInfo], "{case:?}");
    } else {
        assert_eq!(
            calls,
            [RequestCode::GetBrokerClusterInfo, RequestCode::GetRouteinfoByTopic],
            "{case:?}"
        );
    }
    match case {
        Case::Shared | Case::Subset => {
            let mut brokers = vec![ScopedTopicBroker {
                name: "a".into(),
                read_queues: 2,
                write_queues: 3,
                permissions: 6,
            }];
            if case == Case::Shared {
                brokers.push(ScopedTopicBroker {
                    name: "b".into(),
                    read_queues: 4,
                    write_queues: 0,
                    permissions: 4,
                });
            }
            assert_eq!(
                result.unwrap(),
                ScopedTopicRoute {
                    cluster: "east".into(),
                    topic: "Orders".into(),
                    brokers
                }
            );
        }
        // A topic that exists only in another cluster looks the same as a missing one.
        Case::Missing | Case::ForeignOnly => {
            let error = result.unwrap_err();
            assert_eq!(error.code(), rocketmq_error::ROUTE_TOPIC_NOT_FOUND.code(), "{case:?}");
            assert!(!ClusterService::is_out_of_scope(&error));
        }
        Case::DiscoveryDenied | Case::RouteDenied => {
            let error = result.unwrap_err();
            assert_eq!(error.code(), rocketmq_error::AUTH_PERMISSION_DENIED.code());
            assert!(!ClusterService::is_out_of_scope(&error));
        }
        _ => assert!(ClusterService::is_out_of_scope(&result.unwrap_err()), "{case:?}"),
    }
}
