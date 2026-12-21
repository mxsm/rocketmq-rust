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

use std::time::Duration;

use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::net::TcpListener;

use super::*;
use crate::client_adapter::security::with_aggregate_permission_check;
use crate::client_adapter::services::cluster::ClusterService;
use crate::read_client_adapter::{ClientRuntimeConfig, TelemetryHandle};
use crate::test_server::serve;

#[test]
fn scoped_consumer_progress_rejects_invalid_selections_before_opening_a_session() {
    for invalid in [
        "",
        "  ",
        "\torders",
        "orders\n",
        "orders *",
        "*",
        "?",
        "x/y",
        "two groups",
        "组",
    ] {
        assert!(ScopedConsumerProgressRequest::try_new(invalid, None).is_err());
        assert!(ScopedConsumerProgressRequest::try_new("orders", Some(invalid)).is_err());
    }
    assert!(ScopedConsumerProgressRequest::try_new(&"x".repeat(129), None).is_err());
    assert!(ScopedConsumerProgressRequest::try_new("orders", Some(&"x".repeat(128))).is_err());
    assert!(ScopedConsumerProgressRequest::try_new(&"x".repeat(128), Some(&"t".repeat(127))).is_ok());
}

#[test]
fn scoped_consumer_progress_preserves_zero_missing_negative_and_large_differences() {
    let mut offsets = OffsetWrapper::new();
    let queue = MessageQueue::from_parts("Orders", "a", 0);
    let row = |value: &OffsetWrapper| ScopedConsumerProgressRow::from_offsets((queue.clone(), value.clone()));
    assert_eq!(row(&offsets).diff(), Some(0));
    offsets.set_broker_offset(i64::MAX);
    assert_eq!(row(&offsets).diff(), Some(i64::MAX));
    offsets.set_consumer_offset(5);
    offsets.set_broker_offset(3);
    assert_eq!(row(&offsets).diff(), Some(-2));
    offsets.set_pull_offset(-1);
    assert_eq!(row(&offsets).inflight(), None);
    offsets.set_broker_offset(i64::MIN);
    assert_eq!(row(&offsets).diff(), None);
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Shared,
    TopicFilter,
    MissingRoute,
    ForeignRoute,
    EmptyStats,
    DiscoveryDrift,
    RetryDrift,
    WrongBroker,
    Denied,
}

#[test]
fn scoped_consumer_progress_pins_signed_reads_on_a_shared_nameserver() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("scoped-progress"))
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
        Case::TopicFilter,
        Case::MissingRoute,
        Case::ForeignRoute,
        Case::EmptyStats,
        Case::DiscoveryDrift,
        Case::RetryDrift,
        Case::WrongBroker,
        Case::Denied,
    ] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

pub(super) fn assert_signed(command: &RemotingCommand) {
    assert_eq!(command.ext_field("AccessKey"), Some("selected-user"));
    assert_eq!(command.ext_field("SecurityToken"), Some("session-marker"));
    assert!(command.ext_field("Signature").is_some());
}

fn stats_reply(case: Case, broker: &str, command: &RemotingCommand) -> RemotingCommand {
    assert_signed(command);
    assert_eq!(RequestCode::from(command.code()), RequestCode::GetConsumeStats);
    assert_eq!(command.ext_field("consumerGroup"), Some("billing"));
    let topic = if case == Case::TopicFilter { "Orders" } else { "" };
    assert_eq!(command.ext_field("topic").unwrap_or_default(), topic);
    if case == Case::Denied {
        return RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission);
    }

    let mut stats = ConsumeStats::new();
    if case != Case::EmptyStats {
        let name = if case == Case::WrongBroker { "foreign" } else { broker };
        let mut sample = OffsetWrapper::new();
        sample.set_broker_offset(i64::MAX);
        stats
            .offset_table
            .insert(MessageQueue::from_parts("Orders", name, 0), sample);
        if case == Case::Shared && broker == "a" {
            let mut missing = OffsetWrapper::new();
            missing.set_consumer_offset(-1);
            stats
                .offset_table
                .insert(MessageQueue::from_parts("Returns", name, 0), missing);
        }
    }
    RemotingCommand::create_response_command_with_code(0).set_body(stats.encode_java_compatible().unwrap())
}

async fn check(runtime: &Arc<ClientRuntime>, case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let pins = DoctorRequest::try_new(
        endpoint(&ns),
        "east".into(),
        "probe".into(),
        BTreeMap::from([("a".into(), endpoint(&a)), ("b".into(), endpoint(&b))]),
    )
    .unwrap();
    let member = |name: &str, cluster: &str, socket: &TcpListener| json!({"brokerName": name, "cluster":cluster, "brokerAddrs":{"0":endpoint(socket)}, "enableActingMaster":false});
    let first = member("a", "east", &a);
    let second = member("b", "east", &b);
    let other = member("foreign", "west", &foreign);
    let mut info = json!({
        "brokerAddrTable":{"a":first, "b":second, "foreign":other},
        "clusterAddrTable":{"east":["a","b"], "west":["foreign"]}
    });
    let queue =
        |name: &str| json!({"brokerName":name, "readQueueNums":1, "writeQueueNums":1, "perm":6, "topicSysFlag":0});
    let mut route = json!({
        "brokerDatas":[other,first,second],
        "queueDatas":[queue("foreign"),queue("a"),queue("b")],
        "filterServerTable":{}
    });
    match case {
        Case::DiscoveryDrift => info["brokerAddrTable"]["b"]["brokerAddrs"]["0"] = json!(endpoint(&foreign)),
        Case::RetryDrift => route["brokerDatas"][2]["brokerAddrs"]["0"] = json!(endpoint(&foreign)),
        Case::TopicFilter => {
            route["brokerDatas"].as_array_mut().unwrap().pop();
            route["queueDatas"].as_array_mut().unwrap().pop();
        }
        Case::ForeignRoute => {
            route["brokerDatas"] = json!([other]);
            route["queueDatas"] = json!([queue("foreign")]);
        }
        _ => {}
    }

    let mut names = Vec::new();
    let discovery = |command: &RemotingCommand| {
        assert_signed(command);
        let code = RequestCode::from(command.code());
        let body = match code {
            RequestCode::GetBrokerClusterInfo => &info,
            RequestCode::GetRouteinfoByTopic => {
                assert_eq!(command.ext_field("topic"), Some("%RETRY%billing"));
                &route
            }
            _ => panic!("unexpected discovery request"),
        };
        names.push(code);
        if case == Case::MissingRoute && code == RequestCode::GetRouteinfoByTopic {
            return RemotingCommand::create_response_command_with_code(ResponseCode::TopicNotExist);
        }
        RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(body).unwrap())
    };

    let topic = (case == Case::TopicFilter).then_some(" Orders ");
    let request = ScopedConsumerProgressRequest::try_new(" billing ", topic).unwrap();
    let credentials =
        AdminCredentials::try_new("selected-user", "secret-marker", Some("session-marker".into())).unwrap();
    let query = with_aggregate_permission_check(
        &[RequestCode::GetConsumeStats],
        ConsumerService::query_scoped_consumer_progress(request, &pins, Some(credentials), runtime.clone()),
    );
    let (mut a_calls, mut b_calls) = (0, 0);
    let result = tokio::select! {
        biased;
        _ = foreign.accept() => panic!("foreign broker contacted"),
        _ = serve(&ns, discovery) => unreachable!(),
        _ = serve(&a, |command| {a_calls += 1; stats_reply(case, "a", command)}) => unreachable!(),
        _ = serve(&b, |command| {b_calls += 1; stats_reply(case, "b", command)}) => unreachable!(),
        value = tokio::time::timeout(Duration::from_secs(10), Box::pin(query)) => value.unwrap(),
    };
    let calls = (a_calls, b_calls);
    if case == Case::DiscoveryDrift {
        assert_eq!(names, [RequestCode::GetBrokerClusterInfo]);
    } else {
        assert_eq!(
            names,
            [RequestCode::GetBrokerClusterInfo, RequestCode::GetRouteinfoByTopic]
        );
    }
    match case {
        Case::Shared => {
            assert_eq!(calls, (1, 1));
            let rows = result.unwrap();
            let keys: Vec<_> = rows
                .iter()
                .map(|row| (row.topic.as_str(), row.broker_name.as_str(), row.queue_id))
                .collect();
            assert_eq!(keys, [("Orders", "a", 0), ("Orders", "b", 0), ("Returns", "a", 0)]);
            assert_eq!(rows[0].diff(), Some(i64::MAX));
            assert_eq!(rows[1].diff(), Some(i64::MAX));
            assert_eq!(rows[2].diff(), None);
        }
        Case::TopicFilter => {
            assert_eq!(calls, (1, 0));
            assert_eq!(result.unwrap().len(), 1);
        }
        // A retry route only in another cluster reads like a missing one.
        Case::MissingRoute | Case::ForeignRoute | Case::EmptyStats => {
            assert_eq!(calls, if case == Case::EmptyStats { (1, 1) } else { (0, 0) });
            assert!(result.unwrap().is_empty());
        }
        Case::DiscoveryDrift | Case::RetryDrift | Case::WrongBroker => {
            assert_eq!(calls, if case == Case::WrongBroker { (1, 0) } else { (0, 0) });
            assert!(ClusterService::is_out_of_scope(&result.unwrap_err()));
        }
        Case::Denied => {
            assert_eq!(calls, (1, 0));
            let error = result.unwrap_err();
            assert_eq!(error.code(), rocketmq_error::AUTH_PERMISSION_DENIED.code());
            assert!(!ClusterService::is_out_of_scope(&error));
        }
    }
}
