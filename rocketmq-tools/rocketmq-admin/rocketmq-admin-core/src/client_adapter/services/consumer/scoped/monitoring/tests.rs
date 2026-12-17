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

use std::cell::RefCell;

use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
use rocketmq_protocol::protocol::body::subscription_group_wrapper::SubscriptionGroupWrapper;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::net::TcpListener;

use super::super::tests::assert_signed;
use super::*;
use crate::client_adapter::security::with_aggregate_permission_check;
use crate::client_adapter::services::cluster::ClusterService;
use crate::read_client_adapter::{ClientRuntimeConfig, TelemetryHandle};
use crate::test_server::serve;

#[test]
fn scoped_monitoring_rejects_out_of_budget_schedules_before_connecting() {
    for (rounds, millis, events) in [
        (0, 1_000, 1),
        (11, 1_000, 1),
        (1, 999, 1),
        (1, 60_001, 1),
        (10, u64::MAX, 1),
        (4, 40_001, 1),
        (1, 1_000, 0),
        (1, 1_000, 257),
    ] {
        assert!(ScopedMonitoringRequest::try_new(rounds, millis, events).is_err());
    }
    assert!(ScopedMonitoringRequest::try_new(3, 60_000, 256).is_ok());
    assert!(ScopedMonitoringRequest::try_new(10, 1_000, 1).is_ok());
}

#[test]
fn scoped_monitoring_never_wraps_lag_or_presents_missing_data_as_zero() {
    let row = |offset| ScopedConsumerProgressRow {
        topic: "Orders".into(),
        broker_name: "a".into(),
        queue_id: 0,
        broker_offset: offset,
        consumer_offset: Some(1),
        pull_offset: None,
        last_timestamp: 0,
    };
    assert_eq!(lag_by_topic(vec![row(Some(0))]).unwrap()["Orders"].total, 0);
    assert!(lag_by_topic(vec![row(None)]).is_err());
    assert!(lag_by_topic(vec![row(Some(i64::MAX)), row(Some(3))]).is_err());
}

#[cfg(feature = "tls")]
#[tokio::test]
async fn scoped_monitoring_requires_a_verified_reply_before_counting_a_read_failure() {
    use crate::client_adapter::services::errors::broker_response_failed;

    crate::admin_transport::with_verified_tls(async {
        let failed = rocketmq_error::Error::new(&rocketmq_error::CORE_OPERATION_TIMED_OUT);
        assert!(stop_on_read_failure(&failed));
        assert!(stop_on_read_failure(&out_of_scope()));
        let reply = broker_response_failed("examineConsumeStats", ResponseCode::SystemError.to_i32());
        assert!(!stop_on_read_failure(&reply));
        Ok(())
    })
    .await
    .unwrap();
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Shared,
    Capped,
    // The shipping group's retry route lies only in the other cluster.
    ForeignGroup,
    DiscoveryDrift,
    RetryDrift,
    BadGroup,
    Denied,
    Cancelled,
}

#[test]
fn scoped_monitoring_pins_every_round_and_stops_on_drift() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("scoped-monitoring"))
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
        Case::Capped,
        Case::ForeignGroup,
        Case::DiscoveryDrift,
        Case::RetryDrift,
        Case::BadGroup,
        Case::Denied,
        Case::Cancelled,
    ] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

fn broker_reply(case: Case, broker: &str, trace: &RefCell<Vec<String>>, command: &RemotingCommand) -> RemotingCommand {
    assert_signed(command);
    let success = RemotingCommand::create_response_command_with_code(0);
    match RequestCode::from(command.code()) {
        RequestCode::GetAllSubscriptionGroupConfig => {
            trace.borrow_mut().push(format!("{broker}.groups"));
            let mut table = SubscriptionGroupWrapper::default();
            let groups = if broker == "a" {
                ["billing", "TOOLS_CONSUMER"]
            } else {
                ["billing", "shipping"]
            };
            for key in groups {
                let name = if case == Case::BadGroup { "different" } else { key };
                table
                    .subscription_group_table
                    .insert(key.into(), SubscriptionGroupConfig::new(name.into()));
            }
            success.set_body(serde_json::to_vec(&table).unwrap())
        }
        RequestCode::GetConsumeStats => {
            let group = command.ext_field("consumerGroup").unwrap();
            assert_eq!(command.ext_field("topic").unwrap_or_default(), "");
            trace.borrow_mut().push(format!("{broker}.{group}"));
            if case == Case::Denied {
                return RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission);
            }
            if group == "shipping" {
                return RemotingCommand::create_response_command_with_code(ResponseCode::SystemError);
            }
            assert_eq!(group, "billing");
            let mut stats = ConsumeStats::new();
            let mut offsets = OffsetWrapper::new();
            offsets.set_broker_offset(if broker == "a" { 3 } else { 7 });
            stats
                .offset_table
                .insert(MessageQueue::from_parts("Orders", broker, 0), offsets);
            success.set_body(stats.encode_java_compatible().unwrap())
        }
        _ => panic!("unexpected broker operation"),
    }
}

async fn check(runtime: &Arc<ClientRuntime>, case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let scope = DoctorRequest::try_new(
        endpoint(&ns),
        "east".into(),
        "probe".into(),
        BTreeMap::from([("a".into(), endpoint(&a)), ("b".into(), endpoint(&b))]),
    )
    .unwrap();
    let member = |name: &str, cluster: &str, socket: &TcpListener| {
        json!({
            "brokerName": name, "cluster":cluster, "brokerAddrs":{"0":endpoint(socket)}, "enableActingMaster":false
        })
    };
    let first = member("a", "east", &a);
    let second = member("b", "east", &b);
    let other = member("foreign", "west", &foreign);
    let mut info = json!({
        "brokerAddrTable":{"a":first, "b":second, "foreign":other},
        "clusterAddrTable":{"east":["a","b"], "west":["foreign"]}
    });
    let queue =
        |name: &str| json!({"brokerName":name, "readQueueNums":1, "writeQueueNums":1, "perm":6, "topicSysFlag":0});
    let mut shared = json!({
        "brokerDatas":[other,first,second],
        "queueDatas":[queue("foreign"),queue("a"),queue("b")],
        "filterServerTable":{}
    });
    let shipping = if case == Case::ForeignGroup {
        json!({"brokerDatas":[other], "queueDatas":[queue("foreign")], "filterServerTable":{}})
    } else {
        json!({"brokerDatas":[second], "queueDatas":[queue("b")], "filterServerTable":{}})
    };
    let trace = RefCell::new(Vec::new());
    let mut round = 0;
    let discovery = |command: &RemotingCommand| {
        assert_signed(command);
        let body = match RequestCode::from(command.code()) {
            RequestCode::GetBrokerClusterInfo => {
                trace.borrow_mut().push("cluster".into());
                round += 1;
                if round == 2 && case == Case::DiscoveryDrift {
                    info["brokerAddrTable"]["b"]["brokerAddrs"]["0"] = json!(endpoint(&foreign));
                }
                &info
            }
            RequestCode::GetRouteinfoByTopic => {
                let topic = command.ext_field("topic").unwrap();
                trace.borrow_mut().push(topic.to_string());
                match topic {
                    "%RETRY%TOOLS_CONSUMER" => {
                        return RemotingCommand::create_response_command_with_code(ResponseCode::TopicNotExist)
                    }
                    "%RETRY%billing" => {
                        if round == 2 && case == Case::RetryDrift {
                            shared["brokerDatas"][2]["brokerAddrs"]["0"] = json!(endpoint(&foreign));
                        }
                        &shared
                    }
                    "%RETRY%shipping" => &shipping,
                    _ => panic!("unexpected group"),
                }
            }
            _ => panic!("unexpected NameServer operation"),
        };
        RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(body).unwrap())
    };

    let limit = if matches!(case, Case::Shared | Case::ForeignGroup) {
        12
    } else {
        2
    };
    let request = ScopedMonitoringRequest::try_new(3, 5_000, limit).unwrap();
    let credentials =
        AdminCredentials::try_new("selected-user", "secret-marker", Some("session-marker".into())).unwrap();
    let mut intervals = Vec::new();
    let mut updates = Vec::new();
    let progress = |result: &MonitoringResult| {
        updates.push(result.clone());
        if case == Case::Cancelled {
            return Err(admin_operation_failed("monitoring", "cancelled"));
        }
        Ok(())
    };
    let query = with_aggregate_permission_check(
        &[RequestCode::GetAllSubscriptionGroupConfig, RequestCode::GetConsumeStats],
        async {
            if case == Case::Cancelled {
                return ConsumerService::start_scoped_monitoring(
                    request,
                    &scope,
                    Some(credentials),
                    runtime.clone(),
                    progress,
                )
                .await;
            }
            let mut admin = scoped_session(&scope, Some(credentials), runtime.clone()).await?;
            let result = request
                .run(&admin, &scope, progress, |interval| {
                    intervals.push(interval);
                    std::future::ready(())
                })
                .await;
            admin.shutdown().await;
            result
        },
    );
    let result = tokio::select! {
        biased;
        _ = foreign.accept() => panic!("foreign broker contacted"),
        _ = serve(&ns, discovery) => unreachable!(),
        _ = serve(&a, |cmd| broker_reply(case, "a", &trace, cmd)) => unreachable!(),
        _ = serve(&b, |cmd| broker_reply(case, "b", &trace, cmd)) => unreachable!(),
        value = tokio::time::timeout(Duration::from_secs(10), Box::pin(query)) => value.unwrap(),
    };

    const ROUND: &[&str] = &[
        "cluster",
        "a.groups",
        "b.groups",
        "%RETRY%TOOLS_CONSUMER",
        "%RETRY%billing",
        "a.billing",
        "b.billing",
        "%RETRY%shipping",
        "b.shipping",
    ];
    let (expected, waits, completed) = match case {
        Case::Shared | Case::Capped => (ROUND.repeat(3), 2, 3),
        // The foreign group is skipped without a broker read; the scan goes on.
        Case::ForeignGroup => (ROUND[..8].repeat(3), 2, 3),
        Case::DiscoveryDrift => ([ROUND, &ROUND[..1]].concat(), 1, 1),
        Case::RetryDrift => ([ROUND, &ROUND[..5]].concat(), 1, 1),
        Case::BadGroup => (ROUND[..2].to_vec(), 0, 0),
        Case::Denied => (ROUND[..6].to_vec(), 0, 0),
        Case::Cancelled => (ROUND.to_vec(), 0, 1),
    };
    assert_eq!(*trace.borrow(), expected, "{case:?}");
    assert_eq!(intervals, vec![Duration::from_secs(5); waits]);
    assert_eq!(updates.len(), completed);
    // Without the shipping read failure a round has no error event.
    let (errors, events) = if case == Case::ForeignGroup { (0, 3) } else { (1, 4) };
    for (index, snapshot) in updates.iter().enumerate() {
        assert_eq!(snapshot.rounds_completed as usize, index + 1);
        assert_eq!(snapshot.groups_scanned, (index + 1) * 3);
        assert_eq!(snapshot.error_count, (index + 1) * errors);
        assert_eq!(snapshot.events.len(), limit.min((index + 1) * events));
        assert_eq!(snapshot.truncated, limit < (index + 1) * events);
        assert!(matches!(&snapshot.events[1], MonitoringEvent::UndoneMsgs {
            consumer_group, topic, undone_msgs_total:10, undone_msgs_single_mq:7, ..
        } if consumer_group == "billing" && topic == "Orders"));
        let encoded = serde_json::to_string(snapshot).unwrap();
        for forbidden in ["foreign", "secret-marker", "127.0.0.1", "ConsumerRunningInfo"] {
            assert!(!encoded.contains(forbidden));
        }
    }
    match case {
        Case::Shared | Case::Capped | Case::ForeignGroup => assert_eq!(&result.unwrap(), updates.last().unwrap()),
        Case::DiscoveryDrift | Case::RetryDrift | Case::BadGroup => {
            assert!(ClusterService::is_out_of_scope(&result.unwrap_err()))
        }
        Case::Denied => assert!(is_permission_denied(&result.unwrap_err())),
        Case::Cancelled => assert!(result.is_err()),
    }
}
