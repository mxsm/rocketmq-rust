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

//! Exercise the task boundary with exact signed reads and no external cluster.
use std::cell::RefCell;
use std::net::SocketAddr;

use bytes::{Bytes, BytesMut};
use rocketmq_model::message::{StoredMessage, SysFlag};
use rocketmq_protocol::message::frame::encode_frame;

use super::*;

const WHEN: &str = "2026-12-12T10:00:00+08:00";
const KEY: &str = "private-key-marker";

fn pins(ns: String, broker: String) -> DoctorRequest {
    DoctorRequest::try_new(ns, "east".into(), "probe".into(), [("a".into(), broker)].into()).unwrap()
}

#[test]
fn reviews_reject_non_business_scopes_and_invalid_identifiers_before_startup() {
    for (group, topic) in [
        ("billing", "%RETRY%billing"),
        ("billing", "RMQ_SYS_TRACE_TOPIC"),
        ("billing", "orders.created"),
        ("billing.consumer", "Orders"),
    ] {
        assert!(Task::plan_offset("east", group, topic, WHEN).is_err());
    }
    assert!(Task::plan_offset("east", "billing", "Orders", "2026-12-12T10:00:00-00:00").is_err());
    let pins = pins("ns.example.test:9876".into(), "broker.example.test:10911".into());
    let inspect = |lookup, since| Task::inspect_message(&pins, "Orders", lookup, None, since);
    for lookup in [
        Lookup::Key("two keys".into()),
        Lookup::UniqueId(" leading".into()),
        Lookup::PhysicalId("7F00000100002A9F0000000000000001".into()),
    ] {
        assert!(inspect(lookup, Duration::from_secs(1)).is_err());
    }
    for since in [Duration::ZERO, Duration::from_millis(1001), Duration::from_secs(86401)] {
        assert!(inspect(Lookup::Key(KEY.into()), since).is_err());
    }
    let by_key = inspect(
        Lookup::Key("7F00000100002A9F0000000000000001".into()),
        Duration::from_secs(86400),
    )
    .unwrap();
    assert_eq!(by_key.id(), "inspect.message");
    assert_eq!(by_key.timeout(), Duration::from_secs(60));
    let plan = Task::plan_offset("east", "billing", "Orders", WHEN).unwrap();
    assert_eq!(plan.id(), "plan.offset");
    assert_eq!(plan.timeout(), Duration::from_secs(60));
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Preview,
    List,
    Pick,
    Cancel,
    Timeout,
}

struct Picker {
    case: Case,
    shown: Arc<Notify>,
}

impl Observer for Picker {
    async fn choose(&self, rows: Vec<CandidateOutput>) -> Choice {
        assert_eq!(rows.len(), 2);
        assert_eq!(
            (rows[1].number, rows[1].label.as_str(), rows[1].queue),
            (2, "msg-02", 1)
        );
        assert_eq!(rows[1].offset, "22");
        assert!(!serde_json::to_string(&rows).unwrap().contains("private-"));
        if self.case == Case::Pick {
            return Choice::Select(2);
        }
        // Only signal after the picker owns the candidate list. The stop
        // signal must drop this pending selection without following a row.
        self.shown.notify_one();
        pending().await
    }
}

fn matches(address: SocketAddr, request: &RemotingCommand) -> RemotingCommand {
    assert_eq!(request.ext_field("key"), Some(KEY));
    assert_eq!(request.ext_field("indexType"), Some("K"));
    let end = request.ext_field("endTimestamp").unwrap().parse::<i64>().unwrap();
    let mut body = BytesMut::new();
    for queue in [1, 0] {
        let mut message = StoredMessage {
            topic: "Orders".into(),
            body: Some(Bytes::from_static(b"private-body-marker")),
            ..Default::default()
        };
        message.meta.queue_id = queue;
        message.meta.store_host = address.into();
        message.meta.store_timestamp = end - 2_000 - i64::from(queue);
        message.meta.queue_offset = 21 + i64::from(queue);
        message.meta.commit_log_offset = 42 + i64::from(queue);
        message.meta.sys_flag = SysFlag::from_bits(1);
        message.properties.set("KEYS", KEY).unwrap();
        message.properties.set("UNIQ_KEY", "private-id-marker").unwrap();
        encode_frame(&message, &mut body).unwrap();
    }
    let mut reply = RemotingCommand::create_response_command_with_code(0).set_body(body.freeze());
    reply
        .add_ext_field("indexLastUpdateTimestamp", "1")
        .add_ext_field("indexLastUpdatePhyoffset", "1");
    reply
}

fn broker_read(address: SocketAddr, request: &RemotingCommand, case: Case) -> RemotingCommand {
    let mut response = RemotingCommand::create_response_command_with_code(0);
    match (case, RequestCode::from(request.code())) {
        (Case::Preview, RequestCode::QueryConsumerOffset) => {
            assert_eq!(request.ext_field("offsetPlanProbe"), Some("v1"));
            assert_eq!(request.ext_field("consumerGroup"), Some("billing"));
            let proof = json!({"version":"v1","cluster":"east","broker":"a","brokerId":0,
                "role":"ASYNC_MASTER","instance":"a".repeat(32),"group":"billing","topic":"Orders",
                "queueId":0,"readQueues":1,"source":"offset_table","pending":false,
                "conditional":"338-v1","minimum":0,"maximum":40});
            response
                .add_ext_field("offset", "30")
                .add_ext_field("offsetPlanProof", proof.to_string());
        }
        (Case::Preview, RequestCode::SearchOffsetByTimestamp) => {
            assert_eq!(request.ext_field("timestamp"), Some("1797040800000"));
            response.add_ext_field("offset", "10");
        }
        (_, RequestCode::QueryMessage) if case != Case::Preview => return matches(address, request),
        (Case::Pick, RequestCode::QueryConsumerOffset) => {
            assert_eq!(request.ext_field("consumerGroup"), Some("billing"));
            assert_eq!(request.ext_field("queueId"), Some("1"));
            assert_eq!(request.ext_field("setZeroIfNotFound"), Some("false"));
            response.add_ext_field("offset", "19");
        }
        (Case::Pick, RequestCode::GetConsumerConnectionList) => {
            return RemotingCommand::create_response_command_with_code(206);
        }
        _ => panic!("unexpected broker request {}", request.code()),
    }
    response
}

#[test]
fn preview_and_message_selection_allow_only_the_expected_reads() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("admin-review"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    for case in [Case::Preview, Case::List, Case::Pick, Case::Cancel, Case::Timeout] {
        owner.block_on(run(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

async fn run(runtime: &Arc<ClientRuntime>, case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = broker.local_addr().unwrap();
    let selected = pins(ns.local_addr().unwrap().to_string(), address.to_string());
    let credentials = AdminCredentials::try_new("reader", "test-secret", None).unwrap();
    let target = Target::verified("demo", &selected, false, Some(credentials));
    let count = if case == Case::Preview { 1 } else { 2 };
    let member =
        json!({"brokerName":"a","cluster":"east","brokerAddrs":{"0":address.to_string()},"enableActingMaster":false});
    let info = json!({"brokerAddrTable":{"a":member},"clusterAddrTable":{"east":["a"]}});
    let route = json!({"brokerDatas":[member],"queueDatas":[
        {"brokerName":"a","readQueueNums":count,"writeQueueNums":count,"perm":6,"topicSysFlag":0}
    ],"filterServerTable":{}});
    let ns_calls = Cell::new(0);
    let broker_calls = RefCell::new(Vec::new());
    let discovery = |cmd: &RemotingCommand| {
        ns_calls.set(ns_calls.get() + 1);
        assert!(cmd.ext_field("Signature").is_some());
        let body = match RequestCode::from(cmd.code()) {
            RequestCode::GetBrokerClusterInfo => &info,
            RequestCode::GetRouteinfoByTopic => {
                assert_eq!(cmd.ext_field("topic"), Some("Orders"));
                &route
            }
            _ => panic!("unexpected discovery request"),
        };
        RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(body).unwrap())
    };
    let reply = |cmd: &RemotingCommand| {
        assert!(cmd.ext_field("Signature").is_some());
        broker_calls.borrow_mut().push(RequestCode::from(cmd.code()));
        broker_read(address, cmd, case)
    };
    let operation = async {
        let inspect = |scope| {
            Task::inspect_message(
                scope,
                "Orders",
                Lookup::Key(KEY.into()),
                Some("billing".into()),
                Duration::from_secs(60),
            )
            .unwrap()
        };
        let other = pins(selected.nameserver().to_owned(), "other.example.test:10911".into());
        let rejected = target.run(runtime.clone(), inspect(&other), pending()).await;
        assert_eq!(rejected.status, Status::Invalid);
        assert_eq!(ns_calls.get(), 0);
        if case == Case::Preview {
            let plan = Task::plan_offset("east", "billing", "Orders", WHEN).unwrap();
            return target.run(runtime.clone(), plan, pending()).await;
        }
        let task = inspect(&selected);
        if case == Case::List {
            return target.run(runtime.clone(), task, pending()).await;
        }
        let shown = Arc::new(Notify::new());
        let picker = Picker {
            case,
            shown: shown.clone(),
        };
        if case == Case::Timeout {
            // Drive the same deadline path with a notification instead of a real 60 s wait.
            let Task::InspectMessage(request) = task else {
                unreachable!()
            };
            let stop = async {
                shown.notified().await;
                Stop::Deadline
            }
            .shared();
            return request.execute(&target, runtime.clone(), stop, &picker).await;
        }
        target
            .run_observed(runtime.clone(), task, shown.notified(), picker)
            .await
    };
    let report = tokio::select! {
        _ = serve(&ns, discovery) => unreachable!(),
        _ = serve(&broker, reply) => unreachable!(),
        result = tokio::time::timeout(Duration::from_secs(12), Box::pin(operation)) => result.unwrap(),
    };
    assert_eq!(report.scope.context.as_deref(), Some("demo"));
    let wire = serde_json::to_string(&report).unwrap();
    for secret in ["private-", "test-secret", "127.0.0.1", "remote-secret-marker"] {
        assert!(!wire.contains(secret));
    }
    use RequestCode::{GetConsumerConnectionList, QueryConsumerOffset, QueryMessage, SearchOffsetByTimestamp};
    match report.data {
        Data::Plan(plan) if case == Case::Preview => {
            assert_eq!(report.status, Status::Planned);
            assert_eq!(plan.remote_writes, 0);
            assert!(plan.eligible && plan.saved_review.is_none());
            assert_eq!(plan.impact_offsets.as_deref(), Some("20"));
            assert_eq!(plan.queues[0].delta, Some(-20));
            assert_eq!(ns_calls.get(), 4);
            assert_eq!(
                *broker_calls.borrow(),
                [QueryConsumerOffset, SearchOffsetByTimestamp, QueryConsumerOffset]
            );
        }
        Data::Message(message) => {
            assert_eq!(message.candidates.len(), 2);
            assert_eq!(ns_calls.get(), 2);
            if case == Case::Pick {
                assert_eq!(report.status, Status::Complete);
                assert_eq!(message.selected, Some(2));
                assert_eq!(message.progress.unwrap().gap, Some(3));
                assert_eq!(
                    *broker_calls.borrow(),
                    [QueryMessage, QueryConsumerOffset, GetConsumerConnectionList]
                );
            } else {
                assert!(message.selected.is_none() && message.progress.is_none());
                assert_eq!(*broker_calls.borrow(), [QueryMessage]);
                match case {
                    Case::List => assert_eq!(report.status, Status::Complete),
                    Case::Cancel => assert_eq!(report.status, Status::Cancelled),
                    Case::Timeout => {
                        assert_eq!(report.status, Status::Timeout);
                        assert!(report.warnings.contains(&"deadline"));
                    }
                    _ => unreachable!(),
                }
            }
        }
        _ => panic!("unexpected review outcome: {:?}", report.status),
    }
}
