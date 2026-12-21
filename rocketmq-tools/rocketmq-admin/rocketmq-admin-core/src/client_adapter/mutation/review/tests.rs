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

//! Real SDK against signed, in-process NameServer and Broker peers.

use super::*;
use crate::core::security::AdminCredentials;
use crate::core::supervised_mutation::RequestMode;
use crate::core::topic::TopicUpdateStatus;
use crate::read_client_adapter::{ClientRuntimeConfig, TelemetryHandle};
use crate::test_server::{serve, serve_optional};
use rocketmq_client_rust::ClientRuntime;
use rocketmq_model::topic::TopicConfig;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::subscription::subscription_group_config::SubscriptionGroupConfig;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::{json, Value};
use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Case {
    GroupVersion,
    PinnedMode,
    Direct,
    Unchanged,
    AllDrift,
    Race,
    Rejected,
    Lost,
    Cancel,
    Close,
    CancelPreflight,
    Moved,
    Replica,
    QueueDrift,
    QueueRace,
    ChangedPreflight,
    ChangedRecheck,
    DuplicateInstance,
    Restarted,
    PendingInitial,
    PendingCommit,
    MissingCommit,
    Forward,
    NoOffset,
    NoProof,
    Ambiguous,
}

impl Case {
    fn change(self) -> ReviewChange {
        match self {
            Self::GroupVersion => ReviewChange::Group {
                group: "workers".into(),
                replacement: SubscriptionGroupReplacement {
                    consume_enable: true,
                    consume_from_min_enable: true,
                    consume_broadcast_enable: true,
                    consume_message_orderly: false,
                    retry_queue_nums: 3,
                    retry_max_times: 17,
                    broker_id: 0,
                    which_broker_when_consume_slowly: 1,
                    notify_consumer_ids_changed_enable: true,
                    group_sys_flag: 0,
                    consume_timeout_minute: 15,
                },
            },
            Self::PinnedMode => ReviewChange::Mode {
                topic: "Orders".into(),
                group: "workers".into(),
                replacement: RequestModeValue {
                    mode: RequestMode::Pop,
                    pop_share_queue_num: 4,
                },
            },
            Self::QueueDrift
            | Self::QueueRace
            | Self::Forward
            | Self::NoOffset
            | Self::NoProof
            | Self::Ambiguous
            | Self::ChangedPreflight
            | Self::ChangedRecheck
            | Self::DuplicateInstance
            | Self::Restarted
            | Self::PendingInitial
            | Self::PendingCommit
            | Self::MissingCommit => ReviewChange::Offset {
                topic: "Orders".into(),
                group: "workers".into(),
                timestamp: 125,
                force: false,
            },
            _ => ReviewChange::Config(BrokerMutationConfigPatch {
                default_topic_queue_nums: Some(if self == Self::Unchanged { 4 } else { 12 }),
                ..Default::default()
            }),
        }
    }
}

#[test]
fn reviewed_changes_check_every_master_before_a_single_conditional_attempt() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("reviewed-changes"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    use Case::*;
    for case in [
        GroupVersion,
        PinnedMode,
        Direct,
        Unchanged,
        AllDrift,
        Race,
        Rejected,
        Lost,
        Cancel,
        Close,
        CancelPreflight,
        Moved,
        Replica,
        QueueDrift,
        QueueRace,
        ChangedPreflight,
        ChangedRecheck,
        DuplicateInstance,
        Restarted,
        PendingInitial,
        PendingCommit,
        MissingCommit,
        Forward,
        NoOffset,
        NoProof,
        Ambiguous,
    ] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

fn address(listener: &TcpListener) -> String {
    listener.local_addr().unwrap().to_string()
}

fn signed(command: &RemotingCommand) -> RequestCode {
    assert!(command.ext_field("Signature").is_some());
    assert_eq!(command.ext_field("AccessKey"), Some("reviewer"));
    RequestCode::from(command.code())
}

fn reply(value: Value) -> RemotingCommand {
    RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&value).unwrap())
}

fn header(key: &str, value: impl Into<String>) -> RemotingCommand {
    let mut response = RemotingCommand::create_success_response_command();
    response.add_ext_field(key.to_owned(), value.into());
    response
}

type Sent = (&'static str, Option<i32>);

struct Peers {
    case: Case,
    confirmed: Cell<bool>,
    probes: Cell<usize>,
    writes: RefCell<Vec<Sent>>,
    handle: RefCell<Option<TopicUpdateTracker>>,
    stop: tokio::sync::Notify,
}

impl Peers {
    fn broker(&self, name: &'static str, command: &RemotingCommand) -> Option<RemotingCommand> {
        use RequestCode::*;
        let case = self.case;
        let confirmed = self.confirmed.get();
        assert!(!matches!(case, Case::Direct | Case::PinnedMode) || name == "b");
        assert!(!matches!(case, Case::Replica | Case::Ambiguous));
        let code = signed(command);
        let id = command.ext_field("queueId").map(|n| n.parse::<i32>().unwrap());
        let sent = self.writes.borrow().contains(&(name, id));
        let body = || serde_json::from_slice::<Value>(command.get_body().unwrap().as_ref()).unwrap();
        if matches!(
            code,
            UpdateSubscriptionGroupConfigStateCas
                | SetMessageRequestModeCas
                | UpdateBrokerConfigCas
                | UpdateConsumerOffsetConditional
        ) {
            assert!(confirmed && !sent, "duplicate or unconfirmed write in {case:?}");
            self.writes.borrow_mut().push((name, id));
        }
        Some(match code {
            GetTopicConfig => header("topicVersion", "2")
                .set_body(serde_json::to_vec(&TopicConfig::with_perm("Orders", 2, 2, 6)).unwrap()),
            GetSubscriptionGroupConfig => {
                let version = if confirmed && case == Case::GroupVersion && name == "b" {
                    "3"
                } else {
                    "2"
                };
                header("subscriptionGroupVersion", version)
                    .set_body(serde_json::to_vec(&SubscriptionGroupConfig::new("workers".into())).unwrap())
            }
            UpdateSubscriptionGroupConfigStateCas => {
                assert_eq!(body()["expectedState"], json!({"kind":"present","version":2}));
                assert_eq!(body()["replacement"]["retryMaxTimes"], 17);
                reply(
                    json!({"applied":true,"changed":true,"persistence":"persisted","state":{"kind":"present","version":3}}),
                )
            }
            GetMessageRequestMode => {
                if sent {
                    reply(json!({"current":{"mode":"POP","popShareQueueNum":4}}))
                } else {
                    reply(json!({"current":null}))
                }
            }
            SetMessageRequestModeCas => {
                assert_eq!(body()["expectedState"], json!({"kind":"absent"}));
                assert_eq!(body()["replacement"], json!({"mode":"POP","popShareQueueNum":4}));
                reply(
                    json!({"applied":true,"changed":true,"current":{"mode":"POP","popShareQueueNum":4},"persistence":"persisted"}),
                )
            }
            GetBrokerMutationConfig => {
                if case == Case::CancelPreflight {
                    self.stop.notify_one();
                    return None;
                }
                let drift = confirmed && (case == Case::AllDrift || (case == Case::Race && name == "a" && sent));
                reply(json!({"generation":if sent||drift{3}else{2},
                    "autoCreateTopicEnable":true,"autoCreateSubscriptionGroup":true,"brokerPermission":6,
                    "defaultTopicQueueNums":if drift{9}else if sent{12}else{4},
                    "messageIndexEnable":true,"traceTopicEnable":false}))
            }
            UpdateBrokerConfigCas => {
                assert_eq!(command.ext_field("expectedGeneration"), Some("2"));
                assert_eq!(
                    std::str::from_utf8(command.get_body().unwrap().as_ref())
                        .unwrap()
                        .trim(),
                    "defaultTopicQueueNums=12"
                );
                let response = header("configGeneration", "3");
                match (case, name) {
                    (Case::Race, "a") => response.set_code(ResponseCode::InvalidParameter),
                    (Case::Rejected, "a") => response.set_code(ResponseCode::NoPermission),
                    (Case::Lost, "a") => return None,
                    (Case::Cancel, "a") => {
                        let snapshot = self.handle.borrow().as_ref().unwrap().cancel().unwrap();
                        assert_eq!(snapshot.brokers[0].result.outcome, TopicUpdateOutcome::Unknown);
                        assert_eq!(snapshot.brokers[1].result, NOT_SENT);
                        response
                    }
                    _ => response,
                }
            }
            QueryConsumerOffset => {
                let id = id.unwrap();
                let watched = name == "b" && id == 1;
                let probe = self.probes.get();
                if watched && command.ext_field("offsetPlanProbe") == Some("v1") {
                    self.probes.set(probe + 1);
                }
                let changed = watched
                    && match case {
                        Case::QueueDrift => confirmed,
                        Case::ChangedPreflight => probe >= 1,
                        Case::ChangedRecheck => probe >= 3,
                        _ => false,
                    };
                let offset = if changed || (sent && case == Case::QueueRace && name == "a") {
                    6
                } else if sent {
                    3
                } else {
                    5
                };
                let instance = match case {
                    Case::DuplicateInstance => "a",
                    Case::Restarted if confirmed && name == "b" => "c",
                    _ => name,
                };
                let pending = watched && (case == Case::PendingInitial || (case == Case::PendingCommit && confirmed));
                let mut response = if case == Case::NoOffset || (watched && confirmed && case == Case::MissingCommit) {
                    RemotingCommand::create_response_command_with_code(ResponseCode::QueryNotFound)
                } else {
                    header("offset", offset.to_string())
                };
                if command.ext_field("offsetPlanProbe") == Some("v1") && case != Case::NoProof {
                    response.add_ext_field(
                        "offsetPlanProof",
                        json!({
                            "version":"v1","source":"offset_table","cluster":"east","broker":name,"brokerId":0,
                            "role":"ASYNC_MASTER","instance":instance.repeat(32),"group":"workers","topic":"Orders",
                            "queueId":id,"readQueues":2,"pending":pending,"conditional":"338-v1","minimum":0,"maximum":10
                        })
                        .to_string(),
                    );
                }
                response
            }
            SearchOffsetByTimestamp => header("offset", if case == Case::Forward { "7" } else { "3" }),
            UpdateConsumerOffsetConditional => {
                assert_eq!(command.ext_field("expectedOffset"), Some("5"));
                assert_eq!(command.ext_field("newOffset"), Some("3"));
                if case == Case::QueueRace && name == "a" {
                    header("offset", "6").set_code(ResponseCode::InvalidParameter)
                } else {
                    header("offset", "3")
                }
            }
            other => panic!("unexpected Broker RPC {other:?} in {case:?}"),
        })
    }
}

async fn check(runtime: &Arc<ClientRuntime>, case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let other = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pins = DoctorRequest::try_new(
        address(&ns),
        "east".into(),
        "Probe".into(),
        [("a".into(), address(&a)), ("b".into(), address(&b))].into(),
    )
    .unwrap();
    let peers = Peers {
        case,
        confirmed: Cell::new(false),
        probes: Cell::new(0),
        writes: RefCell::default(),
        handle: RefCell::default(),
        stop: tokio::sync::Notify::new(),
    };
    let nameserver = |command: &RemotingCommand| {
        let member = |name: &str, listener: &TcpListener, cluster: &str| {
            json!({
                "brokerName":name,"cluster":cluster,"brokerAddrs":{"0":address(listener)},"enableActingMaster":false,
            })
        };
        let queue =
            |name: &str| json!({"brokerName":name,"readQueueNums":2,"writeQueueNums":2,"perm":6,"topicSysFlag":0});
        let mut first = member("a", &a, "east");
        if case == Case::Replica {
            first["brokerAddrs"]["1"] = json!(address(&other));
        }
        let mut second = member(
            "b",
            if case == Case::Moved && peers.confirmed.get() {
                &other
            } else {
                &b
            },
            "east",
        );
        match signed(command) {
            RequestCode::GetBrokerClusterInfo => {
                reply(json!({"brokerAddrTable":{"a":first,"b":second},"clusterAddrTable":{"east":["b","a"]}}))
            }
            RequestCode::GetRouteinfoByTopic => {
                if case == Case::Ambiguous {
                    second["cluster"] = json!("west");
                }
                reply(json!({"brokerDatas":[second,first],"queueDatas":[queue("a"),queue("b")],"filterServerTable":{}}))
            }
            code => panic!("unexpected NameServer RPC {code:?} in {case:?}"),
        }
    };
    let run = async {
        let change = case.change();
        let target = match case {
            Case::Direct => ReviewTarget::Broker(address(&b)),
            Case::Replica => ReviewTarget::Broker(address(&other)),
            Case::PinnedMode => ReviewTarget::Broker("b".into()),
            _ if matches!(change, ReviewChange::Offset { .. }) => ReviewTarget::TopicRoute,
            _ => ReviewTarget::Cluster("east".into()),
        };
        let context = matches!(case, Case::GroupVersion | Case::PinnedMode | Case::Moved).then_some(&pins);
        let review = MutationAdminBuilder::new(runtime.clone())
            .timeout_millis(750)
            .namesrv_addr(address(&ns))
            .credentials(AdminCredentials::try_new("reviewer", "test-signing-key", None).unwrap())
            .review_change(context, target, change, peers.stop.notified())
            .await;
        assert!(peers.writes.borrow().is_empty());
        if let Some(expected) = match case {
            Case::CancelPreflight => Some(ChangeReviewError::Cancelled),
            Case::NoOffset => Some(ChangeReviewError::OffsetBlocked(Blocker::Uncommitted)),
            Case::NoProof => Some(ChangeReviewError::OffsetBlocked(Blocker::MissingProof)),
            Case::PendingInitial => Some(ChangeReviewError::OffsetBlocked(Blocker::PendingReset)),
            Case::DuplicateInstance | Case::ChangedPreflight => Some(ChangeReviewError::Unavailable),
            Case::Replica | Case::Ambiguous => Some(ChangeReviewError::OutOfScope),
            _ => None,
        } {
            assert_eq!(review.err(), Some(expected), "{case:?}");
            return;
        }
        let review = review.unwrap_or_else(|e| panic!("{case:?}: {e:?}"));
        if case == Case::Close {
            review.close().await;
            assert!(peers.writes.borrow().is_empty());
            return;
        }
        let labels = review.targets().iter().map(ChangeDiff::label).collect::<Vec<_>>();
        *peers.handle.borrow_mut() = Some(review.tracker());
        peers.confirmed.set(true);
        let (report, changes) = review.commit().await;
        assert_eq!(
            labels,
            report.brokers.iter().map(|b| b.broker.clone()).collect::<Vec<_>>()
        );
        let rendered = format!("{report:?}{changes:?}");
        assert!(!rendered.contains("remote-secret-marker"));
        for name in ["a", "b", "c"] {
            assert!(!rendered.contains(&name.repeat(32)));
        }
        if matches!(case, Case::ChangedRecheck | Case::PendingCommit | Case::MissingCommit) {
            // Exactly two observations for preflight, recheck and the display-only refresh.
            assert_eq!(peers.probes.get(), 6, "{case:?}");
        }
        results(case, &peers.writes.borrow(), &report, &changes);
    };
    tokio::select! {
        biased;
        _=serve(&ns,nameserver)=>unreachable!(),
        _=serve_optional(&a,|cmd|peers.broker("a",cmd))=>unreachable!(),
        _=serve_optional(&b,|cmd|peers.broker("b",cmd))=>unreachable!(),
        _=serve(&other,|_|panic!("unverified master contacted"))=>unreachable!(),
        result=tokio::time::timeout(Duration::from_secs(15),run)=>result.unwrap(),
    }
}

fn results(case: Case, writes: &[Sent], report: &TopicUpdateReport, changes: &[ChangeDiff]) {
    use TopicUpdateOutcome::*;
    let outcomes = report.brokers.iter().map(|b| b.result.outcome).collect::<Vec<_>>();
    let a = ("a", None);
    let b = ("b", None);
    let (expected, sent) = match case {
        Case::GroupVersion => (vec![Applied, Conflict], vec![a]),
        Case::Direct | Case::PinnedMode => (vec![Applied], vec![b]),
        Case::Unchanged => (vec![Unchanged; 2], vec![]),
        Case::AllDrift => (vec![Conflict; 2], vec![]),
        Case::Race => (vec![Conflict, Applied], vec![a, b]),
        Case::Lost => (vec![Unknown, Applied], vec![a, b]),
        Case::Rejected => (vec![Failed, Applied], vec![a, b]),
        Case::Cancel => (vec![Unknown, Failed], vec![a]),
        Case::Moved => (vec![Failed; 2], vec![]),
        Case::QueueDrift | Case::ChangedRecheck | Case::Restarted | Case::PendingCommit | Case::MissingCommit => (
            vec![Applied, Applied, Conflict, Conflict],
            vec![("a", Some(0)), ("a", Some(1))],
        ),
        Case::QueueRace => (
            vec![Conflict, Conflict, Applied, Applied],
            vec![("a", Some(0)), ("b", Some(0)), ("b", Some(1))],
        ),
        Case::Forward => (vec![Unchanged; 4], vec![]),
        _ => panic!("unexpected execution in {case:?}"),
    };
    assert_eq!(outcomes, expected, "{case:?}: {report:?}");
    assert_eq!(writes, sent, "{case:?}");
    if matches!(case, Case::PendingCommit | Case::MissingCommit) {
        assert!(changes.is_empty());
        let reason = if case == Case::PendingCommit {
            "reset pending"
        } else {
            "unavailable"
        };
        assert!(report.brokers[2..].iter().all(|b| b.result.detail.contains(reason)));
        return;
    }
    assert_eq!(
        changes.len(),
        outcomes.iter().filter(|&&outcome| outcome == Conflict).count()
    );
    match case {
        Case::GroupVersion => {
            assert!(matches!(&changes[0], ChangeDiff::Group { broker, .. } if broker == "b"));
        }
        Case::QueueDrift | Case::ChangedRecheck => {
            assert_eq!(report.brokers[2].broker, "b [queue 0]");
            assert!(matches!(&changes[1], ChangeDiff::Offset(row) if row.queue_id == 1 && row.current_offset == 6));
        }
        Case::Restarted => {
            assert!(matches!(&changes[1], ChangeDiff::Offset(row) if row.current_offset == 5));
        }
        Case::QueueRace => {
            assert!(matches!(&changes[0], ChangeDiff::Offset(row) if row.queue_id == 0 && row.current_offset == 6));
        }
        Case::AllDrift | Case::Race => assert!(changes.iter().all(|change| {
            matches!(change, ChangeDiff::Config { current, .. }
                if current.default_topic_queue_nums == 9 && current.generation == 3)
        })),
        Case::Cancel | Case::Lost => assert_eq!(report.status(), TopicUpdateStatus::Unknown),
        _ => {}
    }
}

#[test]
fn reviewed_scope_and_values_are_checked_before_opening_a_session() {
    let change = Case::Direct.change();
    let address = "127.0.0.1:10911";
    let broker = ReviewTarget::Broker(address.into());
    assert!(!format!("{broker:?}").contains(address));
    let pins = DoctorRequest::try_new(
        "127.0.0.1:9876".into(),
        "east".into(),
        "Probe".into(),
        [("a".into(), address.into())].into(),
    )
    .unwrap();
    assert_eq!(broker.validate(Some(&pins), &change), Ok(()));
    assert_eq!(
        ReviewTarget::Broker("a".into()).validate(None, &change),
        Err(ChangeReviewError::Invalid)
    );
    assert_eq!(
        ReviewTarget::Cluster("west".into()).validate(Some(&pins), &change),
        Err(ChangeReviewError::OutOfScope)
    );
    assert_eq!(
        ReviewTarget::TopicRoute.validate(None, &change),
        Err(ChangeReviewError::Invalid)
    );
    for mut invalid in [
        ReviewChange::Config(BrokerMutationConfigPatch::default()),
        ReviewChange::Config(BrokerMutationConfigPatch {
            broker_permission: Some(1),
            ..Default::default()
        }),
        ReviewChange::Offset {
            topic: "Orders".into(),
            group: "workers".into(),
            timestamp: -1,
            force: false,
        },
        ReviewChange::Mode {
            topic: "Orders".into(),
            group: "workers".into(),
            replacement: RequestModeValue {
                mode: RequestMode::Pop,
                pop_share_queue_num: -1,
            },
        },
    ] {
        assert_eq!(invalid.validate(), Err(ChangeReviewError::Invalid));
    }
}
