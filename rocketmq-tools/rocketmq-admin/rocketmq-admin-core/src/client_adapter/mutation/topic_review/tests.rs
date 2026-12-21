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

use std::cell::{Cell, RefCell};
use std::time::Duration;

use rocketmq_client_rust::ClientRuntime;
use rocketmq_model::topic::TopicConfig;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::update_topic_config_cas_response_header::UpdateTopicConfigCasResponseHeader;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::{json, Value};
use tokio::net::TcpListener;

use super::*;
use crate::core::security::AdminCredentials;
use crate::core::supervised_mutation::TopicMessageType;
use crate::core::topic::TopicUpdateStatus;
use crate::read_client_adapter::{ClientRuntimeConfig, TelemetryHandle};
use crate::test_server::{serve, serve_optional};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Patch,
    BrokerOnly,
    Unchanged,
    AllConflicted,
    OneConflicted,
    RaceAfterCheck,
    CancelBefore,
    CancelPreflight,
    CancelDuring,
    Close,
    LostReply,
    UncertainPersistence,
    Create,
    CreateDefaults,
    EmptyEdit,
    CreateRace,
    CreateLost,
    CreateMissingReceipt,
    MissingReceipt,
    CreateUncertain,
    CreateCancel,
    Mixed,
    OtherCluster,
    MovedMaster,
    Order,
    OrderChanged,
    OrderLost,
    OrderWrong,
    Rejected,
}

impl Case {
    fn creates(self) -> bool {
        matches!(
            self,
            Self::Create
                | Self::CreateDefaults
                | Self::CreateMissingReceipt
                | Self::CreateLost
                | Self::CreateUncertain
                | Self::CreateCancel
        )
    }
}

#[test]
fn reviewed_topic_checks_pinned_identity_and_state_before_each_conditional_write() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("reviewed-topic"))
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
        Case::Patch,
        Case::BrokerOnly,
        Case::Unchanged,
        Case::AllConflicted,
        Case::OneConflicted,
        Case::RaceAfterCheck,
        Case::CancelBefore,
        Case::CancelPreflight,
        Case::CancelDuring,
        Case::Close,
        Case::LostReply,
        Case::UncertainPersistence,
        Case::Create,
        Case::CreateDefaults,
        Case::EmptyEdit,
        Case::CreateRace,
        Case::CreateLost,
        Case::CreateMissingReceipt,
        Case::MissingReceipt,
        Case::CreateUncertain,
        Case::CreateCancel,
        Case::Mixed,
        Case::OtherCluster,
        Case::MovedMaster,
        Case::Order,
        Case::OrderChanged,
        Case::OrderLost,
        Case::OrderWrong,
        Case::Rejected,
    ] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

fn signed(command: &RemotingCommand) -> RequestCode {
    assert!(command.ext_field("Signature").is_some());
    assert_eq!(command.ext_field("AccessKey"), Some("reviewer"));
    RequestCode::from(command.code())
}

fn address(listener: &TcpListener) -> String {
    listener.local_addr().unwrap().to_string()
}

fn config_response(name: &str, case: Case, confirmed: bool, sent: bool) -> RemotingCommand {
    if case.creates() || (case == Case::CreateRace && !confirmed) || (case == Case::Mixed && name == "a") {
        return RemotingCommand::create_response_command_with_code(ResponseCode::TopicNotExist);
    }
    let changed = confirmed
        && (case == Case::AllConflicted
            || (case == Case::OneConflicted && name == "b")
            || (case == Case::RaceAfterCheck && sent));
    let reads = if changed { 9 } else { 8 };
    let mut config = if name == "a" {
        TopicConfig::with_perm("Orders", reads, 8, 6)
    } else {
        TopicConfig::with_perm("Orders", reads, 3, 4)
    };
    if name == "b" {
        config.order = true;
        config.attributes.insert("message.type".into(), "FIFO".into());
    }
    let version = if name == "a" { 2 } else { 5 };
    RemotingCommand::create_success_response_command_with_header(UpdateTopicConfigCasResponseHeader {
        topic_version: version + u64::from(changed),
    })
    .set_body(serde_json::to_vec(&config).unwrap())
}

fn write_response(name: &str, case: Case, command: &RemotingCommand) -> Option<RemotingCommand> {
    let body: Value = serde_json::from_slice(command.get_body().unwrap().as_ref()).unwrap();
    let expected = if case.creates() {
        json!({"kind":"absent"})
    } else {
        json!({"kind":"present","version":if name=="a" {2} else {5}})
    };
    let mut replacement = json!({
        "readQueueNums":12, "writeQueueNums":8, "perm":6, "messageType":"NORMAL",
        "order":matches!(case,Case::Order | Case::OrderLost),
    });
    if case == Case::CreateDefaults {
        replacement["readQueueNums"] = json!(8);
    }
    if name == "b" && !case.creates() {
        replacement = json!({"readQueueNums":12,"writeQueueNums":3,"perm":4,"messageType":"FIFO","order":true});
    }
    assert_eq!(
        body,
        json!({"expectedState":expected,"replacement":replacement}),
        "{case:?}"
    );
    let (code, applied, persistence) = match (case, name) {
        (Case::LostReply | Case::CreateLost, "b") => return None,
        (Case::MissingReceipt | Case::CreateMissingReceipt, "b") => {
            return Some(RemotingCommand::create_success_response_command())
        }
        (Case::Rejected, "b") => {
            return Some(RemotingCommand::create_response_command_with_code(
                ResponseCode::NoPermission,
            ))
        }
        (Case::UncertainPersistence | Case::CreateUncertain, "b") => (ResponseCode::SystemError, true, "unconfirmed"),
        (Case::RaceAfterCheck, "b") => (ResponseCode::InvalidParameter, false, "not_required"),
        _ => (ResponseCode::Success, true, "persisted"),
    };
    Some(
        RemotingCommand::create_response_command_with_code(code).set_body(
            serde_json::to_vec(&json!({
                "applied":applied, "changed":applied, "state":{"kind":"present","version":6}, "persistence":persistence,
            }))
            .unwrap(),
        ),
    )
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
    let interrupted = tokio::sync::Notify::new();
    let confirmed = Cell::new(false);
    let sent = RefCell::new(Vec::new());
    let handle = RefCell::new(None::<TopicUpdateTracker>);
    let nameserver = |command: &RemotingCommand| match signed(command) {
        RequestCode::GetBrokerClusterInfo => {
            let member = |name: &str, cluster: &str, listener: &TcpListener| {
                json!({
                    "brokerName":name,"cluster":cluster,"brokerAddrs":{"0":address(listener)},"enableActingMaster":false,
                })
            };
            let wrong = case == Case::OtherCluster || (case == Case::MovedMaster && confirmed.get());
            let info = json!({
                "brokerAddrTable":{
                    "a":member("a","east",&a),
                    "b":member("b","east",if wrong {&other} else {&b}),
                    "west-1":member("west-1","west",&other),
                },
                "clusterAddrTable":{"east":["b","a"],"west":["west-1"]}
            });
            Some(RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&info).unwrap()))
        }
        RequestCode::GetKvConfig => {
            if (case == Case::OrderChanged && confirmed.get()) || case == Case::OrderWrong {
                use rocketmq_protocol::protocol::header::namesrv::kv_config_header::GetKVConfigResponseHeader;
                Some(RemotingCommand::create_success_response_command_with_header(
                    GetKVConfigResponseHeader::new(Some(
                        if case == Case::OrderWrong { "west-1:6" } else { "a:6" }.into(),
                    )),
                ))
            } else {
                Some(RemotingCommand::create_response_command_with_code(
                    ResponseCode::QueryNotFound,
                ))
            }
        }
        RequestCode::PutKvConfig => {
            assert!(confirmed.get());
            assert_eq!(command.ext_field("value"), Some("a:8;b:3"));
            sent.borrow_mut().push("order");
            (case != Case::OrderLost).then(RemotingCommand::create_success_response_command)
        }
        code => panic!("unexpected NameServer RPC {code:?} in {case:?}"),
    };
    let broker = |name: &'static str, command: &RemotingCommand| {
        assert_eq!(command.ext_field("topic"), Some("Orders"));
        assert!(case != Case::BrokerOnly || name == "b");
        match signed(command) {
            RequestCode::GetTopicConfig if case == Case::CancelPreflight => {
                interrupted.notify_one();
                None
            }
            RequestCode::GetTopicConfig => Some(config_response(
                name,
                case,
                confirmed.get(),
                sent.borrow().contains(&name),
            )),
            RequestCode::UpdateTopicConfigStateCas => {
                assert!(confirmed.get());
                assert!(!sent.borrow().contains(&name));
                sent.borrow_mut().push(name);
                if matches!(case, Case::CancelDuring | Case::CreateCancel) && name == "a" {
                    let snapshot = handle.borrow().as_ref().unwrap().cancel().unwrap();
                    assert_eq!(snapshot.brokers[0].result.outcome, TopicUpdateOutcome::Unknown);
                    assert_eq!(snapshot.brokers[1].result, NOT_SENT);
                }
                write_response(name, case, command)
            }
            code => panic!("unexpected broker RPC {code:?} in {case:?}"),
        }
    };
    let run = async {
        let builder = MutationAdminBuilder::new(runtime.clone())
            .timeout_millis(750)
            .credentials(AdminCredentials::try_new("reviewer", "test-signing-key", None).unwrap());
        let patch = TopicConfigFieldsPatch {
            read_queue_nums: match case {
                Case::CreateDefaults | Case::EmptyEdit => None,
                Case::Unchanged => Some(8),
                _ => Some(12),
            },
            order: matches!(
                case,
                Case::Order | Case::OrderChanged | Case::OrderLost | Case::OrderWrong
            )
            .then_some(true),
            ..Default::default()
        };
        let defaults = TopicReplacement {
            read_queue_nums: 8,
            write_queue_nums: 8,
            perm: 6,
            order: false,
            message_type: TopicMessageType::Normal,
        };
        let selection = (case == Case::BrokerOnly).then_some("b");
        let result = builder
            .review_topic(&pins, selection, "Orders", patch, &defaults, interrupted.notified())
            .await;
        assert!(sent.borrow().is_empty());
        if case == Case::EmptyEdit {
            assert_eq!(result.err(), Some(TopicReviewError::Invalid));
            return;
        }
        if case == Case::CancelPreflight {
            assert_eq!(result.err(), Some(TopicReviewError::Cancelled));
            return;
        }
        if matches!(case, Case::Mixed | Case::OtherCluster | Case::OrderWrong) {
            let error = if case == Case::Mixed {
                TopicReviewError::MixedPresence
            } else {
                TopicReviewError::OutOfScope
            };
            assert_eq!(result.err(), Some(error));
            return;
        }
        let review = result.unwrap();
        assert_eq!(review.targets().len(), if selection.is_some() { 1 } else { 2 });
        let tracker = review.tracker();
        assert_eq!(tracker.snapshot(), None);
        if case == Case::Close {
            review.close().await;
            return;
        }
        if case == Case::CancelBefore {
            assert_eq!(tracker.cancel(), None);
        }
        *handle.borrow_mut() = Some(tracker);
        confirmed.set(true);
        let (report, refreshed) = review.commit().await;
        assert_results(case, &report, &refreshed, &sent.borrow());
    };
    tokio::select! {
        biased;
        _=serve_optional(&ns,nameserver)=>unreachable!(),
        _=serve_optional(&a,|cmd| broker("a",cmd))=>unreachable!(),
        _=serve_optional(&b,|cmd| broker("b",cmd))=>unreachable!(),
        _=serve(&other,|_| panic!("out-of-scope broker contacted"))=>unreachable!(),
        result=tokio::time::timeout(Duration::from_secs(15),run)=>result.unwrap(),
    }
}

fn assert_results(case: Case, report: &TopicUpdateReport, refresh: &[ReviewedTopicTarget], sent: &[&str]) {
    use TopicUpdateStatus::*;
    let (status, writes): (_, &[&str]) = match case {
        Case::Patch | Case::Create | Case::CreateDefaults => (Succeeded, &["a", "b"]),
        Case::BrokerOnly => (Succeeded, &["b"]),
        Case::Unchanged => (Succeeded, &[]),
        Case::AllConflicted | Case::CreateRace => {
            assert!(report.all_conflicted());
            assert_eq!(refresh.len(), 2);
            (Failed, &[])
        }
        Case::OneConflicted | Case::RaceAfterCheck => {
            assert_eq!(refresh.len(), 1);
            assert_eq!(refresh[0].broker_name, "b");
            assert_eq!(refresh[0].current.as_ref().unwrap().read_queue_nums, 9);
            if case == Case::OneConflicted {
                (Partial, &["a"])
            } else {
                (Partial, &["a", "b"])
            }
        }
        Case::MovedMaster | Case::CancelBefore => (Failed, &[]),
        Case::CancelDuring | Case::CreateCancel => (Unknown, &["a"]),
        Case::MissingReceipt
        | Case::CreateMissingReceipt
        | Case::LostReply
        | Case::UncertainPersistence
        | Case::CreateLost
        | Case::CreateUncertain => (Unknown, &["a", "b"]),
        Case::OrderChanged => {
            assert_eq!(report.order.unwrap().outcome, TopicUpdateOutcome::Conflict);
            (Failed, &[])
        }
        Case::Order => (Succeeded, &["a", "b", "order"]),
        Case::OrderLost => (Unknown, &["a", "b", "order"]),
        Case::Rejected => (Partial, &["a", "b"]),
        Case::EmptyEdit | Case::Mixed | Case::OtherCluster | Case::Close | Case::OrderWrong | Case::CancelPreflight => {
            unreachable!()
        }
    };
    assert_eq!(sent, writes, "{case:?}");
    assert_eq!(report.status(), status, "{case:?} {report:?}");
}
