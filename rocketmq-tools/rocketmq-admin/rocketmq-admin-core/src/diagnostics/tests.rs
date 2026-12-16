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

use std::cell::Cell;
use std::future::pending;

use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::protocol::admin::consume_stats::ConsumeStats;
use rocketmq_protocol::protocol::admin::offset_wrapper::OffsetWrapper;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, Notify};

use super::*;
use crate::core::security::AdminCredentials;
use crate::read_client_adapter::{ClientRuntimeConfig, DoctorStatus, TelemetryHandle};
use crate::test_server::serve;

mod review;

#[test]
fn diagnostic_selections_are_bounded_before_client_startup() {
    let seconds = Duration::from_secs;
    let pair = |spacing| Task::diagnose_lag("east", "billing", "Orders", spacing);
    let watch = |rounds, spacing| Task::watch_lag("east", "billing", "Orders", rounds, seconds(spacing));
    assert_eq!(Task::Doctor.timeout(), seconds(8));
    assert_eq!(pair(seconds(10)).unwrap().timeout(), seconds(26));
    assert_eq!(watch(60, 10).unwrap().timeout(), seconds(598));
    for interval in [Duration::ZERO, Duration::from_millis(1500), seconds(61)] {
        assert!(pair(interval).is_err());
    }
    for (rounds, spacing) in [(1, 1), (61, 1), (12, 60), (60, 11)] {
        assert!(watch(rounds, spacing).is_err());
    }
    for (group, topic) in [
        ("", "Orders"),
        ("*", "Orders"),
        ("billing", "%DLQ%Orders"),
        ("billing", "%RETRY%billing"),
    ] {
        assert!(Task::diagnose_lag("east", group, topic, seconds(1)).is_err());
        assert!(Task::watch_lag("east", group, topic, 2, seconds(1)).is_err());
    }
}

#[test]
fn typed_labels_match_the_existing_json_values() {
    for status in [
        Status::Local,
        Status::Complete,
        Status::SnapshotOnly,
        Status::Planned,
        Status::Blocked,
        Status::Partial,
        Status::Invalid,
        Status::NotFound,
        Status::Failed,
        Status::Timeout,
        Status::Denied,
        Status::Cancelled,
    ] {
        assert_eq!(json!(status), status.as_str());
    }
    for setup in [
        Setup::Anonymous,
        Setup::ReferencesResolved,
        Setup::MissingCredential,
        Setup::TlsUnavailable,
        Setup::SessionFailed,
        Setup::RuntimeFailed,
        Setup::Cancelled,
    ] {
        assert_eq!(json!(setup), setup.as_str());
    }
    for check in [
        DoctorStatus::NotChecked,
        DoctorStatus::Interrupted,
        DoctorStatus::Passed,
        DoctorStatus::ClusterMismatch,
        DoctorStatus::MasterMissing,
        DoctorStatus::UnexpectedMaster,
        DoctorStatus::Duplicate,
        DoctorStatus::InvalidEvidence,
        DoctorStatus::RouteMissing,
        DoctorStatus::RouteMismatch,
        DoctorStatus::Denied,
        DoctorStatus::Timeout,
        DoctorStatus::DeadlineSkipped,
        DoctorStatus::Unavailable,
        DoctorStatus::BudgetExhausted,
    ] {
        assert_eq!(json!(check), check.as_str());
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Case {
    Doctor,
    SparsePair,
    Drift,
    DropWatch,
}

#[cfg(all(feature = "client-adapter", feature = "tls"))]
#[tokio::test]
async fn diagnostic_service_inherits_only_its_callers_verified_tls_requirement() {
    use crate::admin_transport::{verified_tls_required, with_verified_tls};
    use std::sync::atomic::{AtomicBool, Ordering};

    struct BeforeOpen(Arc<AtomicBool>);
    impl Observer for BeforeOpen {
        fn is_closed(&self) -> bool {
            // This check runs inside the spawned service, before session
            // startup. Stop here so the test never needs a certificate or RPC.
            self.0.store(verified_tls_required(), Ordering::SeqCst);
            true
        }
    }
    let owner = rocketmq_runtime::RuntimeContext::from_current("diagnostic-tls");
    let runtime = ClientRuntime::try_new(
        owner.service_context("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    let pins = DoctorRequest::try_new(
        "ns.example.test:9876".into(),
        "east".into(),
        "probe".into(),
        [("a".into(), "broker.example.test:10911".into())].into(),
    )
    .unwrap();
    let target = Target::verified("demo", &pins, false, None);
    let task = Task::watch_lag("east", "billing", "Orders", 2, Duration::from_secs(1)).unwrap();
    let check = async |required: bool| {
        let seen = Arc::new(AtomicBool::new(!required));
        let report = target
            .run_observed(runtime.clone(), task.clone(), pending(), BeforeOpen(seen.clone()))
            .await;
        assert!(report.output_closed);
        assert_eq!(seen.load(Ordering::SeqCst), required);
    };
    with_verified_tls(async {
        check(true).await;
        Ok(())
    })
    .await
    .unwrap();
    check(false).await;
    assert!(!verified_tls_required());
    assert!(runtime.shutdown().await.is_healthy());
}

#[test]
fn pinned_reports_preserve_missing_evidence_and_release_the_session_on_drop() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("admin-diagnostics"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    for case in [Case::Doctor, Case::SparsePair, Case::Drift, Case::DropWatch] {
        owner.block_on(check(&runtime, case));
    }
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

struct FirstRound {
    shown: Arc<Notify>,
    retired: Option<oneshot::Sender<()>>,
}

impl Observer for FirstRound {
    fn streaming(&self) -> bool {
        true
    }

    async fn emit(&self, event: WatchEvent<'_>) -> bool {
        assert_eq!(event.sample.round, 1);
        assert_eq!(event.sample.data.observed_lag, Some(21));
        assert_eq!(event.sample.data.total_lag, None);
        self.shown.notify_one();
        true
    }
}

impl Drop for FirstRound {
    fn drop(&mut self) {
        if let Some(signal) = self.retired.take() {
            let _ = signal.send(());
        }
    }
}

async fn check(runtime: &Arc<ClientRuntime>, case: Case) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = |listener: &TcpListener| listener.local_addr().unwrap().to_string();
    let pins = DoctorRequest::try_new(
        addr(&ns),
        "east".into(),
        "probe".into(),
        [("a".into(), addr(&broker))].into(),
    )
    .unwrap();
    let credentials = AdminCredentials::try_new("reader", "test-secret", Some("test-session".into())).unwrap();
    let target = Target::verified("demo", &pins, false, Some(credentials));
    let member =
        json!({"brokerName":"a","cluster":"east","brokerAddrs":{"0":addr(&broker)},"enableActingMaster":false});
    let info = json!({"brokerAddrTable":{"a":member},"clusterAddrTable":{"east":["a"]}});
    let route = json!({"brokerDatas":[member],"queueDatas":[
        {"brokerName":"a","readQueueNums":2,"writeQueueNums":2,"perm":6,"topicSysFlag":0}
    ],"filterServerTable":{}});
    let rounds = Cell::new(0);
    let reads = Cell::new(0);
    let signed = |cmd: &RemotingCommand| {
        assert_eq!(cmd.ext_field("AccessKey"), Some("reader"));
        assert_eq!(cmd.ext_field("SecurityToken"), Some("test-session"));
        assert!(cmd.ext_field("Signature").is_some());
    };
    let ns_reply = |cmd: &RemotingCommand| {
        signed(cmd);
        let body = match RequestCode::from(cmd.code()) {
            RequestCode::GetBrokerClusterInfo => {
                rounds.set(rounds.get() + 1);
                let mut info = info.clone();
                if case == Case::Drift && rounds.get() == 2 {
                    info["brokerAddrTable"]["a"]["brokerAddrs"]["0"] = json!(addr(&foreign));
                }
                info
            }
            RequestCode::GetRouteinfoByTopic => {
                let topic = cmd.ext_field("topic").unwrap();
                if case == Case::Doctor {
                    assert_eq!(topic, "probe");
                } else {
                    assert!(matches!(topic, "%RETRY%billing" | "Orders"));
                }
                route.clone()
            }
            _ => panic!("unexpected discovery request"),
        };
        RemotingCommand::create_response_command_with_code(0).set_body(serde_json::to_vec(&body).unwrap())
    };
    let broker_reply = |cmd: &RemotingCommand| {
        signed(cmd);
        reads.set(reads.get() + 1);
        let success = RemotingCommand::create_response_command_with_code(0);
        if case == Case::Doctor {
            assert_eq!(RequestCode::from(cmd.code()), RequestCode::GetBrokerRuntimeInfo);
            return success.set_body(serde_json::to_vec(&json!({"table":{"brokerRole":"SYNC_MASTER"}})).unwrap());
        }
        assert_eq!(RequestCode::from(cmd.code()), RequestCode::GetConsumeStats);
        assert_eq!(cmd.ext_field("consumerGroup"), Some("billing"));
        assert_eq!(cmd.ext_field("topic"), Some("Orders"));
        let mut stats = ConsumeStats::new();
        let mut offsets = OffsetWrapper::new();
        offsets.set_broker_offset(40 + reads.get());
        offsets.set_consumer_offset(20);
        offsets.set_pull_offset(20);
        stats
            .offset_table
            .insert(MessageQueue::from_parts("Orders", "a", 0), offsets);
        success.set_body(stats.encode_java_compatible().unwrap())
    };
    let second = Duration::from_secs(1);
    let run = async {
        let mismatch = Task::diagnose_lag("west", "billing", "Orders", second).unwrap();
        assert_eq!(
            target.run(runtime.clone(), mismatch, pending()).await.status,
            Status::Invalid
        );
        assert_eq!(
            target.run(runtime.clone(), Task::Doctor, async {}).await.status,
            Status::Cancelled
        );
        assert_eq!(rounds.get(), 0);
        let task = match case {
            Case::Doctor => Task::Doctor,
            Case::SparsePair => Task::diagnose_lag("east", "billing", "Orders", second).unwrap(),
            Case::Drift => Task::watch_lag("east", "billing", "Orders", 3, second).unwrap(),
            Case::DropWatch => {
                // The next sample is a minute away. Cleanup must be driven by
                // dropping the waiter, independently of any runtime shutdown.
                let task = Task::watch_lag("east", "billing", "Orders", 3, Duration::from_secs(60)).unwrap();
                let shown = Arc::new(Notify::new());
                let (tx, rx) = oneshot::channel();
                let sink = FirstRound {
                    shown: shown.clone(),
                    retired: Some(tx),
                };
                let mut wait = Box::pin(target.run_observed(runtime.clone(), task, pending(), sink));
                tokio::select! {
                    _ = shown.notified() => drop(wait),
                    _ = &mut wait => panic!("watch stopped before cancellation"),
                }
                rx.await.unwrap();
                return;
            }
        };
        let report = target.run(runtime.clone(), task, pending()).await;
        assert_eq!(report.scope.context.as_deref(), Some("demo"));
        let wire = serde_json::to_string(&report).unwrap();
        assert!(!wire.contains("127.0.0.1") && !wire.contains("secret") && !wire.contains("test-session"));
        match (case, report.data) {
            (Case::Doctor, Data::Doctor(output)) => {
                assert_eq!(
                    report.status,
                    Status::Complete,
                    "identity={:?}, route={:?}, master={:?}, successful={:?}/{:?}",
                    output.identity,
                    output.route,
                    output.masters.get("a"),
                    output.succeeded,
                    output.attempted,
                );
                assert_eq!(output.setup, Setup::ReferencesResolved);
                assert_eq!((output.attempted, output.succeeded), (Some(3), Some(3)));
                assert_eq!(output.masters["a"], DoctorStatus::Passed);
            }
            (Case::SparsePair, Data::Lag(output)) => {
                assert_eq!(report.status, Status::Partial, "sample warnings: {:?}", report.warnings);
                assert!(report.warnings.contains(&"missing_queues"));
                assert_eq!(output.samples.len(), 2);
                assert_eq!(output.samples[0].expected_queues, Some(2));
                assert_eq!(output.samples[0].observed_queues, 1);
                assert_eq!((output.first_observed_lag, output.observed_lag), (Some(21), Some(22)));
                assert_eq!((output.total_lag, output.lag_delta), (None, None));
            }
            (Case::Drift, Data::Watch(output)) => {
                assert_eq!(report.status, Status::Failed, "watch warnings: {:?}", report.warnings);
                assert!(report.warnings.contains(&"identity_mismatch"));
                assert_eq!(output.recorded_rounds, 2);
                assert_eq!(output.samples[0].data.observed_lag, Some(21));
                assert_eq!(output.samples[1].data.observed_lag, None);
                assert_eq!((output.total_lag, output.lag_delta), (None, None));
            }
            _ => panic!("unexpected diagnostic report"),
        }
    };
    tokio::select! {
        biased;
        _ = foreign.accept() => panic!("unpinned broker contacted"),
        _ = serve(&ns, ns_reply) => unreachable!(),
        _ = serve(&broker, broker_reply) => unreachable!(),
        result = tokio::time::timeout(Duration::from_secs(12), Box::pin(run)) => result.unwrap(),
    }
    assert_eq!(reads.get(), if case == Case::SparsePair { 2 } else { 1 });
}
