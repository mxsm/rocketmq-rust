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

//! Real SDK loopback plus transport-boundary tests for mixed outcomes.

use super::*;
use crate::client_adapter::services::auth::{AuthService, CreateUserRequest};
use crate::client_adapter::AdminBuilder;
use crate::core::security::AdminCredentials;
use crate::core::topic::{TopicUpdateOutcome, TopicUpdateStatus};
use crate::read_client_adapter::{ClientRuntimeConfig, DoctorRequest, TelemetryHandle};
use crate::test_server::serve;
use rocketmq_client_rust::ClientRuntime;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::RemotingCommand;
use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};
use serde_json::json;
use std::cell::{Cell, RefCell};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;

fn address(listener: &TcpListener) -> String {
    listener.local_addr().unwrap().to_string()
}

fn signed(request: &RemotingCommand) -> RequestCode {
    assert_eq!(request.ext_field("AccessKey"), Some("operator"));
    assert!(request.ext_field("Signature").is_some());
    RequestCode::from(request.code())
}

#[test]
fn operator_commands_preserve_signing_pin_scope_and_each_real_destination() {
    let owner = RuntimeOwner::plan(RuntimeConfig::server_default("operator-domain"))
        .unwrap()
        .build()
        .unwrap();
    let runtime = ClientRuntime::try_new(
        owner.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .unwrap();
    owner.block_on(check(runtime.clone()));
    assert!(owner.block_on(runtime.shutdown()).is_healthy());
    assert!(owner.block_on(owner.shutdown_tasks()).is_healthy());
    assert!(owner.shutdown_background().is_healthy());
}

async fn check(runtime: Arc<ClientRuntime>) {
    let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let b = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let foreign = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let pins = DoctorRequest::try_new(
        address(&ns),
        "east".into(),
        "Probe".into(),
        [("a".into(), address(&a)), ("b".into(), address(&b))].into(),
    )
    .unwrap();
    let moved = Cell::new(false);
    let requests = RefCell::new(Vec::new());
    let nameserver = |command: &RemotingCommand| {
        let member = |name: &str, cluster: &str, listener: &TcpListener| {
            json!({
                "brokerName":name,"cluster":cluster,"brokerAddrs":{"0":address(listener)},"enableActingMaster":false,
            })
        };
        let east = member("a", "east", &a);
        let west = member("other", "west", &foreign);
        let value = match signed(command) {
            RequestCode::GetBrokerClusterInfo => json!({
                "brokerAddrTable":{"a":east,"b":member("b","east",if moved.get(){&foreign}else{&b}),"other":west},
                "clusterAddrTable":{"east":["b","a"],"west":["other"]}
            }),
            RequestCode::GetRouteinfoByTopic => json!({
                "brokerDatas":[east,west],"queueDatas":[
                    {"brokerName":"a","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0},
                    {"brokerName":"other","readQueueNums":1,"writeQueueNums":1,"perm":6,"topicSysFlag":0}
                ],"filterServerTable":{}
            }),
            code => panic!("unexpected NameServer request {code:?}"),
        };
        RemotingCommand::create_success_response_command().set_body(serde_json::to_vec(&value).unwrap())
    };
    let broker = |name: &'static str, command: &RemotingCommand| {
        assert_eq!(signed(command), RequestCode::AuthCreateUser);
        requests.borrow_mut().push(name);
        RemotingCommand::create_response_command_with_code(if name == "a" {
            ResponseCode::Success
        } else {
            ResponseCode::NoPermission
        })
    };
    let run = async {
        let credentials = AdminCredentials::try_new("operator", "test-signing-key", None).unwrap();
        let builder = || AdminBuilder::new(runtime.clone()).credentials(credentials.clone());
        let preflight = builder().operator_scope(&pins, None, &[]).await.unwrap();
        assert!(builder().operator_scope(&pins, Some("Shared"), &[]).await.is_none());
        assert!(requests.borrow().is_empty());
        let current = builder().operator_scope(&pins, None, &[]).await.unwrap();
        let steps = pins
            .masters()
            .map(|name| OperatorStep {
                mode: OperatorMode::Single,
                targets: vec![OperatorTarget::Master(name.to_string())],
            })
            .collect();
        let batch = preflight.batch("auth.user.create", steps).unwrap();
        let call = |endpoint: String| {
            let request = CreateUserRequest::try_new(Some(endpoint), None, "new-user", "local-only-password", None)
                .unwrap()
                .with_optional_namesrv_addr(Some(address(&ns)));
            AuthService::create_user_by_request_with_credentials(request, Some(credentials.clone()), runtime.clone())
        };
        assert!(batch.execute(&current, 0, call(address(&a))).await.is_some());
        assert!(batch.execute(&current, 0, call(address(&a))).await.is_none());
        assert!(batch.execute(&current, 1, call(address(&b))).await.is_none());
        let report = batch.finish();
        assert_eq!(*requests.borrow(), ["a", "b"]);
        assert_eq!(report.status(), TopicUpdateStatus::Partial);
        assert_eq!(report.brokers[0].result.outcome, TopicUpdateOutcome::Applied);
        assert_eq!(report.brokers[1].result.outcome, TopicUpdateOutcome::Failed);
        for secret in [
            "local-only-password",
            "remote-secret-marker",
            "test-signing-key",
            "127.0.0.1",
        ] {
            assert!(!format!("{report:?}").contains(secret));
        }
        let observed = builder().operator_scope(&pins, None, &[]).await.unwrap();
        check_dispatch(&pins, observed, &current, &foreign).await;
        check_read_only_and_route_removal(&pins, &current).await;
        moved.set(true);
        assert!(builder().operator_scope(&pins, None, &[]).await.is_none());
    };
    tokio::select! {
        biased;
        _=serve(&ns,nameserver)=>unreachable!(),
        _=serve(&a,|cmd|broker("a",cmd))=>unreachable!(),
        _=serve(&b,|cmd|broker("b",cmd))=>unreachable!(),
        _=serve(&foreign,|_|panic!("foreign Broker contacted"))=>unreachable!(),
        result=tokio::time::timeout(Duration::from_secs(15),run)=>result.unwrap(),
    }
}

async fn check_dispatch(pins: &DoctorRequest, scope: OperatorScope, current: &OperatorScope, foreign: &TcpListener) {
    let steps = ["a", "b"]
        .into_iter()
        .map(|broker| OperatorStep {
            targets: vec![OperatorTarget::Master(broker.into())],
            mode: OperatorMode::Multiple,
        })
        .collect();
    let batch = scope.batch("auth.user.copy", steps).unwrap();
    let tracker = batch.tracker();
    let remote = pins.master_address("a").unwrap().parse().unwrap();
    let other = pins.master_address("b").unwrap().parse().unwrap();
    batch
        .execute(current, 0, async {
            let hook = guard_hook(None).unwrap();
            let mut write = RemotingCommand::create_remoting_command(RequestCode::AuthCreateUser);
            assert!(hook
                .do_before_request(foreign.local_addr().unwrap(), &mut write)
                .is_err());
            assert!(hook.do_before_request(other, &mut write).is_err());
            for code in [
                RequestCode::AuthDeleteUser,
                RequestCode::UpdateBrokerConfig,
                RequestCode::Unknown,
            ] {
                let mut wrong = RemotingCommand::create_remoting_command(code);
                assert!(hook.do_before_request(remote, &mut wrong).is_err());
            }
            assert!(tracker.snapshot().is_none());
            for code in [ResponseCode::Success, ResponseCode::NoPermission] {
                hook.do_before_request(remote, &mut write).unwrap();
                let mut reply = RemotingCommand::create_response_command_with_code(code);
                hook.do_after_response(remote, &write, &mut reply).unwrap();
            }
            assert!(hook.do_before_request(remote, &mut write).is_err());
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(tracker.snapshot().unwrap().status(), TopicUpdateStatus::Partial);
    batch
        .execute(current, 1, async {
            let hook = guard_hook(None).unwrap();
            let mut write = RemotingCommand::create_remoting_command(RequestCode::AuthUpdateUser);
            hook.do_before_request(other, &mut write).unwrap();
            assert!(hook.do_before_request(other, &mut write).is_err());
            let frozen = tracker.cancel().unwrap();
            assert_eq!(frozen.brokers[1].result.outcome, TopicUpdateOutcome::Unknown);
            let mut reply = RemotingCommand::create_success_response_command();
            hook.do_after_response(other, &write, &mut reply).unwrap();
            assert_eq!(tracker.snapshot(), Some(frozen));
            assert!(hook.do_before_request(other, &mut write).is_err());
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(batch.finish().status(), TopicUpdateStatus::Unknown);
    assert!(guard_hook(None).is_none());
}

async fn check_read_only_and_route_removal(pins: &DoctorRequest, scope: &OperatorScope) {
    let batch = |command: &str, mode, targets| {
        scope
            .clone()
            .batch(command, vec![OperatorStep { mode, targets }])
            .unwrap()
    };
    let master = OperatorTarget::Master("a".into());
    let remote = pins.master_address("a").unwrap().parse().unwrap();
    let ns = pins.nameserver().parse().unwrap();
    // Metadata export filters system topics with a second request on the same broker.
    let export = batch("export.metadata", OperatorMode::Observe, vec![master.clone()]);
    export
        .execute(scope, 0, async {
            let hook = guard_hook(None).unwrap();
            for code in [
                RequestCode::GetAllTopicConfig,
                RequestCode::GetSystemTopicListFromBroker,
            ] {
                let mut request = RemotingCommand::create_remoting_command(code);
                hook.do_before_request(remote, &mut request).unwrap();
                let mut reply = RemotingCommand::create_response_command_with_code(ResponseCode::Success);
                hook.do_after_response(remote, &request, &mut reply).unwrap();
            }
            let mut write = RemotingCommand::create_remoting_command(RequestCode::UpdateBrokerConfig);
            assert!(hook.do_before_request(remote, &mut write).is_err());
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(export.finish().brokers[0].result.outcome, TopicUpdateOutcome::Applied);

    let dry_run = batch("export.pop_record", OperatorMode::Preview, vec![master.clone()]);
    dry_run
        .execute(scope, 0, async {
            let hook = guard_hook(None).unwrap();
            let mut request = RemotingCommand::create_remoting_command(RequestCode::PopRollback);
            assert!(hook.do_before_request(remote, &mut request).is_err());
            Ok(())
        })
        .await
        .unwrap();
    assert_eq!(
        dry_run.finish().brokers[0].result.outcome,
        TopicUpdateOutcome::Unchanged
    );

    let deletion = batch(
        "topic.delete",
        OperatorMode::Single,
        vec![master.clone(), OperatorTarget::NameServer],
    );
    deletion
        .execute(scope, 0, async {
            let hook = guard_hook(None).unwrap();
            let mut request = RemotingCommand::create_remoting_command(RequestCode::DeleteTopicInNamesrv);
            assert!(hook.do_before_request(ns, &mut request).is_err());
            let mut broker_request = RemotingCommand::create_remoting_command(RequestCode::DeleteTopicInBrokerList);
            assert!(hook.do_before_request(ns, &mut broker_request).is_err());
            hook.do_before_request(remote, &mut broker_request).unwrap();
            let mut reply = RemotingCommand::create_success_response_command();
            hook.do_after_response(remote, &broker_request, &mut reply).unwrap();
            hook.do_before_request(ns, &mut request).unwrap();
            hook.do_after_response(ns, &request, &mut reply).unwrap();
            Ok(())
        })
        .await
        .unwrap();
    assert!(deletion
        .finish()
        .brokers
        .iter()
        .all(|row| row.result.outcome == TopicUpdateOutcome::Applied));

    let routed = batch(
        "producer.send_message",
        OperatorMode::RoutedSend,
        vec![master.clone(), OperatorTarget::Master("b".into())],
    );
    let hook = routed
        .execute(scope, 0, async {
            let hook = guard_hook(None).unwrap();
            let mut request = RemotingCommand::create_remoting_command(RequestCode::SendMessageV2);
            hook.do_before_request(remote, &mut request).unwrap();
            let other = pins.master_address("b").unwrap().parse().unwrap();
            assert!(hook.do_before_request(other, &mut request).is_err());
            Ok(hook)
        })
        .await
        .unwrap();
    assert_eq!(routed.finish().status(), TopicUpdateStatus::Unknown);
    let mut read = RemotingCommand::create_remoting_command(RequestCode::GetTopicConfig);
    assert!(hook.do_before_request(remote, &mut read).is_err());

    let cancelled = batch("auth.user.create", OperatorMode::Single, vec![master.clone()]);
    assert!(cancelled.tracker().cancel().is_none());
    let polled = Cell::new(false);
    assert!(cancelled
        .execute(scope, 0, async {
            polled.set(true);
            Ok(())
        })
        .await
        .is_none());
    assert!(!polled.get());

    let stale = batch("auth.user.create", OperatorMode::Single, vec![master]);
    let mut moved = scope.clone();
    moved.endpoints.remove(&remote);
    assert!(stale
        .execute(&moved, 0, async {
            polled.set(true);
            Ok(())
        })
        .await
        .is_none());
    assert!(!polled.get());
    assert_eq!(stale.finish().brokers[0].result.outcome, TopicUpdateOutcome::Failed);
}
