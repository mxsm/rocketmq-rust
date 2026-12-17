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

use rocketmq_tui_protocol::{
    Cancel, ClusterListParams, Connect, ConsumerProgressParams, Execute, SessionId, SessionInfo, PROTOCOL_VERSION,
};
use rocketmq_tui_transport::{discover, in_memory, Target};

use super::*;
use crate::admin_facade::test_client_runtime;
use crate::agent::session::Panel;

#[tokio::test]
async fn a_hundred_real_disconnects_return_the_transport_to_its_idle_task_count() {
    use rocketmq_runtime::RuntimeComponent;
    use rocketmq_tui_protocol::Connection;

    let runtime = test_client_runtime();
    let parent = runtime.service_context();
    let counts = || {
        let view = parent.diagnostics_view_v1(RuntimeComponent::Other);
        (view.task_group_count, view.task_count)
    };
    let before = counts();
    let alias = format!("cycle-{}", std::process::id());
    with_session(Some(&alias), Some("local"), false, parent, |window| async {
        let Window { session, mut inbox } = window.unwrap();
        let mut panel = Panel::new(session, "local");
        let id = discover()?
            .into_iter()
            .find(|info| info.alias == alias)
            .unwrap()
            .session_id;
        let target = Target::select(&id)?;
        let idle = counts();
        // The listener and discovery publisher live until the window closes.
        assert_eq!(idle, (before.0 + 1, before.1 + 2));
        for cycle in 0..100 {
            let mut client = target.connect().await?;
            client.send(&execute_call(&id, 1)).await?;
            let response = tokio::select! {
                _ = inbox.recv() => panic!("unpaired call reached the UI"),
                response = client.receive() => response?,
            };
            assert_eq!(response.reply, Reply::Error(refusal(ErrorCode::NotPaired)));
            client
                .send(&Call {
                    call_id: 2,
                    request: Request::TuiConnect(Connect {
                        session_id: id.clone(),
                        wait_ms: Default::default(),
                    }),
                })
                .await?;
            assert!(matches!(
                client.receive().await?.reply,
                Reply::TuiConnect(Connection::Pairing { .. })
            ));
            panel.refresh(Some("local"), "local");
            panel.open = true;
            panel.approve();
            panel.refresh(Some("local"), "local");
            assert!(matches!(panel.status, crate::agent::session::Status::Paired));
            assert_eq!(counts(), (idle.0, idle.1 + 1));
            if cycle % 2 == 0 {
                panel.revoke();
                assert!(client.receive().await.is_err());
            }
            drop(client);
            tokio::time::timeout(Duration::from_secs(5), async {
                while counts() != idle {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("peer task must retire before the next connection");
            panel.refresh(Some("local"), "local");
            assert!(matches!(panel.status, crate::agent::session::Status::Listening));
        }
        Ok::<_, io::Error>(())
    })
    .await
    .unwrap();
    assert_eq!(counts(), before);
    assert!(runtime.shutdown().await.is_healthy());
}

#[tokio::test]
async fn a_verified_handshake_cannot_execute_and_ui_failure_drains_all_peers() {
    let runtime = test_client_runtime();
    let alias = format!("test-transport-{}", std::process::id());
    let mut connections = Vec::new();
    let mut instance = None;
    let result = with_session(
        Some(&alias),
        Some("east"),
        false,
        runtime.service_context(),
        |_| async {
            let info = discover()?.into_iter().find(|s| s.alias == alias).unwrap();
            assert!(info.pairable);
            let target = Target::select(&info.session_id)?;
            instance = Some(info.session_id.clone());
            let idle = target.connect().await?;
            let mut active = target.connect().await?;
            active
                .send(&Call {
                    call_id: 82,
                    request: Request::TuiExecute(Execute::ClusterList {
                        session_id: info.session_id,
                        request_key: "test".to_owned().try_into().unwrap(),
                        params: ClusterListParams::default(),
                        wait_ms: Default::default(),
                    }),
                })
                .await?;
            let response = active.receive().await?;
            assert_eq!(response.call_id, 82);
            assert_eq!(
                response.reply,
                Reply::Error(Failure {
                    code: ErrorCode::NotPaired,
                    retry_after_ms: None
                })
            );
            connections.extend([idle, active]);
            Err(io::Error::other("terminal failed"))
        },
    )
    .await;
    assert_eq!(result.unwrap_err().to_string(), "terminal failed");
    let id = instance.unwrap();
    assert!(!discover().unwrap().iter().any(|s| s.session_id == id));
    assert!(Target::select(&id).is_err());
    for mut peer in connections {
        assert!(tokio::time::timeout(Duration::from_secs(2), peer.receive())
            .await
            .unwrap()
            .is_err());
    }
    assert!(runtime.shutdown().await.is_healthy());
}

#[tokio::test]
async fn no_session_runs_the_ui_without_a_transport_component() {
    let runtime = test_client_runtime();
    let parent = runtime.service_context();
    let children = parent.task_group().component_count();
    with_session(None, None, false, parent, |_| async {
        assert_eq!(parent.task_group().component_count(), children);
        Ok::<_, io::Error>(())
    })
    .await
    .unwrap();
    assert!(runtime.shutdown().await.is_healthy());
}

fn paired() -> (Peer, SessionId) {
    let info = SessionInfo {
        alias: "pipeline".into(),
        session_id: SessionId::from_bytes([1; 16]),
        protocol_version: PROTOCOL_VERSION,
        pairable: true,
    };
    let session = Session::new(&info, "east", false);
    let peer = session.peer();
    peer.connect(&info.session_id, Instant::now()).unwrap();
    let mut panel = Panel::new(session, "local");
    panel.refresh(Some("east"), "local");
    panel.open = true;
    panel.approve();
    peer.grant().check(Instant::now()).unwrap();
    (peer, info.session_id)
}

fn execute_call(id: &SessionId, call_id: u64) -> Call {
    Call {
        call_id,
        request: Request::TuiExecute(Execute::ClusterList {
            session_id: id.clone(),
            request_key: "same_key".to_owned().try_into().unwrap(),
            params: ClusterListParams::default(),
            wait_ms: Default::default(),
        }),
    }
}

#[test]
fn paired_catalog_only_expands_the_requested_scoped_query() {
    let (peer, id) = paired();
    let (tx, _inbox) = inbox::channel();
    let mut requests = Requests::new(tx);
    let start = Instant::now();
    for (index, command) in [
        None,
        Some("cluster.list"),
        Some("consumer.progress"),
        Some("consumer.start_monitoring"),
        Some("doctor"),
        Some("diagnose.lag"),
        Some("watch.lag"),
        Some("plan.offset"),
        Some("inspect.message"),
        Some("topic.route"),
        Some("topic.cluster"),
        Some("topic.list"),
    ]
    .into_iter()
    .enumerate()
    {
        let request = Request::TuiListCommands(rocketmq_tui_protocol::ListCommands {
            session_id: id.clone(),
            command: command.map(|id| id.to_owned().try_into().unwrap()),
        });
        let call = Call {
            call_id: index as u64,
            request,
        };
        // Catalog coverage spans more calls than a single admission burst.
        let now = start + std::time::Duration::from_secs(call.call_id);
        let Some(Reply::TuiListCommands(result)) = dispatch(&peer, &mut requests, call, now).unwrap() else {
            panic!("expected a command catalog");
        };
        if command == Some("topic.list") {
            assert!(result.commands.is_empty());
            continue;
        }
        let Some(requested) = command else {
            assert_eq!(result.commands.len(), 10);
            assert!(result.commands.iter().all(|info| info.params_schema.is_none()));
            continue;
        };
        assert_eq!(result.commands.len(), 1);
        let info = &result.commands[0];
        assert_eq!(info.command.as_str(), requested);
        assert_eq!(info.needs_approval, requested == "consumer.start_monitoring");
        let expected = match requested {
            "cluster.list" => ClusterListParams::schema(),
            "consumer.progress" => ConsumerProgressParams::schema(),
            "consumer.start_monitoring" => rocketmq_tui_protocol::MonitoringParams::schema(),
            "doctor" => rocketmq_tui_protocol::DoctorParams::schema(),
            "diagnose.lag" => rocketmq_tui_protocol::DiagnoseLagParams::schema(),
            "watch.lag" => rocketmq_tui_protocol::WatchLagParams::schema(),
            "plan.offset" => rocketmq_tui_protocol::PlanOffsetParams::schema(),
            "inspect.message" => rocketmq_tui_protocol::InspectMessageParams::schema(),
            "topic.route" | "topic.cluster" => rocketmq_tui_protocol::TopicParams::schema(),
            _ => panic!("unexpected command"),
        };
        assert_eq!(info.params_schema, Some(expected));
    }
}

#[test]
fn direct_calls_share_the_admission_budget() {
    let (peer, id) = paired();
    let (tx, _inbox) = inbox::channel();
    let mut requests = Requests::new(tx);
    let now = Instant::now();
    for _ in 0..rocketmq_tui_protocol::limits::REQUEST_BURST {
        requests.charge(now).unwrap();
    }
    let calls = [
        Request::TuiConnect(Connect {
            session_id: id.clone(),
            wait_ms: Default::default(),
        }),
        Request::TuiListCommands(rocketmq_tui_protocol::ListCommands {
            session_id: id,
            command: None,
        }),
    ];
    for request in calls {
        let err = dispatch(&peer, &mut requests, Call { call_id: 1, request }, now).unwrap_err();
        assert_eq!(err.code, ErrorCode::RateLimited);
        assert_eq!(err.retry_after_ms, Some(200));
    }
}

#[tokio::test]
async fn saturated_inbox_still_delivers_cancellation_and_releases_grants_on_disconnect() -> io::Result<()> {
    let (peer, id) = paired();
    let (server, mut client) = in_memory(&id).await?;
    let (tx, mut inbox) = inbox::channel();
    let serve = async move { exchange(server, &peer, &mut Requests::new(tx)).await };
    let exercise = async move {
        for call_id in 0..INBOX_CAPACITY as u64 {
            client.send(&execute_call(&id, call_id)).await?;
        }
        client.send(&execute_call(&id, 90)).await?;
        assert_eq!(
            client.receive().await?,
            Response {
                call_id: 90,
                reply: Reply::Error(refusal(ErrorCode::Backpressure)),
            }
        );

        let cancel = Call {
            call_id: 91,
            request: Request::TuiCancel(Cancel {
                session_id: id.clone(),
                execution_id: "e_1".to_owned().try_into().unwrap(),
            }),
        };
        client.send(&cancel).await?;
        // A connect poll ensures the cancellation has reached its reserved
        // slot before the UI starts receiving anything.
        client
            .send(&Call {
                call_id: 92,
                request: Request::TuiConnect(Connect {
                    session_id: id,
                    wait_ms: Default::default(),
                }),
            })
            .await?;
        assert_eq!(client.receive().await?.call_id, 92);
        let stop = inbox.recv().await.unwrap();
        assert_eq!(stop.request, cancel.request);
        stop.reply.send(Reply::Error(refusal(ErrorCode::NotFound))).unwrap();
        assert_eq!(client.receive().await?.call_id, 91);

        let first = inbox.recv().await.unwrap();
        let second = inbox.recv().await.unwrap();
        assert_eq!(first.request, second.request);
        drop(second);
        assert_eq!(
            client.receive().await?,
            Response {
                call_id: 1,
                reply: Reply::Error(refusal(ErrorCode::AdmissionUnknown)),
            }
        );
        first.grant.check(Instant::now()).unwrap();
        drop(client);
        // Keep the UI receiver alive until the stream observes EOF. Dropping
        // it here would race a write of ADMISSION_UNKNOWN against disconnect.
        Ok::<_, io::Error>((first, inbox))
    };
    let (result, queued) =
        tokio::time::timeout(Duration::from_secs(3), async { tokio::join!(serve, exercise) }).await?;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    let (queued, _inbox) = queued?;
    assert_eq!(queued.grant.check(Instant::now()), Err(ErrorCode::NotPaired));
    assert!(queued.reply.is_closed());
    Ok(())
}

#[tokio::test]
async fn duplicate_in_flight_call_ids_cannot_create_ambiguous_receipts() -> io::Result<()> {
    let (peer, id) = paired();
    let (server, mut client) = in_memory(&id).await?;
    let (tx, mut inbox) = inbox::channel();
    let call = execute_call(&id, 17);
    client.send(&call).await?;
    client.send(&call).await?;
    let result = tokio::time::timeout(Duration::from_secs(3), exchange(server, &peer, &mut Requests::new(tx))).await?;
    assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
    assert_eq!(inbox.recv().await.unwrap().request, call.request);
    assert!(inbox.recv().await.is_none());
    Ok(())
}
