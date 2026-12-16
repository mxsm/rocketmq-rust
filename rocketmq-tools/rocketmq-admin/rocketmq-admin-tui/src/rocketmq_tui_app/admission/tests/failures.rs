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

//! Exercise the actual admission and command worker boundaries. Only the
//! NameServer replies and the order of delivery to the UI are controlled.

use std::cell::RefCell;
use std::io::ErrorKind;
use std::time::Duration;

use crossterm::event::Event;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::{EncodedFrame, RemotingCommand};
use rocketmq_tui_protocol::limits::{AUTH_IDLE_TIMEOUT, RESULT_TTL};
use rocketmq_tui_protocol::{ConsumerProgressParams, QuerySummary, View};
use tokio::io::AsyncWriteExt;

use super::monitoring::scan;
use super::rendering::paint;
use super::*;

// Check the listener's actual backlog after all workers are gone. There is
// no grace period in which a slow machine could hide an unauthorized RPC.
fn assert_no_connections(listener: TcpListener) {
    let socket = listener.into_std().unwrap();
    assert_eq!(socket.accept().unwrap_err().kind(), ErrorKind::WouldBlock);
}

#[tokio::test]
async fn approval_result_and_grant_expire_at_their_boundaries_without_admin_calls() {
    let (facade, listener) = local().await;
    paired(facade, async |mut app, mut client, id| {
        let grant = grant(&mut app, &mut client, &id).await;
        let queued = enqueue(&mut app, &mut client, query(&id, "queued", None)).await;
        // Only the UI clock advances. Pairing and the queued request have
        // already crossed the real IPC stream before the clock is paused.
        tokio::time::pause();
        let pending = outcome(app.admit(grant.clone(), scan(&id, "review")).unwrap());
        let local_id = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap().id;
        let tick = Duration::from_millis(1);
        tokio::time::advance(APPROVAL_TIMEOUT - tick).await;
        assert_eq!(
            outcome(app.admit(grant.clone(), lookup(&id, "review")).unwrap()),
            pending
        );
        tokio::time::advance(tick).await;
        app.approve_monitor(local_id);
        let expired = outcome(app.admit(grant.clone(), scan(&id, "review")).unwrap());
        assert_eq!(expired.execution_id, pending.execution_id);
        assert_eq!(expired.status, ExecutionStatus::Expired);
        assert!(app.monitoring.is_none());

        tokio::time::advance(RESULT_TTL - tick).await;
        assert_eq!(
            outcome(app.admit(grant.clone(), lookup(&id, "review")).unwrap()),
            expired
        );
        tokio::time::advance(tick).await;
        for request in [lookup(&id, "review"), scan(&id, "review")] {
            assert_eq!(
                app.admit(grant.clone(), request),
                Err(failure(ErrorCode::ResultExpired))
            );
        }
        tokio::time::advance(AUTH_IDLE_TIMEOUT).await;
        assert_eq!(
            app.admit(queued.grant, queued.request),
            Err(failure(ErrorCode::DeadlineExceeded))
        );
        tokio::time::resume();
        assert!(app.agent.connection.is_none());
        assert!(app.running_task.is_none() && app.command_tasks.is_empty());
    })
    .await;
    assert_no_connections(listener);
}

#[test]
fn queued_calls_and_pending_approvals_lose_authority_before_admin_dispatch() {
    #[derive(Debug)]
    enum End {
        Disconnect,
        Revoke,
        ContextChange,
    }
    run_local_test(async {
        for end in [End::Disconnect, End::Revoke, End::ContextChange] {
            let (facade, listener) = local().await;
            paired(facade, async |mut app, mut client, id| {
                let grant = grant(&mut app, &mut client, &id).await;
                let pending = outcome(app.admit(grant, scan(&id, "pending")).unwrap());
                assert_eq!(pending.status, ExecutionStatus::AwaitingApproval);
                let local_id = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap().id;
                let mut queued = enqueue(&mut app, &mut client, query(&id, "queued", None)).await;
                let reason = match end {
                    End::Disconnect => {
                        drop(client);
                        ErrorCode::NotPaired
                    }
                    End::Revoke => {
                        app.state.agent.as_mut().unwrap().revoke();
                        ErrorCode::NotPaired
                    }
                    End::ContextChange => {
                        app.apply_action(Action::NamesrvChanged("other.example.test:9876".into()));
                        ErrorCode::ContextChanged
                    }
                };
                // The transport owns the receiver. Waiting for its drop
                // synchronizes with actual disconnect, including on Windows.
                queued.reply.closed().await;
                assert_eq!(queued.grant.check(Instant::now()), Err(reason), "{end:?}");
                app.approve_monitor(local_id);
                assert_eq!(app.admit(queued.grant, queued.request), Err(failure(reason)));
                assert!(app.agent.connection.is_none());
                assert!(app.running_task.is_none() && app.command_tasks.is_empty(), "{end:?}");
                assert!(app.monitoring.is_none() && app.state.result().is_none());
            })
            .await;
            assert_no_connections(listener);
        }
    });
}

fn progress(id: &SessionId, group: &str) -> Request {
    Request::TuiExecute(Execute::ConsumerProgress {
        session_id: id.clone(),
        request_key: group.to_owned().try_into().unwrap(),
        params: ConsumerProgressParams {
            consumer_group: group.to_owned().try_into().unwrap(),
            topic_name: None,
        },
        wait_ms: Default::default(),
    })
}

struct FakeAdmin {
    listener: TcpListener,
    calls: RefCell<Vec<RequestCode>>,
}

impl FakeAdmin {
    async fn serve(&self, topic: &str, route: Option<&[u8]>) {
        loop {
            let (mut peer, _) = self.listener.accept().await.unwrap();
            let mut input = Default::default();
            while peer.read_buf(&mut input).await.unwrap() != 0 {
                while let Some(command) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
                    let code = RequestCode::from(command.code());
                    self.calls.borrow_mut().push(code);
                    let response = match code {
                        RequestCode::GetBrokerClusterInfo => RemotingCommand::create_success_response_command()
                            .set_body(
                                serde_json::to_vec(&serde_json::json!({
                                    "brokerAddrTable": {"master": {"brokerName":"master","cluster":"East",
                                        "brokerAddrs":{"0":"broker.example.test:10911"},"enableActingMaster":false}},
                                    "clusterAddrTable": {"East":["master"]}
                                }))
                                .unwrap(),
                            ),
                        RequestCode::GetRouteinfoByTopic => {
                            assert_eq!(command.ext_field("topic").unwrap(), topic);
                            match route {
                                Some(body) => {
                                    RemotingCommand::create_success_response_command().set_body(body.to_vec())
                                }
                                None => RemotingCommand::create_response_command_with_code(ResponseCode::TopicNotExist),
                            }
                        }
                        _ => panic!("unexpected management RPC"),
                    }
                    .set_opaque(command.opaque());
                    peer.write_all(&EncodedFrame::from_command(response).unwrap().into_bytes())
                        .await
                        .unwrap();
                }
            }
        }
    }

    async fn respond(&self, app: &mut RocketmqTuiApp, topic: &str, route: Option<&[u8]>) -> Action {
        // The client can open an idle channel alongside the request channel.
        // Both peers stay scoped to this poll, with no detached server tasks.
        tokio::select! {
            biased;
            _ = self.serve(topic, route) => unreachable!(),
            _ = self.serve(topic, route) => unreachable!(),
            done = app.command_tasks.join_next() => done.unwrap().unwrap().unwrap(),
        }
    }

    async fn completion(&self, app: &mut RocketmqTuiApp, group: &str) -> Action {
        // An absent retry topic is a successful empty consumer query.
        let action = self.respond(app, &format!("%RETRY%{group}"), None).await;
        assert!(matches!(action, Action::AgentQuerySucceeded { .. }));
        action
    }
}

#[test]
fn paired_topic_queries_verify_before_rendering_and_replay_without_new_lookups() {
    use rocketmq_tui_protocol::{TopicClusterSummary, TopicParams, TopicRouteSummary};
    use RequestCode::{GetBrokerClusterInfo, GetRouteinfoByTopic};
    run_local_test(async {
        let (facade, listener) = local().await;
        let admin = FakeAdmin {
            listener,
            calls: RefCell::default(),
        };
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            for (key, drift) in [("route", false), ("cluster", false), ("route-moved", true), ("cluster-moved", true)] {
                let params = TopicParams::try_new(" Orders ").unwrap();
                let request_key = key.to_owned().try_into().unwrap();
                let session_id = id.clone();
                let wait_ms = WaitMs::try_from(0).unwrap();
                let (command, expected) = if key.starts_with("route") {
                    (Execute::TopicRoute { session_id, request_key, params, wait_ms },
                     QuerySummary::TopicRoute(TopicRouteSummary { brokers: 1, read_queues: 4, write_queues: 2 }))
                } else {
                    (Execute::TopicCluster { session_id, request_key, params, wait_ms },
                     QuerySummary::TopicCluster(TopicClusterSummary { clusters: 1 }))
                };
                let request = Request::TuiExecute(command);
                let accepted = outcome(app.admit(grant.clone(), request.clone()).unwrap());
                let address = if drift { "moved.test:10911" } else { "broker.example.test:10911" };
                let body = serde_json::to_vec(&serde_json::json!({
                    "brokerDatas":[{"brokerName":"master","cluster":"East","brokerAddrs":{"0":address},"enableActingMaster":false}],
                    "queueDatas":[{"brokerName":"master","readQueueNums":4,"writeQueueNums":2,"perm":6,"topicSysFlag":0}],
                    "filterServerTable":{}
                })).unwrap();
                let action = admin.respond(&mut app,"Orders",Some(&body)).await;
                app.apply_action(action);
                let done = outcome(app.admit(grant.clone(),lookup(&id,key)).unwrap());
                assert_eq!(done.execution_id, accepted.execution_id);
                if drift {
                    assert_eq!(done.status, ExecutionStatus::Failed);
                    assert_eq!(done.code, Some(ErrorCode::OutOfScope));
                    assert_eq!(done.summary, None);
                } else {
                    assert_eq!(done.status, ExecutionStatus::Succeeded);
                    assert_eq!(done.summary, Some(expected));
                    app.state.set_focus(FocusArea::Result);
                    let wide = paint(&mut app,160,48);
                    assert!(wide.contains("Orders") && !wide.contains("Target unverified") && !wide.contains(address));
                    app.finish_agent_frame(Ok(())).unwrap();
                }
                let drawn = outcome(app.admit(grant.clone(),lookup(&id,key)).unwrap());
                assert_eq!(outcome(app.admit(grant.clone(), request).unwrap()), drawn);
                assert!(app.command_tasks.is_empty());
                if !drift {
                    assert_eq!(drawn.view, Some(View::Table));
                }
            }
            app.shutdown_commands().await;
        }).await;
        assert_eq!(
            admin.calls.into_inner(),
            [GetBrokerClusterInfo, GetRouteinfoByTopic].repeat(4)
        );
    });
}

#[test]
fn reversed_worker_completions_and_rapid_resizes_keep_the_newest_result_without_requerying() {
    run_local_test(async {
        let (facade, listener) = local().await;
        let admin = FakeAdmin {
            listener,
            calls: RefCell::default(),
        };
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            let read = |app: &mut RocketmqTuiApp, key| outcome(app.admit(grant.clone(), lookup(&id, key)).unwrap());
            let old = outcome(app.admit(grant.clone(), progress(&id, "older")).unwrap());
            let delayed = admin.completion(&mut app, "older").await;
            let retired = outcome(app.admit(grant.clone(), cancel(&id, &old)).unwrap());
            assert_eq!(retired.status, ExecutionStatus::Cancelled);
            let next = outcome(app.admit(grant.clone(), progress(&id, "newer")).unwrap());
            assert_ne!(old.execution_id, next.execution_id);
            let latest = admin.completion(&mut app, "newer").await;
            app.apply_action(latest);
            let done = read(&mut app, "newer");
            assert_eq!(done.status, ExecutionStatus::Succeeded);
            assert!(matches!(&done.summary, Some(QuerySummary::ConsumerProgress(summary)) if summary.no_rows));
            let snapshot = app.state.agent_snapshot().unwrap().clone();
            app.apply_action(delayed);
            assert_eq!(read(&mut app, "older"), retired);
            assert_eq!(read(&mut app, "newer"), done);
            assert_eq!(app.state.agent_snapshot(), Some(&snapshot));

            app.state.set_focus(FocusArea::CommandTree);
            for (width, height) in [(80, 24), (160, 48), (20, 4)].into_iter().cycle().take(30) {
                app.handle_event(&Event::Resize(width, height));
                assert!(app.view.visible_agent_snapshot(&app.state).is_none());
                paint(&mut app, width, height);
                app.finish_agent_frame(Ok(())).unwrap();
                assert_eq!(
                    app.view.visible_agent_snapshot(&app.state),
                    (width == 160).then_some(&snapshot)
                );
                assert_eq!(app.state.agent_snapshot(), Some(&snapshot));
            }
            let drawn = read(&mut app, "newer");
            assert_eq!(drawn.view, Some(View::Table));
            assert_eq!(drawn.seq, done.seq + 1);
            assert_eq!(drawn.result_seq, done.result_seq);
            assert_eq!(drawn.summary, done.summary);
            assert_eq!(outcome(app.admit(grant, progress(&id, "newer")).unwrap()), drawn);
            assert!(app.command_tasks.is_empty());
            app.shutdown_commands().await;
        })
        .await;
        use RequestCode::{GetBrokerClusterInfo, GetRouteinfoByTopic};
        assert_eq!(
            admin.calls.into_inner(),
            [GetBrokerClusterInfo, GetRouteinfoByTopic].repeat(2)
        );
        assert_no_connections(admin.listener);
    });
}
