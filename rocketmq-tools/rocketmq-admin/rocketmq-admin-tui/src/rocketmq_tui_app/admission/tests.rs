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

use super::*;
use crate::admin_facade::{test_client_runtime, TuiAdminFacade};
use crate::agent::transport::with_session;
use crate::rocketmq_tui_app::command_lifecycle_tests::run_local_test;
use crate::state::FocusArea;
use crate::view_model::CommandResultViewModel;
use crossterm::event::{KeyCode, KeyEvent};
use rocketmq_tui_protocol::{Call, Cancel, ClusterListParams, Connect, SessionId, WaitMs};
use rocketmq_tui_transport::{discover, Client, Target};
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::io::AsyncReadExt;
use tokio::net::TcpListener;

mod failures;
mod live_table;
mod monitoring;
mod proposals;
mod rendering;
mod views;

impl RocketmqTuiApp {
    fn admit(&mut self, grant: Grant, request: Request) -> Result<Reply, Failure> {
        self.admit_with_draw(grant, request, |_| panic!("only a view request should draw inline"))
    }
}

async fn paired(facade: TuiAdminFacade, test: impl AsyncFnOnce(RocketmqTuiApp, Client, SessionId)) {
    paired_with(facade, rocketmq_tui_protocol::Permission::QueryOnly, test).await;
}

async fn paired_with(
    facade: TuiAdminFacade,
    permission: rocketmq_tui_protocol::Permission,
    test: impl AsyncFnOnce(RocketmqTuiApp, Client, SessionId),
) {
    paired_with_trial(facade, permission, false, test).await;
}

async fn paired_with_trial(
    facade: TuiAdminFacade,
    permission: rocketmq_tui_protocol::Permission,
    trial: bool,
    test: impl AsyncFnOnce(RocketmqTuiApp, Client, SessionId),
) {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let alias = format!(
        "admission-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let parent = facade.client_runtime();
    let name = facade.context_name().unwrap().to_string();
    with_session(
        Some(&alias),
        Some(&name),
        trial,
        parent.service_context(),
        |window| async {
            let mut app = RocketmqTuiApp::with_admin_facade(facade).with_agent(window);
            let id = discover()?.into_iter().find(|s| s.alias == alias).unwrap().session_id;
            let mut client = Target::select(&id)?.connect().await?;
            client
                .send(&Call {
                    call_id: 0,
                    request: Request::TuiConnect(Connect {
                        session_id: id.clone(),
                        wait_ms: Default::default(),
                    }),
                })
                .await?;
            assert!(matches!(
                client.receive().await?.reply,
                Reply::TuiConnect(rocketmq_tui_protocol::Connection::Pairing { .. })
            ));
            app.refresh_agent();
            let panel = app.state.agent.as_mut().unwrap();
            panel.open = true;
            if permission == rocketmq_tui_protocol::Permission::ProposeChange {
                assert!(rendering::paint(&mut app, 120, 30).contains("Query only"));
                app.handle_key_event(KeyCode::Char('p').into());
                app.handle_key_event(KeyCode::F(7).into());
                let review = rendering::paint(&mut app, 120, 30);
                assert!(review.contains(if trial {
                    "Queries + proposal trial"
                } else {
                    "Queries + topic proposals"
                }));
                assert_eq!(review.contains("Proposals include 18 dangerous commands"), trial);
                app.handle_key_event(KeyCode::F(7).into());
            } else {
                panel.approve();
            }
            app.refresh_agent();
            test(app, client, id).await;
            Ok::<_, std::io::Error>(())
        },
    )
    .await
    .unwrap();
    assert!(parent.shutdown().await.is_healthy());
}

async fn local() -> (TuiAdminFacade, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let facade = TuiAdminFacade::new(test_client_runtime()).with_context(
        "east".into(),
        listener.local_addr().unwrap().to_string(),
        None,
    );
    (facade, listener)
}

fn query(id: &SessionId, key: &str, cluster: Option<&str>) -> Request {
    Request::TuiExecute(Execute::ClusterList {
        session_id: id.clone(),
        request_key: key.to_string().try_into().unwrap(),
        params: ClusterListParams {
            cluster_name: cluster.map(|s| s.to_string().try_into().unwrap()),
        },
        wait_ms: WaitMs::try_from(if cluster.is_some() { 0 } else { 100 }).unwrap(),
    })
}

fn lookup(id: &SessionId, key: &str) -> Request {
    Request::TuiGetResult(GetResult::ByRequest {
        session_id: id.clone(),
        request_key: key.to_string().try_into().unwrap(),
        wait_ms: Default::default(),
        after_seq: None,
    })
}

fn cancel(id: &SessionId, execution: &Execution) -> Request {
    Request::TuiCancel(Cancel {
        session_id: id.clone(),
        execution_id: execution.execution_id.clone(),
    })
}

fn outcome(reply: Reply) -> Execution {
    match reply {
        Reply::TuiExecute(e) | Reply::TuiGetResult(e) | Reply::TuiCancel(e) | Reply::TuiProposeChange(e) => e,
        _ => panic!("expected a receipt"),
    }
}

async fn enqueue(app: &mut RocketmqTuiApp, client: &mut Client, request: Request) -> Envelope {
    client.send(&Call { call_id: 1, request }).await.unwrap();
    app.agent.inbox.recv().await.unwrap()
}

async fn grant(app: &mut RocketmqTuiApp, client: &mut Client, id: &SessionId) -> Grant {
    let envelope = enqueue(app, client, lookup(id, "missing")).await;
    let grant = envelope.grant.clone();
    app.receive_agent(envelope, |_| panic!()).unwrap();
    assert_eq!(
        client.receive().await.unwrap().reply,
        Reply::Error(failure(ErrorCode::NotFound))
    );
    grant
}

#[test]
fn pipelined_retries_and_a_lost_receipt_do_not_run_a_second_query_or_touch_a_draft() {
    run_local_test(async {
        let (facade, listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            app.apply_action(Action::SearchChanged("auth.user.delete".into()));
            app.state.form.set_value("username", "operator".into());
            app.state.set_focus(FocusArea::Args);
            let draft = app.state.form.clone();

            let denied = enqueue(&mut app, &mut client, query(&id, "blocked", Some("Other"))).await;
            app.receive_agent(denied, |_| panic!()).unwrap();
            assert_eq!(
                client.receive().await.unwrap().reply,
                Reply::Error(failure(ErrorCode::OutOfScope))
            );
            assert!(app.command_tasks.is_empty());

            for (call_id, cluster) in [(2, None), (3, Some("East"))] {
                client
                    .send(&Call {
                        call_id,
                        request: query(&id, "once", cluster),
                    })
                    .await
                    .unwrap();
            }
            let first = app.agent.inbox.recv().await.unwrap();
            let second = app.agent.inbox.recv().await.unwrap();
            let grant = first.grant.clone();
            let accepted = outcome(app.admit(first.grant, first.request).unwrap());
            drop(first.reply);
            assert_eq!(
                client.receive().await.unwrap().reply,
                Reply::Error(failure(ErrorCode::AdmissionUnknown))
            );
            app.agent.record_input();
            let replay = app.admit(second.grant, second.request).unwrap();
            second.reply.send(replay).unwrap();
            assert_eq!(outcome(client.receive().await.unwrap().reply), accepted);
            let find = enqueue(&mut app, &mut client, lookup(&id, "once")).await;
            app.receive_agent(find, |_| panic!()).unwrap();
            assert_eq!(outcome(client.receive().await.unwrap().reply), accepted);
            assert_eq!(
                app.admit(grant.clone(), query(&id, "once", Some("Other"))),
                Err(failure(ErrorCode::KeyConflict))
            );
            assert_eq!(
                app.admit(grant.clone(), query(&id, "other", Some("Other"))),
                Err(failure(ErrorCode::OutOfScope))
            );
            assert_eq!(
                app.admit(grant.clone(), query(&id, "other", None)).unwrap_err().code,
                ErrorCode::Busy
            );
            assert_eq!(app.command_tasks.len(), 1);
            let (mut server, _) = listener.accept().await.unwrap();
            server.read_u8().await.unwrap();
            assert_eq!(app.state.form, draft);
            assert_eq!(app.state.focus, FocusArea::Args);
            assert_eq!(app.state.search, "auth.user.delete");
            assert_eq!(app.state.selected_command().id, "auth.user.delete");
            assert_eq!(app.state.agent_result_details(), Some(("cluster.list", "East")));
            let old = app.state.execution.execution_id().unwrap();
            app.apply_action(Action::ExecuteRequested);
            assert!(matches!(app.state.execution, CommandExecutionState::Confirming { .. }));
            assert_eq!(
                app.admit(grant.clone(), query(&id, "other", None)).unwrap_err().code,
                ErrorCode::UserBusy
            );
            app.handle_key_event(KeyEvent::from(KeyCode::Esc));
            assert!(app.running_task.is_none());
            assert_eq!(
                app.admit(grant.clone(), query(&id, "other", None)).unwrap_err().code,
                ErrorCode::Busy
            );
            app.apply_action(Action::ProgressUpdated {
                execution_id: old,
                message: "late".into(),
                monitor_event: None,
            });
            app.apply_action(Action::CommandSucceeded {
                execution_id: old,
                command_id: "cluster.list".into(),
                result: CommandResultViewModel::error("late", "ignored"),
            });
            app.shutdown_commands().await;
            assert!(app.state.result().is_none());
            assert_ne!(app.state.progress_message.as_deref(), Some("late"));
            let done = outcome(app.admit(grant.clone(), cancel(&id, &accepted)).unwrap());
            assert_eq!(done.reason, Some(CancellationReason::PreemptedByUser));
            assert_eq!(done.status, ExecutionStatus::Cancelled);
            assert_eq!(outcome(app.admit(grant, lookup(&id, "once")).unwrap()), done);
            assert_eq!(app.state.form, draft);
        })
        .await;
    });
}

#[test]
fn operator_execution_preempts_and_agent_cancel_never_stops_the_replacement() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.apply_action(Action::SearchChanged("topic.list".into()));
            app.handle_key_event(KeyEvent::from(KeyCode::Tab));
            let busy = app.admit(grant.clone(), query(&id, "key", None)).unwrap_err();
            assert_eq!(busy.code, ErrorCode::UserBusy);
            assert!(busy.retry_after_ms.is_some_and(|ms| ms > 0 && ms <= 3000));
            app.agent.last_input = Some(Instant::now() - rocketmq_tui_protocol::limits::USER_INPUT_GRACE);
            app.state.advance_animation();
            let accepted = outcome(app.admit(grant.clone(), query(&id, "key", None)).unwrap());
            app.apply_action(Action::ExecuteRequested);
            assert!(
                matches!(&app.state.execution,CommandExecutionState::Running{command_id,..} if command_id=="topic.list")
            );
            assert!(!app.state.showing_agent_result());
            let operator_id = app.state.execution.execution_id().unwrap();
            let result = outcome(app.admit(grant.clone(), cancel(&id, &accepted)).unwrap());
            assert_eq!(result.reason, Some(CancellationReason::PreemptedByUser));
            assert!(app.is_current_running_execution(operator_id));
            assert_eq!(
                app.admit(grant, query(&id, "next", None)).unwrap_err().code,
                ErrorCode::Busy
            );
            app.shutdown_commands().await;
        })
        .await;
    });
}

#[test]
fn watch_uses_the_core_window_without_approval_and_cancels_the_scoped_client() {
    run_local_test(async {
        let (facade, listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.apply_action(Action::SearchChanged("watch.lag".into()));
            app.state.form.set_value("group", "operator".into());
            let draft = app.state.form.clone();
            let watch = |rounds| {
                Request::TuiExecute(Execute::WatchLag {
                    session_id: id.clone(),
                    request_key: "window".to_string().try_into().unwrap(),
                    params: rocketmq_tui_protocol::WatchLagParams::try_new("billing", "Orders", 10, rounds).unwrap(),
                    wait_ms: WaitMs::try_from(0).unwrap(),
                })
            };
            let start = Instant::now();
            let receipt = outcome(app.admit(grant.clone(), watch(12)).unwrap());
            assert_eq!(receipt.status, ExecutionStatus::Running);
            let running = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap();
            assert!(running.deadline >= start + std::time::Duration::from_secs(118));
            assert!(running.pending.is_none());
            assert_eq!(outcome(app.admit(grant.clone(), watch(12)).unwrap()), receipt);
            assert_eq!(
                app.admit(grant.clone(), watch(11)),
                Err(failure(ErrorCode::KeyConflict))
            );
            // The client can open a standby connection before the first read.
            // Cancel as soon as a connection exists, regardless of which carries the RPC.
            let (_peer, _) = listener.accept().await.unwrap();
            let stopped = outcome(app.admit(grant, cancel(&id, &receipt)).unwrap());
            assert_eq!(stopped.reason, Some(CancellationReason::CancelledByAgent));
            app.shutdown_commands().await;
            assert!(app.command_tasks.is_empty());
            assert_eq!(app.state.form, draft);
        })
        .await;
    });
}

#[test]
fn timeout_cancel_and_revocation_are_terminal_and_recheck_queued_grants() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            let accepted = outcome(app.admit(grant.clone(), query(&id, "cancel", None)).unwrap());
            let first = outcome(app.admit(grant.clone(), cancel(&id, &accepted)).unwrap());
            assert_eq!(first.reason, Some(CancellationReason::CancelledByAgent));
            assert_eq!(
                first,
                outcome(app.admit(grant.clone(), cancel(&id, &accepted)).unwrap())
            );
            app.shutdown_commands().await;
            let timed = outcome(app.admit(grant.clone(), query(&id, "timeout", None)).unwrap());
            let running = app.agent.connection.as_mut().unwrap().running.as_mut().unwrap();
            running.deadline = Instant::now();
            app.check_agent_lifetime();
            app.shutdown_commands().await;
            assert_eq!(
                outcome(app.admit(grant.clone(), cancel(&id, &timed)).unwrap()).status,
                ExecutionStatus::TimedOut
            );
            app.admit(grant.clone(), query(&id, "active", None)).unwrap();
            let queued = enqueue(&mut app, &mut client, query(&id, "stale", None)).await;
            app.state.agent.as_mut().unwrap().revoke();
            assert_eq!(
                app.admit(queued.grant, queued.request),
                Err(failure(ErrorCode::NotPaired))
            );
            assert!(app.agent.connection.is_none());
            assert!(app.running_task.is_none());
            assert!(matches!(app.state.execution, CommandExecutionState::Cancelled { .. }));
            app.shutdown_commands().await;
        })
        .await;
    });
}

#[test]
fn startup_failure_is_recoverable_by_key_without_restarting() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            let closed = test_client_runtime();
            assert!(closed.shutdown().await.is_healthy());
            app.admin_facade = app.admin_facade.with_client_runtime(closed);
            let failed = outcome(app.admit(grant.clone(), query(&id, "closed", None)).unwrap());
            assert_eq!(failed.status, ExecutionStatus::Failed);
            assert_eq!(failed.code, Some(ErrorCode::RpcFailed));
            assert_eq!(outcome(app.admit(grant, lookup(&id, "closed")).unwrap()), failed);
            assert!(app.command_tasks.is_empty());
        })
        .await;
    });
}

#[test]
#[ignore = "requires a local cluster and a verified local context in ROCKETMQ_TUI_TEST_CONTEXT_FILE"]
fn live_scoped_query_uses_the_verified_environment_and_preserves_the_operator_form() {
    let file = std::env::var_os("ROCKETMQ_TUI_TEST_CONTEXT_FILE").expect("set ROCKETMQ_TUI_TEST_CONTEXT_FILE");
    let startup =
        crate::startup::Startup::load(["--context".into(), "local".into(), "--context-file".into(), file].into_iter())
            .unwrap()
            .unwrap();
    run_local_test(async {
        let parent = test_client_runtime();
        let facade = startup.connect(parent).await.unwrap();
        paired(facade, async |mut app, mut client, id| {
            app.apply_action(Action::SearchChanged("topic.list".into()));
            let draft = app.state.form.clone();
            let request = enqueue(&mut app, &mut client, query(&id, "live", None)).await;
            let active = outcome(app.admit(request.grant, request.request).unwrap());
            request.reply.send(Reply::TuiExecute(active.clone())).unwrap();
            assert_eq!(outcome(client.receive().await.unwrap().reply), active);
            let completion = app.command_tasks.join_next().await.unwrap();
            app.complete_command_task(completion);
            let request = enqueue(&mut app, &mut client, lookup(&id, "live")).await;
            app.receive_agent(request, |_| panic!()).unwrap();
            let done = outcome(client.receive().await.unwrap().reply);
            assert_eq!(done.execution_id, active.execution_id);
            assert_eq!(done.status, ExecutionStatus::Succeeded);
            assert!(app.state.result().is_some());
            assert_eq!(app.state.form, draft);
            assert_eq!(app.state.search, "topic.list");
            assert!(app.command_tasks.is_empty());
        })
        .await;
    });
}
