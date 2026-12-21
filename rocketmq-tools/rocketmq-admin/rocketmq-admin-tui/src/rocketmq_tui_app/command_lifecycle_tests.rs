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

use rocketmq_protocol::protocol::EncodedFrame;
use rocketmq_protocol::protocol::RemotingCommand;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::net::TcpStream;

use super::*;
use crate::admin_facade::test_client_runtime;
use crate::commands::{execute_command_with_progress, CommandOutput};

mod topic_update;

pub(super) fn run_local_test(test: impl Future<Output = ()>) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    tokio::task::LocalSet::new().block_on(&runtime, async {
        tokio::time::timeout(Duration::from_secs(20), test)
            .await
            .expect("command and cleanup must finish within the test deadline");
    });
}

async fn read_request(peer: &mut TcpStream) -> RemotingCommand {
    let mut input = Default::default();
    loop {
        assert_ne!(peer.read_buf(&mut input).await.unwrap(), 0);
        if let Some(request) = RemotingCommand::decode_with_max_frame_bytes(&mut input, 64 * 1024).unwrap() {
            return request;
        }
    }
}

#[test]
fn acl_command_runtime_signs_only_configured_queries_and_sanitizes_denials() {
    use rocketmq_admin_core::core::security::AdminCredentials;
    use rocketmq_protocol::code::response_code::ResponseCode;

    run_local_test(async {
        for signed in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let parent = test_client_runtime();
            let credentials = signed
                .then(|| AdminCredentials::try_new("test-access", "test-secret", Some("test-token".into())).unwrap());
            let facade = TuiAdminFacade::new(parent.clone()).with_credentials(credentials);
            let mut app = RocketmqTuiApp::with_admin_facade(facade);
            app.apply_action(Action::NamesrvChanged(listener.local_addr().unwrap().to_string()));
            app.apply_action(Action::SearchChanged("topic.list".into()));
            assert_eq!(app.state.selected_command().id, "topic.list");
            app.apply_action(Action::ExecuteRequested);

            let (mut peer, _) = listener.accept().await.unwrap();
            let request = read_request(&mut peer).await;
            let field = |name: &str| request.ext_fields()?.get(name).map(|value| value.as_str());
            assert_eq!(field("Signature").is_some_and(|v| !v.is_empty()), signed);
            assert_eq!(field("AccessKey"), signed.then_some("test-access"));
            assert_eq!(field("SecurityToken"), signed.then_some("test-token"));
            assert!(field("SecretKey").is_none());

            let response = RemotingCommand::create_response_command_with_code(ResponseCode::NoPermission.to_i32())
                .set_opaque(request.opaque())
                .set_remark("backend-canary");
            peer.write_all(&EncodedFrame::from_command(response).unwrap().into_bytes())
                .await
                .unwrap();
            let completion = app.command_tasks.join_next().await.unwrap();
            app.complete_command_task(completion);
            if signed {
                assert_eq!(app.state.last_error.as_deref(), Some("Permission denied"));
            }
            app.shutdown_commands().await;
            assert!(parent.shutdown().await.is_healthy());
        }
    });
}

#[test]
fn topic_list_dispatch_preserves_fields_and_draws_the_same_response() {
    use rocketmq_protocol::code::request_code::RequestCode;

    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let (client, mut peer) = start_topic_query(&mut app, 1).await;
        let request = read_request(&mut peer).await;
        assert_eq!(
            RequestCode::from(request.code()),
            RequestCode::GetAllTopicListFromNameserver
        );
        let response = RemotingCommand::create_success_response_command()
            .set_opaque(request.opaque())
            .set_body(br#"{"topicList":["Orders"]}"#.to_vec());
        peer.write_all(&EncodedFrame::from_command(response).unwrap().into_bytes())
            .await
            .unwrap();

        let completion = app.command_tasks.join_next().await.unwrap().unwrap().unwrap();
        let Action::CommandSucceeded { result, .. } = completion else {
            panic!("expected the topic list");
        };
        assert_eq!(
            result,
            CommandResultViewModel::Text {
                title: "List Topics".into(),
                body: r#"TopicListResult {
    topics: [
        TopicListItem {
            topic: "Orders",
            cluster: None,
            consumer_group: None,
        },
    ],
}"#
                .into(),
            }
        );
        assert_runtime_closed(&client).await;
        app.shutdown_commands().await;
        assert!(parent.shutdown().await.is_healthy());
    });
}

async fn start_topic_query(app: &mut RocketmqTuiApp, execution_id: u64) -> (Arc<ClientRuntime>, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let namesrv_addr = listener.local_addr().unwrap().to_string();
    app.apply_action(Action::NamesrvChanged(namesrv_addr.clone()));
    app.apply_action(Action::SearchChanged("topic.list".into()));
    let command = app.state.selected_command().clone();
    assert_eq!(command.id, "topic.list");
    let form = app.state.form.clone();
    let facade = app.admin_facade.for_execution(execution_id).unwrap();
    assert_eq!(facade.namesrv_addr(), Some(namesrv_addr.as_str()));
    let client = facade.client_runtime();
    app.apply_action(Action::CommandStarted {
        execution_id,
        command_id: command.id.into(),
    });
    app.spawn_command_task(execution_id, command.id.into(), client.clone(), async move {
        let output = execute_command_with_progress(&facade, &command, &form, None, |_| {}).await?;
        let CommandOutput::TopicList(list) = &output else {
            panic!("topic list was formatted during dispatch");
        };
        assert_eq!(list.topics.len(), 1);
        assert_eq!(list.topics[0].topic.as_str(), "Orders");
        Ok(CommandResultViewModel::from_output(command.title, output))
    });
    let (peer, _) = listener.accept().await.unwrap();
    (client, peer)
}

async fn start_blocked_query(app: &mut RocketmqTuiApp, execution_id: u64) -> (Arc<ClientRuntime>, TcpStream) {
    let (client_runtime, mut peer) = start_topic_query(app, execution_id).await;
    // The request has reached a real connection. Keeping the peer silent leaves
    // the command suspended inside its RPC rather than before session startup.
    peer.read_u8().await.unwrap();
    assert_eq!(client_runtime.pool().instance_count(), 1);
    (client_runtime, peer)
}

async fn assert_runtime_closed(client_runtime: &ClientRuntime) {
    assert!(client_runtime.is_shutdown());
    assert_eq!(client_runtime.pool().instance_count(), 0);
    assert_eq!(client_runtime.service_context().task_group().task_count(), 0);
    let report = client_runtime.shutdown().await;
    assert!(report.is_healthy(), "{}", report.to_json());
}

async fn start_blocked_monitoring(app: &mut RocketmqTuiApp, execution_id: u64) -> (Arc<ClientRuntime>, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    app.apply_action(Action::NamesrvChanged(listener.local_addr().unwrap().to_string()));
    app.apply_action(Action::SearchChanged(monitoring::COMMAND.into()));
    let command = app.state.selected_command().clone();
    assert_eq!(command.id, monitoring::COMMAND);
    let mut form = app.state.form.clone();
    // Publish BeginRound immediately, before the first topic-list RPC blocks.
    form.set_value("max_events", "1".into());
    let facade = app.admin_facade.for_execution(execution_id).unwrap();
    let client = facade.client_runtime();
    app.apply_action(Action::CommandStarted {
        execution_id,
        command_id: command.id.into(),
    });
    let updates = app.monitoring_channel(execution_id);
    let actions = app.action_tx.clone();
    let diagnostics = app.action_queue_diagnostics.clone();
    app.spawn_command_task(execution_id, command.id.into(), client.clone(), async move {
        execute_command_with_progress(&facade, &command, &form, Some(updates), |progress| {
            try_send_progress(&actions, &diagnostics, execution_id, progress);
        })
        .await
        .map(|output| CommandResultViewModel::from_output(command.title, output))
    });
    let (mut peer, _) = listener.accept().await.unwrap();
    peer.read_u8().await.unwrap();
    app.refresh_monitoring();
    assert_eq!(
        app.state.monitoring.as_ref().unwrap().status(),
        "0/1 rounds confirmed · event limit reached"
    );
    assert_eq!(client.pool().instance_count(), 1);
    (client, peer)
}

#[test]
fn monitoring_restart_ignores_queued_progress_and_waits_for_the_new_client_on_quit() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let (old, _old_peer) = start_blocked_monitoring(&mut app, 1).await;
        let snapshot = Arc::downgrade(app.state.monitoring.as_ref().unwrap());
        for _ in 1..ACTION_QUEUE_CAPACITY {
            try_send_progress(
                &app.action_tx,
                &app.action_queue_diagnostics,
                1,
                CommandProgress::Text("stale".into()),
            );
        }
        assert_eq!(app.action_queue_snapshot().queued, ACTION_QUEUE_CAPACITY);
        app.apply_action(Action::CancelExecution {
            execution_id: 1,
            command_id: monitoring::COMMAND.into(),
        });
        assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
        let (next, _next_peer) = start_blocked_monitoring(&mut app, 2).await;
        assert_eq!(app.action_queue_snapshot().coalesced, 1);
        let completion = app.command_tasks.join_next().await.unwrap();
        assert!(matches!(completion, Ok(None)));
        app.complete_command_task(completion);
        assert_runtime_closed(&old).await;
        assert!(snapshot.upgrade().is_none());
        while let Ok(queued) = app.action_rx.try_recv() {
            app.action_queue_diagnostics.dequeue(queued.id);
            app.apply_action(queued.action);
        }
        assert!(app.is_current_running_execution(2));
        assert_eq!(
            app.state.progress_message.as_deref(),
            Some("monitor event 1: begin round 1")
        );
        assert_eq!(next.pool().instance_count(), 1);

        // Hold the new command's client cleanup open until the UI is waiting
        // for it. An early return would leave the task and its client alive.
        let group = next.service_context().task_group();
        let cancelled = group.cancellation_token();
        let (stopping_tx, stopping_rx) = oneshot::channel();
        let (release_tx, release_rx) = oneshot::channel();
        group
            .spawn("monitor-cleanup", TaskKind::Worker, async move {
                cancelled.cancelled().await;
                stopping_tx.send(()).unwrap();
                release_rx.await.unwrap();
            })
            .unwrap();
        app.quit();
        let mut shutdown = Box::pin(app.shutdown_commands());
        tokio::select! {
            biased;
            _ = &mut shutdown => panic!("quit returned before the monitoring client drained"),
            stopping = stopping_rx => stopping.unwrap(),
        }
        release_tx.send(()).unwrap();
        shutdown.await;
        assert!(app.should_quit() && app.running_task.is_none() && app.command_tasks.is_empty());
        assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
        assert_runtime_closed(&next).await;
        assert!(!parent.is_shutdown());
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn commands_are_polled_by_runtime_workers_instead_of_the_interface_thread() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let interface_thread = std::thread::current().id();
        let (polled_tx, polled_rx) = oneshot::channel();
        let facade = app.admin_facade.for_execution(1).unwrap();
        let client_runtime = facade.client_runtime();
        app.apply_action(Action::CommandStarted {
            execution_id: 1,
            command_id: "test".to_string(),
        });
        app.spawn_command_task(1, "test".to_string(), client_runtime.clone(), async move {
            let thread = std::thread::current();
            let _ = polled_tx.send((thread.id(), thread.name().map(str::to_owned)));
            Ok(CommandResultViewModel::operation_success("Done", Vec::new()))
        });

        // The interface thread's stack is the platform's choice and too small for the
        // admin call graph of an unoptimized build; a runtime worker's is configured.
        let (command_thread, command_thread_name) = polled_rx.await.unwrap();
        assert_ne!(command_thread, interface_thread);
        assert_eq!(command_thread_name.as_deref(), Some("rocketmq-admin-tui-test"));

        let completion = app.command_tasks.join_next().await.unwrap();
        app.complete_command_task(completion);
        assert!(matches!(app.state.execution, CommandExecutionState::Succeeded { .. }));
        assert!(app.running_task.is_none());
        assert_runtime_closed(&client_runtime).await;
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn cancelling_query_releases_its_pool_without_stopping_the_next_command() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let (cancelled_runtime, _cancelled_peer) = start_blocked_query(&mut app, 1).await;
        app.apply_action(Action::CancelExecution {
            execution_id: 1,
            command_id: "topic.list".to_string(),
        });

        // A new command may start while the previous command's cleanup is still
        // queued. It must keep an independent pool and cancellation scope.
        let (next_runtime, _next_peer) = start_blocked_query(&mut app, 2).await;
        let completion = app.command_tasks.join_next().await.unwrap();
        app.complete_command_task(completion);
        assert_runtime_closed(&cancelled_runtime).await;
        assert!(!next_runtime.is_shutdown());
        assert_eq!(next_runtime.pool().instance_count(), 1);
        assert!(matches!(
            app.state.execution,
            CommandExecutionState::Running { execution_id: 2, .. }
        ));

        app.apply_action(Action::CancelExecution {
            execution_id: 2,
            command_id: "topic.list".to_string(),
        });
        app.shutdown_commands().await;
        assert_runtime_closed(&next_runtime).await;
        assert!(app.command_tasks.is_empty());
        assert!(!parent.is_shutdown());
        assert_eq!(parent.pool().instance_count(), 0);
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn quitting_awaits_cancelled_command_cleanup_even_with_a_full_action_queue() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let (client_runtime, _peer) = start_blocked_query(&mut app, 1).await;
        for _ in 0..ACTION_QUEUE_CAPACITY {
            try_send_progress(
                &app.action_tx,
                &app.action_queue_diagnostics,
                1,
                CommandProgress::Text("waiting".to_string()),
            );
        }
        assert_eq!(app.action_queue_snapshot().queued, ACTION_QUEUE_CAPACITY);

        app.quit();
        app.shutdown_commands().await;
        assert!(app.should_quit());
        assert!(app.running_task.is_none());
        assert!(app.command_tasks.is_empty());
        assert_runtime_closed(&client_runtime).await;
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn full_action_queue_still_delivers_the_latest_monitoring_snapshot_and_exactly_one_completion() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let client = app.admin_facade.for_execution(7).unwrap().client_runtime();
        app.apply_action(Action::CommandStarted {
            execution_id: 7,
            command_id: monitoring::COMMAND.into(),
        });
        let sender = app.monitoring_channel(7);
        let actions = app.action_tx.clone();
        let diagnostics = app.action_queue_diagnostics.clone();
        let options = crate::test_support::monitoring_options();
        let sample = crate::test_support::monitoring();
        let (live_tx, live_rx) = oneshot::channel();
        let (resume_tx, resume_rx) = oneshot::channel();
        app.spawn_command_task(7, monitoring::COMMAND.into(), client.clone(), async move {
            let mut history = monitoring::History::new(options);
            let first = crate::progress::MonitoringProgress::from(&sample.events[0]);
            for _ in 0..ACTION_QUEUE_CAPACITY {
                try_send_progress(
                    &actions,
                    &diagnostics,
                    7,
                    CommandProgress::Monitoring {
                        sequence: 1,
                        event: first,
                    },
                );
            }
            for (index, event) in sample.events.iter().enumerate() {
                let sequence = index + 1;
                let event = crate::progress::MonitoringProgress::from(event);
                history.observe(&sender, sequence, event);
                try_send_progress(
                    &actions,
                    &diagnostics,
                    7,
                    CommandProgress::Monitoring { sequence, event },
                );
            }
            live_tx.send(()).unwrap();
            resume_rx.await.unwrap();
            Ok(CommandResultViewModel::consumer_monitoring("Monitor", &sample, options))
        });
        live_rx.await.unwrap();
        assert_eq!(app.action_queue_snapshot().coalesced, 6);
        app.refresh_monitoring();
        assert_eq!(app.state.monitoring.as_ref().unwrap().status(), "2/2 rounds confirmed");
        let live = Arc::downgrade(app.state.monitoring.as_ref().unwrap());
        resume_tx.send(()).unwrap();
        let completion = app.command_tasks.join_next().await.unwrap();
        app.complete_command_task(completion);
        assert!(live.upgrade().is_none());
        assert!(app.command_tasks.is_empty());
        assert!(app.running_task.is_none());
        assert_eq!(app.action_queue_snapshot().queued, ACTION_QUEUE_CAPACITY);
        while let Ok(queued) = app.action_rx.try_recv() {
            app.action_queue_diagnostics.dequeue(queued.id);
            app.apply_action(queued.action);
        }
        assert_eq!(app.state.monitoring.as_ref().unwrap().status(), "2/2 rounds completed");
        assert_eq!(app.state.result().unwrap().row_count(), 6);
        assert_runtime_closed(&client).await;
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn a_late_monitoring_success_cannot_replace_a_retry_or_its_failure() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let mut previous = None;
        for execution_id in 1..=2 {
            let client = app.admin_facade.for_execution(execution_id).unwrap().client_runtime();
            app.apply_action(Action::CommandStarted {
                execution_id,
                command_id: monitoring::COMMAND.into(),
            });
            let updates = app.monitoring_channel(execution_id);
            app.spawn_command_task(execution_id, monitoring::COMMAND.into(), client.clone(), async move {
                let sample = crate::test_support::monitoring();
                let options = crate::test_support::monitoring_options();
                let mut history = monitoring::History::new(options);
                for (index, event) in sample.events.iter().enumerate() {
                    history.observe(&updates, index + 1, event.into());
                }
                if execution_id == 1 {
                    Ok(CommandResultViewModel::consumer_monitoring("Monitor", &sample, options))
                } else {
                    Err(crate::errors::argument_invalid("private-monitoring-marker"))
                }
            });
            // The worker has finished, but the UI has not applied its completion.
            let completion = app.command_tasks.join_next().await.unwrap();
            assert_runtime_closed(&client).await;
            app.refresh_monitoring();
            let live = Arc::downgrade(app.state.monitoring.as_ref().unwrap());
            if let Some(late) = previous.take() {
                app.complete_command_task(late);
                assert!(app.is_current_running_execution(execution_id));
                assert!(app.state.result().is_none());
                assert!(live.upgrade().is_some());
                app.complete_command_task(completion);
            } else {
                assert!(matches!(completion, Ok(Some(Action::CommandSucceeded { .. }))));
                previous = Some(completion);
                app.apply_action(Action::CancelExecution {
                    execution_id,
                    command_id: monitoring::COMMAND.into(),
                });
            }
            assert!(live.upgrade().is_none());
        }
        assert!(matches!(
            app.state.execution,
            CommandExecutionState::Failed { execution_id: 2, .. }
        ));
        let error = app.state.last_error.as_ref().unwrap();
        assert_eq!(error, &crate::errors::argument_invalid("").to_string());
        assert!(!error.contains("private-monitoring-marker"));
        assert_eq!(app.state.result().unwrap().tone(), ResultTone::Failure);
        assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
        assert!(app.running_task.is_none() && app.command_tasks.is_empty());
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn opening_a_confirmation_stops_a_regular_query_even_if_the_operator_backs_out() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let id = app.state.next_execution_id();
        let (client, _peer) = start_blocked_query(&mut app, id).await;
        app.apply_action(Action::SearchChanged("auth.user.delete".into()));
        app.state.form.set_value("username", "original".into());
        app.apply_action(Action::ExecuteRequested);
        assert!(matches!(app.state.execution, CommandExecutionState::Confirming { .. }));
        assert!(app.running_task.is_none());
        let pending = app.confirmation.as_ref().unwrap();
        assert_eq!(pending.command.id, "auth.user.delete");
        app.state.form.set_value("username", "changed".into());
        assert_eq!(pending.form.raw_value("username"), Some("original"));
        app.handle_key_event(crossterm::event::KeyEvent::from(crossterm::event::KeyCode::Esc));
        assert!(app.confirmation.is_none());
        let completion = app.command_tasks.join_next().await.unwrap();
        app.complete_command_task(completion);
        assert_runtime_closed(&client).await;
        assert!(matches!(app.state.execution, CommandExecutionState::Cancelled { .. }));
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn a_closed_parent_rejects_execution_without_spawning_tasks() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        assert!(parent.shutdown().await.is_healthy());

        let error = app.admin_facade.for_execution(1).unwrap_err();
        assert_eq!(error.descriptor(), &rocketmq_error::RUNTIME_CONTEXT_UNAVAILABLE);
        app.apply_action(Action::SearchChanged("topic.list".into()));
        app.start_execution(app.operator_request(1));
        assert!(matches!(app.state.execution, CommandExecutionState::Failed { .. }));
        assert_eq!(app.state.last_error.as_deref(), Some(error.to_string().as_str()));
        assert!(app.running_task.is_none());
        assert!(app.command_tasks.is_empty());
    });
}

#[test]
fn command_completion_error_and_panic_all_release_owned_clients() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        app.apply_action(Action::NamesrvChanged(listener.local_addr().unwrap().to_string()));

        for execution_id in 1..=3 {
            let facade = app.admin_facade.for_execution(execution_id).unwrap();
            let client_runtime = facade.client_runtime();
            let observed_runtime = client_runtime.clone();
            app.apply_action(Action::CommandStarted {
                execution_id,
                command_id: "test".to_string(),
            });
            app.spawn_command_task(execution_id, "test".to_string(), client_runtime.clone(), async move {
                let _session = facade.admin_builder().build_and_start().await.unwrap();
                assert_eq!(observed_runtime.pool().instance_count(), 1);
                match execution_id {
                    1 => Ok(CommandResultViewModel::operation_success("Done", Vec::new())),
                    2 => Err(crate::errors::argument_invalid("test operation failed")),
                    _ => panic!("test command panic"),
                }
            });

            let completion = app.command_tasks.join_next().await.unwrap();
            app.complete_command_task(completion);
            assert_runtime_closed(&client_runtime).await;
            assert!(app.running_task.is_none());
            if execution_id == 1 {
                assert!(matches!(app.state.execution, CommandExecutionState::Succeeded { .. }));
            } else {
                assert!(matches!(app.state.execution, CommandExecutionState::Failed { .. }));
            }
        }
        assert!(parent.shutdown().await.is_healthy());
    });
}
