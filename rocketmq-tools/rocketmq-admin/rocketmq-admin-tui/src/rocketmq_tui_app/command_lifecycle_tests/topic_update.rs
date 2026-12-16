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

use crossterm::event::{KeyCode, KeyEvent};
use ratatui::{backend::TestBackend, Terminal};
use rocketmq_admin_core::client_adapter::services::topic::{TopicBrokerResult, TopicUpdateOutcome, TopicUpdateStep};
use rocketmq_protocol::code::request_code::RequestCode;
use serde_json::json;

use super::*;

fn key(app: &mut RocketmqTuiApp, code: KeyCode) {
    app.handle_key_event(KeyEvent::from(code));
}

fn prepare(app: &mut RocketmqTuiApp, namesrv: &TcpListener, target: &str, kind: &str) {
    app.apply_action(Action::NamesrvChanged(namesrv.local_addr().unwrap().to_string()));
    app.apply_action(Action::SearchChanged("topic.update".into()));
    assert_eq!(app.state.selected_command().id, "topic.update");
    for (field, value) in [
        ("topic", "Orders"),
        ("target_type", kind),
        ("target", target),
        ("read_queue_nums", "19"),
        ("write_queue_nums", "23"),
    ] {
        app.state.form.set_value(field, value.into());
    }
    app.apply_action(Action::ExecuteRequested);
    assert!(matches!(&app.state.execution, CommandExecutionState::Confirming {expected, ..} if expected == "confirm"));
    assert!(app.running_task.is_none());
}

fn confirm(app: &mut RocketmqTuiApp) {
    for ch in "confirm".chars() {
        key(app, KeyCode::Char(ch));
    }
    key(app, KeyCode::Enter);
    assert!(matches!(app.state.execution, CommandExecutionState::Running { .. }));
}

async fn receive_request(listener: &TcpListener) -> (TcpStream, RemotingCommand) {
    // A discovery channel can be idle or closed while another channel
    // carries the command. Wait for bytes before choosing the connection.
    async fn active_socket(listener: &TcpListener) -> TcpStream {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            if socket.peek(&mut [0]).await.unwrap() != 0 {
                return socket;
            }
        }
    }
    let mut socket = tokio::select! {
        socket = active_socket(listener) => socket,
        socket = active_socket(listener) => socket,
    };
    let request = read_request(&mut socket).await;
    (socket, request)
}

async fn receive_write(listener: &TcpListener) -> (TcpStream, RemotingCommand) {
    let (socket, request) = receive_request(listener).await;
    assert_eq!(RequestCode::from(request.code()), RequestCode::UpdateAndCreateTopic);
    for (field, value) in [("topic", "Orders"), ("readQueueNums", "19"), ("writeQueueNums", "23")] {
        assert_eq!(request.ext_field(field).unwrap(), value);
    }
    (socket, request)
}

async fn acknowledge(socket: &mut TcpStream, request: &RemotingCommand) {
    let response = RemotingCommand::create_success_response_command().set_opaque(request.opaque());
    socket
        .write_all(&EncodedFrame::from_command(response).unwrap().into_bytes())
        .await
        .unwrap();
}

#[test]
fn topic_update_escape_preserves_acknowledged_and_in_flight_rows() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let first = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let second = TcpListener::bind("127.0.0.1:0").await.unwrap();
        prepare(&mut app, &ns, "East", "cluster");
        key(&mut app, KeyCode::Enter);
        assert!(app.running_task.is_none());
        key(&mut app, KeyCode::Esc);
        assert!(app.command_tasks.is_empty());
        assert!(app.state.result().is_none());

        prepare(&mut app, &ns, "East", "cluster");
        app.state
            .form
            .set_value("topic", "EditedAfterConfirmationOpened".into());
        confirm(&mut app);
        let (mut discovery, request) = receive_request(&ns).await;
        assert_eq!(RequestCode::from(request.code()), RequestCode::GetBrokerClusterInfo);
        let broker = |name: &str, address: &TcpListener| {
            json!({
                "brokerName":name, "cluster":"East","enableActingMaster":false,
                "brokerAddrs":{"0":address.local_addr().unwrap().to_string()}
            })
        };
        let body = json!({
            "brokerAddrTable":{"a":broker("a",&first),"b":broker("b",&second)},
            "clusterAddrTable":{"East":["b","a"]}
        });
        let reply = RemotingCommand::create_success_response_command()
            .set_opaque(request.opaque())
            .set_body(serde_json::to_vec(&body).unwrap());
        discovery
            .write_all(&EncodedFrame::from_command(reply).unwrap().into_bytes())
            .await
            .unwrap();
        let (mut socket, request) = receive_write(&first).await;
        acknowledge(&mut socket, &request).await;
        let (_pending, _) = receive_write(&second).await;
        key(&mut app, KeyCode::Esc);
        assert!(matches!(app.state.execution, CommandExecutionState::Cancelled { .. }));
        assert!(app.running_task.is_none());
        app.shutdown_commands().await;
        let result = app.state.result().unwrap();
        assert_eq!(result.title(), "Topic update · unknown · Orders");
        let grid = result.grid().unwrap();
        assert_eq!(grid.row_count(), 2);
        assert_eq!((grid.cell(0, 0), grid.cell(0, 1)), ("a", "applied"));
        assert_eq!((grid.cell(1, 0), grid.cell(1, 1)), ("b", "unknown"));
        assert!(render(&mut app, 160, 48).contains("unknown topic.update"));
        assert!(app.admin_facade.topic_update.is_none());
        assert!(parent.shutdown().await.is_healthy());
    });
}

#[test]
fn topic_update_cleanup_failure_preserves_the_last_acknowledgement() {
    run_local_test(async {
        let parent = test_client_runtime();
        let mut app = RocketmqTuiApp::new(parent.clone());
        let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = broker.local_addr().unwrap().to_string();
        let ns = TcpListener::bind("127.0.0.1:0").await.unwrap();
        prepare(&mut app, &ns, &address, "broker");
        confirm(&mut app);
        let (mut socket, request) = receive_write(&broker).await;
        acknowledge(&mut socket, &request).await;
        // Inject only the local shutdown fault, after the real acknowledgement.
        let completion = app.command_tasks.join_next().await.unwrap().unwrap().unwrap();
        let Action::CommandSucceeded {
            execution_id,
            command_id,
            result,
        } = completion
        else {
            panic!("expected the acknowledged write")
        };
        assert_eq!(result.topic_update_status(), Some(TopicUpdateStatus::Succeeded));
        app.apply_action(Action::CommandFailed {
            execution_id,
            command_id,
            error: CommandFailure::Cleanup("hidden transport detail".into()),
        });
        assert!(matches!(app.state.execution, CommandExecutionState::Failed { .. }));
        let grid = app.state.result().unwrap().grid().unwrap();
        assert_eq!((grid.cell(0, 0), grid.cell(0, 1)), (address.as_str(), "applied"));
        assert_eq!(grid.cell(1, 2), "Client cleanup failed");
        assert_eq!(app.state.last_error.as_deref(), Some("Client cleanup failed"));
        app.shutdown_commands().await;
        assert!(parent.shutdown().await.is_healthy());
    });
}

fn show(app: &mut RocketmqTuiApp, outcomes: &[TopicUpdateOutcome], order: Option<TopicUpdateOutcome>) {
    let execution_id = app.state.next_execution_id();
    app.apply_action(Action::CommandStarted {
        execution_id,
        command_id: "topic.update".into(),
    });
    let step = |outcome| TopicUpdateStep {
        outcome,
        detail: "Evidence",
    };
    let report = TopicUpdateReport {
        topic: "Orders".into(),
        brokers: outcomes
            .iter()
            .enumerate()
            .map(|(index, &outcome)| TopicBrokerResult {
                broker: format!("broker-{index}"),
                result: step(outcome),
            })
            .collect(),
        order: order.map(step),
    };
    app.apply_action(Action::CommandSucceeded {
        execution_id,
        command_id: "topic.update".into(),
        result: CommandResultViewModel::topic_update(report, None),
    });
}

fn render(app: &mut RocketmqTuiApp, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    app.state.advance_animation();
    terminal
        .draw(|frame| crate::ui::render(frame, &mut app.state, &mut app.view))
        .unwrap();
    crate::test_support::screen(terminal.backend().buffer())
}

#[test]
fn topic_update_only_marks_fully_satisfied_reports_as_successful() {
    use TopicUpdateOutcome::{Applied, Conflict, Failed, Unchanged, Unknown};

    let mut app = RocketmqTuiApp::new(test_client_runtime());
    for (outcomes, order, status) in [
        ([Applied, Unchanged, Applied], None, "succeeded"),
        ([Applied, Failed, Applied], None, "partial"),
        ([Applied, Unknown, Applied], None, "unknown"),
        ([Failed, Unchanged, Failed], None, "failed"),
        ([Conflict; 3], None, "failed · conflict"),
        ([Applied; 3], Some(Failed), "partial"),
        ([Applied; 3], Some(Unknown), "unknown"),
    ] {
        show(&mut app, &outcomes, order);
        let result = app.state.result().unwrap();
        let success = status == "succeeded";
        assert_eq!(
            matches!(app.state.execution, CommandExecutionState::Succeeded { .. }),
            success
        );
        assert_eq!(result.tone() == ResultTone::Normal, success);
        let grid = result.grid().unwrap();
        assert_eq!(grid.headers(), ["Target", "Status", "Detail"]);
        for (i, outcome) in outcomes.iter().enumerate() {
            assert_eq!(grid.cell(i, 1), outcome.as_str());
        }
        assert_eq!(grid.row_count(), 3 + usize::from(order.is_some()));
        if let Some(order) = order {
            assert_eq!((grid.cell(3, 0), grid.cell(3, 1)), ("NameServer order", order.as_str()));
        }
        let screen = render(&mut app, 160, 48);
        assert!(
            screen.contains(&format!("Topic update · {status} · Orders")),
            "{screen}"
        );
        assert_eq!(screen.contains("succeeded topic.update"), success);
        assert_eq!(
            screen.contains("Check current state first. Do not retry."),
            status == "unknown"
        );
    }
}

#[test]
fn topic_update_scrolls_to_separate_order_step_without_losing_unknown_warning() {
    use TopicUpdateOutcome::{Applied, Failed, Unknown};

    let mut app = RocketmqTuiApp::new(test_client_runtime());
    // Assert the settled viewport, independent of the row reveal animation.
    if app.state.motion().enabled() {
        app.state.toggle_motion();
    }
    let mut brokers = [Applied; 32];
    brokers[1] = Unknown;
    show(&mut app, &brokers, Some(Failed));
    app.state.set_focus(FocusArea::Result);
    let first = render(&mut app, 80, 24);
    assert!(first.contains("broker-1"));
    key(&mut app, KeyCode::End);
    let last = render(&mut app, 80, 24);
    assert!(last.contains("NameServer order"), "{last}");
    assert!(last.contains("Check current state first. Do not retry."), "{last}");
    assert_eq!(app.state.result().unwrap().cursor(), 32);
    key(&mut app, KeyCode::Enter);
    assert_eq!(app.state.detail().unwrap().fields[1].1, "failed");
}
