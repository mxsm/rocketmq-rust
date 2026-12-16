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
use crate::admin_facade::test_client_runtime;
use crate::rocketmq_tui_app::command_lifecycle_tests::run_local_test;
use crate::state::{CommandExecutionState, Overlay};
use crate::ui::render;
use crossterm::event::{KeyCode, KeyEvent};
use ratatui::{backend::TestBackend, Terminal};

fn form() -> RocketmqTuiApp {
    let mut app = RocketmqTuiApp::new(test_client_runtime());
    app.apply_action(Action::SearchChanged("broker.config.update_apply".into()));
    app.state.form.set_value("cluster_name", "East".into());
    app.state.form.set_value("entries", "defaultTopicQueueNums=12".into());
    app
}

fn draw(app: &mut RocketmqTuiApp) -> String {
    let mut terminal = Terminal::new(TestBackend::new(132, 36)).unwrap();
    for _ in 0..10 {
        app.state.advance_animation();
    }
    terminal
        .draw(|frame| render(frame, &mut app.state, &mut app.view))
        .unwrap();
    terminal
        .backend()
        .buffer()
        .content
        .iter()
        .map(|cell| cell.symbol())
        .collect()
}

fn key(app: &mut RocketmqTuiApp, code: KeyCode) {
    app.handle_key_event(KeyEvent::from(code));
}

fn confirm(app: &mut RocketmqTuiApp) {
    for c in "confirm".chars() {
        key(app, KeyCode::Char(c));
    }
    key(app, KeyCode::Enter);
}

#[test]
fn only_the_visible_unchanged_preview_can_release_a_single_commit() {
    for edit in [false, true] {
        let mut app = form();
        let id = app.state.next_execution_id();
        let request = app.operator_request(id);
        app.apply_action(Action::ConfirmRequested {
            execution_id: id,
            command_id: request.command.id.into(),
            expected: "confirm".into(),
        });
        app.confirmation = Some(request);
        let (ready, preview) = oneshot::channel();
        app.state.change_preview = ChangePreview::Loading;
        app.review = Some(Review::Reading(preview));
        confirm(&mut app);
        assert!(app.state.confirm_input.is_empty());
        assert!(draw(&mut app).contains("Preflight in progress"));

        let (release, mut decision) = oneshot::channel();
        let permit = Permit {
            id,
            release,
            tracker: TopicUpdateTracker::default(),
        };
        let lines = vec!["Broker east-a".into(), "defaultTopicQueueNums  8 -> 12".into()];
        assert!(ready.send(Ok((lines, permit))).is_ok());
        app.refresh_review();
        confirm(&mut app);
        assert_eq!(decision.try_recv(), Err(oneshot::error::TryRecvError::Empty));
        let screen = draw(&mut app);
        assert!(screen.contains("defaultTopicQueueNums  8 -> 12"));
        assert_eq!(app.view.visible_change, Some(id));
        if edit {
            app.state.form.set_value("entries", "defaultTopicQueueNums=20".into());
        }
        key(&mut app, KeyCode::Enter);
        if edit {
            assert_eq!(decision.try_recv(), Err(oneshot::error::TryRecvError::Closed));
            assert!(app.state.change_preview.blocked() && app.running_task.is_none());
        } else {
            assert_eq!(decision.try_recv(), Ok(()));
            assert!(app.is_current_running_execution(id));
            assert!(app.confirmation.is_none() && app.review.is_none());
            key(&mut app, KeyCode::Esc);
            assert!(app.running_task.is_none());
        }
    }
}

#[test]
fn failed_review_stays_blocked_but_unsupported_keys_are_explicit() {
    let mut app = form();
    app.apply_action(Action::ExecuteRequested);
    assert!(draw(&mut app).contains("Execution blocked"));
    confirm(&mut app);
    assert_eq!(app.state.overlay(), Overlay::Confirm);
    assert!(app.running_task.is_none());
    key(&mut app, KeyCode::Esc);
    assert!(app.confirmation.is_none());
    app.state.form.set_value("entries", "legacySetting=false".into());
    app.apply_action(Action::ExecuteRequested);
    let screen = draw(&mut app);
    assert!(screen.contains("No before/after comparison"));
    assert!(screen.contains("Type confirm to execute"));
    key(&mut app, KeyCode::Esc);
    assert!(matches!(app.state.execution, CommandExecutionState::Cancelled { .. }));
}

#[test]
fn shutdown_dismisses_a_preflight_waiting_for_discovery() {
    run_local_test(async {
        let server = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut app = form();
        app.apply_action(Action::NamesrvChanged(server.local_addr().unwrap().to_string()));
        app.apply_action(Action::ExecuteRequested);
        let (_peer, _) = server.accept().await.unwrap();
        assert!(matches!(app.review, Some(Review::Reading(_))));
        assert!(app.running_task.is_none());
        app.shutdown_commands().await;
        assert!(app.command_tasks.is_empty() && app.review.is_none());
        assert!(app.admin_facade.client_runtime().shutdown().await.is_healthy());
    });
}
