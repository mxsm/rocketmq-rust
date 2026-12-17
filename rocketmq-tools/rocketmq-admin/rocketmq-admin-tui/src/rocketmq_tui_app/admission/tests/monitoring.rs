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

use super::rendering::paint;
use super::*;
use crate::monitoring::{History, MonitorOptions, COMMAND};
use crossterm::event::{Event, KeyEventKind, KeyModifiers};
use rocketmq_tui_protocol::limits::MONITORING_TIMEOUT;
use rocketmq_tui_protocol::{MonitoringParams, QuerySummary, View};
use std::time::Duration;

pub(super) fn scan(id: &SessionId, key: &str) -> Request {
    Request::TuiExecute(Execute::ConsumerStartMonitoring {
        session_id: id.clone(),
        request_key: key.to_owned().try_into().unwrap(),
        params: MonitoringParams::default(),
        wait_ms: Default::default(),
    })
}

fn press(app: &mut RocketmqTuiApp, code: KeyCode) {
    app.handle_key_event(KeyEvent::new(code, KeyModifiers::NONE));
}

fn idle_for_review(app: &mut RocketmqTuiApp) {
    let ago = Instant::now() - Duration::from_secs(4);
    app.agent.last_input = Some(ago);
    if let Some((_, since)) = &mut app.agent.reviewed {
        *since = ago;
    }
}

fn approve(app: &mut RocketmqTuiApp) {
    press(app, KeyCode::F(6));
    let review = paint(app, 80, 24);
    assert!(review.contains("Scan all consumer groups"), "{review}");
    assert!(review.contains("3 rounds · 5000 ms") && review.contains("128 events"));
    app.finish_agent_frame(Ok(())).unwrap();
    idle_for_review(app);
    press(app, KeyCode::F(7));
}

#[test]
fn pending_scan_does_not_take_focus_or_start_on_typing_repeat_or_incomplete_review() {
    run_local_test(async {
        let (facade, listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.state.set_focus(FocusArea::Search);
            let request = || scan(&id, "review");
            let pending = outcome(app.admit(grant.clone(), request()).unwrap());
            assert_eq!(pending.status, ExecutionStatus::AwaitingApproval);
            assert_eq!(pending.result_seq, 0);
            assert_eq!(app.state.focus, FocusArea::Search);
            assert!(paint(&mut app, 80, 24).contains("Scan pending"));
            let other = scan(&id, "other");
            assert_eq!(app.admit(grant.clone(), other).unwrap_err().code, ErrorCode::Busy);
            assert_eq!(
                app.admit(grant.clone(), query(&id, "review", None)),
                Err(failure(ErrorCode::KeyConflict))
            );
            press(&mut app, KeyCode::F(7));
            for c in "approve".chars() {
                press(&mut app, KeyCode::Char(c));
            }
            assert_eq!(app.state.search, "approve");
            press(&mut app, KeyCode::F(6));
            for (width, ok) in [(30, true), (80, false)] {
                paint(&mut app, width, 24);
                let written = if ok {
                    Ok(())
                } else {
                    Err(std::io::Error::other("flush"))
                };
                assert_eq!(app.finish_agent_frame(written).is_ok(), ok);
                idle_for_review(&mut app);
                press(&mut app, KeyCode::F(7));
                assert!(app.agent.reviewed.is_none());
                press(&mut app, KeyCode::F(6));
            }
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            press(&mut app, KeyCode::F(7));
            assert!(paint(&mut app, 80, 24).contains("Approval paused"));
            app.finish_agent_frame(Ok(())).unwrap();
            idle_for_review(&mut app);
            press(&mut app, KeyCode::F(7));
            assert_eq!(outcome(app.admit(grant.clone(), request()).unwrap()), pending);
            press(&mut app, KeyCode::F(6));
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            idle_for_review(&mut app);
            app.handle_event(&Event::Key(KeyEvent::new_with_kind(
                KeyCode::F(7),
                KeyModifiers::NONE,
                KeyEventKind::Repeat,
            )));
            for code in [KeyCode::F(7), KeyCode::Enter, KeyCode::Char('y'), KeyCode::F(7)] {
                press(&mut app, code);
            }
            press(&mut app, KeyCode::F(6));
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            idle_for_review(&mut app);
            app.handle_event(&Event::Resize(27, 10));
            press(&mut app, KeyCode::F(7));
            assert_eq!(outcome(app.admit(grant.clone(), request()).unwrap()), pending);
            press(&mut app, KeyCode::F(9));
            let rejected = outcome(app.admit(grant.clone(), request()).unwrap());
            assert_eq!(rejected.status, ExecutionStatus::Rejected);
            assert_eq!(
                outcome(app.admit(grant.clone(), cancel(&id, &pending)).unwrap()),
                rejected
            );
            assert_eq!(app.state.search, "approve");
            idle_for_review(&mut app);
            let expired = outcome(app.admit(grant.clone(), scan(&id, "expire")).unwrap());
            press(&mut app, KeyCode::F(6));
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            idle_for_review(&mut app);
            let task = app.agent.connection.as_mut().unwrap().running.as_mut().unwrap();
            assert!(task.deadline.duration_since(Instant::now()) > Duration::from_secs(290));
            task.deadline = Instant::now();
            press(&mut app, KeyCode::F(7));
            assert_eq!(
                outcome(app.admit(grant.clone(), cancel(&id, &expired)).unwrap()).status,
                ExecutionStatus::Expired
            );
            idle_for_review(&mut app);
            let pending = outcome(app.admit(grant.clone(), scan(&id, "cancel")).unwrap());
            let cancelled = outcome(app.admit(grant.clone(), cancel(&id, &pending)).unwrap());
            assert_eq!(cancelled.reason, Some(CancellationReason::CancelledByAgent));
            app.admit(grant.clone(), scan(&id, "takeover")).unwrap();
            app.apply_action(Action::ConfirmRequested {
                execution_id: 999,
                command_id: "auth.user.delete".into(),
                expected: "delete".into(),
            });
            let cancelled = outcome(app.admit(grant, lookup(&id, "takeover")).unwrap());
            assert_eq!(cancelled.reason, Some(CancellationReason::PreemptedByUser));
            assert!(app.command_tasks.is_empty() && app.monitoring.is_none());
            assert!(tokio::time::timeout(Duration::from_millis(40), listener.accept())
                .await
                .is_err());
        })
        .await;
    });
}

#[test]
fn approval_starts_once_and_only_the_current_scan_can_publish_or_complete() {
    run_local_test(async {
        let (facade, listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            let read = |app: &mut RocketmqTuiApp, key| outcome(app.admit(grant.clone(), lookup(&id, key)).unwrap());
            let pending = outcome(app.admit(grant.clone(), scan(&id, "first")).unwrap());
            assert!(app.monitoring.is_none());
            let running = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap();
            let form = &running.pending.as_ref().unwrap().form;
            assert_eq!(form.raw_value("include_running_info"), Some("false"));
            assert_eq!(form.raw_value("include_undone_msgs"), Some("true"));
            let before = Instant::now();
            approve(&mut app);
            let old_id = app.state.execution.execution_id().unwrap();
            let deadline = app.agent.deadline(old_id).unwrap();
            assert!(deadline >= before + MONITORING_TIMEOUT && deadline <= Instant::now() + MONITORING_TIMEOUT);
            let (mut server, _) = listener.accept().await.unwrap();
            server.read_u8().await.unwrap();
            let started = outcome(app.admit(grant.clone(), scan(&id, "first")).unwrap());
            assert_eq!(started.execution_id, pending.execution_id);
            assert_eq!(started.status, ExecutionStatus::Running);
            assert_eq!(app.command_tasks.len(), 1);
            let old = app.monitoring_channel(old_id);
            let options = MonitorOptions {
                rounds: 3,
                interval_millis: 5000,
                max_events: 128,
                lag: true,
                running_info: false,
            };
            let sample = crate::test_support::monitoring();
            History::publish_round(&old, options, &sample).unwrap();
            let cancelled = outcome(app.admit(grant.clone(), cancel(&id, &pending)).unwrap());
            assert_eq!(cancelled.reason, Some(CancellationReason::CancelledByAgent));
            app.shutdown_commands().await;
            idle_for_review(&mut app);
            app.admit(grant.clone(), scan(&id, "next")).unwrap();
            approve(&mut app);
            let next_id = app.state.execution.execution_id().unwrap();
            assert_ne!(old_id, next_id);
            History::publish_round(&old, options, &sample).unwrap();
            app.refresh_monitoring();
            let completed = |execution_id| Action::AgentQuerySucceeded {
                execution_id,
                command_id: COMMAND.into(),
                result: CommandResultViewModel::consumer_monitoring("Lag", &sample, options),
                summary: QuerySummary::Monitoring(History::agent_summary(&sample).unwrap()),
            };
            app.apply_action(completed(old_id));
            assert_eq!(read(&mut app, "first"), cancelled);
            assert!(app.state.monitoring.is_none());
            assert_eq!(read(&mut app, "next").result_seq, 0);
            let live = app.monitoring_channel(next_id);
            let mut first = sample.clone();
            first.rounds_completed = 1;
            first.events.truncate(3);
            History::publish_round(&live, options, &first).unwrap();
            History::publish_round(&live, options, &sample).unwrap();
            app.refresh_monitoring();
            let progress = read(&mut app, "next");
            assert_eq!(progress.status, ExecutionStatus::Running);
            assert_eq!(progress.result_seq, 1);
            assert_eq!(
                progress.summary,
                Some(QuerySummary::Monitoring(History::agent_summary(&sample).unwrap()))
            );
            let screen = paint(&mut app, 160, 48);
            assert!(screen.contains("Agent · Lag history"), "{screen}");
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app, "next").view, Some(View::LagHistory));
            // Leave a stale slot unread. Completion must not wait for it or be overwritten by it.
            History::publish_round(&live, options, &sample).unwrap();
            app.apply_action(completed(next_id));
            app.refresh_monitoring();
            app.shutdown_commands().await;
            let done = read(&mut app, "next");
            assert_eq!(done.status, ExecutionStatus::Succeeded);
            assert_eq!((done.result_seq, done.rendered_seq), (2, 1));
            app.state.set_focus(FocusArea::CommandTree);
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app, "next"), done);
            app.state.set_focus(FocusArea::Result);
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            let rendered = read(&mut app, "next");
            assert!(rendered.is_rendered());
            assert_eq!(rendered.view, Some(View::Table));
            press(&mut app, KeyCode::Char('z'));
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app, "next").view, Some(View::LagHistory));
        })
        .await;
    });
}
