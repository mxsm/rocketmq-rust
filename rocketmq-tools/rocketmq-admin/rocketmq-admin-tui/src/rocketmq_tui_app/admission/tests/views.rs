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
use rocketmq_tui_protocol::{QuerySummary, SetView, View, ViewMode};

fn change(session: &SessionId, execution: &Execution, view: ViewMode) -> Request {
    Request::TuiSetView(SetView {
        session_id: session.clone(),
        execution_id: execution.execution_id.clone(),
        view,
    })
}

fn frame(app: &mut RocketmqTuiApp, width: u16, height: u16) -> String {
    let screen = paint(app, width, height);
    app.finish_agent_frame(Ok(())).unwrap();
    screen
}

fn switch(app: &mut RocketmqTuiApp, grant: &Grant, request: Request, width: u16) -> Execution {
    let reply = app
        .admit_with_draw(grant.clone(), request, |app| {
            frame(app, width, 36);
            Ok(())
        })
        .unwrap();
    let Reply::TuiSetView(result) = reply else {
        panic!("expected a view receipt")
    };
    result
}

fn success(execution_id: u64) -> Action {
    let (result, summary) = crate::agent::projection::sample_cluster_list();
    Action::AgentQuerySucceeded {
        execution_id,
        command_id: "cluster.list".into(),
        result,
        summary: QuerySummary::ClusterList(summary),
    }
}

async fn completed_map(app: &mut RocketmqTuiApp, grant: &Grant, id: &SessionId, key: &str) -> Execution {
    app.admit(grant.clone(), query(id, key, None)).unwrap();
    app.apply_action(success(app.state.execution.execution_id().unwrap()));
    app.shutdown_commands().await;
    outcome(app.admit(grant.clone(), lookup(id, key)).unwrap())
}

#[test]
fn view_requires_the_visible_version_and_reports_the_actual_written_layout() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.state.set_focus(FocusArea::CommandTree);
            let original = completed_map(&mut app, &grant, &id, "map").await;
            let table = || change(&id, &original, ViewMode::Table);
            let chart = || change(&id, &original, ViewMode::Chart);
            let read = |app: &mut RocketmqTuiApp| outcome(app.admit(grant.clone(), lookup(&id, "map")).unwrap());
            let draft = app.state.form.clone();
            frame(&mut app, 80, 24);
            assert_eq!(app.admit(grant.clone(), table()), Err(failure(ErrorCode::NotAllowed)));
            assert_eq!(read(&mut app), original);
            frame(&mut app, 160, 36);
            assert_eq!(read(&mut app).view, Some(View::BrokerMap));
            let shown = switch(&mut app, &grant, table(), 160);
            assert_eq!(shown.view, Some(View::Table));
            assert_eq!(shown.summary, original.summary);
            assert_eq!(shown.result_seq, original.result_seq);
            assert!(shown.is_rendered());
            assert_eq!(shown, read(&mut app));
            assert_eq!(shown, switch(&mut app, &grant, table(), 160));
            assert_eq!(app.state.focus, FocusArea::CommandTree);
            assert_eq!(app.state.form, draft);
            app.agent.last_input = Some(Instant::now());
            let typing = app.admit(grant.clone(), chart()).unwrap_err();
            assert_eq!(typing.code, ErrorCode::UserBusy);
            assert!(typing.retry_after_ms.is_some());
            assert_eq!(read(&mut app), shown);
            app.agent.last_input = None;
            app.state.show_help = true;
            assert_eq!(app.admit(grant.clone(), chart()), Err(failure(ErrorCode::UserBusy)));
            app.state.show_help = false;
            app.view.invalidate_layout();
            assert_eq!(app.admit(grant.clone(), chart()), Err(failure(ErrorCode::NotAllowed)));
            app.state.set_focus(FocusArea::Result);
            frame(&mut app, 80, 24);
            assert_eq!(switch(&mut app, &grant, chart(), 80).view, Some(View::Table));
            assert!(!app.state.result_zoom);
            app.state.set_focus(FocusArea::CommandTree);
            // The next key hid the pane before the next frame.
            assert_eq!(app.admit(grant.clone(), table()), Err(failure(ErrorCode::NotAllowed)));
            frame(&mut app, 160, 36);
            let wide = read(&mut app);
            assert_eq!(wide.view, Some(View::BrokerMap));

            // The terminal may shrink before the resize event reaches the UI.
            let hidden = app.admit_with_draw(grant.clone(), table(), |app| {
                frame(app, 80, 24);
                Ok(())
            });
            assert_eq!(hidden, Err(failure(ErrorCode::NotAllowed)));
            assert!(frame(&mut app, 160, 36).contains("Broker map"));
            assert_eq!(read(&mut app), wide);

            let failed = enqueue(&mut app, &mut client, table()).await;
            let io = app.receive_agent(failed, |app| {
                paint(app, 160, 36);
                app.finish_agent_frame(Err(std::io::ErrorKind::BrokenPipe.into()))
            });
            assert!(io.is_err());
            assert_eq!(
                client.receive().await.unwrap().reply,
                Reply::Error(failure(ErrorCode::RpcFailed))
            );
            assert_eq!(read(&mut app), wide);
            assert_eq!(app.admit(grant.clone(), chart()), Err(failure(ErrorCode::NotAllowed)));
            assert!(frame(&mut app, 160, 36).contains("Broker map"));

            let newer = completed_map(&mut app, &grant, &id, "next").await;
            frame(&mut app, 160, 36);
            assert_eq!(app.admit(grant.clone(), table()), Err(failure(ErrorCode::NotAllowed)));
            assert_eq!(
                outcome(app.admit(grant.clone(), lookup(&id, "next")).unwrap()).execution_id,
                newer.execution_id
            );
            assert!(app.command_tasks.is_empty());
        })
        .await;
    });
}

#[test]
fn returning_to_the_operator_result_keeps_the_selection_and_disallows_late_views() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            let (operator, _) = crate::agent::projection::sample_consumer_progress();
            app.state.set_result(operator, crate::result_view::ResultTone::Normal);
            app.state.result_mut().unwrap().move_rows(1);
            app.state.set_focus(FocusArea::Result);
            let done = completed_map(&mut app, &grant, &id, "agent").await;
            assert!(frame(&mut app, 160, 48).contains("F10"));
            let pending = enqueue(&mut app, &mut client, change(&id, &done, ViewMode::Table)).await;
            app.handle_key_event(KeyEvent::from(KeyCode::F(10)));
            app.handle_key_event(KeyEvent::from(KeyCode::F(10)));
            assert!(!app.state.showing_agent_result());
            assert_eq!(app.state.result().unwrap().title(), "Consumer Progress");
            assert_eq!(app.state.result().unwrap().cursor(), 1);
            let paused = frame(&mut app, 160, 48);
            assert!(paused.contains("Agent paused") && paused.contains("F4"));
            app.receive_agent(pending, |_| panic!("a queued request cannot reclaim a pane"))
                .unwrap();
            assert_eq!(
                client.receive().await.unwrap().reply,
                Reply::Error(failure(ErrorCode::NotAllowed))
            );
            app.agent.last_input = None;
            assert_eq!(
                app.admit(grant.clone(), query(&id, "fresh", None)).unwrap_err().code,
                ErrorCode::UserBusy
            );
            assert_eq!(
                outcome(app.admit(grant.clone(), query(&id, "agent", None)).unwrap()).execution_id,
                done.execution_id
            );
            assert!(app.command_tasks.is_empty());
            app.handle_key_event(KeyEvent::from(KeyCode::F(4)));
            app.agent.last_input = None;
            let running = outcome(app.admit(grant.clone(), query(&id, "fresh", None)).unwrap());
            let old_id = app.state.execution.execution_id().unwrap();
            app.handle_key_event(KeyEvent::from(KeyCode::F(10)));
            app.apply_action(success(old_id));
            app.shutdown_commands().await;
            let stopped = outcome(app.admit(grant, cancel(&id, &running)).unwrap());
            assert_eq!(stopped.reason, Some(CancellationReason::PreemptedByUser));
            assert_eq!(app.state.result().unwrap().cursor(), 1);
        })
        .await;
    });
}

#[test]
fn a_revoked_peer_cannot_change_the_next_connections_view() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let old = grant(&mut app, &mut client, &id).await;
            let previous = completed_map(&mut app, &old, &id, "previous").await;
            frame(&mut app, 160, 48);
            let queued = enqueue(&mut app, &mut client, change(&id, &previous, ViewMode::Table)).await;
            app.handle_key_event(KeyEvent::from(KeyCode::F(8)));
            assert!(client.receive().await.is_err());
            let mut next = Target::select(&id).unwrap().connect().await.unwrap();
            next.send(&Call {
                call_id: 0,
                request: Request::TuiConnect(Connect {
                    session_id: id.clone(),
                    wait_ms: Default::default(),
                }),
            })
            .await
            .unwrap();
            assert!(matches!(
                next.receive().await.unwrap().reply,
                Reply::TuiConnect(rocketmq_tui_protocol::Connection::Pairing { .. })
            ));
            app.refresh_agent();
            app.handle_key_event(KeyEvent::from(KeyCode::F(6)));
            frame(&mut app, 160, 48);
            app.handle_key_event(KeyEvent::from(KeyCode::F(7)));
            let current = grant(&mut app, &mut next, &id).await;
            app.agent.last_input = None;
            assert_eq!(
                app.admit(current.clone(), change(&id, &previous, ViewMode::Table)),
                Err(failure(ErrorCode::NotFound))
            );
            let result = completed_map(&mut app, &current, &id, "current").await;
            frame(&mut app, 160, 48);
            for stale in [
                queued.request,
                change(&id, &result, ViewMode::Table),
                cancel(&id, &result),
                lookup(&id, "current"),
                query(&id, "fresh", None),
            ] {
                assert_eq!(
                    app.admit(queued.grant.clone(), stale),
                    Err(failure(ErrorCode::NotPaired))
                );
            }
            assert_eq!(
                outcome(app.admit(current.clone(), lookup(&id, "current")).unwrap()).view,
                Some(View::BrokerMap)
            );
            assert_eq!(
                switch(&mut app, &current, change(&id, &result, ViewMode::Table), 160).view,
                Some(View::Table)
            );
        })
        .await;
    });
}

#[test]
fn dismissing_operator_confirmation_does_not_resume_or_display_the_old_query() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.apply_action(Action::SearchChanged("auth.user.delete".into()));
            app.state.form.set_value("username", "operator".into());
            let running = outcome(app.admit(grant.clone(), query(&id, "old", None)).unwrap());
            let old_id = app.state.execution.execution_id().unwrap();
            app.apply_action(Action::ExecuteRequested);
            assert_eq!(app.state.overlay(), Overlay::Confirm);
            app.handle_key_event(KeyEvent::from(KeyCode::Esc));
            app.apply_action(success(old_id));
            app.shutdown_commands().await;
            let cancelled = outcome(app.admit(grant.clone(), lookup(&id, "old")).unwrap());
            assert_eq!(cancelled.reason, Some(CancellationReason::PreemptedByUser));
            assert!(!app.state.showing_agent_result());
            assert!(!frame(&mut app, 160, 48).contains("Broker map"));
            assert_eq!(
                app.admit(grant, change(&id, &running, ViewMode::Chart)),
                Err(failure(ErrorCode::NotAllowed))
            );
        })
        .await;
    });
}
