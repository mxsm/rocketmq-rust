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

use rocketmq_tui_protocol::{QuerySummary, SetView, View, ViewMode};

use super::monitoring::scan;
use super::rendering::paint;
use super::*;
use crate::monitoring::{History, MonitorOptions, COMMAND};

fn draw(app: &mut RocketmqTuiApp, width: u16) -> String {
    let screen = paint(app, width, if width == 80 { 24 } else { 48 });
    app.finish_agent_frame(Ok(())).unwrap();
    screen
}

#[test]
fn live_table_tracks_the_rendered_round_and_preserves_the_view_through_completion() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            let pending = outcome(app.admit(grant.clone(), scan(&id, "table")).unwrap());
            let local_id = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap().id;
            app.approve_monitor(local_id);
            let updates = app.monitoring_channel(local_id);
            let options = MonitorOptions {
                rounds: 3,
                interval_millis: 5_000,
                max_events: 128,
                lag: true,
                running_info: false,
            };
            let change = |view| {
                Request::TuiSetView(SetView {
                    session_id: id.clone(),
                    execution_id: pending.execution_id.clone(),
                    view,
                })
            };
            let switch = |app: &mut RocketmqTuiApp, view, width| {
                let reply = app
                    .admit_with_draw(grant.clone(), change(view), |app| {
                        draw(app, width);
                        Ok(())
                    })
                    .unwrap();
                let Reply::TuiSetView(receipt) = reply else {
                    panic!("expected a view receipt")
                };
                assert_eq!(receipt.status, ExecutionStatus::Running);
                assert!(receipt.is_rendered());
                receipt
            };

            // No lag series yet. A table preference must also apply to the
            // first round with data. A hidden pane cannot acknowledge a draw.
            let mut second = crate::test_support::monitoring();
            second.events.remove(1);
            let mut first = second.clone();
            first.events.truncate(2);
            first.rounds_completed = 1;
            first.groups_scanned = 1;
            History::publish_round(&updates, options, &first).unwrap();
            let bytes = app.action_queue_snapshot().monitoring_bytes;
            app.refresh_monitoring();
            assert_eq!(app.action_queue_snapshot().monitoring_bytes, bytes);
            app.state.set_focus(FocusArea::CommandTree);
            draw(&mut app, 80);
            assert_eq!(
                app.admit(grant.clone(), change(ViewMode::Table)),
                Err(failure(ErrorCode::NotAllowed))
            );
            app.state.set_focus(FocusArea::Result);
            let compact = draw(&mut app, 80);
            assert!(
                compact.contains("begin-round") && compact.contains("end-round"),
                "{compact}"
            );
            assert_eq!(switch(&mut app, ViewMode::Table, 80).result_seq, 1);

            History::publish_round(&updates, options, &second).unwrap();
            app.refresh_monitoring();
            assert_eq!(
                app.admit(grant.clone(), change(ViewMode::Chart)),
                Err(failure(ErrorCode::NotAllowed))
            );
            let table = draw(&mut app, 160);
            assert!(
                table.contains("undone-msgs") && table.contains("OrderCreated"),
                "{table}"
            );
            let live = switch(&mut app, ViewMode::Chart, 160);
            assert_eq!((live.view, live.result_seq), (Some(View::LagHistory), 2));
            assert_eq!(switch(&mut app, ViewMode::Chart, 80).view, Some(View::Table));
            assert_eq!(switch(&mut app, ViewMode::Table, 160).view, Some(View::Table));
            let result = app.state.result_mut().unwrap();
            result.select_row(3);
            result.move_columns(1);
            assert_eq!(result.grid().unwrap().cell(3, 4), "total=1248, single_mq=144");

            // An older delivery cannot regress either the grid or the ledger.
            History::publish_round(&updates, options, &first).unwrap();
            app.refresh_monitoring();
            assert_eq!(app.state.agent_snapshot().unwrap().result_seq, 2);
            assert_eq!(app.state.result().unwrap().row_count(), second.events.len());
            History::publish_round(&updates, options, &first).unwrap();
            let mut final_sample = second;
            final_sample.rounds_completed = 3;
            final_sample.truncated = true;
            app.apply_action(Action::AgentQuerySucceeded {
                execution_id: local_id,
                command_id: COMMAND.into(),
                result: CommandResultViewModel::consumer_monitoring("Start Monitoring", &final_sample, options),
                summary: QuerySummary::Monitoring(History::agent_summary(&final_sample).unwrap()),
            });
            app.refresh_monitoring();
            app.shutdown_commands().await;
            draw(&mut app, 160);
            let result = app.state.result().unwrap();
            assert_eq!((result.cursor(), result.column()), (3, 1));
            assert_eq!(result.grid().unwrap().cell(5, 0), "truncated");
            let done = outcome(app.admit(grant, lookup(&id, "table")).unwrap());
            assert_eq!(done.status, ExecutionStatus::Succeeded);
            assert_eq!(
                (done.view, done.result_seq, done.rendered_seq),
                (Some(View::Table), 3, 3)
            );
        })
        .await;
    });
}
