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

//! A painted buffer is only a candidate. The terminal must finish writing
//! before a client can observe a draw acknowledgement.

use ratatui::backend::TestBackend;
use ratatui::Terminal;
use rocketmq_tui_protocol::{ConsumerProgressParams, QuerySummary, View};

use super::*;

pub(super) fn paint(app: &mut RocketmqTuiApp, width: u16, height: u16) -> String {
    let mut terminal = Terminal::new(TestBackend::new(width, height)).unwrap();
    terminal
        .draw(|frame| crate::ui::render(frame, &mut app.state, &mut app.view))
        .unwrap();
    terminal
        .backend()
        .buffer()
        .content()
        .chunks(width as usize)
        .map(|row| row.iter().map(|cell| cell.symbol()).collect::<String>())
        .collect::<Vec<_>>()
        .join("\n")
}

#[test]
fn scoped_progress_preserves_the_draft_and_replays_the_same_drawn_queues() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.apply_action(Action::SearchChanged("consumer.progress".into()));
            app.state.form.set_value("consumer_group", "manual".into());
            app.state.form.set_value("show_client_ip", "true".into());
            app.state.set_focus(FocusArea::Args);
            let draft = app.state.form.clone();
            let progress = |group: &str, topic: &str| {
                Request::TuiExecute(Execute::ConsumerProgress {
                    session_id: id.clone(),
                    request_key: "lag".to_owned().try_into().unwrap(),
                    params: ConsumerProgressParams {
                        consumer_group: group.to_owned().try_into().unwrap(),
                        topic_name: Some(topic.to_owned().try_into().unwrap()),
                    },
                    wait_ms: WaitMs::try_from(0).unwrap(),
                })
            };
            for invalid in [progress("bad group", "Events"), progress("orders", "bad topic")] {
                assert_eq!(
                    app.admit(grant.clone(), invalid).unwrap_err().code,
                    ErrorCode::InvalidArgument
                );
                assert!(app.command_tasks.is_empty());
            }
            let accepted = outcome(
                app.admit(grant.clone(), progress(" order-service ", " OrderCreated "))
                    .unwrap(),
            );
            assert_eq!(app.state.agent_result_details(), Some(("consumer.progress", "East")));
            for mismatch in [
                progress("other", "OrderCreated"),
                progress("order-service", "Other"),
                query(&id, "lag", None),
            ] {
                assert_eq!(
                    app.admit(grant.clone(), mismatch).unwrap_err().code,
                    ErrorCode::KeyConflict
                );
            }
            let execution_id = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap().id;
            let (result, summary) = crate::agent::projection::sample_consumer_progress();
            app.apply_action(Action::AgentQuerySucceeded {
                execution_id,
                command_id: "consumer.progress".into(),
                result,
                summary: QuerySummary::ConsumerProgress(summary.clone()),
            });
            app.shutdown_commands().await;
            let read = |app: &mut RocketmqTuiApp| outcome(app.admit(grant.clone(), lookup(&id, "lag")).unwrap());
            let done = read(&mut app);
            assert_eq!(done.execution_id, accepted.execution_id);
            assert_eq!(done.summary, Some(QuerySummary::ConsumerProgress(summary)));
            assert_eq!(app.state.form, draft);
            assert_eq!(app.state.focus, FocusArea::Args);
            // The compact argument layout can still show a table. Only the
            // full-width command tree hides the result pane.
            app.state.set_focus(FocusArea::CommandTree);
            let hidden = paint(&mut app, 80, 24);
            assert!(hidden.contains("Agent result ready"), "{hidden}");
            assert!(!hidden.contains("broker-b"));
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app), done);
            let wide = paint(&mut app, 160, 48);
            assert!(wide.contains("3 queues · Total diff 650 · Max diff 640"), "{wide}");
            app.finish_agent_frame(Ok(())).unwrap();
            let shown = read(&mut app);
            assert_eq!(shown.view, Some(View::QueueLag));
            assert!(shown.is_rendered());
            assert_eq!(shown.summary, done.summary);
            app.state.set_focus(FocusArea::Result);
            paint(&mut app, 80, 24);
            app.finish_agent_frame(Ok(())).unwrap();
            let table = read(&mut app);
            assert_eq!(table.view, Some(View::Table));
            assert_eq!(table.summary, done.summary);
            let replay = app.admit(grant, progress("order-service", "OrderCreated")).unwrap();
            assert_eq!(outcome(replay), table);
            assert!(app.command_tasks.is_empty());
        })
        .await;
    });
}

#[test]
fn only_complete_visible_frames_acknowledge_the_matching_snapshot() {
    run_local_test(async {
        let (facade, _listener) = local().await;
        paired(facade, async |mut app, mut client, id| {
            let grant = grant(&mut app, &mut client, &id).await;
            app.state.set_focus(FocusArea::CommandTree);
            let accepted = outcome(app.admit(grant.clone(), query(&id, "map", None)).unwrap());
            let execution_id = app.agent.connection.as_ref().unwrap().running.as_ref().unwrap().id;
            let (result, summary) = crate::agent::projection::sample_cluster_list();
            app.apply_action(Action::AgentQuerySucceeded {
                execution_id,
                command_id: "cluster.list".into(),
                result,
                summary: QuerySummary::ClusterList(summary),
            });
            app.shutdown_commands().await;
            for _ in 0..90 {
                app.state.advance_animation();
            }
            let read = |app: &mut RocketmqTuiApp| outcome(app.admit(grant.clone(), lookup(&id, "map")).unwrap());
            let done = read(&mut app);
            assert_eq!(done.execution_id, accepted.execution_id);
            assert_eq!(done.summary, Some(QuerySummary::ClusterList(summary)));
            assert_eq!((done.result_seq, done.rendered_seq, done.view), (1, 0, None));

            let hidden = paint(&mut app, 80, 24);
            assert!(hidden.contains("Agent result ready"));
            assert_eq!(app.state.focus, FocusArea::CommandTree);
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app), done);

            // A new approval receipt does not own the existing result pane.
            let pending = outcome(
                app.admit(grant.clone(), super::monitoring::scan(&id, "pending"))
                    .unwrap(),
            );
            assert_eq!(pending.status, ExecutionStatus::AwaitingApproval);

            let wide = paint(&mut app, 160, 48);
            assert!(wide.contains("Broker map") && wide.contains("3 brokers") && wide.contains("3 instances"));
            assert!(wide.contains("Missing stats 1"));
            assert!(app.view.drawn_query.is_some());
            assert!(app
                .finish_agent_frame(Err(std::io::ErrorKind::BrokenPipe.into()))
                .is_err());
            assert!(app.view.drawn_query.is_none());
            paint(&mut app, 15, 6);
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app), done);

            app.state.set_focus(FocusArea::Result);
            let table = paint(&mut app, 80, 24);
            for name in ["broker-a", "broker-b", "broker-c"] {
                assert!(table.contains(name), "{table}");
            }
            assert!(!table.contains("Broker map"));
            assert!(table.contains("3 brokers · 3 instances · Missing stats 1"));
            app.finish_agent_frame(Ok(())).unwrap();
            let shown = read(&mut app);
            assert_eq!(shown.view, Some(View::Table));
            assert_eq!(shown.seq, done.seq + 1);
            assert!(shown.is_rendered());
            assert_eq!(shown.summary, done.summary);
            assert_eq!(
                outcome(app.admit(grant.clone(), lookup(&id, "pending")).unwrap()),
                pending
            );
            app.reject_monitor();

            paint(&mut app, 160, 48);
            app.finish_agent_frame(Ok(())).unwrap();
            let chart = read(&mut app);
            assert_eq!(chart.seq, shown.seq + 1);
            assert_eq!(chart.view, Some(View::BrokerMap));
            assert_eq!(chart.summary, done.summary);
            paint(&mut app, 160, 48);
            app.finish_agent_frame(Ok(())).unwrap();
            assert_eq!(read(&mut app), chart);
            let replay = outcome(app.admit(grant.clone(), query(&id, "map", Some("East"))).unwrap());
            assert_eq!(replay, chart);
            assert!(app.command_tasks.is_empty());
        })
        .await;
    });
}
