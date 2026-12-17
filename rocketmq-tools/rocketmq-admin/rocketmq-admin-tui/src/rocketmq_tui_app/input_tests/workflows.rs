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

//! End-to-end input sequences against the normal result and confirmation renderers.

use super::*;
use crate::commands::RiskLevel;
use crate::result_view::ChartData;
use crate::test_support;
use crate::test_support::screen;
use crate::ui::HitTarget;

mod broker_map;
mod queue_lag;

fn completed(command_id: &str, result: CommandResultViewModel) -> RocketmqTuiApp {
    let mut app = app();
    app.state.toggle_motion();
    select(&mut app, command_id);
    let execution_id = app.state.next_execution_id();
    app.apply_action(Action::CommandStarted {
        execution_id,
        command_id: command_id.into(),
    });
    app.apply_action(Action::CommandSucceeded {
        execution_id,
        command_id: command_id.into(),
        result,
    });
    press(&mut app, KeyCode::Char('r'));
    app
}

fn assert_detail(app: &RocketmqTuiApp, expected: &[(&str, &str)]) {
    assert_eq!(app.state.focus, FocusArea::Result);
    assert_eq!(app.state.overlay(), Overlay::Detail);
    let fields = &app.state.detail().unwrap().fields;
    let actual: Vec<_> = fields
        .iter()
        .map(|(key, value)| (key.as_str(), value.as_str()))
        .collect();
    assert_eq!(actual, expected);
}

#[test]
fn pulse_replays_preserve_raw_rows_and_details_across_views_and_input_methods() {
    for case in test_support::pulse_cases() {
        let mut app = completed(case.command, case.result.clone());
        let CommandResultViewModel::Table(raw) = case.result else {
            panic!("expected a raw result table")
        };
        let execution = app.state.execution.clone();
        draw_sized(&mut app, 160, 48);
        assert_eq!(app.view.chart_available, case.chart.is_some());
        // For summaries v must be a no-op. For trends this selects the event
        // table without disturbing the independent series selection.
        press(&mut app, KeyCode::Char('v'));
        let table = draw_sized(&mut app, 160, 48);
        let cell = locate(&table, case.cell);
        assert_eq!(app.view.target_at(cell.0, cell.1), Some(HitTarget::ResultRow(case.row)));
        click(&mut app, cell);
        let expected: Vec<_> = raw.headers.iter().cloned().zip(raw.rows[case.row].clone()).collect();
        assert_eq!(app.state.result().unwrap().cursor(), case.row);
        press(&mut app, KeyCode::Enter);
        assert_eq!(app.state.detail().unwrap().fields, expected);
        press(&mut app, KeyCode::Esc);

        press(&mut app, KeyCode::Home);
        for _ in 0..case.row {
            press(&mut app, KeyCode::Down);
        }
        assert_eq!(app.state.result().unwrap().cursor(), case.row);
        press(&mut app, KeyCode::Char('v'));
        press(&mut app, KeyCode::Char('z'));
        app.handle_event(&Event::Resize(74, 19));
        assert_eq!(app.view.target_at(cell.0, cell.1), None);
        let zoomed = draw_sized(&mut app, 74, 19);
        if let Some(chart) = case.chart {
            locate(&zoomed, chart);
        }
        app.handle_event(&Event::Resize(73, 19));
        draw_sized(&mut app, 73, 19);
        assert!(!app.view.chart_available);
        press(&mut app, KeyCode::Enter);
        assert_eq!(app.state.detail().unwrap().fields, expected);
        press(&mut app, KeyCode::Esc);
        assert!(app.state.result_zoom);
        press(&mut app, KeyCode::Char('z'));
        let wide = draw_sized(&mut app, 160, 48);
        if let Some(chart) = case.chart {
            locate(&wide, chart);
        }
        let grid = app.state.result().unwrap().grid().unwrap();
        assert_eq!(grid.headers(), raw.headers);
        assert_eq!(grid.row_count(), raw.rows.len());
        for (index, row) in raw.rows.iter().enumerate() {
            for (column, value) in row.iter().enumerate() {
                assert_eq!(grid.cell(index, column), value);
            }
        }

        ctrl(&mut app, 'l');
        draw_sized(&mut app, 160, 48);
        click(&mut app, cell);
        press(&mut app, KeyCode::Enter);
        assert_eq!(app.state.overlay(), Overlay::None);
        assert!(!app.view.chart_available);
        assert!(app.state.result().is_none());
        assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
        assert_eq!(app.state.execution, execution);
        assert!(app.running_task.is_none() && app.command_tasks.is_empty());
    }
}

#[test]
fn queue_selection_survives_scrolling_zoom_resize_and_row_details() {
    let progress = CommandResultViewModel::consumer_progress(
        "Consumer Progress",
        Some("Orders".into()),
        &test_support::consumer_progress(),
    );
    let mut app = completed("consumer.progress", progress);
    // Exercise the full-height table even when the terminal could show the chart.
    draw_sized(&mut app, 160, 40);
    press(&mut app, KeyCode::Char('v'));
    let wide = draw_sized(&mut app, 160, 40);
    let queue = locate(&wide, "121864");
    click(&mut app, queue);
    assert_eq!(app.state.result().unwrap().cursor(), 20);
    mouse(&mut app, MouseEventKind::ScrollDown, queue, KeyModifiers::NONE);
    let scrolled = draw_sized(&mut app, 160, 40);
    assert!(app.state.result().unwrap().top() > 0);
    assert!(locate(&scrolled, "121864").1 < queue.1);
    assert_eq!(app.state.result().unwrap().cursor(), 20);

    press(&mut app, KeyCode::Char('z'));
    draw_sized(&mut app, 160, 40);
    press(&mut app, KeyCode::Right);
    let narrow = draw_sized(&mut app, 72, 16);
    let (x, y) = locate(&narrow, "121864");
    assert!(app.state.result_zoom);
    assert_eq!(app.view.target_at(x, y), Some(HitTarget::ResultRow(20)));
    assert_eq!(app.state.result().unwrap().column(), 1);
    assert!(!screen(narrow.backend().buffer()).contains("OrderCreated"));

    press(&mut app, KeyCode::Enter);
    let expected = [
        ("Topic", "OrderCreated"),
        ("Broker", "broker-b"),
        ("Queue ID", "4"),
        ("Broker Offset", "121864"),
        ("Consumer Offset", "121000"),
        ("Diff", "864"),
        ("Inflight", "16"),
        ("Last Timestamp", "1700000000000"),
    ];
    assert_detail(&app, &expected);
    let detail = draw_sized(&mut app, 72, 16);
    assert!(screen(detail.backend().buffer()).contains("OrderCreated"));
    press(&mut app, KeyCode::Esc);
    assert!(app.state.result_zoom, "closing the detail leaves the result zoomed");
    press(&mut app, KeyCode::Char('z'));
    let restored = draw_sized(&mut app, 160, 40);
    assert!(!app.state.result_zoom);
    assert_eq!(app.state.result().unwrap().cursor(), 20);
    click(&mut app, locate(&restored, "121864"));
    assert_detail(&app, &expected);
}

#[test]
fn consumer_progress_stays_bound_to_the_execution_when_selection_changes() {
    let mut app = app();
    select(&mut app, "consumer.progress");
    app.apply_action(Action::CommandStarted {
        execution_id: 7,
        command_id: "consumer.progress".into(),
    });
    let progress = CommandResultViewModel::consumer_progress(
        "Consumer Progress",
        Some("Orders".into()),
        &test_support::consumer_progress(),
    );
    select(&mut app, "cluster.list");
    app.apply_action(Action::CommandSucceeded {
        execution_id: 7,
        command_id: "consumer.progress".into(),
        result: progress,
    });
    select(&mut app, "consumer.progress");
    app.state.form.set_value("consumer_group", "Other".into());
    let grid = app.state.result().unwrap().grid().unwrap();
    let chart = grid.chart.as_ref().unwrap();
    assert_eq!(chart.execution_id, 7);
    let ChartData::Queues(snapshot) = &chart.data else {
        panic!("expected queue snapshot");
    };
    assert_eq!(snapshot.metrics.consumer_group, "Orders");
    for (index, broker, diff) in [(4, "broker-a", 4), (20, "broker-b", 864), (36, "broker-c", 4)] {
        let row = &snapshot.metrics.rows[index];
        assert_eq!(row.row_index, index);
        assert_eq!(row.topic, "OrderCreated");
        assert_eq!(row.broker_name, broker);
        assert_eq!(row.queue_id, 4);
        assert_eq!(row.diff, Some(diff));
        assert_eq!(grid.cell(index, 5), diff.to_string());
    }

    app.apply_action(Action::CommandStarted {
        execution_id: 8,
        command_id: "cluster.list".into(),
    });
    assert!(app.state.result().is_none());
    app.apply_action(Action::CommandSucceeded {
        execution_id: 8,
        command_id: "cluster.list".into(),
        result: CommandResultViewModel::cluster_list("Cluster List", &test_support::cluster_list()),
    });
    let chart = app.state.result().unwrap().chart().unwrap();
    assert_eq!(chart.execution_id, 8);
    assert!(matches!(chart.data, ChartData::Brokers(_)));
}

#[test]
fn changing_the_highlighted_command_keeps_the_selected_broker_and_its_raw_columns() {
    let cluster = CommandResultViewModel::cluster_list("Cluster List", &test_support::cluster_list());
    let mut app = completed("cluster.list", cluster);
    let terminal = draw(&mut app);
    click(&mut app, locate(&terminal, "192.0.2.20:10911"));
    press(&mut app, KeyCode::Char('c'));
    select(&mut app, "consumer.progress");
    press(&mut app, KeyCode::Char('r'));
    draw_sized(&mut app, 64, 24);
    press(&mut app, KeyCode::Enter);

    assert_detail(
        &app,
        &[
            ("Cluster", "DefaultCluster"),
            ("Broker", "broker-b"),
            ("Broker ID", "0"),
            ("Address", "192.0.2.20:10911"),
            ("Version", "5.0.0"),
            ("In TPS", "14860.00(0,0ms)"),
            ("Out TPS", "13120.00(0,0ms|0,0ms)"),
            ("Active", "true"),
        ],
    );
}

#[test]
fn clearing_monitoring_results_removes_the_selected_event_and_its_hit_region() {
    let monitoring = CommandResultViewModel::consumer_monitoring(
        "Start Monitoring",
        &test_support::monitoring(),
        test_support::monitoring_options(),
    );
    let mut app = completed("consumer.start_monitoring", monitoring);
    let terminal = draw_sized(&mut app, 160, 40);
    locate(&terminal, "2/2 rounds completed");
    locate(&terminal, "Lag history");
    press(&mut app, KeyCode::Char('v'));
    let terminal = draw_sized(&mut app, 160, 40);
    let sample = locate(&terminal, "total=1248");
    click(&mut app, sample);
    press(&mut app, KeyCode::Enter);
    assert_detail(
        &app,
        &[
            ("Event", "undone-msgs"),
            ("Round", "2"),
            ("Group", "order-service"),
            ("Topic", "OrderCreated"),
            ("Metric", "total=1248, single_mq=144"),
            ("Detail", "delay_ms=not-sampled"),
        ],
    );

    press(&mut app, KeyCode::Esc);
    ctrl(&mut app, 'l');
    let cleared = draw_sized(&mut app, 160, 40);
    assert!(!screen(cleared.backend().buffer()).contains("total=1248"));
    assert_eq!(app.view.target_at(sample.0, sample.1), Some(HitTarget::Result));
    click(&mut app, sample);
    press(&mut app, KeyCode::Enter);
    assert!(app.state.result().is_none());
    assert_eq!(app.state.overlay(), Overlay::None);
}

#[test]
fn cluster_rt_shows_the_count_per_broker_and_cancels_before_dispatch() {
    fn review_and_cancel(app: &mut RocketmqTuiApp, amount: &str) {
        ctrl(app, 'r');
        assert!(matches!(
            &app.state.execution,
            CommandExecutionState::Confirming { expected, .. } if expected == "confirm"
        ));
        let dialog = draw_sized(app, 48, 24);
        locate(&dialog, "Confirm command");
        locate(&dialog, &format!("Messages per broker  {amount}"));
        assert!(app.command_tasks.is_empty());

        press(app, KeyCode::Esc);
        assert!(matches!(app.state.execution, CommandExecutionState::Cancelled { .. }));
        assert!(app.running_task.is_none());
        assert!(app.command_tasks.is_empty());
    }

    let mut app = app();
    app.state.toggle_motion();
    select(&mut app, "cluster.send_message_rt");
    assert_eq!(app.state.selected_command().risk_level, RiskLevel::Mutating);
    review_and_cancel(&mut app, "2");
    let padded = "00000000000000000007";
    app.state.form.set_value("amount", padded.into());
    review_and_cancel(&mut app, "7");
    assert_eq!(app.state.form.raw_value("amount"), Some(padded));

    // In a named context the facade fills in the context's cluster.
    let dialog = draw_confirm(&mut app, 80);
    assert!(dialog.contains("(empty)") && !dialog.contains("(this context's cluster)"));
    app.state.context_name = Some("east".into());
    let dialog = draw_confirm(&mut app, 80);
    assert!(dialog.contains("(this context's cluster)"));
}

fn draw_confirm(app: &mut RocketmqTuiApp, width: u16) -> String {
    ctrl(app, 'r');
    let dialog = screen(draw_sized(app, width, 24).backend().buffer());
    press(app, KeyCode::Esc);
    dialog
}

#[test]
fn repeated_run_clicks_cannot_submit_or_replace_a_pending_confirmation() {
    let mut app = app();
    app.state.toggle_motion();
    select(&mut app, "auth.user.create");
    app.state.form.set_value("username", "example-user".into());
    let terminal = draw(&mut app);
    click(&mut app, locate(&terminal, "Password"));
    let password = "synthetic-marker";
    type_text(&mut app, password);
    assert!(app.state.form.raw_value("password") == Some(password));
    let form = draw(&mut app);
    assert!(!screen(form.backend().buffer()).contains(password));
    let run = locate(&form, "Run");
    assert_eq!(app.view.target_at(run.0, run.1), Some(HitTarget::RunButton));
    click(&mut app, run);
    let pending = app.state.execution.clone();
    assert!(matches!(&pending, CommandExecutionState::Confirming { expected, .. } if expected == "confirm"));
    type_text(&mut app, "confirm");

    // A second click can arrive before the next frame replaces the Run hit region.
    click(&mut app, run);
    assert_eq!(app.state.execution, pending);
    assert_eq!(app.state.confirm_input, "confirm");
    let dialog = draw(&mut app);
    let text = screen(dialog.backend().buffer());
    assert!(text.contains("Confirm command"));
    assert!(!text.contains(password));
    assert_eq!(app.view.target_at(run.0, run.1), Some(HitTarget::Backdrop));
    click(&mut app, run);
    assert_eq!(app.state.execution, pending);
    assert_eq!(app.state.confirm_input, "confirm");
    assert_eq!(app.state.active_input(), Some(InputTarget::Confirm));

    press(&mut app, KeyCode::Esc);
    assert!(matches!(app.state.execution, CommandExecutionState::Cancelled { .. }));
    assert_eq!(app.state.execution.execution_id(), pending.execution_id());
    assert!(app.state.confirm_input.is_empty());
    assert_eq!(app.state.overlay(), Overlay::None);
    assert_eq!(app.state.focus, FocusArea::Args);
    assert!(app.state.run_duration().is_none());
    assert!(app.running_task.is_none());
    assert!(app.command_tasks.is_empty());
    let restored = draw(&mut app);
    assert!(!screen(restored.backend().buffer()).contains(password));
}
