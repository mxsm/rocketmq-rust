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

//! Exercise the live worker projection and the final table through the same UI.

use rocketmq_admin_core::client_adapter::services::consumer::MonitoringEvent;
use rocketmq_admin_core::client_adapter::services::consumer::MonitoringResult;

use super::*;
use crate::monitoring::MonitorOptions;
use crate::test_support::screen;
use crate::ui::ColorDepth;
use crate::ui::HitTarget;
use crate::ui::ViewCache;

mod measure;

fn lag(round: u32, group: &str, topic: &str, value: i64) -> MonitoringEvent {
    MonitoringEvent::UndoneMsgs {
        round,
        consumer_group: group.into(),
        topic: topic.into(),
        undone_msgs_total: value,
        undone_msgs_single_mq: value.min(144),
        undone_msgs_delay_time_millis: None,
    }
}

fn end(round: u32) -> MonitoringEvent {
    MonitoringEvent::EndRound {
        round,
        elapsed_millis: 20,
        groups_scanned: 1,
        events_emitted: 2,
    }
}

fn render(app: &mut RocketmqTuiApp) -> String {
    screen(draw_sized(app, 160, 40).backend().buffer())
}

fn finish(app: &mut RocketmqTuiApp, result: &MonitoringResult, options: MonitorOptions) {
    app.apply_action(Action::CommandSucceeded {
        execution_id: 1,
        command_id: COMMAND.into(),
        result: CommandResultViewModel::consumer_monitoring("Start Monitoring", result, options),
    });
}

fn setup() -> RocketmqTuiApp {
    let mut app = app();
    app.state.toggle_motion();
    select(&mut app, COMMAND);
    app.state.set_focus(FocusArea::Result);
    app
}

#[test]
fn f3_freezes_running_markers_and_keeps_live_progress() {
    let mut app = app();
    select(&mut app, COMMAND);
    let sender = start(&mut app, 1);
    press(&mut app, KeyCode::F(3));
    for _ in 0..4 {
        let text = render(&mut app);
        assert!(text.contains("●  Running "), "{text}");
        assert!(text.matches("● running").count() >= 2, "{text}");
        assert!(app.state.run_duration().is_some());
    }

    let mut history = History::new(test_support::monitoring_options());
    for round in 1..=2 {
        let sample = lag(round, "orders", "events", 1100 + i64::from(round));
        history.observe(&sender, round as usize * 2 - 1, MonitoringProgress::from(&sample));
        history.observe(&sender, round as usize * 2, MonitoringProgress::from(&end(round)));
        app.redraw = false;
        app.refresh_monitoring();
        assert!(app.redraw, "a sample must not wait for the timer");
        for _ in 0..3 {
            let text = render(&mut app);
            assert!(text.lines().take(2).any(|line| line.contains("● running")), "{text}");
            assert!(
                text.lines()
                    .any(|line| line.contains("Lag history") && line.contains('●')),
                "{text}"
            );
            assert!(text.contains(&format!("1,10{round}")), "{text}");
        }
    }
    press(&mut app, KeyCode::F(3));
    assert!(app.state.motion().enabled());
    assert!(!render(&mut app).lines().take(2).any(|line| line.contains("● running")));
}

#[test]
fn live_lag_matches_the_selected_groups_history_and_details_through_completion() {
    let mut app = setup();
    let sender = start(&mut app, 1);
    let options = MonitorOptions {
        rounds: 60,
        max_events: 1024,
        ..test_support::monitoring_options()
    };
    let mut history = History::new(options);
    let mut events = Vec::new();
    assert!(!render(&mut app).contains("Lag history"));
    for round in 1..=48 {
        let total = match round {
            32 => 8640,
            47 => 1344,
            48 => 1248,
            _ => 500 + round as i64 * 40,
        };
        for event in [
            lag(round, "audit-log", "OrderCreated", 0),
            lag(round, "order-service", "OrderCreated", total),
            lag(round, "order-service", "RefundPosted", 32),
            MonitoringEvent::ConsumerRunningInfo {
                round,
                consumer_group: "order-service".into(),
                client_count: 12,
                subscription_consistent: Some(true),
                process_queue_analysis: vec![],
            },
            end(round),
        ] {
            history.observe(&sender, events.len() + 1, MonitoringProgress::from(&event));
            events.push(event);
        }
        app.refresh_monitoring();
        if round == 1 {
            let one = render(&mut app);
            assert!(one.contains("Lag history"));
            let chart = one.split_once("Lag history").unwrap().1;
            assert!(!chart.contains('⣿'), "a single reading has no interpolated area");
            press(&mut app, KeyCode::Down);
            press(&mut app, KeyCode::Char('z'));
        }
    }
    app.state.form.set_value("round_interval_millis", "42".into());
    let live = render(&mut app);
    for expected in [
        "48/60 · 80%",
        "Interval 5 s",
        "Lag history  /  order-service  /  OrderCreated",
        "PENDING",
        "▼ 8,640",
        "−96",
        "1,248",
        "Max / queue",
        "Subscription",
        "✓ OK",
        "Consumer groups",
        "Trend",
    ] {
        assert!(live.contains(expected), "{expected}\n{live}");
    }
    assert!(live.split_once("Lag history").unwrap().1.contains('⣿'));
    assert!(app.state.result().is_none());
    press(&mut app, KeyCode::Enter);
    let fields = &app.state.detail().unwrap().fields;
    for (name, value) in [
        ("Group", "order-service"),
        ("Topic", "OrderCreated"),
        ("Pending", "1248"),
        ("Peak", "8640"),
        ("Change", "−96"),
        ("Max / queue", "144"),
        ("Clients", "12"),
        ("Round", "48"),
    ] {
        assert!(fields.contains(&(name.into(), value.into())));
    }
    press(&mut app, KeyCode::Esc);
    assert!(app.is_current_running_execution(1));
    assert!(app.state.result_zoom);
    let result = MonitoringResult {
        events,
        rounds_completed: 48,
        groups_scanned: 96,
        error_count: 0,
        truncated: false,
    };
    finish(&mut app, &result, options);
    let complete = render(&mut app);
    assert!(complete.contains("48/60 rounds completed"));
    assert!(complete.contains("Lag history  /  order-service  /  OrderCreated"));
    press(&mut app, KeyCode::Char('v'));
    assert!(render(&mut app).contains("undone-msgs"));
    press(&mut app, KeyCode::End);
    let last = app.state.result().unwrap().cursor();
    assert_eq!(last, result.events.len() - 1);
    press(&mut app, KeyCode::Char('v'));
    press(&mut app, KeyCode::Down);
    assert!(render(&mut app).contains("Lag history  /  order-service  /  RefundPosted"));
    press(&mut app, KeyCode::Char('v'));
    assert_eq!(app.state.result().unwrap().cursor(), last);
    press(&mut app, KeyCode::Enter);
    assert!(app
        .state
        .detail()
        .unwrap()
        .fields
        .contains(&("Event".into(), "end-round".into())));
}

#[test]
fn trend_hit_regions_and_page_size_follow_zoom_and_resize() {
    let mut app = setup();
    let _sender = start(&mut app, 1);
    let mut result = test_support::monitoring();
    for i in (0..30).rev() {
        result
            .events
            .insert(5, lag(2, "order-service", &format!("Queue-{i:02}"), i));
    }
    finish(&mut app, &result, test_support::monitoring_options());
    let table = draw_sized(&mut app, 160, 40);
    let row = locate(&table, "Queue-02");
    assert_eq!(
        app.view.target_at(row.0, row.1),
        Some(HitTarget::TrendRow {
            execution_id: 1,
            row: 3
        })
    );
    click(&mut app, row);
    assert!(render(&mut app).contains("Lag history  /  order-service  /  Queue-02"));
    mouse(&mut app, MouseEventKind::ScrollDown, row, KeyModifiers::NONE);
    assert_eq!(app.state.trend.selected, 6);
    press(&mut app, KeyCode::Char('z'));
    locate(&draw_sized(&mut app, 93, 40), "Interval 5 s");
    draw_sized(&mut app, 160, 40);
    let page = app.view.result_rows;
    press(&mut app, KeyCode::PageDown);
    assert_eq!(app.state.trend.selected, 6 + page);
    press(&mut app, KeyCode::End);
    assert!(render(&mut app).contains("Queue-29"));
    press(&mut app, KeyCode::Home);
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Char('z'));
    app.view = ViewCache::new(ColorDepth::Indexed);
    for (w, h, trend) in [
        (47, 12, false),
        (48, 11, false),
        (48, 12, false),
        (80, 24, false),
        (95, 30, false),
        (96, 30, false),
        (120, 36, true),
        (160, 48, true),
    ] {
        let terminal = draw_sized(&mut app, w, h);
        assert_eq!(
            screen(terminal.backend().buffer()).contains("Lag history"),
            trend,
            "{w}x{h}"
        );
        assert_eq!(app.state.trend.selected, 1);
    }
    app.handle_event(&Event::Resize(80, 24));
    click(&mut app, row);
    assert_eq!(app.state.trend.selected, 1);
    draw_sized(&mut app, 80, 24);
    press(&mut app, KeyCode::Char('z'));
    for (w, h, trend) in [(73, 19, false), (74, 18, false), (74, 19, true), (80, 24, true)] {
        let terminal = draw_sized(&mut app, w, h);
        assert_eq!(
            screen(terminal.backend().buffer()).contains("Lag history"),
            trend,
            "{w}x{h}"
        );
    }
    press(&mut app, KeyCode::Char('v'));
    click(&mut app, row);
    assert_eq!(app.state.result().unwrap().cursor(), 0);
    app.state.set_focus(FocusArea::Search);
    type_text(&mut app, "v");
    assert!(app.state.search.ends_with('v'));
    assert!(app.state.trend.table_only);
}

#[test]
fn live_details_escape_remote_names_and_do_not_weaken_cancel_or_clear() {
    let mut app = setup();
    let sender = start(&mut app, 1);
    let mut history = History::new(test_support::monitoring_options());
    let name = "x\r\n\u{1b}[31m组";
    for (i, event) in [lag(1, "a", "T", 0), lag(1, name, "另一主题", i64::MAX), end(1)]
        .iter()
        .enumerate()
    {
        history.observe(&sender, i + 1, MonitoringProgress::from(event));
    }
    app.refresh_monitoring();
    render(&mut app);
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Enter);
    let detail = app.state.detail().unwrap();
    assert!(detail.fields.contains(&("Group".into(), "x\\r\\n\\u{1b}[31m组".into())));
    assert!(detail.fields.contains(&("Pending".into(), i64::MAX.to_string())));
    press(&mut app, KeyCode::Esc);
    ctrl(&mut app, 'l');
    assert!(!render(&mut app).contains("Lag history"));
    history.observe(&sender, 4, MonitoringProgress::from(&end(2)));
    app.refresh_monitoring();
    render(&mut app);
    press(&mut app, KeyCode::Enter);
    assert!(app
        .state
        .detail()
        .unwrap()
        .fields
        .contains(&("Pending".into(), "—".into())));
    ctrl(&mut app, 'c');
    assert!(app.is_current_running_execution(1));
    ctrl(&mut app, 'c');
    assert!(!render(&mut app).contains("Lag history"));
    assert!(sender.is_closed());
}

#[test]
fn sparse_sparklines_retain_isolated_values_and_a_late_peak_stays_aligned() {
    let mut app = setup();
    let _sender = start(&mut app, 1);
    let mut result = test_support::monitoring();
    result.events.clear();
    for round in 1..=60 {
        if round % 2 == 1 {
            result
                .events
                .push(lag(round, "a", "events", if round == 59 { 1100 } else { 0 }));
        }
        result.events.push(end(round));
    }
    result.rounds_completed = 60;
    finish(
        &mut app,
        &result,
        MonitorOptions {
            rounds: 60,
            ..test_support::monitoring_options()
        },
    );
    press(&mut app, KeyCode::Char('z'));
    let terminal = draw_sized(&mut app, 74, 24);
    let (arrow, _) = locate(&terminal, "▼");
    let (axis, _) = locate(&terminal, "1.2k");
    // Four cells for the tick, a gutter, and the 39th cell of the plot.
    assert_eq!(arrow, axis + 43);
    let (_, row) = locate(&terminal, "▸ a");
    let buffer = terminal.backend().buffer();
    assert!((0..buffer.area.width).any(|x| buffer[(x, row)].symbol() == "●"));
}

#[test]
fn disabled_lag_or_no_samples_keep_progress_then_the_event_table() {
    for lag in [false, true] {
        let mut app = setup();
        let sender = start(&mut app, 1);
        let mut result = test_support::monitoring();
        result
            .events
            .retain(|e| !matches!(e, MonitoringEvent::UndoneMsgs { .. }));
        let options = MonitorOptions {
            lag,
            ..test_support::monitoring_options()
        };
        let mut history = History::new(options);
        for (index, event) in result.events.iter().enumerate() {
            history.observe(&sender, index + 1, MonitoringProgress::from(event));
        }
        app.refresh_monitoring();
        assert!(render(&mut app).contains("monitor event 4: end round 2"));
        finish(&mut app, &result, options);
        let table = render(&mut app);
        assert!(table.contains("begin-round"));
        assert!(!app.view.chart_available);
    }
}
