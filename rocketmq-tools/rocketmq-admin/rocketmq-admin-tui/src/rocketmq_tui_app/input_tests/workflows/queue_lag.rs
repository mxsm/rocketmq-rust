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

use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressResult;
use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressRow;

use super::*;

fn progress_app(data: &ConsumerProgressResult) -> RocketmqTuiApp {
    let progress = CommandResultViewModel::consumer_progress("Consumer Progress", Some("order-service".into()), data);
    completed("consumer.progress", progress)
}

#[test]
fn the_peak_selects_its_source_row_without_opening_it() {
    let mut app = progress_app(&test_support::consumer_progress());
    let wide = draw_sized(&mut app, 160, 48);
    let text = screen(wide.backend().buffer());
    for label in [
        "Queue lag",
        "OrderCreated",
        "broker-a",
        "broker-b",
        "broker-c",
        "48 queues",
        "▼ 864",
    ] {
        assert!(text.contains(label), "missing {label}");
    }
    let peak = locate(&wide, "▼ 864");
    click(&mut app, peak);
    click(&mut app, peak);
    assert_eq!(app.state.overlay(), Overlay::None);
    assert_eq!(app.state.result().unwrap().cursor(), 20);
    let selected = draw_sized(&mut app, 160, 48);
    let text = screen(selected.backend().buffer());
    assert!(text
        .lines()
        .any(|line| line.contains("broker-b") && line.contains("Q04") && line.contains("864")));
    let (x, y) = locate(&selected, "121864");
    assert_eq!(app.view.target_at(x, y), Some(HitTarget::ResultRow(20)));
    press(&mut app, KeyCode::Enter);
    assert_eq!(app.state.detail().unwrap().fields[5], ("Diff".into(), "864".into()));
}

fn sample(edit: impl FnOnce(&mut Vec<ConsumerProgressRow>)) -> RocketmqTuiApp {
    let mut data = test_support::consumer_progress();
    let ConsumerProgressResult::Group(group) = &mut data else {
        panic!("expected group progress")
    };
    edit(&mut group.rows);
    progress_app(&data)
}

#[test]
fn broker_dividers_do_not_overwrite_clipped_ascii_or_wide_names() {
    let mut app = sample(|rows| {
        rows.truncate(8);
        for (i, row) in rows.iter_mut().enumerate() {
            row.broker_name = format!("broker-{i}").into();
        }
        rows[7].broker_name = "订单队列分组".into();
    });
    press(&mut app, KeyCode::Char('z'));
    let frame = draw_sized(&mut app, 74, 19);
    let text = screen(frame.backend().buffer());
    assert!(text.contains("│broker…"), "{text}");
    assert!(text.contains("│订"));
    assert_eq!(app.view.result_rows, 4);
}

#[test]
fn interleaved_topics_follow_the_selected_raw_row_and_zero_lag_is_clickable() {
    let mut app = sample(|rows| {
        rows.truncate(4);
        for (i, row) in rows.iter_mut().enumerate() {
            row.topic = if i % 2 == 0 { "A" } else { "B" }.into();
            row.queue_id = i as i32;
            row.diff = [0, i64::MAX, i64::MIN, i64::MAX][i];
        }
    });
    let zero = draw(&mut app);
    let text = screen(zero.backend().buffer());
    assert!(text.contains("order-service › A"));
    assert!(text.contains("2 queues"));
    assert!(!text.contains("▼"));
    let cell = locate(&zero, "Q02");
    click(&mut app, cell);
    let negative = draw(&mut app);
    let text = screen(negative.backend().buffer());
    assert!(text.contains("Diff -9223372036854775808"));
    assert_eq!(app.state.result().unwrap().cursor(), 2);
    press(&mut app, KeyCode::Down);
    let next = draw(&mut app);
    let text = screen(next.backend().buffer());
    assert!(text.contains("order-service › B"));
    assert!(text.contains("Q03   Diff 9223372036854775807"));
    let peak = locate(&next, "▼ 9223372036854775807");
    click(&mut app, (peak.0, peak.1 + 1));
    assert_eq!(app.state.result().unwrap().cursor(), 1, "first equal peak");
}

#[test]
fn chart_fallback_switching_zoom_and_text_input_do_not_change_the_selection() {
    let mut app = progress_app(&test_support::consumer_progress());
    app.state.result_mut().unwrap().select_row(20);
    for (width, height) in [(47, 12), (48, 11), (48, 12), (80, 24), (95, 30), (96, 30)] {
        let frame = draw_sized(&mut app, width, height);
        assert!(!screen(frame.backend().buffer()).contains("Queue lag"));
        assert!(!app.view.chart_available);
    }
    press(&mut app, KeyCode::Char('z'));
    for (width, height, visible) in [(73, 19, false), (74, 18, false), (74, 19, true), (95, 30, true)] {
        let frame = draw_sized(&mut app, width, height);
        assert_eq!(screen(frame.backend().buffer()).contains("Queue lag"), visible);
    }
    press(&mut app, KeyCode::Char('z'));
    let chart = draw(&mut app);
    let peak = locate(&chart, "▼ 864");
    let rows = app.view.result_rows;
    assert!(screen(chart.backend().buffer()).contains(" v  table"));
    press(&mut app, KeyCode::Char('v'));
    assert_eq!(app.view.target_at(peak.0, peak.1), None);
    let raw = draw(&mut app);
    assert!(app.view.result_rows > rows);
    assert!(!screen(raw.backend().buffer()).contains("Queue lag"));
    assert!(screen(raw.backend().buffer()).contains(" v  queue lag"));
    press(&mut app, KeyCode::Char('v'));
    press(&mut app, KeyCode::Char('p'));
    type_text(&mut app, "v");
    assert_eq!(app.state.form.optional_string("consumer_group").as_deref(), Some("v"));
    let frame = draw(&mut app);
    assert!(screen(frame.backend().buffer()).contains("order-service › OrderCreated"));
    assert_eq!(app.state.result().unwrap().cursor(), 20);
}

#[test]
fn large_results_follow_paging_scrolling_and_the_last_row() {
    let mut app = sample(|rows| {
        rows.resize(10_000, rows[0].clone());
        for (i, row) in rows.iter_mut().enumerate() {
            row.queue_id = i as i32;
            row.broker_name = "broker-a".into();
            row.diff = i as i64;
        }
    });
    let first = draw_sized(&mut app, 160, 48);
    let text = screen(first.backend().buffer());
    assert!(text.contains("1–53 / 10000 queues"));
    let column = locate(&first, "52 ▼");
    mouse(&mut app, MouseEventKind::ScrollDown, column, KeyModifiers::NONE);
    let after = draw_sized(&mut app, 160, 48);
    assert!(screen(after.backend().buffer()).contains("Q03   Diff 3"));
    let page = app.view.result_rows;
    press(&mut app, KeyCode::PageDown);
    let after = draw_sized(&mut app, 160, 48);
    assert!(screen(after.backend().buffer()).contains(&format!("Diff {}", page + 3)));
    assert_eq!(app.state.result().unwrap().cursor(), page + 3);
    press(&mut app, KeyCode::End);
    let last = draw_sized(&mut app, 160, 48);
    let text = screen(last.backend().buffer());
    assert!(text.contains("9948–10000 / 10000 queues"));
    assert!(text.contains("Q9999   Diff 9999"));
    assert_eq!(app.state.result().unwrap().cursor(), 9999);
}

#[test]
fn summaries_and_empty_groups_never_advertise_a_chart() {
    for mut app in [
        sample(Vec::clear),
        progress_app(&ConsumerProgressResult::All(Vec::new())),
    ] {
        let frame = draw(&mut app);
        let text = screen(frame.backend().buffer());
        assert!(text.contains("No rows."));
        assert!(!text.contains("Queue lag"));
        assert!(!app.view.chart_available);
        press(&mut app, KeyCode::Char('v'));
        assert!(app.state.result().unwrap().queue_chart().is_none());
    }
}

#[test]
fn queued_toggles_and_paging_use_the_updated_layout_before_redraw() {
    let mut app = progress_app(&test_support::consumer_progress());
    draw_sized(&mut app, 160, 48);
    let page = app.view.result_rows;
    press(&mut app, KeyCode::Char('v'));
    assert!(app.view.result_rows > page);
    press(&mut app, KeyCode::Char('v'));
    assert_eq!(app.view.result_rows, page);
    press(&mut app, KeyCode::Char('z'));
    press(&mut app, KeyCode::PageDown);
    let zoomed = draw_sized(&mut app, 160, 48);
    assert!(screen(zoomed.backend().buffer()).contains("Queue lag"));
    let zoom_page = app.view.result_rows;
    assert_eq!(app.state.result().unwrap().cursor(), zoom_page);
    press(&mut app, KeyCode::Esc);
    press(&mut app, KeyCode::PageUp);
    assert_eq!(app.state.result().unwrap().cursor(), zoom_page - page);
    app.handle_event(&Event::Resize(80, 24));
    press(&mut app, KeyCode::Char('z'));
    assert_eq!(app.view.result_rows, 0);
}
