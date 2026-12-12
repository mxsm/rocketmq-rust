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

//! Compare result input with the cells rendered by the last frame.

use super::*;
use crate::ui::HitTarget;
use crate::view_model::KeyValueViewModel;
use crate::view_model::OperationSummaryViewModel;

fn table_app(rows: usize) -> RocketmqTuiApp {
    let mut app = app();
    show_table(&mut app, rows, 3);
    app.state.set_focus(FocusArea::Result);
    app
}

#[test]
fn page_keys_advance_a_full_grid_of_rendered_rows() {
    let mut app = table_app(100);
    for (width, height) in [(120, 36), (48, 12), (95, 30), (96, 30)] {
        let terminal = draw_sized(&mut app, width, height);
        let (x, y) = locate(&terminal, "cell-0-0");
        let page = usize::from(height - 2 - y); // Bottom border and key bar.
        assert_eq!(app.view.result_rows, page);

        press(&mut app, KeyCode::PageDown);
        let next = draw_sized(&mut app, width, height);
        let result = app.state.result().unwrap();
        assert_eq!((result.top(), result.cursor()), (page, page));
        assert_eq!(locate(&next, &format!("cell-{page}-0")), (x, y));
        press(&mut app, KeyCode::PageUp);
        let result = app.state.result().unwrap();
        assert_eq!((result.top(), result.cursor()), (0, 0));
    }
}

#[test]
fn page_keys_respect_navigation_queued_before_the_next_draw() {
    let mut app = table_app(73);
    draw_sized(&mut app, 48, 12);
    assert_eq!(app.view.result_rows, 1);
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::PageDown);
    let terminal = draw_sized(&mut app, 48, 12);
    assert_eq!(app.state.result().unwrap().cursor(), 2);
    locate(&terminal, "cell-2-0");

    draw(&mut app);
    let rows = app.view.result_rows;
    press(&mut app, KeyCode::End);
    press(&mut app, KeyCode::PageUp);
    let terminal = draw(&mut app);
    let result = app.state.result().unwrap();
    assert_eq!((result.top(), result.cursor()), (73 - 2 * rows, 72 - rows));
    locate(&terminal, &format!("cell-{}-0", result.cursor()));
    press(&mut app, KeyCode::PageDown);
    press(&mut app, KeyCode::PageDown);
    draw(&mut app);
    let result = app.state.result().unwrap();
    assert_eq!((result.top(), result.cursor()), (73 - rows, 72));
}

#[test]
fn first_and_last_clicks_follow_the_drawn_rows_after_resize_zoom_and_wheel() {
    let mut app = table_app(100);
    for (width, height) in [(160, 48), (95, 30), (96, 30), (80, 24), (48, 12)] {
        for zoom in [false, true] {
            if app.state.result_zoom != zoom {
                press(&mut app, KeyCode::Char('z'));
            }
            press(&mut app, KeyCode::Home);
            let terminal = draw_sized(&mut app, width, height);
            let first = locate(&terminal, "cell-0-0");
            mouse(&mut app, MouseEventKind::ScrollDown, first, KeyModifiers::NONE);
            let terminal = draw_sized(&mut app, width, height);
            let (x, y) = locate(&terminal, "column-0");
            assert_eq!(app.view.target_at(x, y), Some(HitTarget::Result));
            assert_eq!(locate(&terminal, "cell-3-0"), (x, y + 1));
            let last = 3 + usize::from(height - 3 - (y + 1));
            let bottom = locate(&terminal, &format!("cell-{last}-0"));
            assert_eq!(bottom, (x, height - 3));
            assert_eq!(app.view.target_at(width - 1, bottom.1), Some(HitTarget::Result));
            if last != 3 {
                click(&mut app, bottom);
                assert_eq!(app.state.result().unwrap().cursor(), last);
                click(&mut app, first);
            }
            assert_eq!(app.state.result().unwrap().cursor(), 3);
            assert_eq!(app.state.overlay(), Overlay::None);
        }
    }
}

#[test]
fn stale_targets_and_page_sizes_expire_on_resize_and_when_hidden() {
    let mut app = table_app(100);
    let old_row = locate(&draw(&mut app), "cell-2-0");
    app.handle_event(&Event::Resize(80, 24));
    click(&mut app, old_row);
    assert_eq!(app.state.result().unwrap().cursor(), 0);
    for (width, height) in [(47, 12), (48, 11)] {
        draw(&mut app);
        draw_sized(&mut app, width, height);
        assert_eq!(app.view.result_rows, 0);
        assert_eq!(app.view.target_at(old_row.0, old_row.1), None);
        press(&mut app, KeyCode::PageDown);
        assert_eq!(app.state.result().unwrap().cursor(), 0);
    }
    draw(&mut app);
    press(&mut app, KeyCode::Esc);
    draw_sized(&mut app, 95, 30);
    assert_eq!(app.view.result_rows, 0);
    assert!(!matches!(
        app.view.target_at(old_row.0, old_row.1),
        Some(HitTarget::ResultRow(_))
    ));
}

#[test]
fn running_and_revealing_results_only_expose_painted_rows() {
    let mut app = table_app(50);
    let original = draw(&mut app);
    let (x, y) = locate(&original, "cell-4-0");
    app.state.execution = CommandExecutionState::Running {
        execution_id: 2,
        command_id: "topic.list".into(),
    };
    draw(&mut app);
    assert_eq!(app.view.result_rows, 0);
    assert_eq!(app.view.target_at(x, y), Some(HitTarget::Result));
    mouse(&mut app, MouseEventKind::ScrollDown, (x, y), KeyModifiers::NONE);
    assert_eq!(app.state.result().unwrap().cursor(), 0);

    app.state.execution = CommandExecutionState::Succeeded {
        execution_id: 2,
        command_id: "topic.list".into(),
    };
    let revealing = draw(&mut app);
    assert_eq!(locate(&revealing, "cell-3-0"), (x, y - 1));
    assert!(find(revealing.backend().buffer(), "cell-4-0").is_none());
    assert_eq!(app.view.target_at(x, y), Some(HitTarget::Result));
    let next = draw(&mut app);
    assert_eq!(locate(&next, "cell-4-0"), (x, y));
    assert_eq!(app.view.target_at(x, y), Some(HitTarget::ResultRow(4)));
}

#[test]
fn empty_space_and_overlays_never_select_hidden_rows() {
    let mut app = table_app(100);
    let cell = locate(&draw(&mut app), "cell-3-0");
    press(&mut app, KeyCode::F(1));
    draw(&mut app);
    assert!(matches!(
        app.view.target_at(cell.0, cell.1),
        Some(HitTarget::Overlay | HitTarget::Backdrop)
    ));
    click(&mut app, cell);
    assert_eq!(app.state.result().unwrap().cursor(), 0);
    if app.state.show_help {
        press(&mut app, KeyCode::Esc);
    }
    for rows in [2, 0] {
        show_table(&mut app, rows, 3);
        let terminal = draw(&mut app);
        assert_eq!(app.view.target_at(cell.0, cell.1), Some(HitTarget::Result));
        if rows == 0 {
            let empty = locate(&terminal, "No rows.");
            assert_eq!(app.view.target_at(empty.0, empty.1), Some(HitTarget::Result));
            click(&mut app, empty);
            assert_eq!(app.state.overlay(), Overlay::None);
        }
    }
    ctrl(&mut app, 'l');
    draw(&mut app);
    assert_eq!(app.view.result_rows, 0);
}

#[test]
fn documents_keep_their_full_width_and_key_values_keep_a_header() {
    let mut app = table_app(1);
    let text = "abcdefgh".repeat(9);
    let plain = CommandResultViewModel::Text {
        title: "Text".into(),
        body: text.clone(),
    };
    let json = CommandResultViewModel::Json {
        title: "JSON".into(),
        body: format!(r#""{text}""#),
    };
    let summary = CommandResultViewModel::OperationSummary(OperationSummaryViewModel {
        title: "Summary".into(),
        success_count: 1,
        failure_count: 0,
        targets: vec![text],
        errors: vec![],
    });
    // The summary wraps at the space after the success mark, then splits the long target.
    for (model, before, after) in [(plain, 2, 1), (json, 1, 2), (summary, 6, 4)] {
        app.state.set_result(model, ResultTone::Normal);
        let terminal = draw_sized(&mut app, 48, 24);
        let (x, y) = locate(&terminal, "abcdefgh");
        assert_eq!(app.view.target_at(x, y), Some(HitTarget::Result));
        let result = app.state.result().unwrap();
        assert_eq!(result.row_count(), before);
        let wrapped = before > after;
        assert_eq!(result.wraps(), wrapped);
        if wrapped {
            let full = result.row(before - 2).unwrap();
            assert_eq!(full.end - full.start, 44);
        }
        press(&mut app, KeyCode::Char('w'));
        press(&mut app, KeyCode::Right);
        draw_sized(&mut app, 48, 24);
        let result = app.state.result().unwrap();
        assert_eq!(result.wraps(), !wrapped);
        assert_eq!(result.column(), if wrapped { 8 } else { 0 });
        assert_eq!(result.row_count(), after);
        if !wrapped {
            assert_eq!(result.row(0).unwrap().end, 44);
        }
    }
    app.state.set_result(
        CommandResultViewModel::KeyValue(KeyValueViewModel {
            title: "Properties".into(),
            rows: vec![("brokerName".into(), "broker-a".into())],
        }),
        ResultTone::Normal,
    );
    let terminal = draw_sized(&mut app, 48, 24);
    let (x, y) = locate(&terminal, "Key");
    assert_eq!(locate(&terminal, "brokerName"), (x, y + 1));
    assert_eq!(app.view.target_at(x, y + 1), Some(HitTarget::ResultRow(0)));
}
