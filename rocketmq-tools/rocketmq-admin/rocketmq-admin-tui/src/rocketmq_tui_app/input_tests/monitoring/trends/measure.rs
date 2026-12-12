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

fn paint(terminal: &mut Terminal<TestBackend>, app: &mut RocketmqTuiApp) {
    terminal
        .draw(|frame| crate::ui::render(frame, &mut app.state, &mut app.view))
        .unwrap();
}

/// Keep terminal allocation and fixture publication out of repeated frame timings.
/// Use the same build profile on both revisions. Timings are diagnostic, not assertions.
#[test]
#[ignore = "local 160x48 redraw benchmark"]
fn measure_pulse_rendering() {
    let mut terminal = Terminal::new(TestBackend::new(160, 48)).unwrap();
    for rows in [48, 10_000] {
        let mut app = app();
        app.state.set_focus(FocusArea::Result);
        let start = Instant::now();
        show_table(&mut app, rows, 8);
        let prepare_us = start.elapsed().as_micros();
        let start = Instant::now();
        paint(&mut terminal, &mut app);
        let first_us = start.elapsed().as_micros();
        let start = Instant::now();
        for step in 0..100 {
            let before = app.state.result().unwrap().cursor();
            press(
                &mut app,
                if (step / (rows - 1)) % 2 == 0 {
                    KeyCode::Down
                } else {
                    KeyCode::Up
                },
            );
            assert_ne!(app.state.result().unwrap().cursor(), before);
            app.state.advance_animation();
            paint(&mut terminal, &mut app);
        }
        let moves_us = start.elapsed().as_micros();
        for _ in 0..(21 * FRAMES_PER_SECOND) {
            app.state.advance_animation();
        }
        app.take_frame_due();
        let start = Instant::now();
        let mut idle_draws = 0;
        for _ in 0..240 {
            app.state.advance_animation();
            if app.take_frame_due() {
                paint(&mut terminal, &mut app);
                idle_draws += 1;
            }
        }
        let idle_us = start.elapsed().as_micros();
        assert_eq!(idle_draws, 0);
        println!("rows={rows} visible={} prepare_us={prepare_us} first_us={first_us} moves=100 moves_us={moves_us} idle_ticks=240 idle_draws={idle_draws} idle_us={idle_us}", app.view.result_rows);
    }

    let mut app = setup();
    let sender = start(&mut app, 1);
    let mut history = History::new(MonitorOptions {
        rounds: 60,
        max_events: 4096,
        ..test_support::monitoring_options()
    });
    let mut sequence = 0;
    for round in 1..=60 {
        for index in 0..64 {
            let event = lag(
                round,
                &format!("group-{index}"),
                "orders",
                i64::from(round * 10 + index),
            );
            sequence += 1;
            history.observe(&sender, sequence, MonitoringProgress::from(&event));
        }
        sequence += 1;
        history.observe(&sender, sequence, MonitoringProgress::from(&end(round)));
    }
    app.refresh_monitoring();
    let history = app.state.lag_history().unwrap();
    assert_eq!(history.series().len(), 64);
    assert_eq!(history.samples(0).values().len(), 60);
    let history_bytes = history.retained_bytes();
    paint(&mut terminal, &mut app);
    locate(&terminal, "Lag history");
    let start = Instant::now();
    for _ in 0..100 {
        app.state.advance_animation();
        paint(&mut terminal, &mut app);
    }
    let fixed_us = start.elapsed().as_micros();
    println!("series=64 rounds=60 history_bytes={history_bytes} fixed_frames=100 fixed_us={fixed_us}");
}
