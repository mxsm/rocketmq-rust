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

#[test]
fn pulse_workspace_preserves_the_selection_and_focus_in_both_palettes() {
    let mut state = settled();
    state.toggle_motion();
    for depth in [ColorDepth::TrueColor, ColorDepth::Indexed] {
        let mut view = ViewCache::new(depth);
        let expected = |rgb| match depth {
            ColorDepth::TrueColor => rgb,
            ColorDepth::Indexed => theme::to_indexed(rgb),
        };
        let terminal = draw(&mut state, &mut view, 120, 36);
        let buffer = terminal.backend().buffer();
        assert_eq!(buffer[(0, 2)].fg, expected(Color::Rgb(34, 211, 238)));
        assert_eq!(buffer[(0, 2)].bg, expected(Color::Rgb(8, 13, 24)));
        let selected = find(buffer, "▌").unwrap();
        assert_eq!(buffer[selected].fg, expected(Color::Rgb(168, 85, 247)));
        assert_eq!(buffer[selected].bg, expected(theme::SELECTION));
        assert_eq!(view.target_at(selected.0, selected.1), Some(HitTarget::TreeRow(1)));
        let text = screen(buffer);
        for cue in ["▸ Commands", "├─○ List Topics", "○ SAFE", "▶ Run  Ctrl+R", "COMMANDS"] {
            assert!(text.contains(cue), "missing {cue} in\n{text}");
        }
        if depth == ColorDepth::Indexed {
            assert!(buffer
                .content
                .iter()
                .all(|cell| !matches!(cell.fg, Color::Rgb(..)) && !matches!(cell.bg, Color::Rgb(..))));
        }
    }
}

#[test]
fn pulse_category_cursor_does_not_mark_another_command_for_execution() {
    let mut state = settled();
    state.move_tree_cursor(-1);
    assert!(matches!(state.focused_tree_item(), Some(CommandTreeItem::Category(_))));
    let mut view = ViewCache::default();
    let terminal = draw(&mut state, &mut view, 120, 36);
    let buffer = terminal.backend().buffer();
    let text = screen(buffer);
    assert!(text.contains("→▾ Topic"));
    assert_eq!(text.matches('▌').count(), 1);
    let (x, y) = find(buffer, "▌├─○ List Topics").unwrap();
    assert_eq!(buffer[(x, y)].bg, theme::SELECTION);
    assert_eq!(view.target_at(x, y), Some(HitTarget::TreeRow(1)));
    assert_eq!(state.selected_command().id, "topic.list");
}

#[test]
fn pulse_minimum_screen_preserves_nameserver_status_risk_and_action() {
    let mut state = settled();
    select(&mut state, "consumer.delete_subscription_group");
    state.focus = FocusArea::Args;
    state.toggle_motion();
    state.set_mouse_capture(false);
    let mut view = ViewCache::default();
    for (width, height) in [(48, 12), (79, 24), (80, 24), (95, 30), (96, 30), (160, 48)] {
        let terminal = draw(&mut state, &mut view, width, height);
        let buffer = terminal.backend().buffer();
        let text = screen(buffer);
        let mut header = text.lines().next().unwrap().split_whitespace();
        assert_eq!(header.next() == Some("◆"), width < 80);
        assert_eq!(header.next(), Some("Rocketmq-rust"));
        assert_eq!(header.next(), Some("NameServer"));
        for part in ["127.0.0.1:9876", "ready", "▲ DANGEROUS", "Run…"] {
            assert!(text.contains(part), "missing {part} in\n{text}");
        }
        for (label, target) in [("NameServer", HitTarget::Namesrv), ("Run…", HitTarget::RunButton)] {
            let (x, y) = find(buffer, label).unwrap();
            assert_eq!(view.target_at(x, y), Some(target));
        }
    }
    state.execution = CommandExecutionState::Running {
        execution_id: 7,
        command_id: "consumer.delete_subscription_group".into(),
    };
    let terminal = draw(&mut state, &mut view, 48, 12);
    let text = screen(terminal.backend().buffer());
    assert!(text.lines().take(2).any(|line| line.contains("running")), "{text}");
    assert!(text.contains("■ Cancel"), "{text}");
}

#[test]
fn pulse_selection_and_peak_have_non_color_cues() {
    let mut state = settled();
    state.toggle_motion();
    succeeded(&mut state, table(5, 3));
    state.focus = FocusArea::Result;
    let mut view = ViewCache::default();
    let terminal = draw(&mut state, &mut view, 120, 36);
    let buffer = terminal.backend().buffer();
    let (x, y) = find(buffer, "value-0-0").unwrap();
    assert_eq!(buffer[(x - 1, y)].symbol(), "▸");
    assert_eq!(view.target_at(x - 1, y), Some(HitTarget::ResultRow(0)));

    state.show_help = true;
    let terminal = draw(&mut state, &mut view, 120, 36);
    let buffer = terminal.backend().buffer();
    let marker = find(buffer, "▼ peak").unwrap();
    assert_eq!(buffer[marker].fg, Color::Rgb(251, 191, 36));
}
