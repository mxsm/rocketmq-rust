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

use crossterm::event::{KeyCode, KeyEvent, KeyEventKind, KeyModifiers};
use ratatui::{backend::TestBackend, Terminal};
use rocketmq_tui_protocol::{ProposalTarget, TopicProposalParams};

use super::*;
use crate::agent::proposal_panel::ProposalAction;
use crate::test_support::screen;

fn draft() -> ProposalPanel {
    ProposalPanel::new(
        42,
        "operator",
        "staging",
        "More queues \u{202e} for demand",
        TopicProposalParams {
            topic: Some("Order_1".to_owned()),
            target_type: Some(ProposalTarget::Cluster),
            target: Some("test-east".to_owned()),
            read_queue_nums: Some(16),
            ..Default::default()
        },
    )
}

fn draw(panel: &ProposalPanel, view: &mut ViewCache) -> String {
    let mut terminal = Terminal::new(TestBackend::new(48, 12)).unwrap();
    terminal
        .draw(|frame| {
            let area = frame.area();
            paint_proposal(frame, area, panel, view);
        })
        .unwrap();
    screen(terminal.backend().buffer())
}

fn press(panel: &mut ProposalPanel, view: &ViewCache, code: KeyCode) -> ProposalAction {
    panel.key(KeyEvent::new(code, KeyModifiers::NONE), view)
}

fn input(panel: &mut ProposalPanel, view: &ViewCache, text: &str) {
    for c in text.chars() {
        assert!(matches!(press(panel, view, KeyCode::Char(c)), ProposalAction::None));
    }
}

fn preflight(panel: &mut ProposalPanel, view: &mut ViewCache) {
    draw(panel, view);
    assert!(matches!(
        press(panel, view, KeyCode::F(5)),
        ProposalAction::Preflight(_)
    ));
    draw(panel, view);
    panel.ready(vec!["broker-a 8 → 16".into(), "broker-b 4 → 16".into()]);
}

#[test]
fn a_narrow_window_can_review_every_value_and_every_broker() {
    let mut panel = draft();
    let mut view = ViewCache::default();
    preflight(&mut panel, &mut view);
    let changes = draw(&panel, &mut view);
    for value in ["broker-a 8 → 16", "broker-b 4 → 16", "F7", "F9", "PgUp/Dn"] {
        assert!(changes.contains(value), "missing {value} in {changes}");
    }

    press(&mut panel, &view, KeyCode::Home);
    let mut pages = String::new();
    for _ in 0..6 {
        pages.push_str(&draw(&panel, &mut view));
        press(&mut panel, &view, KeyCode::PageDown);
    }
    assert!(!pages.contains('\u{202e}'));
    for value in [
        "Agent proposal",
        "e_42",
        "operator",
        "staging",
        "Agent reason",
        "More queues",
        "test-east",
        "(omitted)",
    ] {
        assert!(pages.contains(value), "missing {value} in {pages}");
    }
    for field in FIELDS {
        assert!(pages.contains(field.name()), "missing {}", field.name());
    }
}

#[test]
fn editing_discards_review_and_preserves_unspecified_fields() {
    let mut panel = draft();
    let mut view = ViewCache::default();
    preflight(&mut panel, &mut view);
    draw(&panel, &mut view);
    for _ in 0..3 {
        press(&mut panel, &view, KeyCode::Tab);
    }
    assert!(draw(&panel, &mut view).contains("read_queue_nums"));
    assert!(matches!(
        press(&mut panel, &view, KeyCode::Enter),
        ProposalAction::Invalidate
    ));
    panel.ready(vec!["late response".into()]);
    assert!(draw(&panel, &mut view).contains("Edit read_queue_nums"));
    let clear = KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL);
    panel.key(clear, &view);
    input(&mut panel, &view, "0");
    press(&mut panel, &view, KeyCode::Enter);
    assert!(draw(&panel, &mut view).contains("Invalid read_queue_nums"));
    panel.key(clear, &view);
    input(&mut panel, &view, "23");
    press(&mut panel, &view, KeyCode::Enter);

    let saved = draw(&panel, &mut view);
    assert!(!saved.contains("late response"));
    assert!(matches!(press(&mut panel, &view, KeyCode::F(7)), ProposalAction::None));
    let ProposalAction::Preflight(params) = press(&mut panel, &view, KeyCode::F(5)) else {
        panic!("edited draft needs a fresh preflight");
    };
    let mut expected = draft().params;
    expected.read_queue_nums = Some(23);
    assert_eq!(params, expected);
}

#[test]
fn only_the_displayed_preflight_and_exact_topic_can_request_a_commit_once() {
    let mut panel = draft();
    let mut view = ViewCache::default();
    preflight(&mut panel, &mut view);
    press(&mut panel, &view, KeyCode::F(7));
    assert!(draw(&panel, &mut view).contains("Review all changes"));
    press(&mut panel, &view, KeyCode::F(7));
    input(&mut panel, &view, "Order_1");
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    assert!(draw(&panel, &mut view).contains("Type the topic name"));

    input(&mut panel, &view, "confirm");
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    panel.key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL), &view);
    input(&mut panel, &view, "Order_1");
    let mut held = KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE);
    held.kind = KeyEventKind::Repeat;
    assert!(matches!(panel.key(held, &view), ProposalAction::None));
    view.invalidate_layout();
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    draw(&panel, &mut view);
    assert!(matches!(
        press(&mut panel, &view, KeyCode::Enter),
        ProposalAction::Commit
    ));
    draw(&panel, &mut view);
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
}

#[test]
fn incomplete_proposals_must_be_filled_before_preflight_and_stale_keys_do_nothing() {
    let mut panel = draft();
    panel.params.topic = None;
    let mut view = ViewCache::default();
    draw(&panel, &mut view);
    assert!(matches!(press(&mut panel, &view, KeyCode::F(5)), ProposalAction::None));
    assert!(draw(&panel, &mut view).contains("Complete topic"));
    press(&mut panel, &view, KeyCode::Enter);
    draw(&panel, &mut view);
    input(&mut panel, &view, "Order_2");
    press(&mut panel, &view, KeyCode::Enter);
    draw(&panel, &mut view);
    assert!(matches!(press(&mut panel, &view, KeyCode::F(6)), ProposalAction::Next));
    panel = draft();
    panel.id += 1;
    assert!(matches!(press(&mut panel, &view, KeyCode::F(9)), ProposalAction::None));
    draw(&panel, &mut view);
    assert!(matches!(
        press(&mut panel, &view, KeyCode::F(9)),
        ProposalAction::Reject
    ));
}
