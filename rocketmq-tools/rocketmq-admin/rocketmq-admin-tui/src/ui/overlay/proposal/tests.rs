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
use rocketmq_tui_protocol::ProposalParams;

use super::*;
use crate::agent::draft::Draft;
use crate::agent::proposal_panel::ProposalAction;
use crate::commands::command_catalog;
use crate::test_support::screen;

fn proposal(name: &str, fields: &[(&str, &str)]) -> ProposalPanel {
    let spec = command_catalog().into_iter().find(|spec| spec.id == name).unwrap();
    let params = ProposalParams::from_fields(
        name.parse().unwrap(),
        fields.iter().map(|(key, value)| (key.to_string(), value.to_string())),
    )
    .unwrap();
    ProposalPanel::new(
        42,
        "operator",
        "staging",
        "More queues \u{202e} for demand",
        Draft::new(&spec, &params),
    )
}

fn draft() -> ProposalPanel {
    proposal(
        "topic.update",
        &[
            ("topic", "Order_1"),
            ("target_type", "cluster"),
            ("target", "test-east"),
            ("read_queue_nums", "16"),
        ],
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
    for field in panel.params.fields() {
        assert!(pages.contains(field.name), "missing {}", field.name);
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
    expected.edit(panel.selected, "23").unwrap();
    assert!(*params == expected);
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
    panel.params.edit(0, "").unwrap();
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

fn open_editor(panel: &mut ProposalPanel, view: &mut ViewCache, name: &str) {
    let index = panel
        .params
        .fields()
        .iter()
        .position(|field| field.name == name)
        .unwrap();
    draw(panel, view);
    for _ in 0..index {
        press(panel, view, KeyCode::Tab);
    }
    press(panel, view, KeyCode::Enter);
    assert!(draw(panel, view).contains(&format!("Edit {name}")));
}

#[test]
fn credentials_and_large_bodies_stay_masked_during_and_after_entry() {
    for (command, fields, name, secret) in [
        (
            "auth.user.create",
            vec![("broker_name", "broker-a"), ("username", "orders")],
            "password",
            "private-text".to_owned(),
        ),
        (
            "producer.send_message",
            vec![("topic", "Orders")],
            "body",
            "private-text".repeat(1024),
        ),
    ] {
        let mut panel = proposal(command, &fields);
        let mut view = ViewCache::default();
        draw(&panel, &mut view);
        assert!(matches!(press(&mut panel, &view, KeyCode::F(5)), ProposalAction::None));
        assert!(draw(&panel, &mut view).contains(&format!("Complete {name}")));
        open_editor(&mut panel, &mut view, name);
        panel.paste(&secret, &view);
        let editing = draw(&panel, &mut view);
        assert!(editing.contains(theme::GLYPH_MASK));
        assert!(!editing.contains("private"));
        press(&mut panel, &view, KeyCode::Enter);
        let saved = draw(&panel, &mut view);
        assert!(saved.contains("[local] (hidden)"));
        assert!(!saved.contains("private"));
        assert_eq!(panel.params.fields()[panel.selected].value.len(), secret.len());
        preflight(&mut panel, &mut view);
    }
}

#[test]
fn every_batch_target_and_default_can_be_reviewed_and_confirmation_requires_typing_the_context() {
    let mut panel = proposal(
        "consumer.update_subscription_group_list",
        &[
            ("cluster_name", "test-east"),
            ("group_names", "Orders,Payments,Returns"),
        ],
    );
    let mut view = ViewCache::default();
    let mut pages = String::new();
    for _ in 0..12 {
        pages.push_str(&draw(&panel, &mut view));
        press(&mut panel, &view, KeyCode::PageDown);
    }
    assert!(panel.params.fields().len() > 8);
    for field in panel.params.fields() {
        assert!(pages.contains(field.name), "missing {}", field.name);
    }
    for value in [
        "1. Orders",
        "2. Payments",
        "3. Returns",
        "[default]",
        "Defaults may overwrite",
    ] {
        assert!(pages.contains(value), "missing {value} in {pages}");
    }
    preflight(&mut panel, &mut view);
    draw(&panel, &mut view);
    press(&mut panel, &view, KeyCode::F(7));
    assert!(draw(&panel, &mut view).contains("Confirm  staging"));
    panel.paste("staging", &view);
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    input(&mut panel, &view, "Orders");
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    panel.key(KeyEvent::new(KeyCode::Char('u'), KeyModifiers::CONTROL), &view);
    input(&mut panel, &view, "staging");
    assert!(matches!(
        press(&mut panel, &view, KeyCode::Enter),
        ProposalAction::Commit
    ));
}

#[test]
fn local_config_entries_accept_multiline_paste_and_ctrl_j_without_executing() {
    let mut panel = proposal("broker.config.update_apply", &[("broker_name", "broker-a")]);
    let mut view = ViewCache::default();
    open_editor(&mut panel, &mut view, "entries");
    panel.paste("first=1\r\nsecond=2", &view);
    panel.key(KeyEvent::new(KeyCode::Char('j'), KeyModifiers::CONTROL), &view);
    input(&mut panel, &view, "third=3");
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    let saved = draw(&panel, &mut view);
    for item in ["1. first=1", "2. second=2", "3. third=3"] {
        assert!(saved.contains(item), "missing {item} in {saved}");
    }
}

#[test]
fn dangerous_changes_keep_the_warning_visible_at_confirmation() {
    let mut panel = proposal(
        "auth.user.delete",
        &[("broker_name", "broker-a"), ("username", "orders")],
    );
    let mut view = ViewCache::default();
    preflight(&mut panel, &mut view);
    assert!(draw(&panel, &mut view).contains("DANGER"));
    press(&mut panel, &view, KeyCode::F(7));
    let confirmation = draw(&panel, &mut view);
    assert!(confirmation.contains("DANGER"));
    assert!(confirmation.contains("Confirm  orders"));
}

#[test]
fn safe_local_file_reads_need_a_path_and_an_explicit_confirmation() {
    let mut panel = proposal("message.dump_compaction_log", &[]);
    let mut view = ViewCache::default();
    draw(&panel, &mut view);
    assert!(matches!(press(&mut panel, &view, KeyCode::F(5)), ProposalAction::None));
    assert!(draw(&panel, &mut view).contains("Complete file"));
    open_editor(&mut panel, &mut view, "file");
    panel.paste("logs/a.log", &view);
    press(&mut panel, &view, KeyCode::Enter);
    assert!(draw(&panel, &mut view).contains("[local] logs/a.log"));
    assert!(matches!(
        press(&mut panel, &view, KeyCode::F(5)),
        ProposalAction::Preflight(_)
    ));
    panel.ready(vec!["Read local file".to_owned()]);
    assert!(draw(&panel, &mut view).contains("F7"));
    press(&mut panel, &view, KeyCode::F(7));
    assert!(draw(&panel, &mut view).contains("Confirm  staging"));
    assert!(matches!(press(&mut panel, &view, KeyCode::Enter), ProposalAction::None));
    input(&mut panel, &view, "staging");
    assert!(matches!(
        press(&mut panel, &view, KeyCode::Enter),
        ProposalAction::Commit
    ));
}

#[test]
fn empty_forms_skip_navigation_but_never_skip_confirmation() {
    let mut spec = command_catalog()
        .into_iter()
        .find(|spec| spec.id == "export.metadata_rocksdb")
        .unwrap();
    spec.args.clear();
    let params = ProposalParams::from_fields(spec.id.parse().unwrap(), []).unwrap();
    let mut panel = ProposalPanel::new(42, "operator", "staging", "Review", Draft::new(&spec, &params));
    let mut view = ViewCache::default();
    assert!(!draw(&panel, &mut view).contains("Tab"));
    for code in [KeyCode::Tab, KeyCode::BackTab, KeyCode::Enter, KeyCode::F(7)] {
        assert!(matches!(press(&mut panel, &view, code), ProposalAction::None));
    }
    assert!(matches!(panel.step, Step::Draft));
}
