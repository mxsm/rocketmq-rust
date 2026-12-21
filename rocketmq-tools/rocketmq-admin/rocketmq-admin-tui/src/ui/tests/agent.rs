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

use super::draw;
use super::find;
use super::screen;
use super::settled;
use super::AppState;
use super::ToastLevel;
use super::ViewCache;
use crate::agent::session::Panel;
use crate::agent::session::Status;

fn pending() -> Status {
    Status::Pairing {
        short_code: "014728".to_owned(),
    }
}

#[test]
fn agent_stop_key_is_lit_from_the_first_frame() {
    let mut state = AppState::new(None);
    state.agent = Some(Panel::fixture("my-session", "production", Status::Paired, false));
    let terminal = draw(&mut state, &mut ViewCache::default(), 80, 24);
    let buffer = terminal.backend().buffer();
    for label in ["Agent paired", "F8", "Revoke"] {
        let cell = &buffer[find(buffer, label).unwrap()];
        assert_ne!(cell.fg, cell.bg);
    }
}

#[test]
fn agent_footer_keeps_status_and_stop_visible_without_opening_a_review() {
    for (width, height) in [(80, 24), (120, 36)] {
        let mut state = settled();
        let mut view = ViewCache::default();
        for (status, label, stop) in [
            (Status::Listening, "Agent listening", None),
            (pending(), "Agent pending", Some("Reject")),
            (Status::Paired, "Agent paired", Some("Revoke")),
            (Status::Disabled, "Agent disabled", None),
        ] {
            state.agent = Some(Panel::fixture("my-session", "production", status, false));
            let terminal = draw(&mut state, &mut view, width, height);
            let text = screen(terminal.backend().buffer());
            let footer = text.lines().last().unwrap();
            for hint in [label, "F1", "Help", "F6"] {
                assert!(footer.contains(hint), "{footer}");
            }
            assert_eq!(footer.contains("F8"), stop.is_some());
            if let Some(action) = stop {
                assert!(footer.contains(action), "{footer}");
            }
            assert!(!text.contains("014728"));
            assert!(!text.contains("Approve"));
            assert!(!view.agent_review_drawn);
        }
    }
}

#[test]
fn agent_review_fits_full_identifiers_and_leading_zeroes_without_toast_overlap() {
    let alias = "a".repeat(64);
    let context = "c".repeat(64);
    let mut state = settled();
    state.agent = Some(Panel::fixture(&alias, &context, pending(), true));
    state.notify(ToastLevel::Warning, "Another notification");
    let mut view = ViewCache::default();
    for (width, height) in [(80, 12), (80, 24), (120, 36)] {
        let terminal = draw(&mut state, &mut view, width, height);
        let text = screen(terminal.backend().buffer());
        for label in [
            alias.as_str(),
            context.as_str(),
            "Query only",
            "No writes",
            "MCP host",
            "014728",
            "F7",
            "Approve",
            "F8",
            "Reject",
            "Esc",
        ] {
            assert!(text.contains(label), "{text}");
        }
        assert!(!text.contains("Another notification"));
        assert!(view.agent_review_drawn);
        view.invalidate_layout();
        assert!(!view.agent_review_drawn);
    }
}

#[test]
fn clipping_an_identifier_or_showing_another_overlay_withholds_approval() {
    let mut state = settled();
    let mut view = ViewCache::default();
    state.agent = Some(Panel::fixture("demo", &"p".repeat(64), pending(), true));
    for (width, height, help) in [(79, 24, false), (80, 11, false), (80, 24, true)] {
        state.show_help = false;
        draw(&mut state, &mut view, 80, 24);
        assert!(view.agent_review_drawn);
        state.show_help = help;
        let terminal = draw(&mut state, &mut view, width, height);
        let text = screen(terminal.backend().buffer());
        assert!(text.contains("Reject"), "{text}");
        assert!(!text.contains("014728"));
        assert!(!text.contains("Approve"));
        assert!(!view.agent_review_drawn);
    }
}

#[test]
fn paired_session_offers_revocation_without_a_second_approval() {
    let mut state = settled();
    let mut view = ViewCache::default();
    state.agent = Some(Panel::fixture("demo", "production", Status::Paired, true));
    let terminal = draw(&mut state, &mut view, 80, 24);
    let text = screen(terminal.backend().buffer());
    assert!(text.contains("Agent paired"));
    assert!(text.contains("Revoke"));
    assert!(!text.contains("Approve"));
    assert!(!view.agent_review_drawn);
}
