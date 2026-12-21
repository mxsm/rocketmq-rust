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

use rocketmq_admin_core::diagnostics::{
    CandidateOutput, Coverage, Data, Observer as _, PlanOutput, Report, Scope, Status,
};
use rocketmq_admin_core::read_client_adapter::inspect::Choice;
use rocketmq_admin_core::read_client_adapter::offset_plan::{Blocker, QueuePreview};

use super::*;
use crate::inspection::{Observer, Prompt};
use crate::test_support::screen;

fn preview(blocked: bool) -> Report {
    let queue = QueuePreview {
        broker: "private-master".into(),
        queue_id: 3,
        master_fingerprint: Some("private-proof".into()),
        conditional: Some("supported"),
        source: "committed",
        pending_reset: Some(false),
        observed: Some(7),
        current: Some(7),
        minimum: Some(0),
        maximum: Some(12),
        minimum_timestamp_millis: None,
        raw_candidate: 3,
        effective: (!blocked).then_some(3),
        delta: (!blocked).then_some(-4),
        forward_blocked: false,
        action: if blocked { "blocked" } else { "rewind" },
        blocker: blocked.then_some(Blocker::MissingProof),
    };
    let plan = PlanOutput {
        expected_cluster: "private-cluster".into(),
        rewind_to: "2026-01-01T01:00:00+01:00".into(),
        utc: "2026-01-01T00:00:00Z".into(),
        timestamp_millis: "1767225600000".into(),
        eligible: !blocked,
        remote_writes: 0,
        rewind_queues: usize::from(!blocked),
        skipped_queues: 0,
        blocked_queues: usize::from(blocked),
        impact_offsets: (!blocked).then(|| "4".into()),
        queues: vec![queue],
        saved_review: None,
    };
    Report {
        status: if blocked { Status::Blocked } else { Status::Planned },
        scope: Scope {
            context: Some("east".into()),
            group: Some("private-group".into()),
            topic: Some("private-topic".into()),
            ..Scope::default()
        },
        coverage: Coverage {
            expected_sources: Some(1),
            observed_sources: Some(1),
            truncated: false,
        },
        data: Data::Plan(Box::new(plan)),
        failures: vec![],
        warnings: vec![],
        output_closed: false,
    }
}

fn show_plan(app: &mut RocketmqTuiApp, report: &Report) {
    app.state.context_name = Some("east".into());
    app.apply_action(Action::CommandStarted {
        execution_id: 9,
        command_id: "plan.offset".into(),
    });
    app.show_completed_result(
        9,
        "plan.offset".into(),
        CommandResultViewModel::diagnostic("Plan Offset", report),
    );
    app.state.set_focus(FocusArea::Result);
    draw(app);
}

#[test]
fn only_an_explicit_local_copy_fills_the_dangerous_form_and_still_requires_confirmation() {
    let mut app = app();
    select(&mut app, "plan.offset");
    app.state.form.set_value("group", "draft-edited-after-preview".into());
    show_plan(&mut app, &preview(false));
    assert_eq!(app.state.selected_command().id, "plan.offset");
    draw_sized(&mut app, 40, 10);
    press(&mut app, KeyCode::Char('P'));
    assert_eq!(app.state.selected_command().id, "plan.offset");
    draw(&mut app);
    app.view.visible_rewind = Some(8);
    press(&mut app, KeyCode::Char('P'));
    assert_eq!(app.state.selected_command().id, "plan.offset");
    draw(&mut app);
    press(&mut app, KeyCode::Char('P'));
    assert_eq!(app.state.selected_command().id, "offset.reset_by_time");
    assert_eq!(app.state.form.raw_value("group"), Some("private-group"));
    assert_eq!(app.state.form.raw_value("topic"), Some("private-topic"));
    assert_eq!(app.state.form.raw_value("timestamp"), Some("1767225600000"));
    assert_eq!(app.state.focus, FocusArea::Args);
    assert!(app.running_task.is_none() && app.confirmation.is_none());
    assert!(matches!(
        app.state.execution,
        CommandExecutionState::Succeeded { execution_id: 9, .. }
    ));
    press(&mut app, KeyCode::F(5));
    assert!(
        matches!(&app.state.execution, CommandExecutionState::Confirming {command_id, expected, ..}
        if command_id == "offset.reset_by_time" && expected == "private-group")
    );
    assert!(app.state.confirm_input.is_empty() && app.running_task.is_none());
    press(&mut app, KeyCode::Esc);
    assert!(app.running_task.is_none());
}

#[test]
fn missing_proof_partial_results_and_existing_reset_edits_are_never_copied_over() {
    let mut app = app();
    select(&mut app, "plan.offset");
    let blocked = preview(true);
    let mut incomplete = preview(false);
    incomplete.coverage.observed_sources = Some(0);
    for report in [&blocked, &incomplete] {
        show_plan(&mut app, report);
        assert!(app.state.result().unwrap().rewind.is_none());
        press(&mut app, KeyCode::Char('P'));
        assert_eq!(app.state.selected_command().id, "plan.offset");
    }
    show_plan(&mut app, &preview(false));
    app.state.context_name = Some("different".into());
    press(&mut app, KeyCode::Char('P'));
    assert_eq!(app.state.selected_command().id, "plan.offset");
    select(&mut app, "offset.reset_by_time");
    app.state.form.set_value("topic", "existing".into());
    select(&mut app, "plan.offset");
    show_plan(&mut app, &preview(false));
    press(&mut app, KeyCode::Char('P'));
    assert_eq!(app.state.selected_command().id, "plan.offset");
    select(&mut app, "offset.reset_by_time");
    assert_eq!(app.state.form.raw_value("topic"), Some("existing"));
}

#[cfg(feature = "agent-control")]
#[test]
fn plan_summary_keeps_unknown_impact_distinct_and_omits_the_reset_intent() {
    for blocked in [true, false] {
        let report = preview(blocked);
        let summary = crate::agent::projection::diagnostic("plan.offset", &report).unwrap();
        let wire = serde_json::to_value(summary).unwrap();
        assert_eq!(wire["eligible"], !blocked);
        assert_eq!(wire["remote_writes"], 0);
        assert_eq!(wire["impact_offsets"].as_str(), (!blocked).then_some("4"));
        assert_eq!(wire["status"], if blocked { "blocked" } else { "planned" });
        assert!(!wire.to_string().contains("private-") && !wire.to_string().contains("17672256"));
    }
}

fn candidates() -> Vec<CandidateOutput> {
    (1..=6)
        .map(|number| CandidateOutput {
            number,
            label: format!("msg-{number:02}"),
            broker: "broker-a".into(),
            queue: 3,
            offset: (number * 7).to_string(),
            stored_at: "2026-01-01T00:00:00Z".into(),
        })
        .collect()
}

#[tokio::test]
async fn only_the_visible_choice_is_accepted_and_navigation_does_not_edit_the_underlying_form() {
    let mut app = app();
    select(&mut app, "inspect.message");
    app.state.set_focus(FocusArea::Args);
    let original = app.state.form.clone();
    app.apply_action(Action::CommandStarted {
        execution_id: 4,
        command_id: "inspect.message".into(),
    });
    let observer = Observer(Some(Prompt::new(4, app.inspection_tx.clone())));
    let mut choice = std::pin::pin!(observer.choose(candidates()));
    let picker = tokio::select! {
        picker = app.inspection_rx.recv() => picker.unwrap(),
        _ = &mut choice => panic!("selected without the operator"),
    };
    app.show_candidates(picker);
    app.state.inspection.as_mut().unwrap().rows[0].broker = "a-very-long-broker-name-at-the-edge".into();
    draw_sized(&mut app, 40, 10);
    press(&mut app, KeyCode::Enter);
    assert!(app.state.inspection.is_some());
    app.handle_event(&Event::Paste("secret".into()));
    press(&mut app, KeyCode::F(5));
    let page = screen(draw_sized(&mut app, 48, 12).backend().buffer());
    assert!(page.contains("Select message") && page.contains("msg-01") && !page.contains("secret"));
    assert!(page.contains("Left/Right") && !page.contains("the-edge"));
    for _ in 0..4 {
        press(&mut app, KeyCode::Right);
    }
    assert!(screen(draw_sized(&mut app, 48, 12).backend().buffer()).contains("the-edge"));
    press(&mut app, KeyCode::Down);
    press(&mut app, KeyCode::Enter);
    assert!(app.state.inspection.is_some());
    assert!(screen(draw(&mut app).backend().buffer()).contains("> msg-02"));
    press(&mut app, KeyCode::Enter);
    assert_eq!(choice.await, Choice::Select(2));
    assert!(app.state.inspection.is_none());
    press(&mut app, KeyCode::Enter);
    app.handle_event(&Event::Paste("must not reach form".into()));
    assert!(app.state.last_error.is_none());
    assert_eq!(app.state.form, original);
}

#[tokio::test]
async fn cancellation_and_stale_requests_cannot_select_a_message() {
    let mut app = app();
    app.apply_action(Action::CommandStarted {
        execution_id: 8,
        command_id: "inspect.message".into(),
    });
    for id in [7, 8] {
        let observer = Observer(Some(Prompt::new(id, app.inspection_tx.clone())));
        let mut choice = std::pin::pin!(observer.choose(candidates()));
        let picker = tokio::select! {
            picker = app.inspection_rx.recv() => picker.unwrap(),
            _ = &mut choice => panic!("selected without the operator"),
        };
        app.show_candidates(picker);
        assert_eq!(app.state.inspection.is_some(), id == 8);
        if id == 8 {
            press(&mut app, KeyCode::Esc);
        }
        assert_eq!(choice.await, Choice::Cancelled);
        assert!(app.state.inspection.is_none());
    }
}
