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
use crate::monitoring::{History, Publisher, COMMAND};
use crate::progress::MonitoringProgress;
use crate::test_support;

mod trends;

fn start(app: &mut RocketmqTuiApp, id: u64) -> Publisher {
    app.apply_action(Action::CommandStarted {
        execution_id: id,
        command_id: COMMAND.into(),
    });
    app.monitoring_channel(id)
}

fn progress(id: u64, sequence: usize) -> Action {
    Action::ProgressUpdated {
        execution_id: id,
        message: "stale".into(),
        monitor_event: Some(sequence),
    }
}

fn terminal(id: u64) -> Action {
    Action::CommandSucceeded {
        execution_id: id,
        command_id: COMMAND.into(),
        result: CommandResultViewModel::consumer_monitoring(
            "Start Monitoring",
            &test_support::monitoring(),
            test_support::monitoring_options(),
        ),
    }
}

#[test]
fn clear_skips_unread_snapshots_and_queued_progress_until_the_next_round() {
    let mut app = app();
    let sender = start(&mut app, 11);
    let events = test_support::monitoring().events;
    let mut history = History::new(test_support::monitoring_options());
    for (index, event) in events.iter().enumerate().take(3) {
        history.observe(&sender, index + 1, MonitoringProgress::from(event));
    }
    let pending = app.action_queue_snapshot().monitoring_bytes;
    assert!(pending > 0);
    ctrl(&mut app, 'l');
    app.refresh_monitoring();
    app.apply_action(progress(11, 3));
    assert_eq!(app.action_queue_snapshot().monitoring_bytes, pending);
    assert!(app.state.monitoring.is_none());
    assert!(app.state.progress_message.is_none());
    for (index, event) in events.iter().enumerate().skip(3) {
        history.observe(&sender, index + 1, MonitoringProgress::from(event));
    }
    drop(sender);
    app.refresh_monitoring();
    app.apply_action(progress(11, 4));
    assert!(app.state.progress_message.as_ref().unwrap().contains("end round 2"));
    locate(&draw(&mut app), "2/2 rounds confirmed");
    app.redraw = false;
    app.refresh_monitoring();
    assert!(!app.redraw);
    let live = Arc::downgrade(app.state.monitoring.as_ref().unwrap());
    app.apply_action(terminal(11));
    assert!(live.upgrade().is_none());
    locate(&draw(&mut app), "2/2 rounds completed");
    assert_eq!(app.state.result().unwrap().row_count(), 6);
    assert!(app.action_queue_snapshot().monitoring_bytes > 0);
    ctrl(&mut app, 'l');
    assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
}

#[test]
fn mid_round_limit_does_not_claim_completion_or_truncation_until_core_returns() {
    let mut app = app();
    let sender = start(&mut app, 7);
    let mut result = test_support::monitoring();
    let mut options = test_support::monitoring_options();
    options.max_events = 2;
    let mut history = History::new(options);
    history.observe(&sender, 1, MonitoringProgress::from(&result.events[0]));
    app.refresh_monitoring();
    assert!(app.state.monitoring.is_none());
    history.observe(&sender, 2, MonitoringProgress::from(&result.events[1]));
    app.refresh_monitoring();
    locate(&draw(&mut app), "0/2 rounds confirmed · event limit reached");
    app.state.set_focus(FocusArea::Result);
    locate(&draw_sized(&mut app, 48, 18), "0/2 full");
    result.events.truncate(2);
    result.truncated = true;
    app.apply_action(Action::CommandSucceeded {
        execution_id: 7,
        command_id: COMMAND.into(),
        result: CommandResultViewModel::consumer_monitoring("Start Monitoring", &result, options),
    });
    assert!(sender.is_closed());
    locate(&draw(&mut app), "2/2 rounds completed · truncated");
    locate(&draw_sized(&mut app, 48, 18), "2/2 truncated");
    assert_eq!(app.state.result().unwrap().row_count(), 3);
}

#[test]
fn narrow_zoom_keeps_both_capacity_notices_and_round_count_visible() {
    let mut app = app();
    let mut result = test_support::monitoring();
    let mut options = test_support::monitoring_options();
    options.rounds = 60;
    result.rounds_completed = 60;
    result.truncated = true;
    for i in 0..65 {
        let mut event = result.events[1].clone();
        if let rocketmq_admin_core::client_adapter::services::consumer::MonitoringEvent::UndoneMsgs { topic, .. } =
            &mut event
        {
            *topic = format!("topic-{i}");
        }
        result.events.push(event);
    }
    let _sender = start(&mut app, 7);
    app.apply_action(Action::CommandSucceeded {
        execution_id: 7,
        command_id: COMMAND.into(),
        result: CommandResultViewModel::consumer_monitoring("Start Monitoring", &result, options),
    });
    app.state.set_focus(FocusArea::Result);
    app.state.result_zoom = true;
    locate(&draw_sized(&mut app, 48, 18), "60/60 truncated 64 max");
}

#[test]
fn cancellation_restart_failure_and_confirmation_retire_the_exact_feed() {
    let mut app = app();
    let sample = test_support::monitoring();
    let publish = |app: &mut RocketmqTuiApp, id| {
        let sender = start(app, id);
        let mut history = History::new(test_support::monitoring_options());
        for (index, event) in sample.events.iter().enumerate() {
            history.observe(&sender, index + 1, MonitoringProgress::from(event));
        }
        app.refresh_monitoring();
        assert!(app.state.monitoring.is_some());
        sender
    };
    let old = publish(&mut app, 1);
    press(&mut app, KeyCode::Esc);
    assert!(old.is_closed());
    assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
    let next = publish(&mut app, 2);
    app.apply_action(progress(1, 999));
    app.apply_action(terminal(1));
    assert!(app.is_current_running_execution(2));
    assert_ne!(app.state.progress_message.as_deref(), Some("stale"));
    app.apply_action(Action::CommandFailed {
        execution_id: 2,
        command_id: COMMAND.into(),
        error: crate::action::CommandFailure::Other("offline".into()),
    });
    assert!(next.is_closed());
    assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
    assert_eq!(app.state.last_error.as_deref(), Some("offline"));
    let replaced = publish(&mut app, 3);
    app.apply_action(Action::ConfirmRequested {
        execution_id: 4,
        command_id: "topic.delete".into(),
        expected: "delete".into(),
    });
    assert!(replaced.is_closed());
    press(&mut app, KeyCode::Esc);
    assert_eq!(app.action_queue_snapshot().monitoring_bytes, 0);
}
