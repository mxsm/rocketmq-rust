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

const WARNING: &str = "Target unverified";

fn render_result(state: &mut AppState, width: u16) -> String {
    state.set_focus(FocusArea::Result);
    let terminal = draw(state, &mut ViewCache::default(), width, 40);
    screen(terminal.backend().buffer())
}

#[test]
fn only_unchecked_network_requests_in_named_contexts_show_a_target_warning() {
    for (named, command, warn) in [
        (false, "topic.list", false),
        (true, "cluster.list", false),
        (true, "doctor", false),
        (true, "diagnose.lag", false),
        (true, "watch.lag", false),
        (true, "plan.offset", false),
        (true, "inspect.message", false),
        (true, "message.decode_id", false),
        (true, "message.dump_compaction_log", false),
        (true, "export.metadata_rocksdb", false),
        (true, "export.metadata_rocksdb_rpc", true),
        (true, "topic.list", true),
        (true, "topic.cluster", true),
        (true, "topic.route", true),
    ] {
        let mut state = settled();
        state.context_name = named.then(|| "east-test".into());
        state.execution = CommandExecutionState::Running {
            execution_id: 7,
            command_id: command.into(),
        };
        // The operator can move the cursor while the worker is still running.
        select(&mut state, if warn { "cluster.list" } else { "topic.list" });
        assert_eq!(render_result(&mut state, 120).contains(WARNING), warn, "{command}");
        state.set_result(table(120, 14), ResultTone::Normal);
        state.execution = CommandExecutionState::Succeeded {
            execution_id: 7,
            command_id: command.into(),
        };
        for width in [48, 120] {
            assert_eq!(render_result(&mut state, width).contains(WARNING), warn, "{command}");
        }
        // Backing out of a destructive command leaves the previous result on screen.
        state.execution = CommandExecutionState::Cancelled {
            execution_id: 8,
            command_id: "topic.delete".into(),
        };
        assert_eq!(render_result(&mut state, 120).contains(WARNING), warn, "{command}");
        state.clear_result();
        assert!(!render_result(&mut state, 120).contains(WARNING));
    }
}

#[test]
fn failed_requests_keep_the_warning_alongside_text_controls() {
    let mut state = settled();
    state.context_name = Some("east-test".into());
    state.execution = CommandExecutionState::Running {
        execution_id: 7,
        command_id: "topic.list".into(),
    };
    state.set_result(
        CommandResultViewModel::error("Failed", "no response"),
        ResultTone::Failure,
    );
    state.execution = CommandExecutionState::Failed {
        execution_id: 7,
        command_id: "topic.list".into(),
    };
    select(&mut state, "cluster.list");
    let text = render_result(&mut state, 48);
    assert!(text.contains(WARNING) && text.contains("wrap on") && text.contains("no response"));
}

#[test]
fn monitoring_keeps_the_warning_in_trend_and_table_views() {
    let mut state = settled();
    state.context_name = Some("east-test".into());
    select(&mut state, crate::monitoring::COMMAND);
    succeeded(
        &mut state,
        CommandResultViewModel::consumer_monitoring(
            "Start Monitoring",
            &crate::test_support::monitoring(),
            crate::test_support::monitoring_options(),
        ),
    );
    let text = render_result(&mut state, 160);
    assert!(text.contains("Lag history") && text.contains(WARNING));
    state.trend.table_only = true;
    assert!(render_result(&mut state, 160).contains(WARNING));
}
