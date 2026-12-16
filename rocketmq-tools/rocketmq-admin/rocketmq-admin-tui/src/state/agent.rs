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

//! The active agent query borrows only the result pane. Keep the operator's
//! previous viewport and monitoring history until the pane is returned.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use rocketmq_tui_protocol::ClusterName;

use super::AppState;
use super::CommandExecutionState;
use crate::monitoring;
use crate::result_view::ResultView;

/// The current query's target and the operator's displaced result. Moving
/// the prepared view preserves all scrolling, wrapping and chart selections.
pub(super) struct AgentResult {
    cluster: ClusterName,
    result: Option<ResultView>,
    monitoring: Option<Arc<monitoring::History>>,
    trend: monitoring::TrendCursor,
    execution: CommandExecutionState,
    last_error: Option<String>,
    progress_message: Option<String>,
    run_started_at: Option<Instant>,
    last_run: Option<Duration>,
}

impl fmt::Debug for AgentResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AgentResult").finish_non_exhaustive()
    }
}

impl AppState {
    /// Call before applying CommandStarted, which clears the active result.
    /// Subsequent agent queries replace only the visible pane.
    pub(crate) fn begin_agent_result(&mut self, cluster: ClusterName) {
        if let Some(active) = &mut self.agent_result {
            active.cluster = cluster;
            return;
        }
        self.agent_result = Some(Box::new(AgentResult {
            cluster,
            result: self.result.take(),
            monitoring: self.monitoring.take(),
            trend: std::mem::take(&mut self.trend),
            execution: std::mem::replace(&mut self.execution, CommandExecutionState::Idle),
            last_error: self.last_error.take(),
            progress_message: self.progress_message.take(),
            run_started_at: self.run_started_at.take(),
            last_run: self.last_run.take(),
        }));
    }

    pub(crate) fn restore_user_result(&mut self) {
        let Some(saved) = self.agent_result.take() else {
            return;
        };
        self.detail = None;
        self.result = saved.result;
        self.monitoring = saved.monitoring;
        self.trend = saved.trend;
        self.execution = saved.execution;
        self.last_error = saved.last_error;
        self.progress_message = saved.progress_message;
        self.run_started_at = saved.run_started_at;
        self.last_run = saved.last_run;
    }

    pub(crate) fn showing_agent_result(&self) -> bool {
        self.agent_result.is_some()
    }

    /// Save the old preference until the terminal confirms the result was visible.
    pub(crate) fn replace_agent_table_only(&mut self, table_only: bool) -> Option<bool> {
        if self.monitoring.is_some() {
            return Some(std::mem::replace(&mut self.trend.table_only, table_only));
        }
        let result = self.result_mut()?;
        let previous = result.chart()?.table_only;
        if previous != table_only {
            result.toggle_chart();
        }
        Some(previous)
    }

    pub(crate) fn agent_snapshot(&self) -> Option<&crate::agent::admission::Snapshot> {
        let snapshot = self.result.as_ref()?.agent_snapshot.as_ref()?;
        if let CommandExecutionState::Running { execution_id, .. } = self.execution {
            return (self.showing_agent_result() && self.monitoring.is_some() && snapshot.local_id == execution_id)
                .then_some(snapshot);
        }
        Some(snapshot)
    }

    /// The catalog selection may have changed since the query started.
    pub(crate) fn agent_result_details(&self) -> Option<(&str, &str)> {
        let active = self.agent_result.as_ref()?;
        let command = match &self.execution {
            CommandExecutionState::Running { command_id, .. }
            | CommandExecutionState::Succeeded { command_id, .. }
            | CommandExecutionState::Failed { command_id, .. }
            | CommandExecutionState::Cancelled { command_id, .. } => command_id,
            CommandExecutionState::Idle | CommandExecutionState::Confirming { .. } => return None,
        };
        Some((command, active.cluster.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::client_adapter::services::consumer::MonitoringEvent;

    use super::*;
    use crate::result_view::ResultTone;
    use crate::state::FocusArea;
    use crate::state::InputTarget;
    use crate::test_support;
    use crate::view_model::CommandResultViewModel;

    #[test]
    fn repeated_agent_queries_preserve_the_original_viewport_history_and_draft() {
        let mut state = AppState::new(None);
        state.set_search("topic.route".into());
        state.set_focus(FocusArea::Args);
        state.form.set_value("topic", "draft".into());
        state.set_input_cursor(InputTarget::Arg(0), 2);
        let draft = state.form.clone();
        let selection = state.focused_tree_item();

        state.execution = CommandExecutionState::Running {
            execution_id: 1,
            command_id: monitoring::COMMAND.into(),
        };
        let mut sample = test_support::monitoring();
        if let MonitoringEvent::UndoneMsgs { consumer_group, .. } = &mut sample.events[4] {
            *consumer_group = "another-group".into();
        }
        state.set_result(
            CommandResultViewModel::consumer_monitoring(
                "Operator history",
                &sample,
                test_support::monitoring_options(),
            ),
            ResultTone::Normal,
        );
        let view = state.result_mut().unwrap();
        view.move_rows(4);
        view.move_columns(2);
        view.sync(40, 2);
        let history = Arc::clone(state.monitoring.as_ref().unwrap());
        assert_eq!(history.series().len(), 2);
        state.trend = monitoring::TrendCursor {
            selected: 1,
            top: 1,
            table_only: true,
        };
        state.execution = CommandExecutionState::Succeeded {
            execution_id: 1,
            command_id: monitoring::COMMAND.into(),
        };
        state.progress_message = Some("saved progress".into());
        state.last_run = Some(Duration::from_secs(7));

        for (id, cluster) in [(2, "east"), (3, "west")] {
            state.begin_agent_result(cluster.to_owned().try_into().unwrap());
            state.clear_result();
            state.mark_run_started();
            state.execution = CommandExecutionState::Running {
                execution_id: id,
                command_id: "cluster.list".into(),
            };
            assert!(state.showing_agent_result());
            assert_eq!(state.agent_result_details(), Some(("cluster.list", cluster)));
            assert!(state.monitoring.is_none());
            assert!(!state.trend.table_only);
            state.set_result(
                CommandResultViewModel::error("Agent query", "unavailable"),
                ResultTone::Failure,
            );
            state.mark_run_finished();
            state.execution = CommandExecutionState::Failed {
                execution_id: id,
                command_id: "cluster.list".into(),
            };
            state.last_error = Some("unavailable".into());
            assert_eq!(state.focus, FocusArea::Args);
            assert_eq!(state.focused_tree_item(), selection);
            assert_eq!(state.search, "topic.route");
            assert_eq!(state.form, draft);
            assert_eq!(state.input_cursor(InputTarget::Arg(0)), 2);
        }
        assert!(!format!("{:?}", state.agent_result).contains("Operator history"));
        state.restore_user_result();
        state.restore_user_result();
        assert!(!state.showing_agent_result());
        assert_eq!(state.execution.execution_id(), Some(1));
        assert_eq!(state.progress_message.as_deref(), Some("saved progress"));
        assert!(state.last_error.is_none());
        assert_eq!(state.run_duration(), Some(Duration::from_secs(7)));
        assert!(Arc::ptr_eq(&history, state.monitoring.as_ref().unwrap()));
        assert_eq!((state.trend.selected, state.trend.top), (1, 1));
        assert!(state.trend.table_only);
        let restored = state.result().unwrap();
        assert_eq!(restored.title(), "Operator history");
        assert_eq!((restored.top(), restored.cursor(), restored.column()), (3, 4, 2));
        state.execution = CommandExecutionState::Cancelled {
            execution_id: 4,
            command_id: "topic.delete".into(),
        };
        assert_eq!(state.lag_history().unwrap().series().len(), 2);
    }

    #[test]
    fn restoring_an_initially_empty_pane_removes_agent_output() {
        let mut state = AppState::new(None);
        state.begin_agent_result("east".to_string().try_into().unwrap());
        state.set_result(CommandResultViewModel::error("Failed", "offline"), ResultTone::Failure);
        state.restore_user_result();
        assert!(state.result().is_none());
        assert_eq!(state.execution, CommandExecutionState::Idle);
    }
}
