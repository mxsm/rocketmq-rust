// Copyright 2023 The RocketMQ Rust Authors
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

use crate::view_model::CommandResultViewModel;

/// Keep machine decisions separate from operator-facing text. Only the
/// category may cross the local protocol boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CommandFailure {
    OutOfScope,
    PermissionDenied,
    Cleanup(String),
    Other(String),
}

impl CommandFailure {
    pub fn message(&self) -> &str {
        match self {
            Self::OutOfScope => "OUT_OF_SCOPE. Check the selected cluster and its broker identities.",
            Self::PermissionDenied => "Permission denied",
            Self::Cleanup(message) | Self::Other(message) => message,
        }
    }

    #[cfg(feature = "agent-control")]
    pub(crate) fn code(&self) -> rocketmq_tui_protocol::ErrorCode {
        use rocketmq_tui_protocol::ErrorCode;
        match self {
            Self::OutOfScope => ErrorCode::OutOfScope,
            Self::PermissionDenied => ErrorCode::NotAllowed,
            Self::Cleanup(_) => ErrorCode::CleanupFailed,
            Self::Other(_) => ErrorCode::RpcFailed,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Quit,
    FocusNext,
    FocusPrevious,
    FocusSearch,
    FocusNamesrv,
    SearchChanged(String),
    NamesrvChanged(String),
    CommandSelected(String),
    ArgChanged {
        name: String,
        value: String,
    },
    ExecuteRequested,
    ConfirmRequested {
        execution_id: u64,
        command_id: String,
        expected: String,
    },
    CommandStarted {
        execution_id: u64,
        command_id: String,
    },
    CommandSucceeded {
        execution_id: u64,
        command_id: String,
        result: CommandResultViewModel,
    },
    #[cfg(feature = "agent-control")]
    AgentQuerySucceeded {
        execution_id: u64,
        command_id: String,
        result: CommandResultViewModel,
        summary: rocketmq_tui_protocol::QuerySummary,
    },
    CommandFailed {
        execution_id: u64,
        command_id: String,
        error: CommandFailure,
    },
    ProgressUpdated {
        execution_id: u64,
        monitor_event: Option<usize>,
        message: String,
    },
    CancelExecution {
        execution_id: u64,
        command_id: String,
    },
    HelpToggled,
    ResultCleared,
}

impl Action {
    pub(crate) fn retained_bytes(&self) -> usize {
        let dynamic = match self {
            Self::SearchChanged(value) | Self::NamesrvChanged(value) | Self::CommandSelected(value) => value.len(),
            Self::ArgChanged { name, value } => name.len().saturating_add(value.len()),
            Self::ConfirmRequested {
                command_id, expected, ..
            } => command_id.len().saturating_add(expected.len()),
            Self::CommandStarted { command_id, .. } | Self::CancelExecution { command_id, .. } => command_id.len(),
            Self::CommandSucceeded { command_id, result, .. } => {
                command_id.len().saturating_add(result.retained_bytes())
            }
            #[cfg(feature = "agent-control")]
            Self::AgentQuerySucceeded {
                command_id,
                result,
                summary,
                ..
            } => {
                use rocketmq_tui_protocol::QuerySummary;
                let retained = match summary {
                    QuerySummary::ClusterList(_)
                    | QuerySummary::TopicRoute(_)
                    | QuerySummary::TopicCluster(_)
                    | QuerySummary::Monitoring(_)
                    | QuerySummary::Doctor(_)
                    | QuerySummary::DiagnoseLag(_)
                    | QuerySummary::WatchLag(_)
                    | QuerySummary::PlanOffset(_)
                    | QuerySummary::InspectMessage(_) => 0,
                    QuerySummary::ConsumerProgress(lag) => {
                        let identity = lag
                            .max_diff_queue
                            .as_ref()
                            .map_or(0, |q| q.topic.capacity().saturating_add(q.broker_name.capacity()));
                        identity
                            .saturating_add(lag.diff_total.as_ref().map_or(0, String::capacity))
                            .saturating_add(lag.max_diff.as_ref().map_or(0, String::capacity))
                    }
                };
                command_id
                    .len()
                    .saturating_add(result.retained_bytes())
                    .saturating_add(retained)
            }
            Self::CommandFailed { command_id, error, .. } => command_id.len().saturating_add(error.message().len()),
            Self::ProgressUpdated { message, .. } => message.len(),
            Self::Quit
            | Self::FocusNext
            | Self::FocusPrevious
            | Self::FocusSearch
            | Self::FocusNamesrv
            | Self::ExecuteRequested
            | Self::HelpToggled
            | Self::ResultCleared => 0,
        };
        std::mem::size_of::<Self>().saturating_add(dynamic)
    }
}

#[cfg(test)]
mod tests {
    use rocketmq_admin_core::client_adapter::services::consumer::ConsumerProgressResult;

    use super::*;
    use crate::test_support;

    #[cfg(feature = "agent-control")]
    #[test]
    fn agent_failures_keep_the_category_without_exporting_display_text() {
        use rocketmq_tui_protocol::ErrorCode;
        assert_eq!(CommandFailure::OutOfScope.code(), ErrorCode::OutOfScope);
        assert_eq!(
            CommandFailure::Cleanup("internal".into()).code(),
            ErrorCode::CleanupFailed
        );
        assert_eq!(
            CommandFailure::Other("OUT_OF_SCOPE".into()).code(),
            ErrorCode::RpcFailed
        );
        assert_eq!(CommandFailure::PermissionDenied.code(), ErrorCode::NotAllowed);
    }

    #[test]
    fn consumer_progress_action_counts_the_queue_data_beyond_the_table_text() {
        let mut input = test_support::consumer_progress();
        let ConsumerProgressResult::Group(group) = &mut input else {
            panic!("expected queue rows");
        };
        group.show_client_ip = true;
        group.rows[0].client_ip = Some("192.0.2.1".into());
        let action_bytes = |result| {
            Action::CommandSucceeded {
                execution_id: 3,
                command_id: "consumer.progress".into(),
                result,
            }
            .retained_bytes()
        };
        let plain = action_bytes(CommandResultViewModel::consumer_progress("Progress", None, &input));
        let mut result = CommandResultViewModel::consumer_progress("Progress", Some("Orders".into()), &input);
        let CommandResultViewModel::Table(table) = &mut result else {
            panic!("expected queue table");
        };
        let Some(crate::view_model::TableMetrics::Queues(metrics)) = &mut table.metrics else {
            panic!("expected queue metrics");
        };
        let metrics = metrics.as_mut();
        // Spare capacity is retained even when there are no values occupying it.
        metrics.rows.reserve(7);
        metrics.consumer_group.reserve(20);
        metrics.rows[0].topic.reserve(30);
        let mut expected = size_of_val(metrics)
            + metrics.consumer_group.capacity()
            + metrics.rows.capacity() * size_of_val(&metrics.rows[0]);
        for row in &metrics.rows {
            expected +=
                row.topic.capacity() + row.broker_name.capacity() + row.client_ip.as_ref().map_or(0, String::capacity);
        }
        assert_eq!(action_bytes(result) - plain, expected);
    }
}
