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

//! Commands use the immutable inputs the operator confirmed or the UI admitted.

use super::{change_label, try_send_progress, RocketmqTuiApp};
use crate::action::{Action, CommandFailure};
use crate::admin_facade::TuiAdminFacade;
use crate::commands::{execute_command_with_progress, CommandSpec};
use crate::monitoring;
use crate::result_view::ResultTone;
use crate::state::{CommandExecutionState, CommandFormState, FocusArea, ToastLevel};
use crate::view_model::CommandResultViewModel;
use rocketmq_admin_core::client_adapter::services::topic::{TopicUpdateReport, TopicUpdateTracker};
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::client_adapter::ClientRuntimeConfig;
use rocketmq_error::Result as CanonicalResult;
use rocketmq_runtime::ScopeId;
use std::sync::Arc;

pub(super) enum Origin {
    Operator,
    #[cfg(feature = "agent-control")]
    Agent {
        cluster: rocketmq_tui_protocol::ClusterName,
        query: crate::agent::admission::ScopedQuery,
        grant: crate::agent::session::Grant,
    },
}

pub(super) struct CommandRequest {
    pub(super) execution_id: u64,
    pub(super) command: CommandSpec,
    pub(super) form: CommandFormState,
    pub(super) environment: TuiAdminFacade,
    pub(super) origin: Origin,
}

impl TuiAdminFacade {
    pub(super) fn for_execution(&self, execution_id: u64) -> CanonicalResult<TuiAdminFacade> {
        let parent = self.client_runtime();
        let scope = ScopeId::try_new(format!("command-{execution_id}"))
            .map_err(|_| crate::errors::invariant_violated("invalid command runtime scope"))?;
        let context = parent
            .service_context()
            .try_component(scope)
            .map_err(|error| rocketmq_error::Error::caused_by(error.descriptor(), error))?;
        let client_runtime = ClientRuntime::try_new(
            context,
            ClientRuntimeConfig::default(),
            parent.telemetry_handle().clone(),
        )
        .map_err(|error| error.into_error())?;
        Ok(self.with_client_runtime(client_runtime))
    }
}

impl RocketmqTuiApp {
    pub(super) fn failure_view(
        &self,
        id: u64,
        command_id: &str,
        error: &CommandFailure,
    ) -> (CommandResultViewModel, String) {
        let snapshot = self
            .running_task
            .as_ref()
            .filter(|task| task.execution_id == id)
            .and_then(|task| task.topic_update.as_ref())
            .and_then(TopicUpdateTracker::snapshot);
        if let Some(report) = snapshot {
            // A local error cannot undo or reclassify an acknowledged write.
            let message = match error {
                CommandFailure::Cleanup(_) => "Client cleanup failed",
                _ if command_id == "topic.update" => "Topic update interrupted",
                _ => "Change interrupted",
            };
            return (
                CommandResultViewModel::change_report(change_label(command_id), report, Some(message), Vec::new()),
                message.into(),
            );
        }
        (
            CommandResultViewModel::error("Command Failed", error.message()),
            error.message().into(),
        )
    }

    pub(super) fn show_failed_result(
        &mut self,
        execution_id: u64,
        command_id: String,
        result: CommandResultViewModel,
        message: String,
    ) {
        self.state.progress_message = Some(if result.topic_update_status().is_some() {
            message.clone()
        } else {
            format!("failed {command_id}")
        });
        self.state.last_error = Some(message);
        self.state.set_result(result, ResultTone::Failure);
        self.state.mark_run_finished();
        self.state.execution = CommandExecutionState::Failed {
            execution_id,
            command_id,
        };
    }

    pub(super) fn show_stopped_result(&mut self, command_id: &str, report: Option<TopicUpdateReport>) {
        self.state.mark_run_finished();
        if let Some(report) = report {
            self.state.progress_message = Some(format!("stopped {command_id} · {}", report.status().as_str()));
            self.state.set_result(
                CommandResultViewModel::change_report(change_label(command_id), report, None, Vec::new()),
                ResultTone::Failure,
            );
            self.state
                .notify(ToastLevel::Warning, "Stopped locally. Review the recorded writes.");
        } else {
            self.state.clear_result();
            self.state.progress_message = Some("cancelled locally; late result will be ignored".to_string());
            let notice = if command_id == "topic.update" {
                "Topic update cancelled before any write."
            } else {
                "Cancelled locally. A request the server accepted is not undone."
            };
            self.state.notify(ToastLevel::Warning, notice);
        }
    }

    pub(super) fn prepare_execution(&mut self) {
        if crate::commands::is_diagnostic(self.state.selected_command().id)
            && self.admin_facade.context_name().is_none()
        {
            let message = "Start the TUI with --context <name> to run diagnostics";
            self.state.last_error = Some(message.to_string());
            self.state.notify(ToastLevel::Error, message.to_string());
            return;
        }
        // A missing address lets the client use process-wide discovery.
        // Never send the interactive session's credentials to an implicit target.
        if self.admin_facade.acl_configured()
            && self
                .admin_facade
                .namesrv_addr()
                .is_none_or(|addr| addr.trim().is_empty())
            && !crate::commands::is_local_command(self.state.selected_command().id)
        {
            let message = "Select a NameServer before running a signed command";
            self.state.last_error = Some(message.to_string());
            self.state.set_focus(FocusArea::Namesrv);
            self.state.notify(ToastLevel::Error, message.to_string());
            return;
        }
        if !self.state.validate_selected_form() {
            let command = self.state.selected_command().clone();
            let invalid = self.state.form.validation_errors().len();
            self.state.last_error = Some("fix argument validation errors before executing".to_string());
            self.state.set_focus(FocusArea::Args);
            // Land on the first field that needs attention.
            if let Some(index) = self.state.form.first_invalid_arg(&command) {
                self.state.focus_arg(index);
            }
            self.state.flag_invalid();
            self.state.notify(
                ToastLevel::Error,
                if invalid == 1 {
                    "1 parameter needs attention".to_string()
                } else {
                    format!("{invalid} parameters need attention")
                },
            );
            return;
        }

        let execution_id = self.state.next_execution_id();
        let request = self.operator_request(execution_id);
        if let Some(expected) = request.command.expected_confirmation(&request.form) {
            self.apply_action(Action::ConfirmRequested {
                execution_id,
                command_id: request.command.id.to_owned(),
                expected,
            });
            self.stage_confirmation(request);
        } else {
            self.take_over();
            self.start_execution(request);
        }
    }

    pub(super) fn operator_request(&self, execution_id: u64) -> CommandRequest {
        CommandRequest {
            execution_id,
            command: self.state.selected_command().clone(),
            form: self.state.form.clone(),
            environment: self.admin_facade.clone(),
            origin: Origin::Operator,
        }
    }

    pub(super) fn confirm_execution(&mut self, id: u64, command_id: &str) {
        if self.state.change_preview.blocked()
            || (matches!(self.state.change_preview, crate::state::ChangePreview::Ready(_))
                && self.view.visible_change != Some(id))
        {
            return;
        }
        if let Some(request) = self
            .confirmation
            .take()
            .filter(|r| r.execution_id == id && r.command.id == command_id)
        {
            self.state.confirm_input.clear();
            if matches!(self.state.change_preview, crate::state::ChangePreview::Ready(_)) {
                self.commit_review(request);
            } else {
                self.state.change_preview = Default::default();
                self.start_execution(request);
            }
        } else {
            self.state.last_error = Some("The pending command has changed. Cancel and try again.".into());
        }
    }

    /// Only a user action can preempt another command. Opening a confirmation
    /// is a takeover even when the operator later dismisses it.
    pub(super) fn take_over(&mut self) {
        self.discard_confirmation();
        #[cfg(feature = "agent-control")]
        self.preempt_approval();
        if let CommandExecutionState::Running {
            execution_id,
            command_id,
        } = self.state.execution.clone()
        {
            self.apply_action(Action::CancelExecution {
                execution_id,
                command_id,
            });
        }
        #[cfg(feature = "agent-control")]
        if self.state.showing_agent_result() {
            self.state.restore_user_result();
        }
    }

    pub(super) fn start_execution(&mut self, request: CommandRequest) {
        let CommandRequest {
            execution_id,
            command,
            form,
            environment,
            origin,
        } = request;
        let command_id = command.id.to_owned();
        match &origin {
            Origin::Operator => {}
            #[cfg(feature = "agent-control")]
            Origin::Agent { cluster, .. } => self.state.begin_agent_result(cluster.clone()),
        }
        self.apply_action(Action::CommandStarted {
            execution_id,
            command_id: command_id.clone(),
        });
        let mut facade = match environment.for_execution(execution_id) {
            Ok(facade) => facade,
            Err(error) => {
                self.apply_action(Action::CommandFailed {
                    execution_id,
                    command_id,
                    error: crate::action::CommandFailure::Other(error.to_string()),
                });
                return;
            }
        };
        if command.id == "inspect.message" {
            facade.inspection = Some(crate::inspection::Prompt::new(execution_id, self.inspection_tx.clone()));
        }
        let client_runtime = facade.client_runtime();
        let updates = (command.id == monitoring::COMMAND).then(|| self.monitoring_channel(execution_id));
        #[cfg(feature = "agent-control")]
        if let Origin::Agent { grant, query, .. } = origin {
            let deadline = self.agent.deadline(execution_id);
            let operation = async move {
                grant
                    .check(tokio::time::Instant::now())
                    .map_err(|_| crate::errors::invariant_violated("agent session ended"))?;
                let deadline = deadline.ok_or_else(|| crate::errors::invariant_violated("missing agent deadline"))?;
                tokio::time::timeout_at(
                    deadline,
                    crate::commands::execute_agent_query(&facade, &command, query, updates),
                )
                .await
                .map_err(|_| crate::errors::invariant_violated("agent query timed out"))?
            };
            self.spawn_command_worker(
                execution_id,
                command_id,
                client_runtime,
                operation,
                |execution_id, command_id, (result, summary)| Action::AgentQuerySucceeded {
                    execution_id,
                    command_id,
                    result,
                    summary,
                },
            );
            return;
        }
        // Only the confirmed operator command owns a write tracker. The
        // long-lived facade and subsequent commands must never inherit it.
        let tracker = (command.id == "topic.update").then(TopicUpdateTracker::default);
        facade.topic_update = tracker.clone();
        let progress_tx = self.action_tx.clone();
        let progress_diagnostics = Arc::clone(&self.action_queue_diagnostics);
        let operation = async move {
            execute_command_with_progress(&facade, &command, &form, updates, move |progress| {
                try_send_progress(&progress_tx, &progress_diagnostics, execution_id, progress);
            })
            .await
            .map(|output| CommandResultViewModel::from_output(command.title, output))
        };
        self.spawn_command_task(execution_id, command_id, client_runtime, operation);
        if let Some(task) = self
            .running_task
            .as_mut()
            .filter(|task| task.execution_id == execution_id)
        {
            task.topic_update = tracker;
        }
    }
}
