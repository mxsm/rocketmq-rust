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

//! A reviewed command keeps its own session between the read and the local
//! decision. The UI receives a one-use sender only after a successful read.
//! Dropping either end of the dialog before confirmation releases the session.

#[cfg(test)]
mod tests;

use super::execution::CommandRequest;
use super::{ContainPanic, RocketmqTuiApp, RunningCommandTask};
use crate::action::{Action, CommandFailure};
use crate::admin_facade::supervised::{lines, refreshed_lines, ReviewInput};
use crate::state::ChangePreview;
use crate::view_model::CommandResultViewModel;
use rocketmq_admin_core::client_adapter::services::topic::TopicUpdateTracker;
use rocketmq_admin_core::mutation_client_adapter::{ReviewChange, ReviewTarget};
use rocketmq_runtime::TaskKind;
use tokio::sync::oneshot;

const START_FAILED: &str = "Cannot start preflight. No changes were submitted.";
const STOPPED: &str = "Preflight stopped. Cancel and try again.";

type Preview = Result<(Vec<String>, Permit), &'static str>;

pub(super) enum Review {
    Reading(oneshot::Receiver<Preview>),
    Ready(Permit),
}

pub(super) struct Permit {
    id: u64,
    tracker: TopicUpdateTracker,
    release: oneshot::Sender<()>,
}

pub(super) fn change_label(command_id: &str) -> &str {
    match command_id {
        "consumer.update_subscription_group" => "Subscription group",
        "consumer.set_consume_mode" => "Consume mode",
        "broker.config.update_apply" => "Broker config",
        "offset.reset_by_time" => "Offset reset",
        "topic.update" => "Topic update",
        _ => command_id,
    }
}

impl RocketmqTuiApp {
    pub(super) fn discard_confirmation(&mut self) {
        self.confirmation = None;
        self.review = None;
        self.state.change_preview = ChangePreview::Direct;
    }

    pub(super) fn stage_confirmation(&mut self, request: CommandRequest) {
        self.state.change_preview = match request.environment.review_input(request.command.id, &request.form) {
            Ok(ReviewInput::Direct) => ChangePreview::Direct,
            Ok(ReviewInput::Unsupported(reason)) => ChangePreview::Unsupported(reason),
            Err(error) => ChangePreview::Failed(error.to_string()),
            Ok(ReviewInput::Supervised(target, change)) => match self.start_review(&request, target, change) {
                Ok(review) => {
                    self.review = Some(review);
                    ChangePreview::Loading
                }
                Err(message) => ChangePreview::Failed(message.into()),
            },
        };
        self.confirmation = Some(request);
    }

    fn start_review(
        &mut self,
        request: &CommandRequest,
        target: ReviewTarget,
        change: ReviewChange,
    ) -> Result<Review, &'static str> {
        if request
            .environment
            .namesrv_addr()
            .is_none_or(|addr| addr.trim().is_empty())
        {
            return Err("Select a NameServer to compare broker state.");
        }
        let id = request.execution_id;
        let command_id = request.command.id;
        let facade = request.environment.for_execution(id).map_err(|_| START_FAILED)?;
        let runtime = facade.client_runtime();
        let (mut ready, preview) = oneshot::channel();
        let (complete, done) = oneshot::channel();
        let operation = async move {
            let plan = match facade.preflight_change(target, change, ready.closed()).await {
                Ok(plan) => plan,
                Err(error) => {
                    let _ = ready.send(Err(error));
                    return None;
                }
            };
            let (release, decision) = oneshot::channel();
            let permit = Permit {
                id,
                tracker: plan.tracker(),
                release,
            };
            if ready.send(Ok((lines(plan.targets()), permit))).is_err() || decision.await.is_err() {
                plan.close().await;
                return None;
            }
            let (report, refreshed) = plan.commit().await;
            Some((report, refreshed_lines(&refreshed)))
        };
        let task = async move {
            let outcome = ContainPanic::new(operation).await;
            let healthy = runtime.shutdown().await.is_healthy();
            let _ = complete.send((outcome, healthy));
        };
        self.admin_facade
            .client_runtime()
            .service_context()
            .task_group()
            .spawn("admin-change-review", TaskKind::Worker, task)
            .map_err(|_| START_FAILED)?;

        // Reap cancelled preflights too. Quitting drains the same JoinSet as
        // ordinary commands and late completions cannot replace a newer run.
        self.command_tasks.spawn_local(async move {
            match done.await {
                Ok((Ok(None), _)) => None,
                Ok((Ok(Some((report, refresh))), healthy)) => Some(Action::CommandSucceeded {
                    execution_id: id,
                    command_id: command_id.into(),
                    result: CommandResultViewModel::change_report(
                        change_label(command_id),
                        report,
                        (!healthy).then_some("Client cleanup failed"),
                        refresh,
                    ),
                }),
                _ => Some(Action::CommandFailed {
                    execution_id: id,
                    command_id: command_id.into(),
                    error: CommandFailure::Other("Change interrupted. Check broker state before retrying.".into()),
                }),
            }
        });
        Ok(Review::Reading(preview))
    }

    pub(super) fn refresh_review(&mut self) {
        let Some(Review::Reading(preview)) = &mut self.review else {
            return;
        };
        let result = match preview.try_recv() {
            Ok(result) => result,
            Err(oneshot::error::TryRecvError::Empty) => return,
            Err(oneshot::error::TryRecvError::Closed) => Err(STOPPED),
        };
        self.review = None;
        self.state.change_preview = match result {
            Ok((lines, permit)) if !lines.is_empty() => {
                self.review = Some(Review::Ready(permit));
                ChangePreview::Ready(lines)
            }
            Ok(_) => ChangePreview::Failed("No targets to review.".into()),
            Err(error) => ChangePreview::Failed(error.into()),
        };
        self.state.confirm_input.clear();
        self.state.overlay_scroll = 0;
        self.redraw = true;
    }

    pub(super) fn commit_review(&mut self, request: CommandRequest) {
        let Some(Review::Ready(permit)) = self.review.take() else {
            self.state.change_preview = ChangePreview::Failed(STOPPED.into());
            return;
        };
        if permit.id != request.execution_id
            || request.form != self.state.form
            || request.command.id != self.state.selected_command().id
            || request.environment.namesrv_addr() != self.admin_facade.namesrv_addr()
            || permit.release.send(()).is_err()
        {
            self.state.change_preview =
                ChangePreview::Failed("Review changed or expired. Cancel and review again.".into());
            return;
        }
        self.state.change_preview = ChangePreview::Direct;
        self.state.reviewed_execution = Some(permit.id);
        self.running_task = Some(RunningCommandTask {
            execution_id: permit.id,
            topic_update: Some(permit.tracker),
            _stop_on_drop: None,
        });
        self.apply_action(Action::CommandStarted {
            execution_id: permit.id,
            command_id: request.command.id.into(),
        });
    }
}
