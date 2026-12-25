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

//! Reviewed Consumer creation with selected Broker targets and app-owned mutation results.
use super::ConsumersView;
use crate::{
    components::form_dialog::form_dialog,
    components::states::NoticeTone,
    features::consumer_dialogs::{ConsumerDialogForm, ConsumerDialogKind, PreparedConsumerCommand},
    i18n::Message,
    services::consumers::{ConsumerMutationResult, ConsumerRequestScope},
};
use gpui::{AppContext as _, Context, Window};
use gpui_component::{WindowExt as _, dialog::Dialog};
use rocketmq_dashboard_common::{CapabilityAvailability, ConsumerObservationState};
impl ConsumersView {
    pub(super) fn open_create_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.create_ready() || self.create_dialog.is_some() {
            return;
        }
        let Some(inventory) = self.store.inventory.state.value() else {
            return;
        };
        let kind = ConsumerDialogKind::Create {
            targets: inventory.targets.clone(),
        };
        let form = cx.new(|cx| ConsumerDialogForm::new(kind, self.create_group.clone(), window, cx));
        self.create_dialog = Some(form.clone());
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog: Dialog, window, cx| {
            let submit = owner.clone();
            let close = owner.clone();
            form_dialog(
                "consumer-dialog",
                dialog,
                &form,
                move |_, window, cx| {
                    let _ = submit.update(cx, |view, cx| view.submit_create(window, cx));
                },
                move |_, _, cx| {
                    let _ = close.update(cx, |view, cx| {
                        view.create_dialog = None;
                        view.mutation_replay_blocked = false;
                        cx.notify();
                    });
                },
                window,
                cx,
            )
        });
        cx.notify();
    }
    pub(super) fn create_ready(&self) -> bool {
        self.store.inventory.state.value().is_some_and(|inventory| {
            inventory.capabilities.create == CapabilityAvailability::Available
                && inventory.target_observation == ConsumerObservationState::Complete
                && !inventory.targets.is_empty()
        }) && self.mutation_task.is_none()
            && !self.mutation_replay_blocked
    }

    fn submit_create(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        // Enter still reaches a form whose command was sent. Its result must stay on screen.
        if self
            .create_dialog
            .as_ref()
            .is_some_and(|form| form.read(cx).is_submitted())
        {
            return;
        }
        if !self.create_ready() {
            self.mutation_status = Some(
                "A Consumer group can be created only with a direct connection and after every Broker was found."
                    .into(),
            );
            cx.notify();
            return;
        }
        let Some(form) = self.create_dialog.clone() else {
            return;
        };
        let command = match form.update(cx, |form, cx| form.begin(cx)) {
            Ok(PreparedConsumerCommand::Create(command)) => command,
            Ok(_) => return,
            Err(error) => {
                form.update(cx, |form, cx| form.error(error, cx));
                return;
            }
        };
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        let scope = ConsumerRequestScope {
            revision: self.revision,
            epoch: self.mutation_epoch,
            query_scope: Default::default(),
        };
        let services = self.services.clone();
        self.mutation_status = Some("Verifying all-target absence before any write…".into());
        self.mutation_outcome = None;
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.create_consumer(scope, command).await;
            let _ = this.update_in(cx, |view, _, cx| {
                view.mutation_task = None;
                cx.notify();
                if scope.revision != view.revision {
                    return;
                }
                match result {
                    Ok(ConsumerMutationResult::Rejected(outcome)) => {
                        view.mutation_replay_blocked = true;
                        view.mutation_outcome = Some(outcome.clone());
                        view.mutation_status = Some(Message::with_messages(
                            "%{reason} (%{applied}/%{total} Broker targets applied). Close this form before a new command.",
                            [
                                ("reason", Message::text(if outcome.has_unconfirmed_effects() {"Create result is unconfirmed; the command cannot be replayed"} else {"Create rejected before execution"})),
                                ("applied", Message::raw(outcome.applied_count().to_string())),
                                ("total", Message::raw(outcome.target_count().to_string())),
                            ],
                        ));
                    }
                    Ok(ConsumerMutationResult::Applied {
                        outcome,
                        inventory,
                        invalidations,
                    }) => {
                        view.mutation_replay_blocked = !outcome.is_complete_success();
                        view.mutation_outcome = Some(outcome.clone());
                        view.observe_invalidations(&invalidations);
                        view.store.inventory.replace(inventory);
                        view.mutation_status = Some(Message::formatted(
                            "Created on %{applied} of %{total} Brokers.",
                            [
                                ("applied", outcome.applied_count().to_string()),
                                ("total", outcome.target_count().to_string()),
                            ],
                        ));
                        view.sync_table(cx);
                    }
                    Ok(ConsumerMutationResult::AppliedReloadFailed {
                        outcome,
                        invalidations,
                        error,
                    }) => {
                        view.mutation_replay_blocked = true;
                        view.mutation_outcome = Some(outcome.clone());
                        view.observe_invalidations(&invalidations);
                        view.mutation_status = Some(Message::with_messages(
                            "Created on %{applied} Brokers, but the new state could not be loaded: %{error} Refresh before you try again.",
                            [
                                ("applied", Message::raw(outcome.applied_count().to_string())),
                                ("error", Message::text(error.summary())),
                            ],
                        ));
                    }
                    Err(error) => {
                        view.mutation_replay_blocked = true;
                        view.mutation_status = Some(Message::with_messages(
                            "%{error} Command state is unknown; change the draft before a new command.",
                            [
                                ("error", Message::text(error.summary())),
                            ],
                        ));
                    }
                }
                if let (Some(form), Some(status)) = (&view.create_dialog, &view.mutation_status) {
                    let tone = NoticeTone::for_command(view.mutation_replay_blocked);
                    form.update(cx, |form, cx| {
                        form.finish(tone, status.clone(), view.mutation_outcome.clone(), cx)
                    });
                }
                cx.notify();
            });
        }));
    }
}
