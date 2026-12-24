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

//! Exact-target Consumer mutation and D4 offset-action coordination.

use crate::i18n::{Message, editable_dialog_title, tr};

use gpui::{
    AppContext as _, Context, Entity, InteractiveElement as _, IntoElement as _, ParentElement as _, Window, px,
};
use gpui_component::{
    Disableable as _, WindowExt as _,
    button::{Button, ButtonVariant},
    dialog::{Dialog, DialogButtonProps},
};
use rocketmq_dashboard_common::{ConsumerConfigPersistence, ConsumerDeleteCommand, ConsumerObservation, TopicIdentity};

use super::{ConsumerDetail, ConsumerDetailIntent};
use crate::{
    components::states::NoticeTone,
    features::consumer_dialogs::{
        ConsumerDialogForm, ConsumerDialogKind, PreparedConsumerCommand, ReloadConflictedDraft, consumer_dialog,
    },
    features::topic_dialogs::{
        PreparedTopicCommand, TopicDialogForm, TopicDialogKind, TopicSubmissionState, current_epoch_millis,
    },
    services::{
        consumers::{
            ConsumerCacheInvalidation, ConsumerConfigMutationResult, ConsumerMutationResult, ConsumerRequestScope,
        },
        topics::{TopicMutationResult, TopicRequestScope},
    },
    state::UiError,
};

impl ConsumerDetail {
    fn next_consumer_scope(&mut self) -> ConsumerRequestScope {
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        ConsumerRequestScope {
            revision: self.revision,
            epoch: self.mutation_epoch,
            query_scope: Default::default(),
        }
    }

    pub(super) fn request_delete(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.targets.is_empty() {
            return;
        }
        self.open_consumer_dialog(
            ConsumerDialogKind::Delete {
                group: self.store.group.clone(),
                targets: self.targets.clone(),
                connection: self
                    .store
                    .overview
                    .state
                    .value()
                    .map(|group| group.connection_state.clone()),
            },
            window,
            cx,
        );
    }

    pub(super) fn open_config_dialog(
        &mut self,
        snapshot: rocketmq_dashboard_common::ConsumerConfigSnapshot,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.open_consumer_dialog(ConsumerDialogKind::Edit(snapshot), window, cx);
    }

    fn open_consumer_dialog(&mut self, kind: ConsumerDialogKind, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() || self.mutation_dialog.is_some() || self.offset_dialog.is_some() {
            return;
        }
        self.mutation_replay_blocked = false;
        let group = cx.new(|cx| {
            gpui_component::input::InputState::new(window, cx).default_value(self.store.group.as_str().to_owned())
        });
        let form = cx.new(|cx| ConsumerDialogForm::new(kind, group, window, cx));
        cx.subscribe_in(&form, window, |detail, form, _: &ReloadConflictedDraft, window, cx| {
            detail.reload_conflicted_draft(form.clone(), window, cx);
        })
        .detach();
        self.mutation_dialog = Some(form.clone());
        let owner = cx.entity().downgrade();
        window.open_dialog(cx, move |dialog: Dialog, window, cx| {
            let submit = owner.clone();
            let close = owner.clone();
            consumer_dialog(
                dialog,
                &form,
                move |_, _, cx| {
                    let _ = submit.update(cx, |detail, cx| detail.submit_consumer_dialog(cx));
                },
                move |_, _, cx| {
                    let _ = close.update(cx, |detail, cx| {
                        detail.mutation_dialog = None;
                        detail.edit_draft = None;
                        cx.notify();
                    });
                },
                window,
                cx,
            )
        });
        cx.notify();
    }

    /// Loads the version that made the Broker refuse the draft. Nothing is written: the draft moves to
    /// that version and has to be reviewed and applied again.
    fn reload_conflicted_draft(
        &mut self,
        form: Entity<ConsumerDialogForm>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.mutation_task.is_some() || self.mutation_dialog.as_ref() != Some(&form) {
            return;
        }
        let identity = match &form.read(cx).kind {
            ConsumerDialogKind::Edit(snapshot) => snapshot.identity.clone(),
            ConsumerDialogKind::Create { .. } | ConsumerDialogKind::Delete { .. } => return,
        };
        form.update(cx, |form, cx| form.begin_reload(cx));
        let services = self.services.clone();
        let scope = self.next_consumer_scope();
        let group = self.store.group.clone();
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.consumer_configuration(scope, group).await;
            let _ = this.update_in(cx, |detail, window, cx| {
                detail.mutation_task = None;
                cx.notify();
                if scope.revision != detail.revision {
                    return;
                }
                let configuration = match result {
                    Ok(configuration) => configuration,
                    Err(error) => {
                        form.update(cx, |form, cx| form.reload_failed(Message::text(error.summary()), cx));
                        return;
                    }
                };
                let current = configuration
                    .snapshots
                    .iter()
                    .find(|snapshot| snapshot.identity == identity)
                    .cloned();
                form.update(cx, |form, cx| match current {
                    Some(snapshot) => {
                        form.rebase(snapshot, window, cx);
                        detail.mutation_replay_blocked = false;
                        detail.mutation_status = None;
                    }
                    None => form.reload_failed("This Broker did not return the configuration of the group.", cx),
                });
                detail.store.configuration.replace(configuration);
            });
        }));
        cx.notify();
    }

    fn submit_consumer_dialog(&mut self, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() || self.mutation_replay_blocked {
            return;
        }
        let Some(form) = self.mutation_dialog.clone() else {
            return;
        };
        // Enter still reaches a form whose command was sent. Its result must stay on screen.
        if form.read(cx).is_submitted() {
            return;
        }
        match form.update(cx, |form, cx| form.begin(cx)) {
            Ok(PreparedConsumerCommand::Edit(command)) => {
                self.edit_draft = Some(*command);
                self.submit_config_patch(cx);
            }
            Ok(PreparedConsumerCommand::Delete(command)) => self.submit_delete(command, cx),
            Ok(PreparedConsumerCommand::Create(_)) => {}
            Err(error) => form.update(cx, |form, cx| form.error(error, cx)),
        }
    }

    fn submit_delete(&mut self, command: ConsumerDeleteCommand, cx: &mut Context<Self>) {
        if self.targets.is_empty() || self.mutation_task.is_some() || self.mutation_replay_blocked {
            return;
        }
        let services = self.services.clone();
        let scope = self.next_consumer_scope();
        self.mutation_status = Some("Checking exact targets and live connections…".into());
        self.mutation_outcome = None;
        self.mutation_task = Some(cx.spawn(async move |this, cx| {
            let result = services.delete_consumer(scope, command).await;
            let _ = this.update(cx, |detail, cx| {
                detail.mutation_task = None;
                cx.notify();
                if scope.revision != detail.revision {
                    return;
                }
                match result {
                    Ok(ConsumerMutationResult::Rejected(outcome)) => {
                        detail.mutation_replay_blocked = true;
                        detail.mutation_outcome = Some(outcome.clone());
                        detail.mutation_status = Some(Message::with_messages(
                            "%{reason} (%{applied}/%{total} Broker targets applied). Close this Sheet before a new command.",
                            [
                                ("reason", Message::text(if outcome.has_unconfirmed_effects() {"Delete result is unconfirmed; the command cannot be replayed"} else {"Delete rejected before execution"})),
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
                        detail.mutation_outcome = Some(outcome.clone());
                        detail.targets=inventory.groups.iter().find(|item| item.identity==detail.store.group).map(|item| item.targets.clone()).unwrap_or_default();
                        detail.store.configuration.clear();
                        detail.apply_invalidations(&invalidations);
                        if outcome.is_complete_success() {
                            detail.mutation_status = Some(Message::formatted(
                                "Deleted on %{applied} Brokers.",
                                [
                                    ("applied", outcome.applied_count().to_string()),
                                ],
                            ));
                            if inventory.groups.iter().any(|item| item.identity == detail.store.group) {
                                cx.emit(ConsumerDetailIntent::InventoryReloaded(inventory));
                            } else { cx.emit(ConsumerDetailIntent::Deleted(inventory)); }
                        } else {
                            detail.mutation_replay_blocked = true;
                            detail.mutation_status = Some(Message::formatted(
                                "Deleted on only %{applied} of %{total} Brokers, or the cleanup is incomplete. Every step is listed. The deletion is not sent again.",
                                [
                                    ("applied", outcome.applied_count().to_string()),
                                    ("total", outcome.target_count().to_string()),
                                ],
                            ));
                            cx.emit(ConsumerDetailIntent::InventoryReloaded(inventory));
                        }
                    }
                    Ok(ConsumerMutationResult::AppliedReloadFailed {
                        outcome,
                        invalidations,
                        error,
                    }) => {
                        detail.mutation_replay_blocked = true;
                        detail.mutation_outcome = Some(outcome.clone());
                        detail.apply_invalidations(&invalidations);
                        detail.mutation_status = Some(Message::with_messages(
                            "Deleted on %{applied} Brokers, but the new state could not be loaded: %{error} Refresh before you try again.",
                            [
                                ("applied", Message::raw(outcome.applied_count().to_string())),
                                ("error", Message::text(error.summary())),
                            ],
                        ));
                    }
                    Err(error) => {
                        detail.mutation_replay_blocked = true;
                        detail.mutation_status = Some(Message::with_messages(
                            "%{error} Command state is unknown; close this Sheet before a new command.",
                            [
                                ("error", Message::text(error.summary())),
                            ],
                        ));
                    }
                }
                if let (Some(form), Some(status)) = (&detail.mutation_dialog, &detail.mutation_status) {
                    let tone = NoticeTone::for_command(detail.mutation_replay_blocked);
                    form.update(cx, |form, cx| {
                        form.finish(tone, status.clone(), detail.mutation_outcome.clone(), cx)
                    });
                }
                cx.notify();
            });
        }));
    }

    pub(super) fn submit_config_patch(&mut self, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() || self.mutation_replay_blocked {
            return;
        }
        let Some(command) = self.edit_draft.clone() else {
            return;
        };
        let services = self.services.clone();
        let scope = self.next_consumer_scope();
        self.mutation_status = Some("Applying exact-target version CAS…".into());
        self.mutation_outcome = None;
        self.mutation_task = Some(cx.spawn(async move |this, cx| {
            let result = services.patch_consumer_config(scope, command).await;
            let _ = this.update(cx, |detail, cx| {
                detail.mutation_task = None;
                cx.notify();
                if scope.revision != detail.revision {
                    return;
                }
                let conflicted = matches!(result, Ok(ConsumerConfigMutationResult::GenerationConflict { .. }));
                match result {
                    Ok(ConsumerConfigMutationResult::PersistenceIncomplete {
                        applied,
                        previous_generation,
                        generation,
                        persistence,
                        invalidations,
                    }) => {
                        detail.mutation_replay_blocked = true;
                        detail.apply_invalidations(&invalidations);
                        detail.store.configuration.clear();
                        let persistence = Message::text(match persistence {
                            ConsumerConfigPersistence::Failed => "Failed",
                            ConsumerConfigPersistence::Unconfirmed => "Unconfirmed",
                        });
                        detail.mutation_status = Some(if applied {
                            Message::with_messages(
                                "Broker applied configuration in memory (%{previous_generation} → %{generation}), but persistence is %{persistence}. This is not a durable success; this command cannot be replayed. Close and refresh before a new reviewed command.",
                                [
                                    ("previous_generation", Message::raw(previous_generation.to_string())),
                                    ("generation", Message::raw(generation.to_string())),
                                    ("persistence", persistence),
                                ],
                            )
                        } else {
                            Message::with_messages(
                                "Broker did not apply this command: persistence is %{persistence} at version %{generation}. Resolve Broker persistence before a new reviewed command.",
                                [
                                    ("persistence", persistence),
                                    ("generation", Message::raw(generation.to_string())),
                                ],
                            )
                        });
                    }
                    Ok(ConsumerConfigMutationResult::Applied {
                        previous_generation,
                        generation,
                        configuration,
                        inventory,
                        invalidations,
                    }) => {
                        detail.apply_invalidations(&invalidations);
                        detail.store.configuration.replace(configuration);
                        detail.edit_draft = None;
                        detail.mutation_status = Some(Message::formatted(
                            "Configuration saved. Version %{previous_generation} → %{generation}.",
                            [
                                ("previous_generation", previous_generation.to_string()),
                                ("generation", generation.to_string()),
                            ],
                        ));
                        cx.emit(ConsumerDetailIntent::InventoryReloaded(inventory));
                    }
                    Ok(ConsumerConfigMutationResult::GenerationConflict {
                        expected_generation,
                        actual_generation,
                    }) => {
                        detail.mutation_replay_blocked = true;
                        detail.mutation_status = Some(Message::formatted(
                            "Nothing was changed. The Broker is at version %{actual_generation}, and this edit started from version %{expected_generation}. Draft retained.",
                            [
                                ("expected_generation", expected_generation.to_string()),
                                ("actual_generation", actual_generation.to_string()),
                            ],
                        ));
                    }
                    Ok(ConsumerConfigMutationResult::AppliedReloadFailed {
                        previous_generation,
                        generation,
                        invalidations,
                        error,
                    }) => {
                        detail.mutation_replay_blocked = true;
                        detail.apply_invalidations(&invalidations);
                        detail.mutation_status = Some(Message::with_messages(
                            "Configuration saved (version %{previous_generation} → %{generation}), but it could not be loaded again: %{error} The form does not send it again.",
                            [
                                ("previous_generation", Message::raw(previous_generation.to_string())),
                                ("generation", Message::raw(generation.to_string())),
                                ("error", Message::text(error.summary())),
                            ],
                        ));
                    }
                    Err(error) => {
                        detail.mutation_replay_blocked = true;
                        detail.mutation_status = Some(Message::with_messages(
                            "%{error} Draft retained; this command cannot be resubmitted until a new draft is created.",
                            [
                                ("error", Message::text(error.summary())),
                            ],
                        ));
                    }
                }
                if let (Some(form), Some(status)) = (&detail.mutation_dialog, &detail.mutation_status) {
                    let tone = NoticeTone::for_command(detail.mutation_replay_blocked);
                    form.update(cx, |form, cx| {
                        form.finish(tone, status.clone(), None, cx);
                        if conflicted {
                            form.mark_conflicted(cx);
                        }
                    });
                }
                cx.notify();
            });
        }));
    }

    pub(super) fn request_offset_action(
        &mut self,
        topic: String,
        cluster_name: String,
        skip: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.mutation_task.is_some() || self.offset_dialog.is_some() || self.mutation_dialog.is_some() {
            return;
        }
        // A new form is a new reviewed command. An earlier refused command does not block it.
        self.mutation_replay_blocked = false;
        let Ok(topic) = TopicIdentity::parse(topic) else {
            self.mutation_status = Some("The exact Topic identity is invalid.".into());
            cx.notify();
            return;
        };
        let kind = if skip {
            TopicDialogKind::SkipAccumulated {
                topic,
                consumer_group: self.store.group.as_str().to_owned(),
                clusters: vec![cluster_name],
            }
        } else {
            TopicDialogKind::ResetOffset {
                topic,
                consumer_group: self.store.group.as_str().to_owned(),
                clusters: vec![cluster_name],
                timestamp: current_epoch_millis(),
                force: false,
            }
        };
        let form = cx.new(|cx| TopicDialogForm::new(kind, window, cx));
        let title = form.read(cx).title();
        let confirm_label = form.read(cx).confirm_label();
        self.offset_dialog = Some(form.clone());
        let owner = cx.entity().downgrade();
        let on_ok = owner.clone();
        let on_close = owner;
        window.open_dialog(cx, move |dialog: Dialog, _, _| {
            let on_ok = on_ok.clone();
            let on_close = on_close.clone();
            let cancel_form = form.clone();
            let close_form = form.clone();
            let footer_form = form.clone();
            let focus_form = form.clone();
            dialog
                .title(editable_dialog_title(title))
                .w(px(520.))
                .confirm()
                .button_props(
                    DialogButtonProps::default()
                        .ok_text(tr(confirm_label))
                        .ok_variant(if skip {
                            ButtonVariant::Danger
                        } else {
                            ButtonVariant::Primary
                        })
                        .cancel_text(tr("Close")),
                )
                .child(form.clone())
                .footer(move |ok, cancel, window, cx| {
                    // The disabled button keeps its place. A second click must not reach the Close button.
                    let ok = if matches!(footer_form.read(cx).state.submission, TopicSubmissionState::Idle) {
                        ok(window, cx)
                    } else {
                        Button::new("consumer-offset-dialog-submitted")
                            .label(tr(confirm_label))
                            .disabled(true)
                            .into_any_element()
                    };
                    vec![
                        gpui::div()
                            .debug_selector(|| "consumer-offset-dialog-close".to_owned())
                            .child(cancel(window, cx)),
                        gpui::div()
                            .debug_selector(|| "consumer-offset-dialog-confirm".to_owned())
                            .child(ok),
                    ]
                })
                .on_ok(move |_, window, cx| {
                    let _ = on_ok.update(cx, |detail, cx| detail.submit_offset_dialog(window, cx));
                    focus_form.read(cx).keep_focus(window);
                    false
                })
                .on_cancel(move |_, _, cx| cancel_form.read(cx).can_cancel())
                .on_close(move |_, window, cx| {
                    close_form.update(cx, |form, cx| form.clear_sensitive(window, cx));
                    let _ = on_close.update(cx, |detail, cx| {
                        detail.offset_dialog = None;
                        detail.mutation_replay_blocked = false;
                        cx.notify();
                    });
                })
        });
        cx.notify();
    }

    fn submit_offset_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.mutation_task.is_some() || self.mutation_replay_blocked {
            return;
        }
        let Some(form) = self.offset_dialog.clone() else {
            return;
        };
        let command = match form.read(cx).prepare(cx) {
            Ok(PreparedTopicCommand::Reset(command)) => (command, false),
            Ok(PreparedTopicCommand::Skip(command)) => (command, true),
            Ok(_) => {
                form.update(cx, |form, cx| form.set_status("Unexpected offset command type.", cx));
                return;
            }
            Err(error) => {
                form.update(cx, |form, cx| form.set_status(error.summary(), cx));
                return;
            }
        };
        let Some(token) = form.update(cx, |form, _| form.state.begin_submit(self.revision)) else {
            return;
        };
        self.mutation_epoch = self.mutation_epoch.saturating_add(1);
        let topic_scope = TopicRequestScope {
            revision: self.revision,
            epoch: self.mutation_epoch,
        };
        let consumer_scope = ConsumerRequestScope {
            revision: self.revision,
            epoch: self.mutation_epoch,
            query_scope: Default::default(),
        };
        let group = self.store.group.clone();
        let (command, skip) = command;
        let services = self.services.clone();
        self.mutation_status = Some(if skip {
            "Skipping accumulated messages for one exact Topic/group/cluster…".into()
        } else {
            "Resetting offset for one exact Topic/group/cluster…".into()
        });
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = if skip {
                services.skip_topic_accumulated(topic_scope, command).await
            } else {
                services.reset_topic_offset(topic_scope, command).await
            };
            let reload = if matches!(
                result,
                Ok(TopicMutationResult::Applied { .. } | TopicMutationResult::AppliedReloadFailed { .. })
            ) {
                Some(services.consumer_progress(consumer_scope, group).await)
            } else {
                None
            };
            let _ = this.update_in(cx, |detail, _, cx| {
                detail.mutation_task = None;
                cx.notify();
                if consumer_scope.revision != detail.revision {
                    return;
                }
                detail.finish_offset_action(&result, reload);
                if !matches!(result, Ok(TopicMutationResult::Rejected(_))) {
                    cx.emit(ConsumerDetailIntent::OffsetsChanged);
                }
                let blocked = !matches!(
                    &result,
                    Ok(TopicMutationResult::Applied { outcome, .. }) if outcome.is_complete_success()
                );
                detail.mutation_replay_blocked = blocked;
                let partial_applied = matches!(
                    &result,
                    Ok(TopicMutationResult::Applied { outcome, .. }) if !outcome.is_complete_success()
                );
                form.update(cx, |form, cx| {
                    if !form.state.accepts(token, detail.revision) {
                        return;
                    }
                    form.state.submission = match result {
                        Ok(result @ TopicMutationResult::Rejected(_)) => TopicSubmissionState::Rejected(result),
                        Ok(result @ TopicMutationResult::Applied { .. }) if partial_applied => {
                            TopicSubmissionState::PartiallySucceeded(result)
                        }
                        Ok(TopicMutationResult::Applied { outcome, .. }) => {
                            TopicSubmissionState::Succeeded(Some(outcome))
                        }
                        Ok(result @ TopicMutationResult::AppliedReloadFailed { .. }) => {
                            TopicSubmissionState::AppliedReloadFailed(result)
                        }
                        Err(error) => TopicSubmissionState::Failed(error),
                    };
                    cx.notify();
                });
                cx.notify();
            });
        }));
    }

    fn finish_offset_action(
        &mut self,
        result: &Result<TopicMutationResult, UiError>,
        reload: Option<Result<ConsumerObservation<rocketmq_dashboard_common::ConsumerProgress>, UiError>>,
    ) {
        self.mutation_status = Some(match result {
            Ok(TopicMutationResult::Rejected(outcome)) => Message::formatted(
                "Offset action rejected (%{failed} target failures); it was not replayed.",
                [("failed", outcome.failed_count().to_string())],
            ),
            Ok(TopicMutationResult::Applied {
                outcome,
                inventory,
                consumers,
                invalidations,
            }) => {
                let _reload_metadata = (inventory.is_some(), consumers.is_some(), invalidations.len());
                Message::formatted(
                    "Offset action applied on %{applied} queue target(s).",
                    [("applied", outcome.applied_count().to_string())],
                )
            }
            Ok(TopicMutationResult::AppliedReloadFailed {
                outcome,
                invalidations,
                error,
            }) => {
                let _invalidation_count = invalidations.len();
                Message::with_messages(
                    "Offset action applied on %{applied} queue target(s), but Topic reload failed: %{error} The mutation was not replayed.",
                    [
                        ("applied", Message::raw(outcome.applied_count().to_string())),
                        ("error", Message::text(error.summary())),
                    ],
                )
            }
            Err(error) => Message::text(error.summary()),
        });
        if let Some(reload) = reload {
            match reload {
                Ok(progress) if matches!(progress, ConsumerObservation::Complete(_)) => {
                    self.store.progress.replace(progress.clone());
                    self.store.offset_actions.replace(progress);
                }
                Ok(_) => {
                    self.mutation_replay_blocked = true;
                    self.mutation_status = Some(
                        "The offsets were changed, but the new progress is incomplete. The previous progress remains visible. Close this dialog before a new action."
                            .into(),
                    );
                }
                Err(error) => {
                    self.store.progress.clear_with_error(error.clone());
                    self.store.offset_actions.clear_with_error(error);
                    self.mutation_status = Some(
                        "Offset action may have applied, but Consumer progress reload failed. Refresh before any retry; do not replay blindly."
                            .into(),
                    );
                }
            }
        }
    }

    fn apply_invalidations(&mut self, invalidations: &[ConsumerCacheInvalidation]) {
        let detail_resources_changed = invalidations.iter().any(|invalidation| {
            matches!(
                invalidation,
                ConsumerCacheInvalidation::Overview(group) | ConsumerCacheInvalidation::Progress(group)
                    if group == &self.store.group
            )
        });
        if detail_resources_changed {
            self.store.invalidate_overview_and_progress();
        }
    }
}
