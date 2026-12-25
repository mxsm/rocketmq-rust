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

//! Broker Sheet inspector with independently loaded Overview, Runtime, and Config tabs.

#[path = "broker_config_editor.rs"]
mod editor;
#[path = "broker_inspector_render.rs"]
mod render;

use gpui::{
    AppContext as _, Context, Entity, EventEmitter, InteractiveElement as _, IntoElement as _, ListAlignment,
    ListState, ParentElement as _, Styled as _, Subscription, Task, Window, div, px,
};
use gpui_component::{
    Disableable as _, WindowExt as _,
    dialog::{Dialog, DialogButtonProps},
    input::{InputEvent, InputState},
};
use rocketmq_dashboard_common::BrokerIdentity;

use crate::{
    components::{dialog, focus_button::focus_button, toast},
    features::inspector_store::{ConfigSubmissionState, InspectorStore},
    i18n::{Message, editable_dialog_title, placeholder, tr},
    route::{AppRoute, BrokerTab, RouteKey},
    services::{AppServices, brokers::BrokerCacheInvalidation},
    state::Loadable,
    theme::ActivePalette as _,
};

use editor::ConfigEditor;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BrokerInspectorIntent {
    ConfigApplied(Vec<BrokerCacheInvalidation>),
    NavigateTab(crate::route::AppRoute),
}

pub struct BrokerInspector {
    services: AppServices,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    revision: u64,
    active_tab: BrokerTab,
    store: InspectorStore,
    runtime_filter: Entity<InputState>,
    config_filter: Entity<InputState>,
    /// Position in the key list of the active tab. Only the visible rows are drawn.
    entries: ListState,
    listed_keys: Vec<String>,
    config_editor: Option<Entity<ConfigEditor>>,
    _filters: [Subscription; 2],
    config_dialog_open: bool,
    overview_task: Option<Task<()>>,
    runtime_task: Option<Task<()>>,
    config_task: Option<Task<()>>,
    mutation_task: Option<Task<()>>,
}

impl EventEmitter<BrokerInspectorIntent> for BrokerInspector {}

impl BrokerInspector {
    pub fn new(
        window: &mut Window,
        services: AppServices,
        revision: u64,
        identity: BrokerIdentity,
        tab: BrokerTab,
        cx: &mut Context<Self>,
    ) -> Self {
        let runtime_filter =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Filter runtime keys", window, cx)));
        let config_filter =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Filter configuration keys", window, cx)));
        let filters = [
            cx.subscribe(&runtime_filter, |this, input, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    this.store.runtime_filter = input.read(cx).value().to_string();
                    cx.notify();
                }
            }),
            cx.subscribe(&config_filter, |this, input, event: &InputEvent, cx| {
                if matches!(event, InputEvent::Change) {
                    this.store.config_filter = input.read(cx).value().to_string();
                    cx.notify();
                }
            }),
        ];
        let session_owner = services.current_session();
        let mut inspector = Self {
            services,
            session_owner,
            access_task: None,
            revision,
            active_tab: tab,
            store: InspectorStore::new(identity, revision),
            runtime_filter,
            config_filter,
            entries: ListState::new(0, ListAlignment::Top, px(200.)),
            listed_keys: Vec::new(),
            config_editor: None,
            _filters: filters,
            config_dialog_open: false,
            overview_task: None,
            runtime_task: None,
            config_task: None,
            mutation_task: None,
        };
        inspector.refresh_overview(cx);
        inspector.refresh_active(cx);
        inspector
    }

    pub fn set_stale(&mut self, stale: bool, cx: &mut Context<Self>) {
        if stale {
            self.store.mark_stale();
            self.config_editor = None;
        } else {
            self.store.confirm_identity_revision(self.revision);
            self.refresh_overview(cx);
            self.refresh_active(cx);
        }
        cx.notify();
    }

    pub fn set_inventory_stale(&mut self, stale: bool, window: &mut Window, cx: &mut Context<Self>) {
        if stale {
            self.config_dialog_open = false;
            window.close_all_dialogs(cx);
        }
        self.set_stale(stale, cx);
    }

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        if revision != self.revision {
            self.revision = revision;
            self.store.mark_stale();
            self.config_dialog_open = false;
            self.config_editor = None;
            cx.notify();
        }
    }

    pub(super) fn has_pending_mutation(&self) -> bool {
        self.mutation_task.is_some()
    }

    #[cfg(test)]
    pub(crate) fn runtime_filter_for_test(&self) -> Entity<InputState> {
        self.runtime_filter.clone()
    }

    #[cfg(test)]
    pub(super) fn set_mutation_task_for_test(&mut self, task: Option<Task<()>>) {
        self.mutation_task = task;
    }

    #[cfg(test)]
    pub(super) fn take_query_tasks_for_test(&mut self) -> Vec<Task<()>> {
        [
            self.overview_task.take(),
            self.runtime_task.take(),
            self.config_task.take(),
        ]
        .into_iter()
        .flatten()
        .collect()
    }

    #[cfg(test)]
    pub(super) fn submit_value_for_test(
        &mut self,
        key: &str,
        value: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.store.set_draft_value(key, value).expect("editable test value");
        self.submit_config(window, cx);
    }

    pub(super) fn clear_for_environment(&mut self, revision: u64, cx: &mut Context<Self>) {
        self.access_task = None;
        self.session_owner = None;
        self.revision = revision;
        self.overview_task = None;
        self.runtime_task = None;
        self.config_task = None;
        self.store.mark_stale();
        self.config_editor = None;
        self.config_dialog_open = false;
        cx.notify();
    }

    pub fn consume_invalidations(&mut self, invalidations: &[BrokerCacheInvalidation], cx: &mut Context<Self>) {
        if invalidations.contains(&BrokerCacheInvalidation::BrokerRuntime(self.store.identity.clone())) {
            self.store.runtime.invalidate();
            self.refresh_runtime(cx);
        }
    }

    fn set_tab(&mut self, tab: BrokerTab, cx: &mut Context<Self>) {
        self.active_tab = tab;
        self.refresh_active(cx);
        if let Ok(broker) = RouteKey::parse(self.store.identity.address.clone()) {
            cx.emit(BrokerInspectorIntent::NavigateTab(AppRoute::BrokerDetail {
                broker,
                tab,
            }));
        }
        cx.notify();
    }

    fn refresh_active(&mut self, cx: &mut Context<Self>) {
        match self.active_tab {
            BrokerTab::Overview if matches!(self.store.overview.state, Loadable::Idle) => self.refresh_overview(cx),
            BrokerTab::Runtime if matches!(self.store.runtime.state, Loadable::Idle) => self.refresh_runtime(cx),
            BrokerTab::Configuration if matches!(self.store.config.state, Loadable::Idle) => {
                self.refresh_config(false, cx);
            }
            BrokerTab::Overview | BrokerTab::Runtime | BrokerTab::Configuration => {}
        }
    }

    fn refresh_overview(&mut self, cx: &mut Context<Self>) {
        if self.services.current_session() != self.session_owner {
            return;
        }
        let Some(request) = self.store.begin_overview(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let revision = self.revision;
        let identity = self.store.identity.clone();
        self.overview_task = Some(cx.spawn(async move |this, cx| {
            let result = services
                .broker_inventory(revision)
                .await
                .map(|items| items.into_iter().find(|item| item.identity == identity));
            let _ = this.update(cx, |inspector, cx| {
                inspector.store.finish_overview(request, inspector.revision, result);
                cx.notify();
            });
        }));
    }

    fn refresh_runtime(&mut self, cx: &mut Context<Self>) {
        if self.services.current_session() != self.session_owner {
            return;
        }
        let Some(request) = self.store.begin_runtime(self.revision) else {
            return;
        };
        let services = self.services.clone();
        let revision = self.revision;
        let identity = self.store.identity.clone();
        self.runtime_task = Some(cx.spawn(async move |this, cx| {
            let result = services.broker_runtime(revision, identity).await;
            let _ = this.update(cx, |inspector, cx| {
                inspector.store.finish_runtime(request, inspector.revision, result);
                cx.notify();
            });
        }));
    }

    fn refresh_config(&mut self, preserve_draft: bool, cx: &mut Context<Self>) {
        if self.services.current_session() != self.session_owner {
            return;
        }
        if preserve_draft {
            self.sync_draft_from_inputs(cx);
        }
        let Some(request) = self.store.begin_config(self.revision, preserve_draft) else {
            return;
        };
        let services = self.services.clone();
        let revision = self.revision;
        let identity = self.store.identity.clone();
        self.config_task = Some(cx.spawn(async move |this, cx| {
            let result = services.broker_config(revision, identity).await;
            let failure = result.as_ref().err().map(|error| Message::text(error.summary()));
            let _ = this.update(cx, |inspector, cx| {
                if inspector.store.finish_config(request, inspector.revision, result)
                    && let Some(editor) = &inspector.config_editor
                {
                    let draft = inspector.store.draft().clone();
                    let loaded = inspector.store.editable_values();
                    editor.update(cx, |editor, cx| match failure {
                        Some(failure) => editor.report(failure, cx),
                        None => editor.reconcile(draft, loaded, cx),
                    });
                }
                cx.notify();
            });
        }));
    }

    fn sync_draft_from_inputs(&mut self, cx: &mut Context<Self>) {
        let values = self
            .config_editor
            .as_ref()
            .map(|editor| editor.read(cx).values(cx))
            .unwrap_or_default();
        for (key, value) in values {
            let _ = self.store.set_draft_value(&key, value);
        }
    }

    fn request_save(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.sync_draft_from_inputs(cx);
        let submission = match self.store.prepare_submission() {
            Ok(Some(submission)) => submission,
            Ok(None) => return,
            Err(error) => {
                toast::ToastHost::error(error.summary(), window, cx);
                return;
            }
        };
        let confirmation = submission.confirmation;
        let impact = Message::formatted(
            "The new values apply to this Broker at once. The Broker refuses them if its configuration is no longer at version %{generation}.",
            [("generation", confirmation.generation.to_string())],
        );
        let changes = confirmation.changes;
        let inspector = cx.entity().downgrade();
        dialog::Confirm::new("Apply Broker configuration?", impact, "Apply")
            .target(format!("{} · {}", confirmation.broker_name, confirmation.address))
            .details(move |cx| editor::render_changes(&changes, cx))
            .open(
                move |_, window, cx| {
                    let _ = inspector.update(cx, |inspector, cx| inspector.submit_config(window, cx));
                    true
                },
                window,
                cx,
            );
    }

    fn open_config_editor(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.config_dialog_open || !self.store.write_ready() {
            return;
        }
        let (draft, loaded) = (self.store.draft().clone(), self.store.editable_values());
        let editor = cx.new(|cx| ConfigEditor::new(draft, loaded, window, cx));
        self.config_editor = Some(editor.clone());
        let inspector = cx.entity().downgrade();
        let on_ok = inspector.clone();
        let on_cancel = inspector.clone();
        let on_close = inspector.clone();
        self.config_dialog_open = true;
        let target = format!("{} · {}", self.store.identity.broker_name, self.store.identity.address);
        window.open_dialog(cx, move |dialog: Dialog, window, cx| {
            let palette = cx.palette();
            let on_ok = on_ok.clone();
            let on_cancel = on_cancel.clone();
            let on_close = on_close.clone();
            let footer_editor = editor.clone();
            dialog
                .title(editable_dialog_title("Edit Broker configuration"))
                .w(px(760.))
                .margin_top(px(24.))
                .max_h(window.viewport_size().height - px(48.))
                .confirm()
                .button_props(
                    DialogButtonProps::default()
                        .ok_text(tr("Review changes"))
                        .cancel_text(tr("Cancel")),
                )
                .footer(move |ok, cancel, window, cx| {
                    let review = if footer_editor.read(cx).change_count(cx) == 0 {
                        focus_button("broker-config-nothing-to-review")
                            .label(tr("Review changes"))
                            .disabled(true)
                            .into_any_element()
                    } else {
                        ok(window, cx)
                    };
                    vec![
                        div()
                            .debug_selector(|| "broker-config-editor-cancel".to_owned())
                            .child(cancel(window, cx)),
                        div()
                            .debug_selector(|| "broker-config-editor-review".to_owned())
                            .child(review),
                    ]
                })
                .child(
                    div()
                        .mb_3()
                        .text_sm()
                        .text_color(palette.secondary_text)
                        .child(target.clone()),
                )
                .child(editor.clone())
                .on_ok(move |_, window, cx| {
                    let _ = on_ok.update(cx, |inspector, cx| inspector.request_save(window, cx));
                    false
                })
                .on_cancel(move |_, _, cx| {
                    let _ = on_cancel.update(cx, |inspector, cx| {
                        // A sent update still has to report its result.
                        if !matches!(inspector.store.submission, ConfigSubmissionState::Submitting) {
                            inspector.store.cancel_draft();
                        }
                        inspector.config_editor = None;
                        cx.notify();
                    });
                    true
                })
                .on_close(move |_, _, cx| {
                    let _ = on_close.update(cx, |inspector, cx| {
                        inspector.config_dialog_open = false;
                        inspector.config_editor = None;
                        cx.notify();
                    });
                })
        });
        cx.notify();
    }

    /// Closing from code does not run the close handler of the dialog.
    fn close_config_editor(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.config_dialog_open = false;
        self.config_editor = None;
        window.close_all_dialogs(cx);
    }

    fn submit_config(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let submission = match self.store.begin_submit(self.revision) {
            Ok(Some(submission)) => submission,
            Ok(None) => return,
            Err(error) => {
                toast::ToastHost::error(error.summary(), window, cx);
                return;
            }
        };
        let services = self.services.clone();
        let revision = self.revision;
        self.mutation_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.patch_broker_config(revision, submission.patch).await;
            let _ = this.update_in(cx, |inspector, window, cx| {
                inspector.mutation_task = None;
                cx.notify();
                let applied_invalidations = result.as_ref().ok().and_then(|result| match result {
                    crate::services::brokers::BrokerConfigMutationResult::Applied { invalidations, .. } => {
                        Some(invalidations.clone())
                    }
                    crate::services::brokers::BrokerConfigMutationResult::AppliedReloadFailed {
                        invalidations, ..
                    } => Some(invalidations.clone()),
                    crate::services::brokers::BrokerConfigMutationResult::GenerationConflict { .. } => None,
                });
                if !inspector.store.finish_submit(inspector.revision, result) {
                    return;
                }
                if let Some(invalidations) = applied_invalidations {
                    inspector.close_config_editor(window, cx);
                    if matches!(inspector.store.submission, ConfigSubmissionState::Succeeded { .. }) {
                        toast::ToastHost::success("Broker configuration updated", window, cx);
                    } else {
                        // The Broker has the values. Only the read is left to repeat, from the tab itself.
                        toast::ToastHost::error(
                            "The update is saved, but the configuration could not be loaded again.",
                            window,
                            cx,
                        );
                    }
                    cx.emit(BrokerInspectorIntent::ConfigApplied(invalidations));
                } else {
                    inspector.open_submission_recovery(window, cx);
                }
                cx.notify();
            });
        }));
    }

    fn open_submission_recovery(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let inspector = cx.entity().downgrade();
        match &self.store.submission {
            ConfigSubmissionState::GenerationConflict {
                expected_generation,
                actual_generation,
            } => dialog::open_confirm(
                "Broker configuration changed",
                Message::formatted(
                    "Nothing was changed. The Broker is at version %{actual_generation}, and this edit started from version %{expected_generation}. Load the current version and keep your changes?",
                    [
                        ("actual_generation", actual_generation.to_string()),
                        ("expected_generation", expected_generation.to_string()),
                    ],
                ),
                "Reload",
                move |_, _window, cx| {
                    let _ = inspector.update(cx, |inspector, cx| inspector.refresh_config(true, cx));
                    true
                },
                window,
                cx,
            ),
            // Sending the same values again cannot help. They have to be edited first.
            ConfigSubmissionState::Failed(error) if !error.is_retryable() => {
                let failure = error.summary();
                match &self.config_editor {
                    Some(editor) => editor.update(cx, |editor, cx| editor.report(failure.into(), cx)),
                    None => toast::ToastHost::error(failure, window, cx),
                }
            }
            ConfigSubmissionState::Failed(error) => dialog::open_confirm(
                "Broker configuration update failed",
                Message::with_messages(
                    "%{error} Your changes are kept. Send the same update again?",
                    [("error", Message::text(error.summary()))],
                ),
                "Retry",
                move |_, window, cx| {
                    let _ = inspector.update(cx, |inspector, cx| inspector.submit_config(window, cx));
                    true
                },
                window,
                cx,
            ),
            ConfigSubmissionState::Idle
            | ConfigSubmissionState::Submitting
            | ConfigSubmissionState::AppliedReloadFailed { .. }
            | ConfigSubmissionState::Succeeded { .. } => {}
        }
    }
}

#[cfg(test)]
#[path = "broker_inspector_tests.rs"]
mod tests;
