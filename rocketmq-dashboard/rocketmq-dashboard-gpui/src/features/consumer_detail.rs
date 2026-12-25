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

//! Five-tab Consumer Sheet with lazy resources and explicit diagnostics.

#[path = "consumer_detail_mutations.rs"]
mod mutations;

#[path = "consumer_detail_render.rs"]
mod render;

#[path = "consumer_detail_progress.rs"]
mod progress;
pub(super) use progress::ProgressView;

use crate::features::consumers::{
    category_label, connection_label, observed_count, observed_value, query_scope_description, query_scope_switch,
    render_consumer_outcome,
};
use crate::i18n::{Language, Message, tr, tr_format};
use gpui::prelude::FluentBuilder as _;
use gpui::{
    Context, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _, Render, Styled as _, Task,
    Window, div,
};
use gpui_component::{
    IconName, Sizable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    scroll::ScrollableElement as _,
    tab::TabBar,
};
use rocketmq_dashboard_common::{
    CONSUMER_DIAGNOSTIC_MAX_BYTES, ConsumerCapabilities, ConsumerConfigPatchCommand, ConsumerDiagnosticKind,
    ConsumerDiagnosticRequest, ConsumerIdentity, ConsumerInventory, ConsumerMutationReport, ConsumerObservation,
    ConsumerTargetIdentity, ConsumerUnknownReason,
};

use crate::{
    components::{
        figures::{self, figure},
        focus_button::{focus_button, focus_tab},
        key_value, states,
    },
    features::{consumers_store::ConsumerDetailStore, topic_dialogs::TopicDialogForm},
    route::{AppRoute, ConsumerTab, RouteKey},
    services::AppServices,
    state::Loadable,
    theme::ActivePalette as _,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConsumerDetailIntent {
    Navigate(AppRoute),
    /// Opens the message search with this Topic. Nothing is searched yet.
    QueryMessages(String),
    /// Opens the dead-letter search with this group. Nothing is searched yet.
    QueryDlq,
    ReplaceRoute(AppRoute),
    QueryScopeChanged(rocketmq_dashboard_common::ConsumerQueryScope),
    InventoryReloaded(ConsumerInventory),
    /// The lag of this group changed, or can have changed.
    OffsetsChanged,
    Deleted(ConsumerInventory),
}

pub struct ConsumerDetail {
    services: AppServices,
    session_owner: Option<crate::services::SessionState>,
    access_task: Option<Task<()>>,
    revision: u64,
    pub store: ConsumerDetailStore,
    resource_task: Option<Task<()>>,
    diagnostic_task: Option<Task<()>>,
    mutation_task: Option<Task<()>>,
    targets: Vec<ConsumerTargetIdentity>,
    capabilities: ConsumerCapabilities,
    edit_draft: Option<ConsumerConfigPatchCommand>,
    mutation_epoch: u64,
    mutation_status: Option<Message>,
    mutation_outcome: Option<ConsumerMutationReport>,
    mutation_replay_blocked: bool,
    offset_dialog: Option<Entity<TopicDialogForm>>,
    mutation_dialog: Option<Entity<crate::features::consumer_dialogs::ConsumerDialogForm>>,
    query_scope: rocketmq_dashboard_common::ConsumerQueryScope,
    /// The client count of the list. The Progress tab does not request the clients itself.
    listed_clients: Option<ConsumerObservation<usize>>,
    progress_view: progress::ProgressView,
}

impl EventEmitter<ConsumerDetailIntent> for ConsumerDetail {}

impl ConsumerDetail {
    pub fn new(
        services: AppServices,
        revision: u64,
        group: ConsumerIdentity,
        tab: ConsumerTab,
        targets: Vec<ConsumerTargetIdentity>,
        capabilities: ConsumerCapabilities,
        query_scope: rocketmq_dashboard_common::ConsumerQueryScope,
        cx: &mut Context<Self>,
    ) -> Self {
        let session_owner = services.current_session();
        let mut detail = Self {
            services,
            session_owner,
            access_task: None,
            revision,
            store: ConsumerDetailStore::new(group, tab),
            resource_task: None,
            diagnostic_task: None,
            mutation_task: None,
            targets,
            capabilities,
            edit_draft: None,
            mutation_epoch: 0,
            mutation_status: None,
            mutation_outcome: None,
            mutation_replay_blocked: false,
            offset_dialog: None,
            mutation_dialog: None,
            query_scope,
            listed_clients: None,
            progress_view: Default::default(),
        };
        detail.refresh_active(cx);
        detail
    }

    pub(super) fn set_listed_clients(&mut self, clients: ConsumerObservation<usize>, cx: &mut Context<Self>) {
        if self.listed_clients.as_ref() != Some(&clients) {
            self.listed_clients = Some(clients);
            cx.notify();
        }
    }

    #[cfg(test)]
    pub(crate) fn mutation_status_for_test(&self) -> Option<String> {
        self.mutation_status.as_ref().map(ToString::to_string)
    }

    #[cfg(test)]
    pub(crate) fn mutation_dialog_for_test(
        &self,
    ) -> Option<Entity<crate::features::consumer_dialogs::ConsumerDialogForm>> {
        self.mutation_dialog.clone()
    }

    #[cfg(test)]
    pub(crate) fn offset_dialog_for_test(&self) -> Option<Entity<TopicDialogForm>> {
        self.offset_dialog.clone()
    }

    #[cfg(test)]
    pub(crate) fn offset_blockers_for_test(&self) -> (bool, bool, bool) {
        (
            self.mutation_task.is_some(),
            self.offset_dialog.is_some(),
            self.mutation_replay_blocked,
        )
    }

    #[cfg(test)]
    pub(crate) fn load_diagnostic_for_test(
        &mut self,
        client: rocketmq_dashboard_common::ConsumerClientIdentity,
        kind: ConsumerDiagnosticKind,
        cx: &mut Context<Self>,
    ) {
        self.load_diagnostic(client, kind, cx);
    }

    pub fn set_revision(&mut self, revision: u64, cx: &mut Context<Self>) {
        if revision != self.revision {
            self.revision = revision;
            self.store.clear_diagnostic();
            self.store.overview.clear();
            self.store.clients.clear();
            self.store.progress.clear();
            self.store.configuration.clear();
            self.store.offset_actions.clear();
            self.refresh_active(cx);
            cx.notify();
        }
    }

    pub(super) fn take_progress_view(&mut self) -> (ConsumerIdentity, ProgressView) {
        (self.store.group.clone(), std::mem::take(&mut self.progress_view))
    }

    pub(super) fn restore_progress_view(&mut self, view: ProgressView) {
        self.progress_view = view;
    }

    pub(super) fn has_pending_mutation(&self) -> bool {
        self.mutation_task.is_some()
    }

    #[cfg(test)]
    pub(super) fn set_mutation_task_for_test(&mut self, task: Option<Task<()>>) {
        self.mutation_task = task;
    }

    pub(super) fn clear_for_environment(&mut self, revision: u64, window: &mut gpui::Window, cx: &mut Context<Self>) {
        self.access_task = None;
        self.session_owner = None;
        self.revision = revision;
        self.resource_task = None;
        self.mutation_dialog = None;
        self.diagnostic_task = None;
        self.store.clear_diagnostic();
        self.store.overview.clear();
        self.store.clients.clear();
        self.store.progress.clear();
        self.store.configuration.clear();
        self.store.offset_actions.clear();
        self.targets.clear();
        self.edit_draft = None;
        self.mutation_status = None;
        self.mutation_outcome = None;
        if let Some(form) = self.offset_dialog.take() {
            form.update(cx, |form, cx| form.clear_sensitive(window, cx));
        }
        cx.notify();
    }

    pub(super) fn discard_queries(&mut self, cx: &mut Context<Self>) {
        self.access_task = None;
        self.session_owner = None;
        self.resource_task = None;
        self.diagnostic_task = None;
        self.store.clear_diagnostic();
        cx.notify();
    }

    pub fn set_tab(&mut self, tab: ConsumerTab, cx: &mut Context<Self>) {
        if tab != self.store.active_tab {
            self.diagnostic_task = None;
            self.store.clear_diagnostic();
            self.store.set_tab(tab);
            self.refresh_active(cx);
            if let Ok(group) = RouteKey::parse(self.store.group.as_str()) {
                cx.emit(ConsumerDetailIntent::ReplaceRoute(AppRoute::ConsumerDetail {
                    group,
                    tab,
                }));
            }
            cx.notify();
        }
    }

    pub fn retry_active(&mut self, cx: &mut Context<Self>) {
        match self.store.active_tab {
            ConsumerTab::Overview => self.store.overview.clear(),
            ConsumerTab::Clients => self.store.clients.clear(),
            ConsumerTab::Progress => self.store.progress.clear(),
            ConsumerTab::Configuration => self.store.configuration.clear(),
            ConsumerTab::OffsetActions => self.store.offset_actions.clear(),
        }
        self.refresh_active(cx);
    }

    fn refresh_active(&mut self, cx: &mut Context<Self>) {
        if self.services.current_session() != self.session_owner || !self.store.active_is_idle() {
            return;
        }
        let Some(mut request) = self.store.begin_active(self.revision) else {
            return;
        };
        request.scope.query_scope = self.query_scope;
        let services = self.services.clone();
        let group = self.store.group.clone();
        let tab = self.store.active_tab;
        self.resource_task = Some(cx.spawn(async move |this, cx| match tab {
            ConsumerTab::Overview => {
                let result = services.consumer_inventory(request.scope).await;
                let _ = this.update(cx, |detail, cx| {
                    detail.store.finish_overview(request, detail.revision, result);
                    cx.notify();
                });
            }
            ConsumerTab::Clients => {
                let result = services.consumer_clients(request.scope, group).await;
                let _ = this.update(cx, |detail, cx| {
                    detail.store.finish_clients(request, detail.revision, result);
                    cx.notify();
                });
            }
            ConsumerTab::Progress => {
                let result = services.consumer_progress(request.scope, group).await;
                let _ = this.update(cx, |detail, cx| {
                    detail.store.finish_progress(request, detail.revision, result);
                    cx.notify();
                });
            }
            ConsumerTab::Configuration => {
                let result = services.consumer_configuration(request.scope, group).await;
                let _ = this.update(cx, |detail, cx| {
                    detail.store.finish_configuration(request, detail.revision, result);
                    cx.notify();
                });
            }
            ConsumerTab::OffsetActions => {
                let result = services.consumer_progress(request.scope, group).await;
                let _ = this.update(cx, |detail, cx| {
                    detail.store.finish_offset_actions(request, detail.revision, result);
                    cx.notify();
                });
            }
        }));
    }

    fn load_diagnostic(
        &mut self,
        client: rocketmq_dashboard_common::ConsumerClientIdentity,
        kind: ConsumerDiagnosticKind,
        cx: &mut Context<Self>,
    ) {
        if self.services.current_session() != self.session_owner
            || self.capabilities.diagnostics != rocketmq_dashboard_common::CapabilityAvailability::Available
        {
            return;
        }
        let Some(mut load) = self.store.begin_diagnostic(self.revision, client.clone(), kind) else {
            return;
        };
        load.scope.query_scope = self.query_scope;
        let request = ConsumerDiagnosticRequest {
            group: self.store.group.clone(),
            client,
            kind,
            max_output_bytes: CONSUMER_DIAGNOSTIC_MAX_BYTES,
        };
        let services = self.services.clone();
        self.diagnostic_task = Some(cx.spawn(async move |this, cx| {
            let result = services.consumer_diagnostic(load.scope, request).await;
            let _ = this.update(cx, |detail, cx| {
                detail.store.finish_diagnostic(load, detail.revision, result);
                cx.notify();
            });
        }));
    }

    fn render_active(&self, window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let failed = match self.store.active_tab {
            ConsumerTab::Overview => failed_summary(&self.store.overview.state),
            ConsumerTab::Clients => failed_summary(&self.store.clients.state),
            ConsumerTab::Progress => failed_summary(&self.store.progress.state),
            ConsumerTab::Configuration => failed_summary(&self.store.configuration.state),
            ConsumerTab::OffsetActions => failed_summary(&self.store.offset_actions.state),
        };
        if let Some(summary) = failed {
            let retryable = match self.store.active_tab {
                ConsumerTab::Overview => failed_retryable(&self.store.overview.state),
                ConsumerTab::Clients => failed_retryable(&self.store.clients.state),
                ConsumerTab::Progress => failed_retryable(&self.store.progress.state),
                ConsumerTab::OffsetActions => failed_retryable(&self.store.offset_actions.state),
                ConsumerTab::Configuration => failed_retryable(&self.store.configuration.state),
            };
            return states::notice(states::NoticeTone::Danger, summary, cx).when(retryable, |this| {
                this.child(
                    focus_button("retry-consumer-tab")
                        .debug_selector(|| "retry-consumer-tab".into())
                        .label(tr("Retry"))
                        .small()
                        .outline()
                        .on_click(cx.listener(|detail, _, _, cx| detail.retry_active(cx))),
                )
            });
        }
        let body = match self.store.active_tab {
            ConsumerTab::Overview => self.render_overview(window, cx),
            ConsumerTab::Clients => self.render_clients(cx),
            ConsumerTab::Progress => self.render_progress(cx),
            ConsumerTab::Configuration => self.render_configuration(window, cx),
            ConsumerTab::OffsetActions => self.render_offset_actions(cx),
        };
        let refresh_failure = match self.store.active_tab {
            ConsumerTab::Overview => retained_failure(&self.store.overview.state),
            ConsumerTab::Clients => retained_failure(&self.store.clients.state),
            ConsumerTab::Progress => retained_failure(&self.store.progress.state),
            ConsumerTab::OffsetActions => retained_failure(&self.store.offset_actions.state),
            ConsumerTab::Configuration => retained_failure(&self.store.configuration.state),
        };
        div()
            .w_full()
            .min_w_0()
            .whitespace_normal()
            .flex()
            .flex_col()
            .gap_3()
            .when_some(refresh_failure, |this, (summary, retryable)| {
                this.child(
                    states::notice(states::NoticeTone::Warning, summary, cx)
                        .debug_selector(|| "consumer-tab-refresh-warning".into())
                        .when(retryable, |this| {
                            this.child(
                                focus_button("retry-consumer-tab-refresh")
                                    .debug_selector(|| "retry-consumer-tab-refresh".into())
                                    .label(tr("Retry"))
                                    .on_click(cx.listener(|detail, _, _, cx| detail.retry_active(cx))),
                            )
                        }),
                )
            })
            .child(body)
    }

    fn render_overview(&self, _window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let Some(group) = self.store.overview.state.value() else {
            return loading_or_empty(&self.store.overview.state);
        };
        let palette = cx.palette();
        let fact = |label: &'static str, value: String| {
            key_value::render(tr(label), value, palette.secondary_text, palette.text, palette.rule)
        };
        let brokers = group
            .targets
            .iter()
            .map(|target| format!("{} / {}", target.cluster_name(), target.broker_name()))
            .collect::<Vec<_>>();
        div()
            .w_full()
            .min_w_0()
            .flex()
            .flex_col()
            .gap_4()
            .child(figures::strip(
                [
                    figure(tr("Lag"), observed_count(&group.lag)),
                    figure(tr("Clients"), observed_value(&group.client_count)),
                ],
                cx,
            ))
            .child(figures::section(
                tr("Basic information"),
                Some(
                    focus_button("consumer-query-dlq")
                        .debug_selector(|| "consumer-query-dlq".to_owned())
                        .label(tr("Find dead-letter messages"))
                        .icon(IconName::ExternalLink)
                        .small()
                        .ghost()
                        .on_click(cx.listener(|_, _, _, cx| cx.emit(ConsumerDetailIntent::QueryDlq))),
                ),
                cx,
            ))
            .child(
                div()
                    .child(fact(
                        "Connection",
                        connection_label(&group.connection_state, Language::current()).to_owned(),
                    ))
                    .child(fact("Category", category_label(group.category).to_owned()))
                    .child(fact("Consume type", observed_value(&group.consume_type)))
                    .child(fact("Message model", observed_value(&group.message_model)))
                    .child(fact(
                        "Brokers",
                        if brokers.is_empty() {
                            tr("None reported").to_owned()
                        } else {
                            brokers.join(", ")
                        },
                    )),
            )
            .when(
                self.capabilities.delete == rocketmq_dashboard_common::CapabilityAvailability::Available
                    && !self.targets.is_empty(),
                |this| {
                    this.child(
                        div().flex().child(
                            focus_button("consumer-delete")
                                .label(tr("Delete Consumer group"))
                                .danger()
                                .outline()
                                .debug_selector(|| "consumer-delete".to_owned())
                                .on_click(cx.listener(|detail, _, window, cx| detail.request_delete(window, cx))),
                        ),
                    )
                },
            )
    }

    /// Copies through the session check, so a signed-out window cannot copy retained data.
    fn copy_button(
        &self,
        id: impl Into<gpui::ElementId>,
        label: &'static str,
        value: String,
        cx: &mut Context<Self>,
    ) -> Button {
        let session = self.session_owner.clone();
        let revision = self.revision;
        focus_button(id)
            .icon(IconName::Copy)
            .tooltip(tr(label))
            .xsmall()
            .ghost()
            .on_click(cx.listener(move |detail, _, window, cx| {
                detail.access_task = Some(crate::components::protected_action::copy(
                    detail.services.clone(),
                    session.clone(),
                    revision,
                    value.clone(),
                    window,
                    cx,
                ));
            }))
    }

    fn exact_cluster_for_broker(&self, broker_name: &str) -> Option<String> {
        let mut matches = self
            .targets
            .iter()
            .filter(|target| target.broker_name() == broker_name)
            .map(|target| target.cluster_name())
            .collect::<Vec<_>>();
        matches.sort_unstable();
        matches.dedup();
        (matches.len() == 1).then(|| matches[0].to_owned())
    }
}

impl Render for ConsumerDetail {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        const TABS: [(ConsumerTab, &str); 5] = [
            (ConsumerTab::Overview, "Overview"),
            (ConsumerTab::Clients, "Clients"),
            (ConsumerTab::Progress, "Progress"),
            (ConsumerTab::Configuration, "Configuration"),
            (ConsumerTab::OffsetActions, "Offset Actions"),
        ];
        let selected = TABS.iter().position(|(tab, _)| *tab == self.store.active_tab);
        let configuration = self.store.active_tab == ConsumerTab::Configuration;
        let connection = self.services.connection_state().config.connection_snapshot();
        let palette = cx.palette();
        let header = div()
            .flex_none()
            .w_full()
            .min_w_0()
            .px_4()
            .pt_3()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .items_start()
                    .gap_2()
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .whitespace_normal()
                            .text_lg()
                            .font_semibold()
                            .text_color(palette.heading)
                            .debug_selector(|| "consumer-detail-group".to_owned())
                            .child(self.store.group.as_str().to_owned()),
                    )
                    .child(
                        self.copy_button(
                            "consumer-copy-group",
                            "Copy group",
                            self.store.group.as_str().to_owned(),
                            cx,
                        )
                        .mt_1()
                        .flex_none()
                        .debug_selector(|| "consumer-copy-group".to_owned()),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_2()
                    .text_xs()
                    .text_color(palette.auxiliary_text)
                    .child(
                        div()
                            .flex_1()
                            .min_w(gpui::px(200.))
                            .whitespace_normal()
                            .child(if configuration {
                                tr_format!(
                                    "Configuration read: %{scope}",
                                    scope = query_scope_description(
                                        rocketmq_dashboard_common::ConsumerQueryScope::BrokerDirect,
                                        &connection
                                    ),
                                )
                            } else {
                                tr_format!(
                                    "Consumer reads: %{scope}",
                                    scope = query_scope_description(self.query_scope, &connection),
                                )
                            }),
                    )
                    .children(
                        query_scope_switch(self.query_scope, connection.scope)
                            .filter(|_| !configuration)
                            .map(|(label, scope)| {
                                focus_button("consumer-detail-query-scope")
                                    .debug_selector(|| "consumer-detail-query-scope".to_owned())
                                    .label(tr(label))
                                    .xsmall()
                                    .outline()
                                    .on_click(cx.listener(move |detail, _, _, cx| {
                                        detail.diagnostic_task = None;
                                        detail.store.clear_diagnostic();
                                        cx.emit(ConsumerDetailIntent::QueryScopeChanged(scope));
                                    }))
                            }),
                    ),
            )
            .child(
                TabBar::new("consumer-detail-tabs")
                    .underline()
                    .selected_index(selected.unwrap_or_default())
                    .children(TABS.map(|(_, label)| focus_tab().label(tr(label))))
                    .on_click(cx.listener(|detail, index: &usize, _, cx| {
                        if let Some((tab, _)) = TABS.get(*index) {
                            detail.set_tab(*tab, cx);
                        }
                    })),
            );
        let content = div()
            .w_full()
            .min_w_0()
            .whitespace_normal()
            .p_4()
            .flex()
            .flex_col()
            .gap_4()
            .when_some(self.mutation_status.as_ref(), |this, status| {
                this.child(states::notice(
                    states::NoticeTone::for_command(self.mutation_replay_blocked),
                    status.to_string(),
                    cx,
                ))
            })
            .when_some(self.mutation_outcome.clone(), |this, outcome| {
                this.child(render_consumer_outcome(
                    &outcome,
                    div().p_2(),
                    |index, applied| {
                        if applied {
                            format!("consumer-mutation-applied-{index}")
                        } else {
                            format!("consumer-mutation-failed-{index}")
                        }
                    },
                    cx,
                ))
            })
            .child(self.render_active(window, cx));
        div()
            .id("consumer-detail")
            .debug_selector(|| "consumer-detail".to_owned())
            .size_full()
            .min_w_0()
            .min_h_0()
            .flex()
            .flex_col()
            .child(header)
            .child(
                div()
                    .debug_selector(|| "consumer-detail-scroll".to_owned())
                    .flex_1()
                    .min_h_0()
                    .w_full()
                    .child(
                        div()
                            .id("consumer-detail-scroll")
                            .size_full()
                            .min_w_0()
                            .min_h_0()
                            .overflow_y_scrollbar()
                            .child(content),
                    ),
            )
    }
}

/// States what an incomplete observation leaves out. A complete one needs no words.
fn observation_notice<T>(observation: &ConsumerObservation<T>, cx: &gpui::App) -> Option<gpui::Div> {
    let text = match observation {
        ConsumerObservation::Complete(_) => return None,
        ConsumerObservation::Partial { .. } => observation_state_label(observation).to_owned(),
        ConsumerObservation::Unknown { reason } => {
            let reason = match reason {
                ConsumerUnknownReason::NotRequested => tr("This read was not requested."),
                ConsumerUnknownReason::Unsupported => tr("The endpoint does not support this read."),
                ConsumerUnknownReason::Unavailable => tr("The endpoint gave no result for this group."),
                ConsumerUnknownReason::InvalidResponse => tr("The answer could not be read."),
            };
            format!("{} {reason}", observation_state_label(observation))
        }
    };
    Some(states::notice(states::NoticeTone::Warning, text, cx))
}

fn observation_state_label<T>(observation: &ConsumerObservation<T>) -> &'static str {
    match observation {
        ConsumerObservation::Complete(_) => tr("Complete observation"),
        ConsumerObservation::Partial { .. } => tr("Partial observation — missing targets are not assumed empty."),
        ConsumerObservation::Unknown { .. } => tr("Unknown — no zero or offline value is inferred."),
    }
}

fn failed_summary<T>(state: &Loadable<T>) -> Option<String> {
    match state {
        Loadable::Failed { previous: None, error } => Some(error.localized_summary().to_owned()),
        _ => None,
    }
}

fn retained_failure<T>(state: &Loadable<T>) -> Option<(String, bool)> {
    match state {
        Loadable::Failed {
            previous: Some(_),
            error,
        } => Some((error.localized_summary().to_owned(), error.is_retryable())),
        _ => None,
    }
}

fn failed_retryable<T>(state: &Loadable<T>) -> bool {
    matches!(state, Loadable::Failed { error, .. } if error.is_retryable())
}

fn loading_or_empty<T>(state: &Loadable<T>) -> gpui::Div {
    match state {
        Loadable::Empty => div().child(tr("No authoritative data was returned.")),
        _ => div().child(tr("Loading…")),
    }
}

#[cfg(test)]
mod recovery_tests {
    use crate::state::{UiError, UiErrorCode};

    use super::*;

    #[test]
    fn refresh_failure_keeps_data_visible_and_exposes_recovery_separately() {
        let state = Loadable::ready("retained").fail(UiError::new("Refresh failed.", UiErrorCode::Connection, true));

        assert_eq!(state.value(), Some(&"retained"));
        assert_eq!(failed_summary(&state), None);
        assert_eq!(retained_failure(&state), Some(("Refresh failed.".to_owned(), true)));
    }

    #[test]
    fn initial_failure_has_no_recovery_button_when_retry_is_not_allowed() {
        let state: Loadable<()> =
            Loadable::InitialLoading.fail(UiError::new("Invalid request.", UiErrorCode::Validation, false));

        assert_eq!(failed_summary(&state), Some("Invalid request.".to_owned()));
        assert!(!failed_retryable(&state));
        assert_eq!(retained_failure(&state), None);
    }
}
