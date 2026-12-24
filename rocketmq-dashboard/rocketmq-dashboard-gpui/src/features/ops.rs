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

//! OPS Connection, Security, and Storage product workflows.

#[path = "ops_storage.rs"]
mod storage;

use std::collections::BTreeMap;

use gpui::{
    AppContext as _, Context, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _, Render,
    Styled as _, Task, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _, Selectable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    input::{Input, InputState},
    scroll::ScrollableElement as _,
};
use rocketmq_dashboard_common::{
    CredentialSourceKind, EndpointAvailability, EndpointHealth, EnvironmentId, TransportSettings,
};

use crate::{
    components::{
        dialog, states,
        status_badge::{self, BadgeTone},
        toast,
    },
    i18n::{Message, placeholder, tr, tr_format},
    infrastructure::{
        auth_state::{
            ADMIN_ACCESS_KEY_ENV, ADMIN_SECRET_KEY_ENV, ADMIN_SECURITY_TOKEN_ENV, LOGIN_PASSWORD_ENV,
            LOGIN_USERNAME_ENV,
        },
        config_store::{DesktopConfig, FoundationFlags},
        environment_store::EnvironmentCatalog,
    },
    services::{AppServices, ConfigMutation, ConfigUpdated},
    state::UiError,
};

/// OPS section selected by the operator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OpsSection {
    /// Endpoint and transport management.
    #[default]
    Connection,
    /// Authentication and credential source status.
    Security,
    /// Read-only persistence information.
    Storage,
}

/// Session-flow intents emitted by Security and handled by the root session owner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpsIntent {
    /// Reuse the Login flow.
    SignIn,
    /// Clear the in-memory session through the root service flow.
    SignOut,
}

/// Entity-owned OPS state with stable input and async task ownership.
pub struct OpsView {
    services: AppServices,
    endpoint_input: Entity<InputState>,
    environment_name_input: Entity<InputState>,
    environments: Option<EnvironmentCatalog>,
    section: OpsSection,
    config: DesktopConfig,
    transport_draft: TransportSettings,
    transport_dirty: bool,
    security_only: bool,
    local_authenticated: bool,
    health: BTreeMap<String, EndpointHealth>,
    loaded: bool,
    busy: bool,
    error: Option<UiError>,
    task: Option<Task<()>>,
    storage: storage::OpsStorage,
    native_storage: Entity<super::storage_setup::StorageSetupView>,
}

impl EventEmitter<ConfigUpdated> for OpsView {}
impl EventEmitter<OpsIntent> for OpsView {}

impl OpsView {
    /// Creates the page and its stable endpoint editor.
    pub fn new(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let endpoint_input = cx.new(|cx| InputState::new(window, cx).placeholder("nameserver.example:9876"));
        let environment_name_input =
            cx.new(|cx| InputState::new(window, cx).placeholder(placeholder("Environment name", window, cx)));
        let state = services.connection_state();
        let config = state.config;
        let storage = storage::OpsStorage::new(&config, window, cx);
        let native_storage = cx.new(|cx| {
            super::storage_setup::StorageSetupView::new(
                services.clone(),
                super::storage_setup::StorageSetupMode::Preferences,
                cx,
            )
        });
        Self {
            services,
            endpoint_input,
            environment_name_input,
            environments: state.environments,
            section: OpsSection::Connection,
            transport_draft: config.transport,
            config,
            transport_dirty: false,
            security_only: false,
            local_authenticated: false,
            health: BTreeMap::new(),
            loaded: false,
            busy: false,
            error: None,
            task: None,
            storage,
            native_storage,
        }
    }

    /// Synchronizes after startup or a sibling page update without discarding a dirty transport draft.
    pub fn sync_from_services(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let state = self.services.connection_state();
        let config = state.config;
        self.environments = state.environments;
        if self.config.revision != config.revision {
            self.health.clear();
        }
        self.config = config;
        if !self.transport_dirty {
            self.transport_draft = self.config.transport;
        }
        if !self.storage.dirty {
            self.storage.reset(&self.config, window, cx);
        }
        self.loaded = true;
        cx.notify();
    }

    /// Synchronizes the root-owned local session marker for Security actions.
    pub fn sync_local_session(&mut self, authenticated: bool, cx: &mut Context<Self>) {
        self.local_authenticated = authenticated;
        cx.notify();
    }

    /// Restricts the view to Security for unauthenticated recovery.
    pub fn show_security_recovery(&mut self, enabled: bool, cx: &mut Context<Self>) {
        self.security_only = enabled;
        if enabled {
            self.section = OpsSection::Security;
        }
        cx.notify();
    }

    /// Clears an obsolete recoverable operation error after a later configuration succeeds.
    pub fn clear_recoverable_error(&mut self, cx: &mut Context<Self>) {
        if self.error.take().is_some() {
            cx.notify();
        }
    }

    fn set_section(&mut self, section: OpsSection, window: &mut Window, cx: &mut Context<Self>) {
        self.section = section;
        if section == OpsSection::Storage {
            self.refresh_storage(window, cx);
        }
        cx.notify();
    }

    fn request_section(&mut self, section: OpsSection, window: &mut Window, cx: &mut Context<Self>) {
        if self.section == section {
            return;
        }
        if !self.transport_dirty || self.section != OpsSection::Connection {
            self.set_section(section, window, cx);
            return;
        }
        let view = cx.entity().downgrade();
        dialog::open_confirm(
            "Discard transport draft?",
            "TLS/VIP changes have not been saved. Discard them before changing sections?",
            "Discard",
            move |_, window, cx| {
                let _ = view.update(cx, |this, cx| {
                    this.discard_transport(cx);
                    this.set_section(section, window, cx);
                });
                true
            },
            window,
            cx,
        );
    }

    /// Returns whether closing or navigating away must ask before discarding transport edits.
    pub const fn has_unsaved_transport(&self) -> bool {
        self.transport_dirty
    }

    /// Discards an unsaved transport draft after an explicit confirmation.
    pub fn discard_unsaved_transport(&mut self, cx: &mut Context<Self>) {
        self.discard_transport(cx);
    }

    /// Clears edits that belong to the previous environment without cancelling configuration work.
    pub fn clear_environment_drafts(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.sync_from_services(window, cx);
        self.transport_draft = self.config.transport;
        self.transport_dirty = false;
        self.health.clear();
        self.storage.task = None;
        self.storage.status = None;
        self.storage.status_error = None;
        self.storage.loading = false;
        if self.section == OpsSection::Storage {
            self.refresh_storage(window, cx);
        }
        self.endpoint_input
            .update(cx, |input, cx| input.set_value("", window, cx));
        cx.notify();
    }

    #[cfg(test)]
    pub(crate) fn environment_name_input_for_test(&self) -> Entity<InputState> {
        self.environment_name_input.clone()
    }

    fn request_create_environment(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let name = self.environment_name_input.read(cx).value().trim().to_owned();
        if name.is_empty() || self.busy {
            return;
        }
        self.confirm_environment_change(
            ConfigMutation::CreateEnvironment(name.clone()),
            Message::formatted(
                "Create and select %{name} with no endpoints. Configure its connection after switching.",
                [("name", name)],
            ),
            window,
            cx,
        );
    }

    fn request_switch_environment(
        &mut self,
        id: EnvironmentId,
        name: String,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.busy {
            return;
        }
        self.confirm_environment_change(
            ConfigMutation::SwitchEnvironment(id),
            Message::formatted(
                "Switch to %{name} and its saved connection. Current lists, selections, and details will be cleared.",
                [("name", name)],
            ),
            window,
            cx,
        );
    }

    fn confirm_environment_change(
        &mut self,
        mutation: ConfigMutation,
        description: Message,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let description = if self.transport_dirty {
            Message::with_messages(
                "%{description} Unsaved TLS/VIP changes will be discarded.",
                [("description", description)],
            )
        } else {
            description
        };
        let view = cx.entity().downgrade();
        dialog::open_confirm(
            "Change environment",
            description,
            "Continue",
            move |_, window, cx| {
                let _ = view.update(cx, |this, cx| {
                    this.discard_transport(cx);
                    this.run_mutation(mutation.clone(), false, window, cx);
                });
                true
            },
            window,
            cx,
        );
    }

    #[cfg(test)]
    pub fn mark_transport_dirty(&mut self, cx: &mut Context<Self>) {
        self.transport_draft.use_tls = !self.config.transport.use_tls;
        self.transport_dirty = true;
        cx.notify();
    }

    #[cfg(test)]
    pub fn add_nameserver_for_test(&mut self, address: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::AddNameServer(address.into()), false, window, cx);
    }

    #[cfg(test)]
    pub fn save_transport_for_test(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.transport_draft.use_tls = !self.config.transport.use_tls;
        self.transport_dirty = true;
        self.save_transport(window, cx);
    }

    #[cfg(test)]
    pub fn set_recoverable_error_for_test(&mut self, error: UiError, cx: &mut Context<Self>) {
        self.error = Some(error);
        cx.notify();
    }

    #[cfg(test)]
    pub fn has_recoverable_error(&self) -> bool {
        self.error.is_some()
    }

    fn add_nameserver(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let address = self.endpoint_input.read(cx).value().to_string();
        self.run_mutation(ConfigMutation::AddNameServer(address), true, window, cx);
    }

    fn request_switch(&mut self, address: String, window: &mut Window, cx: &mut Context<Self>) {
        let old = self
            .config
            .current_nameserver
            .clone()
            .map_or_else(|| Message::text("Not configured"), Message::raw);
        let description = Message::with_messages(
            "Switch NameServer from %{old} to %{address}. In-flight reads become stale; writes are never replayed.",
            [("old", old), ("address", Message::raw(address.clone()))],
        );
        let view = cx.entity().downgrade();
        dialog::open_confirm(
            "Switch NameServer",
            description,
            "Switch",
            move |_, window, cx| {
                let address = address.clone();
                let _ = view.update(cx, |this, cx| {
                    this.run_mutation(ConfigMutation::SwitchNameServer(address), false, window, cx);
                });
                true
            },
            window,
            cx,
        );
    }

    fn request_remove(
        &mut self,
        address: String,
        replacement: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let active = self.config.scope == rocketmq_dashboard_common::ConnectionScope::NameServer
            && self.config.current_nameserver.as_deref() == Some(address.as_str());
        if active && replacement.is_none() {
            self.error = Some(UiError::new(
                "Choose a specific replacement before removing the active NameServer.",
                crate::state::UiErrorCode::Validation,
                false,
            ));
            cx.notify();
            return;
        }
        let impact = replacement.as_deref().map_or_else(
            || Message::formatted("Remove NameServer %{address}.", [("address", address.clone())]),
            |next| {
                Message::formatted(
                    "Remove active NameServer %{address} and explicitly replace it with %{next}.",
                    [("address", address.clone()), ("next", next.to_owned())],
                )
            },
        );
        let view = cx.entity().downgrade();
        dialog::Confirm::new("Remove NameServer", impact, "Remove")
            .target(address.clone())
            .destructive()
            .open(
                move |_, window, cx| {
                    let address = address.clone();
                    let replacement = replacement.clone();
                    let _ = view.update(cx, |this, cx| {
                        this.run_mutation(
                            ConfigMutation::RemoveNameServer { address, replacement },
                            false,
                            window,
                            cx,
                        );
                    });
                    true
                },
                window,
                cx,
            );
    }

    fn toggle_tls(&mut self, cx: &mut Context<Self>) {
        self.transport_draft.use_tls = !self.transport_draft.use_tls;
        self.transport_dirty = true;
        cx.notify();
    }

    fn toggle_vip(&mut self, cx: &mut Context<Self>) {
        self.transport_draft.use_vip_channel = !self.transport_draft.use_vip_channel;
        self.transport_dirty = true;
        cx.notify();
    }

    fn discard_transport(&mut self, cx: &mut Context<Self>) {
        self.transport_draft = self.config.transport;
        self.transport_dirty = false;
        self.error = None;
        cx.notify();
    }

    fn save_transport(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::SaveTransport(self.transport_draft), false, window, cx);
    }

    fn reload(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::Reload, false, window, cx);
    }

    fn set_auth_enabled(&mut self, enabled: bool, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::SetAuthEnabled(enabled), false, window, cx);
    }

    fn request_disabled_sign_in(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let view = cx.entity().downgrade();
        crate::features::login::confirm_disabled_sign_in().open(
            move |_, window, cx| {
                let _ = view.update(cx, |this, cx| this.set_auth_enabled(false, window, cx));
                true
            },
            window,
            cx,
        );
    }

    fn set_credential_source(&mut self, source: CredentialSourceKind, window: &mut Window, cx: &mut Context<Self>) {
        self.run_mutation(ConfigMutation::SetCredentialSource(source), false, window, cx);
    }

    fn request_sign_in(&mut self, cx: &mut Context<Self>) {
        cx.emit(OpsIntent::SignIn);
    }

    fn request_sign_out(&mut self, cx: &mut Context<Self>) {
        cx.emit(OpsIntent::SignOut);
    }

    fn run_mutation(
        &mut self,
        mutation: ConfigMutation,
        clear_input: bool,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.busy {
            return;
        }
        self.busy = true;
        self.error = None;
        let services = self.services.clone();
        let request_revision = self.config.revision;
        let transport_save = matches!(mutation, ConfigMutation::SaveTransport(_));
        let history_save = matches!(mutation, ConfigMutation::SaveHistorySettings { .. });
        let create_environment = matches!(mutation, ConfigMutation::CreateEnvironment(_));
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            let (progress, mut updates) = tokio::sync::mpsc::unbounded_channel();
            let mut operation = Box::pin(services.mutate_with_progress(mutation, progress));
            let result = loop {
                tokio::select! {
                    update = updates.recv() => {
                        if let Some(update) = update {
                            let _ = this.update_in(cx, |_this, _window, cx| {
                                cx.emit(update);
                                cx.notify();
                            });
                        }
                    }
                    result = &mut operation => break result,
                }
            };
            while let Ok(update) = updates.try_recv() {
                let _ = this.update_in(cx, |_this, _window, cx| {
                    cx.emit(update);
                    cx.notify();
                });
            }
            let current_revision = services.connection_state().config.revision;
            let _ = this.update_in(cx, |this, window, cx| {
                this.busy = false;
                this.environments = this.services.connection_state().environments;
                let stale = match &result {
                    Ok(update) => update.config.revision != current_revision,
                    Err(_) => current_revision != request_revision && !transport_save && !history_save,
                };
                if stale {
                    this.config = this.services.connection_state().config;
                    if !this.storage.dirty {
                        this.storage.reset(&this.config, window, cx);
                    }
                    if this.section == OpsSection::Storage {
                        this.refresh_visible_storage(window, cx);
                    }
                    cx.notify();
                    return;
                }
                match result {
                    Ok(update) => {
                        this.config = update.config;
                        this.transport_draft = this.config.transport;
                        this.transport_dirty = false;
                        this.loaded = true;
                        if history_save || !this.storage.dirty {
                            this.storage.reset(&this.config, window, cx);
                        }
                        this.error = update.connection_warning;
                        if clear_input {
                            this.endpoint_input
                                .update(cx, |input, cx| input.set_value("", window, cx));
                        }
                        if create_environment {
                            this.environment_name_input
                                .update(cx, |input, cx| input.set_value("", window, cx));
                        }
                        toast::ToastHost::success("Configuration updated", window, cx);
                    }
                    Err(error) => {
                        // The persisted state may have rolled back, but the attempted draft remains available
                        // for correction and an explicit retry.
                        if transport_save || history_save {
                            this.config = this.services.connection_state().config;
                            if transport_save {
                                this.transport_dirty = true;
                            }
                        }
                        this.error = Some(error);
                        if history_save {
                            this.storage.inputs[0].update(cx, |input, cx| input.focus(window, cx));
                        } else {
                            this.endpoint_input.update(cx, |input, cx| input.focus(window, cx));
                        }
                    }
                }
                if this.section == OpsSection::Storage {
                    this.refresh_visible_storage(window, cx);
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn check_all(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        self.busy = true;
        self.error = None;
        let services = self.services.clone();
        let request_revision = self.config.revision;
        self.task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.check_all_nameservers().await;
            let current_revision = services.connection_state().config.revision;
            let _ = this.update_in(cx, |this, _window, cx| {
                this.busy = false;
                if current_revision != request_revision {
                    cx.notify();
                    return;
                }
                match result {
                    Ok(results) => {
                        this.health = results
                            .into_iter()
                            .map(|health| (health.endpoint.clone(), health))
                            .collect();
                    }
                    Err(error) => this.error = Some(error),
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn render_environments(&self, cx: &Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        let state = self.services.connection_state();
        let unassigned_monitors = self
            .environments
            .as_ref()
            .map_or(0, |catalog| catalog.unassigned_monitor_rules);
        let mut view = div()
            .p_4()
            .border_1()
            .border_color(theme.border)
            .rounded(theme.radius)
            .flex()
            .flex_col()
            .gap_3()
            .child(div().font_semibold().child(tr("Environments")))
            .child(div().text_sm().text_color(theme.muted_foreground).child(tr(
                "Choose a profile for each cluster. Endpoint and TLS/VIP edits remain in the selected environment.",
            )))
            .child(
                div()
                    .flex()
                    .flex_wrap()
                    .gap_2()
                    .child(Input::new(&self.environment_name_input).w(px(280.)))
                    .child(
                        Button::new("create-environment")
                            .debug_selector(|| "create-environment".to_owned())
                            .label(tr("Create environment"))
                            .disabled(self.busy || self.environments.is_none())
                            .on_click(cx.listener(|this, _, window, cx| this.request_create_environment(window, cx))),
                    ),
            );
        if let Some(catalog) = &self.environments {
            for (index, profile) in catalog.profiles.iter().enumerate() {
                let current = profile.id == catalog.active_id;
                let id = profile.id.clone();
                let name = profile.name.clone();
                view = view.child(
                    div()
                        .flex()
                        .flex_wrap()
                        .items_center()
                        .gap_2()
                        .child(div().flex_1().min_w(px(160.)).child(format!(
                            "{} · {}",
                            profile.name,
                            profile.id.as_str()
                        )))
                        .child(
                            Button::new(("switch-environment", index))
                                .debug_selector(move || format!("switch-environment-{index}"))
                                .label(if current { tr("Current") } else { tr("Switch") })
                                .disabled(self.busy || current)
                                .on_click(cx.listener(move |this, _, window, cx| {
                                    this.request_switch_environment(id.clone(), name.clone(), window, cx)
                                })),
                        ),
                );
            }
        }
        if state.unassigned_history_points > 0 || unassigned_monitors > 0 {
            view = view.child(div().text_sm().text_color(theme.muted_foreground).child(tr_format!(
                "Legacy data awaiting environment assignment: %{points} history points and %{rules} Monitor rules. These records are excluded from the current environment.",
                points = state.unassigned_history_points,
                rules = unassigned_monitors,
            )));
        }
        view
    }

    fn render_connection(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        let rows = self
            .config
            .nameservers
            .iter()
            .cloned()
            .enumerate()
            .map(|(row_id, address)| {
                let selected = self.config.current_nameserver.as_deref() == Some(address.as_str());
                let active = selected;
                let availability = self
                    .health
                    .get(&address)
                    .map(|health| health.availability)
                    .or_else(|| {
                        self.services
                            .connection_state()
                            .health
                            .filter(|health| health.endpoint == address)
                            .map(|health| health.availability)
                    })
                    .unwrap_or_default();
                let status = availability_label(availability);
                let switch_address = address.clone();
                let remove_address = address.clone();
                let mut row = div()
                    .min_h(px(44.))
                    .px_3()
                    .flex()
                    .items_center()
                    .gap_3()
                    .border_b_1()
                    .border_color(theme.border)
                    .child(div().flex_1().min_w_0().child(address.clone()))
                    .when(selected, |row| {
                        row.child(status_badge::render(tr("Current"), BadgeTone::Accent, cx))
                    })
                    .child(status_badge::render(status, availability_tone(availability), cx))
                    .when(!active, |row| {
                        row.child(
                            Button::new(("switch-nameserver", row_id))
                                .label(tr("Set current"))
                                .ghost()
                                .disabled(self.busy)
                                .on_click(cx.listener(move |this, _, window, cx| {
                                    this.request_switch(switch_address.clone(), window, cx);
                                })),
                        )
                    });
                if active {
                    for (replacement_id, replacement) in self
                        .config
                        .nameservers
                        .iter()
                        .filter(|candidate| candidate.as_str() != address)
                        .cloned()
                        .enumerate()
                    {
                        let address = address.clone();
                        let selected_replacement = replacement.clone();
                        row = row.child(
                            Button::new(gpui::SharedString::from(format!(
                                "replace-remove-nameserver-{row_id}-{replacement_id}"
                            )))
                            .label(tr_format!("Use %{replacement} & remove", replacement = replacement))
                            .danger()
                            .disabled(self.busy)
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.request_remove(address.clone(), Some(selected_replacement.clone()), window, cx);
                            })),
                        );
                    }
                    if self.config.nameservers.len() == 1 {
                        row = row.child(
                            Button::new(("remove-last-nameserver", row_id))
                                .label(tr("Replacement required"))
                                .danger()
                                .disabled(true),
                        );
                    }
                } else {
                    row = row.child(
                        Button::new(("remove-nameserver", row_id))
                            .label(tr("Remove"))
                            .danger()
                            .disabled(self.busy)
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.request_remove(remove_address.clone(), None, window, cx);
                            })),
                    );
                }
                row
            });
        div()
            .flex()
            .flex_col()
            .gap_4()
            .child(self.render_environments(cx))
            .child(
                div()
                    .flex()
                    .gap_2()
                    .child(div().flex_1().child(Input::new(&self.endpoint_input)))
                    .child(
                        Button::new("add-nameserver")
                            .label(tr("Save endpoint"))
                            .primary()
                            .disabled(self.busy)
                            .on_click(cx.listener(|this, _, window, cx| this.add_nameserver(window, cx))),
                    )
                    .child(
                        Button::new("reset-nameserver-draft")
                            .label(tr("Reset"))
                            .disabled(self.busy || self.endpoint_input.read(cx).value().is_empty())
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.endpoint_input
                                    .update(cx, |input, cx| input.set_value("", window, cx));
                            })),
                    )
                    .child(
                        Button::new("check-all-nameservers")
                            .label(if self.busy { tr("Working…") } else { tr("Check all") })
                            .disabled(self.busy || self.config.nameservers.is_empty())
                            .on_click(cx.listener(|this, _, window, cx| this.check_all(window, cx))),
                    ),
            )
            .when(self.config.nameservers.is_empty(), |view| {
                view.child(states::empty_state(
                    tr("No NameServer configured"),
                    tr("Add a host:port endpoint to create a real read-only Admin session."),
                    cx,
                ))
            })
            .when(!self.config.nameservers.is_empty(), |view| {
                view.child(
                    div()
                        .rounded(theme.radius)
                        .border_1()
                        .border_color(theme.border)
                        .children(rows),
                )
            })
            .child(
                div()
                    .p_4()
                    .rounded(theme.radius)
                    .border_1()
                    .border_color(theme.border)
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(div().font_semibold().child(tr("Transport draft")))
                    .child(
                        div()
                            .flex()
                            .gap_2()
                            .child(
                                Button::new("toggle-tls")
                                    .label(if self.transport_draft.use_tls {
                                        tr("TLS on")
                                    } else {
                                        tr("TLS off")
                                    })
                                    .disabled(self.busy)
                                    .on_click(cx.listener(|this, _, _, cx| this.toggle_tls(cx))),
                            )
                            .child(
                                Button::new("toggle-vip")
                                    .label(if self.transport_draft.use_vip_channel {
                                        tr("VIP on")
                                    } else {
                                        tr("VIP off")
                                    })
                                    .disabled(self.busy)
                                    .on_click(cx.listener(|this, _, _, cx| this.toggle_vip(cx))),
                            )
                            .child(
                                Button::new("save-transport")
                                    .label(tr("Save"))
                                    .primary()
                                    .disabled(self.busy || !self.transport_dirty)
                                    .on_click(cx.listener(|this, _, window, cx| this.save_transport(window, cx))),
                            )
                            .child(
                                Button::new("discard-transport")
                                    .label(tr("Discard draft"))
                                    .ghost()
                                    .disabled(self.busy || !self.transport_dirty)
                                    .on_click(cx.listener(|this, _, _, cx| this.discard_transport(cx))),
                            ),
                    ),
            )
    }

    fn render_security(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        let enable_auth = !self.config.auth.enabled;
        let next_source = if self.config.auth.credential_source == CredentialSourceKind::Environment {
            CredentialSourceKind::None
        } else {
            CredentialSourceKind::Environment
        };
        div()
            .flex()
            .flex_col()
            .gap_3()
            .child(key_values(
                [
                    (
                        "Auth",
                        if self.config.auth.enabled {
                            tr("enabled").into()
                        } else {
                            tr("disabled").into()
                        },
                    ),
                    (
                        "Session",
                        if self.local_authenticated {
                            tr("authenticated").into()
                        } else {
                            tr("signed out").into()
                        },
                    ),
                    (
                        "Credential source",
                        credential_label(self.config.auth.credential_source).into(),
                    ),
                    ("Secret persistence", tr("Never stored").into()),
                    (
                        "Local auth environment",
                        format!("{LOGIN_USERNAME_ENV} / {LOGIN_PASSWORD_ENV}"),
                    ),
                    (
                        "Admin environment",
                        tr_format!(
                            "%{access_key_env} / %{secret_key_env} / %{security_token_env} (optional)",
                            access_key_env = ADMIN_ACCESS_KEY_ENV,
                            secret_key_env = ADMIN_SECRET_KEY_ENV,
                            security_token_env = ADMIN_SECURITY_TOKEN_ENV,
                        ),
                    ),
                ],
                theme.border,
                theme.muted_foreground,
            ))
            .child(
                div()
                    .flex()
                    .gap_2()
                    .when(self.config.auth.enabled && !self.local_authenticated, |actions| {
                        actions.child(
                            Button::new("security-sign-in")
                                .label(tr("Sign in"))
                                .primary()
                                .disabled(self.busy)
                                .on_click(cx.listener(|this, _, _, cx| this.request_sign_in(cx))),
                        )
                    })
                    .when(self.config.auth.enabled && self.local_authenticated, |actions| {
                        actions.child(
                            Button::new("security-sign-out")
                                .label(tr("Sign out"))
                                .danger()
                                .disabled(self.busy)
                                .on_click(cx.listener(|this, _, _, cx| this.request_sign_out(cx))),
                        )
                    })
                    .child(
                        Button::new("toggle-local-auth")
                            .debug_selector(|| "toggle-local-auth".into())
                            .label(if enable_auth {
                                tr("Enable sign-in")
                            } else {
                                tr("Disable sign-in")
                            })
                            .disabled(self.busy)
                            .on_click(cx.listener(move |this, _, window, cx| {
                                if enable_auth {
                                    this.set_auth_enabled(true, window, cx);
                                } else {
                                    this.request_disabled_sign_in(window, cx);
                                }
                            })),
                    )
                    .child(
                        Button::new("toggle-admin-credential-source")
                            .label(match next_source {
                                CredentialSourceKind::None => tr("Use no Admin credential"),
                                CredentialSourceKind::Environment => tr("Use environment credentials"),
                            })
                            .disabled(self.busy)
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.set_credential_source(next_source, window, cx);
                            })),
                    ),
            )
    }
}

impl Render for OpsView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        if !self.loaded {
            return div().size_full().child(states::loading_state(cx));
        }
        div().debug_selector(|| "ops-page-viewport".into()).size_full().child(
            div()
                .size_full()
                .overflow_y_scrollbar()
                .px(crate::components::app_shell::page_gutter(window))
                .pb_6()
                .flex()
                .flex_col()
                .gap_4()
                .when(!self.security_only, |view| {
                    view.child(
                        div()
                            .flex()
                            .gap_2()
                            .child(section_button(
                                "ops-connection",
                                "Connection",
                                self.section == OpsSection::Connection,
                                cx.listener(|this, _, window, cx| {
                                    this.request_section(OpsSection::Connection, window, cx);
                                }),
                            ))
                            .child(section_button(
                                "ops-security",
                                tr("Security"),
                                self.section == OpsSection::Security,
                                cx.listener(|this, _, window, cx| {
                                    this.request_section(OpsSection::Security, window, cx);
                                }),
                            ))
                            .child(section_button(
                                "ops-storage",
                                "Storage",
                                self.section == OpsSection::Storage,
                                cx.listener(|this, _, window, cx| {
                                    this.request_section(OpsSection::Storage, window, cx);
                                }),
                            )),
                    )
                })
                .when_some(self.error.as_ref(), |view, error| {
                    view.child(states::error_state(
                        tr("Operation needs attention"),
                        error.localized_summary(),
                        error
                            .is_retryable()
                            .then(|| cx.listener(|this, _, window, cx| this.reload(window, cx))),
                        None::<states::NoAction>,
                        cx,
                    ))
                })
                .child(match self.section {
                    OpsSection::Connection => self.render_connection(cx),
                    OpsSection::Security => self.render_security(cx),
                    OpsSection::Storage => self.render_storage(cx),
                }),
        )
    }
}

fn section_button(
    id: &'static str,
    label: &'static str,
    active: bool,
    listener: impl Fn(&gpui::ClickEvent, &mut Window, &mut gpui::App) + 'static,
) -> Button {
    Button::new(id)
        .debug_selector(move || id.into())
        .label(tr(label))
        .selected(active)
        .on_click(listener)
}

pub(super) fn key_values<const N: usize>(
    values: [(&'static str, String); N],
    border: gpui::Hsla,
    muted: gpui::Hsla,
) -> gpui::Div {
    div()
        .w_full()
        .min_w_0()
        .flex_shrink_0()
        .flex()
        .flex_col()
        .rounded(px(8.))
        .border_1()
        .border_color(border)
        .children(values.into_iter().map(|(label, value)| {
            div()
                .debug_selector(move || format!("ops-value-row-{label}"))
                .w_full()
                .min_w_0()
                .flex_shrink_0()
                .min_h(px(44.))
                .px_3()
                .flex()
                .items_center()
                .border_b_1()
                .border_color(border)
                .child(div().w(px(180.)).flex_shrink_0().text_color(muted).child(tr(label)))
                .child(
                    div()
                        .debug_selector(move || format!("ops-value-text-{label}"))
                        .flex_1()
                        .min_w_0()
                        .child(value),
                )
        }))
}

fn availability_tone(availability: EndpointAvailability) -> BadgeTone {
    match availability {
        EndpointAvailability::Unknown => BadgeTone::Neutral,
        EndpointAvailability::Available => BadgeTone::Success,
        EndpointAvailability::Unavailable => BadgeTone::Danger,
    }
}

fn availability_label(availability: EndpointAvailability) -> &'static str {
    match availability {
        EndpointAvailability::Unknown => tr("Unknown"),
        EndpointAvailability::Available => tr("Available"),
        EndpointAvailability::Unavailable => tr("Unavailable"),
    }
}

fn history_collection_label(flags: FoundationFlags) -> String {
    if !flags.history_enabled {
        tr("Disabled").into()
    } else if flags.history_interval_seconds == 0 {
        tr("Disabled (interval is 0 seconds)").into()
    } else {
        tr_format!(
            "Enabled (every %{seconds} seconds)",
            seconds = flags.history_interval_seconds
        )
    }
}

fn credential_label(kind: CredentialSourceKind) -> &'static str {
    match kind {
        CredentialSourceKind::None => tr("None"),
        CredentialSourceKind::Environment => tr("Environment"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_collection_status_follows_flag_and_effective_interval() {
        let mut flags = FoundationFlags::default();
        assert_eq!(history_collection_label(flags), "Disabled");

        flags.history_enabled = true;
        flags.history_interval_seconds = 15;
        assert_eq!(history_collection_label(flags), "Enabled (every 15 seconds)");

        flags.history_interval_seconds = 0;
        assert_eq!(history_collection_label(flags), "Disabled (interval is 0 seconds)");

        flags.history_enabled = false;
        assert_eq!(history_collection_label(flags), "Disabled");
    }

    #[test]
    fn labels_do_not_infer_proxy_health_or_secret_presence() {
        assert_eq!(availability_label(EndpointAvailability::Unknown), "Unknown");
        assert_eq!(credential_label(CredentialSourceKind::Environment), "Environment");
    }
}
