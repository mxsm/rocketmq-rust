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

//! OPS Environment, Connection, Security, and Storage product workflows.

#[path = "ops_render.rs"]
mod render;
#[path = "ops_storage.rs"]
mod storage;

use std::collections::BTreeMap;

use gpui::{
    App, AppContext as _, Context, Entity, EventEmitter, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, Styled as _, Subscription, Task, Window, div, prelude::FluentBuilder as _, px,
};
use gpui_component::{
    Disableable as _, StyledExt as _,
    button::{Button, ButtonVariants as _},
    input::{Input, InputEvent, InputState},
    scroll::ScrollableElement as _,
};
use rocketmq_dashboard_common::{
    CredentialSourceKind, EndpointAvailability, EndpointHealth, EnvironmentId, TransportSettings,
};

use crate::{
    components::{
        dialog, endpoints::ReplacementForm, form_dialog::single_line, states, status_badge::BadgeTone, toast,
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
    theme::ActivePalette as _,
};

/// OPS section selected by the operator.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OpsSection {
    /// Saved environments and the selected one.
    Environments,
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
    _subscriptions: [Subscription; 2],
}

impl EventEmitter<ConfigUpdated> for OpsView {}
impl EventEmitter<OpsIntent> for OpsView {}

impl OpsView {
    /// Creates the page and its stable endpoint editor.
    pub fn new(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let endpoint_input = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(single_line)
                .placeholder("nameserver.example:9876")
        });
        let environment_name_input = cx.new(|cx| {
            InputState::new(window, cx)
                .validate(single_line)
                .placeholder(placeholder("Environment name", window, cx))
        });
        let subscriptions = [
            cx.subscribe_in(
                &endpoint_input,
                window,
                |view: &mut Self, _, event, window, cx| match event {
                    InputEvent::PressEnter { .. } => view.add_nameserver(window, cx),
                    InputEvent::Change => cx.notify(),
                    _ => {}
                },
            ),
            cx.subscribe_in(
                &environment_name_input,
                window,
                |view: &mut Self, _, event, window, cx| match event {
                    InputEvent::PressEnter { .. } => view.request_create_environment(window, cx),
                    InputEvent::Change => cx.notify(),
                    _ => {}
                },
            ),
        ];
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
            _subscriptions: subscriptions,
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

    /// Shows the section with the local login.
    pub fn open_security(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.set_section(OpsSection::Security, window, cx);
    }

    /// Shows another section. A transport draft stays, because it belongs to the whole page.
    fn set_section(&mut self, section: OpsSection, window: &mut Window, cx: &mut Context<Self>) {
        if self.section == section {
            return;
        }
        self.section = section;
        if section == OpsSection::Storage {
            self.refresh_storage(window, cx);
        }
        cx.notify();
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
        let address = self.endpoint_input.read(cx).value().trim().to_owned();
        if address.is_empty() {
            return;
        }
        self.run_mutation(ConfigMutation::AddNameServer(address), true, window, cx);
    }

    fn request_switch(&mut self, address: String, window: &mut Window, cx: &mut Context<Self>) {
        let old = self
            .config
            .current_nameserver
            .clone()
            .map_or_else(|| Message::text("Not configured"), Message::raw);
        let description = Message::with_messages(
            "The pages read from %{address} instead of %{old}. Running reads are dropped. A write is never sent again.",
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

    /// Asks before an endpoint is removed. The current one needs a replacement first.
    fn request_remove(&mut self, address: String, window: &mut Window, cx: &mut Context<Self>) {
        if self.busy {
            return;
        }
        let view = cx.entity().downgrade();
        if self.config.current_nameserver.as_deref() != Some(address.as_str()) {
            dialog::Confirm::new(
                "Remove NameServer",
                "This environment no longer offers this endpoint.",
                "Remove",
            )
            .target(address.clone())
            .destructive()
            .open(
                move |_, window, cx| {
                    let address = address.clone();
                    let _ = view.update(cx, |this, cx| this.remove_nameserver(address, None, window, cx));
                    true
                },
                window,
                cx,
            );
            return;
        }
        let replacements = self.replacements(&address);
        if replacements.is_empty() {
            return;
        }
        ReplacementForm::open(
            "Remove the current NameServer",
            address.clone(),
            "The pages read from the new NameServer. Running reads are dropped. A write is never sent again.",
            replacements.iter().cloned().map(Into::into).collect(),
            move |choice, window, cx| {
                let replacement = replacements.get(choice).cloned();
                let _ = view.update(cx, |this, cx| {
                    this.remove_nameserver(address.clone(), replacement, window, cx);
                });
            },
            window,
            cx,
        );
    }

    /// The other saved endpoints.
    fn replacements(&self, address: &str) -> Vec<String> {
        self.config
            .nameservers
            .iter()
            .filter(|candidate| candidate.as_str() != address)
            .cloned()
            .collect()
    }

    fn remove_nameserver(
        &mut self,
        address: String,
        replacement: Option<String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.run_mutation(
            ConfigMutation::RemoveNameServer { address, replacement },
            false,
            window,
            cx,
        );
    }

    fn set_transport(&mut self, draft: TransportSettings, cx: &mut Context<Self>) {
        self.transport_draft = draft;
        self.transport_dirty = draft != self.config.transport;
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
        let ends_transport_draft =
            transport_save || create_environment || matches!(mutation, ConfigMutation::SwitchEnvironment(_));
        let add_endpoint = matches!(mutation, ConfigMutation::AddNameServer(_));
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
                        if ends_transport_draft || !this.transport_dirty {
                            this.transport_draft = this.config.transport;
                            this.transport_dirty = false;
                        }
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
                        } else if create_environment {
                            this.environment_name_input
                                .update(cx, |input, cx| input.focus(window, cx));
                        } else if add_endpoint {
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
}

/// Facts below each other. Rows are named `ops-value-row-<label>` and values `ops-value-text-<label>`.
pub(super) fn key_values<const N: usize>(values: [(&'static str, String); N], cx: &App) -> gpui::Div {
    let palette = cx.palette();
    div()
        .w_full()
        .min_w_0()
        .flex_shrink_0()
        .flex()
        .flex_col()
        .gap_3()
        .text_sm()
        .children(values.into_iter().map(|(label, value)| {
            div()
                .debug_selector(move || format!("ops-value-row-{label}"))
                .w_full()
                .min_w_0()
                .flex_shrink_0()
                .flex()
                .items_start()
                .gap_3()
                .child(
                    div()
                        .w(px(180.))
                        .flex_shrink_0()
                        .whitespace_normal()
                        .text_color(palette.secondary_text)
                        .child(tr(label)),
                )
                .child(
                    div()
                        .debug_selector(move || format!("ops-value-text-{label}"))
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_color(palette.text)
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
        CredentialSourceKind::Environment => tr("Environment variables"),
    }
}

#[cfg(test)]
#[path = "ops_tests.rs"]
mod page_tests;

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
        assert_eq!(
            credential_label(CredentialSourceKind::Environment),
            "Environment variables"
        );
    }
}
