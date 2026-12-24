// Copyright 2025 The RocketMQ Rust Authors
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

//! Root application entity, startup lifecycle, shell composition, and page cache ownership.

mod audit;
mod sessions;
#[path = "app/storage_authority.rs"]
mod storage_authority;
#[path = "app/storage_setup.rs"]
mod storage_setup;

#[path = "app/consumers.rs"]
mod consumers;
#[path = "app/dashboard_broker.rs"]
mod dashboard_broker;
#[path = "app/topics.rs"]
mod topics;
#[path = "app/topology.rs"]
mod topology;

use gpui::{
    App, AppContext as _, Context, Entity, FocusHandle, InteractiveElement as _, IntoElement, ParentElement as _,
    Render, StatefulInteractiveElement as _, Styled as _, Subscription, Task, WeakEntity, Window, div,
    prelude::FluentBuilder as _, px,
};
use gpui_component::{
    ActiveTheme as _, Disableable as _, IconName, Root, StyledExt as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    input::InputEvent,
    scroll::ScrollableElement as _,
    sidebar::{Sidebar, SidebarGroup as GpuiSidebarGroup, SidebarMenu, SidebarMenuItem},
};
use rocketmq_dashboard_common::EnvironmentId;

use crate::{
    components::{
        app_shell::uses_fixed_sidebar,
        detail_host::{self, DetailClose, DetailPage},
        dialog, page_header,
        sidebar::{SidebarGroup, SidebarItem, is_active, navigation_groups},
        states, status_badge, toast,
        topbar::{ConnectionSummary, TOPBAR_HEIGHT},
    },
    features::{
        brokers::BrokersView,
        consumers::ConsumersView,
        dashboard::DashboardView,
        dlq::DlqView,
        login::LoginForm,
        message_trace::MessageTraceView,
        messages::MessagesView,
        ops::{OpsIntent, OpsView},
        producers::ProducersView,
        proxy::ProxyView,
        topics::TopicsView,
    },
    i18n::{LanguagePicker, LiveTooltip as _, tr, tr_format},
    route::{AppRoute, NavigationHistory, PageCapability},
    services::{
        AppServices, ConfigMutation, ConfigRouteTransition, ConfigUpdatePhase, ConfigUpdated, SessionState,
        StartupSnapshot,
    },
    state::{RequestEpoch, UiError, UiErrorCode},
};

/// The visible startup state. Ready retains the safe destination selected by local startup data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StartupState {
    /// Startup has an entity-owned task in progress.
    Booting,
    /// Startup selected Login or the protected main shell.
    Ready(ReadyScreen),
    /// Startup has a safe user-facing failure with recovery actions.
    Failed(UiError),
}

impl StartupState {
    /// Returns whether retry is permitted without restarting the application.
    pub fn can_retry(&self) -> bool {
        matches!(self, Self::Failed(error) if error.is_retryable())
    }
}

/// The two routes allowed immediately after startup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReadyScreen {
    /// A user must authenticate before using the shell.
    Login,
    /// An existing valid session or configuration permits the shell.
    MainShell,
}

impl ReadyScreen {
    const fn from_route(route: &AppRoute) -> Self {
        if matches!(route, AppRoute::Login) {
            Self::Login
        } else {
            Self::MainShell
        }
    }
}

/// A user action delegated through the narrow service boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ServiceIntent {
    OpenConfigLocation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum NavigationAction {
    Navigate,
    Back,
    Forward,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum PendingDiscardAction {
    Navigate(AppRoute),
    Back,
    Forward,
    CloseWindow,
}

/// A marker for state that must be dropped on sign out. It never stores feature data in Delivery 01.
#[derive(Default)]
struct SensitiveFeatureCache {
    entries: usize,
}

impl SensitiveFeatureCache {
    fn clear(&mut self) {
        self.entries = 0;
    }

    #[cfg(test)]
    fn with_entries(entries: usize) -> Self {
        Self { entries }
    }
}

/// Legacy content entities constructed once and reused on route changes.
struct LegacyPageCache {
    acl: Entity<crate::features::acl::AclView>,
    audit: Entity<crate::features::audit::AuditView>,
    sessions: Entity<crate::features::sessions::SessionsView>,
    topology: Entity<crate::features::topology::TopologyView>,
    monitors: Entity<crate::features::monitors::MonitorsView>,
    dashboard: Entity<DashboardView>,
    brokers: Entity<BrokersView>,
    topics: Entity<TopicsView>,
    consumers: Entity<ConsumersView>,
    producers: Entity<ProducersView>,
    messages: Entity<MessagesView>,
    dlq: Entity<DlqView>,
    message_trace: Entity<MessageTraceView>,
    ops: Entity<OpsView>,
    proxy: Entity<ProxyView>,
}

impl LegacyPageCache {
    fn new(window: &mut Window, services: &AppServices, revision: u64, cx: &mut Context<RocketmqDashboard>) -> Self {
        Self {
            acl: cx.new(|cx| crate::features::acl::AclView::new(window, services.clone(), revision, cx)),
            audit: cx.new(|cx| crate::features::audit::AuditView::new(window, services.clone(), cx)),
            sessions: cx.new(|cx| crate::features::sessions::SessionsView::new(window, services.clone(), cx)),
            topology: cx.new(|cx| crate::features::topology::TopologyView::new(window, services.clone(), cx)),
            monitors: cx.new(|cx| crate::features::monitors::MonitorsView::new(window, services.clone(), revision, cx)),
            dashboard: cx.new(|cx| DashboardView::new(window, services.clone(), revision, cx)),
            brokers: cx.new(|cx| BrokersView::new(window, services.clone(), revision, cx)),
            topics: cx.new(|cx| TopicsView::new(window, services.clone(), revision, cx)),
            consumers: cx.new(|cx| ConsumersView::new(window, services.clone(), revision, cx)),
            producers: cx.new(|cx| ProducersView::new(window, services.clone(), revision, cx)),
            messages: cx.new(|cx| MessagesView::new(window, services.clone(), revision, cx)),
            dlq: cx.new(|cx| DlqView::new(window, services.clone(), revision, cx)),
            message_trace: cx.new(|cx| MessageTraceView::new(window, services.clone(), revision, cx)),
            ops: cx.new(|cx| OpsView::new(window, services.clone(), cx)),
            proxy: cx.new(|cx| ProxyView::new(window, services.clone(), cx)),
        }
    }

    #[cfg(test)]
    fn entity_ids(&self) -> [gpui::EntityId; 15] {
        [
            self.acl.entity_id(),
            self.audit.entity_id(),
            self.sessions.entity_id(),
            self.topology.entity_id(),
            self.monitors.entity_id(),
            self.dashboard.entity_id(),
            self.brokers.entity_id(),
            self.topics.entity_id(),
            self.consumers.entity_id(),
            self.producers.entity_id(),
            self.messages.entity_id(),
            self.dlq.entity_id(),
            self.message_trace.entity_id(),
            self.ops.entity_id(),
            self.proxy.entity_id(),
        ]
    }
}

/// A startup attempt captures both freshness dimensions before asynchronous work begins.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct StartupRequest {
    epoch: RequestEpoch,
    configuration_revision: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct LoginRequest {
    epoch: RequestEpoch,
    configuration_revision: u64,
}

/// Root dashboard application state.
///
/// GPUI tasks are retained by this entity; runtime/network/storage work is delegated to the
/// application-owned Delivery 02 services and their child contexts.
pub struct RocketmqDashboard {
    language_picker: LanguagePicker,
    services: AppServices,
    startup_state: StartupState,
    startup_task: Option<Task<()>>,
    storage_setup_view: Option<Entity<crate::features::storage_setup::StorageSetupView>>,
    storage_setup_subscription: Option<Subscription>,
    session_task: Option<Task<()>>,
    session_watch_task: Option<Task<()>>,
    session_validation_task: Option<Task<()>>,
    intent_task: Option<Task<()>>,
    audit_task: Option<Task<()>>,
    audit_retry_task: Option<Task<()>>,
    configuration_watch_task: Option<Task<()>>,
    subscriptions: Vec<Subscription>,
    startup_epoch: RequestEpoch,
    login_epoch: RequestEpoch,
    configuration_revision: u64,
    applied_auth_transition: Option<(u64, ConfigRouteTransition)>,
    environment_id: Option<EnvironmentId>,
    history: NavigationHistory,
    session: SessionState,
    login: LoginForm,
    login_security_recovery: bool,
    navigation_trigger_focus: FocusHandle,
    dirty_confirmation_focus: FocusHandle,
    pending_discard: Option<PendingDiscardAction>,
    legacy_pages: LegacyPageCache,
    sensitive_feature_cache: SensitiveFeatureCache,
    last_intent: Option<ServiceIntent>,
    last_service_error: Option<UiError>,
}

impl RocketmqDashboard {
    /// Creates the root in Booting state and starts its owned startup task.
    #[cfg(test)]
    pub fn new(window: &mut Window, cx: &mut Context<Self>) -> Self {
        Self::with_services(window, AppServices::default(), cx)
    }

    /// Creates the root with injectable service seams for focused tests and host integration.
    pub fn with_services(window: &mut Window, services: AppServices, cx: &mut Context<Self>) -> Self {
        let legacy_pages = LegacyPageCache::new(window, &services, 0, cx);
        let login = LoginForm::new(window, cx);
        let password_input = login.password_input();
        let mut subscriptions = vec![
            cx.subscribe_in(
                &legacy_pages.ops,
                window,
                |this, _, event: &ConfigUpdated, window, cx| {
                    this.handle_config_updated(*event, window, cx);
                },
            ),
            cx.subscribe_in(
                &legacy_pages.proxy,
                window,
                |this, _, event: &ConfigUpdated, window, cx| {
                    this.handle_config_updated(*event, window, cx);
                },
            ),
            cx.subscribe_in(&legacy_pages.ops, window, |this, _, event: &OpsIntent, window, cx| {
                this.handle_ops_intent(*event, window, cx)
            }),
            cx.subscribe_in(&password_input, window, |this, _, event: &InputEvent, window, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.submit_login(window, cx);
                }
            }),
        ];
        subscriptions.extend(Self::dashboard_broker_subscriptions(&legacy_pages, window, cx));
        subscriptions.extend(Self::topic_subscriptions(&legacy_pages, window, cx));
        subscriptions.extend(Self::consumer_subscriptions(&legacy_pages, window, cx));
        subscriptions.push(Self::topology_subscription(&legacy_pages, window, cx));
        subscriptions.push(Self::session_focus_subscription(window, cx));
        let mut dashboard = Self {
            language_picker: LanguagePicker::new(window, cx),
            services,
            startup_state: StartupState::Booting,
            startup_task: None,
            storage_setup_view: None,
            storage_setup_subscription: None,
            session_task: None,
            session_watch_task: None,
            session_validation_task: None,
            intent_task: None,
            audit_task: None,
            audit_retry_task: None,
            configuration_watch_task: None,
            subscriptions,
            startup_epoch: RequestEpoch::initial(),
            login_epoch: RequestEpoch::initial(),
            configuration_revision: 0,
            applied_auth_transition: None,
            environment_id: None,
            history: NavigationHistory::new(AppRoute::Login),
            session: SessionState::signed_out(),
            login,
            login_security_recovery: false,
            navigation_trigger_focus: cx.focus_handle().tab_stop(true),
            dirty_confirmation_focus: cx.focus_handle().tab_stop(false),
            pending_discard: None,
            legacy_pages,
            sensitive_feature_cache: SensitiveFeatureCache::default(),
            last_intent: None,
            last_service_error: None,
        };
        dashboard.subscribe_audit(cx);
        dashboard.subscribe_sessions(window, cx);
        dashboard.start_bootstrap(window, cx);
        let dashboard_entity = cx.entity().downgrade();
        window.on_window_should_close(cx, move |window, cx| {
            let Some(dashboard) = dashboard_entity.upgrade() else {
                return true;
            };
            let needs_confirmation = {
                let dashboard = dashboard.read(cx);
                dashboard.history.current() == &AppRoute::OpsSettings
                    && dashboard.legacy_pages.ops.read(cx).has_unsaved_transport()
            };
            if !needs_confirmation {
                return true;
            }
            if !window.has_active_dialog(cx) {
                dashboard.update(cx, |dashboard, cx| {
                    dashboard.request_discard_confirmation(PendingDiscardAction::CloseWindow, window, cx);
                });
            }
            false
        });
        dashboard
    }

    fn start_bootstrap(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.storage_setup_view = None;
        self.storage_setup_subscription = None;
        self.configuration_watch_task = None;
        let epoch = match self.startup_epoch.advance() {
            Ok(request) => request,
            Err(_) => {
                self.startup_state = StartupState::Failed(UiError::new(
                    "The dashboard can no longer schedule startup work.",
                    UiErrorCode::Unknown,
                    false,
                ));
                cx.notify();
                return;
            }
        };
        let request = StartupRequest {
            epoch,
            configuration_revision: self.configuration_revision,
        };

        self.startup_state = StartupState::Booting;
        self.last_service_error = None;
        let services = self.services.clone();
        self.startup_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.bootstrap().await;
            let _ = this.update_in(cx, move |dashboard, window, cx| {
                dashboard.finish_bootstrap(request, result, window, cx);
            });
        }));
        cx.notify();
    }

    fn finish_bootstrap(
        &mut self,
        request: StartupRequest,
        result: Result<StartupSnapshot, UiError>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !accepts_startup_attempt(self.startup_epoch, request, self.configuration_revision) {
            return;
        }

        match result {
            Ok(snapshot) if snapshot.configuration_revision < self.configuration_revision => return,
            Ok(snapshot) => {
                self.configuration_revision = snapshot.configuration_revision;
                let environment_id = self
                    .services
                    .connection_state()
                    .environments
                    .map(|catalog| catalog.active_id);
                let changed_environment = self.environment_id.is_some() && self.environment_id != environment_id;
                self.environment_id = environment_id;
                if changed_environment {
                    self.clear_environment_state(snapshot.configuration_revision, window, cx);
                }
                self.legacy_pages
                    .dashboard
                    .update(cx, |view, cx| view.set_revision(snapshot.configuration_revision, cx));
                self.legacy_pages
                    .brokers
                    .update(cx, |view, cx| view.set_revision(snapshot.configuration_revision, cx));
                self.legacy_pages
                    .topics
                    .update(cx, |view, cx| view.set_revision(snapshot.configuration_revision, cx));
                self.legacy_pages
                    .consumers
                    .update(cx, |view, cx| view.set_revision(snapshot.configuration_revision, cx));
                self.legacy_pages
                    .producers
                    .update(cx, |view, cx| view.set_revision(snapshot.configuration_revision, cx));
                self.legacy_pages.messages.update(cx, |view, cx| {
                    view.set_revision(snapshot.configuration_revision, window, cx)
                });
                self.legacy_pages.message_trace.update(cx, |view, cx| {
                    view.set_revision(snapshot.configuration_revision, window, cx)
                });
                self.legacy_pages
                    .monitors
                    .update(cx, |view, cx| view.set_revision(snapshot.configuration_revision, cx));
                self.legacy_pages.acl.update(cx, |view, cx| {
                    view.set_revision(snapshot.configuration_revision, window, cx)
                });
                self.legacy_pages.dlq.update(cx, |view, cx| {
                    view.set_revision(snapshot.configuration_revision, window, cx)
                });
                self.legacy_pages
                    .topology
                    .update(cx, |view, cx| view.clear_for_context(window, cx));
                let current_session = self.services.current_session();
                let has_valid_session = current_session
                    .as_ref()
                    .map_or(snapshot.has_valid_session, SessionState::is_authenticated);
                self.session = if has_valid_session {
                    current_session.unwrap_or_else(SessionState::restored)
                } else {
                    SessionState::signed_out()
                };
                let route = if snapshot.login_required && !has_valid_session {
                    AppRoute::Login
                } else {
                    AppRoute::Dashboard
                };
                self.history.replace(route.clone());
                self.startup_state = StartupState::Ready(ReadyScreen::from_route(&route));
                self.subscribe_configuration(window, cx);
                self.legacy_pages
                    .ops
                    .update(cx, |view, cx| view.sync_from_services(window, cx));
                self.legacy_pages.ops.update(cx, |view, cx| {
                    view.sync_local_session(self.session.is_authenticated(), cx);
                });
                self.legacy_pages
                    .proxy
                    .update(cx, |view, cx| view.sync_from_services(cx));
            }
            Err(error) => self.startup_state = StartupState::Failed(error),
        }
        cx.notify();
        if std::env::var_os(crate::SMOKE_EXIT_ENV).is_some() {
            cx.quit();
        }
    }

    fn retry_startup(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.startup_state.can_retry() {
            self.start_bootstrap(window, cx);
        }
    }

    fn open_config_location(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.last_intent = Some(ServiceIntent::OpenConfigLocation);
        self.last_service_error = None;
        let services = self.services.clone();
        self.intent_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = services.open_config_location().await;
            let _ = this.update_in(cx, |dashboard, window, cx| {
                dashboard.last_service_error = result.err();
                if let Some(error) = &dashboard.last_service_error {
                    toast::ToastHost::error(error.summary(), window, cx);
                }
                cx.notify();
            });
        }));
        cx.notify();
    }

    fn navigate(&mut self, route: AppRoute, window: &mut Window, cx: &mut Context<Self>) {
        if self.request_discard_before_leaving_ops(route.clone(), NavigationAction::Navigate, window, cx) {
            return;
        }
        self.navigate_now(route, window, cx);
    }

    fn navigate_now(&mut self, route: AppRoute, window: &mut Window, cx: &mut Context<Self>) {
        self.history.navigate(route);
        self.sync_routes(window, cx);
        cx.notify();
    }

    fn back(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(target) = self.history.back_target().cloned() else {
            return;
        };
        if self.request_discard_before_leaving_ops(target, NavigationAction::Back, window, cx) {
            return;
        }
        if self.history.back().is_some() {
            self.sync_routes(window, cx);
            cx.notify();
        }
    }

    fn forward(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(target) = self.history.forward_target().cloned() else {
            return;
        };
        if self.request_discard_before_leaving_ops(target, NavigationAction::Forward, window, cx) {
            return;
        }
        if self.history.forward().is_some() {
            self.sync_routes(window, cx);
            cx.notify();
        }
    }

    fn request_discard_before_leaving_ops(
        &mut self,
        target: AppRoute,
        action: NavigationAction,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> bool {
        if self.history.current() != &AppRoute::OpsSettings
            || target == AppRoute::OpsSettings
            || !self.legacy_pages.ops.read(cx).has_unsaved_transport()
        {
            return false;
        }
        let pending = match action {
            NavigationAction::Navigate => PendingDiscardAction::Navigate(target),
            NavigationAction::Back => PendingDiscardAction::Back,
            NavigationAction::Forward => PendingDiscardAction::Forward,
        };
        self.request_discard_confirmation(pending, window, cx);
        true
    }

    fn request_discard_confirmation(
        &mut self,
        pending: PendingDiscardAction,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.pending_discard = Some(pending);
        self.dirty_confirmation_focus.focus(window);
        self.open_pending_discard_confirmation(window, cx);
    }

    fn open_pending_discard_confirmation(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if window.has_active_dialog(cx) {
            return;
        }
        if !self.legacy_pages.ops.read(cx).has_unsaved_transport() {
            self.pending_discard = None;
            return;
        }
        let Some(pending) = self.pending_discard.clone() else {
            return;
        };
        let close_window = pending == PendingDiscardAction::CloseWindow;
        let dashboard = cx.entity().downgrade();
        dialog::open_confirm(
            "Discard transport draft?",
            if close_window {
                "TLS/VIP changes have not been saved. Discard them and close the dashboard?"
            } else {
                "TLS/VIP changes have not been saved. Discard them before leaving Operations Settings?"
            },
            if close_window { "Discard & close" } else { "Discard" },
            move |_, window, cx| {
                let _ = dashboard.update(cx, |dashboard, cx| {
                    let Some(pending) = dashboard.pending_discard.take() else {
                        return;
                    };
                    dashboard
                        .legacy_pages
                        .ops
                        .update(cx, |ops, cx| ops.discard_unsaved_transport(cx));
                    match pending {
                        PendingDiscardAction::Navigate(target) => dashboard.navigate_now(target, window, cx),
                        PendingDiscardAction::Back => {
                            let _ = dashboard.history.back();
                            dashboard.sync_routes(window, cx);
                            cx.notify();
                        }
                        PendingDiscardAction::Forward => {
                            let _ = dashboard.history.forward();
                            dashboard.sync_routes(window, cx);
                            cx.notify();
                        }
                        PendingDiscardAction::CloseWindow => window.remove_window(),
                    }
                });
                true
            },
            window,
            cx,
        );
    }

    fn submit_login(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if !self.login.begin_submit(cx) {
            return;
        }
        let epoch = match self.login_epoch.advance() {
            Ok(epoch) => epoch,
            Err(_) => {
                self.login.recover_from_failure(
                    UiError::new(
                        "No further sign-in attempts can be scheduled.",
                        UiErrorCode::Unknown,
                        false,
                    ),
                    window,
                    cx,
                );
                return;
            }
        };
        let request = LoginRequest {
            epoch,
            configuration_revision: self.configuration_revision,
        };
        let credentials = self.login.credentials(cx);
        let username = credentials.username().to_owned();
        let password = credentials.password().to_owned();
        drop(credentials);
        self.login.clear_submitted_password(window, cx);
        let authentication = self.services.authenticate(&username, &password);
        drop(password);
        self.session_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = authentication.await;
            let _ = this.update_in(cx, |dashboard, window, cx| {
                dashboard.finish_login(request, result, window, cx);
            });
        }));
        cx.notify();
    }

    fn handle_config_updated(&mut self, event: ConfigUpdated, window: &mut Window, cx: &mut Context<Self>) {
        if event.revision < self.configuration_revision {
            return;
        }
        if event.revision > self.configuration_revision {
            let _ = self.login_epoch.advance();
            if self.login.is_submitting() {
                self.login.cancel_submission(window, cx);
            }
        }
        self.configuration_revision = event.revision;
        if event.phase == ConfigUpdatePhase::Persisted {
            let environment_id = self
                .services
                .connection_state()
                .environments
                .map(|catalog| catalog.active_id);
            if self.environment_id != environment_id {
                self.environment_id = environment_id;
                self.clear_environment_state(event.revision, window, cx);
            }
        }
        self.apply_config_auth_transition(event, window, cx);
        if event.phase == ConfigUpdatePhase::Invalidated {
            self.legacy_pages
                .sessions
                .update(cx, |view, cx| view.clear_context(window, cx));
            self.legacy_pages
                .audit
                .update(cx, |view, cx| view.clear_context(window, cx));
            let _ = self.startup_epoch.advance();
            self.sensitive_feature_cache.clear();
            self.pending_discard = None;
            self.login.clear_sensitive(window, cx);
            self.last_service_error = None;
            self.legacy_pages
                .dashboard
                .update(cx, |view, cx| view.set_revision(event.revision, cx));
            self.legacy_pages
                .brokers
                .update(cx, |view, cx| view.set_revision(event.revision, cx));
            self.legacy_pages
                .topics
                .update(cx, |view, cx| view.set_revision(event.revision, cx));
            self.legacy_pages
                .consumers
                .update(cx, |view, cx| view.set_revision(event.revision, cx));
            self.legacy_pages
                .producers
                .update(cx, |view, cx| view.set_revision(event.revision, cx));
            self.legacy_pages
                .messages
                .update(cx, |view, cx| view.set_revision(event.revision, window, cx));
            self.legacy_pages
                .message_trace
                .update(cx, |view, cx| view.set_revision(event.revision, window, cx));
            self.legacy_pages
                .monitors
                .update(cx, |view, cx| view.set_revision(event.revision, cx));
            self.legacy_pages
                .acl
                .update(cx, |view, cx| view.set_revision(event.revision, window, cx));
            self.legacy_pages
                .dlq
                .update(cx, |view, cx| view.set_revision(event.revision, window, cx));
            self.legacy_pages
                .topology
                .update(cx, |view, cx| view.clear_for_context(window, cx));
            window.close_all_dialogs(cx);
            window.clear_notifications(cx);
        }
        if matches!(
            event.phase,
            ConfigUpdatePhase::Completed | ConfigUpdatePhase::RolledBack
        ) {
            self.last_service_error = None;
            self.legacy_pages
                .ops
                .update(cx, |view, cx| view.clear_recoverable_error(cx));
            self.legacy_pages
                .proxy
                .update(cx, |view, cx| view.clear_recoverable_error(cx));
            self.sync_message_route(window, cx);
        }
        self.legacy_pages
            .ops
            .update(cx, |view, cx| view.sync_from_services(window, cx));
        self.legacy_pages
            .proxy
            .update(cx, |view, cx| view.sync_from_services(cx));
        if matches!(
            event.phase,
            ConfigUpdatePhase::Completed | ConfigUpdatePhase::RolledBack
        ) {
            self.sync_monitor_route(window, cx);
        }
        cx.notify();
    }

    /// Projects the current route onto every page.
    ///
    /// All superseded details close before the current route opens one, because the Root shows a
    /// single Sheet and a late close would hide the new detail.
    fn sync_routes(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.sync_message_route(window, cx);
        self.close_superseded_details(window, cx);
        self.sync_broker_route(window, cx);
        self.sync_topic_route(window, cx);
        self.sync_consumer_route(window, cx);
        self.sync_monitor_route(window, cx);
    }

    fn close_superseded_details(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let route = self.history.current();
        let pages = &self.legacy_pages;
        if !matches!(route, AppRoute::BrokerDetail { .. }) {
            pages.brokers.update(cx, |view, cx| view.close_detail(window, cx));
        }
        if !matches!(route, AppRoute::TopicDetail { .. }) {
            pages.topics.update(cx, |view, cx| view.close_detail(window, cx));
        }
        if !matches!(route, AppRoute::ConsumerDetail { .. }) {
            pages.consumers.update(cx, |view, cx| view.close_detail(window, cx));
        }
        if !matches!(route, AppRoute::Producers) {
            pages.producers.update(cx, |view, cx| view.close_client(window, cx));
        }
    }

    /// Dismisses whichever page detail is visible, so the caller can use the Root Sheet.
    fn dismiss_details(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        fn dismiss<P: DetailPage>(page: &Entity<P>, window: &mut Window, cx: &mut App) {
            page.update(cx, |page, cx| {
                detail_host::close(page, DetailClose::Dismissed, window, cx)
            });
        }
        let pages = &self.legacy_pages;
        dismiss(&pages.brokers, window, cx);
        dismiss(&pages.topics, window, cx);
        dismiss(&pages.consumers, window, cx);
        dismiss(&pages.producers, window, cx);
        dismiss(&pages.messages, window, cx);
        dismiss(&pages.dlq, window, cx);
    }

    fn sync_message_route(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let topology_visible = matches!(self.history.current(), AppRoute::Topology);
        self.legacy_pages
            .topology
            .update(cx, |view, cx| view.set_visible(topology_visible, window, cx));
        self.legacy_pages.messages.update(cx, |view, cx| {
            if matches!(self.history.current(), AppRoute::Messages) {
                view.ensure_topics(window, cx);
            } else {
                view.leave(window, cx);
            }
        });
        self.legacy_pages.dlq.update(cx, |view, cx| {
            if matches!(self.history.current(), AppRoute::DlqMessages) {
                view.ensure_groups(window, cx);
            } else {
                view.leave(window, cx);
            }
        });
        self.legacy_pages.message_trace.update(cx, |view, cx| {
            if matches!(self.history.current(), AppRoute::MessageTrace) {
                view.ensure_topics(window, cx);
            } else {
                view.leave(window, cx);
            }
        });
    }

    fn clear_environment_state(&mut self, revision: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.legacy_pages
            .sessions
            .update(cx, |view, cx| view.clear_context(window, cx));
        self.legacy_pages
            .audit
            .update(cx, |view, cx| view.clear_context(window, cx));
        self.legacy_pages
            .topology
            .update(cx, |view, cx| view.clear_for_context(window, cx));
        let _ = self.startup_epoch.advance();
        self.sensitive_feature_cache.clear();
        self.pending_discard = None;
        self.login.clear_sensitive(window, cx);
        self.last_service_error = None;
        self.legacy_pages
            .dashboard
            .update(cx, |view, cx| view.clear_for_environment(revision, window, cx));
        self.legacy_pages
            .brokers
            .update(cx, |view, cx| view.clear_for_environment(revision, window, cx));
        self.legacy_pages
            .topics
            .update(cx, |view, cx| view.clear_for_environment(revision, window, cx));
        self.legacy_pages
            .consumers
            .update(cx, |view, cx| view.clear_for_environment(revision, window, cx));
        self.legacy_pages
            .producers
            .update(cx, |view, cx| view.clear_for_environment(revision, window, cx));
        self.legacy_pages
            .messages
            .update(cx, |view, cx| view.set_revision(revision, window, cx));
        self.legacy_pages
            .message_trace
            .update(cx, |view, cx| view.set_revision(revision, window, cx));
        self.legacy_pages
            .monitors
            .update(cx, |view, cx| view.clear_for_environment(revision, window, cx));
        self.legacy_pages
            .acl
            .update(cx, |view, cx| view.set_revision(revision, window, cx));
        self.legacy_pages
            .dlq
            .update(cx, |view, cx| view.set_revision(revision, window, cx));
        self.legacy_pages
            .ops
            .update(cx, |view, cx| view.clear_environment_drafts(window, cx));
        let route = match self.history.current() {
            AppRoute::BrokerDetail { .. } => AppRoute::Brokers,
            AppRoute::TopicDetail { .. } => AppRoute::Topics,
            AppRoute::ConsumerDetail { .. } => AppRoute::Consumers,
            route => route.clone(),
        };
        self.history.reset(route);
        window.close_sheet(cx);
        window.close_all_dialogs(cx);
        window.clear_notifications(cx);
        cx.notify();
    }

    fn finish_login(
        &mut self,
        request: LoginRequest,
        result: Result<SessionState, UiError>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if !accepts_login_attempt(self.login_epoch, request, self.configuration_revision) {
            return;
        }
        match result {
            Ok(session)
                if session.is_authenticated()
                    && self
                        .services
                        .current_session()
                        .as_ref()
                        .is_none_or(|current| current == &session) =>
            {
                self.login.clear_sensitive(window, cx);
                self.clear_environment_state(self.configuration_revision, window, cx);
                self.rebuild_pages(window, cx);
                self.session = session;
                self.history.replace(AppRoute::Dashboard);
                self.startup_state = StartupState::Ready(ReadyScreen::MainShell);
                self.legacy_pages
                    .ops
                    .update(cx, |view, cx| view.sync_local_session(true, cx));
                cx.notify();
            }
            Ok(_) => self.login.recover_from_failure(
                UiError::new(
                    "Authentication did not create a usable session.",
                    UiErrorCode::Authentication,
                    false,
                ),
                window,
                cx,
            ),
            Err(error) => self.login.recover_from_failure(error, window, cx),
        }
    }

    fn finish_sign_out(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let _ = self.login_epoch.advance();
        let revision = self
            .configuration_revision
            .max(self.services.connection_state().config.revision);
        self.configuration_revision = revision;
        self.clear_environment_state(revision, window, cx);
        self.legacy_pages.acl.update(cx, |view, cx| view.leave(window, cx));
        self.legacy_pages.messages.update(cx, |view, cx| view.leave(window, cx));
        self.legacy_pages.dlq.update(cx, |view, cx| view.leave(window, cx));
        self.legacy_pages
            .message_trace
            .update(cx, |view, cx| view.clear_context(window, cx));
        self.session.clear();
        self.rebuild_pages(window, cx);
        self.history.reset(AppRoute::Login);
        self.startup_state = StartupState::Ready(ReadyScreen::Login);
        self.login_security_recovery = false;
        self.last_intent = None;
        self.last_service_error = None;
        cx.notify();
    }

    fn rebuild_pages(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let pages = LegacyPageCache::new(window, &self.services, self.configuration_revision, cx);
        let password_input = self.login.password_input();
        let mut subscriptions = vec![
            cx.subscribe_in(&pages.ops, window, |this, _, event: &ConfigUpdated, window, cx| {
                this.handle_config_updated(*event, window, cx);
            }),
            cx.subscribe_in(&pages.proxy, window, |this, _, event: &ConfigUpdated, window, cx| {
                this.handle_config_updated(*event, window, cx);
            }),
            cx.subscribe_in(&pages.ops, window, |this, _, event: &OpsIntent, window, cx| {
                this.handle_ops_intent(*event, window, cx)
            }),
            cx.subscribe_in(&password_input, window, |this, _, event: &InputEvent, window, cx| {
                if matches!(event, InputEvent::PressEnter { .. }) {
                    this.submit_login(window, cx);
                }
            }),
        ];
        subscriptions.extend(Self::dashboard_broker_subscriptions(&pages, window, cx));
        subscriptions.extend(Self::topic_subscriptions(&pages, window, cx));
        subscriptions.extend(Self::consumer_subscriptions(&pages, window, cx));
        subscriptions.push(Self::topology_subscription(&pages, window, cx));
        subscriptions.push(Self::session_focus_subscription(window, cx));
        self.subscriptions = subscriptions;
        self.legacy_pages = pages;
    }

    fn handle_ops_intent(&mut self, event: OpsIntent, window: &mut Window, cx: &mut Context<Self>) {
        match event {
            OpsIntent::SignIn => self.return_to_login(window, cx),
            OpsIntent::SignOut => self.request_sign_out(window, cx),
        }
    }

    fn return_to_login(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.legacy_pages
            .audit
            .update(cx, |view, cx| view.clear_context(window, cx));
        let _ = self.login_epoch.advance();
        self.login.clear_sensitive(window, cx);
        self.login_security_recovery = false;
        self.legacy_pages
            .ops
            .update(cx, |view, cx| view.show_security_recovery(false, cx));
        self.history.reset(AppRoute::Login);
        self.startup_state = StartupState::Ready(ReadyScreen::Login);
        cx.notify();
    }

    fn open_login_security(&mut self, cx: &mut Context<Self>) {
        self.login_security_recovery = true;
        self.legacy_pages
            .ops
            .update(cx, |view, cx| view.show_security_recovery(true, cx));
        cx.notify();
    }

    fn close_login_security(&mut self, cx: &mut Context<Self>) {
        self.login_security_recovery = false;
        self.legacy_pages
            .ops
            .update(cx, |view, cx| view.show_security_recovery(false, cx));
        cx.notify();
    }

    fn disable_auth_from_login(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let services = self.services.clone();
        self.session_task = Some(cx.spawn_in(window, async move |this, cx| {
            let (progress, mut updates) = tokio::sync::mpsc::unbounded_channel();
            let mut operation =
                Box::pin(services.mutate_with_progress(ConfigMutation::SetAuthEnabled(false), progress));
            let result = loop {
                tokio::select! {
                    update = updates.recv() => {
                        if let Some(update) = update {
                            let _ = this.update_in(cx, |dashboard, window, cx| {
                                dashboard.handle_config_updated(update, window, cx);
                            });
                        }
                    }
                    result = &mut operation => break result,
                }
            };
            while let Ok(update) = updates.try_recv() {
                let _ = this.update_in(cx, |dashboard, window, cx| {
                    dashboard.handle_config_updated(update, window, cx);
                });
            }
            if let Err(error) = result {
                let _ = this.update_in(cx, |dashboard, window, cx| {
                    dashboard.login.recover_from_failure(error, window, cx);
                });
            }
        }));
        cx.notify();
    }

    fn begin_sign_out(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        // Logout persistence can outlive session revocation. Drop protected UI at confirmation;
        // accepted service mutations retain their application-owned runtime work and attribution.
        let logout = self.services.sign_out();
        let logout_owner = self.services.current_session();
        self.finish_sign_out(window, cx);
        self.session_task = Some(cx.spawn_in(window, async move |this, cx| {
            let result = logout.await;
            let _ = this.update_in(cx, |dashboard, window, cx| {
                if dashboard.services.current_session() != logout_owner {
                    return;
                }
                if let Err(error) = result {
                    toast::ToastHost::error(error.summary(), window, cx);
                }
            });
        }));
        cx.notify();
    }

    #[cfg(test)]
    fn sign_out(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.finish_sign_out(window, cx);
    }

    fn request_sign_out(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let view = cx.entity().downgrade();
        dialog::open_confirm(
            "Sign out",
            "This clears the current session and all local sensitive dashboard state.",
            "Sign out",
            move |_, window, cx| {
                let _ = view.update(cx, |dashboard, cx| dashboard.begin_sign_out(window, cx));
                true
            },
            window,
            cx,
        );
    }

    fn can_sign_out(&self) -> bool {
        self.session.is_authenticated()
    }

    fn current_page_capability(&self) -> PageCapability {
        self.history.current().page_capability()
    }

    fn open_navigation_drawer(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.dismiss_details(window, cx);
        // Buttons intentionally avoid taking mouse focus. Set the stable trigger focus first so
        // Root can restore it after the Sheet closes.
        self.navigation_trigger_focus.focus(window);
        let current = self.history.current().clone();
        let view = cx.entity().downgrade();
        window.open_sheet(cx, move |sheet, _window, _cx| {
            sheet
                .title(tr("Navigation"))
                .size(px(320.))
                .child(drawer_sidebar(current.clone(), view.clone()))
        });
    }

    fn select_from_drawer(&mut self, route: AppRoute, window: &mut Window, cx: &mut Context<Self>) {
        // The drawer has no owning page, so navigation does not close it.
        window.close_sheet(cx);
        self.navigate(route, window, cx);
    }

    fn render_startup_loading(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(theme.background)
            .child(states::loading_state(theme.foreground, theme.muted_foreground))
    }

    fn render_startup_failure(&self, cx: &mut Context<Self>) -> gpui::Div {
        if let Some(view) = &self.storage_setup_view {
            return div().size_full().child(view.clone());
        }
        let theme = cx.theme();
        let error = match &self.startup_state {
            StartupState::Failed(error) => error,
            StartupState::Booting | StartupState::Ready(_) => return self.render_startup_loading(cx),
        };
        let retryable = error.is_retryable();
        let detail = self.last_service_error.as_ref().unwrap_or(error).localized_summary();

        div()
            .size_full()
            .flex()
            .items_center()
            .justify_center()
            .bg(theme.background)
            .flex_col()
            .gap_3()
            .child(states::error_state(
                tr("Dashboard startup needs attention"),
                detail,
                theme.foreground,
                theme.muted_foreground,
                retryable.then(|| cx.listener(|this, _, window, cx| this.retry_startup(window, cx))),
                Some(cx.listener(|this, _, window, cx| this.open_config_location(window, cx))),
            ))
            .child(
                Button::new("startup-storage-setup")
                    .debug_selector(|| "startup-storage-setup".into())
                    .label(tr("Storage setup"))
                    .on_click(cx.listener(|this, _, window, cx| this.open_storage_setup(window, cx))),
            )
    }

    fn render_login(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        div().size_full().bg(theme.background).child(
            div().size_full().overflow_y_scrollbar().child(
                div()
                    .w_full()
                    .min_h_full()
                    .flex()
                    .items_center()
                    .justify_center()
                    .p_4()
                    .child(
                        div()
                            .w(px(440.))
                            .max_w_full()
                            .min_w_0()
                            .h_auto()
                            .flex_shrink_0()
                            .text_color(theme.foreground)
                            .p_6()
                            .rounded(theme.radius_lg)
                            .bg(theme.popover)
                            .border_1()
                            .border_color(theme.border)
                            .flex()
                            .flex_col()
                            .gap_5()
                            .child(page_header::render(
                                "Sign in",
                                "Use the configured local authentication service.",
                                theme.foreground,
                                theme.muted_foreground,
                            ))
                            .child(self.login.render(
                                theme.danger,
                                cx.listener(|this, _, window, cx| this.submit_login(window, cx)),
                            ))
                            .child(
                                div()
                                    .w_full()
                                    .min_w_0()
                                    .flex_shrink_0()
                                    .flex()
                                    .flex_wrap()
                                    .gap_2()
                                    .child(
                                        Button::new("login-back")
                                            .label(tr("Back"))
                                            .ghost()
                                            .on_click(cx.listener(|_, _, window, _| window.remove_window())),
                                    )
                                    .child(
                                        Button::new("login-security")
                                            .label(tr("Security settings"))
                                            .ghost()
                                            .on_click(cx.listener(|this, _, _, cx| this.open_login_security(cx))),
                                    )
                                    .child(
                                        Button::new("login-disable-auth")
                                            .label(tr("Disable Auth"))
                                            .danger()
                                            .disabled(self.login.is_submitting())
                                            .on_click(cx.listener(|this, _, window, cx| {
                                                this.disable_auth_from_login(window, cx);
                                            })),
                                    ),
                            ),
                    ),
            ),
        )
    }

    fn render_login_security(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        div()
            .size_full()
            .bg(theme.background)
            .flex()
            .flex_col()
            .child(
                div()
                    .px_6()
                    .py_4()
                    .flex()
                    .items_center()
                    .gap_3()
                    .border_b_1()
                    .border_color(theme.border)
                    .child(
                        Button::new("security-back-to-login")
                            .label(tr("Back"))
                            .ghost()
                            .on_click(cx.listener(|this, _, _, cx| this.close_login_security(cx))),
                    )
                    .child(page_header::render(
                        "Security recovery",
                        "Review environment-backed authentication without entering the protected shell.",
                        theme.foreground,
                        theme.muted_foreground,
                    )),
            )
            .child(div().flex_1().min_h_0().child(self.legacy_pages.ops.clone()))
    }

    fn render_app_shell(&self, window: &mut Window, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        let fixed_sidebar = uses_fixed_sidebar(window.viewport_size().width);
        let mut shell = div().size_full().flex().bg(theme.background);
        if fixed_sidebar {
            shell = shell.child(self.render_sidebar(cx));
        }

        shell.child(
            div()
                .flex_1()
                .min_w_0()
                .h_full()
                .flex()
                .flex_col()
                .child(self.render_topbar(!fixed_sidebar, window.viewport_size().width >= px(1440.), window, cx))
                .child(self.render_page_content(cx)),
        )
    }

    fn render_sidebar(&self, cx: &mut Context<Self>) -> Sidebar<GpuiSidebarGroup<SidebarMenu>> {
        let current = self.history.current();
        let groups = navigation_groups()
            .into_iter()
            .map(|group| self.render_sidebar_group(group, current, cx))
            .collect::<Vec<_>>();

        Sidebar::left()
            .collapsible(false)
            .header(
                div()
                    .px_4()
                    .py_4()
                    .font_semibold()
                    .text_color(cx.theme().sidebar_foreground)
                    .child(tr("RocketMQ Dashboard")),
            )
            .children(groups)
            .footer(
                div()
                    .px_3()
                    .py_2()
                    .flex()
                    .items_center()
                    .justify_between()
                    .gap_2()
                    .child(tr("Language"))
                    .child(self.language_picker.render()),
            )
    }

    fn render_sidebar_group(
        &self,
        group: SidebarGroup,
        current: &AppRoute,
        cx: &mut Context<Self>,
    ) -> GpuiSidebarGroup<SidebarMenu> {
        let menu = group.items.into_iter().fold(SidebarMenu::new(), |menu, item| {
            menu.child(self.render_sidebar_item(item, current, cx))
        });
        GpuiSidebarGroup::new(tr(group.label)).child(menu)
    }

    fn render_sidebar_item(&self, item: SidebarItem, current: &AppRoute, cx: &mut Context<Self>) -> SidebarMenuItem {
        let route = item.route.clone();
        SidebarMenuItem::new(tr(item.label))
            .active(is_active(&item, current))
            .icon(item.icon)
            .on_click(cx.listener(move |this, _, window, cx| {
                this.navigate(route.clone(), window, cx);
            }))
    }

    fn render_fullscreen_button(&self, window: &Window, cx: &Context<Self>) -> Button {
        let (label, icon) = if window.is_fullscreen() {
            ("Exit fullscreen", IconName::Minimize)
        } else {
            ("Enter fullscreen", IconName::Maximize)
        };
        Button::new("toggle-fullscreen")
            .debug_selector(|| "toggle-fullscreen".to_owned())
            .icon(icon)
            .label(tr(label))
            .live_tooltip(move |_| tr(label))
            .ghost()
            .on_click(cx.listener(|_, _, window, cx| {
                window.toggle_fullscreen();
                cx.notify();
            }))
    }

    fn connection_summary(&self) -> ConnectionSummary {
        ConnectionSummary::from_state(&self.services.connection_state(), &self.session)
    }

    fn render_topbar(
        &self,
        show_menu: bool,
        show_full_status: bool,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> gpui::Div {
        let theme = cx.theme();
        let current = self.history.current();
        let connection = self.connection_summary();

        let topbar = div()
            .debug_selector(|| "topbar".to_owned())
            .h(TOPBAR_HEIGHT)
            .min_h(TOPBAR_HEIGHT)
            .max_h(TOPBAR_HEIGHT)
            .w_full()
            .flex_shrink_0()
            .px_4()
            .flex()
            .flex_nowrap()
            .items_center()
            .gap_2()
            .overflow_hidden()
            .whitespace_nowrap()
            .bg(theme.title_bar)
            .border_b_1()
            .border_color(theme.border)
            .when(show_menu, |this| {
                this.child(
                    div()
                        .id("open-navigation-trigger")
                        .track_focus(&self.navigation_trigger_focus)
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.open_navigation_drawer(window, cx);
                        }))
                        .child(
                            Button::new("open-navigation")
                                .tab_stop(false)
                                .icon(IconName::Menu)
                                .ghost()
                                .live_tooltip(|_| tr("Open navigation")),
                        ),
                )
            })
            .child(
                div()
                    .debug_selector(|| "topbar-title".to_owned())
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .font_semibold()
                    .text_color(theme.foreground)
                    .child(tr(current.title())),
            );

        let mut status = div()
            .flex()
            .items_center()
            .gap_2()
            .min_w_0()
            .flex_shrink()
            .overflow_hidden();
        if show_full_status {
            let revision_label = tr_format!("Rev %{revision}", revision = connection.revision);
            status = status
                .child(
                    status_badge::render(&connection.nameserver, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-nameserver".to_owned()),
                )
                .child(
                    status_badge::render(&connection.scope, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-scope".to_owned()),
                )
                .child(
                    status_badge::render(connection.tls, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-tls".to_owned()),
                )
                .child(
                    status_badge::render(&revision_label, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-revision".to_owned()),
                )
                .child(
                    status_badge::render(connection.admin_session_label(), theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-admin".to_owned()),
                )
                .child(
                    status_badge::render(&connection.session, theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-session".to_owned()),
                )
                .child(
                    status_badge::render(tr(connection.health), theme.muted, theme.muted_foreground)
                        .debug_selector(|| "topbar-health".to_owned()),
                );
        } else {
            let dashboard = cx.entity().downgrade();
            status = status.child(
                status_badge::render(&connection.compact_label(), theme.muted, theme.muted_foreground)
                    .min_w_0()
                    .flex_shrink()
                    .truncate()
                    .id("compact-connection-status")
                    .live_tooltip(move |cx| {
                        div().children(
                            dashboard
                                .upgrade()
                                .map(|view| view.read(cx).connection_summary().compact_label()),
                        )
                    })
                    .debug_selector(|| "topbar-compact-status".to_owned()),
            );
        }

        topbar
            .child(status)
            .child(
                Button::new("go-back")
                    .debug_selector(|| "go-back".to_owned())
                    .icon(IconName::ArrowLeft)
                    .ghost()
                    .live_tooltip(|_| tr("Back"))
                    .on_click(cx.listener(|this, _, window, cx| this.back(window, cx))),
            )
            .child(
                Button::new("go-forward")
                    .debug_selector(|| "go-forward".to_owned())
                    .icon(IconName::ArrowRight)
                    .ghost()
                    .live_tooltip(|_| tr("Forward"))
                    .on_click(cx.listener(|this, _, window, cx| this.forward(window, cx))),
            )
            .child(
                Button::new("refresh-settings")
                    .icon(IconName::Redo)
                    .ghost()
                    .live_tooltip(|_| tr("Refresh configuration"))
                    .on_click(cx.listener(|this, _, window, cx| this.start_bootstrap(window, cx))),
            )
            .child(
                Button::new("open-ops-settings")
                    .icon(IconName::Settings)
                    .ghost()
                    .live_tooltip(|_| tr("Operations settings"))
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.navigate(AppRoute::OpsSettings, window, cx);
                    })),
            )
            .when(self.can_sign_out(), |this| {
                this.child(
                    Button::new("sign-out")
                        .icon(IconName::CircleUser)
                        .ghost()
                        .live_tooltip(|_| tr("Sign out"))
                        .on_click(cx.listener(|this, _, window, cx| this.request_sign_out(window, cx))),
                )
            })
            .when(show_menu, |bar| bar.child(self.language_picker.render()))
            .child(self.render_fullscreen_button(window, cx))
    }

    fn sync_monitor_route(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.history.current(), AppRoute::OpsSettings) {
            self.legacy_pages
                .ops
                .update(cx, |view, cx| view.refresh_visible_storage(window, cx));
        }
        self.sync_acl_route(window, cx);
        self.legacy_pages.audit.update(cx, |view, cx| {
            view.set_active(matches!(self.history.current(), AppRoute::Audit), window, cx)
        });
        self.legacy_pages.sessions.update(cx, |view, cx| {
            view.set_active(matches!(self.history.current(), AppRoute::Sessions), window, cx)
        });
        let active = matches!(self.history.current(), AppRoute::Monitors);
        self.legacy_pages
            .monitors
            .update(cx, |view, cx| view.set_active(active, window, cx));
    }

    fn sync_acl_route(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let active = matches!(self.history.current(), AppRoute::Acl);
        self.legacy_pages
            .acl
            .update(cx, |view, cx| view.set_active(active, window, cx));
    }

    fn render_page_content(&self, cx: &mut Context<Self>) -> gpui::Div {
        let theme = cx.theme();
        let route = self.history.current().clone();
        let (description, body) = match self.current_page_capability() {
            PageCapability::Dashboard => (
                "Inspect cluster metrics and collected history for the active connection.",
                div().size_full().child(self.legacy_pages.dashboard.clone()),
            ),
            PageCapability::Brokers => (
                "Filter real Broker inventory and inspect runtime or generation-aware configuration.",
                div().size_full().child(self.legacy_pages.brokers.clone()),
            ),
            PageCapability::Topology => (
                "Read independently observed topology layers and replication evidence in the selected environment.",
                div().size_full().child(self.legacy_pages.topology.clone()),
            ),
            PageCapability::Topics => (
                "Filter real Topic inventory and inspect independently loaded lifecycle resources.",
                div().size_full().child(self.legacy_pages.topics.clone()),
            ),
            PageCapability::Consumers => (
                "Filter real Consumer observations and inspect independently loaded group resources.",
                div().size_full().child(self.legacy_pages.consumers.clone()),
            ),
            PageCapability::Producers => (
                "Inspect discovered Producer groups and apply an explicit Topic + Group client query.",
                div().size_full().child(self.legacy_pages.producers.clone()),
            ),
            PageCapability::Messages => (
                "Search real messages, inspect bounded details, and confirm a direct-consume attempt.",
                div().size_full().child(self.legacy_pages.messages.clone()),
            ),
            PageCapability::MessageTrace => (
                "Read real client-reported Trace records for a selected message.",
                div().size_full().child(self.legacy_pages.message_trace.clone()),
            ),
            PageCapability::Monitors => (
                "Configure persisted consumer-group thresholds. Evaluation and notifications are not implemented.",
                div().size_full().child(self.legacy_pages.monitors.clone()),
            ),
            PageCapability::Acl => (
                "Confirm a Broker scope before reading or managing ACL users and structured policy entries.",
                div().size_full().child(self.legacy_pages.acl.clone()),
            ),
            PageCapability::DlqMessages => (
                "Inspect dead-letter pages, review recovery outcomes, and export one applied page.",
                div().size_full().child(self.legacy_pages.dlq.clone()),
            ),
            PageCapability::Audit => (
                "Search native operation records retained by the selected desktop storage.",
                div().size_full().child(self.legacy_pages.audit.clone()),
            ),
            PageCapability::Sessions => (
                "Manage persistent operator sessions in the selected desktop storage.",
                div().size_full().child(self.legacy_pages.sessions.clone()),
            ),
            PageCapability::OpsSettings => (
                "Manage NameServers, transport security, sessions, and local storage.",
                div().size_full().child(self.legacy_pages.ops.clone()),
            ),
            PageCapability::Proxy => (
                "Manage Proxy endpoints and the active consumer query scope.",
                div().size_full().child(self.legacy_pages.proxy.clone()),
            ),
            PageCapability::Login => ("Sign in to continue.", div()),
        };

        div()
            .debug_selector(|| "page-content".to_owned())
            .flex_1()
            .min_w_0()
            .min_h_0()
            .overflow_hidden()
            .flex()
            .flex_col()
            .child(
                div()
                    .w_full()
                    .min_w_0()
                    .flex_shrink_0()
                    .px_6()
                    .pt_5()
                    .pb_3()
                    .child(page_header::render(
                        route.title(),
                        description,
                        theme.foreground,
                        theme.muted_foreground,
                    )),
            )
            .child(div().flex_1().min_w_0().min_h_0().overflow_hidden().child(body))
    }
}

impl Render for RocketmqDashboard {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let content = match self.startup_state {
            StartupState::Booting => self.render_startup_loading(cx),
            StartupState::Failed(_) => self.render_startup_failure(cx),
            StartupState::Ready(ReadyScreen::Login) if self.login_security_recovery => self.render_login_security(cx),
            StartupState::Ready(ReadyScreen::Login) => self.render_login(cx),
            StartupState::Ready(ReadyScreen::MainShell) => self.render_app_shell(window, cx),
        };
        let sheet_layer = Root::render_sheet_layer(window, cx);
        let notification_layer = Root::render_notification_layer(window, cx);
        let dialog_layer = Root::render_dialog_layer(window, cx);

        div()
            .relative()
            .size_full()
            .child(
                div()
                    .id("dirty-confirmation-trigger")
                    .absolute()
                    .w(px(0.))
                    .h(px(0.))
                    .overflow_hidden()
                    .track_focus(&self.dirty_confirmation_focus)
                    .on_click(cx.listener(|this, _, window, cx| {
                        this.open_pending_discard_confirmation(window, cx);
                    }))
                    .child(Button::new("dirty-confirmation-reopen").tab_stop(false).ghost()),
            )
            .child(
                div()
                    .size_full()
                    .flex()
                    .flex_col()
                    .child(self.render_audit_warning(cx))
                    .child(div().relative().flex_1().min_h_0().child(content).when(
                        !matches!(self.startup_state, StartupState::Ready(ReadyScreen::MainShell)),
                        |body| {
                            body.child(
                                div()
                                    .absolute()
                                    .top_3()
                                    .right_3()
                                    .flex()
                                    .items_center()
                                    .gap_2()
                                    .when(!matches!(self.startup_state, StartupState::Booting), |bar| {
                                        bar.child(self.language_picker.render())
                                    })
                                    .child(self.render_fullscreen_button(window, cx)),
                            )
                        },
                    )),
            )
            .children(sheet_layer)
            .children(notification_layer)
            .children(dialog_layer)
    }
}

/// Rejects an attempt captured by an older request or configuration revision before it can match
/// either a success or an error result.
const fn accepts_startup_attempt(
    latest_epoch: RequestEpoch,
    request: StartupRequest,
    current_configuration_revision: u64,
) -> bool {
    latest_epoch.accepts(request.epoch) && request.configuration_revision == current_configuration_revision
}

const fn accepts_login_attempt(
    latest_epoch: RequestEpoch,
    request: LoginRequest,
    current_configuration_revision: u64,
) -> bool {
    latest_epoch.accepts(request.epoch) && request.configuration_revision == current_configuration_revision
}

fn drawer_sidebar(current: AppRoute, view: WeakEntity<RocketmqDashboard>) -> Sidebar<GpuiSidebarGroup<SidebarMenu>> {
    let groups = navigation_groups()
        .into_iter()
        .map(|group| drawer_sidebar_group(group, &current, view.clone()))
        .collect::<Vec<_>>();
    Sidebar::left().collapsible(false).children(groups)
}

fn drawer_sidebar_group(
    group: SidebarGroup,
    current: &AppRoute,
    view: WeakEntity<RocketmqDashboard>,
) -> GpuiSidebarGroup<SidebarMenu> {
    let menu = group.items.into_iter().fold(SidebarMenu::new(), |menu, item| {
        let route = item.route.clone();
        let active = is_active(&item, current);
        let item_view = view.clone();
        menu.child(
            SidebarMenuItem::new(tr(item.label))
                .icon(item.icon)
                .active(active)
                .on_click(move |_, window, cx| {
                    let _ = item_view.update(cx, |dashboard, cx| {
                        dashboard.select_from_drawer(route.clone(), window, cx);
                    });
                }),
        )
    });
    GpuiSidebarGroup::new(tr(group.label)).child(menu)
}

#[cfg(test)]
#[path = "app/detail_routes_tests.rs"]
mod detail_routes_tests;
#[cfg(test)]
#[path = "app/tests.rs"]
pub(crate) mod tests;
