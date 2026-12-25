// Copyright 2026 The RocketMQ Rust Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Application services coordinating persistence, shell state, provider replacement, and health.

pub(crate) mod audit;
mod audit_outcomes;
#[path = "services/local_storage.rs"]
pub(crate) mod local_storage;
pub(crate) mod sessions;
mod sessions_history;
#[path = "services/storage_authority.rs"]
mod storage_authority;
#[path = "services/storage_setup.rs"]
pub(crate) mod storage_setup;

#[path = "services/acl.rs"]
pub(crate) mod acl;
#[path = "services/brokers.rs"]
pub mod brokers;
#[path = "services/consumers.rs"]
pub(crate) mod consumers;
#[path = "services/dashboard.rs"]
pub mod dashboard;
#[path = "services/dashboard_broker.rs"]
pub(crate) mod dashboard_broker;
#[path = "services/dlq.rs"]
pub(crate) mod dlq;
#[path = "services/messages.rs"]
pub(crate) mod messages;
#[path = "services/monitors.rs"]
pub(crate) mod monitors;
#[path = "services/topics.rs"]
pub(crate) mod topics;
#[path = "services/topology.rs"]
pub(crate) mod topology;

use std::{fmt, future::Future, io, path::Path, pin::Pin, process::Command, sync::Arc};

use rocketmq_dashboard_common::{
    AdminSessionStatus, AdminSessionSummary, AuditAction, ConnectionScope, CredentialSourceKind, EndpointHealth,
    EnvironmentId, HistoryRetention, OperationActor, OperationContext, OperationResource, TransportSettings,
    add_endpoint, normalize_nameserver_address, normalize_proxy_address, remove_endpoint, switch_endpoint,
};
use rocketmq_runtime::{ChildServiceContext, TaskKind};
use tokio_util::sync::CancellationToken;

#[cfg(test)]
use crate::route::AppRoute;
use crate::{
    infrastructure::{
        admin_provider::{GpuiAdminProvider, ProviderFailure},
        auth_state::DesktopAuthState,
        config_store::{DesktopConfig, DesktopConfigStore},
        environment_store::{EnvironmentCatalog, EnvironmentChange},
        history_collector::{HistoryLifecycle, HistorySampler},
        history_store::HistoryStore,
        monitor_store::{MonitorLifecycle, MonitorStore},
    },
    state::{UiError, UiErrorCode},
};

type ServiceFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

#[derive(Clone)]
struct RuntimeBridge {
    context: ChildServiceContext,
    #[cfg(test)]
    completion: Option<std::sync::mpsc::Sender<&'static str>>,
}

struct CancelOnDrop(CancellationToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

impl RuntimeBridge {
    /// Registration belongs to the application group. Dropping a GPUI receiver only stops delivery;
    /// shutdown drains the admitted work before aborting it at the group's existing deadline.
    async fn run_owned<T: Send + 'static>(
        &self,
        name: &'static str,
        future: impl Future<Output = Result<T, UiError>> + Send + 'static,
    ) -> Result<T, UiError> {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        #[cfg(test)]
        let completion = self.completion.clone();
        self.context
            .spawn(name, TaskKind::Other, async move {
                let _ = sender.send(future.await);
                #[cfg(test)]
                if let Some(completion) = completion {
                    let _ = completion.send(name);
                }
            })
            .map_err(runtime_unavailable)?;
        receiver.await.map_err(runtime_unavailable)?
    }

    async fn run<T>(
        &self,
        name: &'static str,
        future: impl Future<Output = Result<T, UiError>> + Send + 'static,
    ) -> Result<T, UiError>
    where
        T: Send + 'static,
    {
        let (sender, receiver) = tokio::sync::oneshot::channel();
        let request_cancellation = CancellationToken::new();
        let _cancel_on_drop = CancelOnDrop(request_cancellation.clone());
        let owner_cancellation = self.context.task_spawner().cancellation_token();
        #[cfg(test)]
        let completion = self.completion.clone();
        self.context
            .spawn(name, TaskKind::Other, async move {
                let result = tokio::select! {
                    biased;
                    _ = owner_cancellation.cancelled() => Err(runtime_cancelled()),
                    _ = request_cancellation.cancelled() => Err(runtime_cancelled()),
                    result = future => result,
                };
                let _ = sender.send(result);
                #[cfg(test)]
                if let Some(completion) = completion {
                    // Test observers are released only after the GPUI-facing result is ready.
                    let _ = completion.send(name);
                }
            })
            .map_err(runtime_unavailable)?;
        receiver.await.map_err(runtime_unavailable)?
    }
}

fn runtime_cancelled() -> UiError {
    UiError::new("The dashboard operation was cancelled.", UiErrorCode::Connection, true)
}

fn runtime_unavailable(source: impl std::error::Error + Send + Sync + 'static) -> UiError {
    UiError::caused_by(
        "The dashboard runtime is shutting down.",
        UiErrorCode::Connection,
        false,
        source,
    )
}

/// Result of reading startup configuration and safe session metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StartupSnapshot {
    /// Revision captured by the completed startup attempt.
    pub configuration_revision: u64,
    /// Whether the user must authenticate before reaching the shell.
    pub login_required: bool,
    /// Whether the in-memory local session is valid.
    pub has_valid_session: bool,
}

#[cfg(test)]
impl StartupSnapshot {
    /// Chooses Login or Dashboard without exposing a session value.
    pub const fn destination(&self) -> AppRoute {
        if self.login_required && !self.has_valid_session {
            AppRoute::Login
        } else {
            AppRoute::Dashboard
        }
    }
}

/// A non-secret local session marker and optional display username.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SessionState {
    username: Option<String>,
    generation: u128,
}

impl fmt::Debug for SessionState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionState")
            .field("authenticated", &self.is_authenticated())
            .field("username_available", &self.username.is_some())
            .finish()
    }
}

impl SessionState {
    /// Creates an authenticated marker when no display username is available.
    pub fn restored() -> Self {
        Self {
            username: Some("Authenticated".into()),
            generation: rand::random(),
        }
    }

    /// Creates a session for a validated environment-backed username.
    #[cfg(test)]
    pub fn for_username(username: String) -> Self {
        Self {
            username: Some(username),
            generation: rand::random(),
        }
    }

    /// Creates a signed-out marker.
    pub const fn signed_out() -> Self {
        Self {
            username: None,
            generation: 0,
        }
    }

    /// Returns whether protected navigation is admitted.
    pub fn is_authenticated(&self) -> bool {
        self.username.is_some()
    }

    /// Display name of the signed-in operator.
    pub(crate) fn username(&self) -> Option<&str> {
        self.username.as_deref()
    }

    /// Clears the complete marker.
    pub fn clear(&mut self) {
        self.username = None;
        self.generation = 0;
    }

    pub(crate) fn from_local(session: &crate::infrastructure::auth_state::LocalSession) -> Self {
        Self {
            username: session.username().map(str::to_owned),
            generation: session.generation(),
        }
    }
}

/// Safe shell snapshot updated before provider replacement begins.
#[derive(Clone, PartialEq, Eq)]
pub struct GlobalConnectionState {
    /// Last persisted non-sensitive configuration.
    pub config: DesktopConfig,
    /// Named persistent environments and the explicitly selected profile.
    pub environments: Option<EnvironmentCatalog>,
    /// Legacy observations excluded from all environment charts until explicitly assigned.
    pub unassigned_history_points: usize,
    /// Current Admin session lifecycle status.
    pub session: AdminSessionSummary,
    /// Latest accepted health result.
    pub health: Option<EndpointHealth>,
    /// Monotonic invalidation count for all feature request epochs.
    pub request_invalidation: u64,
    /// Monotonic sensitive-state clear generation.
    pub sensitive_clear_generation: u64,
}

impl fmt::Debug for GlobalConnectionState {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("GlobalConnectionState")
            .field("config", &self.config)
            .field("session", &self.session)
            .field("health_available", &self.health.is_some())
            .field("request_invalidation", &self.request_invalidation)
            .field("sensitive_clear_generation", &self.sensitive_clear_generation)
            .finish()
    }
}

impl Default for GlobalConnectionState {
    fn default() -> Self {
        Self {
            config: DesktopConfig::default(),
            environments: None,
            unassigned_history_points: 0,
            session: AdminSessionSummary {
                revision: 0,
                status: AdminSessionStatus::NotConfigured,
                credential_source: CredentialSourceKind::None,
            },
            health: None,
            request_invalidation: 0,
            sensitive_clear_generation: 0,
        }
    }
}

impl GlobalConnectionState {
    fn persisted(&mut self, config: DesktopConfig) {
        self.config = config;
        self.health = None;
        self.session = AdminSessionSummary {
            revision: self.config.revision,
            status: if self.config.current_nameserver.is_some() || self.config.current_proxy.is_some() {
                AdminSessionStatus::Connecting
            } else {
                AdminSessionStatus::NotConfigured
            },
            credential_source: self.config.auth.credential_source,
        };
    }

    fn provider_switched(&mut self, session: AdminSessionSummary) {
        if session.revision == self.config.revision {
            self.session = session;
        }
    }

    fn provider_failed(&mut self) {
        self.session = AdminSessionSummary {
            revision: self.config.revision,
            status: AdminSessionStatus::Failed,
            credential_source: self.config.auth.credential_source,
        };
    }

    fn invalidate_old_scope(&mut self) {
        self.request_invalidation = self.request_invalidation.saturating_add(1);
        self.sensitive_clear_generation = self.sensitive_clear_generation.saturating_add(1);
    }

    fn apply_health(&mut self, health: EndpointHealth) -> bool {
        if health.revision != self.config.revision {
            return false;
        }
        self.health = Some(health);
        true
    }
}

/// Typed configuration mutation. No write operation is replayed after it completes.
#[derive(Clone, PartialEq, Eq)]
pub enum ConfigMutation {
    /// Saves the existing global History settings against the reviewed configuration revision.
    SaveHistorySettings {
        expected_revision: u64,
        settings: local_storage::HistorySettings,
    },
    /// Creates and selects a distinct, initially empty environment profile.
    CreateEnvironment(String),
    /// Explicitly selects a persisted environment, independently of endpoint editing.
    SwitchEnvironment(EnvironmentId),
    /// Adds a NameServer, selecting it only when the list was empty.
    AddNameServer(String),
    /// Selects an existing NameServer.
    SwitchNameServer(String),
    /// Removes a NameServer with an optional explicit replacement.
    RemoveNameServer {
        /// Removed address.
        address: String,
        /// Required when removing the active endpoint.
        replacement: Option<String>,
    },
    /// Saves TLS/VIP settings; provider failure triggers a persisted rollback revision.
    SaveTransport(TransportSettings),
    /// Adds a Proxy, selecting it only when the list was empty.
    AddProxy(String),
    /// Selects an existing Proxy and enables Proxy scope.
    SwitchProxy(String),
    /// Returns the query scope to the selected NameServer. Every Proxy stays configured.
    UseNameServer,
    /// Removes a Proxy with replacement or explicit NameServer fallback.
    RemoveProxy {
        /// Removed address.
        address: String,
        /// Optional configured replacement.
        replacement: Option<String>,
        /// Explicitly returns the query scope to NameServer.
        fallback_to_nameserver: bool,
    },
    /// Enables or disables local sign-in.
    SetAuthEnabled(bool),
    /// Chooses where RocketMQ Admin credentials are resolved.
    SetCredentialSource(CredentialSourceKind),
    /// Reloads from disk without persisting or replaying a mutation.
    Reload,
}

impl ConfigMutation {
    fn route_transition(&self, before_auth: bool, after_auth: bool) -> ConfigRouteTransition {
        match (before_auth, after_auth) {
            (false, true) => ConfigRouteTransition::AuthenticationEnabled,
            (true, false) => ConfigRouteTransition::AuthenticationDisabled,
            (false, false) | (true, true) => ConfigRouteTransition::None,
        }
    }
}

impl fmt::Debug for ConfigMutation {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let kind = match self {
            Self::SaveHistorySettings { .. } => "SaveHistorySettings",
            Self::CreateEnvironment(_) => "CreateEnvironment",
            Self::SwitchEnvironment(_) => "SwitchEnvironment",
            Self::AddNameServer(_) => "AddNameServer",
            Self::SwitchNameServer(_) => "SwitchNameServer",
            Self::RemoveNameServer { .. } => "RemoveNameServer",
            Self::SaveTransport(_) => "SaveTransport",
            Self::AddProxy(_) => "AddProxy",
            Self::SwitchProxy(_) => "SwitchProxy",
            Self::UseNameServer => "UseNameServer",
            Self::RemoveProxy { .. } => "RemoveProxy",
            Self::SetAuthEnabled(_) => "SetAuthEnabled",
            Self::SetCredentialSource(_) => "SetCredentialSource",
            Self::Reload => "Reload",
        };
        formatter
            .debug_struct("ConfigMutation")
            .field("kind", &kind)
            .finish_non_exhaustive()
    }
}

/// Result of the ordered ConfigUpdated pipeline.
#[derive(Clone, PartialEq, Eq)]
pub struct ConfigUpdate {
    /// Persisted configuration after the operation.
    pub config: DesktopConfig,
    /// Safe provider replacement warning, if the configuration remains persisted.
    pub connection_warning: Option<UiError>,
}

impl fmt::Debug for ConfigUpdate {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConfigUpdate")
            .field("config", &self.config)
            .field("connection_warning", &self.connection_warning)
            .finish()
    }
}

/// Observable stages of the ordered configuration pipeline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigUpdatePhase {
    /// Persistence and revision advancement completed; the shell now shows Connecting.
    Persisted,
    /// Provider replacement completed or failed with a safe session state.
    ProviderSwitched,
    /// Old request epochs and scope-sensitive state were invalidated.
    Invalidated,
    /// The read-only health refresh completed or was skipped after provider failure.
    HealthRefreshed,
    /// The requested configuration is the final persisted state.
    Completed,
    /// A failed transport update was persisted and then rolled back at a second revision.
    RolledBack,
}

/// Explicit shell navigation boundary carried by configuration progress.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ConfigRouteTransition {
    /// The mutation must preserve the current route and navigation history.
    #[default]
    None,
    /// Authentication changed from disabled to enabled and requires Login.
    AuthenticationEnabled,
    /// Authentication changed from enabled to disabled and admits the main shell.
    AuthenticationDisabled,
}

/// Strongly typed progress event sent from owned Tokio work back to GPUI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConfigUpdated {
    /// Persisted revision visible to the shell and provider.
    pub revision: u64,
    /// The stage whose state is now observable through [`AppServices::connection_state`].
    pub phase: ConfigUpdatePhase,
    /// Explicit route boundary; ordinary connection mutations preserve navigation.
    pub route_transition: ConfigRouteTransition,
}

type ConfigProgressSender = tokio::sync::mpsc::UnboundedSender<ConfigUpdated>;

trait ConnectionProvider: Send + Sync {
    fn switch(
        &self,
        snapshot: rocketmq_dashboard_common::ConnectionSnapshot,
    ) -> ServiceFuture<'_, Result<AdminSessionSummary, ProviderFailure>>;
    fn check_health(&self) -> ServiceFuture<'_, Result<EndpointHealth, ProviderFailure>>;
    fn check_endpoints(
        &self,
        snapshots: Vec<rocketmq_dashboard_common::ConnectionSnapshot>,
    ) -> ServiceFuture<'_, Result<Vec<EndpointHealth>, ProviderFailure>>;
}

struct RealConnectionProvider(Arc<GpuiAdminProvider>);

impl ConnectionProvider for RealConnectionProvider {
    fn switch(
        &self,
        snapshot: rocketmq_dashboard_common::ConnectionSnapshot,
    ) -> ServiceFuture<'_, Result<AdminSessionSummary, ProviderFailure>> {
        Box::pin(self.0.switch(snapshot))
    }

    fn check_health(&self) -> ServiceFuture<'_, Result<EndpointHealth, ProviderFailure>> {
        Box::pin(self.0.check_health())
    }

    fn check_endpoints(
        &self,
        snapshots: Vec<rocketmq_dashboard_common::ConnectionSnapshot>,
    ) -> ServiceFuture<'_, Result<Vec<EndpointHealth>, ProviderFailure>> {
        Box::pin(self.0.check_endpoints(snapshots))
    }
}

#[cfg(test)]
struct ProductFakeConnectionProvider;

#[cfg(test)]
impl ConnectionProvider for ProductFakeConnectionProvider {
    fn switch(
        &self,
        snapshot: rocketmq_dashboard_common::ConnectionSnapshot,
    ) -> ServiceFuture<'_, Result<AdminSessionSummary, ProviderFailure>> {
        let configured = snapshot.nameserver.is_some() || snapshot.proxy.is_some();
        Box::pin(std::future::ready(Ok(AdminSessionSummary {
            revision: snapshot.revision,
            status: if configured {
                AdminSessionStatus::Connected
            } else {
                AdminSessionStatus::NotConfigured
            },
            credential_source: snapshot.credential_source,
        })))
    }

    fn check_health(&self) -> ServiceFuture<'_, Result<EndpointHealth, ProviderFailure>> {
        Box::pin(std::future::ready(Ok(EndpointHealth {
            endpoint: String::new(),
            revision: 0,
            availability: Default::default(),
            checked_at_epoch_ms: None,
            failure_summary: None,
        })))
    }

    fn check_endpoints(
        &self,
        snapshots: Vec<rocketmq_dashboard_common::ConnectionSnapshot>,
    ) -> ServiceFuture<'_, Result<Vec<EndpointHealth>, ProviderFailure>> {
        Box::pin(std::future::ready(Ok(snapshots
            .into_iter()
            .map(|snapshot| EndpointHealth {
                endpoint: snapshot.nameserver.unwrap_or_default(),
                revision: snapshot.revision,
                availability: Default::default(),
                checked_at_epoch_ms: None,
                failure_summary: None,
            })
            .collect())))
    }
}

trait ApplicationBackend: Send + Sync {
    fn storage_setup_snapshot(&self) -> ServiceFuture<'_, Result<storage_setup::StorageSetupSnapshot, UiError>> {
        Box::pin(std::future::ready(Err(storage_setup::unavailable())))
    }
    fn save_storage_engine(
        &self,
        _engine: rocketmq_dashboard_storage::StorageEngine,
    ) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(std::future::ready(Err(storage_setup::unavailable())))
    }
    fn complete_workspace_setup(
        &self,
        _action: storage_setup::WorkspaceSetupAction,
    ) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(std::future::ready(Err(storage_setup::unavailable())))
    }
    fn configuration_changes(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<crate::infrastructure::config_store::NativeConfigurationChange>>>
    {
        None
    }
    fn refresh_authority_if_changed(
        &self,
        _progress: ConfigProgressSender,
    ) -> ServiceFuture<'_, Result<Option<ConfigUpdate>, UiError>> {
        Box::pin(std::future::ready(Ok(None)))
    }
    fn local_runtime_status(&self) -> ServiceFuture<'_, Result<local_storage::LocalRuntimeStatus, UiError>> {
        Box::pin(std::future::ready(Err(UiError::new(
            "Local storage status is unavailable for this backend.",
            UiErrorCode::CapabilityUnavailable,
            false,
        ))))
    }
    fn bootstrap(&self) -> ServiceFuture<'_, Result<StartupSnapshot, UiError>>;
    fn authenticate<'a>(
        &'a self,
        username: &'a str,
        password: &'a str,
    ) -> ServiceFuture<'a, Result<SessionState, UiError>>;
    fn sign_out(&self) -> ServiceFuture<'_, Result<(), UiError>>;
    fn mutate(
        &self,
        mutation: ConfigMutation,
        progress: ConfigProgressSender,
        context: Option<OperationContext>,
    ) -> ServiceFuture<'_, Result<ConfigUpdate, UiError>>;
    fn check_all_nameservers(&self) -> ServiceFuture<'_, Result<Vec<EndpointHealth>, UiError>>;
    fn connection_state(&self) -> GlobalConnectionState;
    fn open_config_location(&self) -> ServiceFuture<'_, Result<(), UiError>>;
}

/// Cloneable service aggregation shared by the shell and feature entities.
#[derive(Clone)]
pub struct AppServices {
    backend: Arc<dyn ApplicationBackend>,
    runtime_bridge: Option<RuntimeBridge>,
    audit: Option<Arc<audit::AuditService>>,
    sessions: Option<Arc<sessions::SessionService>>,
    monitors: Option<Arc<MonitorStore>>,
    dashboard_broker: Arc<dyn dashboard_broker::DashboardBrokerOperations>,
    consumers: Arc<dyn consumers::ConsumerAndProducerAdmin>,
    topics: Arc<dyn topics::TopicBackend>,
    messages: Arc<dyn messages::MessageBackend>,
    acl: Arc<dyn acl::AclOperations>,
    dlq: Arc<dyn dlq::DlqBackend>,
    topology: Arc<dyn topology::TopologyLayerReader>,
}

impl AppServices {
    /// Creates a narrow synchronous backend for focused shell tests.
    #[cfg(test)]
    pub(crate) fn injected_for_test(
        startup: Arc<dyn TestStartup>,
        config: Arc<dyn TestConfig>,
        auth: Arc<dyn TestAuth>,
    ) -> Self {
        Self {
            backend: Arc::new(InjectedBackend {
                startup,
                config,
                auth,
                connection: DesktopConfig::default(),
            }),
            runtime_bridge: None,
            audit: None,
            sessions: None,
            monitors: None,
            dashboard_broker: dashboard_broker::RealDashboardBrokerOperations::new(
                dashboard::DashboardService::unavailable(),
                brokers::BrokerService::unavailable(),
            ),
            consumers: consumers::RealConsumerBackend::unavailable(),
            topics: topics::RealTopicBackend::unavailable(),
            messages: messages::RealMessageBackend::unavailable(),
            acl: acl::AdminAclAdapter::unavailable(),
            dlq: dlq::RealDlqBackend::unavailable(),
            topology: topology::RealTopologyBackend::unavailable(),
        }
    }

    /// Creates the complete desktop service pipeline.
    pub fn desktop(
        store: Arc<DesktopConfigStore>,
        provider: Arc<GpuiAdminProvider>,
        auth: Arc<DesktopAuthState>,
        runtime_context: ChildServiceContext,
        history_context: ChildServiceContext,
        monitor_context: ChildServiceContext,
    ) -> Self {
        Self::desktop_inner(
            store,
            Arc::new(RealConnectionProvider(Arc::clone(&provider))),
            Some(provider),
            auth,
            runtime_context,
            history_context,
            monitor_context,
        )
    }

    fn desktop_inner(
        store: Arc<DesktopConfigStore>,
        provider: Arc<dyn ConnectionProvider>,
        admin_provider: Option<Arc<GpuiAdminProvider>>,
        auth: Arc<DesktopAuthState>,
        runtime_context: ChildServiceContext,
        history_context: ChildServiceContext,
        monitor_context: ChildServiceContext,
    ) -> Self {
        let host_context = runtime_context.clone();
        let history_store = HistoryStore::with_config_store(
            store.path().with_file_name("history.json"),
            history_context.clone(),
            Arc::clone(&store),
        );
        let monitor_store = MonitorStore::with_config_store(Arc::clone(&store));
        let dashboard = admin_provider
            .as_ref()
            .map(|provider| {
                dashboard::DashboardService::new(
                    Arc::clone(provider),
                    Arc::clone(&history_store),
                    history_context.clone(),
                )
            })
            .unwrap_or_else(dashboard::DashboardService::unavailable);
        let brokers = admin_provider
            .as_ref()
            .map(|provider| brokers::BrokerService::new(Arc::clone(provider)))
            .unwrap_or_else(brokers::BrokerService::unavailable);
        let consumers = admin_provider
            .as_ref()
            .map(|provider| consumers::RealConsumerBackend::new(Arc::clone(provider)))
            .unwrap_or_else(consumers::RealConsumerBackend::unavailable);
        let messages = admin_provider
            .as_ref()
            .map(|provider| messages::RealMessageBackend::new(Arc::clone(provider)))
            .unwrap_or_else(messages::RealMessageBackend::unavailable);
        let topics = admin_provider
            .as_ref()
            .cloned()
            .map(topics::RealTopicBackend::new)
            .unwrap_or_else(topics::RealTopicBackend::unavailable);
        let acl = admin_provider
            .as_ref()
            .cloned()
            .map(acl::AdminAclAdapter::new)
            .unwrap_or_else(acl::AdminAclAdapter::unavailable);
        let dlq = admin_provider
            .as_ref()
            .cloned()
            .map(dlq::RealDlqBackend::new)
            .unwrap_or_else(dlq::RealDlqBackend::unavailable);
        let topology = admin_provider
            .map(topology::RealTopologyBackend::new)
            .unwrap_or_else(topology::RealTopologyBackend::unavailable);
        let sessions = sessions::SessionService::new(Arc::clone(&store), Arc::clone(&auth), host_context.clone());
        let history_sampler: Arc<dyn HistorySampler> =
            sessions_history::ProtectedHistorySampler::new(Arc::clone(&sessions), dashboard.clone());
        let dashboard_broker = dashboard_broker::RealDashboardBrokerOperations::new(dashboard, brokers);
        let audit = audit::AuditService::new(Arc::clone(&store), Arc::clone(&auth));
        Self {
            backend: Arc::new(DesktopBackend {
                store,
                provider,
                auth,
                sessions: Arc::clone(&sessions),
                state: parking_lot::RwLock::new(GlobalConnectionState::default()),
                update_gate: tokio::sync::Mutex::new(()),
                history_context,
                monitor_context,
                host_context,
                history_store,
                history_sampler,
                monitor_store: Arc::clone(&monitor_store),
                history_lifecycle: parking_lot::Mutex::new(None),
                monitor_lifecycle: parking_lot::Mutex::new(None),
            }),
            runtime_bridge: Some(RuntimeBridge {
                context: runtime_context,
                #[cfg(test)]
                completion: None,
            }),
            audit: Some(audit),
            sessions: Some(sessions),
            monitors: Some(monitor_store),
            dashboard_broker,
            consumers,
            topics,
            messages,
            acl,
            dlq,
            topology,
        }
    }

    /// Creates the real store/auth/runtime pipeline with a deterministic no-network provider.
    #[cfg(test)]
    pub fn desktop_with_fake_provider(
        store: Arc<DesktopConfigStore>,
        auth: Arc<DesktopAuthState>,
        runtime_context: ChildServiceContext,
        history_context: ChildServiceContext,
        monitor_context: ChildServiceContext,
    ) -> Self {
        Self::desktop_inner(
            store,
            Arc::new(ProductFakeConnectionProvider),
            None,
            auth,
            runtime_context,
            history_context,
            monitor_context,
        )
    }

    #[cfg(test)]
    pub fn with_runtime_completion(mut self, completion: std::sync::mpsc::Sender<&'static str>) -> Self {
        if let Some(runtime) = self.runtime_bridge.as_mut() {
            runtime.completion = Some(completion);
        }
        self
    }

    /// Performs owned startup work.
    pub async fn bootstrap(&self) -> Result<StartupSnapshot, UiError> {
        let Some(runtime) = self.runtime_bridge.as_ref() else {
            return self.backend.bootstrap().await;
        };
        let backend = Arc::clone(&self.backend);
        let audit = self.audit.clone();
        runtime
            .run("gpui-bootstrap", async move {
                let result = backend.bootstrap().await;
                if result.is_ok()
                    && let Some(audit) = audit
                {
                    audit.recover_pending().await;
                }
                result
            })
            .await
    }

    /// Captures the login lifetime now and holds supplied credentials only in its owned call.
    pub fn authenticate(
        &self,
        username: &str,
        password: &str,
    ) -> ServiceFuture<'static, Result<SessionState, UiError>> {
        let backend = Arc::clone(&self.backend);
        let operation = self.accept_operation(
            self.connection_state().config.revision,
            AuditAction::LocalLogin,
            OperationResource::LocalSession,
        );
        let username = username.to_owned();
        let password = password.to_owned();
        let native = self.sessions.as_ref().map(|sessions| {
            (
                Arc::clone(sessions),
                sessions.capture_login(self.connection_state().config.revision),
            )
        });
        let services = self.clone();
        Box::pin(async move {
            services
                .run_mutation("gpui-authenticate", operation?, async move {
                    match native {
                        Some((sessions, expected)) => sessions.authenticate(expected, &username, &password).await,
                        None => backend.authenticate(&username, &password).await,
                    }
                })
                .await
        })
    }

    /// Revokes captured local access immediately; the returned application-owned work persists
    /// revocation and its audit result without touching a later replacement login.
    pub fn sign_out(&self) -> ServiceFuture<'static, Result<(), UiError>> {
        let backend = Arc::clone(&self.backend);
        let operation = self.accept_operation(
            self.connection_state().config.revision,
            AuditAction::LocalLogout,
            OperationResource::LocalSession,
        );
        let native = self
            .sessions
            .as_ref()
            .map(|sessions| (Arc::clone(sessions), sessions.end_local()));
        let (operation, capture_failure) = match operation {
            Ok(operation) => (operation, None),
            Err(error) => (None, Some(error)),
        };
        let services = self.clone();
        Box::pin(async move {
            services
                .run_owned_mutation("gpui-sign-out", operation, async move {
                    match native {
                        Some((sessions, captured)) => sessions.revoke_captured(captured).await,
                        None => backend.sign_out().await,
                    }?;
                    // Ending access must not depend on constructing an Audit context from a
                    // stale shell projection. Report that failure without inventing attribution.
                    capture_failure.map_or(Ok(()), Err)
                })
                .await
        })
    }

    /// Runs one mutation while publishing each observable ordering stage.
    pub async fn mutate_with_progress(
        &self,
        mutation: ConfigMutation,
        progress: tokio::sync::mpsc::UnboundedSender<ConfigUpdated>,
    ) -> Result<ConfigUpdate, UiError> {
        let backend = Arc::clone(&self.backend);
        if mutation == ConfigMutation::Reload {
            let work = async move { backend.mutate(mutation, progress, None).await };
            return match &self.runtime_bridge {
                Some(runtime) => runtime.run("gpui-config-reload", work).await,
                None => work.await,
            };
        }
        let operation = self.accept_operation(
            self.connection_state().config.revision,
            AuditAction::ConfigurationSaved,
            OperationResource::Configuration,
        )?;
        let context = operation.as_ref().map(|operation| operation.context.clone());
        if mutation == ConfigMutation::SetAuthEnabled(false) {
            // Preserve the existing local Login Security recovery path. It can disable an
            // unusable environment-backed login while retaining normal commit/audit ownership.
            return self
                .run_owned_mutation("gpui-config-mutation", operation, async move {
                    backend.mutate(mutation, progress, context).await
                })
                .await;
        }
        self.run_mutation("gpui-config-mutation", operation, async move {
            backend.mutate(mutation, progress, context).await
        })
        .await
    }

    /// Checks every configured NameServer without changing the selected endpoint.
    pub async fn check_all_nameservers(&self) -> Result<Vec<EndpointHealth>, UiError> {
        let backend = Arc::clone(&self.backend);
        self.run_protected_query("gpui-check-all-nameservers", async move {
            backend.check_all_nameservers().await
        })
        .await
    }

    /// Returns the current safe shell/config snapshot.
    pub fn connection_state(&self) -> GlobalConnectionState {
        self.backend.connection_state()
    }

    /// Opens the configuration location used by the startup error page.
    pub async fn open_config_location(&self) -> Result<(), UiError> {
        let Some(runtime) = self.runtime_bridge.as_ref() else {
            return self.backend.open_config_location().await;
        };
        let backend = Arc::clone(&self.backend);
        runtime
            .run("gpui-open-config-location", async move {
                backend.open_config_location().await
            })
            .await
    }
}

#[cfg(test)]
impl AppServices {
    /// Test services whose connection has this configuration.
    pub(crate) fn connected_for_test(connection: DesktopConfig) -> Self {
        Self {
            backend: Arc::new(InjectedBackend {
                startup: Arc::new(DefaultTestStartup),
                config: Arc::new(UnavailableTestConfig),
                auth: Arc::new(UnavailableTestAuth),
                connection,
            }),
            ..Self::default()
        }
    }
}

#[cfg(test)]
impl Default for AppServices {
    fn default() -> Self {
        Self::injected_for_test(
            Arc::new(DefaultTestStartup),
            Arc::new(UnavailableTestConfig),
            Arc::new(UnavailableTestAuth),
        )
    }
}

struct DesktopBackend {
    store: Arc<DesktopConfigStore>,
    provider: Arc<dyn ConnectionProvider>,
    auth: Arc<DesktopAuthState>,
    sessions: Arc<sessions::SessionService>,
    state: parking_lot::RwLock<GlobalConnectionState>,
    update_gate: tokio::sync::Mutex<()>,
    history_context: ChildServiceContext,
    monitor_context: ChildServiceContext,
    host_context: ChildServiceContext,
    history_store: Arc<HistoryStore>,
    history_sampler: Arc<dyn HistorySampler>,
    monitor_store: Arc<MonitorStore>,
    history_lifecycle: parking_lot::Mutex<Option<HistoryLifecycle>>,
    monitor_lifecycle: parking_lot::Mutex<Option<MonitorLifecycle>>,
}

impl DesktopBackend {
    async fn reconcile_foundations(
        &self,
        foundations: crate::infrastructure::config_store::FoundationFlags,
    ) -> Result<(), UiError> {
        let history_retention = HistoryRetention {
            max_points_per_series: foundations.history_max_points_per_series,
            max_series: foundations.history_max_series,
            max_total_points: foundations.history_max_total_points,
        };
        if foundations.history_enabled && foundations.history_interval_seconds > 0 {
            let existing = {
                let mut lifecycle = self.history_lifecycle.lock();
                if lifecycle.as_ref().is_some_and(|lifecycle| {
                    lifecycle.is_running()
                        && lifecycle.matches_settings(foundations.history_interval_seconds, history_retention)
                }) {
                    None
                } else {
                    lifecycle.take()
                }
            };
            if let Some(mut lifecycle) = existing
                && let Err(source) = lifecycle.stop().await
            {
                return Err(config_ui_error_with_summary(
                    source,
                    "The History lifecycle did not stop cleanly.",
                ));
            }
            if self.history_lifecycle.lock().is_none() {
                self.history_store.points().await.map_err(config_ui_error)?;
                let lifecycle = HistoryLifecycle::start(
                    &self.history_context,
                    foundations.history_interval_seconds,
                    history_retention,
                    Arc::clone(&self.history_store),
                    Arc::clone(&self.history_sampler),
                )
                .map_err(config_ui_error)?;
                if !lifecycle.is_started() {
                    return Err(UiError::new(
                        "The History lifecycle did not start.",
                        UiErrorCode::Configuration,
                        true,
                    ));
                }
                *self.history_lifecycle.lock() = Some(lifecycle);
            }
        } else {
            let lifecycle = self.history_lifecycle.lock().take();
            if let Some(mut lifecycle) = lifecycle
                && let Err(source) = lifecycle.stop().await
            {
                return Err(config_ui_error_with_summary(
                    source,
                    "The History lifecycle did not stop cleanly.",
                ));
            }
        }

        if foundations.monitor_enabled {
            let needs_start = self.monitor_lifecycle.lock().is_none();
            if needs_start {
                let scope = self.store.environment_snapshot().map_err(config_ui_error)?;
                self.monitor_store.snapshot(scope).await.map_err(config_ui_error)?;
                let lifecycle = MonitorLifecycle::start(&self.monitor_context, true).map_err(config_ui_error)?;
                if !lifecycle.is_started() {
                    return Err(UiError::new(
                        "The Monitor lifecycle did not start.",
                        UiErrorCode::Configuration,
                        true,
                    ));
                }
                *self.monitor_lifecycle.lock() = Some(lifecycle);
            }
        } else {
            let lifecycle = self.monitor_lifecycle.lock().take();
            if let Some(mut lifecycle) = lifecycle
                && !lifecycle.stop().await
            {
                return Err(UiError::new(
                    "The Monitor lifecycle did not stop before its deadline.",
                    UiErrorCode::Configuration,
                    true,
                ));
            }
        }
        Ok(())
    }

    async fn install_persisted(
        &self,
        config: DesktopConfig,
        progress: Option<&ConfigProgressSender>,
        route_transition: ConfigRouteTransition,
    ) -> Option<UiError> {
        // ConfigUpdated ordering: persisted shell summary, provider, invalidation/clear, read-only health.
        let changed_context = {
            let state = self.state.read();
            let mut previous = state.config.connection_snapshot();
            previous.revision = config.revision;
            previous != config.connection_snapshot()
                || state.config.auth.enabled != config.auth.enabled
                || state.environments.as_ref().map(|catalog| &catalog.active_id)
                    != self.store.environments().as_ref().map(|catalog| &catalog.active_id)
        };
        let revocation_warning = if changed_context && self.auth.session().is_authenticated() {
            let captured = self.sessions.end_local();
            self.sessions.revoke_captured(captured).await.err()
        } else {
            None
        };
        {
            let mut state = self.state.write();
            state.persisted(config.clone());
            state.environments = self.store.environments();
        }
        send_progress(
            progress,
            config.revision,
            ConfigUpdatePhase::Persisted,
            route_transition,
        );
        let session = self.provider.switch(config.connection_snapshot()).await;
        let warning = match session {
            Ok(session) => {
                self.state.write().provider_switched(session);
                None
            }
            Err(error) => {
                self.state.write().provider_failed();
                Some(provider_ui_error(error))
            }
        };
        send_progress(
            progress,
            config.revision,
            ConfigUpdatePhase::ProviderSwitched,
            route_transition,
        );
        self.state.write().invalidate_old_scope();
        send_progress(
            progress,
            config.revision,
            ConfigUpdatePhase::Invalidated,
            route_transition,
        );
        if warning.is_none()
            && let Ok(health) = self.provider.check_health().await
        {
            self.state.write().apply_health(health);
        }
        send_progress(
            progress,
            config.revision,
            ConfigUpdatePhase::HealthRefreshed,
            route_transition,
        );
        warning.or(revocation_warning)
    }

    async fn rollback_transport(
        &self,
        old: DesktopConfig,
        failed: UiError,
        progress: &ConfigProgressSender,
    ) -> Result<ConfigUpdate, UiError> {
        let current_revision = self.state.read().config.revision;
        let mut rollback = old;
        rollback.revision = current_revision;
        let rollback = self.store.save_next(rollback).await.map_err(config_ui_error)?;
        let warning = self
            .install_persisted(rollback.clone(), Some(progress), ConfigRouteTransition::None)
            .await;
        if warning.is_some() {
            return Err(UiError::new(
                "Transport update failed and the previous session could not be restored.",
                UiErrorCode::Connection,
                true,
            ));
        }
        send_progress(
            Some(progress),
            rollback.revision,
            ConfigUpdatePhase::RolledBack,
            ConfigRouteTransition::None,
        );
        Err(failed)
    }
}

impl ApplicationBackend for DesktopBackend {
    fn storage_setup_snapshot(&self) -> ServiceFuture<'_, Result<storage_setup::StorageSetupSnapshot, UiError>> {
        Box::pin(async move {
            Ok(storage_setup::StorageSetupSnapshot::from(
                self.store.storage_setup_snapshot().await,
            ))
        })
    }
    fn save_storage_engine(
        &self,
        engine: rocketmq_dashboard_storage::StorageEngine,
    ) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(async move { self.store.save_storage_engine(engine).await.map_err(config_ui_error) })
    }
    fn complete_workspace_setup(
        &self,
        action: storage_setup::WorkspaceSetupAction,
    ) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(async move {
            let _update = self.update_gate.lock().await;
            self.store
                .complete_workspace_setup(action)
                .await
                .map_err(config_ui_error)
        })
    }
    fn configuration_changes(
        &self,
    ) -> Option<tokio::sync::watch::Receiver<Option<crate::infrastructure::config_store::NativeConfigurationChange>>>
    {
        Some(self.store.configuration_changes())
    }
    fn refresh_authority_if_changed(
        &self,
        progress: ConfigProgressSender,
    ) -> ServiceFuture<'_, Result<Option<ConfigUpdate>, UiError>> {
        Box::pin(self.reload_peer_configuration(progress))
    }
    fn local_runtime_status(&self) -> ServiceFuture<'_, Result<local_storage::LocalRuntimeStatus, UiError>> {
        Box::pin(self.inspect_local_runtime())
    }
    fn bootstrap(&self) -> ServiceFuture<'_, Result<StartupSnapshot, UiError>> {
        Box::pin(async move {
            let config = self.store.load().await.map_err(config_ui_error)?;
            let observations = self.history_store.observations().await.map_err(config_ui_error)?;
            self.state.write().unassigned_history_points = observations
                .iter()
                .filter(|point| point.environment_id.is_none())
                .count();
            self.auth.validate_startup(&config.auth).map_err(auth_ui_error)?;
            if self
                .install_persisted(config.clone(), None, ConfigRouteTransition::None)
                .await
                .is_some()
            {
                self.state.write().session.status = AdminSessionStatus::Failed;
                tracing::warn!(
                    error_code = "connection_unavailable",
                    "initial Admin session is unavailable"
                );
            }
            self.reconcile_foundations(config.foundations).await?;
            self.sessions.start()?;
            Ok(StartupSnapshot {
                configuration_revision: config.revision,
                login_required: config.auth.enabled,
                has_valid_session: self.auth.session().is_authenticated(),
            })
        })
    }

    fn authenticate<'a>(
        &'a self,
        username: &'a str,
        password: &'a str,
    ) -> ServiceFuture<'a, Result<SessionState, UiError>> {
        Box::pin(self.sessions.authenticate(
            self.sessions.capture_login(self.state.read().config.revision),
            username,
            password,
        ))
    }

    fn sign_out(&self) -> ServiceFuture<'_, Result<(), UiError>> {
        let captured = self.sessions.end_local();
        Box::pin(self.sessions.revoke_captured(captured))
    }

    fn mutate(
        &self,
        mutation: ConfigMutation,
        progress: ConfigProgressSender,
        accepted_context: Option<OperationContext>,
    ) -> ServiceFuture<'_, Result<ConfigUpdate, UiError>> {
        Box::pin(async move {
            let _update = self.update_gate.lock().await;
            if mutation == ConfigMutation::Reload {
                let before_auth = self.state.read().config.auth.enabled;
                let config = self.store.load().await.map_err(config_ui_error)?;
                let route_transition = mutation.route_transition(before_auth, config.auth.enabled);
                let warning = self
                    .install_persisted(config.clone(), Some(&progress), route_transition)
                    .await;
                self.reconcile_foundations(config.foundations).await?;
                send_progress(
                    Some(&progress),
                    config.revision,
                    ConfigUpdatePhase::Completed,
                    route_transition,
                );
                return Ok(ConfigUpdate {
                    config,
                    connection_warning: warning,
                });
            }
            let old = self.state.read().config.clone();
            let context = if let Some(context) = accepted_context {
                context
            } else {
                let actor = self
                    .auth
                    .session()
                    .username()
                    .map(|username| OperationActor::LocalOperator {
                        username: username.to_owned(),
                    })
                    .unwrap_or(OperationActor::LocalDesktop);
                self.store
                    .operation_context(old.revision, actor, OperationResource::Configuration)
                    .map_err(config_ui_error)?
            };
            let environment_change = match &mutation {
                ConfigMutation::CreateEnvironment(name) => Some(EnvironmentChange::Create { name: name.clone() }),
                ConfigMutation::SwitchEnvironment(id) => Some(EnvironmentChange::Select { id: id.clone() }),
                _ => None,
            };
            if let Some(change) = environment_change {
                let saved = self
                    .store
                    .change_environment(change, context)
                    .await
                    .map_err(config_ui_error)?;
                let warning = self
                    .install_persisted(saved.clone(), Some(&progress), ConfigRouteTransition::None)
                    .await;
                self.reconcile_foundations(saved.foundations).await?;
                send_progress(
                    Some(&progress),
                    saved.revision,
                    ConfigUpdatePhase::Completed,
                    ConfigRouteTransition::None,
                );
                return Ok(ConfigUpdate {
                    config: saved,
                    connection_warning: warning,
                });
            }
            let mut next = old.clone();
            apply_mutation(&mut next, &mutation)?;
            let route_transition = mutation.route_transition(old.auth.enabled, next.auth.enabled);
            if matches!(
                mutation,
                ConfigMutation::SetAuthEnabled(true) | ConfigMutation::SetCredentialSource(_)
            ) {
                self.auth.validate_startup(&next.auth).map_err(auth_ui_error)?;
            }
            let saved = self
                .store
                .save_next_with_context(next, context)
                .await
                .map_err(config_ui_error)?;
            let warning = self
                .install_persisted(saved.clone(), Some(&progress), route_transition)
                .await;
            self.reconcile_foundations(saved.foundations).await?;
            if matches!(mutation, ConfigMutation::SaveTransport(_))
                && let Some(error) = warning
            {
                return self.rollback_transport(old, error, &progress).await;
            }
            if mutation == ConfigMutation::SetAuthEnabled(false) {
                let captured = self.sessions.end_local();
                self.sessions.revoke_captured(captured).await?;
            }
            send_progress(
                Some(&progress),
                saved.revision,
                ConfigUpdatePhase::Completed,
                route_transition,
            );
            Ok(ConfigUpdate {
                config: saved,
                connection_warning: warning,
            })
        })
    }

    fn check_all_nameservers(&self) -> ServiceFuture<'_, Result<Vec<EndpointHealth>, UiError>> {
        Box::pin(async move {
            let config = self.state.read().config.clone();
            let snapshots = config
                .nameservers
                .iter()
                .map(|endpoint| {
                    let mut snapshot = config.connection_snapshot();
                    snapshot.nameserver = Some(endpoint.clone());
                    snapshot.scope = ConnectionScope::NameServer;
                    snapshot.proxy = None;
                    snapshot
                })
                .collect();
            self.provider
                .check_endpoints(snapshots)
                .await
                .map_err(provider_ui_error)
        })
    }

    fn connection_state(&self) -> GlobalConnectionState {
        self.state.read().clone()
    }

    fn open_config_location(&self) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(async move {
            let path = self.store.path().to_path_buf();
            self.host_context
                .storage_io()
                .spawn_io("gpui-open-config-location", move || open_platform_location(&path))
                .await
                .map_err(|source| {
                    UiError::caused_by(
                        "Unable to open the configuration location.",
                        UiErrorCode::Configuration,
                        true,
                        source,
                    )
                })?
                .map_err(|source| {
                    UiError::caused_by(
                        "Unable to open the configuration location.",
                        UiErrorCode::Configuration,
                        true,
                        source,
                    )
                })
        })
    }
}

fn send_progress(
    progress: Option<&ConfigProgressSender>,
    revision: u64,
    phase: ConfigUpdatePhase,
    route_transition: ConfigRouteTransition,
) {
    if let Some(progress) = progress {
        let _ = progress.send(ConfigUpdated {
            revision,
            phase,
            route_transition,
        });
    }
}

fn open_platform_location(path: &Path) -> io::Result<()> {
    let existing = if path.exists() {
        path
    } else {
        path.parent().unwrap_or(path)
    };
    #[cfg(target_os = "windows")]
    let mut command = {
        let mut command = Command::new("explorer.exe");
        if path.exists() {
            command.arg(format!("/select,{}", existing.display()));
        } else {
            command.arg(existing);
        }
        command
    };
    #[cfg(target_os = "macos")]
    let mut command = {
        let mut command = Command::new("open");
        if path.exists() {
            command.arg("-R");
        }
        command.arg(existing);
        command
    };
    #[cfg(all(unix, not(target_os = "macos")))]
    let mut command = {
        let mut command = Command::new("xdg-open");
        command.arg(existing);
        command
    };
    let status = command.status()?;
    if status.success() {
        Ok(())
    } else {
        Err(io::Error::other("platform file browser returned a failure status"))
    }
}

/// Leaving the Proxy scope needs an endpoint that the queries can use.
fn require_nameserver(config: &DesktopConfig) -> Result<(), UiError> {
    if config.current_nameserver.is_some() {
        return Ok(());
    }
    Err(UiError::new(
        "NameServer fallback requires a selected NameServer endpoint.",
        UiErrorCode::Validation,
        false,
    ))
}

fn apply_mutation(config: &mut DesktopConfig, mutation: &ConfigMutation) -> Result<(), UiError> {
    let result = match mutation {
        ConfigMutation::SaveHistorySettings {
            expected_revision,
            settings,
        } => {
            if config.revision != *expected_revision {
                return Err(UiError::new(
                    "History settings changed after this draft was opened. Review the current settings, then explicitly keep the draft with the current revision or discard it.",
                    UiErrorCode::Configuration,
                    true,
                ));
            }
            settings.validate()?.apply(&mut config.foundations);
            Ok(())
        }
        ConfigMutation::AddNameServer(address) => add_endpoint(
            &mut config.nameservers,
            &mut config.current_nameserver,
            address,
            normalize_nameserver_address,
        ),
        ConfigMutation::SwitchNameServer(address) => switch_endpoint(
            &config.nameservers,
            &mut config.current_nameserver,
            address,
            normalize_nameserver_address,
        ),
        ConfigMutation::RemoveNameServer { address, replacement } => remove_endpoint(
            &mut config.nameservers,
            &mut config.current_nameserver,
            address,
            replacement.as_deref(),
            false,
            normalize_nameserver_address,
        ),
        ConfigMutation::SaveTransport(transport) => {
            config.transport = *transport;
            Ok(())
        }
        ConfigMutation::AddProxy(address) => add_endpoint(
            &mut config.proxies,
            &mut config.current_proxy,
            address,
            normalize_proxy_address,
        ),
        ConfigMutation::SwitchProxy(address) => {
            let result = switch_endpoint(
                &config.proxies,
                &mut config.current_proxy,
                address,
                normalize_proxy_address,
            );
            if result.is_ok() {
                config.scope = ConnectionScope::Proxy;
            }
            result
        }
        ConfigMutation::UseNameServer => {
            require_nameserver(config)?;
            config.scope = ConnectionScope::NameServer;
            Ok(())
        }
        ConfigMutation::RemoveProxy {
            address,
            replacement,
            fallback_to_nameserver,
        } => {
            if *fallback_to_nameserver {
                require_nameserver(config)?;
            }
            let result = remove_endpoint(
                &mut config.proxies,
                &mut config.current_proxy,
                address,
                replacement.as_deref(),
                *fallback_to_nameserver || config.scope != ConnectionScope::Proxy,
                normalize_proxy_address,
            );
            if result.is_ok() && *fallback_to_nameserver {
                config.scope = ConnectionScope::NameServer;
            }
            result
        }
        ConfigMutation::SetAuthEnabled(enabled) => {
            config.auth.enabled = *enabled;
            Ok(())
        }
        ConfigMutation::SetCredentialSource(source) => {
            config.auth.credential_source = *source;
            Ok(())
        }
        ConfigMutation::Reload | ConfigMutation::CreateEnvironment(_) | ConfigMutation::SwitchEnvironment(_) => Ok(()),
    };
    result.map_err(|source| {
        UiError::caused_by(
            "The requested configuration change is invalid.",
            UiErrorCode::Validation,
            false,
            source,
        )
    })
}

fn auth_ui_error(rejection: crate::infrastructure::auth_state::AuthRejection) -> UiError {
    use crate::infrastructure::auth_state::AuthRejection;

    match rejection {
        AuthRejection::MissingEnvironment { .. } => UiError::new(
            "Required environment-backed credentials are not configured.",
            UiErrorCode::Authentication,
            true,
        ),
        AuthRejection::Rejected => UiError::new(
            "The username or password was not accepted.",
            UiErrorCode::Authentication,
            false,
        ),
        AuthRejection::InvalidAdminCredential => UiError::new(
            "The environment-backed Admin credential is incomplete.",
            UiErrorCode::Authentication,
            true,
        ),
    }
}

fn config_ui_error(error: crate::infrastructure::config_store::ConfigStoreFailure) -> UiError {
    let summary = error.safe_summary();
    config_ui_error_with_summary(error, summary)
}

fn config_ui_error_with_summary(
    error: crate::infrastructure::config_store::ConfigStoreFailure,
    summary: &'static str,
) -> UiError {
    let retryable = error.is_retryable();
    match error.into_operational() {
        Some(source) => UiError::caused_by(summary, UiErrorCode::Configuration, retryable, source),
        None => UiError::new(summary, UiErrorCode::Configuration, retryable),
    }
}

fn provider_ui_error(error: ProviderFailure) -> UiError {
    let retryable = error.is_retryable();
    let summary = error.summary();
    let code = match error.code() {
        crate::infrastructure::admin_provider::ProviderFailureCode::Authentication => UiErrorCode::Authentication,
        crate::infrastructure::admin_provider::ProviderFailureCode::NotConfigured => UiErrorCode::Configuration,
        crate::infrastructure::admin_provider::ProviderFailureCode::Unavailable
        | crate::infrastructure::admin_provider::ProviderFailureCode::Cancelled
        | crate::infrastructure::admin_provider::ProviderFailureCode::StaleRevision
        | crate::infrastructure::admin_provider::ProviderFailureCode::Runtime => UiErrorCode::Connection,
    };
    match error.into_operational() {
        Some(source) => UiError::caused_by(summary, code, retryable, source),
        None => UiError::new(summary, code, retryable),
    }
}

/// Synchronous startup seam for focused tests.
#[cfg(test)]
pub(crate) trait TestStartup: Send + Sync {
    /// Returns the safe startup decision.
    fn bootstrap(&self) -> Result<StartupSnapshot, UiError>;
}

/// Synchronous configuration seam for focused tests.
#[cfg(test)]
pub(crate) trait TestConfig: Send + Sync {
    /// Opens the configuration location if supported.
    fn open_config_location(&self) -> Result<(), UiError>;
}

/// Synchronous authentication seam for focused tests.
#[cfg(test)]
pub(crate) trait TestAuth: Send + Sync {
    /// Authenticates without retaining supplied values.
    fn authenticate(&self, username: &str, password: &str) -> Result<SessionState, UiError>;
    /// Clears the local session.
    fn sign_out(&self) -> Result<(), UiError>;
}

#[cfg(test)]
struct InjectedBackend {
    startup: Arc<dyn TestStartup>,
    config: Arc<dyn TestConfig>,
    auth: Arc<dyn TestAuth>,
    connection: DesktopConfig,
}

#[cfg(test)]
impl ApplicationBackend for InjectedBackend {
    fn bootstrap(&self) -> ServiceFuture<'_, Result<StartupSnapshot, UiError>> {
        Box::pin(std::future::ready(self.startup.bootstrap()))
    }

    fn authenticate<'a>(
        &'a self,
        username: &'a str,
        password: &'a str,
    ) -> ServiceFuture<'a, Result<SessionState, UiError>> {
        Box::pin(std::future::ready(self.auth.authenticate(username, password)))
    }

    fn sign_out(&self) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(std::future::ready(self.auth.sign_out()))
    }

    fn mutate(
        &self,
        _mutation: ConfigMutation,
        _progress: ConfigProgressSender,
        _context: Option<OperationContext>,
    ) -> ServiceFuture<'_, Result<ConfigUpdate, UiError>> {
        Box::pin(std::future::ready(Err(test_capability_unavailable())))
    }

    fn check_all_nameservers(&self) -> ServiceFuture<'_, Result<Vec<EndpointHealth>, UiError>> {
        Box::pin(std::future::ready(Ok(Vec::new())))
    }

    fn connection_state(&self) -> GlobalConnectionState {
        GlobalConnectionState {
            config: self.connection.clone(),
            ..GlobalConnectionState::default()
        }
    }

    fn open_config_location(&self) -> ServiceFuture<'_, Result<(), UiError>> {
        Box::pin(std::future::ready(self.config.open_config_location()))
    }
}

#[cfg(test)]
struct DefaultTestStartup;

#[cfg(test)]
impl TestStartup for DefaultTestStartup {
    fn bootstrap(&self) -> Result<StartupSnapshot, UiError> {
        Ok(StartupSnapshot {
            configuration_revision: 0,
            login_required: false,
            has_valid_session: false,
        })
    }
}

/// Deterministic startup fake.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct FakeStartupService {
    result: Result<StartupSnapshot, UiError>,
}

#[cfg(test)]
impl FakeStartupService {
    /// Creates a successful fake.
    pub fn ready(snapshot: StartupSnapshot) -> Self {
        Self { result: Ok(snapshot) }
    }

    /// Creates a failing fake.
    pub fn failed(error: UiError) -> Self {
        Self { result: Err(error) }
    }
}

#[cfg(test)]
impl TestStartup for FakeStartupService {
    fn bootstrap(&self) -> Result<StartupSnapshot, UiError> {
        self.result.clone()
    }
}

/// Deterministic authentication fake.
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct FakeAuthService {
    result: Result<SessionState, UiError>,
}

#[cfg(test)]
impl FakeAuthService {
    /// Creates a successful fake.
    pub fn authenticated() -> Self {
        Self {
            result: Ok(SessionState::restored()),
        }
    }

    /// Creates a failing fake.
    pub fn failed(error: UiError) -> Self {
        Self { result: Err(error) }
    }
}

#[cfg(test)]
impl TestAuth for FakeAuthService {
    fn authenticate(&self, _username: &str, _password: &str) -> Result<SessionState, UiError> {
        self.result.clone()
    }

    fn sign_out(&self) -> Result<(), UiError> {
        Ok(())
    }
}

/// Test configuration seam with no host integration.
#[cfg(test)]
pub(crate) struct UnavailableTestConfig;

#[cfg(test)]
impl TestConfig for UnavailableTestConfig {
    fn open_config_location(&self) -> Result<(), UiError> {
        Err(test_capability_unavailable())
    }
}

/// Test authentication seam with no backing source.
#[cfg(test)]
struct UnavailableTestAuth;

#[cfg(test)]
impl TestAuth for UnavailableTestAuth {
    fn authenticate(&self, _username: &str, _password: &str) -> Result<SessionState, UiError> {
        Err(test_capability_unavailable())
    }

    fn sign_out(&self) -> Result<(), UiError> {
        Err(test_capability_unavailable())
    }
}

#[cfg(test)]
fn test_capability_unavailable() -> UiError {
    UiError::new(
        "The requested capability is not available in this delivery.",
        UiErrorCode::CapabilityUnavailable,
        false,
    )
}

#[cfg(test)]
#[path = "services/tests.rs"]
mod tests;
