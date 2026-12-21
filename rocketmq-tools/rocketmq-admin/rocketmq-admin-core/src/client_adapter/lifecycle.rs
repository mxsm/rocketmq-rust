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

//! Client lifecycle adapter for an opaque admin session.

#[cfg(feature = "client-adapter")]
use std::ops::Deref;
#[cfg(feature = "client-adapter")]
use std::ops::DerefMut;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_client_rust::AclClientRPCHook;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_client_rust::SessionCredentials;
use rocketmq_client_rust::SigningAlgorithm;

pub use rocketmq_client_rust::ClientRuntime;
#[cfg(feature = "client-adapter")]
pub use rocketmq_client_rust::ClientRuntimeConfig;
#[cfg(feature = "client-adapter")]
pub use rocketmq_client_rust::TelemetryHandle;

use crate::core::clock::Clock;
use crate::core::security::AdminCredentials;
use crate::core::AdminError;
use crate::core::AdminResult;

/// Builds an SDK-backed admin session within an explicitly owned client runtime.
#[derive(Clone)]
pub struct AdminBuilder {
    client_runtime: Arc<ClientRuntime>,
    config: crate::core::admin::AdminBuilder,
    credentials: Option<AdminCredentials>,
    require_verified_tls: bool,
}

impl std::fmt::Debug for AdminBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AdminBuilder")
            .field("client_runtime", &"explicit")
            .field("config", &self.config)
            .finish()
    }
}

impl AdminBuilder {
    pub fn new(client_runtime: Arc<ClientRuntime>) -> Self {
        Self {
            client_runtime,
            config: crate::core::admin::AdminBuilder::new(),
            credentials: None,
            require_verified_tls: false,
        }
    }

    pub(crate) fn configured_nameserver(&self) -> Option<&str> {
        self.config
            .configured_namesrv_addr()
            .or_else(|| self.client_runtime.default_namesrv_addr())
    }

    pub fn namesrv_addr(mut self, addr: impl Into<String>) -> Self {
        self.config = self.config.namesrv_addr(addr);
        self
    }

    pub fn admin_group(mut self, group: impl Into<String>) -> Self {
        self.config = self.config.admin_group(group);
        self
    }

    pub fn instance_name(mut self, name: impl Into<String>) -> Self {
        self.config = self.config.instance_name(name);
        self
    }

    pub fn timeout_millis(mut self, timeout_millis: u64) -> Self {
        self.config = self.config.timeout_millis(timeout_millis);
        self
    }

    pub fn unit_name(mut self, name: impl Into<String>) -> Self {
        self.config = self.config.unit_name(name);
        self
    }

    pub fn vip_channel_enabled(mut self, enabled: bool) -> Self {
        self.config = self.config.vip_channel_enabled(enabled);
        self
    }

    pub fn use_tls(mut self, use_tls: bool) -> Self {
        self.config = self.config.use_tls(use_tls);
        self
    }

    /// Require verified TLS even if a later configuration step attempts to disable it.
    /// Test sends that enable an independent SDK trace dispatcher are rejected.
    pub fn require_verified_tls(mut self) -> Self {
        self.require_verified_tls = true;
        self.use_tls(true)
    }

    pub fn clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.config = self.config.clock(clock);
        self
    }

    /// Configures request signing for the isolated mutation identity.
    pub fn credentials(mut self, credentials: AdminCredentials) -> Self {
        self.credentials = Some(credentials);
        self
    }
}

#[must_use = "a started admin session must be explicitly shut down"]
pub struct AdminSession {
    pub(crate) request_signing_hook: Option<Arc<dyn rocketmq_transport::api::RPCHook>>,
    pub(crate) inner: DefaultMQAdminExt,
    client_runtime: Arc<ClientRuntime>,
    pub(crate) clock: Arc<dyn Clock>,
    verified_tls: bool,
    closed: bool,
}

impl AdminSession {
    #[cfg(any(feature = "client-adapter", test))]
    pub(crate) fn from_started(inner: DefaultMQAdminExt, clock: Arc<dyn Clock>) -> Self {
        let client_runtime = inner.client_runtime();
        Self {
            request_signing_hook: None,
            inner,
            client_runtime,
            clock,
            verified_tls: crate::admin_transport::verified_tls_required(),
            closed: false,
        }
    }

    #[cfg(feature = "client-adapter")]
    pub(crate) fn client(&self) -> &DefaultMQAdminExt {
        &self.inner
    }

    #[cfg(feature = "client-adapter")]
    pub(crate) fn client_mut(&mut self) -> &mut DefaultMQAdminExt {
        &mut self.inner
    }

    pub async fn shutdown(&mut self) {
        if !self.closed {
            self.inner.shutdown().await;
            self.closed = true;
        }
    }

    pub fn is_closed(&self) -> bool {
        self.closed
    }

    pub fn client_runtime(&self) -> Arc<ClientRuntime> {
        Arc::clone(&self.client_runtime)
    }

    #[cfg(feature = "client-adapter")]
    pub async fn probe_name_server(&self, name_server: &str) -> AdminResult<()> {
        self.ensure_open()?;
        use rocketmq_client_rust::RouteAdmin as _;
        self.inner
            .probe_name_server(name_server.into())
            .await
            .map_err(|source| promote_to_admin_error("probe_name_server", source))
    }

    pub(crate) fn check_trace_support(&self, trace_enabled: bool) -> AdminResult<()> {
        // The SDK trace dispatcher builds another producer with only the TLS
        // switch, losing the certificate policy. Reject before route discovery.
        if self.verified_tls && trace_enabled {
            return Err(AdminError::invalid_argument(
                "traceEnabled",
                "message tracing cannot enforce verified TLS",
            ));
        }
        Ok(())
    }

    pub(crate) fn ensure_open(&self) -> AdminResult<()> {
        if self.closed {
            Err(AdminError::session_closed())
        } else {
            Ok(())
        }
    }
}

impl Drop for AdminSession {
    fn drop(&mut self) {
        if !self.closed {
            tracing::warn!("admin session dropped before explicit shutdown");
        }
    }
}

#[must_use = "the guard owns a live admin session; call shutdown when the workflow completes"]
#[cfg(feature = "client-adapter")]
pub struct AdminGuard {
    session: Option<AdminSession>,
}

#[cfg(feature = "client-adapter")]
impl AdminGuard {
    pub(crate) fn new(session: AdminSession) -> Self {
        Self { session: Some(session) }
    }

    pub async fn shutdown(mut self) {
        if let Some(mut session) = self.session.take() {
            session.shutdown().await;
        }
    }

    /// Returns the live admin session.
    ///
    /// # Panics
    ///
    /// Panics only if the internal session has already been consumed. Public
    /// APIs consume the guard together with the session, so this state cannot
    /// be observed through safe code.
    pub fn inner(&self) -> &AdminSession {
        self.session.as_ref().expect("AdminGuard already consumed")
    }

    /// Returns the live admin session mutably.
    ///
    /// # Panics
    ///
    /// Panics only if the internal session has already been consumed. Public
    /// APIs consume the guard together with the session, so this state cannot
    /// be observed through safe code.
    pub fn inner_mut(&mut self) -> &mut AdminSession {
        self.session.as_mut().expect("AdminGuard already consumed")
    }
}

#[cfg(feature = "client-adapter")]
impl Deref for AdminGuard {
    type Target = AdminSession;

    fn deref(&self) -> &Self::Target {
        self.inner()
    }
}

#[cfg(feature = "client-adapter")]
impl DerefMut for AdminGuard {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.inner_mut()
    }
}

impl AdminBuilder {
    pub async fn build_and_start(self) -> AdminResult<AdminSession> {
        let hook = self
            .credentials
            .as_ref()
            .map(|credentials| Arc::new(admin_acl_rpc_hook(credentials)) as Arc<dyn rocketmq_transport::api::RPCHook>);
        self.start_with_hook(hook).await
    }

    #[cfg(feature = "client-adapter")]
    pub(crate) async fn start_topic_review(
        self,
        tracker: &crate::client_adapter::services::topic::TopicUpdateTracker,
    ) -> AdminResult<AdminSession> {
        let hook = tracker.hook(self.credentials.as_ref());
        self.start_with_hook(Some(hook)).await
    }

    async fn start_with_hook(
        self,
        request_signing_hook: Option<Arc<dyn rocketmq_transport::api::RPCHook>>,
    ) -> AdminResult<AdminSession> {
        let client_runtime = &self.client_runtime;
        let config = &self.config;
        let clock = config.configured_clock();
        let now_millis = clock.now_millis();
        let admin_group = config
            .configured_admin_group()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("tools-admin-{now_millis}"));
        let timeout = Duration::from_millis(config.configured_timeout_millis());
        let mut admin = match request_signing_hook.clone() {
            Some(hook) => DefaultMQAdminExt::with_admin_ext_group_rpc_hook_and_timeout(
                Arc::clone(client_runtime),
                admin_group,
                hook,
                timeout,
            ),
            None => {
                DefaultMQAdminExt::with_admin_ext_group_and_timeout(Arc::clone(client_runtime), admin_group, timeout)
            }
        };
        if let Some(namesrv_addr) = self.configured_nameserver() {
            admin.set_namesrv_addr(namesrv_addr);
        }

        let instance_name = config
            .configured_instance_name()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("tools-{now_millis}"));
        let client_config = admin.client_config_mut();
        client_config.set_instance_name(instance_name.into());
        client_config.set_vip_channel_enabled(config.configured_vip_channel_enabled());
        if let Some(unit_name) = config.configured_unit_name() {
            client_config.set_unit_name(unit_name.into());
        }
        if self.require_verified_tls && !config.configured_use_tls() {
            return Err(AdminError::invalid_argument("tls", "verified TLS is required"));
        }
        let verified_tls = self.require_verified_tls || crate::admin_transport::verified_tls_required();
        if verified_tls {
            crate::admin_transport::require_verified_tls(client_config)?;
        } else {
            admin.set_use_tls(config.configured_use_tls());
        }
        admin
            .start()
            .await
            .map_err(|source| promote_to_admin_error("start_admin_session", source))?;

        Ok(AdminSession {
            request_signing_hook,
            inner: admin,
            client_runtime: self.client_runtime,
            clock,
            verified_tls,
            closed: false,
        })
    }

    #[cfg(feature = "client-adapter")]
    pub async fn build_with_guard(self) -> AdminResult<AdminGuard> {
        self.build_and_start().await.map(AdminGuard::new)
    }
}

fn admin_acl_rpc_hook(credentials: &AdminCredentials) -> AclClientRPCHook {
    let credentials = match credentials.security_token() {
        Some(security_token) => {
            SessionCredentials::with_token(credentials.access_key(), credentials.secret_key(), security_token)
        }
        None => SessionCredentials::with_keys(credentials.access_key(), credentials.secret_key()),
    };
    AclClientRPCHook::with_signature_algorithm(credentials, SigningAlgorithm::HmacSha256)
}

/// Promotes a failure while preserving canonical metadata and typed sources.
///
/// The operation name labels the Admin error without replacing canonical context.
fn promote_to_admin_error(operation_name: &'static str, source: impl crate::IntoCanonicalError) -> AdminError {
    AdminError::from_error(operation_name, source.into_canonical_error())
}

#[cfg(all(test, feature = "client-adapter"))]
mod tests {
    use rocketmq_runtime::{RuntimeConfig, RuntimeOwner};

    use super::{AdminBuilder, ClientRuntime, ClientRuntimeConfig, TelemetryHandle};

    #[test]
    fn session_address_is_local_to_the_request_then_the_invocation() {
        let owner = RuntimeOwner::plan(RuntimeConfig::default()).unwrap().build().unwrap();
        let runtime = ClientRuntime::try_new(
            owner.root_context().component("admin"),
            ClientRuntimeConfig::default(),
            TelemetryHandle::noop(),
        )
        .unwrap();
        let scoped = runtime.with_default_namesrv_addr("127.0.0.1:9876".into());
        let builder = AdminBuilder::new(scoped);
        let explicit = builder.clone().namesrv_addr("127.0.0.1:9877");
        assert_eq!(explicit.configured_nameserver(), Some("127.0.0.1:9877"));
        assert_eq!(builder.configured_nameserver(), Some("127.0.0.1:9876"));
        assert_eq!(AdminBuilder::new(runtime.clone()).configured_nameserver(), None);
        assert!(owner.block_on(runtime.shutdown()).is_healthy());
        assert!(owner.shutdown_runtime_blocking().unwrap().is_healthy());
    }
}
