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

//! Internal session builder for Client-backed command services.

use std::ops::Deref;
use std::ops::DerefMut;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_client_rust::ClientRuntime;
use rocketmq_client_rust::DefaultMQAdminExt;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_transport::api::RPCHook;

use crate::client_adapter::lifecycle::AdminSession;
use crate::client_adapter::security::rpc_hook_from_credentials;
use crate::core::clock::SystemClock;
use crate::core::security::AdminCredentials;
use rocketmq_error::Result as CanonicalResult;

#[derive(Clone, Default)]
pub(crate) struct AdminBuilder {
    client_runtime: Option<Arc<ClientRuntime>>,
    namesrv_addr: Option<String>,
    timeout_millis: Option<u64>,
    vip_channel_enabled: Option<bool>,
    rpc_hook: Option<Arc<dyn RPCHook>>,
}

impl std::fmt::Debug for AdminBuilder {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AdminBuilder")
            .field("client_runtime", &self.client_runtime.is_some())
            .field("namesrv_addr", &self.namesrv_addr.as_ref().map(|_| "[REDACTED]"))
            .field("timeout_millis", &self.timeout_millis)
            .field("rpc_hook", &self.rpc_hook.is_some())
            .finish()
    }
}

impl AdminBuilder {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn namesrv_addr(mut self, addr: impl Into<String>) -> Self {
        self.namesrv_addr = Some(addr.into());
        self
    }

    pub(crate) fn client_runtime(mut self, client_runtime: Arc<ClientRuntime>) -> Self {
        self.client_runtime = Some(client_runtime);
        self
    }

    pub(crate) fn timeout_millis(mut self, timeout: u64) -> Self {
        self.timeout_millis = Some(timeout);
        self
    }

    pub(crate) fn vip_channel_enabled(mut self, enabled: bool) -> Self {
        self.vip_channel_enabled = Some(enabled);
        self
    }

    pub(crate) fn rpc_hook(mut self, hook: Arc<dyn RPCHook>) -> Self {
        self.rpc_hook = Some(hook);
        self
    }

    pub(super) fn wrap_rpc_hook(mut self, wrap: impl FnOnce(Option<Arc<dyn RPCHook>>) -> Arc<dyn RPCHook>) -> Self {
        self.rpc_hook = Some(wrap(self.rpc_hook.take()));
        self
    }

    pub(crate) fn credentials(self, credentials: AdminCredentials) -> Self {
        self.rpc_hook(rpc_hook_from_credentials(&credentials))
    }

    pub(crate) async fn build_and_start(self) -> CanonicalResult<ServiceAdminSession> {
        let client_runtime = self.client_runtime.ok_or_else(|| {
            crate::client_adapter::services::errors::admin_validation_failed(
                "clientRuntime",
                "AdminBuilder requires an explicit ClientRuntime",
            )
        })?;
        let timeout = self.timeout_millis.map(Duration::from_millis);
        let hook = super::operator::guard_hook(self.rpc_hook);
        let request_signing_hook = hook.clone();
        let mut admin = match (hook, timeout) {
            (Some(hook), Some(timeout)) => DefaultMQAdminExt::with_rpc_hook_and_timeout(client_runtime, hook, timeout),
            (Some(hook), None) => DefaultMQAdminExt::with_rpc_hook(client_runtime, hook),
            (None, Some(timeout)) => DefaultMQAdminExt::with_timeout(client_runtime, timeout),
            (None, None) => DefaultMQAdminExt::new(client_runtime),
        };

        let runtime = admin.client_runtime();
        if let Some(addr) = self.namesrv_addr.as_deref().or_else(|| runtime.default_namesrv_addr()) {
            admin.set_namesrv_addr(addr);
        }

        let instance_name = format!("tools-{}", current_millis());
        let client_config = admin.client_config_mut();
        client_config.set_instance_name(instance_name.into());
        if super::operator::active() {
            client_config.set_vip_channel_enabled(false);
        } else if let Some(enabled) = self.vip_channel_enabled {
            client_config.set_vip_channel_enabled(enabled);
        }
        crate::admin_transport::configure_service_client(client_config)?;

        admin
            .start()
            .await
            .map_err(crate::IntoCanonicalError::into_canonical_error)?;
        let mut session = AdminSession::from_started(admin, Arc::new(SystemClock));
        session.request_signing_hook = request_signing_hook;
        Ok(ServiceAdminSession { session })
    }
}

pub(super) fn admin_builder_with_credentials(
    builder: AdminBuilder,
    credentials: Option<AdminCredentials>,
    client_runtime: Arc<ClientRuntime>,
) -> AdminBuilder {
    let builder = builder.client_runtime(client_runtime);
    match credentials {
        Some(credentials) => builder.credentials(credentials),
        None => builder,
    }
}

/// Private bridge for command services that still call SDK operations.
///
/// The wrapper keeps the SDK handle inaccessible to external consumers while
/// routing all lifecycle ownership through the canonical [`AdminSession`].
#[must_use = "a started admin session must be explicitly shut down"]
pub(crate) struct ServiceAdminSession {
    session: AdminSession,
}

impl ServiceAdminSession {
    pub(crate) fn from_started(admin: DefaultMQAdminExt) -> Self {
        Self {
            session: AdminSession::from_started(admin, Arc::new(SystemClock)),
        }
    }

    pub(crate) async fn shutdown(&mut self) {
        self.session.shutdown().await;
    }
}

impl Deref for ServiceAdminSession {
    type Target = DefaultMQAdminExt;

    fn deref(&self) -> &Self::Target {
        self.session.client()
    }
}

impl DerefMut for ServiceAdminSession {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.session.client_mut()
    }
}

#[cfg(test)]
mod tests {
    use super::AdminBuilder;

    #[test]
    fn builder_owns_command_session_configuration() {
        let builder = AdminBuilder::new().namesrv_addr("127.0.0.1:9876").timeout_millis(5_000);

        assert_eq!(builder.namesrv_addr.as_deref(), Some("127.0.0.1:9876"));
        assert_eq!(builder.timeout_millis, Some(5_000));
        assert!(!format!("{builder:?}").contains("127.0.0.1:9876"));
    }
}
