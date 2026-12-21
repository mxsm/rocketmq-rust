// Copyright 2023 The RocketMQ Rust Authors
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

use rocketmq_admin_core::client_adapter::services::message::MessagePullEvent;
use std::sync::Arc;

use rocketmq_admin_core::client_adapter::services::error_view::with_aggregate_permission_check;
use rocketmq_admin_core::client_adapter::services::topic::TopicUpdateTracker;
use rocketmq_admin_core::client_adapter::AdminBuilder;
use rocketmq_admin_core::client_adapter::ClientRuntime;
use rocketmq_admin_core::core::security::AdminCredentials;
use rocketmq_admin_core::named_context::NamedContext;
use rocketmq_admin_core::read_client_adapter::DoctorRequest;
use rocketmq_protocol::code::request_code::RequestCode;

struct CommandContext {
    name: String,
    scope: DoctorRequest,
    requires_tls: bool,
}

#[derive(Clone)]
pub struct TuiAdminFacade {
    client_runtime: Arc<ClientRuntime>,
    context: Option<Arc<CommandContext>>,
    namesrv_addr: Option<String>,
    credentials: Option<AdminCredentials>,
    pub(crate) inspection: Option<crate::inspection::Prompt>,
    pub(crate) topic_update: Option<TopicUpdateTracker>,
}

impl std::fmt::Debug for TuiAdminFacade {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("TuiAdminFacade")
            .field("context_name", &self.context_name())
            .field("namesrv_configured", &self.namesrv_addr.is_some())
            .field("acl_configured", &self.acl_configured())
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone)]
pub struct MessagePullCapture {
    pub events: Vec<MessagePullEvent>,
    pub event_limit: usize,
    pub truncated: bool,
}

impl TuiAdminFacade {
    pub fn new(client_runtime: Arc<ClientRuntime>) -> Self {
        Self {
            client_runtime,
            context: None,
            namesrv_addr: None,
            credentials: None,
            inspection: None,
            topic_update: None,
        }
    }

    #[allow(dead_code)]
    pub fn with_namesrv_addr(client_runtime: Arc<ClientRuntime>, addr: impl Into<String>) -> Self {
        Self {
            namesrv_addr: Some(addr.into()),
            ..Self::new(client_runtime)
        }
    }

    pub(crate) fn with_credentials(mut self, credentials: Option<AdminCredentials>) -> Self {
        self.credentials = credentials;
        self
    }

    /// Install the verified selection and its credential snapshot together.
    /// An anonymous context also replaces any previous signing identity.
    pub(crate) fn with_verified_context(self, target: &NamedContext, credentials: Option<AdminCredentials>) -> Self {
        self.bind_context(
            CommandContext {
                name: target.name().to_owned(),
                scope: target.request().clone(),
                requires_tls: target.requires_tls(),
            },
            credentials,
        )
    }

    fn bind_context(mut self, context: CommandContext, credentials: Option<AdminCredentials>) -> Self {
        self.namesrv_addr = Some(context.scope.nameserver().to_owned());
        self.context = Some(Arc::new(context));
        self.credentials = credentials;
        self
    }

    #[cfg(test)]
    pub(crate) fn with_context(self, name: String, namesrv: String, credentials: Option<AdminCredentials>) -> Self {
        let scope = DoctorRequest::try_new(
            namesrv,
            "East".into(),
            "Orders".into(),
            [("master".into(), "broker.example.test:10911".into())].into(),
        )
        .unwrap();
        self.bind_context(
            CommandContext {
                name,
                scope,
                requires_tls: false,
            },
            credentials,
        )
    }

    pub(crate) fn context_name(&self) -> Option<&str> {
        self.context.as_ref().map(|context| context.name.as_str())
    }

    pub(crate) fn context_scope(&self) -> Option<&DoctorRequest> {
        self.context.as_ref().map(|context| &context.scope)
    }

    pub(crate) async fn run_diagnostic(
        &self,
        task: rocketmq_admin_core::diagnostics::Task,
    ) -> rocketmq_error::Result<rocketmq_admin_core::diagnostics::Report> {
        let ctx = self
            .context
            .as_ref()
            .ok_or_else(|| crate::errors::argument_invalid("missing named context"))?;
        let target = rocketmq_admin_core::diagnostics::Target::verified(
            &ctx.name,
            &ctx.scope,
            ctx.requires_tls,
            self.credentials.clone(),
        );
        // The command worker owns cancellation and drains the per-execution client runtime.
        Ok(target
            .run_observed(
                self.client_runtime(),
                task,
                std::future::pending(),
                crate::inspection::Observer(self.inspection.clone()),
            )
            .await)
    }

    pub(crate) fn requires_tls(&self) -> bool {
        self.context.as_ref().is_some_and(|context| context.requires_tls)
    }

    pub(crate) fn acl_configured(&self) -> bool {
        self.credentials.is_some()
    }

    // A diagnostic uses a producer independently of the discovery client.
    // A named context (even anonymous) must not inherit a producer address.
    fn diagnostic_namesrv(&self) -> rocketmq_error::Result<Option<&str>> {
        if self.context.is_none() && !self.acl_configured() {
            return Ok(None);
        }
        self.namesrv_addr()
            .map(str::trim)
            .filter(|addr| !addr.is_empty())
            .map(Some)
            .ok_or_else(|| crate::errors::argument_invalid("select a NameServer before a signed send diagnostic"))
    }

    fn signed_aggregate<T>(
        &self,
        codes: &'static [RequestCode],
        operation: impl std::future::Future<Output = rocketmq_error::Result<T>>,
    ) -> impl std::future::Future<Output = rocketmq_error::Result<T>> {
        // Box before building the wrapper. In debug builds the dispatcher
        // reserves stack slots for every command, including unselected ones.
        let observe = self.acl_configured() && !codes.is_empty();
        let operation = Box::pin(operation);
        async move {
            if observe {
                with_aggregate_permission_check(codes, operation).await
            } else {
                operation.await
            }
        }
    }

    // Service configuration contains raw credentials even when Debug on
    // the original server config would hide them. Only change display copies.
    fn redact_config_value<V: From<&'static str>>(&self, key: &str, value: &mut V) {
        if self.acl_configured()
            && matches!(
                key,
                "initAuthenticationUser"
                    | "innerClientAuthenticationCredentials"
                    | "tls.server.keyPassword"
                    | "tls.client.keyPassword"
                    | "tlsServerKeyPassword"
                    | "tlsClientKeyPassword"
            )
        {
            *value = "<redacted>".into();
        }
    }

    fn redact_config_map<K: AsRef<str>, V: From<&'static str>>(
        &self,
        properties: &mut std::collections::HashMap<K, V>,
    ) {
        if self.acl_configured() {
            for (key, value) in properties {
                self.redact_config_value(key.as_ref(), value);
            }
        }
    }

    // Broker user records serialize passwords even though their Debug
    // representation is redacted. Scrub them before creating any result view.
    fn redact_users(&self, users: &mut [rocketmq_protocol::protocol::body::user_info::UserInfo]) {
        if self.acl_configured() {
            for user in users.iter_mut() {
                user.password = None;
            }
            self.redact_principals(users.iter_mut().filter_map(|user| user.username.as_mut()));
        }
    }

    fn redact_principals<'a, S>(&self, values: impl Iterator<Item = &'a mut S>)
    where
        S: AsRef<str> + From<&'static str> + 'a,
    {
        if let Some(credentials) = &self.credentials {
            for value in values {
                if credentials.is_current_principal(value.as_ref()) {
                    *value = "<redacted>".into();
                }
            }
        }
    }

    fn redact_copy<'a, S>(
        &self,
        names: impl Iterator<Item = &'a mut S>,
        failures: &mut [rocketmq_admin_core::client_adapter::services::auth::AuthOperationFailure],
    ) where
        S: AsRef<str> + From<&'static str> + 'a,
    {
        self.redact_principals(names);
        if self.acl_configured() {
            // Copy failures include the account in the operation text.
            // Keep the typed code and per-broker result without parsing prose.
            for failure in failures {
                failure.error.clone_from(&failure.error_code);
            }
        }
    }

    pub(crate) fn principal_label<'a>(&self, value: &'a str) -> &'a str {
        if self
            .credentials
            .as_ref()
            .is_some_and(|credentials| credentials.is_current_principal(value.trim()))
        {
            "<redacted>"
        } else {
            value
        }
    }

    pub fn set_namesrv_addr(&mut self, addr: Option<String>) {
        if self.context.is_none() {
            self.namesrv_addr = addr.map(|addr| addr.trim().to_string()).filter(|addr| !addr.is_empty());
        }
    }

    pub fn namesrv_addr(&self) -> Option<&str> {
        self.namesrv_addr.as_deref()
    }

    #[allow(dead_code)]
    pub fn admin_builder(&self) -> AdminBuilder {
        let builder = AdminBuilder::new(Arc::clone(&self.client_runtime));
        let builder = if self.requires_tls() {
            builder.require_verified_tls()
        } else {
            builder
        };
        let builder = match &self.credentials {
            Some(credentials) => builder.credentials(credentials.clone()),
            None => builder,
        };
        match &self.namesrv_addr {
            Some(addr) => builder.namesrv_addr(addr),
            None => builder,
        }
    }

    pub(crate) fn client_runtime(&self) -> Arc<ClientRuntime> {
        Arc::clone(&self.client_runtime)
    }

    pub(crate) fn with_client_runtime(&self, client_runtime: Arc<ClientRuntime>) -> Self {
        Self {
            client_runtime,
            ..self.clone()
        }
    }
}

#[cfg(test)]
pub(crate) fn test_client_runtime() -> Arc<ClientRuntime> {
    use std::sync::LazyLock;

    use rocketmq_admin_core::client_adapter::ClientRuntimeConfig;
    use rocketmq_admin_core::client_adapter::TelemetryHandle;
    use rocketmq_runtime::RuntimeOwner;

    static OWNER: LazyLock<RuntimeOwner> = LazyLock::new(|| {
        // Commands run on these workers, so they get the stacks the application gives them.
        let mut config = crate::admin_tui_runtime_config();
        config.thread_name = "rocketmq-admin-tui-test".to_string();
        RuntimeOwner::plan(config)
            .expect("runtime configuration is valid")
            .build()
            .expect("admin TUI test runtime should start")
    });

    ClientRuntime::try_new(
        OWNER.root_context().component("client"),
        ClientRuntimeConfig::default(),
        TelemetryHandle::noop(),
    )
    .expect("admin TUI test client runtime should be valid")
}

#[cfg(feature = "agent-control")]
pub(crate) mod domain;
mod operations;
#[cfg(feature = "agent-control")]
pub(crate) mod proposal;
pub(crate) mod supervised;

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "tls"))]
mod transport_tests;
