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

//! Apply the same certificate and signing policies to each SDK client for an admin operation.

use rocketmq_client_rust::{AclClientRPCHook, ClientConfig, SessionCredentials, SigningAlgorithm};

use crate::core::security::{AdminCredentials, AdminSignatureAlgorithm};
use crate::core::{AdminError, AdminResult};

pub(crate) fn admin_acl_rpc_hook(credentials: &AdminCredentials) -> AclClientRPCHook {
    let algorithm = match credentials.signature_algorithm {
        AdminSignatureAlgorithm::HmacSha256 => SigningAlgorithm::HmacSha256,
        AdminSignatureAlgorithm::HmacSha1 => SigningAlgorithm::HmacSha1,
    };
    let session = match credentials.security_token() {
        Some(token) => SessionCredentials::with_token(credentials.access_key(), credentials.secret_key(), token),
        None => SessionCredentials::with_keys(credentials.access_key(), credentials.secret_key()),
    };
    AclClientRPCHook::with_signature_algorithm(session, algorithm)
}

pub(crate) fn require_verified_tls(config: &mut ClientConfig) -> AdminResult<()> {
    if !cfg!(feature = "tls") {
        return Err(AdminError::invalid_argument("tls", "verified TLS is required"));
    }
    // A host-wide properties file must not override this context's trust policy.
    config.tls_config.config_file.clear();
    config.set_tls_test_mode_enable(false);
    config.set_tls_client_auth_server(true);
    config.set_use_tls(true);
    Ok(())
}

#[cfg(feature = "client-adapter")]
mod command {
    use super::*;
    use rocketmq_error::Result as CanonicalResult;
    use std::future::Future;

    tokio::task_local! {
        static VERIFIED_TLS: ();
    }

    /// Require certificate-verified TLS for the command services polled by this future.
    ///
    /// The scope follows the future across worker threads. Independently spawned
    /// tasks do not inherit task locals. A service that creates a client after
    /// spawning must explicitly carry the command's policy across that boundary.
    ///
    /// # Errors
    /// Returns an error without polling the operation if TLS support is absent.
    /// Otherwise propagates the command's result.
    pub async fn with_verified_tls<T>(operation: impl Future<Output = CanonicalResult<T>>) -> CanonicalResult<T> {
        if !cfg!(feature = "tls") {
            return Err(crate::client_adapter::services::errors::admin_validation_failed(
                "tls",
                "verified TLS is required",
            ));
        }
        VERIFIED_TLS.scope((), operation).await
    }

    pub(crate) fn verified_tls_required() -> bool {
        VERIFIED_TLS.try_with(|()| ()).is_ok()
    }

    /// Capture the caller's requirement synchronously, before a diagnostic
    /// service is spawned. Polling the returned future may occur in another task.
    #[cfg(feature = "named-context")]
    pub(crate) fn inherit_verified_tls<F: Future>(operation: F) -> impl Future<Output = F::Output> {
        use futures::future::Either;

        if verified_tls_required() {
            Either::Left(VERIFIED_TLS.scope((), operation))
        } else {
            Either::Right(operation)
        }
    }

    pub(crate) fn configure_service_client(config: &mut ClientConfig) -> CanonicalResult<()> {
        if verified_tls_required() {
            require_verified_tls(config).map_err(AdminError::into_error)?;
        }
        Ok(())
    }
}

#[cfg(all(feature = "client-adapter", feature = "named-context"))]
pub(crate) use command::inherit_verified_tls;
#[cfg(feature = "client-adapter")]
pub use command::with_verified_tls;
#[cfg(feature = "client-adapter")]
pub(crate) use command::{configure_service_client, verified_tls_required};

#[cfg(not(feature = "client-adapter"))]
pub(crate) fn verified_tls_required() -> bool {
    false
}

#[cfg(all(test, feature = "client-adapter"))]
mod tests {
    use super::*;
    use crate::mutation_client_adapter::{create_mutation_client_runtime, MutationAdminBuilder};

    #[tokio::test]
    async fn verified_tls_rejects_mutation_builder_downgrades_before_connection() {
        let owner = rocketmq_runtime::RuntimeContext::from_current("admin-tls-configuration");
        let runtime = create_mutation_client_runtime(owner.service_context("client")).unwrap();
        let builder = MutationAdminBuilder::new(runtime.clone()).require_verified_tls();
        assert!(builder.use_tls(false).build_and_start().await.is_err());
        assert!(runtime.shutdown().await.is_healthy());
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn verified_tls_session_rejects_an_independent_trace_producer() {
        let owner = rocketmq_runtime::RuntimeContext::from_current("admin-tls-trace");
        let runtime = create_mutation_client_runtime(owner.service_context("client")).unwrap();
        let mut session = with_verified_tls(async {
            let client = rocketmq_client_rust::DefaultMQAdminExt::new(runtime.clone());
            Ok(crate::client_adapter::AdminSession::from_started(
                client,
                std::sync::Arc::new(crate::core::clock::SystemClock),
            ))
        })
        .await
        .unwrap();
        assert!(session.check_trace_support(false).is_ok());
        assert!(session.check_trace_support(true).is_err());
        session.shutdown().await;
        assert!(runtime.shutdown().await.is_healthy());
    }

    #[cfg(not(feature = "tls"))]
    #[tokio::test]
    async fn verified_tls_rejects_the_command_before_polling_without_support() {
        let mut polled = false;
        let result = with_verified_tls(async {
            polled = true;
            Ok(())
        })
        .await;
        assert!(result.is_err());
        assert!(!polled);
        assert!(require_verified_tls(&mut ClientConfig::default()).is_err());
    }

    #[cfg(feature = "tls")]
    #[tokio::test]
    async fn verified_tls_follows_only_the_current_command_across_yields() {
        let secured = with_verified_tls(async {
            tokio::task::yield_now().await;
            let mut config = ClientConfig::default();
            config.set_tls_test_mode_enable(true);
            config.set_tls_client_auth_server(false);
            config.tls_config.config_file = "implicit.properties".into();
            configure_service_client(&mut config)?;
            assert!(config.is_use_tls() && config.tls_config.enable);
            assert!(config.tls_config.config_file.is_empty());
            assert!(config.tls_config.client.auth_server && !config.tls_config.test_mode_enable);
            Ok(())
        });
        let ordinary = async {
            assert!(!verified_tls_required());
            let mut config = ClientConfig::default();
            configure_service_client(&mut config).unwrap();
            assert!(!config.is_use_tls());
        };
        let (result, ()) = tokio::join!(secured, ordinary);
        result.unwrap();
        assert!(!verified_tls_required());
    }
}
