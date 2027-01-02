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

//! Authentication Factory Implementation
//!
//! The factory caches the default authentication provider by configuration name.
//! Each call to `get_metadata_manager` creates a new manager from the supplied providers.
//!
//! # Example
//!
//! ```rust,no_run
//! use rocketmq_auth::{AuthConfig, AuthServiceResult, AuthenticationFactory};
//!
//! async fn from_command(command: &rocketmq_protocol::RemotingCommand) -> AuthServiceResult<()> {
//!     let config = AuthConfig::default();
//!     let _provider = AuthenticationFactory::get_provider(&config).await?;
//!     let _context = AuthenticationFactory::new_context_from_command(&config, command).await?;
//!     Ok(())
//! }
//! ```

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::OnceLock;

use rocketmq_protocol::protocol::remoting_command::RemotingCommand;

use crate::authentication::context::default_authentication_context::DefaultAuthenticationContext;
use crate::authentication::evaluator::AuthenticationEvaluator;
use crate::authentication::manager::AuthenticationMetadataManagerImpl;
use crate::authentication::provider::AuthenticationMetadataProvider;
use crate::authentication::provider::AuthenticationProvider;
use crate::authentication::provider::DefaultAuthenticationProvider;
use crate::authentication::provider::LocalAuthenticationMetadataProvider;
use crate::authentication::strategy::AuthenticationStrategy;
use crate::authentication::strategy::StatefulAuthenticationStrategy;
use crate::authentication::strategy::StatelessAuthenticationStrategy;
use crate::authorization::metadata_provider::AuthorizationMetadataProvider;
use crate::config::AuthConfig;
use crate::AuthFailureKind;
use crate::AuthOperation;
use crate::AuthServiceError;
use crate::AuthServiceResult;

/// Global instance cache for authentication components
///
/// Thread-safe singleton cache using double-checked locking pattern.
/// Keys are formatted as "{PREFIX}_{config_name}" to avoid collisions.
static INSTANCE_CACHE: OnceLock<Mutex<HashMap<String, Arc<dyn Any + Send + Sync>>>> = OnceLock::new();

/// Prefix for provider cache keys
const PROVIDER_PREFIX: &str = "PROVIDER_";

/// Prefix for metadata provider cache keys
const METADATA_PROVIDER_PREFIX: &str = "METADATA_PROVIDER_";

/// Prefix for evaluator cache keys
const EVALUATOR_PREFIX: &str = "EVALUATOR_";

/// Authentication factory for creating and managing authentication components
///
/// Calls without an injected registry retain the legacy cache by config name.
/// An injected [`crate::ProviderRegistry`] always binds an independent strategy
/// and evaluator to that runtime's metadata, generation, and admission owner.
///
/// # Thread Safety
///
/// All methods are thread-safe and can be called concurrently from multiple threads.
/// The factory uses `OnceLock` and `Mutex` to ensure safe concurrent access.
pub struct AuthenticationFactory;

struct BoundAuthenticationStrategy {
    strategy: Box<dyn AuthenticationStrategy>,
    admission: Arc<crate::provider_owner::ProviderAdmission>,
}

impl AuthenticationStrategy for BoundAuthenticationStrategy {
    fn authenticate<'a>(&'a self, context: &'a dyn crate::AuthenticationContext) -> crate::AuthenticationFuture<'a> {
        Box::pin(async move {
            let _operation = self.admission.enter()?;
            self.strategy.authenticate(context).await
        })
    }
}

impl AuthenticationFactory {
    /// Get or create an authentication provider
    ///
    /// Returns a cached `DefaultAuthenticationProvider` instance based on the config name.
    /// If no instance exists for this config, creates a new one and caches it.
    ///
    /// # Arguments
    ///
    /// * `config` - Authentication configuration
    ///
    /// # Returns
    ///
    /// * `Ok(Arc<DefaultAuthenticationProvider>)` - Cached or newly created provider
    /// * `Err(AuthServiceError)` - If provider creation or caching fails
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use rocketmq_auth::{AuthConfig, AuthServiceResult, AuthenticationFactory};
    ///
    /// async fn load() -> AuthServiceResult<()> {
    ///     let _provider = AuthenticationFactory::get_provider(&AuthConfig::default()).await?;
    ///     Ok(())
    /// }
    /// ```
    pub async fn get_provider(config: &AuthConfig) -> AuthServiceResult<Arc<DefaultAuthenticationProvider>> {
        if !is_blank_or_supported(
            config.authentication_provider.as_str(),
            &["DefaultAuthenticationProvider", "default"],
        ) {
            return Err(AuthServiceError::new(
                AuthOperation::InitializeProvider,
                AuthFailureKind::Unsupported,
            ));
        }

        let key = format!("{}{}", PROVIDER_PREFIX, config.config_name);
        if let Some(cached) = Self::cached(&key)? {
            return cached
                .downcast::<DefaultAuthenticationProvider>()
                .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal));
        }
        let provider = new_initialized_default_provider(config.clone(), None).await?;

        Self::compute_if_absent(&key, || Ok(Arc::new(provider) as Arc<dyn Any + Send + Sync>)).and_then(|any_arc| {
            any_arc
                .downcast::<DefaultAuthenticationProvider>()
                .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))
        })
    }

    /// Get authentication metadata provider
    ///
    /// Mirrors Java's factory behavior: a blank provider configuration returns
    /// `None`; a configured provider is initialized, cached by config name, and
    /// returned on later calls.
    ///
    /// # Arguments
    ///
    /// * `config` - Authentication configuration
    ///
    /// # Returns
    pub async fn get_metadata_provider(
        config: &AuthConfig,
    ) -> AuthServiceResult<Option<Arc<dyn AuthenticationMetadataProvider>>> {
        Self::get_metadata_provider_with_service(config, None).await
    }

    /// Get authentication metadata provider with service
    ///
    /// # Arguments
    ///
    /// * `config` - Authentication configuration
    /// * `metadata_service` - Optional provider-specific metadata service
    ///
    /// # Returns
    pub async fn get_metadata_provider_with_service(
        config: &AuthConfig,
        metadata_service: Option<Arc<dyn Any + Send + Sync>>,
    ) -> AuthServiceResult<Option<Arc<dyn AuthenticationMetadataProvider>>> {
        if let Some(service) = metadata_service {
            let registry = service.downcast_ref::<crate::ProviderRegistry>().ok_or_else(|| {
                AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Unsupported)
            })?;
            return Ok(Some(Arc::new(
                crate::provider_owner::legacy::RegistryUserMetadata::new(registry),
            )));
        }
        let configured = config.authentication_metadata_provider.as_str();
        if configured.trim().is_empty() {
            return Ok(None);
        }
        if !is_supported(configured, &["LocalAuthenticationMetadataProvider", "local"]) {
            return Err(AuthServiceError::new(
                AuthOperation::InitializeProvider,
                AuthFailureKind::Unsupported,
            ));
        }

        let key = format!("{}{}", METADATA_PROVIDER_PREFIX, config.config_name);
        if let Some(cached) = Self::cached(&key)? {
            return cached
                .downcast::<LocalAuthenticationMetadataProvider>()
                .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))
                .map(|provider| Some(provider as Arc<dyn AuthenticationMetadataProvider>));
        }
        let provider = new_initialized_local_metadata_provider(config.clone(), None).await?;
        Self::compute_if_absent(&key, || Ok(Arc::new(provider) as Arc<dyn Any + Send + Sync>))
            .and_then(|any_arc| {
                any_arc
                    .downcast::<LocalAuthenticationMetadataProvider>()
                    .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))
            })
            .map(|provider| Some(provider as Arc<dyn AuthenticationMetadataProvider>))
    }

    /// Create an authentication strategy matching the configured Java class name.
    ///
    /// Blank configuration uses `StatelessAuthenticationStrategy`, matching Java.
    /// The Rust implementation supports the built-in stateless and stateful
    /// strategies and returns a configuration error for unsupported class names.
    pub async fn get_strategy(
        config: &AuthConfig,
        metadata_service: Option<Arc<dyn Any + Send + Sync>>,
    ) -> AuthServiceResult<Box<dyn AuthenticationStrategy>> {
        let registry = metadata_service
            .as_ref()
            .map(|service| {
                service
                    .downcast_ref::<crate::ProviderRegistry>()
                    .cloned()
                    .ok_or_else(|| {
                        AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Unsupported)
                    })
            })
            .transpose()?;
        let provider = if metadata_service.is_some() {
            Arc::new(new_initialized_default_provider(config.clone(), metadata_service).await?)
        } else {
            Self::get_provider(config).await?
        };
        let strategy = config.authentication_strategy.as_str();
        let strategy: Box<dyn AuthenticationStrategy> = if strategy.trim().is_empty()
            || strategy.ends_with("StatelessAuthenticationStrategy")
            || strategy.eq_ignore_ascii_case("stateless")
        {
            Box::new(StatelessAuthenticationStrategy::new(config.clone(), Some(provider)))
        } else if strategy.ends_with("StatefulAuthenticationStrategy") || strategy.eq_ignore_ascii_case("stateful") {
            Box::new(StatefulAuthenticationStrategy::new_with_acl_generation(
                config.clone(),
                Some(provider),
                registry
                    .as_ref()
                    .map(crate::ProviderRegistry::acl_generation_counter)
                    .unwrap_or_default(),
            ))
        } else {
            return Err(AuthServiceError::new(
                AuthOperation::InitializeProvider,
                AuthFailureKind::Unsupported,
            ));
        };
        Ok(match registry {
            Some(registry) => Box::new(BoundAuthenticationStrategy {
                strategy,
                admission: registry.admission(),
            }),
            None => strategy,
        })
    }

    /// Get or create a cached authentication evaluator.
    pub async fn get_evaluator(
        config: &AuthConfig,
    ) -> AuthServiceResult<Arc<AuthenticationEvaluator<Box<dyn AuthenticationStrategy>>>> {
        Self::get_evaluator_with_service(config, None).await
    }

    /// With a metadata service, each successful call creates a new evaluator.
    /// Without a service, the factory reuses or creates an evaluator cached by
    /// configuration name (`config.config_name`).
    pub async fn get_evaluator_with_service(
        config: &AuthConfig,
        metadata_service: Option<Arc<dyn Any + Send + Sync>>,
    ) -> AuthServiceResult<Arc<AuthenticationEvaluator<Box<dyn AuthenticationStrategy>>>> {
        if metadata_service.is_some() {
            return Ok(Arc::new(AuthenticationEvaluator::new(
                Self::get_strategy(config, metadata_service).await?,
            )));
        }
        let key = format!("{}{}", EVALUATOR_PREFIX, config.config_name);
        if let Some(cached) = Self::cached(&key)? {
            return cached
                .downcast::<AuthenticationEvaluator<Box<dyn AuthenticationStrategy>>>()
                .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal));
        }
        let strategy = Self::get_strategy(config, metadata_service).await?;
        Self::compute_if_absent(&key, || {
            Ok(Arc::new(AuthenticationEvaluator::new(strategy)) as Arc<dyn Any + Send + Sync>)
        })
        .and_then(|any_arc| {
            any_arc
                .downcast::<AuthenticationEvaluator<Box<dyn AuthenticationStrategy>>>()
                .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))
        })
    }

    /// Create a new authentication metadata manager
    ///
    /// Unlike other factory methods, this always creates a new instance (no caching).
    /// The manager coordinates authentication and authorization metadata providers.
    ///
    /// # Type Parameters
    ///
    /// * `A` - Authentication metadata provider type
    /// * `B` - Authorization metadata provider type
    ///
    /// # Arguments
    ///
    /// * `_config` - Authentication configuration (currently unused but kept for API compatibility)
    /// * `auth_provider` - Optional authentication metadata provider
    /// * `authz_provider` - Optional authorization metadata provider
    ///
    /// # Returns
    ///
    /// A new `AuthenticationMetadataManagerImpl` instance
    pub fn get_metadata_manager<A, B>(
        _config: &AuthConfig,
        auth_provider: Option<A>,
        authz_provider: Option<B>,
    ) -> AuthenticationMetadataManagerImpl<A, B>
    where
        A: AuthenticationMetadataProvider + 'static,
        B: AuthorizationMetadataProvider + 'static,
    {
        AuthenticationMetadataManagerImpl::new(auth_provider, authz_provider)
    }

    /// Create a new authentication context from gRPC metadata
    ///
    /// # Arguments
    ///
    /// * `config` - Authentication configuration
    /// * `metadata` - gRPC metadata headers
    /// * `request` - Protocol buffer request message
    ///
    /// # Returns
    ///
    /// * `Ok(Some(context))` - Successfully created context
    /// * `Err(AuthServiceError)` - If provider retrieval fails
    pub async fn new_context_from_metadata(
        config: &AuthConfig,
        metadata: &HashMap<String, String>,
        request: Box<dyn Any + Send>,
    ) -> AuthServiceResult<Option<DefaultAuthenticationContext>> {
        let provider = Self::get_provider(config).await?;
        Ok(Some(
            <DefaultAuthenticationProvider as AuthenticationProvider>::new_context_from_metadata(
                &provider, metadata, request,
            ),
        ))
    }

    /// Create a new authentication context from a remoting command
    ///
    /// # Arguments
    ///
    /// * `config` - Authentication configuration
    /// * `command` - RocketMQ remoting command
    ///
    /// # Returns
    ///
    /// * `Ok(Some(context))` - Successfully created context
    /// * `Err(AuthServiceError)` - If provider retrieval fails
    pub async fn new_context_from_command(
        config: &AuthConfig,
        command: &RemotingCommand,
    ) -> AuthServiceResult<Option<DefaultAuthenticationContext>> {
        let provider = Self::get_provider(config).await?;
        Ok(Some(
            <DefaultAuthenticationProvider as AuthenticationProvider>::new_context_from_command(&provider, command),
        ))
    }

    /// Returns the cached instance or creates a candidate outside the cache mutex.
    ///
    /// # Arguments
    ///
    /// * `key` - Cache key for this instance.
    /// * `factory_fn` - Creates a candidate on a cache miss.
    ///
    /// # Returns
    ///
    /// Returns the cached or newly inserted `Arc<dyn Any + Send + Sync>`.
    /// Returns an error if the factory fails or the cache mutex is poisoned.
    ///
    /// # Algorithm
    ///
    /// 1. Lock the cache and return a clone of the stored `Arc` on a hit.
    /// 2. On a miss, release the lock and call `factory_fn`.
    /// 3. Lock the cache again. Reuse any instance inserted in the meantime.
    ///    Otherwise, cache and return the new instance.
    ///
    /// Concurrent callers that miss the same key may each run their factory.
    fn compute_if_absent<F>(key: &str, factory_fn: F) -> AuthServiceResult<Arc<dyn Any + Send + Sync>>
    where
        F: FnOnce() -> AuthServiceResult<Arc<dyn Any + Send + Sync>>,
    {
        let cache = INSTANCE_CACHE.get_or_init(|| Mutex::new(HashMap::new()));

        {
            let cache_guard = cache
                .lock()
                .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))?;
            if let Some(cached) = cache_guard.get(key) {
                return Ok(Arc::clone(cached));
            }
        }

        let instance = factory_fn()?;

        let mut cache_guard = cache
            .lock()
            .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))?;
        if let Some(cached) = cache_guard.get(key) {
            return Ok(Arc::clone(cached));
        }

        cache_guard.insert(key.to_string(), Arc::clone(&instance));
        Ok(instance)
    }

    fn cached(key: &str) -> AuthServiceResult<Option<Arc<dyn Any + Send + Sync>>> {
        let cache = INSTANCE_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
        let guard = cache
            .lock()
            .map_err(|_| AuthServiceError::new(AuthOperation::InitializeProvider, AuthFailureKind::Internal))?;
        Ok(guard.get(key).cloned())
    }
}

impl AuthenticationStrategy for Box<dyn AuthenticationStrategy> {
    fn authenticate<'a>(
        &'a self,
        context: &'a dyn crate::authorization::context::authentication_context::AuthenticationContext,
    ) -> crate::authentication::strategy::AuthenticationFuture<'a> {
        self.as_ref().authenticate(context)
    }
}

async fn new_initialized_default_provider(
    config: AuthConfig,
    metadata_service: Option<Arc<dyn Any + Send + Sync>>,
) -> AuthServiceResult<DefaultAuthenticationProvider> {
    let mut provider = DefaultAuthenticationProvider::new();
    provider.initialize(config, metadata_service).await.map_err(|source| {
        let kind = source.kind();
        AuthServiceError::with_source(AuthOperation::InitializeProvider, kind, source)
    })?;
    Ok(provider)
}

async fn new_initialized_local_metadata_provider(
    config: AuthConfig,
    metadata_service: Option<Arc<dyn Any + Send + Sync>>,
) -> AuthServiceResult<LocalAuthenticationMetadataProvider> {
    let mut provider = LocalAuthenticationMetadataProvider::new();
    provider.initialize(config, metadata_service).await.map_err(|source| {
        let kind = source.kind();
        AuthServiceError::with_source(AuthOperation::InitializeProvider, kind, source)
    })?;
    Ok(provider)
}

fn is_blank_or_supported(configured: &str, supported: &[&str]) -> bool {
    configured.trim().is_empty() || is_supported(configured, supported)
}

fn is_supported(configured: &str, supported: &[&str]) -> bool {
    supported
        .iter()
        .any(|value| configured.eq_ignore_ascii_case(value) || configured.ends_with(value))
}

#[cfg(test)]
mod tests {
    use cheetah_string::CheetahString;

    use super::*;

    fn create_test_config(config_name: &str) -> AuthConfig {
        AuthConfig {
            config_name: CheetahString::from_string(config_name.to_string()),
            ..AuthConfig::default()
        }
    }

    #[tokio::test]
    async fn test_get_provider_default() {
        let config = create_test_config("test_provider_default");
        let provider = AuthenticationFactory::get_provider(&config).await;
        assert!(provider.is_ok());
    }

    #[tokio::test]
    async fn test_get_provider_unsupported() {
        let mut config = create_test_config("test_provider_unsupported");
        config.authentication_provider = CheetahString::from_static_str("UnsupportedAuthenticationProvider");

        let error = match AuthenticationFactory::get_provider(&config).await {
            Ok(_) => panic!("unsupported authentication provider should fail"),
            Err(error) => error,
        };

        assert_eq!(error.operation(), AuthOperation::InitializeProvider);
        assert_eq!(error.kind(), AuthFailureKind::Unsupported);
    }

    #[tokio::test]
    async fn test_get_metadata_provider_not_configured() {
        let config = create_test_config("test_metadata_provider_none");
        let provider = AuthenticationFactory::get_metadata_provider(&config).await;
        assert!(provider.is_ok());
        assert!(provider.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_get_metadata_provider_local() {
        let mut config = create_test_config("test_metadata_provider_local");
        config.authentication_metadata_provider = CheetahString::from_static_str("LocalAuthenticationMetadataProvider");
        let provider1 = AuthenticationFactory::get_metadata_provider(&config)
            .await
            .unwrap()
            .unwrap();
        let provider2 = AuthenticationFactory::get_metadata_provider(&config)
            .await
            .unwrap()
            .unwrap();

        assert!(Arc::ptr_eq(&provider1, &provider2));
    }

    #[tokio::test]
    async fn test_get_metadata_provider_unsupported() {
        let mut config = create_test_config("test_metadata_provider_unsupported");
        config.authentication_metadata_provider = CheetahString::from_static_str("UnsupportedMetadataProvider");

        let error = match AuthenticationFactory::get_metadata_provider(&config).await {
            Ok(_) => panic!("unsupported metadata provider should fail"),
            Err(error) => error,
        };

        assert_eq!(error.operation(), AuthOperation::InitializeProvider);
        assert_eq!(error.kind(), AuthFailureKind::Unsupported);
    }

    #[tokio::test]
    async fn test_provider_caching() {
        let config = create_test_config("test_cache");
        let provider1 = AuthenticationFactory::get_provider(&config).await.unwrap();
        let provider2 = AuthenticationFactory::get_provider(&config).await.unwrap();
        assert!(Arc::ptr_eq(&provider1, &provider2));
    }

    #[tokio::test]
    async fn test_get_strategy_defaults_to_stateless() {
        let config = create_test_config("test_strategy_default");
        let strategy = AuthenticationFactory::get_strategy(&config, None).await.unwrap();
        let context = DefaultAuthenticationContext::new();

        assert!(strategy.authenticate(&context).await.is_ok());
    }

    #[tokio::test]
    async fn test_get_strategy_supports_stateful_alias() {
        let mut config = create_test_config("test_strategy_stateful");
        config.authentication_strategy = CheetahString::from_static_str("stateful");
        let strategy = AuthenticationFactory::get_strategy(&config, None).await.unwrap();
        let context = DefaultAuthenticationContext::new();

        assert!(strategy.authenticate(&context).await.is_ok());
    }

    #[tokio::test]
    async fn test_get_strategy_unsupported() {
        let mut config = create_test_config("test_strategy_unsupported");
        config.authentication_strategy = CheetahString::from_static_str("UnsupportedAuthenticationStrategy");

        let error = match AuthenticationFactory::get_strategy(&config, None).await {
            Ok(_) => panic!("unsupported authentication strategy should fail"),
            Err(error) => error,
        };

        assert_eq!(error.operation(), AuthOperation::InitializeProvider);
        assert_eq!(error.kind(), AuthFailureKind::Unsupported);
    }

    #[tokio::test]
    async fn test_get_evaluator_caching() {
        let config = create_test_config("test_evaluator_cache");
        let evaluator1 = AuthenticationFactory::get_evaluator(&config).await.unwrap();
        let evaluator2 = AuthenticationFactory::get_evaluator(&config).await.unwrap();

        assert!(Arc::ptr_eq(&evaluator1, &evaluator2));
    }
}
