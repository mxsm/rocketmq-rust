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

//! Compile-time provider factories resolved during Tiered Store startup.

use rocketmq_store_api::StoreError;

use crate::factory::TieredStoreOpenPlan;
use crate::provider::MemoryProvider;
use crate::provider::PosixProvider;
use crate::provider::ProviderKind;
use crate::provider::RateLimitedProvider;
use crate::provider::TieredStoreProvider;

/// An operation declared by a Tiered Store provider factory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
#[repr(u32)]
pub enum TieredProviderCapability {
    /// Publishes a small object through atomic replacement.
    AtomicWrite = 1 << 0,
    /// Atomically renames a file or prefix.
    AtomicRename = 1 << 1,
    /// Lists all objects rooted at a prefix.
    PrefixListing = 1 << 2,
    /// Deletes all objects rooted at a prefix.
    PrefixDelete = 1 << 3,
    /// Exposes an explicit durability synchronization boundary.
    DurableSync = 1 << 4,
}

/// Capabilities declared by a provider factory. Startup requires `AtomicWrite`,
/// `AtomicRename`, `PrefixListing` and `PrefixDelete` even when message indexing
/// is disabled. `DurableSync` is optional.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TieredProviderCapabilities(u32);

impl TieredProviderCapabilities {
    /// An empty set for building a capability declaration. On its own, this set
    /// does not satisfy factory startup validation.
    pub const EMPTY: Self = Self(0);

    /// Returns a declaration that additionally includes `capability`.
    pub const fn with(self, capability: TieredProviderCapability) -> Self {
        Self(self.0 | capability as u32)
    }

    /// Returns whether the provider declares `capability`.
    pub const fn supports(self, capability: TieredProviderCapability) -> bool {
        self.0 & capability as u32 != 0
    }
}

/// Persisted-data compatibility promised by a provider implementation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TieredProviderPersistence {
    /// Data is process-local and is not expected to survive restart.
    Ephemeral,
    /// Data uses a stable provider-owned format.
    Stable {
        /// Stable identifier for the persisted format family.
        format: &'static str,
        /// Current compatible format version.
        version: u32,
    },
}

/// Startup declaration for one compile-time Tiered Store provider.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TieredProviderDescriptor {
    id: &'static str,
    config_version: u32,
    persistence: TieredProviderPersistence,
    capabilities: TieredProviderCapabilities,
}

impl TieredProviderDescriptor {
    /// Creates a provider declaration validated when the factory is opened.
    pub const fn new(
        id: &'static str,
        config_version: u32,
        persistence: TieredProviderPersistence,
        capabilities: TieredProviderCapabilities,
    ) -> Self {
        Self {
            id,
            config_version,
            persistence,
            capabilities,
        }
    }

    /// Provider identifier selected by the `storage_provider_id` field on
    /// [`crate::config::TieredStoreConfig`].
    pub const fn id(self) -> &'static str {
        self.id
    }

    /// Version of the provider-owned configuration contract.
    pub const fn config_version(self) -> u32 {
        self.config_version
    }

    /// Provider persistence compatibility declaration.
    pub const fn persistence(self) -> TieredProviderPersistence {
        self.persistence
    }

    /// Optional operations implemented by the provider.
    pub const fn capabilities(self) -> TieredProviderCapabilities {
        self.capabilities
    }
}

/// Compile-time injection point that constructs a provider once during startup.
pub trait TieredStoreProviderFactory: Send + Sync {
    /// Concrete provider retained by Tiered Store hot paths.
    type Provider: TieredStoreProvider;

    /// Returns the provider's startup and persistence declaration.
    fn descriptor(&self) -> TieredProviderDescriptor;

    /// Constructs the configured provider.
    ///
    /// # Errors
    ///
    /// Returns an error when provider-owned configuration or resources cannot
    /// be established.
    fn create(&self, plan: &TieredStoreOpenPlan) -> Result<Self::Provider, StoreError>;
}

/// Factory for the built-in POSIX provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PosixProviderFactory;

impl TieredStoreProviderFactory for PosixProviderFactory {
    type Provider = PosixProvider;

    fn descriptor(&self) -> TieredProviderDescriptor {
        TieredProviderDescriptor::new(
            "posix",
            1,
            TieredProviderPersistence::Stable {
                format: "rocketmq-tiered-posix",
                version: 1,
            },
            indexed_provider_capabilities().with(TieredProviderCapability::DurableSync),
        )
    }

    fn create(&self, plan: &TieredStoreOpenPlan) -> Result<Self::Provider, StoreError> {
        self.create_with_layout(plan, None)
    }
}

impl PosixProviderFactory {
    fn create_with_layout(
        &self,
        plan: &TieredStoreOpenPlan,
        layout: Option<std::sync::Arc<crate::service::layout_migration::Layout>>,
    ) -> Result<PosixProvider, StoreError> {
        let config = plan.config();
        let root = config
            .tiered_store_file_path
            .as_ref()
            .filter(|_| config.tiered_layout != crate::config::TieredLayout::Legacy)
            .unwrap_or(&config.store_path_root_dir);
        PosixProvider::validate_root(root, rocketmq_store_api::StoreOperation::Start)?;
        Ok(PosixProvider::with_layout(root.clone(), layout))
    }
}

/// Factory for the built-in in-memory provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct MemoryProviderFactory;

impl TieredStoreProviderFactory for MemoryProviderFactory {
    type Provider = MemoryProvider;

    fn descriptor(&self) -> TieredProviderDescriptor {
        TieredProviderDescriptor::new(
            "memory",
            1,
            TieredProviderPersistence::Ephemeral,
            indexed_provider_capabilities(),
        )
    }

    fn create(&self, _plan: &TieredStoreOpenPlan) -> Result<Self::Provider, StoreError> {
        Ok(MemoryProvider::default())
    }
}

/// Startup-selected factory for stock POSIX and in-memory providers.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum BuiltinTieredStoreProviderFactory {
    /// Built-in POSIX provider factory.
    Posix(PosixProviderFactory),
    /// Built-in in-memory provider factory.
    Memory(MemoryProviderFactory),
}

impl BuiltinTieredStoreProviderFactory {
    /// Selects a stock factory from startup configuration.
    ///
    /// Returns `None` when the configured provider is not built in.
    pub fn select(config: &crate::config::TieredStoreConfig) -> Option<Self> {
        match config.storage_provider_id.as_str() {
            "posix" => Some(Self::Posix(PosixProviderFactory)),
            "memory" => Some(Self::Memory(MemoryProviderFactory)),
            _ => None,
        }
    }
}

impl TieredStoreProviderFactory for BuiltinTieredStoreProviderFactory {
    type Provider = ProviderKind;

    fn descriptor(&self) -> TieredProviderDescriptor {
        match self {
            Self::Posix(factory) => factory.descriptor(),
            Self::Memory(factory) => factory.descriptor(),
        }
    }

    fn create(&self, plan: &TieredStoreOpenPlan) -> Result<Self::Provider, StoreError> {
        self.create_with_layout(plan, None)
    }
}

impl BuiltinTieredStoreProviderFactory {
    pub(crate) fn create_with_layout(
        &self,
        plan: &TieredStoreOpenPlan,
        layout: Option<std::sync::Arc<crate::service::layout_migration::Layout>>,
    ) -> Result<ProviderKind, StoreError> {
        let config = plan.config();
        let up = config.upload_rate_limit_bytes_per_second;
        let down = config.download_rate_limit_bytes_per_second;
        // Select once at startup. The unmetered cases keep their original
        // providers and never allocate a bucket, read a clock or take a lock.
        match self {
            Self::Posix(factory) => {
                let provider = factory.create_with_layout(plan, layout)?;
                Ok(if up == 0 && down == 0 {
                    ProviderKind::Posix(provider)
                } else {
                    ProviderKind::LimitedPosix(RateLimitedProvider::new(provider, up, down))
                })
            }
            Self::Memory(factory) => {
                let provider = factory.create(plan)?;
                Ok(if up == 0 && down == 0 {
                    ProviderKind::Memory(provider)
                } else {
                    ProviderKind::LimitedMemory(RateLimitedProvider::new(provider, up, down))
                })
            }
        }
    }
}

const fn indexed_provider_capabilities() -> TieredProviderCapabilities {
    TieredProviderCapabilities::EMPTY
        .with(TieredProviderCapability::AtomicWrite)
        .with(TieredProviderCapability::AtomicRename)
        .with(TieredProviderCapability::PrefixListing)
        .with(TieredProviderCapability::PrefixDelete)
}

#[cfg(all(test, feature = "serde"))]
mod rate_limit_tests {
    use super::*;
    use crate::TieredStoreConfig;
    use bytes::Bytes;
    use rocketmq_store_api::StoreOperation;
    use tokio::time::{Duration, Instant};

    const MB: usize = 1_000_000;

    fn memory(upload: usize, download: usize) -> ProviderKind {
        let config: TieredStoreConfig = serde_json::from_value(serde_json::json!({
            "storageProviderId": "memory",
            "uploadRateLimitBytesPerSecond": upload,
            "downloadRateLimitBytesPerSecond": download,
        }))
        .unwrap();
        ProviderKind::from_config(&config).unwrap().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limit_single_oversize_upload_takes_five_seconds() {
        let provider = memory(MB, 0);
        let start = Instant::now();
        let data = Bytes::from(vec![7; 5 * MB]);
        let n = provider
            .write(StoreOperation::AppendDerived, "log".into(), 0, data.clone())
            .await
            .unwrap();
        assert_eq!(n, data.len());
        let elapsed = start.elapsed();
        println!("single {n}-byte write at {MB} B/s took {elapsed:?}");
        assert!(
            (Duration::from_millis(4750)..=Duration::from_millis(5250)).contains(&elapsed),
            "{elapsed:?}"
        );
        assert_eq!(
            provider.read(StoreOperation::Read, "log".into(), 0, n).await.unwrap(),
            data
        );
        assert_eq!(start.elapsed(), elapsed);
    }

    #[tokio::test(start_paused = true)]
    async fn rate_limit_download_only_does_not_delay_writes() {
        let provider = memory(0, MB);
        let start = Instant::now();
        let data = Bytes::from(vec![5; 2 * MB]);
        provider
            .atomic_write(StoreOperation::AppendDerived, "index".into(), data.clone())
            .await
            .unwrap();
        assert!(start.elapsed().is_zero());
        assert_eq!(
            provider
                .read(StoreOperation::Read, "index".into(), 0, data.len())
                .await
                .unwrap(),
            data
        );
        assert!((Duration::from_millis(1900)..=Duration::from_millis(2100)).contains(&start.elapsed()));
    }

    #[test]
    fn rate_limit_posix_selection_preserves_the_persistence_contract() {
        let config = TieredStoreConfig {
            download_rate_limit_bytes_per_second: 1,
            ..Default::default()
        };
        let factory = BuiltinTieredStoreProviderFactory::select(&config).unwrap();
        assert_eq!(factory.descriptor(), PosixProviderFactory.descriptor());
        assert!(matches!(
            ProviderKind::from_config(&config).unwrap(),
            Some(ProviderKind::LimitedPosix(_))
        ));
    }

    #[test]
    fn rate_limit_zero_preserves_original_factory_variants() {
        assert!(matches!(memory(0, 0), ProviderKind::Memory(_)));
        assert!(matches!(
            ProviderKind::from_config(&TieredStoreConfig::default()).unwrap(),
            Some(ProviderKind::Posix(_))
        ));
    }
}
