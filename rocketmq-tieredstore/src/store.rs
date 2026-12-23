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

use std::sync::Arc;

use rocketmq_runtime::TaskGroup;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio_util::sync::CancellationToken;

use crate::config::{DispatchMode, TieredStoreConfig};
use crate::dispatcher::local_source::LocalQueueSource;
use crate::dispatcher::pull::PullDispatcher;
use crate::dispatcher::DefaultTieredDispatcher;
use crate::dispatcher::TieredDispatcher;
use crate::dispatcher::TieredTopicFilter;
use crate::factory::TieredProviderOpenPlan;
use crate::factory::TieredStoreFactory;
use crate::factory::TieredStoreOpenPlan;
use crate::fetcher::DefaultTieredMessageFetcher;
use crate::file::TieredFlatFileStore;
use crate::lifecycle::TieredLifecycle;
use crate::metadata::JsonMetadataStore;
use crate::metadata::TieredMetadataStore;
use crate::provider::BuiltinTieredStoreProviderFactory;
use crate::provider::ProviderKind;
use crate::provider::TieredProviderDescriptor;
use crate::provider::TieredStoreProvider;
use crate::service::CommitLogRecoverService;
use crate::service::TieredServiceSet;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetricsRecorder;

/// The hosting broker's runtime identity. Standalone stores have no named exclusions.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TieredStoreIdentity {
    pub cluster_name: String,
    pub broker_name: String,
}

pub struct TieredStore<P = ProviderKind>
where
    P: TieredStoreProvider,
{
    config: Arc<TieredStoreConfig>,
    identity: TieredStoreIdentity,
    metadata_store: Arc<JsonMetadataStore>,
    flat_file_store: Arc<TieredFlatFileStore<P>>,
    dispatcher: std::sync::OnceLock<Arc<DefaultTieredDispatcher<P>>>,
    pull: Option<Arc<PullDispatcher<P>>>,
    parent: TaskGroup,
    fetcher: Arc<DefaultTieredMessageFetcher<P>>,
    metrics: Arc<TieredStoreMetrics>,
    services: TieredServiceSet<P>,
    shutdown: CancellationToken,
    provider_descriptor: Option<TieredProviderDescriptor>,
}

impl TieredStore<ProviderKind> {
    /// Validates raw configuration and opens a built-in Tiered Store provider.
    ///
    /// Returns `Ok(None)` for disabled, unsupported, or invalid configuration.
    ///
    /// # Errors
    ///
    /// Returns an error only for operational provider or Store composition failure.
    pub fn new(config: TieredStoreConfig, parent_task_group: TaskGroup) -> Result<Option<Self>, StoreError> {
        Self::new_with_metrics(config, TieredStoreMetricsRecorder::noop(), parent_task_group)
    }

    /// Validates raw configuration and opens a built-in Tiered Store provider
    /// with metrics.
    ///
    /// Returns `Ok(None)` when Tiered Store is disabled, the configured
    /// provider is unsupported, or deterministic configuration validation
    /// fails.
    ///
    /// # Errors
    ///
    /// Returns an operational storage error when provider construction or
    /// Store composition fails.
    pub fn new_with_metrics(
        config: TieredStoreConfig,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Option<Self>, StoreError> {
        let Some(factory) = BuiltinTieredStoreProviderFactory::select(&config) else {
            return Ok(None);
        };
        TieredStoreFactory::open_with_metrics(config, factory, metrics, parent_task_group)
    }

    /// Opens a built-in provider from a validated plan.
    ///
    /// # Errors
    ///
    /// Returns an error only for operational provider or Store composition failure.
    pub fn new_planned(
        plan: TieredProviderOpenPlan<BuiltinTieredStoreProviderFactory>,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        Self::new_planned_with_metrics(plan, TieredStoreMetricsRecorder::noop(), parent_task_group)
    }

    /// Opens a built-in provider from a validated plan with metrics.
    ///
    /// # Errors
    ///
    /// Returns an error only for operational provider or Store composition failure.
    pub fn new_planned_with_metrics(
        plan: TieredProviderOpenPlan<BuiltinTieredStoreProviderFactory>,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        TieredStoreFactory::open_planned_with_metrics(plan, metrics, parent_task_group)
    }

    /// Opens the broker-owned store with the identity used by its dispatch reader.
    ///
    /// # Errors
    ///
    /// Returns the provider or store composition failure from the validated plan.
    pub fn new_planned_with_identity(
        plan: TieredProviderOpenPlan<BuiltinTieredStoreProviderFactory>,
        identity: TieredStoreIdentity,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        let mut store = Self::new_planned_with_metrics(plan, metrics, parent_task_group)?;
        store.identity = identity;
        Ok(store)
    }
}

impl<P> TieredStore<P>
where
    P: TieredStoreProvider,
{
    /// Opens a caller-supplied provider from raw configuration.
    ///
    /// Returns `Ok(None)` when Tiered Store is disabled or the deterministic
    /// configuration is invalid.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational Store composition fails.
    pub fn with_provider(
        config: TieredStoreConfig,
        provider: P,
        parent_task_group: TaskGroup,
    ) -> Result<Option<Self>, StoreError> {
        Self::with_provider_and_metrics(config, provider, TieredStoreMetricsRecorder::noop(), parent_task_group)
    }

    /// Opens a caller-supplied provider from raw configuration with metrics.
    ///
    /// Returns `Ok(None)` when Tiered Store is disabled or the deterministic
    /// configuration is invalid.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational Store composition fails.
    pub fn with_provider_and_metrics(
        config: TieredStoreConfig,
        provider: P,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Option<Self>, StoreError> {
        let Some(plan) = TieredStoreOpenPlan::try_for_direct_provider(config) else {
            return Ok(None);
        };
        Self::with_provider_planned_and_metrics(plan, provider, metrics, parent_task_group).map(Some)
    }

    /// Opens a caller-supplied provider from a validated capability.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational Store composition fails.
    pub fn with_provider_planned(
        plan: TieredStoreOpenPlan,
        provider: P,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        Self::with_provider_planned_and_metrics(plan, provider, TieredStoreMetricsRecorder::noop(), parent_task_group)
    }

    /// Opens a caller-supplied provider from a validated capability with metrics.
    ///
    /// # Errors
    ///
    /// Returns an error only when operational Store composition fails.
    pub fn with_provider_planned_and_metrics(
        plan: TieredStoreOpenPlan,
        provider: P,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        let (config, descriptor) = plan.into_parts();
        Self::build(config, provider, descriptor, metrics, parent_task_group)
    }

    fn build(
        config: TieredStoreConfig,
        provider: P,
        provider_descriptor: Option<TieredProviderDescriptor>,
        metrics: TieredStoreMetricsRecorder,
        parent_task_group: TaskGroup,
    ) -> Result<Self, StoreError> {
        let config = Arc::new(config);
        let shutdown = CancellationToken::new();
        let metadata_store = Arc::new(
            JsonMetadataStore::new_with_provider_descriptor(config.clone(), provider_descriptor)
                .with_task_group(parent_task_group.clone()),
        );
        let metrics = Arc::new(TieredStoreMetrics::new(metrics));
        let flat_file_store = Arc::new(
            TieredFlatFileStore::new_with_metrics(config.clone(), metadata_store.clone(), provider, metrics.clone())
                .with_capabilities(
                    provider_descriptor
                        .map(|descriptor| descriptor.capabilities())
                        .unwrap_or_default(),
                ),
        );
        let fetcher = Arc::new(DefaultTieredMessageFetcher::new_with_metrics(
            config.clone(),
            flat_file_store.clone(),
            metrics.clone(),
        ));

        Ok(Self {
            config,
            identity: TieredStoreIdentity::default(),
            metadata_store,
            flat_file_store,
            dispatcher: std::sync::OnceLock::new(),
            parent: parent_task_group.clone(),
            pull: None,
            fetcher,
            metrics,
            services: TieredServiceSet::new(parent_task_group),
            shutdown,
            provider_descriptor,
        })
    }

    pub fn config(&self) -> &TieredStoreConfig {
        self.config.as_ref()
    }

    /// Apply the Broker's reserve.time value to tiered queue and index retention.
    pub fn update_tiered_topic(&self, topic: &str, reserve_hours: i64) {
        self.metadata_store.update_topic_retention(topic, reserve_hours);
    }

    /// Fence the current topic generation and enqueue its purge without doing I/O.
    pub fn request_topic_deletion(&self, topic: &str) {
        self.flat_file_store.deletions.request(topic);
    }

    /// Shared watermark for the source reader and the queued worker.
    pub fn topic_deletions(&self) -> Arc<crate::service::TopicDeletions> {
        self.flat_file_store.deletions.clone()
    }

    /// Includes topics whose local consume queues have already expired.
    pub fn topic_names(&self) -> std::collections::HashSet<String> {
        self.flat_file_store.topic_names()
    }

    pub const fn identity(&self) -> &TieredStoreIdentity {
        &self.identity
    }

    /// Select the dispatcher before loading the store. Standalone callers
    /// without a local queue source retain the legacy path.
    pub fn with_local_source(mut self, source: Option<Arc<dyn LocalQueueSource>>) -> Result<Self, StoreError> {
        if let (DispatchMode::Pull, Some(source)) = (self.config.dispatch_mode, source) {
            self.pull = Some(Arc::new(PullDispatcher::new(
                self.config.clone(),
                self.flat_file_store.clone(),
                source,
                TieredTopicFilter::new(self.identity.cluster_name.clone(), self.identity.broker_name.clone()),
                self.metrics.clone(),
                self.parent.clone(),
            )?));
        }
        Ok(self)
    }

    pub fn pull_dispatcher(&self) -> Option<&Arc<PullDispatcher<P>>> {
        self.pull.as_ref()
    }

    pub fn dispatcher(&self) -> Arc<DefaultTieredDispatcher<P>> {
        self.dispatcher
            .get_or_init(|| {
                Arc::new(DefaultTieredDispatcher::new_with_metrics(
                    self.config.clone(),
                    self.flat_file_store.clone(),
                    self.shutdown.child_token(),
                    self.metrics.clone(),
                    self.parent.clone(),
                ))
            })
            .clone()
    }

    pub fn fetcher(&self) -> Arc<DefaultTieredMessageFetcher<P>> {
        self.fetcher.clone()
    }

    /// First readable queue offset, excluding empty or uncommitted extents.
    /// This only consults in-memory segment metadata.
    pub fn consume_queue_min_offset(&self, topic: &str, queue_id: i32) -> Option<i64> {
        self.flat_file_store.consume_queue_min_offset(topic, queue_id)
    }

    /// Beginning timestamp of the first committed queue segment, without provider I/O.
    pub fn earliest_message_timestamp(&self, topic: &str, queue_id: i32) -> Option<i64> {
        self.flat_file_store.earliest_message_timestamp(topic, queue_id)
    }

    /// Snapshot of the cleanup gauges for the broker runtime report.
    pub fn cleanup_metrics(&self) -> crate::file::flat_file_store::CleanupMetrics {
        self.flat_file_store.cleanup_metrics()
    }

    pub fn metrics(&self) -> Arc<TieredStoreMetrics> {
        self.metrics.clone()
    }

    /// Returns the declaration supplied by the startup provider factory.
    ///
    /// Stores created through a direct-provider constructor do not have a
    /// registered descriptor.
    pub const fn provider_descriptor(&self) -> Option<TieredProviderDescriptor> {
        self.provider_descriptor
    }
}

impl<P> TieredLifecycle for TieredStore<P>
where
    P: TieredStoreProvider,
{
    async fn load(&self) -> Result<(), StoreError> {
        let recover_service = CommitLogRecoverService::new(self.metadata_store.clone(), self.flat_file_store.clone());
        recover_service.recover().await?;
        if self.pull.is_none() {
            self.dispatcher().load_progress().await?;
        }
        Ok(())
    }

    async fn start(&self) -> Result<(), StoreError> {
        match &self.pull {
            Some(pull) => pull.start()?,
            None => self.dispatcher().start().await?,
        }
        self.services
            .start_cleanup(
                self.config.clone(),
                self.flat_file_store.clone(),
                self.shutdown.child_token(),
            )
            .await
    }

    async fn shutdown(&self) -> Result<(), StoreError> {
        // The dispatcher drains intake, checkpoints data and cursor, then
        // closes its persistence admission before services are cancelled.
        let dispatcher_result = match &self.pull {
            Some(pull) => pull.shutdown().await.map(|_| ()),
            None => self.dispatcher().shutdown().await,
        };
        self.shutdown.cancel();
        let services_result = self.services.shutdown().await;
        let persistence_result = self.metadata_store.drain_pending_writes().await;
        let files_result = self.flat_file_store.shutdown().await;
        persistence_result?;
        dispatcher_result?;
        services_result?;
        files_result
    }

    async fn destroy(&self) -> Result<(), StoreError> {
        self.flat_file_store.destroy().await?;
        self.metadata_store.destroy().await?;
        if self.pull.is_none() {
            self.dispatcher().destroy_progress().await?;
        }
        Ok(())
    }
}

impl<P> rocketmq_store_api::StoreLifecycle for TieredStore<P>
where
    P: TieredStoreProvider,
{
    async fn load(&mut self) -> Result<bool, StoreError> {
        TieredLifecycle::load(self)
            .await
            .map_err(|source| tiered_lifecycle_error(StoreOperation::Load, source))?;
        Ok(true)
    }

    async fn start(&mut self) -> Result<(), StoreError> {
        TieredLifecycle::start(self)
            .await
            .map_err(|source| tiered_lifecycle_error(StoreOperation::Start, source))
    }

    async fn shutdown(&mut self) -> Result<(), StoreError> {
        TieredLifecycle::shutdown(self)
            .await
            .map_err(|source| tiered_lifecycle_error(StoreOperation::Shutdown, source))
    }
}

fn tiered_lifecycle_error(operation: StoreOperation, source: StoreError) -> StoreError {
    let _ = operation;
    source
}

#[cfg(test)]
mod store_api_tests {
    use rocketmq_runtime::RuntimeContext;
    use rocketmq_store_api::StoreError;
    use rocketmq_store_api::StoreLifecycle;

    use super::*;

    #[tokio::test]
    async fn earliest_timestamp_uses_the_first_committed_cq_segment() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let context = RuntimeContext::from_current("tiered-queue-boundary");
        let store = TieredStore::new(
            TieredStoreConfig {
                storage_provider_id: "memory".to_owned(),
                store_path_root_dir: root.path().into(),
                ..TieredStoreConfig::default()
            },
            context.root_group().clone(),
        )?
        .unwrap();
        assert_eq!(store.consume_queue_min_offset("history", 1), None);
        assert_eq!(store.earliest_message_timestamp("history", 1), None);
        let file = store.flat_file_store.get_or_create("history".into(), 1)?;
        assert_eq!(store.flat_file_store.flat_file_count(), 1);
        for (offset, timestamp) in [(30, 250), (31, 200), (40, 100)] {
            if offset == 40 {
                file.roll_after_gap(offset).await?;
            }
            let cl = file
                .append_commit_log(bytes::Bytes::from_static(b"body"), timestamp)
                .await?;
            file.append_consume_queue(
                offset,
                crate::file::ConsumeQueueUnit {
                    commit_log_offset: cl as i64,
                    size: 4,
                    tags_code: 0,
                },
                timestamp,
            )
            .await?;
            if offset == 30 {
                assert_eq!(store.consume_queue_min_offset("history", 1), None);
                assert_eq!(store.earliest_message_timestamp("history", 1), None);
            }
            file.commit().await?;
        }
        // A clock rollback in a later extent must not change the first segment.
        assert_eq!(store.consume_queue_min_offset("history", 1), Some(30));
        assert_eq!(store.earliest_message_timestamp("history", 1), Some(200));
        Ok(())
    }

    #[tokio::test]
    async fn tiered_store_implements_backend_neutral_lifecycle() {
        let temp_dir = tempfile::tempdir().expect("create tiered lifecycle temp dir");
        let context = RuntimeContext::from_current("tiered-store-api-test");
        let mut store = TieredStore::new(
            TieredStoreConfig {
                storage_provider_id: "memory".to_owned(),
                store_path_root_dir: temp_dir.path().join("tiered-lifecycle"),
                ..TieredStoreConfig::default()
            },
            context.root_group().clone(),
        )
        .expect("construct tiered store")
        .expect("valid tiered store configuration");

        assert!(StoreLifecycle::load(&mut store).await.expect("load tiered store"));
        StoreLifecycle::start(&mut store).await.expect("start tiered store");
        StoreLifecycle::shutdown(&mut store)
            .await
            .expect("shutdown tiered store");
    }

    #[test]
    fn tiered_lifecycle_mapping_retains_each_operation_and_typed_source() {
        for operation in [StoreOperation::Load, StoreOperation::Start, StoreOperation::Shutdown] {
            let original = StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, operation)
                .in_component(rocketmq_store_api::StoreComponent::TieredStore)
                .with_source(std::io::Error::other("private remote response"));
            let mapped_error = tiered_lifecycle_error(operation, original);

            assert_eq!(&rocketmq_error::STORAGE_INTERNAL_FAILURE, mapped_error.descriptor());
            assert_eq!(operation, mapped_error.operation());
            assert_eq!(
                rocketmq_store_api::StoreComponent::TieredStore,
                mapped_error.component()
            );
            assert!(std::error::Error::source(&mapped_error)
                .and_then(|source| source.downcast_ref::<std::io::Error>())
                .is_some());
            assert!(mapped_error
                .public_view()
                .expect("valid public view")
                .fields()
                .next()
                .is_none());
            assert!(!format!("{mapped_error:?}").contains("private remote response"));
        }
    }
}
