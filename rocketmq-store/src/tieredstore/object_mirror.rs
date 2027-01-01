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

use super::{StoreComponent, StoreError, StoreOperation, TieredStoreDecorator};
use rocketmq_tieredstore::object_store::mirror::MirrorStatus;

fn invalid() -> StoreError {
    StoreError::new(&rocketmq_error::STORAGE_REQUEST_INVALID, StoreOperation::Start)
        .in_component(StoreComponent::TieredStore)
}

impl TieredStoreDecorator {
    #[cfg(feature = "tiered-s3")]
    pub(crate) fn object_snapshot(
        &self,
    ) -> Option<rocketmq_tieredstore::object_store::backend::s3::ObjectStorageSnapshot> {
        Some(self.pin.as_ref()?.backend.get()?.backend().metrics().snapshot())
    }

    pub(crate) fn object_status(&self) -> Option<&MirrorStatus> {
        self.pin.as_ref()?.mirror.get()
    }

    pub(super) fn permits_read(&self, topic: &str) -> bool {
        self.store.config().object_storage.is_none()
            || self.object_status().is_some_and(|status| status.permits_read(topic))
    }

    #[cfg(not(feature = "tiered-s3"))]
    pub(super) async fn start_object_mirror(&self) -> Result<(), StoreError> {
        if self.store.config().object_storage.is_some() {
            return Err(invalid());
        }
        Ok(())
    }

    #[cfg(feature = "tiered-s3")]
    pub(super) async fn start_object_mirror(&self) -> Result<(), StoreError> {
        use rocketmq_tieredstore::object_store::backend::RequestContext;
        use rocketmq_tieredstore::object_store::fencing::WriterIdentity;
        use rocketmq_tieredstore::object_store::mirror::{MirrorError, ObjectMirror};
        use rocketmq_tieredstore::object_store::upload::ChunkConfig;
        use rocketmq_tieredstore::object_store::Digest;
        use std::collections::BTreeMap;
        use std::sync::Arc;
        use std::time::Duration;

        let Some(config) = self.store.config().object_storage.as_ref() else {
            return Ok(());
        };
        let pin = self.pin.as_ref().ok_or_else(invalid)?;
        let pull = self.store.pull_dispatcher().ok_or_else(invalid)?.clone();
        let identity = self.store.identity();
        let backend = config
            .s3
            .as_ref()
            .ok_or_else(invalid)?
            .build()
            .map_err(|e| invalid().with_source(e))?;
        let mirror = ObjectMirror::new(
            backend,
            &identity.cluster_name,
            &identity.broker_name,
            config.clone(),
            ChunkConfig {
                index_enabled: self.store.config().message_index_enable,
                ..Default::default()
            },
        )
        .map_err(|e| invalid().with_source(e))?;
        // Verify permissions and conditional writes before making this backend
        // visible to readers, starting the uploader or reporting readiness.
        let prefix = format!(
            "_rocketmq_native/v1/clusters/{}/brokers/{}",
            Digest::of(identity.cluster_name.as_bytes()),
            Digest::of(identity.broker_name.as_bytes())
        );
        let mut probe = RequestContext::new(
            tokio::time::Instant::now() + Duration::from_secs(30),
            0,
            mirror.writer_epoch(),
        );
        probe.cancellation = pin.group.cancellation_token().child_token();
        Box::pin(mirror.metadata_store().backend().check_startup(&probe, &prefix))
            .await
            .map_err(|error| {
                // StoreError deliberately hides its source. Emit only the
                // closed operation and reason enums, never provider details.
                tracing::error!(check = ?error.check, reason = ?error.cause, "tiered S3 startup check failed");
                invalid().with_source(error)
            })?;
        let writers = self
            .store
            .config()
            .store_path_root_dir
            .join("config")
            .join("tieredObjectWriters.json");
        let writer = WriterIdentity::open(&writers).await.map_err(|error| {
            tracing::error!(%error, file = "config/tieredObjectWriters.json", "tiered object writer IDs are not usable");
            invalid().with_source(error)
        })?;
        let mut mirror = mirror.with_writer(writer);
        pin.backend
            .set(mirror.metadata_store().clone())
            .map_err(|_| invalid())?;
        pin.mirror.set(mirror.status()).map_err(|_| invalid())?;
        let source = Arc::clone(&pin.source);
        let epoch = mirror.writer_epoch();
        pin.group
            .spawn_cancellable_service("tiered-object-mirror", async move {
                let mut ticker = tokio::time::interval(Duration::from_millis(250));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let mut operation = 0_u64;
                let mut next_sample = tokio::time::Instant::now();
                let mut reported = BTreeMap::new();
                let mut next_report = next_sample;
                loop {
                    ticker.tick().await;
                    let Some(term) = pull.master_term() else {
                        continue;
                    };
                    let work = async {
                        let mut failed = BTreeMap::new();
                        for slot in 0..mirror.queue_count() {
                            operation = operation.wrapping_add(1);
                            let mut ctx = RequestContext::new(
                                tokio::time::Instant::now() + Duration::from_secs(10),
                                operation,
                                epoch,
                            );
                            ctx.cancellation = term.child_token();
                            let now = rocketmq_runtime::common::time_utils::current_millis();
                            // The status is sampled by the readiness and retention paths.
                            // An unavailable queue cannot prevent the other queues from advancing.
                            if let Err(error) = mirror.pump(&ctx, source.as_ref(), slot, now).await {
                                *failed.entry(error).or_insert(0_usize) += 1;
                            }
                            tokio::task::yield_now().await;
                        }
                        // Report changes only, and not every one if queues fail now and then.
                        let round = tokio::time::Instant::now();
                        if !term.is_cancelled() && round >= next_report && !failed.keys().eq(reported.keys()) {
                            next_report = round + Duration::from_secs(10);
                            if failed.is_empty() {
                                tracing::info!("tiered object copy continues for all queues");
                            } else {
                                tracing::warn!(queues = ?failed, "tiered object copy is interrupted");
                            }
                            if failed.contains_key(&MirrorError::Fenced) {
                                tracing::warn!(
                                    writer_epoch = epoch,
                                    "another writer owns tiered queues, a takeover needs a higher writerEpoch"
                                );
                            }
                            reported = failed;
                        }
                        if tokio::time::Instant::now() >= next_sample {
                            mirror.sample_metrics(source.as_ref());
                            next_sample = tokio::time::Instant::now() + Duration::from_secs(5);
                        }
                    };
                    tokio::select! {
                        biased;
                        ()=term.cancelled()=>mirror.discard_buffers(),
                        ()=work=>{}
                    }
                }
            })
            .map_err(|error| {
                StoreError::new(&rocketmq_error::STORAGE_INTERNAL_FAILURE, StoreOperation::Start)
                    .in_component(StoreComponent::TieredStore)
                    .with_source(error)
            })?;
        Ok(())
    }
}
