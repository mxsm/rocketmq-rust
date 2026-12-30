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
    pub(super) fn object_status(&self) -> Option<&MirrorStatus> {
        self.pin.as_ref()?.mirror.get()
    }

    pub(super) fn permits_read(&self, topic: &str) -> bool {
        self.store.config().object_storage.is_none()
            || self.object_status().is_some_and(|status| status.permits_read(topic))
    }

    #[cfg(not(feature = "tiered-s3"))]
    pub(super) fn start_object_mirror(&self) -> Result<(), StoreError> {
        if self.store.config().object_storage.is_some() {
            return Err(invalid());
        }
        Ok(())
    }

    #[cfg(feature = "tiered-s3")]
    pub(super) fn start_object_mirror(&self) -> Result<(), StoreError> {
        use rocketmq_tieredstore::object_store::backend::RequestContext;
        use rocketmq_tieredstore::object_store::mirror::ObjectMirror;
        use rocketmq_tieredstore::object_store::upload::ChunkConfig;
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
        let mut mirror = ObjectMirror::new(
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
                loop {
                    ticker.tick().await;
                    let Some(term) = pull.master_term() else {
                        continue;
                    };
                    let work = async {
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
                            let _outcome = mirror.pump(&ctx, source.as_ref(), slot, now).await;
                            tokio::task::yield_now().await;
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
