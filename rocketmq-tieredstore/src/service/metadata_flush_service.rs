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
use std::time::Duration;

use rocketmq_runtime::TaskGroup;
use rocketmq_runtime::TaskKind;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;

use crate::metadata::JsonMetadataStore;
use crate::runtime;
use crate::runtime::TaskOperationOwner;

pub(super) struct MetadataFlushService {
    pub(super) owner: TaskOperationOwner,
    stop: CancellationToken,
}

impl MetadataFlushService {
    pub(super) fn start(
        group: TaskGroup,
        metadata: Arc<JsonMetadataStore>,
        interval: Duration,
        stop: CancellationToken,
    ) -> Result<Self, StoreError> {
        let start = tokio::time::Instant::now()
            .checked_add(interval)
            .filter(|_| !interval.is_zero())
            .ok_or_else(|| crate::error::request_invalid(StoreOperation::Start))?;
        let mut timer = tokio::time::interval_at(start, interval);
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let owner = TaskOperationOwner::new(group, TaskKind::Service);
        let shutdown = stop.clone();
        owner
            .task_group()
            .spawn_operation(owner.operation(), "tiered-metadata-flush", async move {
                loop {
                    tokio::select! {
                        biased;
                        _=shutdown.cancelled()=>break,
                        _=timer.tick()=> {
                            if let Err(error)=metadata.flush().await {
                                tracing::warn!(code=?error.descriptor().code(),"tiered metadata checkpoint failed");
                            }
                        }
                    }
                }
            })
            .map_err(|source| crate::error::runtime_error(StoreOperation::Start, source))?;
        Ok(Self { owner, stop })
    }

    pub(super) async fn shutdown(self) -> Result<(), StoreError> {
        self.stop.cancel();
        let report = self
            .owner
            .shutdown_report("rocketmq-tieredstore.metadata-flush", Duration::from_secs(5))
            .await?;
        runtime::shutdown_report_result("tiered metadata checkpoint", report)
    }
}
