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

use std::future::Future;
use std::time::Duration;

use bytes::Bytes;
use rocketmq_store_api::DerivedRecordId;
use rocketmq_tieredstore::DefaultTieredDispatcher;
use rocketmq_tieredstore::JsonMetadataStore;
use rocketmq_tieredstore::PosixProvider;
use rocketmq_tieredstore::PosixProviderIoSnapshot;
use rocketmq_tieredstore::TieredDispatchRequest;
use rocketmq_tieredstore::TieredDispatcher;
use rocketmq_tieredstore::TieredStoreConfig;
use rocketmq_tieredstore::TieredStoreProvider;

pub const MESSAGES: u64 = 200;
const MESSAGE_SIZE: u32 = 1024;
pub type DispatchResult<T> = Result<T, Box<dyn std::error::Error>>;

/// Submit the same records in the benchmark and the I/O report. Queue offsets
/// are local to each queue, while the source cursor follows physical order.
pub async fn dispatch<P: TieredStoreProvider>(
    dispatcher: &DefaultTieredDispatcher<P>,
    config: &TieredStoreConfig,
    queues: u64,
) -> DispatchResult<u64> {
    let size = u64::from(MESSAGE_SIZE);
    let metrics = dispatcher.metrics();
    let before = metrics.messages_dispatch_total();
    for i in 0..MESSAGES {
        let record = DerivedRecordId::try_new(config.source_epoch, i * size, MESSAGE_SIZE)
            .expect("the fixed-size dispatch workload has valid source offsets");
        let request = TieredDispatchRequest {
            topic: "TieredDispatch".into(),
            queue_id: (i % queues) as i32,
            queue_offset: (i / queues) as i64,
            commit_log_offset: (i * size) as i64,
            message_size: MESSAGE_SIZE as i32,
            tags_code: 7,
            store_timestamp: 1_700_000_000_000 + i as i64,
            keys: Some(format!("key-{i:06}")),
            uniq_key: Some(format!("uniq-{i:06}")),
            offset_id: None,
            sys_flag: 0,
            body: Some(Bytes::from(vec![i as u8; MESSAGE_SIZE as usize])),
        };
        dispatcher.dispatch_derived(record, request).await?;
    }

    // A full channel can drain before the last index write and checkpoint.
    // Shutdown has a separate short grace period and is not the completion signal.
    tokio::time::timeout(Duration::from_secs(120), async {
        loop {
            let health = dispatcher.health();
            if health.cursor().is_some_and(|c| c.next_offset() == MESSAGES * size)
                && health.retry_count() == 0
                && health.is_ready()
            {
                return metrics.messages_dispatch_total() - before;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(Into::into)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IoBudgetReport {
    pub messages: u64,
    pub metadata_persists: u64,
    pub provider_reads: u64,
    pub provider_writes: u64,
    pub provider_bytes_written: u64,
}

impl IoBudgetReport {
    pub fn between(
        messages: u64,
        before: (u64, PosixProviderIoSnapshot),
        after: (u64, PosixProviderIoSnapshot),
    ) -> Self {
        Self {
            messages,
            metadata_persists: after.0 - before.0,
            provider_reads: after.1.read_operations - before.1.read_operations,
            provider_writes: after.1.write_operations - before.1.write_operations,
            provider_bytes_written: after.1.bytes_written - before.1.bytes_written,
        }
    }

    pub fn per_message(&self, total: u64) -> f64 {
        if self.messages == 0 {
            0.0
        } else {
            total as f64 / self.messages as f64
        }
    }

    pub fn metadata_persists_per_message(&self) -> f64 {
        self.per_message(self.metadata_persists)
    }

    pub fn provider_reads_per_message(&self) -> f64 {
        self.per_message(self.provider_reads)
    }

    pub fn provider_writes_per_message(&self) -> f64 {
        self.per_message(self.provider_writes)
    }

    pub fn provider_bytes_written_per_message(&self) -> f64 {
        self.per_message(self.provider_bytes_written)
    }
}

/// Count just the supplied dispatch interval, excluding setup and shutdown.
pub async fn measure(
    metadata: &JsonMetadataStore,
    provider: &PosixProvider,
    workload: impl Future<Output = DispatchResult<u64>>,
) -> DispatchResult<IoBudgetReport> {
    let snapshot = || (metadata.successful_persist_count(), provider.io_snapshot());
    let before = snapshot();
    let messages = workload.await?;
    Ok(IoBudgetReport::between(messages, before, snapshot()))
}

use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::StoreError;
use rocketmq_tieredstore::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueRange, LocalQueueSource};
use rocketmq_tieredstore::dispatcher::pull::PullDispatcher;

/// Same data, keys and timestamps as the single-queue push workload.
pub struct PullSource;

impl LocalQueueSource for PullSource {
    fn queue_range(&self, _: &str, _: i32) -> Option<LocalQueueRange> {
        Some(LocalQueueRange {
            min_offset: 0,
            max_offset: MESSAGES as i64,
        })
    }
    fn read_units(&self, _: &str, _: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        Ok((from..MESSAGES as i64)
            .take(count)
            .map(|i| LocalCqUnit {
                queue_offset: i,
                commit_log_offset: i * i64::from(MESSAGE_SIZE),
                size: MESSAGE_SIZE as i32,
                tags_code: 7,
            })
            .collect())
    }
    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        let i = unit.queue_offset;
        Ok(Some(LocalMessage {
            unit: *unit,
            store_timestamp: 1_700_000_000_000 + i,
            keys: Some(format!("key-{i:06}")),
            uniq_key: Some(format!("uniq-{i:06}")),
            bytes: Bytes::from(vec![i as u8; MESSAGE_SIZE as usize]),
        }))
    }
    fn offset_by_time(&self, _: &str, _: i32, _: i64) -> i64 {
        0
    }
}

pub async fn dispatch_pull<P: TieredStoreProvider>(
    dispatcher: &PullDispatcher<P>,
    metrics: &TieredStoreMetrics,
) -> DispatchResult<u64> {
    let before = metrics.messages_dispatch_total();
    dispatcher.watermarks().notify("TieredDispatch", 0, MESSAGES as i64);
    tokio::time::timeout(Duration::from_secs(120), async {
        while metrics.messages_dispatch_total() - before < MESSAGES {
            tokio::task::yield_now().await;
        }
        metrics.messages_dispatch_total() - before
    })
    .await
    .map_err(Into::into)
}
