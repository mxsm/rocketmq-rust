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

use bytes::Bytes;
use rocketmq_runtime::RuntimeContext;
use rocketmq_store_api::StoreError;
use rocketmq_tieredstore::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueRange, LocalQueueSource};
use rocketmq_tieredstore::TieredLifecycle;
use rocketmq_tieredstore::TieredMessageFetcher;
use rocketmq_tieredstore::TieredStorageLevel;
use rocketmq_tieredstore::TieredStore;
use rocketmq_tieredstore::TieredStoreConfig;
use std::sync::Arc;
use std::time::Duration;

struct OneMessage(Bytes);

impl LocalQueueSource for OneMessage {
    fn queue_range(&self, topic: &str, id: i32) -> Option<LocalQueueRange> {
        (topic == "ExampleTopic" && id == 0).then_some(LocalQueueRange {
            min_offset: 0,
            max_offset: 1,
        })
    }

    fn read_units(&self, topic: &str, id: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        if from != 0 || count == 0 || self.queue_range(topic, id).is_none() {
            return Ok(Vec::new());
        }
        Ok(vec![LocalCqUnit {
            queue_offset: 0,
            commit_log_offset: 0,
            size: self.0.len() as i32,
            tags_code: 0,
        }])
    }

    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        Ok(Some(LocalMessage {
            unit: *unit,
            store_timestamp: 1_700_000_000,
            keys: Some("example-key".into()),
            uniq_key: Some("example-uniq".into()),
            bytes: self.0.clone(),
        }))
    }

    fn offset_by_time(&self, _: &str, _: i32, _: i64) -> i64 {
        0
    }
}

#[tokio::main]
async fn main() -> Result<(), StoreError> {
    let temp_dir = tempfile::tempdir().map_err(|source| {
        StoreError::new(
            &rocketmq_error::STORAGE_INTERNAL_FAILURE,
            rocketmq_store_api::StoreOperation::Load,
        )
        .in_component(rocketmq_store_api::StoreComponent::TieredStore)
        .with_source(source)
    })?;
    let runtime = RuntimeContext::from_current("tieredstore-example");
    let Some(store) = TieredStore::new(
        TieredStoreConfig {
            storage_level: TieredStorageLevel::Force,
            storage_provider_id: "memory".to_owned(),
            store_path_root_dir: temp_dir.path().join("tieredstore"),
            group_commit_count: 1,
            ..TieredStoreConfig::default()
        },
        runtime.root_group().clone(),
    )?
    else {
        eprintln!("tiered store configuration is invalid");
        return Ok(());
    };

    let body = Bytes::from_static(b"hello-tieredstore");
    let store = store.with_local_source(Some(Arc::new(OneMessage(body.clone()))))?;
    store.load().await?;
    store.start().await?;
    let pull = store.pull_dispatcher().expect("source attached");
    pull.watermarks().notify("ExampleTopic", 0, 1);
    tokio::time::timeout(Duration::from_secs(5), async {
        while store.metrics().messages_dispatch_total() != 1 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("timed out waiting for the queue");
    store.shutdown().await?;

    let fetched = store.fetcher().get_message("ExampleTopic".to_owned(), 0, 0, 1).await?;
    assert_eq!(fetched.messages.len(), 1);
    assert_eq!(fetched.messages[0].bytes, body);
    println!(
        "tieredstore fetched status={:?}, message_count={}",
        fetched.status,
        fetched.messages.len()
    );
    Ok(())
}
