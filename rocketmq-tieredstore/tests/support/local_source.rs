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
use rocketmq_store_api::StoreError;
use rocketmq_tieredstore::dispatcher::local_source::{LocalCqUnit, LocalMessage, LocalQueueRange, LocalQueueSource};

pub struct Records(pub Vec<Bytes>);

impl LocalQueueSource for Records {
    fn queue_range(&self, _: &str, _: i32) -> Option<LocalQueueRange> {
        Some(LocalQueueRange {
            min_offset: 0,
            max_offset: self.0.len() as i64,
        })
    }

    fn read_units(&self, _: &str, _: i32, from: i64, count: usize) -> Result<Vec<LocalCqUnit>, StoreError> {
        let mut pos = 0;
        Ok(self
            .0
            .iter()
            .enumerate()
            .map(|(i, bytes)| {
                let unit = LocalCqUnit {
                    queue_offset: i as i64,
                    commit_log_offset: pos,
                    size: bytes.len() as i32,
                    tags_code: 0,
                };
                pos += i64::from(unit.size);
                unit
            })
            .skip(from as usize)
            .take(count)
            .collect())
    }

    fn read_message(&self, unit: &LocalCqUnit) -> Result<Option<LocalMessage>, StoreError> {
        let queue_offset = unit.queue_offset;
        Ok(Some(LocalMessage {
            unit: *unit,
            store_timestamp: 1_700_000 + queue_offset,
            keys: Some(if queue_offset == 0 {
                "keyA".into()
            } else {
                format!("key-{queue_offset}")
            }),
            uniq_key: Some(if queue_offset == 0 {
                "uniqA".into()
            } else {
                format!("uniq-{queue_offset}")
            }),
            bytes: self.0[queue_offset as usize].clone(),
        }))
    }

    fn offset_by_time(&self, _: &str, _: i32, _: i64) -> i64 {
        0
    }
}

pub async fn until(condition: impl Fn() -> bool) {
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        while !condition() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pull dispatcher made no progress");
}
