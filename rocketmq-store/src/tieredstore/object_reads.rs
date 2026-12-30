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

//! Object reads use the same local filter, response limits, and failure
//! classifier as the POSIX tier. No object read can advance a WAL pin.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;
use rocketmq_tieredstore::codec::{JavaV1Codec, TieredRecordCodec};
use rocketmq_tieredstore::object_store::backend::s3::S3Backend;
use rocketmq_tieredstore::object_store::backend::RequestContext;
use rocketmq_tieredstore::object_store::policy::TieredDataScopePolicy;
use rocketmq_tieredstore::object_store::reader::{ObjectReader, QueueView, ReadCacheLimits, ReadError};
use rocketmq_tieredstore::object_store::QueueId;
use rocketmq_tieredstore::TieredStorageLevel;
use tokio::time::Instant;

use super::object_batch::{self, read_error};
use super::*;

type QueueBounds = BTreeMap<(String, i32), (i64, i64)>;

pub(super) struct ObjectReads {
    reader: ObjectReader<S3Backend>,
    operation: AtomicU64,
    first: RwLock<QueueBounds>,
}

impl TieredStoreDecorator {
    fn object_reader(&self) -> Result<Option<&ObjectReads>, StoreError> {
        let config = self.store.config();
        let Some(storage) = config.object_storage.as_ref() else {
            return Ok(None);
        };
        if !config.storage_level.enabled() {
            return Ok(None);
        }
        let Some(pin) = &self.pin else { return Ok(None) };
        if let Some(reader) = pin.reader.get() {
            return Ok(Some(reader));
        }
        let Some(backend) = pin.backend.get() else {
            return Ok(None);
        };
        let id = self.store.identity();
        let mut descriptor = TieredDataScopePolicy::from_scope(
            &id.cluster_name,
            &id.broker_name,
            storage.data_scope,
            storage.rules.clone(),
        )
        .map_err(|_| read_error(ReadError::Restricted))?
        .descriptor();
        descriptor.policy_epoch = storage.policy_epoch;
        let policy =
            TieredDataScopePolicy::restore(&id.cluster_name, &id.broker_name, storage.rules.clone(), &descriptor)
                .map_err(|_| read_error(ReadError::Restricted))?;
        Ok(Some(pin.reader.get_or_init(|| ObjectReads {
            reader: ObjectReader::new(
                backend.clone(),
                policy,
                ReadCacheLimits {
                    message_bytes: if config.read_ahead_cache_enable {
                        config.read_ahead_cache_max_bytes
                    } else {
                        0
                    },
                    message_ttl: config.read_ahead_cache_after_read_expire,
                    ..Default::default()
                },
            ),
            operation: AtomicU64::new(0),
            first: RwLock::default(),
        })))
    }

    async fn object_queue(
        &self,
        topic: &str,
        id: i32,
    ) -> Result<Option<(&ObjectReader<S3Backend>, RequestContext, QueueView)>, StoreError> {
        let Some(storage) = self.store.config().object_storage.as_ref() else {
            return Ok(None);
        };
        let Some(binding) = storage.topics.get(topic).filter(|b| id >= 0 && (id as u32) < b.queues) else {
            return Ok(None);
        };
        let Some(objects) = self.object_reader()? else {
            return Ok(None);
        };
        let identity = self.store.identity();
        let queue = QueueId::new(&identity.cluster_name, &identity.broker_name, binding.topic_id, id)
            .map_err(|_| read_error(ReadError::InvalidRange))?;
        let deadline = Instant::now()
            .checked_add(self.store.config().remote_read_timeout)
            .ok_or_else(|| read_error(ReadError::InvalidRange))?;
        let ctx = RequestContext::new(
            deadline,
            objects.operation.fetch_add(1, Ordering::Relaxed),
            storage.writer_epoch,
        );
        let Some(view) = objects.reader.open(&ctx, queue, topic).await.map_err(read_error)? else {
            return Ok(None);
        };
        let cp = view.publication().checkpoint();
        if cp.source_epoch != storage.source_epoch || !self.permits_read(topic) {
            return Err(read_error(ReadError::Restricted));
        }
        let key = (topic.to_owned(), id);
        if let Some(first) = view.first_timestamp_ms() {
            objects.first.write().insert(key, (cp.min_queue_offset as i64, first));
        } else {
            objects.first.write().remove(&key);
        }
        Ok(Some((&objects.reader, ctx, view)))
    }

    pub(super) fn object_earliest(&self, topic: &str, id: i32) -> Option<i64> {
        let objects = self.pin.as_ref()?.reader.get()?;
        let (first, timestamp) = objects.first.read().get(&(topic.to_owned(), id)).copied()?;
        if self
            .object_status()?
            .progress(topic, id)
            .is_some_and(|p| p.first != first as u64 || p.first == p.next)
        {
            return None;
        }
        Some(timestamp)
    }

    pub(super) fn object_minimum(&self, topic: &str, id: i32) -> Option<i64> {
        if let Some(progress) = self.object_status()?.progress(topic, id) {
            return (progress.first < progress.next)
                .then(|| i64::try_from(progress.first).ok())
                .flatten();
        }
        self.pin
            .as_ref()?
            .reader
            .get()?
            .first
            .read()
            .get(&(topic.to_owned(), id))
            .map(|v| v.0)
    }

    pub(super) fn allow_local_on_object_failure(&self, available: bool) -> bool {
        available && self.store.config().storage_level != TieredStorageLevel::Force
    }

    pub(super) async fn object_messages(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
        max_msg_nums: i32,
    ) -> Result<Option<TieredGetMessageResult>, StoreError> {
        let Some((reader, ctx, view)) = self.object_queue(topic, queue_id).await? else {
            return Ok(None);
        };
        let count = (max_msg_nums.max(1) as usize).min(self.store.config().read_ahead_message_count.max(1));
        let batch = object_batch::fetch(reader, &ctx, &view, offset, count, || {
            self.store.consume_queue_min_offset(topic, queue_id)
        })
        .await?;
        if !self.permits_read(topic) {
            return Err(read_error(ReadError::Restricted));
        }
        Ok(batch)
    }

    pub(super) async fn object_query(
        &self,
        topic: &str,
        key: &str,
        limit: i32,
        begin: i64,
        end: i64,
    ) -> Result<Option<TieredQueryResult<Bytes>>, StoreError> {
        let Some(config) = self.store.config().object_storage.as_ref() else {
            return Ok(None);
        };
        let Some(binding) = config.topics.get(topic) else {
            return Ok(None);
        };
        let limit = limit.max(0) as usize;
        let mut values = Vec::new();
        let started = Instant::now();
        for id in 0..binding.queues {
            if values.len() >= limit {
                break;
            }
            if started.elapsed() >= self.store.config().remote_read_timeout {
                return Err(read_error(ReadError::Timeout));
            }
            let Some((reader, ctx, view)) = self.object_queue(topic, id as i32).await? else {
                continue;
            };
            let hits = reader
                .query(&ctx, &view, key, begin..=end, limit - values.len())
                .await
                .map_err(read_error)?;
            values.extend(hits.into_iter().map(|hit| hit.bytes));
        }
        if !self.permits_read(topic) {
            return Err(read_error(ReadError::Restricted));
        }
        Ok((!values.is_empty()).then_some(TieredQueryResult { values }))
    }

    pub(super) async fn object_offset_by_time(
        &self,
        topic: &str,
        queue_id: i32,
        timestamp: i64,
        boundary: BoundaryType,
    ) -> Result<Option<i64>, StoreError> {
        let Some((reader, ctx, view)) = self.object_queue(topic, queue_id).await? else {
            return Ok(None);
        };
        let cp = view.publication().checkpoint();
        if cp.visible_queue_offset == cp.min_queue_offset {
            return Ok(None);
        }
        let offset = match boundary {
            BoundaryType::Lower => reader
                .offset_by_time(&ctx, &view, timestamp)
                .await
                .map_err(read_error)?
                .unwrap_or(cp.visible_queue_offset),
            BoundaryType::Upper => reader
                .last_offset_by_time(&ctx, &view, timestamp)
                .await
                .map_err(read_error)?
                .unwrap_or(cp.min_queue_offset),
        };
        if !self.permits_read(topic) {
            return Err(read_error(ReadError::Restricted));
        }
        Ok(Some(offset as i64))
    }

    pub(super) async fn object_timestamp(
        &self,
        topic: &str,
        queue_id: i32,
        offset: i64,
    ) -> Result<Option<i64>, StoreError> {
        if offset < 0 {
            return Ok(None);
        }
        let Some((reader, ctx, view)) = self.object_queue(topic, queue_id).await? else {
            return Ok(None);
        };
        let messages = reader.read(&ctx, &view, offset as u64, 1).await.map_err(read_error)?;
        if !self.permits_read(topic) {
            return Err(read_error(ReadError::Restricted));
        }
        messages
            .first()
            .map(|msg| {
                JavaV1Codec
                    .decode_commit_log(&msg.bytes)
                    .map(|record| record.meta.store_timestamp)
                    .map_err(|_| read_error(ReadError::Corrupt))
            })
            .transpose()
    }
}
