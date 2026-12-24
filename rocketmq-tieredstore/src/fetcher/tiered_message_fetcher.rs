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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use rocketmq_model::boundary_type::BoundaryType;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::StoreError;
use rocketmq_store_api::StoreOperation;

use crate::config::TieredStoreConfig;
use crate::file::ConsumeQueueUnit;
use crate::file::FileSegmentType;
use crate::file::TieredFlatFileStore;
use crate::file::CONSUME_QUEUE_UNIT_SIZE;
use crate::provider::TieredStoreProvider;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TieredGetMessageStatus {
    Found,
    NoMatchedMessage,
    OffsetFoundNull,
    OffsetOverflowBadly,
    OffsetOverflowOne,
    OffsetTooSmall,
    #[default]
    NoMatchedLogicQueue,
}

/// A payload and its original consume-queue metadata, in queue order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TieredMessage {
    pub queue_offset: i64,
    pub tags_code: i64,
    pub bytes: Bytes,
}

#[derive(Debug, Default)]
pub struct TieredGetMessageResult {
    pub status: TieredGetMessageStatus,
    pub messages: Vec<TieredMessage>,
    pub min_offset: i64,
    pub max_offset: i64,
    pub next_begin_offset: i64,
}

#[derive(Debug, Default)]
pub struct TieredQueryResult<T> {
    pub values: Vec<T>,
}

#[allow(async_fn_in_trait)]
pub trait TieredMessageFetcher: Send + Sync {
    async fn get_message(
        &self,
        topic: String,
        queue_id: i32,
        queue_offset: i64,
        max_msg_nums: i32,
    ) -> Result<TieredGetMessageResult, StoreError>;

    async fn get_message_timestamp(&self, topic: String, queue_id: i32, queue_offset: i64) -> Result<i64, StoreError>;

    async fn get_offset_by_time(&self, topic: String, queue_id: i32, timestamp_millis: i64) -> Result<i64, StoreError>;

    async fn get_offset_by_time_with_boundary(
        &self,
        topic: String,
        queue_id: i32,
        timestamp_millis: i64,
        boundary_type: BoundaryType,
    ) -> Result<i64, StoreError>;

    async fn query_message(
        &self,
        topic: String,
        key: String,
        max_num: i32,
        begin: i64,
        end: i64,
    ) -> Result<TieredQueryResult<Bytes>, StoreError>;
}

#[derive(Clone)]
pub struct DefaultTieredMessageFetcher<P>
where
    P: TieredStoreProvider,
{
    config: Arc<TieredStoreConfig>,
    flat_file_store: Arc<TieredFlatFileStore<P>>,
    metrics: Arc<TieredStoreMetrics>,
    crc_failures: Arc<AtomicU64>,
}

impl<P> DefaultTieredMessageFetcher<P>
where
    P: TieredStoreProvider,
{
    pub fn new(config: Arc<TieredStoreConfig>, flat_file_store: Arc<TieredFlatFileStore<P>>) -> Self {
        Self::new_with_metrics(config, flat_file_store, Arc::new(TieredStoreMetrics::default()))
    }

    pub fn new_with_metrics(
        config: Arc<TieredStoreConfig>,
        flat_file_store: Arc<TieredFlatFileStore<P>>,
        metrics: Arc<TieredStoreMetrics>,
    ) -> Self {
        Self {
            config,
            flat_file_store,
            metrics,
            crc_failures: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Number of invalid frames rejected by this fetcher, including prefetch
    /// attempts and key queries. Clones share the same counter.
    pub fn crc_failures(&self) -> u64 {
        self.crc_failures.load(Ordering::Relaxed)
    }

    #[inline]
    fn verify_frame(&self, bytes: &Bytes) -> Result<(), StoreError> {
        if self.config.crc_check_enable {
            crate::crc::verify(bytes).map_err(|cause| {
                self.crc_failures.fetch_add(1, Ordering::Relaxed);
                // The existing read policy falls back only with a local copy.
                crate::error::source_error(&rocketmq_error::STORAGE_READ_FAILED, StoreOperation::Read, cause)
            })?;
        }
        Ok(())
    }

    pub fn metrics(&self) -> Arc<TieredStoreMetrics> {
        self.metrics.clone()
    }

    /// The store bridge supplies the consumer group for sequential prediction.
    /// Standalone reads can reuse payloads without influencing that history.
    pub async fn get_message_for_group(
        &self,
        group: &str,
        topic: String,
        queue_id: i32,
        queue_offset: i64,
        max_msg_nums: i32,
    ) -> Result<TieredGetMessageResult, StoreError> {
        self.metrics.record_fetch_request();
        let started = std::time::Instant::now();
        let result = self
            .fetch(group, Arc::from(topic), queue_id, queue_offset, max_msg_nums)
            .await;
        let success = result.as_ref().is_ok_and(|r| r.status == TieredGetMessageStatus::Found);
        self.metrics
            .record_api_latency("get_message", success, started.elapsed().as_millis() as u64);
        result
    }

    async fn fetch(
        &self,
        group: &str,
        topic: Arc<str>,
        id: i32,
        start: i64,
        requested: i32,
    ) -> Result<TieredGetMessageResult, StoreError> {
        let cache = &self.flat_file_store.read_ahead_cache;
        let limit = requested
            .max(1)
            .min(i32::try_from(self.config.read_ahead_message_count.max(1)).unwrap_or(i32::MAX));
        if !cache.enabled() {
            return cache
                .remote
                .read(self.get_message_inner(&topic, id, start, limit))
                .await;
        }
        let epoch = cache.epoch();
        let mut cached = None;
        if let Some(file) = self.flat_file_store.get(&topic, id) {
            let min = file.consume_queue_min_offset();
            let max = file.consume_queue_commit_offset();
            if (min..max).contains(&start) {
                let count = (max - start).min(i64::from(limit)) as usize;
                if let Some(messages) =
                    cache.lookup(&topic, id, start, count, self.config.read_ahead_message_size.max(1))
                {
                    if cache.epoch() == epoch && file.active().is_some() && file.consume_queue_min_offset() <= start {
                        cached = Some(TieredGetMessageResult {
                            status: TieredGetMessageStatus::Found,
                            next_begin_offset: start + messages.len() as i64,
                            messages,
                            min_offset: min,
                            max_offset: max,
                        });
                    }
                }
            }
        }
        let result = if let Some(hit) = cached {
            self.metrics
                .record_read_ahead_cache_hit(true, hit.messages.len() as u64);
            hit
        } else {
            // Include the adjacent batch in the initial coalesced read. This
            // seeds the next request before the first sequential pair exists.
            let window = if group.is_empty() {
                limit
            } else {
                limit.saturating_mul(2)
            };
            let mut fetched = cache
                .remote
                .read(async {
                    match self.get_message_inner(&topic, id, start, window).await {
                        Err(_) if window > limit => self.get_message_inner(&topic, id, start, limit).await,
                        other => other,
                    }
                })
                .await?;
            let delivered = fetched.messages.len().min(limit as usize);
            cache.publish(epoch, &topic, id, &fetched.messages, delivered);
            if fetched.messages.len() > delivered
                || (delivered == limit as usize
                    && fetched.status == TieredGetMessageStatus::OffsetFoundNull
                    && window > limit)
            {
                fetched.messages.truncate(delivered);
                fetched.next_begin_offset = start + delivered as i64;
                fetched.status = TieredGetMessageStatus::Found;
            }
            fetched
        };
        self.metrics
            .record_read_ahead_cache_access(!result.messages.is_empty(), result.messages.len() as u64);
        let next = result.next_begin_offset;
        if !result.messages.is_empty()
            && epoch == cache.epoch()
            && cache.remote.sequential(group, &topic, id, start, next)
        {
            // Allow time for two remote reads and admission of the next
            // window. Keep room for both the current and next windows and
            // their underlying ranges. The cache enforces the exact byte cap.
            let bytes = result.messages.iter().map(|m| m.bytes.len()).sum::<usize>();
            let average = bytes.div_ceil(result.messages.len()).max(1);
            let capacity =
                (self.config.read_ahead_cache_max_bytes / 4 / average).min(self.config.read_ahead_message_count);
            let window = limit
                .saturating_mul(16)
                .min(i32::try_from(capacity).unwrap_or(i32::MAX));
            if window == 0 {
                return Ok(result);
            }
            let lead = (i64::from(window) / 2).max(1);
            let end = next.saturating_add(lead).min(result.max_offset);
            if let Some(from) = cache.prefetch_start(&topic, id, next..end) {
                let fetcher = self.clone();
                cache
                    .remote
                    .schedule((topic.clone(), id), self.metrics.clone(), async move {
                        let batch = fetcher.get_message_inner(&topic, id, from, window).await?;
                        fetcher
                            .flat_file_store
                            .read_ahead_cache
                            .publish(epoch, &topic, id, &batch.messages, 0);
                        Ok(())
                    });
            }
        }
        Ok(result)
    }

    async fn get_message_inner(
        &self,
        topic: &str,
        queue_id: i32,
        queue_offset: i64,
        max_msg_nums: i32,
    ) -> Result<TieredGetMessageResult, StoreError> {
        let Some(flat_file) = self.flat_file_store.get(topic, queue_id) else {
            return Ok(TieredGetMessageResult {
                status: TieredGetMessageStatus::NoMatchedLogicQueue,
                ..TieredGetMessageResult::default()
            });
        };

        let min_offset = flat_file.consume_queue_min_offset();
        let max_offset = flat_file.consume_queue_commit_offset();
        if max_offset <= min_offset {
            return Ok(TieredGetMessageResult {
                status: TieredGetMessageStatus::NoMatchedMessage,
                min_offset,
                max_offset,
                next_begin_offset: max_offset,
                ..TieredGetMessageResult::default()
            });
        }
        if queue_offset < min_offset {
            return Ok(TieredGetMessageResult {
                status: TieredGetMessageStatus::OffsetTooSmall,
                min_offset,
                max_offset,
                next_begin_offset: min_offset,
                ..TieredGetMessageResult::default()
            });
        }
        if queue_offset == max_offset {
            return Ok(TieredGetMessageResult {
                status: TieredGetMessageStatus::OffsetOverflowOne,
                min_offset,
                max_offset,
                next_begin_offset: max_offset,
                ..TieredGetMessageResult::default()
            });
        }
        if queue_offset > max_offset {
            return Ok(TieredGetMessageResult {
                status: TieredGetMessageStatus::OffsetOverflowBadly,
                min_offset,
                max_offset,
                next_begin_offset: max_offset,
                ..TieredGetMessageResult::default()
            });
        }

        let count = (max_msg_nums.max(1) as usize)
            .min(self.config.read_ahead_message_count.max(1))
            .min(usize::try_from(max_offset - queue_offset).unwrap_or(usize::MAX));
        let unit_size = CONSUME_QUEUE_UNIT_SIZE as u64;
        let byte_offset = (queue_offset as u64)
            .checked_mul(unit_size)
            .ok_or_else(|| crate::error::request_invalid(StoreOperation::Read))?;
        let expired = || {
            let min = flat_file.consume_queue_min_offset();
            let max = flat_file.consume_queue_commit_offset();
            TieredGetMessageResult {
                status: if min >= max {
                    TieredGetMessageStatus::NoMatchedMessage
                } else if queue_offset < min {
                    TieredGetMessageStatus::OffsetTooSmall
                } else {
                    TieredGetMessageStatus::OffsetFoundNull
                },
                min_offset: min,
                max_offset: max,
                next_begin_offset: min,
                messages: Vec::new(),
            }
        };
        let Some(chunks) = flat_file
            .read_batch_range(FileSegmentType::ConsumeQueue, byte_offset, count as u64 * unit_size)
            .await?
        else {
            return Ok(expired());
        };
        let mut result = TieredGetMessageResult {
            status: TieredGetMessageStatus::Found,
            min_offset,
            max_offset,
            next_begin_offset: queue_offset,
            messages: Vec::new(),
        };
        let mut units = Vec::with_capacity(count.min(32));
        let mut total = 0usize;
        let mut limited = false;
        let budget = self.config.read_ahead_message_size.max(1);
        for raw in chunks
            .iter()
            .flat_map(|chunk| chunk.chunks_exact(CONSUME_QUEUE_UNIT_SIZE))
        {
            let unit = ConsumeQueueUnit::decode_slice(StoreOperation::Read, raw)?;
            if unit.commit_log_offset < 0 || unit.size <= 0 {
                result.status = TieredGetMessageStatus::OffsetFoundNull;
                break;
            }
            // As on the local path, an oversized first message must make progress.
            if !units.is_empty() && unit.size as usize > budget.saturating_sub(total) {
                limited = true;
                break;
            }
            total += unit.size as usize;
            units.push(unit);
        }
        if units.len() < count && !limited && result.status == TieredGetMessageStatus::Found {
            let gap = queue_offset + units.len() as i64;
            let next = flat_file.next_queue_extent(gap);
            if units.is_empty() {
                result.status = TieredGetMessageStatus::OffsetFoundNull;
                result.next_begin_offset = next.unwrap_or(gap);
            } else if next.is_none() {
                result.status = TieredGetMessageStatus::OffsetFoundNull;
            }
        }

        // Usually the queue occupies a single run. A retry can leave
        // unreferenced physical bytes, which must never enter the result.
        result.messages.reserve(units.len());
        for run in
            units.chunk_by(|a, b| a.commit_log_offset.checked_add(i64::from(a.size)) == Some(b.commit_log_offset))
        {
            let (Some(first), Some(last)) = (run.first(), run.last()) else {
                continue;
            };
            let start = first.commit_log_offset as u64;
            let end = last.commit_log_offset as u64 + last.size as u64;
            let Some(chunks) = flat_file
                .read_batch_range(FileSegmentType::CommitLog, start, end - start)
                .await?
            else {
                return Ok(expired());
            };
            let mut chunks = chunks.into_iter();
            let mut remaining = Bytes::new();
            for unit in run {
                if remaining.is_empty() {
                    remaining = chunks.next().unwrap_or_default();
                }
                // Individual messages never straddle a segment. Preserve a
                // complete prefix when a later reference cannot be resolved.
                if remaining.len() < unit.size as usize {
                    result.status = TieredGetMessageStatus::OffsetFoundNull;
                    return Ok(if queue_offset < flat_file.consume_queue_min_offset() {
                        expired()
                    } else {
                        result
                    });
                }
                // The store applies CQ tag matching before its CommitLog
                // predicate and counts only matches against the client limit.
                let bytes = remaining.split_to(unit.size as usize);
                self.verify_frame(&bytes)?;
                result.messages.push(TieredMessage {
                    queue_offset: result.next_begin_offset,
                    tags_code: unit.tags_code,
                    bytes,
                });
                result.next_begin_offset += 1;
            }
        }
        if queue_offset < flat_file.consume_queue_min_offset() {
            return Ok(expired());
        }
        Ok(result)
    }
}

impl<P> TieredMessageFetcher for DefaultTieredMessageFetcher<P>
where
    P: TieredStoreProvider,
{
    async fn get_message(
        &self,
        topic: String,
        queue_id: i32,
        queue_offset: i64,
        max_msg_nums: i32,
    ) -> Result<TieredGetMessageResult, StoreError> {
        self.get_message_for_group("", topic, queue_id, queue_offset, max_msg_nums)
            .await
    }

    async fn get_message_timestamp(&self, topic: String, queue_id: i32, queue_offset: i64) -> Result<i64, StoreError> {
        let started = std::time::Instant::now();
        let Some(flat_file) = self.flat_file_store.get(&topic, queue_id) else {
            self.metrics
                .record_api_latency("get_message_timestamp", false, started.elapsed().as_millis() as u64);
            return Ok(-1);
        };
        let timestamp = if queue_offset.saturating_add(1) == flat_file.consume_queue_commit_offset() {
            flat_file.max_store_timestamp()
        } else {
            self.flat_file_store
                .read_ahead_cache
                .remote
                .read(flat_file.read_message_store_timestamp(queue_offset))
                .await?
                .unwrap_or(-1)
        };
        self.metrics.record_api_latency(
            "get_message_timestamp",
            timestamp >= 0,
            started.elapsed().as_millis() as u64,
        );
        Ok(timestamp)
    }

    async fn get_offset_by_time(&self, topic: String, queue_id: i32, timestamp_millis: i64) -> Result<i64, StoreError> {
        self.get_offset_by_time_with_boundary(topic, queue_id, timestamp_millis, BoundaryType::Lower)
            .await
    }

    async fn get_offset_by_time_with_boundary(
        &self,
        topic: String,
        queue_id: i32,
        timestamp_millis: i64,
        boundary_type: BoundaryType,
    ) -> Result<i64, StoreError> {
        let started = std::time::Instant::now();
        let Some(flat_file) = self.flat_file_store.get(&topic, queue_id) else {
            self.metrics.record_api_latency(
                "get_offset_by_time_with_boundary",
                false,
                started.elapsed().as_millis() as u64,
            );
            return Ok(-1);
        };
        let result = self
            .flat_file_store
            .read_ahead_cache
            .remote
            .read(flat_file.queue_offset_by_time_with_boundary(timestamp_millis, boundary_type))
            .await;
        self.metrics.record_api_latency(
            "get_offset_by_time_with_boundary",
            result.as_ref().map(|offset| *offset >= 0).unwrap_or(false),
            started.elapsed().as_millis() as u64,
        );
        result
    }

    async fn query_message(
        &self,
        topic: String,
        key: String,
        max_num: i32,
        begin: i64,
        end: i64,
    ) -> Result<TieredQueryResult<Bytes>, StoreError> {
        let started = std::time::Instant::now();
        self.flat_file_store
            .read_ahead_cache
            .remote
            .read(async {
                let max_num = max_num.max(0) as usize;
                let entries = self
                    .flat_file_store
                    .query_index_entries(&topic, &key, max_num, begin, end)
                    .await?;
                if entries.is_empty() {
                    self.metrics
                        .record_api_latency("query_message", false, started.elapsed().as_millis() as u64);
                    return Ok(TieredQueryResult::default());
                }

                let mut values = Vec::with_capacity(entries.len());
                for entry in entries {
                    if values.len() >= max_num {
                        break;
                    }
                    let Some(flat_file) = self.flat_file_store.get(&entry.topic, entry.queue_id) else {
                        continue;
                    };
                    if let Some(message) = flat_file
                        .read_retained_message(entry.commit_log_offset, entry.message_size)
                        .await?
                    {
                        self.verify_frame(&message)?;
                        if self.flat_file_store.index.matches(&entry, &message)? {
                            values.push(message);
                        }
                    }
                }
                let success = !values.is_empty();
                self.metrics
                    .record_api_latency("query_message", success, started.elapsed().as_millis() as u64);
                Ok(TieredQueryResult { values })
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use bytes::Bytes;
    use bytes::BytesMut;
    use rocketmq_store_api::StoreError;

    use super::*;
    use crate::config::TieredStoreConfig;
    use crate::file::flat_file_store::IndexFixture;
    use crate::file::TieredFileSegment;
    use crate::file::TieredFlatFileStore;
    use crate::metadata::FileSegmentMetadata;
    use crate::metadata::JsonMetadataStore;
    #[cfg(feature = "serde")]
    use crate::metadata::TieredMetadataStore;
    use crate::provider::MemoryProvider;
    use crate::provider::TieredStoreProvider;

    #[derive(Clone, Default)]
    struct CountingProvider {
        inner: MemoryProvider,
        reads: Arc<AtomicUsize>,
        pause_at: Arc<AtomicUsize>,
        fail_at: Arc<AtomicUsize>,
        delayed: Arc<std::sync::atomic::AtomicBool>,
        entered: Arc<tokio::sync::Notify>,
        resume: Arc<tokio::sync::Notify>,
    }

    impl CountingProvider {
        fn reset_reads(&self) {
            self.reads.store(0, Ordering::Release);
        }

        fn read_count(&self) -> usize {
            self.reads.load(Ordering::Acquire)
        }
    }

    impl TieredStoreProvider for CountingProvider {
        async fn create_segment(
            &self,
            _operation: rocketmq_store_api::StoreOperation,
            path: String,
            segment_type: FileSegmentType,
            base_offset: u64,
            max_size: u64,
        ) -> Result<TieredFileSegment<Self>, StoreError> {
            Ok(TieredFileSegment::new(
                path.clone(),
                segment_type,
                base_offset,
                max_size,
                FileSegmentMetadata::new(path, segment_type, base_offset),
                self.clone(),
            ))
        }

        async fn segment_size(
            &self,
            operation: rocketmq_store_api::StoreOperation,
            path: String,
        ) -> Result<u64, StoreError> {
            self.inner.segment_size(operation, path).await
        }

        async fn read(
            &self,
            operation: rocketmq_store_api::StoreOperation,
            path: String,
            position: u64,
            length: usize,
        ) -> Result<Bytes, StoreError> {
            let n = self.reads.fetch_add(1, Ordering::AcqRel) + 1;
            if self.delayed.load(Ordering::Acquire) {
                // Let the consumer issue another pull while each range is outstanding.
                tokio::task::yield_now().await;
            }
            if n == self.fail_at.load(Ordering::Acquire) {
                return Err(crate::error::unavailable(operation));
            }
            if self.pause_at.load(Ordering::Acquire) == n {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            self.inner.read(operation, path, position, length).await
        }

        async fn write(
            &self,
            operation: rocketmq_store_api::StoreOperation,
            path: String,
            position: u64,
            data: Bytes,
        ) -> Result<usize, StoreError> {
            self.inner.write(operation, path, position, data).await
        }

        async fn delete(&self, operation: rocketmq_store_api::StoreOperation, path: String) -> Result<(), StoreError> {
            self.inner.delete(operation, path).await
        }
    }

    async fn batch_fixture(
        dir: &tempfile::TempDir,
        config: TieredStoreConfig,
        sizes: &[usize],
    ) -> Result<(DefaultTieredMessageFetcher<CountingProvider>, CountingProvider), StoreError> {
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: dir.path().into(),
            storage_provider_id: "memory".into(),
            ..config
        });
        let provider = CountingProvider::default();
        let files = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            Arc::new(JsonMetadataStore::new(config.clone())),
            provider.clone(),
        ));
        let file = files.get_or_create("Batch".into(), 0)?;
        for (i, &size) in sizes.iter().enumerate() {
            let timestamp = i as i64 + 1;
            let body = Bytes::from(vec![i as u8; size]);
            let offset = file.append_commit_log(body, timestamp).await?;
            file.append_consume_queue(
                i as i64 + 7,
                ConsumeQueueUnit {
                    commit_log_offset: offset as i64,
                    size: size as i32,
                    tags_code: 91 - i as i64,
                },
                timestamp,
            )
            .await?;
        }
        file.commit().await?;
        provider.reset_reads();
        Ok((DefaultTieredMessageFetcher::new(config, files), provider))
    }

    #[tokio::test]
    async fn batch_read_crosses_three_logs_and_two_queues() -> Result<(), StoreError> {
        let dir = tempfile::tempdir().unwrap();
        let (fetcher, provider) = batch_fixture(
            &dir,
            TieredStoreConfig {
                read_ahead_cache_enable: false,
                commit_log_segment_size: 16,
                consume_queue_segment_size: 60,
                ..Default::default()
            },
            &[8; 6],
        )
        .await?;
        let result = fetcher.get_message("Batch".into(), 0, 7, 32).await?;
        assert_eq!(result.status, TieredGetMessageStatus::Found);
        assert_eq!(
            (result.min_offset, result.max_offset, result.next_begin_offset),
            (7, 13, 13)
        );
        assert_eq!(result.messages.len(), 6);
        for (i, msg) in result.messages.iter().enumerate() {
            assert_eq!(msg.bytes.as_ref(), &[i as u8; 8]);
            assert_eq!(msg.tags_code, 91 - i as i64);
            assert_eq!(msg.queue_offset, 7 + i as i64);
        }
        assert_eq!(provider.read_count(), 5);
        Ok(())
    }

    #[tokio::test]
    async fn batch_read_limits_io_before_the_next_segment_and_allows_an_oversize_first_message(
    ) -> Result<(), StoreError> {
        let dir = tempfile::tempdir().unwrap();
        let (fetcher, provider) = batch_fixture(
            &dir,
            TieredStoreConfig {
                read_ahead_cache_enable: false,
                commit_log_segment_size: 16,
                read_ahead_message_size: 12,
                ..Default::default()
            },
            &[5, 7, 16, 1],
        )
        .await?;
        for (start, count, bytes) in [(7, 2, 12), (8, 1, 7), (9, 1, 16)] {
            provider.reset_reads();
            let result = fetcher.get_message("Batch".into(), 0, start, 8).await?;
            assert_eq!(result.next_begin_offset, start + count);
            assert_eq!(result.messages.iter().map(|m| m.bytes.len()).sum::<usize>(), bytes);
            assert_eq!(provider.read_count(), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn batch_read_uses_one_cache_window_even_across_a_block_boundary() -> Result<(), StoreError> {
        let dir = tempfile::tempdir().unwrap();
        let (fetcher, provider) =
            batch_fixture(&dir, TieredStoreConfig::default(), &[1_000_000, 32_000, 40_000]).await?;
        for expected in [2, 0] {
            provider.reset_reads();
            let result = fetcher.get_message("Batch".into(), 0, 8, 2).await?;
            assert_eq!(result.messages.len(), 2);
            assert_eq!(result.messages[1].bytes.as_ref(), vec![2; 40_000]);
            assert_eq!(provider.read_count(), expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn batch_read_racing_retention_restarts_at_the_new_minimum() -> Result<(), StoreError> {
        for (cache, stop) in [(false, 1), (true, 1), (false, 2), (true, 2)] {
            let dir = tempfile::tempdir().unwrap();
            let (fetcher, provider) = batch_fixture(
                &dir,
                TieredStoreConfig {
                    read_ahead_cache_enable: cache,
                    commit_log_segment_size: 24,
                    consume_queue_segment_size: 60,
                    file_reserved_time: std::time::Duration::from_millis(1),
                    ..Default::default()
                },
                &[8; 6],
            )
            .await?;
            let file = fetcher.flat_file_store.get("Batch", 0).unwrap();
            provider.pause_at.store(stop, Ordering::Release);
            let expire = async {
                provider.entered.notified().await;
                file.cleanup_expired(5).await.unwrap();
                provider.resume.notify_one();
            };
            let (read, ()) = tokio::join!(fetcher.get_message("Batch".into(), 0, 7, 3), expire);
            let result = read?;
            assert!(result.messages.is_empty());
            assert_eq!(
                (result.min_offset, result.next_begin_offset, result.max_offset),
                (10, 10, 13)
            );
            let retry = fetcher
                .get_message("Batch".into(), 0, result.next_begin_offset, 3)
                .await?;
            assert_eq!(retry.messages.len(), 3);
            assert_eq!(retry.messages[0].bytes.as_ref(), &[3; 8]);
        }
        Ok(())
    }

    #[tokio::test]
    async fn batch_read_matches_individual_reads_for_seeded_random_sizes_and_windows() -> Result<(), StoreError> {
        let dir = tempfile::tempdir().unwrap();
        let mut seed = 0x63753_u32;
        let mut number = || {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            seed >> 8
        };
        let sizes = (0..113).map(|_| 1 + number() as usize % 97).collect::<Vec<_>>();
        let (fetcher, _) = batch_fixture(
            &dir,
            TieredStoreConfig {
                commit_log_segment_size: 217,
                consume_queue_segment_size: 140,
                read_ahead_message_size: 377,
                read_ahead_message_count: 11,
                read_ahead_cache_enable: false,
                ..Default::default()
            },
            &sizes,
        )
        .await?;
        let file = fetcher.flat_file_store.get("Batch", 0).unwrap();
        for _ in 0..512 {
            let start = i64::from(number() % 126);
            let count = (number() % 27) as i32 - 3;
            let mut messages = Vec::new();
            let mut total = 0;
            for offset in start..(start + i64::from(count.clamp(1, 11))).min(120) {
                let Some(unit) = file.read_consume_queue_unit(offset).await? else {
                    break;
                };
                let bytes = file
                    .read_commit_log(unit.commit_log_offset as u64, unit.size as usize)
                    .await?
                    .unwrap();
                if total > 0 && total + bytes.len() > 377 {
                    break;
                }
                total += bytes.len();
                messages.push(TieredMessage {
                    queue_offset: offset,
                    tags_code: unit.tags_code,
                    bytes,
                });
            }
            let status = match start {
                ..7 => TieredGetMessageStatus::OffsetTooSmall,
                120 => TieredGetMessageStatus::OffsetOverflowOne,
                121.. => TieredGetMessageStatus::OffsetOverflowBadly,
                _ => TieredGetMessageStatus::Found,
            };
            let actual = fetcher.get_message("Batch".into(), 0, start, count).await?;
            assert_eq!(actual.status, status);
            assert_eq!((actual.min_offset, actual.max_offset), (7, 120));
            assert_eq!(actual.next_begin_offset, start.clamp(7, 120) + messages.len() as i64);
            assert_eq!(actual.messages, messages);
        }
        Ok(())
    }

    #[tokio::test]
    async fn batch_read_preserves_prefix_then_skips_a_logical_hole_and_stops_at_a_bad_reference(
    ) -> Result<(), StoreError> {
        let dir = tempfile::tempdir().unwrap();
        let (fetcher, _) = batch_fixture(&dir, TieredStoreConfig::default(), &[4, 5]).await?;
        let file = fetcher.flat_file_store.get("Batch", 0).unwrap();
        file.roll_after_gap(15).await?;
        let start = file.append_commit_log(Bytes::from_static(b"next"), 3).await?;
        for (offset, pos) in [(15, start as i64), (16, 9999)] {
            file.append_consume_queue(
                offset,
                ConsumeQueueUnit {
                    commit_log_offset: pos,
                    size: 4,
                    tags_code: offset,
                },
                3,
            )
            .await?;
        }
        file.commit().await?;
        let before = fetcher.get_message("Batch".into(), 0, 7, 32).await?;
        assert_eq!(before.status, TieredGetMessageStatus::Found);
        assert_eq!(before.messages.len(), 2);
        assert_eq!(before.next_begin_offset, 9);
        let gap = fetcher.get_message("Batch".into(), 0, 9, 32).await?;
        assert_eq!(gap.status, TieredGetMessageStatus::OffsetFoundNull);
        assert!(gap.messages.is_empty());
        assert_eq!(gap.next_begin_offset, 15);
        let after = fetcher.get_message("Batch".into(), 0, 15, 32).await?;
        assert_eq!(after.status, TieredGetMessageStatus::OffsetFoundNull);
        assert_eq!(after.next_begin_offset, 16);
        assert_eq!(after.messages.len(), 1);
        assert_eq!(after.messages[0].queue_offset, 15);
        assert_eq!(after.messages[0].bytes.as_ref(), b"next");
        Ok(())
    }

    async fn build_fetcher() -> Result<DefaultTieredMessageFetcher<MemoryProvider>, StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(config.clone(), metadata_store, provider));
        let flat_file = flat_file_store.get_or_create("TopicA".to_owned(), 0)?;

        let first_offset = flat_file.append_commit_log(Bytes::from_static(b"msg-a"), 100).await?;
        flat_file
            .append_consume_queue(
                3,
                ConsumeQueueUnit {
                    commit_log_offset: first_offset as i64,
                    size: 5,
                    tags_code: 1,
                },
                100,
            )
            .await?;

        let second_offset = flat_file.append_commit_log(Bytes::from_static(b"msg-b"), 101).await?;
        flat_file
            .append_consume_queue(
                4,
                ConsumeQueueUnit {
                    commit_log_offset: second_offset as i64,
                    size: 5,
                    tags_code: 1,
                },
                101,
            )
            .await?;
        flat_file.commit().await?;

        Ok(DefaultTieredMessageFetcher::new(config, flat_file_store))
    }

    async fn build_timestamp_fetcher() -> Result<DefaultTieredMessageFetcher<MemoryProvider>, StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(config.clone(), metadata_store, provider));
        let flat_file = flat_file_store.get_or_create("TopicA".to_owned(), 0)?;

        for (queue_offset, timestamp) in [(3, 100), (4, 200), (5, 300)] {
            let message = message_with_store_timestamp(timestamp);
            let commit_log_offset = flat_file.append_commit_log(message, timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: 64,
                        tags_code: 1,
                    },
                    timestamp,
                )
                .await?;
        }
        flat_file.commit().await?;

        Ok(DefaultTieredMessageFetcher::new(config, flat_file_store))
    }

    async fn build_query_fetcher(
    ) -> Result<(tempfile::TempDir, DefaultTieredMessageFetcher<MemoryProvider>), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(config.clone(), metadata_store, provider));
        let flat_file = flat_file_store.get_or_create("TopicA".to_owned(), 0)?;

        for (queue_offset, timestamp, body, keys, uniq_key) in [
            (3, 100, Bytes::from_static(b"first"), Some("keyA keyB"), Some("uniqA")),
            (4, 200, Bytes::from_static(b"second"), Some("keyA"), Some("uniqB")),
            (5, 300, Bytes::from_static(b"third"), Some("keyC"), None),
        ] {
            let commit_log_offset = flat_file.append_commit_log(body.clone(), timestamp).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 1,
                    },
                    timestamp,
                )
                .await?;
            flat_file.commit().await?;
            flat_file_store
                .append_index(
                    &IndexFixture {
                        topic: "TopicA".to_owned(),
                        queue_id: 0,
                        queue_offset,
                        message_size: body.len() as i32,
                        store_timestamp: timestamp,
                        keys: keys.map(str::to_owned),
                        uniq_key: uniq_key.map(str::to_owned),
                        offset_id: None,
                    },
                    commit_log_offset,
                )
                .await?;
        }

        Ok((temp_dir, DefaultTieredMessageFetcher::new(config, flat_file_store)))
    }

    fn message_with_store_timestamp(timestamp: i64) -> Bytes {
        let mut bytes = BytesMut::zeroed(64);
        bytes[56..64].copy_from_slice(&timestamp.to_be_bytes());
        bytes.freeze()
    }

    #[tokio::test]
    async fn fetches_messages_by_queue_offset() -> Result<(), StoreError> {
        let fetcher = build_fetcher().await?;

        let result = fetcher.get_message("TopicA".to_owned(), 0, 3, 2).await?;

        assert_eq!(result.status, TieredGetMessageStatus::Found);
        assert_eq!(result.min_offset, 3);
        assert_eq!(result.max_offset, 5);
        assert_eq!(result.next_begin_offset, 5);
        assert_eq!(
            result.messages,
            vec![
                TieredMessage {
                    queue_offset: 3,
                    tags_code: 1,
                    bytes: Bytes::from_static(b"msg-a")
                },
                TieredMessage {
                    queue_offset: 4,
                    tags_code: 1,
                    bytes: Bytes::from_static(b"msg-b")
                },
            ]
        );
        Ok(())
    }

    #[tokio::test]
    async fn fetch_respects_read_ahead_message_size_after_first_message() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            read_ahead_message_count: 10,
            read_ahead_message_size: 6,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(config.clone(), metadata_store, provider));
        let flat_file = flat_file_store.get_or_create("TopicA".to_owned(), 0)?;

        for (queue_offset, body) in [(0, Bytes::from_static(b"first")), (1, Bytes::from_static(b"second"))] {
            let commit_log_offset = flat_file.append_commit_log(body.clone(), 100 + queue_offset).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: body.len() as i32,
                        tags_code: 1,
                    },
                    100 + queue_offset,
                )
                .await?;
        }
        flat_file.commit().await?;
        let fetcher = DefaultTieredMessageFetcher::new(config, flat_file_store);

        let result = fetcher.get_message("TopicA".to_owned(), 0, 0, 10).await?;

        assert_eq!(result.status, TieredGetMessageStatus::Found);
        assert_eq!(result.messages.len(), 1);
        assert_eq!(result.messages[0].bytes, Bytes::from_static(b"first"));
        assert_eq!(result.next_begin_offset, 1);
        Ok(())
    }

    #[tokio::test]
    async fn read_ahead_cache_coalesces_cold_pull_and_eliminates_warm_provider_reads() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            commit_log_segment_size: 1024 * 1024,
            consume_queue_segment_size: 64 * 1024,
            read_ahead_cache_enable: true,
            read_ahead_cache_max_bytes: 4 * 1024 * 1024,
            read_ahead_message_count: 32,
            read_ahead_message_size: 32 * 64,
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = CountingProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            metadata_store,
            provider.clone(),
        ));
        let flat_file = flat_file_store.get_or_create("TopicA".to_owned(), 0)?;
        for queue_offset in 0_i64..32 {
            let message = Bytes::from(vec![queue_offset as u8; 64]);
            let commit_log_offset = flat_file.append_commit_log(message.clone(), queue_offset).await?;
            flat_file
                .append_consume_queue(
                    queue_offset,
                    ConsumeQueueUnit {
                        commit_log_offset: commit_log_offset as i64,
                        size: message.len() as i32,
                        tags_code: queue_offset,
                    },
                    queue_offset,
                )
                .await?;
        }
        flat_file.commit().await?;
        let fetcher = DefaultTieredMessageFetcher::new(config, flat_file_store);

        provider.reset_reads();
        let cold = fetcher.get_message("TopicA".to_owned(), 0, 0, 32).await?;
        assert_eq!(cold.messages.len(), 32);
        assert_eq!(
            provider.read_count(),
            2,
            "cold pull must coalesce CQ and CommitLog reads"
        );

        provider.reset_reads();
        let warm = fetcher.get_message("TopicA".to_owned(), 0, 0, 32).await?;
        assert_eq!(warm.messages, cold.messages);
        assert_eq!(provider.read_count(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn returns_java_aligned_offset_boundaries() -> Result<(), StoreError> {
        let fetcher = build_fetcher().await?;

        let too_small = fetcher.get_message("TopicA".to_owned(), 0, 2, 1).await?;
        assert_eq!(too_small.status, TieredGetMessageStatus::OffsetTooSmall);
        assert_eq!(too_small.next_begin_offset, 3);

        let overflow_one = fetcher.get_message("TopicA".to_owned(), 0, 5, 1).await?;
        assert_eq!(overflow_one.status, TieredGetMessageStatus::OffsetOverflowOne);

        let overflow_badly = fetcher.get_message("TopicA".to_owned(), 0, 6, 1).await?;
        assert_eq!(overflow_badly.status, TieredGetMessageStatus::OffsetOverflowBadly);
        Ok(())
    }

    #[tokio::test]
    async fn missing_flat_file_returns_no_matched_logic_queue() -> Result<(), StoreError> {
        let fetcher = build_fetcher().await?;

        let result = fetcher.get_message("MissingTopic".to_owned(), 0, 0, 1).await?;

        assert_eq!(result.status, TieredGetMessageStatus::NoMatchedLogicQueue);
        Ok(())
    }

    #[tokio::test]
    async fn reads_message_store_timestamp_from_commit_log() -> Result<(), StoreError> {
        let fetcher = build_timestamp_fetcher().await?;

        assert_eq!(fetcher.get_message_timestamp("TopicA".to_owned(), 0, 4).await?, 200);
        assert_eq!(
            fetcher.get_message_timestamp("MissingTopic".to_owned(), 0, 4).await?,
            -1
        );
        Ok(())
    }

    #[tokio::test]
    async fn finds_lower_bound_offset_by_store_timestamp() -> Result<(), StoreError> {
        let fetcher = build_timestamp_fetcher().await?;

        assert_eq!(fetcher.get_offset_by_time("TopicA".to_owned(), 0, 50).await?, 3);
        assert_eq!(fetcher.get_offset_by_time("TopicA".to_owned(), 0, 100).await?, 3);
        assert_eq!(fetcher.get_offset_by_time("TopicA".to_owned(), 0, 150).await?, 4);
        assert_eq!(fetcher.get_offset_by_time("TopicA".to_owned(), 0, 300).await?, 5);
        assert_eq!(fetcher.get_offset_by_time("TopicA".to_owned(), 0, 301).await?, 6);
        assert_eq!(fetcher.get_offset_by_time("MissingTopic".to_owned(), 0, 100).await?, -1);
        Ok(())
    }

    #[tokio::test]
    async fn finds_upper_bound_offset_by_store_timestamp() -> Result<(), StoreError> {
        let fetcher = build_timestamp_fetcher().await?;

        assert_eq!(
            fetcher
                .get_offset_by_time_with_boundary("TopicA".to_owned(), 0, 50, BoundaryType::Upper)
                .await?,
            3
        );
        assert_eq!(
            fetcher
                .get_offset_by_time_with_boundary("TopicA".to_owned(), 0, 100, BoundaryType::Upper)
                .await?,
            3
        );
        assert_eq!(
            fetcher
                .get_offset_by_time_with_boundary("TopicA".to_owned(), 0, 150, BoundaryType::Upper)
                .await?,
            3
        );
        assert_eq!(
            fetcher
                .get_offset_by_time_with_boundary("TopicA".to_owned(), 0, 300, BoundaryType::Upper)
                .await?,
            5
        );
        assert_eq!(
            fetcher
                .get_offset_by_time_with_boundary("TopicA".to_owned(), 0, 301, BoundaryType::Upper)
                .await?,
            5
        );
        assert_eq!(
            fetcher
                .get_offset_by_time_with_boundary("MissingTopic".to_owned(), 0, 100, BoundaryType::Upper)
                .await?,
            -1
        );
        Ok(())
    }

    #[tokio::test]
    async fn queries_messages_by_key_and_time_range() -> Result<(), StoreError> {
        let (_root, fetcher) = build_query_fetcher().await?;

        let result = fetcher
            .query_message("TopicA".to_owned(), "keyA".to_owned(), 10, 0, 250)
            .await?;

        assert_eq!(
            result.values,
            vec![Bytes::from_static(b"first"), Bytes::from_static(b"second")]
        );
        Ok(())
    }

    #[tokio::test]
    async fn queries_messages_by_uniq_key() -> Result<(), StoreError> {
        let (_root, fetcher) = build_query_fetcher().await?;

        let result = fetcher
            .query_message("TopicA".to_owned(), "uniqB".to_owned(), 10, 0, 500)
            .await?;

        assert_eq!(result.values, vec![Bytes::from_static(b"second")]);
        Ok(())
    }

    #[tokio::test]
    async fn query_message_skips_only_hits_that_cleanup_has_deleted() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: root.path().to_path_buf(),
            index_file_max_hash_slot_num: 8,
            index_file_max_index_num: 16,
            ..TieredStoreConfig::default()
        });
        let metadata = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = crate::PosixProvider::new(root.path().to_path_buf());
        let files = Arc::new(TieredFlatFileStore::new(config.clone(), metadata, provider));
        for (queue_id, body) in [(0, "first"), (1, "second"), (2, "third")] {
            let file = files.get_or_create("TopicA".to_owned(), queue_id)?;
            let offset = file.append_commit_log(Bytes::from_static(body.as_bytes()), 100).await?;
            let unit = ConsumeQueueUnit {
                commit_log_offset: offset as i64,
                size: body.len() as i32,
                tags_code: 1,
            };
            file.append_consume_queue(0, unit, 100).await?;
            file.commit().await?;
            let request = IndexFixture {
                topic: "TopicA".to_owned(),
                queue_id,
                queue_offset: 0,
                message_size: body.len() as i32,
                store_timestamp: 100,
                keys: Some("key".to_owned()),
                uniq_key: None,
                offset_id: None,
            };
            files.append_index(&request, offset).await?;
        }
        let log = |queue_id: i32| {
            root.path()
                .join(format!("TopicA/{queue_id}/commitlog"))
                .join(format!("{:020}", 0))
        };
        assert!(log(1).is_file());
        // Cleanup removes the object first and updates the queue afterwards.
        std::fs::remove_file(log(1)).unwrap();
        let fetcher = DefaultTieredMessageFetcher::new(config, files);
        let query = || fetcher.query_message("TopicA".to_owned(), "key".to_owned(), 10, 0, 200);
        assert_eq!(query().await?.values, ["first", "third"].map(Bytes::from));

        // Any other failure must reach the caller.
        std::fs::remove_file(log(2)).unwrap();
        std::fs::create_dir(log(2)).unwrap();
        fetcher
            .flat_file_store
            .read_ahead_cache
            .invalidate_path(&format!("TopicA/2/commitlog/{:020}", 0));
        assert!(query().await.is_err());
        Ok(())
    }

    #[tokio::test]
    async fn query_message_respects_max_num() -> Result<(), StoreError> {
        let (_root, fetcher) = build_query_fetcher().await?;

        let result = fetcher
            .query_message("TopicA".to_owned(), "keyA".to_owned(), 1, 0, 500)
            .await?;

        assert_eq!(result.values, vec![Bytes::from_static(b"second")]);
        Ok(())
    }

    #[cfg(feature = "serde")]
    #[tokio::test]
    async fn query_message_recovers_index_and_segments_after_load() -> Result<(), StoreError> {
        let temp_dir = tempfile::tempdir().map_err(|source| {
            crate::error::source_error(
                &rocketmq_error::STORAGE_INTERNAL_FAILURE,
                rocketmq_store_api::StoreOperation::Load,
                source,
            )
        })?;
        let config = Arc::new(TieredStoreConfig {
            store_path_root_dir: temp_dir.path().to_path_buf(),
            storage_provider_id: "memory".to_owned(),
            ..TieredStoreConfig::default()
        });
        let metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        let provider = MemoryProvider::default();
        let flat_file_store = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            metadata_store.clone(),
            provider.clone(),
        ));
        let flat_file = flat_file_store.get_or_create("TopicA".to_owned(), 0)?;
        let message = Bytes::from_static(b"persisted");
        let commit_log_offset = flat_file.append_commit_log(message.clone(), 100).await?;
        flat_file
            .append_consume_queue(
                3,
                ConsumeQueueUnit {
                    commit_log_offset: commit_log_offset as i64,
                    size: message.len() as i32,
                    tags_code: 1,
                },
                100,
            )
            .await?;
        flat_file.commit().await?;
        flat_file_store
            .append_index(
                &IndexFixture {
                    topic: "TopicA".to_owned(),
                    queue_id: 0,
                    queue_offset: 3,
                    message_size: message.len() as i32,
                    store_timestamp: 100,
                    keys: Some("keyA".to_owned()),
                    uniq_key: None,
                    offset_id: None,
                },
                commit_log_offset,
            )
            .await?;

        let reloaded_metadata_store = Arc::new(JsonMetadataStore::new(config.clone()));
        reloaded_metadata_store.load().await?;
        let reloaded_flat_file_store = Arc::new(TieredFlatFileStore::new(
            config.clone(),
            reloaded_metadata_store,
            provider,
        ));
        reloaded_flat_file_store.load().await?;
        let fetcher = DefaultTieredMessageFetcher::new(config, reloaded_flat_file_store);

        let result = fetcher
            .query_message("TopicA".to_owned(), "keyA".to_owned(), 1, 0, 500)
            .await?;

        assert_eq!(result.values, vec![message]);
        Ok(())
    }

    async fn start_prefetch(
        fetcher: &DefaultTieredMessageFetcher<CountingProvider>,
        runtime: &rocketmq_runtime::RuntimeContext,
    ) -> crate::service::TieredServiceSet<CountingProvider> {
        let services = crate::service::TieredServiceSet::new(runtime.root_group().clone());
        services
            .start_cleanup(
                fetcher.config.clone(),
                fetcher.flat_file_store.clone(),
                tokio_util::sync::CancellationToken::new(),
            )
            .await
            .unwrap();
        services
    }

    async fn pull(
        fetcher: &DefaultTieredMessageFetcher<CountingProvider>,
        group: &str,
        start: i64,
        count: i32,
    ) -> TieredGetMessageResult {
        let result = fetcher
            .get_message_for_group(group, "Batch".into(), 0, start, count)
            .await
            .unwrap();
        assert_eq!(result.status, TieredGetMessageStatus::Found);
        assert_eq!(result.next_begin_offset, start + i64::from(count));
        for (offset, record) in (start..result.next_begin_offset).zip(&result.messages) {
            assert_eq!(record.queue_offset, offset);
            assert_eq!(record.tags_code, 98 - offset);
            assert_eq!(record.bytes[0], (offset - 7) as u8);
        }
        assert_eq!(result.messages.len(), count as usize);
        result
    }

    #[tokio::test]
    async fn sequential_group_serves_nine_subsequent_batches_from_cached_messages() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let runtime = rocketmq_runtime::RuntimeContext::from_current("sequential");
        let (fetcher, provider) = batch_fixture(
            &root,
            TieredStoreConfig {
                delete_file_enable: false,
                ..Default::default()
            },
            &[1024; 320],
        )
        .await?;
        let services = start_prefetch(&fetcher, &runtime).await;
        let metrics = fetcher.metrics();
        pull(&fetcher, "A", 7, 32).await;
        assert_eq!(provider.read_count(), 2);
        let base = metrics.read_ahead_cache_access_total();
        let hits = metrics.read_ahead_cache_hit_total();
        for batch in 1..10 {
            pull(&fetcher, "A", 7 + batch * 32, 32).await;
            // Give the service its turn on the single-thread runtime.
            tokio::task::yield_now().await;
        }
        let accesses = metrics.read_ahead_cache_access_total() - base;
        let hits = metrics.read_ahead_cache_hit_total() - hits;
        println!(
            "Sequential batches 2 to 10: {hits}/{accesses} message hits, {} provider reads total",
            provider.read_count()
        );
        assert_eq!(accesses, 288);
        assert!(hits * 10 >= accesses * 9);
        assert_eq!(provider.read_count(), 4);
        assert!(fetcher.flat_file_store.read_ahead_cache.retained_bytes() <= fetcher.config.read_ahead_cache_max_bytes);
        assert_eq!(services.task_count().await, 2);
        fetcher.flat_file_store.delete_topic("Batch").await?;
        assert_eq!(fetcher.flat_file_store.read_ahead_cache.retained_bytes(), 0);
        assert!(fetcher
            .get_message_for_group("A", "Batch".into(), 0, 7, 1)
            .await?
            .messages
            .is_empty());
        services.shutdown().await?;
        assert_eq!(services.task_count().await, 0);
        Ok(())
    }

    #[tokio::test]
    async fn sustained_pulls_across_delayed_windows() -> Result<(), StoreError> {
        const BATCHES: usize = 96;
        const COUNT: usize = 32;
        let root = tempfile::tempdir().unwrap();
        let runtime = rocketmq_runtime::RuntimeContext::from_current("sustained");
        let (fetcher, provider) = batch_fixture(
            &root,
            TieredStoreConfig {
                delete_file_enable: false,
                read_ahead_cache_max_bytes: 2 * 1024 * 1024,
                ..Default::default()
            },
            &[1024; BATCHES * COUNT],
        )
        .await?;
        let services = start_prefetch(&fetcher, &runtime).await;
        let metrics = fetcher.metrics();
        provider.delayed.store(true, Ordering::Release);
        for batch in 0..BATCHES {
            pull(&fetcher, "Steady", 7 + (batch * COUNT) as i64, COUNT as i32).await;
            assert!(
                fetcher.flat_file_store.read_ahead_cache.retained_bytes() <= fetcher.config.read_ahead_cache_max_bytes
            );
            tokio::task::yield_now().await;
        }
        let hits = metrics.read_ahead_cache_hit_total();
        let accesses = metrics.read_ahead_cache_access_total();
        println!(
            "Sustained sequential pulls: {hits}/{accesses} message hits, {} provider reads",
            provider.read_count()
        );
        services.shutdown().await?;
        assert_eq!(services.task_count().await, 0);
        assert_eq!(accesses, (COUNT * BATCHES) as u64);
        assert!(hits * 10 >= accesses * 9);
        Ok(())
    }

    #[tokio::test]
    async fn random_starts_or_a_different_group_do_not_prefetch() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let runtime = rocketmq_runtime::RuntimeContext::from_current("random");
        let (fetcher, provider) = batch_fixture(
            &root,
            TieredStoreConfig {
                delete_file_enable: false,
                ..Default::default()
            },
            &[64; 64],
        )
        .await?;
        let services = start_prefetch(&fetcher, &runtime).await;
        for (group, offset, expected) in [("A", 7, 2), ("B", 9, 2), ("A", 19, 4), ("A", 29, 6), ("B", 31, 6)] {
            pull(&fetcher, group, offset, 2).await;
            tokio::task::yield_now().await;
            assert_eq!(provider.read_count(), expected);
        }
        pull(&fetcher, "A", 31, 2).await;
        tokio::task::yield_now().await;
        assert_eq!(provider.read_count(), 8);
        services.shutdown().await
    }

    #[tokio::test]
    async fn failed_prefetch_does_not_poison_the_next_foreground_read() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let runtime = rocketmq_runtime::RuntimeContext::from_current("failure");
        let (fetcher, provider) = batch_fixture(
            &root,
            TieredStoreConfig {
                delete_file_enable: false,
                ..Default::default()
            },
            &[64; 64],
        )
        .await?;
        let services = start_prefetch(&fetcher, &runtime).await;
        provider.fail_at.store(3, Ordering::Release);
        pull(&fetcher, "A", 7, 2).await;
        pull(&fetcher, "A", 9, 2).await;
        tokio::task::yield_now().await;
        assert_eq!(provider.read_count(), 3);
        assert_eq!(services.task_count().await, 2);
        pull(&fetcher, "A", 11, 2).await;
        assert_eq!(provider.read_count(), 5);
        services.shutdown().await
    }

    #[tokio::test]
    async fn prefetch_uses_the_foreground_permit_but_cached_reads_still_work() -> Result<(), StoreError> {
        let root = tempfile::tempdir().unwrap();
        let runtime = rocketmq_runtime::RuntimeContext::from_current("concurrency");
        let (fetcher, provider) = batch_fixture(
            &root,
            TieredStoreConfig {
                delete_file_enable: false,
                remote_read_concurrency: 1,
                ..Default::default()
            },
            &[64; 64],
        )
        .await?;
        let services = start_prefetch(&fetcher, &runtime).await;
        provider.pause_at.store(3, Ordering::Release);
        pull(&fetcher, "A", 7, 2).await;
        pull(&fetcher, "A", 9, 2).await;
        tokio::time::timeout(std::time::Duration::from_secs(2), provider.entered.notified())
            .await
            .unwrap();
        assert_eq!(services.task_count().await, 3);
        pull(&fetcher, "B", 7, 2).await;
        let mut unrelated = Box::pin(pull(&fetcher, "C", 48, 2));
        tokio::select! {
            biased;
            _=&mut unrelated=>panic!("the outstanding prefetch owns the only permit"),
            _=tokio::task::yield_now()=>{}
        }
        assert_eq!(provider.read_count(), 3);
        provider.resume.notify_one();
        unrelated.await;
        assert_eq!(provider.read_count(), 6);
        services.shutdown().await
    }

    #[tokio::test]
    async fn stalled_prefetch_times_out_or_is_cancelled_by_shutdown() -> Result<(), StoreError> {
        use std::time::Duration;
        for shutdown in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let runtime = rocketmq_runtime::RuntimeContext::from_current("deadline");
            let (fetcher, provider) = batch_fixture(
                &root,
                TieredStoreConfig {
                    delete_file_enable: false,
                    remote_read_concurrency: 1,
                    remote_read_timeout: Duration::from_millis(300),
                    ..Default::default()
                },
                &[64; 64],
            )
            .await?;
            let services = start_prefetch(&fetcher, &runtime).await;
            provider.pause_at.store(3, Ordering::Release);
            tokio::time::pause();
            pull(&fetcher, "A", 7, 2).await;
            pull(&fetcher, "A", 9, 2).await;
            tokio::time::timeout(Duration::from_secs(1), provider.entered.notified())
                .await
                .unwrap();
            assert_eq!(services.task_count().await, 3);
            if !shutdown {
                tokio::time::advance(Duration::from_millis(301)).await;
                tokio::task::yield_now().await;
                assert_eq!(services.task_count().await, 2);
                pull(&fetcher, "A", 11, 2).await;
            }
            tokio::time::resume();
            services.shutdown().await?;
            assert_eq!(services.task_count().await, 0);
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn foreground_remote_timeout_is_eligible_for_local_fallback() -> Result<(), StoreError> {
        use crate::{TieredReadErrorDisposition, TieredReadPolicy};
        let root = tempfile::tempdir().unwrap();
        let (fetcher, provider) = batch_fixture(
            &root,
            TieredStoreConfig {
                remote_read_concurrency: 1,
                ..Default::default()
            },
            &[64; 10],
        )
        .await?;
        provider.pause_at.store(1, Ordering::Release);
        let err = fetcher.get_message("Batch".into(), 0, 7, 1).await.unwrap_err();
        assert_eq!(err.descriptor(), &rocketmq_error::STORAGE_OPERATION_TIMED_OUT);
        assert_eq!(
            TieredReadPolicy::classify_error(&err, true),
            TieredReadErrorDisposition::FallbackToLocal
        );
        assert_eq!(
            TieredReadPolicy::classify_error(&err, false),
            TieredReadErrorDisposition::Fatal
        );
        pull(&fetcher, "A", 7, 1).await;
        Ok(())
    }
}
