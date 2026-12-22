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

use std::sync::atomic::AtomicI64;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_tieredstore::dispatcher::DefaultTieredDispatcher;
use rocketmq_tieredstore::dispatcher::TieredDispatcher;
use rocketmq_tieredstore::dispatcher::TieredTopicFilter;
use rocketmq_tieredstore::provider::TieredStoreProvider;
use rocketmq_tieredstore::service::TopicDeletions;
use rocketmq_tieredstore::TieredStore;
use tokio::sync::Notify;

use super::derived_record;
use super::resolve_tiered_dispatch_body_with_reader;
use super::tiered_request_invalid;
use super::to_tiered_dispatch_request;
use super::CommitLogReadHandle;
use super::DispatchRequest;
use super::StoreError;

const READ_BYTES: usize = 256 * 1024;

// A wakeup can arrive before the batch frontier is published, and flushing
// does not notify reput. Poll both bounds even when the broker is idle.
const RECHECK: Duration = Duration::from_millis(20);

#[derive(Clone)]
pub(super) struct CommitLogReader {
    log: CommitLogReadHandle,
    topic_filter: TieredTopicFilter,
    deletions: Arc<TopicDeletions>,
    completed: Arc<AtomicI64>,
    recovery_offset: Arc<dyn Fn() -> i64 + Send + Sync>,
    wake: Arc<Notify>,
}

impl super::TieredStoreDecorator {
    pub(crate) fn request_topic_deletion(&self, topic: &str, unused: bool) {
        if !unused
            || !self
                .reader
                .as_ref()
                .is_some_and(|reader| reader.topic_filter.should_skip(topic))
        {
            self.store.request_topic_deletion(topic);
        }
    }

    pub(crate) fn topic_names(&self) -> std::collections::HashSet<String> {
        let mut names = self.store.topic_names();
        if let Some(reader) = &self.reader {
            names.retain(|name| !reader.topic_filter.should_skip(name));
        }
        names
    }
}

impl CommitLogReader {
    pub(super) fn new(
        log: CommitLogReadHandle,
        store: &TieredStore,
        completed: Arc<AtomicI64>,
        recovery_offset: impl Fn() -> i64 + Send + Sync + 'static,
        wake: Arc<Notify>,
    ) -> Self {
        let identity = store.identity();
        let deletions = store.topic_deletions();
        let source = log.clone();
        deletions.bind_source(move || source.get_max_offset());
        Self {
            log,
            deletions,
            topic_filter: TieredTopicFilter::new(identity.cluster_name.as_str(), identity.broker_name.as_str()),
            completed,
            recovery_offset: Arc::new(recovery_offset),
            wake,
        }
    }

    pub(super) async fn start<P: TieredStoreProvider>(
        &self,
        dispatcher: Arc<DefaultTieredDispatcher<P>>,
        epoch: u64,
    ) -> Result<(), StoreError> {
        let recovered = (self.recovery_offset)().max(0);
        let reader = self.clone();
        let worker = dispatcher.clone();
        let source = self.log.clone();
        dispatcher
            .start_reader(
                recovered as u64,
                move || source.get_min_offset().max(0) as u64,
                move |cursor| async move {
                    let mut next = i64::try_from(cursor).map_err(|_| tiered_request_invalid())?;
                    let mut records = Vec::new();
                    loop {
                        let minimum = reader.log.get_min_offset().max(0);
                        let end = recovered
                            .max(reader.completed.load(Ordering::Acquire))
                            .min(reader.log.get_flushed_where());
                        if next < minimum {
                            worker.source_gap(minimum as u64).await?;
                            next = minimum;
                        }
                        if next < end {
                            let stopped = reader.read_batch(&worker, epoch, next, end, &mut records).await?;
                            if stopped > next {
                                next = stopped;
                                tokio::task::yield_now().await;
                                continue;
                            }
                        }
                        tokio::select! {
                            _ = reader.wake.notified() => {}
                            _ = tokio::time::sleep(RECHECK) => {}
                        }
                    }
                },
            )
            .await
    }

    async fn read_batch<P: TieredStoreProvider>(
        &self,
        dispatcher: &DefaultTieredDispatcher<P>,
        epoch: u64,
        start: i64,
        end: i64,
        records: &mut Vec<DispatchRequest>,
    ) -> Result<i64, StoreError> {
        let boundary = self.log.roll_next_file(start);
        let visible = end.min(boundary);
        let Some(header) = self.log.get_data_bounded(start, 8) else {
            return Ok(start);
        };
        if header.start_offset() as i64 != start {
            return Ok(start);
        }
        let Some(size) = header
            .try_get_buffer()
            .ok()
            .and_then(|bytes| bytes.get(..4))
            .and_then(|n| <[u8; 4]>::try_from(n).ok())
        else {
            return Ok(start);
        };
        let size = i64::from(i32::from_be_bytes(size));
        if size < 8 || size > boundary - start {
            return Err(tiered_request_invalid());
        }
        if size > visible - start {
            return Ok(start);
        }
        drop(header);

        // A single large frame is allowed to exceed the scan window. Never
        // infer a blank from an ordinary forward jump in a message header.
        let budget = READ_BYTES.max(size as usize);
        let limit = visible.min(start.saturating_add(budget as i64));
        let stopped = self
            .log
            .walk_records(start, limit, budget, |request| records.push(request.clone()));
        let mut next = start;
        for request in records.drain(..) {
            if request.commit_log_offset != next {
                return Err(tiered_request_invalid());
            }
            let record = derived_record(epoch, next, i64::from(request.msg_size))?;
            if self.topic_filter.should_skip(request.topic.as_str())
                || self.deletions.skips(request.topic.as_str(), next)
            {
                // Filtered records still occupy a contiguous range of the source log.
                dispatcher.advance_source(record).await?;
            } else {
                let Some(body) = resolve_tiered_dispatch_body_with_reader(&self.log, &request) else {
                    // A file can be retired between the scan and the payload read.
                    return Ok(next);
                };
                submit(dispatcher, record, &request, body).await?;
            }
            next += i64::from(request.msg_size);
        }
        if stopped == boundary && stopped > next && stopped <= end {
            dispatcher
                .advance_source(derived_record(epoch, next, stopped - next)?)
                .await?;
            return Ok(stopped);
        }
        // walk_records does not visit a failed decode. Only skip a complete,
        // locally dispatched frame of known length, never a missing read.
        if stopped == start && self.log.get_message(start, size as i32).is_some() {
            dispatcher.advance_source(derived_record(epoch, start, size)?).await?;
            return Ok(start + size);
        }
        Ok(next)
    }
}

pub(super) async fn submit<P: TieredStoreProvider>(
    dispatcher: &DefaultTieredDispatcher<P>,
    record: rocketmq_store_api::DerivedRecordId,
    request: &DispatchRequest,
    body: bytes::Bytes,
) -> Result<(), StoreError> {
    let input = to_tiered_dispatch_request(request, body);
    if request.success && input.is_valid() {
        dispatcher.dispatch_derived(record, input).await
    } else {
        dispatcher.advance_source(record).await
    }
}
