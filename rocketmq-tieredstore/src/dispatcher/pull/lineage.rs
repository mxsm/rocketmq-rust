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

//! Check only the overlapping tail on a clean restart. Walk backwards over
//! retained entries on a fork and never infer lineage from logical offsets.
use std::sync::atomic::Ordering;

use rocketmq_observability::metrics::tiered_store::TieredStoreEvent;
use rocketmq_protocol::message::frame::FrameView;
use rocketmq_store_api::{StoreError, StoreOperation};

use super::{Context, PullDispatcher};
use crate::file::TieredFlatFile;
use crate::metadata::TieredMetadataStore;
use crate::provider::TieredStoreProvider;

pub(super) const IDLE: i64 = i64::MAX;
const ROLE_CHANGE: i64 = IDLE - 1;

impl<P: TieredStoreProvider> PullDispatcher<P> {
    pub(crate) async fn reconcile_loaded(&self) -> Result<(), StoreError> {
        let ctx = &self.context;
        for queue in ctx.files.metadata_store.list_queues().await? {
            if let Some(file) = ctx.files.get(&queue.topic, queue.queue_id) {
                reconcile(ctx, &file, ROLE_CHANGE).await?;
            }
        }
        Ok(())
    }

    /// Fence reads synchronously. The queue's sole worker owns both the
    /// comparison and replay, including disposal of its previous partial group.
    pub fn local_history_changed(&self, truncation: Option<i64>) {
        self.context.review_history(truncation);
    }

    /// Queues repaired on this dispatcher since it was created.
    pub fn lineage_repairs(&self) -> u64 {
        self.context.metrics.event_total(TieredStoreEvent::LineageRepair)
    }
}

impl<P: TieredStoreProvider> Context<P> {
    pub(super) fn review_history(&self, truncation: Option<i64>) {
        for (topic, id) in self.signals.queues() {
            let Some(signal) = self.signals.known(&topic, id) else {
                continue;
            };
            let file = self.files.get(&topic, id);
            {
                let mut pending = signal.review.lock();
                if let Some(file) = file {
                    file.fence_lineage(true);
                }
                *pending = (*pending).min(truncation.unwrap_or(ROLE_CHANGE));
                if truncation.is_some() {
                    signal.high.store(0, Ordering::Release);
                    signal.resume.fetch_min(0, Ordering::AcqRel);
                    signal.physical_start.fetch_min(*pending, Ordering::AcqRel);
                }
            }
            self.signals.wake(&signal);
        }
    }
}

pub(super) async fn reconcile<P: TieredStoreProvider>(
    ctx: &Context<P>,
    file: &TieredFlatFile<P>,
    cutoff: i64,
) -> Result<(), StoreError> {
    let Some(_guard) = file.lineage_guard().await else {
        return Ok(());
    };
    let topic = file.topic();
    let id = file.queue_id();
    let local = ctx.source.queue_range(topic, id);
    if local.is_none() && cutoff == ROLE_CHANGE {
        return Ok(());
    }
    let end = file.consume_queue_commit_offset();
    let min = file.consume_queue_min_offset();
    let mut next = local.map_or(end, |r| end.min(r.max_offset.max(0)));
    let floor = local.map_or(min, |r| min.max(r.min_offset));
    let mut log_end = 0;
    while let Some(offset) = file.previous_entry(next) {
        let Some((unit, bytes)) = file.lineage_message(offset).await? else {
            return Err(crate::error::state_corrupted(StoreOperation::Load));
        };
        log_end = unit.commit_log_offset as u64 + unit.size as u64;
        if offset < floor && cutoff == ROLE_CHANGE {
            break;
        }
        let Ok(frame) = FrameView::parse(&bytes) else {
            // Older direct writers could store opaque payloads without a
            // local CommitLog header. A shorter local range still wins.
            break;
        };
        let meta = frame.meta();
        if meta.commit_log_offset < cutoff {
            if offset < floor || local.is_none() {
                break;
            }
            let units = ctx.source.read_units(topic, id, offset, 1)?;
            let Some(current) = units.first().filter(|unit| unit.queue_offset == offset) else {
                break;
            };
            if current.commit_log_offset == meta.commit_log_offset && current.size == unit.size {
                let Some(message) = ctx.source.read_message(current)? else {
                    break;
                };
                // A rewrite can also reuse the same millisecond.
                if message.store_timestamp == meta.store_timestamp && message.bytes == bytes {
                    break;
                }
            }
        }
        next = offset;
        log_end = 0;
    }
    if next < end || file.has_staged_writes() {
        file.invalidate_tail(next, log_end).await?;
        ctx.metrics.record_event(TieredStoreEvent::LineageRepair);
        tracing::warn!(
            topic,
            queue_id = id,
            previous_end = end,
            replay_from = next,
            "tiered history diverged from local CommitLog"
        );
    }
    Ok(())
}
