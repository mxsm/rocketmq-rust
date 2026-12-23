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

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};
use std::time::Duration;

use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;

use super::group_commit::GroupCommit;
use super::watermark::Watermark;
use super::{Context, QueueState};
use crate::file::{TieredFlatFile, CONSUME_QUEUE_UNIT_SIZE};
use crate::provider::TieredStoreProvider;

const RECHECK: Duration = Duration::from_millis(10);

struct Queue<P: TieredStoreProvider> {
    generation: Weak<TieredFlatFile<P>>,
    signal: Arc<Watermark>,
    batch: GroupCommit,
    initial: Option<i64>,
    gaps: u64,
    due: Option<Instant>,
    next_read: Option<Instant>,
}

fn invalid() -> StoreError {
    crate::error::state_corrupted(StoreOperation::AppendDerived)
}

impl<P: TieredStoreProvider> Queue<P> {
    async fn flush(&mut self, ctx: &Context<P>, file: &TieredFlatFile<P>) -> Result<(), StoreError> {
        let count = self.batch.len();
        self.batch.commit(&self.signal, file, &ctx.files, &ctx.config).await?;
        ctx.metrics
            .record_messages_dispatch(&self.signal.topic, self.signal.queue_id, "commitlog", count as u64);
        Ok(())
    }

    async fn step(&mut self, ctx: &Context<P>, draining: bool) -> Result<Option<Instant>, StoreError> {
        let topic = self.signal.topic.as_str();
        let id = self.signal.queue_id;
        let config = &ctx.config;
        let retry = || Some(Instant::now() + RECHECK);
        if ctx.files.deletions.pending(topic) {
            self.batch = GroupCommit::new(ctx.used.clone());
            self.generation = Weak::new();
            return Ok(retry());
        }
        // A delayed signal can outlive a purge. Do not recreate a deleted
        // topic until its local queue actually belongs to a new generation.
        if ctx.files.deletions.skips(topic, 0) && ctx.files.get(topic, id).is_none() {
            let Some(range) = ctx.source.queue_range(topic, id) else {
                return Ok(None);
            };
            let first = ctx.source.read_units(topic, id, range.min_offset, 1)?;
            if first
                .first()
                .is_none_or(|unit| ctx.files.deletions.skips(topic, unit.commit_log_offset))
            {
                return Ok(None);
            }
        }
        let file = ctx.files.get_or_create(topic.to_owned(), id)?;
        let Some(_active) = file.active() else {
            return Ok(retry());
        };
        // Deletion can finish between two wakes, even with a nonempty buffer.
        // A retired queue cannot donate its cursor or payload to a namesake.
        let generation = Arc::downgrade(&file);
        if !self.generation.ptr_eq(&generation) {
            self.generation = generation;
            self.batch = GroupCommit::new(ctx.used.clone());
            self.initial = None;
            self.gaps = 0;
        }
        let deadline = self.batch.deadline(config.group_commit_timeout);
        if self.batch.sealed() || (self.batch.len() > 0 && (draining || deadline.is_some_and(|t| t <= Instant::now())))
        {
            self.flush(ctx, &file).await?;
            return Ok(Some(Instant::now()));
        }
        if draining {
            return Ok(None);
        }
        let Some(range) = ctx.source.queue_range(topic, id) else {
            return Ok(retry());
        };
        if range.min_offset < 0 || range.min_offset > range.max_offset {
            return Err(invalid());
        }
        let high = self.signal.high.load(Ordering::Acquire);
        let end = high.min(range.max_offset);
        let committed = file.consume_queue_commit_offset();
        let start = *self.initial.get_or_insert_with(|| {
            let (gaps, last_gap) = ctx.files.metadata_store.queue_gap_summary(topic, id);
            self.gaps = gaps;
            if committed > 0 || gaps > 0 {
                committed.max(last_gap)
            } else {
                ctx.start_offset(topic, id, range)
            }
        });
        // Recovery discards a new, empty tail. A durable gap can therefore
        // end beyond the last recovered unit until its first successor arrives.
        if self.gaps > 0 && start > file.consume_queue_append_offset() {
            file.roll_after_gap(start).await?;
        }
        let cursor = committed
            .max(start)
            .checked_add(self.batch.len() as i64)
            .ok_or_else(invalid)?;
        if cursor < range.min_offset {
            if self.batch.len() > 0 {
                self.flush(ctx, &file).await?;
            } else {
                self.gaps = file.record_pull_gap(cursor, range.min_offset).await?;
            }
            return Ok(Some(Instant::now()));
        }
        if cursor >= end {
            // The CQ dispatcher may still be behind the notification. Retain
            // a deadline even if this queue never receives another message.
            return Ok(if high > range.max_offset {
                Some(deadline.map_or_else(|| Instant::now() + RECHECK, |t| t.min(Instant::now() + RECHECK)))
            } else {
                deadline
            });
        }

        let max_count = config
            .group_commit_count
            .min((config.consume_queue_segment_size / CONSUME_QUEUE_UNIT_SIZE as u64) as usize);
        let max_bytes = config.group_commit_size.min(config.commit_log_segment_size as usize);
        if ctx.used.load(Ordering::Acquire) >= config.max_buffered_bytes {
            if self.batch.len() > 0 {
                self.flush(ctx, &file).await?;
            }
            return Ok(retry());
        }
        let count = (end - cursor) as usize;
        let limit = count.min(max_count.saturating_sub(self.batch.len()));
        let units = ctx.source.read_units(topic, id, cursor, limit)?;
        if units.is_empty() {
            return Ok(retry());
        }
        if units.len() > limit {
            return Err(invalid());
        }
        let mut next = cursor;
        let mut full = false;
        for unit in units {
            // Local retention may have advanced between queue_range and
            // read_units. Recheck the range before declaring a broken CQ.
            if unit.queue_offset > next && ctx.source.queue_range(topic, id).is_some_and(|r| r.min_offset > next) {
                return Ok(Some(Instant::now()));
            }
            if unit.queue_offset != next || unit.size <= 0 || unit.size as u64 > config.commit_log_segment_size {
                return Err(invalid());
            }
            if ctx.files.deletions.skips(topic, unit.commit_log_offset) {
                return Ok(retry());
            }
            let size = unit.size as usize;
            if size > config.max_buffered_bytes {
                return Err(invalid());
            }
            if self.batch.len() > 0 && size > max_bytes.saturating_sub(self.batch.size()) {
                full = true;
                break;
            }
            if !self.batch.reserve(size, config.max_buffered_bytes) {
                if self.batch.len() == 0 {
                    return Ok(retry());
                }
                full = true;
                break;
            }
            let message = match ctx.source.read_message(&unit) {
                Ok(Some(message)) => message,
                other => {
                    self.batch.release(size);
                    other?;
                    if self.batch.len() == 0 {
                        let minimum = ctx
                            .source
                            .queue_range(topic, id)
                            .map_or(next + 1, |r| r.min_offset.max(next + 1));
                        self.gaps = file.record_pull_gap(next, minimum).await?;
                        return Ok(Some(Instant::now()));
                    }
                    full = true;
                    break;
                }
            };
            if message.unit != unit || message.bytes.len() != size {
                self.batch.release(size);
                return Err(invalid());
            }
            if config.crc_check_enable {
                if let Err(cause) = crate::crc::verify(&message.bytes) {
                    self.batch.release(size);
                    ctx.metrics.record_commit_failure();
                    tracing::warn!(topic, queue_id = id, offset = next, "invalid local CommitLog frame");
                    return Err(crate::error::state_corrupted_source(
                        StoreOperation::AppendDerived,
                        cause,
                    ));
                }
            }
            self.batch.push(message);
            next += 1;
            if !config.group_commit || self.batch.size() >= max_bytes || self.batch.len() >= max_count {
                full = true;
                break;
            }
        }
        if full
            || self
                .batch
                .deadline(config.group_commit_timeout)
                .is_some_and(|t| t <= Instant::now())
        {
            self.flush(ctx, &file).await?;
        }
        if next < end {
            return Ok(Some(Instant::now()));
        }
        let deadline = self.batch.deadline(config.group_commit_timeout);
        if high > range.max_offset {
            return Ok(Some(
                deadline
                    .unwrap_or_else(|| Instant::now() + RECHECK)
                    .min(Instant::now() + RECHECK),
            ));
        }
        Ok(deadline)
    }

    async fn drive(&mut self, ctx: &Context<P>, draining: bool) {
        let now = Instant::now();
        // Coalesce a burst of small notifications while a partial group is
        // already open. Keep the dirty bit set to avoid a wake for every
        // send. A full group, an elapsed deadline and shutdown take priority.
        if !draining && self.signal.dirty.load(Ordering::Acquire) {
            if let (Some(next), Some(due)) = (self.next_read, self.due) {
                if now < next
                    && now < due
                    && self
                        .batch
                        .can_coalesce(self.signal.high.load(Ordering::Acquire), ctx.config.group_commit_count)
                {
                    self.due = Some(next.min(due));
                    return;
                }
            }
        }
        let dirty = self.signal.dirty.swap(false, Ordering::AcqRel);
        let previous = *self.signal.state.read();
        if matches!(previous, QueueState::Blocked { .. })
            || matches!(previous, QueueState::Backoff {until,..} if now < until && !draining)
        {
            return;
        }
        if !draining && !dirty && self.due.is_none_or(|t| now < t) {
            return;
        }
        let state = match self.step(ctx, draining).await {
            Ok(due) => {
                self.due = due;
                self.next_read = (self.batch.len() > 0).then(|| Instant::now() + RECHECK);
                if self.gaps > 0 {
                    QueueState::Degraded { gaps: self.gaps }
                } else {
                    QueueState::Healthy
                }
            }
            Err(error) if error.descriptor() == &rocketmq_error::STORAGE_STATE_CORRUPTED => {
                self.due = None;
                self.batch = GroupCommit::new(ctx.used.clone());
                let reason = if std::error::Error::source(&error)
                    .is_some_and(|source| source.is::<rocketmq_protocol::message::frame::FrameError>())
                {
                    "CorruptLocalMessage"
                } else {
                    "inconsistent queue unit or segment length"
                };
                QueueState::Blocked { reason }
            }
            Err(_) => {
                ctx.metrics.record_commit_failure();
                let attempts = match previous {
                    QueueState::Backoff { attempts, .. } => attempts.saturating_add(1),
                    _ => 1,
                };
                let delay = ctx
                    .config
                    .retry_backoff_initial
                    .saturating_mul(1 << (attempts - 1).min(31))
                    .min(ctx.config.retry_backoff_max);
                let until = Instant::now() + delay;
                self.due = Some(until);
                QueueState::Backoff { until, attempts }
            }
        };
        *self.signal.state.write() = state;
    }
}

pub(super) async fn run<P: TieredStoreProvider>(ctx: Arc<Context<P>>, index: usize) {
    let shard = &ctx.signals.shards[index];
    let mut queues = Vec::new();
    loop {
        queues.extend(shard.incoming.lock().drain(..).map(|signal| Queue {
            signal,
            generation: Weak::new(),
            batch: GroupCommit::new(ctx.used.clone()),
            initial: None,
            gaps: 0,
            due: None,
            next_read: None,
        }));
        let draining = ctx.stop.is_cancelled();
        let mut next = None;
        for queue in &mut queues {
            if draining && queue.batch.len() == 0 {
                continue;
            }
            queue.drive(&ctx, draining).await;
            if let Some(due) = queue.due {
                next = Some(next.map_or(due, |t: Instant| t.min(due)));
            }
        }
        if draining && queues.iter().all(|q| q.batch.len() == 0) {
            return;
        }
        if draining {
            tokio::time::sleep(RECHECK).await;
        } else if next.is_some_and(|time| time <= Instant::now()) {
            tokio::task::yield_now().await;
        } else {
            tokio::select! {
                _ = ctx.stop.cancelled() => {}
                _ = shard.wake.notified() => {}
                _ = async { if let Some(deadline) = next { tokio::time::sleep_until(deadline).await; } }, if next.is_some() => {}
            }
        }
    }
}
