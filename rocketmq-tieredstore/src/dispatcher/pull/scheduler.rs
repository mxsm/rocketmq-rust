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

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use rocketmq_observability::metrics::tiered_store::TieredStoreEvent;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::group_commit::GroupCommit;
use super::lineage;
use super::watermark::{Shard, Watermark};
use super::{Context, QueueState};
use crate::dispatcher::local_source::LocalIndexMessage;
use crate::file::{TieredFlatFile, CONSUME_QUEUE_UNIT_SIZE};
use crate::provider::TieredStoreProvider;

const RECHECK: Duration = Duration::from_millis(10);
/// Initial pause while a queue waits for the local flush. Each empty check
/// doubles it up to `MAX_CONFIRMATION_RECHECK`, because flushes are far apart.
const CONFIRMATION_RECHECK: Duration = Duration::from_millis(10);
const MAX_CONFIRMATION_RECHECK: Duration = Duration::from_millis(80);

#[cfg(test)]
thread_local! {
    pub(super) static DRIVES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Only allocated when upload delay is enabled. Retain a count for the
/// half-open CQ range [from, to), never the delayed messages themselves.
struct CopyLag {
    epoch_ms: u64,
    started: Instant,
    age_deadline: Option<(i64, Instant)>,
    from: i64,
    to: i64,
    bytes: u64,
}

impl CopyLag {
    fn new() -> Self {
        Self {
            epoch_ms: current_millis(),
            started: Instant::now(),
            age_deadline: None,
            from: 0,
            to: 0,
            bytes: 0,
        }
    }

    fn wait_until<P: TieredStoreProvider>(
        &mut self,
        ctx: &Context<P>,
        signal: &Watermark,
        message: &LocalIndexMessage,
        local_max: i64,
    ) -> Result<Option<Instant>, StoreError> {
        let now = Instant::now();
        // Map broker timestamps onto the scheduler's monotonic clock.
        let elapsed = now.duration_since(self.started).as_millis() as i128;
        let now_ms = (i128::from(self.epoch_ms) + elapsed).max(i128::from(current_millis()));
        let remaining = i128::from(message.store_timestamp) + i128::from(ctx.config.copy_lag_millis) - now_ms;
        let offset = message.unit.queue_offset;
        let limit = ctx.config.copy_lag_bytes;
        if self.from != offset || self.to > local_max {
            self.from = offset;
            self.to = offset;
            self.bytes = 0;
        }

        if remaining > 0 {
            // An extreme timestamp must not overflow Instant. Re-evaluate
            // very long delays at least daily, even without a new signal.
            let due = now + Duration::from_millis(remaining.min(86_400_000) as u64);
            if limit == 0 {
                self.age_deadline = Some((offset, due));
                return Ok(Some(due));
            }
            // Physical spans include other queues and file padding. Accumulate
            // one bounded page of CQ sizes per turn and reuse it across groups.
            if self.bytes <= limit && self.to < local_max {
                let count = (local_max - self.to).min(1024) as usize;
                let units = ctx.source.read_units(&signal.topic, signal.queue_id, self.to, count)?;
                if units.is_empty() || units.first().is_some_and(|unit| unit.queue_offset > self.to) {
                    return Ok(Some(due.min(now + RECHECK)));
                }
                if units.len() > count {
                    return Err(invalid());
                }
                for unit in units {
                    if unit.queue_offset != self.to || unit.size <= 0 {
                        return Err(invalid());
                    }
                    self.bytes = self.bytes.checked_add(unit.size as u64).ok_or_else(invalid)?;
                    self.to += 1;
                }
            }
            if self.bytes <= limit {
                if self.to < local_max {
                    return Ok(Some(now));
                }
                // Notification may precede local visibility. The next CQ
                // entry could release the head well before its age deadline.
                return Ok(Some(if signal.high.load(Ordering::Acquire) > local_max {
                    due.min(now + RECHECK)
                } else {
                    due
                }));
            }
        }
        if self.from < self.to {
            self.bytes = self.bytes.checked_sub(message.unit.size as u64).ok_or_else(invalid)?;
            self.from += 1;
        }
        Ok(None)
    }
}

struct Queue<P: TieredStoreProvider> {
    generation: Weak<TieredFlatFile<P>>,
    signal: Arc<Watermark>,
    batch: GroupCommit,
    lag: Option<Box<CopyLag>>,
    initial: Option<i64>,
    gaps: u64,
    due: Option<Instant>,
    next_read: Option<Instant>,
    // First blocked queue offset and its exclusive physical end. Never
    // retain a mapped CQ page or message while waiting for local durability.
    unconfirmed: Option<(i64, i64)>,
    confirmation_delay: Duration,
}

fn invalid() -> StoreError {
    crate::error::state_corrupted(StoreOperation::AppendDerived)
}

impl<P: TieredStoreProvider> Queue<P> {
    async fn flush(&mut self, ctx: &Context<P>, file: &TieredFlatFile<P>) -> Result<(), StoreError> {
        if self.signal.resume.load(Ordering::Acquire) < 0 || self.signal.changed.load(Ordering::Acquire) {
            self.batch = GroupCommit::new(ctx.used.clone());
            return Ok(());
        }
        let count = self.batch.len();
        self.batch.commit(&self.signal, file, &ctx.files, &ctx.config).await?;
        ctx.metrics
            .record_messages_dispatch(&self.signal.topic, self.signal.queue_id, "commitlog", count as u64);
        Ok(())
    }

    /// Continue after messages that local retention removed before their
    /// upload. Adjacent losses extend one gap and are reported once.
    async fn record_loss(
        &mut self,
        ctx: &Context<P>,
        file: &TieredFlatFile<P>,
        start: i64,
        end: i64,
    ) -> Result<(), StoreError> {
        let gaps = file.record_pull_gap(start, end).await?;
        if gaps > self.gaps {
            ctx.metrics.record_event(TieredStoreEvent::QueueGap);
            tracing::warn!(
                topic = %self.signal.topic,
                queue_id = self.signal.queue_id,
                start,
                end,
                "local messages were lost before their tiered upload"
            );
        }
        self.gaps = gaps;
        Ok(())
    }

    async fn step(&mut self, ctx: &Context<P>, draining: bool) -> Result<Option<Instant>, StoreError> {
        let topic = self.signal.topic.as_str();
        let id = self.signal.queue_id;
        let config = &ctx.config;
        let retry = || Some(Instant::now() + RECHECK);
        let resume = self.signal.resume.load(Ordering::Acquire);
        if resume < 0 && *self.signal.review.lock() == lineage::IDLE {
            return Ok(None);
        }
        if ctx.files.deletions.pending(topic) {
            self.batch = GroupCommit::new(ctx.used.clone());
            self.generation = Weak::new();
            return Ok(retry());
        }
        // A delayed signal can outlive a purge. Do not recreate a deleted
        // topic until its local queue actually belongs to a new generation.
        if resume <= 0 && ctx.files.deletions.skips(topic, 0) && ctx.files.get(topic, id).is_none() {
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
        let review = std::mem::replace(&mut *self.signal.review.lock(), lineage::IDLE);
        if review != lineage::IDLE {
            self.batch = GroupCommit::new(ctx.used.clone());
            self.generation = Weak::new();
            let result = async {
                lineage::reconcile(ctx, &file, review).await?;
                // Retry a failed checkpoint even if the in-memory tail has
                // already moved and the comparison now succeeds.
                ctx.files.metadata_store.flush().await
            }
            .await;
            {
                let mut pending = self.signal.review.lock();
                if let Err(error) = result {
                    *pending = (*pending).min(review);
                    return Err(error);
                }
                if *pending != lineage::IDLE {
                    return Ok(Some(Instant::now()));
                }
                file.fence_lineage(false);
            }
            if let Some(range) = ctx.source.queue_range(topic, id) {
                self.signal.high.fetch_max(range.max_offset, Ordering::AcqRel);
            }
        }
        if resume < 0 {
            return Ok(None);
        }
        let Some(_active) = file.active() else {
            return Ok(retry());
        };
        // Deletion can finish between two wakes, even with a nonempty buffer.
        // A retired queue cannot donate its cursor or payload to a namesake.
        let generation = Arc::downgrade(&file);
        if !self.generation.ptr_eq(&generation) {
            self.generation = generation;
            self.unconfirmed = None;
            self.batch = GroupCommit::new(ctx.used.clone());
            self.lag = (config.copy_lag_millis > 0).then(|| Box::new(CopyLag::new()));
            self.initial = None;
            self.gaps = 0;
            self.confirmation_delay = CONFIRMATION_RECHECK;
        }
        let deadline = self.batch.deadline(config.group_commit_timeout);
        if self.batch.sealed() || (self.batch.len() > 0 && (draining || deadline.is_some_and(|t| t <= Instant::now())))
        {
            self.flush(ctx, &file).await?;
            return Ok(Some(Instant::now()));
        }
        if draining && resume == 0 {
            return Ok(None);
        }
        let Some(range) = ctx.source.queue_range(topic, id) else {
            // A notification can precede the local queue. A recovered queue
            // that only exists in the tiered store waits for its first signal.
            return Ok(retry().filter(|_| self.signal.high.load(Ordering::Acquire) > 0));
        };
        if range.min_offset < 0 || range.min_offset > range.max_offset {
            return Err(invalid());
        }
        let high = self.signal.high.load(Ordering::Acquire);
        let end = high.min(range.max_offset);
        if resume > 0 {
            let committed = file.consume_queue_commit_offset();
            let (_, gap_end) = ctx.files.metadata_store.queue_gap_summary(topic, id);
            let prior = committed.max(gap_end);
            if resume > prior {
                file.record_pull_gap(prior, resume).await?;
            }
            ctx.files.metadata_store.flush().await?;
            let _ = self
                .signal
                .resume
                .compare_exchange(resume, 0, Ordering::AcqRel, Ordering::Acquire);
            self.initial = None;
            return Ok(Some(Instant::now()));
        }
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
                self.record_loss(ctx, &file, cursor, range.min_offset).await?;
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

        // Without a byte override a new tail cannot release this head.
        // Recheck generation and local retention above, but avoid pulling
        // the same CQ page and frame for every notification during the wait.
        if let Some((offset, due)) = self.lag.as_ref().and_then(|lag| lag.age_deadline) {
            if cursor == offset && Instant::now() < due {
                return Ok(Some(due));
            }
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
        if draining || !ctx.signals.master.load(Ordering::Acquire) {
            return Ok(None);
        }
        // A newer queue high watermark cannot make this head durable.
        // Check the file generation, batch deadline and retention above
        // before reusing the bound. Re-read the page on confirmation.
        let upload_limit = ctx.source.upload_limit();
        if let Some((offset, end)) = self.unconfirmed {
            if cursor == offset && upload_limit < end {
                return Ok(Some(self.confirmation_retry(config.group_commit_timeout)));
            }
            self.unconfirmed = None;
            self.confirmation_delay = CONFIRMATION_RECHECK;
        }
        let units = ctx.source.read_units(topic, id, cursor, limit)?;
        if units.is_empty() {
            return Ok(retry());
        }
        if units.len() > limit {
            return Err(invalid());
        }
        // Consume queues can lag the CommitLog. The first notification
        // after enabling may still contain writes from the disabled period.
        let physical_start = self.signal.physical_start.load(Ordering::Acquire);
        if physical_start > 0 {
            let mut skip_to = cursor;
            for unit in units.iter().take_while(|u| u.commit_log_offset < physical_start) {
                if unit.queue_offset != skip_to || unit.commit_log_offset < 0 {
                    return Err(invalid());
                }
                skip_to += 1;
            }
            if skip_to > cursor {
                self.gaps = file.record_pull_gap(cursor, skip_to).await?;
                return Ok(Some(Instant::now()));
            }
            let _ = self
                .signal
                .physical_start
                .compare_exchange(physical_start, 0, Ordering::AcqRel, Ordering::Acquire);
        }
        // A deletion that starts during this turn discards the group on the
        // next one, so one lookup serves the whole page.
        let deleted_end = ctx.files.deletions.end(topic);
        // The delay check calls the source between records, so nothing stays open then.
        let mut readable_end = 0;
        if self.lag.is_none() {
            readable_end = units
                .last()
                .map_or(0, |unit| unit.commit_log_offset.saturating_add(unit.size.into()))
                .min(upload_limit);
            // Room for the records this turn can admit. A delayed head admits
            // an unknown part of the page.
            let used = ctx.used.load(Ordering::Acquire);
            let admissible = units
                .iter()
                .take_while(|unit| unit.commit_log_offset.saturating_add(unit.size.into()) <= upload_limit)
                .map(|unit| usize::try_from(unit.size).unwrap_or(0))
                .fold(0, usize::saturating_add);
            self.batch.make_room(
                admissible
                    .min(max_bytes.saturating_sub(self.batch.size()))
                    .min(config.max_buffered_bytes.saturating_sub(used)),
            );
        }
        let mut next = cursor;
        let mut full = false;
        let mut delayed_until = None;
        let mut lost = false;
        // The reader may hold local data open, which must not outlive this block. It is not
        // `Send`, so an await in here would not compile.
        {
            let mut reader = ctx.source.open_reader(readable_end);
            for unit in units {
                if !ctx.signals.master.load(Ordering::Acquire) {
                    break;
                }
                if unit.queue_offset != next {
                    drop(reader);
                    // Local retention may have advanced between queue_range and
                    // read_units. Recheck the range before declaring a broken CQ.
                    if unit.queue_offset > next
                        && ctx.source.queue_range(topic, id).is_some_and(|r| r.min_offset > next)
                    {
                        return Ok(Some(Instant::now()));
                    }
                    return Err(invalid());
                }
                if unit.size <= 0 || unit.size as u64 > config.commit_log_segment_size {
                    return Err(invalid());
                }
                if unit.commit_log_offset < deleted_end {
                    return Ok(retry());
                }
                let physical_end = unit
                    .commit_log_offset
                    .checked_add(i64::from(unit.size))
                    .ok_or_else(invalid)?;
                if physical_end > upload_limit {
                    self.unconfirmed = Some((unit.queue_offset, physical_end));
                    self.reset_confirmation_delay();
                    return Ok(Some(self.confirmation_retry(config.group_commit_timeout)));
                }
                let size = unit.size as usize;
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
                let message = match self.batch.read(reader.as_mut(), &unit) {
                    Ok(Some(message)) => message,
                    other => {
                        self.batch.release(size);
                        other?;
                        lost = self.batch.len() == 0;
                        full = !lost;
                        break;
                    }
                };
                if message.unit != unit || self.batch.unpushed(size).len() != size {
                    self.batch.release(size);
                    return Err(invalid());
                }
                if let Some(lag) = &mut self.lag {
                    let wait = lag.wait_until(ctx, &self.signal, &message, range.max_offset);
                    if !matches!(wait, Ok(None)) {
                        self.batch.release(size);
                        delayed_until = wait?;
                        full = self.batch.len() > 0;
                        break;
                    }
                }
                if config.crc_check_enable {
                    if let Err(cause) = crate::crc::verify(self.batch.unpushed(size)) {
                        self.batch.release(size);
                        ctx.metrics.record_commit_failure();
                        ctx.metrics.record_event(TieredStoreEvent::UploadCrcFailure);
                        tracing::warn!(topic, queue_id = id, offset = next, "invalid local CommitLog frame");
                        return Err(crate::error::state_corrupted_source(
                            StoreOperation::AppendDerived,
                            cause,
                        ));
                    }
                }
                self.batch.push(message);
                next += 1;
                if !config.group_commit
                    || self.batch.size() >= max_bytes.min(config.max_buffered_bytes)
                    || self.batch.len() >= max_count
                {
                    full = true;
                    break;
                }
            }
        }
        if lost {
            let minimum = ctx
                .source
                .queue_range(topic, id)
                .map_or(next + 1, |r| r.min_offset.max(next + 1));
            self.record_loss(ctx, &file, next, minimum).await?;
            return Ok(Some(Instant::now()));
        }
        if full
            || (self.lag.is_some() && next == end)
            || self
                .batch
                .deadline(config.group_commit_timeout)
                .is_some_and(|t| t <= Instant::now())
        {
            self.flush(ctx, &file).await?;
        }
        if next < end {
            return Ok(Some(delayed_until.unwrap_or_else(Instant::now)));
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

    /// Pauses grow while the same unconfirmed head keeps failing. The wait is
    /// cleared as soon as the head is confirmed or changes.
    fn confirmation_retry(&mut self, timeout: Duration) -> Instant {
        let check = Instant::now() + self.confirmation_delay;
        self.confirmation_delay = (self.confirmation_delay * 2).min(MAX_CONFIRMATION_RECHECK);
        self.batch.deadline(timeout).map_or(check, |due| due.min(check))
    }

    fn reset_confirmation_delay(&mut self) {
        self.confirmation_delay = CONFIRMATION_RECHECK;
    }

    async fn drive(&mut self, ctx: &Context<P>, draining: bool) {
        let now = Instant::now();
        // Coalesce a burst of small notifications while a partial group is
        // already open. Keep the dirty bit set to avoid a wake for every
        // send. A full group, an elapsed deadline and shutdown take priority.
        if self.signal.changed.swap(false, Ordering::AcqRel) {
            // A partial group from the previous policy must never be
            // flushed by a timer or shutdown after a disable/enable pair.
            self.batch = GroupCommit::new(ctx.used.clone());
            self.generation = Weak::new();
            self.next_read = None;
            self.unconfirmed = None;
            self.reset_confirmation_delay();
            self.due = Some(now);
            *self.signal.state.write() = QueueState::Healthy;
        }
        let reviewing = *self.signal.review.lock() != lineage::IDLE;
        if !draining && !reviewing && self.signal.dirty.load(Ordering::Acquire) {
            if self.unconfirmed.is_some() && self.due.is_some_and(|due| now < due) {
                return;
            }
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
        if !reviewing && matches!(previous, QueueState::Blocked { .. }) {
            return;
        }
        if let QueueState::Backoff { until, .. } = previous {
            if now < until && !draining {
                // A new master term inherits the retry time, but its worker
                // has no timer from the previous term.
                self.due = Some(until);
                return;
            }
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

/// The queues of one shard, ordered by the time of their next visit.
struct Schedule<P: TieredStoreProvider> {
    queues: Vec<Queue<P>>,
    timers: BTreeSet<(Instant, usize)>,
}

impl<P: TieredStoreProvider> Schedule<P> {
    fn register(&mut self, shard: &Shard, used: &Arc<AtomicUsize>) {
        let known = self.queues.len();
        let registered = shard.registered.lock();
        self.queues
            .extend(registered[known..].iter().cloned().map(|signal| Queue {
                signal,
                generation: Weak::new(),
                batch: GroupCommit::new(used.clone()),
                lag: None,
                initial: None,
                gaps: 0,
                due: None,
                next_read: None,
                unconfirmed: None,
                confirmation_delay: CONFIRMATION_RECHECK,
            }));
    }

    /// Add the elapsed timers and visit every queue once, in a stable order.
    fn take_due(&mut self, now: Instant, turn: &mut Vec<usize>) {
        while let Some(timer) = self.timers.first().copied().filter(|(due, _)| *due <= now) {
            self.timers.remove(&timer);
            turn.push(timer.1);
        }
        turn.sort_unstable();
        turn.dedup();
    }

    async fn drive(&mut self, ctx: &Context<P>, slot: usize, draining: bool) {
        let Some(queue) = self.queues.get_mut(slot) else {
            return;
        };
        #[cfg(test)]
        DRIVES.set(DRIVES.get() + 1);
        if let Some(due) = queue.due {
            self.timers.remove(&(due, slot));
        }
        queue.drive(ctx, draining).await;
        if let Some(due) = queue.due {
            self.timers.insert((due, slot));
        }
    }
}

/// During normal operation, visits queues with a new signal or an elapsed
/// timer. The first turn scans all registered queues because signals can
/// predate the worker. While draining, it scans all slots and skips queues
/// with an empty batch and no positive resume offset.
pub(super) async fn run<P: TieredStoreProvider>(ctx: Arc<Context<P>>, index: usize, stop: CancellationToken) {
    let shard = &ctx.signals.shards[index];
    let mut schedule = Schedule {
        queues: Vec::new(),
        timers: BTreeSet::new(),
    };
    // Signals can predate this worker, and a previous term may have consumed them.
    let mut first = true;
    loop {
        // A slot is registered before it can become ready.
        let mut turn = shard.take_ready();
        schedule.register(shard, &ctx.used);
        let draining = stop.is_cancelled();
        if draining || std::mem::take(&mut first) {
            turn = (0..schedule.queues.len()).collect();
        }
        schedule.take_due(Instant::now(), &mut turn);
        for slot in turn {
            if draining {
                let queue = &schedule.queues[slot];
                if queue.batch.len() == 0 && queue.signal.resume.load(Ordering::Acquire) <= 0 {
                    continue;
                }
            }
            schedule.drive(&ctx, slot, stop.is_cancelled()).await;
        }
        if draining && schedule.queues.iter().all(|q| q.batch.len() == 0) {
            return;
        }
        let next = schedule.timers.first().map(|(due, _)| *due);
        if draining {
            tokio::time::sleep(RECHECK).await;
        } else if next.is_some_and(|time| time <= Instant::now()) {
            tokio::task::yield_now().await;
        } else {
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = shard.wake.notified() => {}
                _ = async { if let Some(deadline) = next { tokio::time::sleep_until(deadline).await; } }, if next.is_some() => {}
            }
        }
    }
}
