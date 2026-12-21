// Copyright 2026 The RocketMQ Rust Authors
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

use std::collections::VecDeque;
use std::fmt;
use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex as StdMutex;
use std::time::Duration;

use crate::ClientResult;
use futures::StreamExt;
use rocketmq_runtime::ChildServiceContext;
use tokio::sync::mpsc;
use tokio::sync::OwnedSemaphorePermit;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tokio_util::time::DelayQueue;
use tracing::warn;

use crate::runtime::spawn_client_task_with_context;

struct ScheduledItem<T> {
    item: T,
    _queued_permit: OwnedSemaphorePermit,
}

/// A retry transfers the admitted item without acquiring another capacity slot.
pub(crate) enum ConsumeDisposition<T> {
    Complete,
    Retry { item: T, after: Duration },
}

type DelayedCommand<T> = (ScheduledItem<T>, Duration);

impl<T> ScheduledItem<T> {
    fn into_item(self) -> T {
        self.item
    }
}

/// An enqueue failure that returns ownership of the rejected consume request.
pub(crate) struct ConsumeScheduleError<T> {
    item: T,
}

impl<T> ConsumeScheduleError<T> {
    pub(crate) fn into_item(self) -> T {
        self.item
    }
}

impl<T> fmt::Debug for ConsumeScheduleError<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ConsumeScheduleError")
            .field("reason", &"scheduler is stopping")
            .finish()
    }
}

/// Items waiting for a worker, in arrival order.
///
/// Each queued item adds one permit to `available`, and a worker that acquires a permit takes one
/// item. Workers wait on the semaphore independently: a woken worker takes its item without waiting
/// for any other worker to run, so several idle workers can start at once.
struct ReadyQueue<T> {
    items: parking_lot::Mutex<ReadyItems<T>>,
    available: Semaphore,
}

struct ReadyItems<T> {
    queue: VecDeque<ScheduledItem<T>>,
    closed: bool,
}

impl<T> ReadyQueue<T> {
    fn new() -> Self {
        Self {
            items: parking_lot::Mutex::new(ReadyItems {
                queue: VecDeque::new(),
                closed: false,
            }),
            available: Semaphore::new(0),
        }
    }

    /// Queues `item`, or returns it when the queue is closed.
    fn push(&self, item: ScheduledItem<T>) -> Result<(), ScheduledItem<T>> {
        {
            let mut items = self.items.lock();
            if items.closed {
                return Err(item);
            }
            items.queue.push_back(item);
        }
        self.available.add_permits(1);
        Ok(())
    }

    /// Waits for the next item; `None` once the queue is closed.
    ///
    /// Cancel safe: a permit that a dropped call had been granted goes back to the semaphore.
    async fn pop(&self) -> Option<ScheduledItem<T>> {
        let permit = self.available.acquire().await.ok()?;
        // The permit stands for an item that is already queued, so it is not given back.
        permit.forget();
        self.items.lock().queue.pop_front()
    }

    /// Rejects later items, wakes waiting workers and drops the queued items.
    fn close(&self) {
        let dropped = {
            let mut items = self.items.lock();
            items.closed = true;
            std::mem::take(&mut items.queue)
        };
        self.available.close();
        drop(dropped);
    }
}

/// A lifecycle-owned consume scheduler with a fixed worker set and one shared
/// delayed-retry queue.
pub(crate) struct BoundedConsumeScheduler<T> {
    ready: Arc<ReadyQueue<T>>,
    delayed_tx: mpsc::Sender<DelayedCommand<T>>,
    delayed_rx: StdMutex<Option<mpsc::Receiver<DelayedCommand<T>>>>,
    queued_slots: Arc<Semaphore>,
    #[cfg(any(test, feature = "test-support"))]
    capacity: usize,
    stopping: CancellationToken,
    force_stop: CancellationToken,
    tasks: TaskTracker,
    started: AtomicBool,
}

impl<T> BoundedConsumeScheduler<T>
where
    T: Send + 'static,
{
    pub(crate) fn new(capacity: usize) -> ClientResult<Self> {
        if capacity == 0 {
            return Err(crate::mq_client_err!(
                "consume scheduler capacity must be greater than 0"
            ));
        }
        let (delayed_tx, delayed_rx) = mpsc::channel(capacity);
        Ok(Self {
            ready: Arc::new(ReadyQueue::new()),
            delayed_tx,
            delayed_rx: StdMutex::new(Some(delayed_rx)),
            queued_slots: Arc::new(Semaphore::new(capacity)),
            #[cfg(any(test, feature = "test-support"))]
            capacity,
            stopping: CancellationToken::new(),
            force_stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
            started: AtomicBool::new(false),
        })
    }

    pub(crate) fn start<H, F>(
        &self,
        service_context: &ChildServiceContext,
        worker_count: usize,
        handler: H,
    ) -> ClientResult<()>
    where
        H: Fn(T) -> F + Send + Sync + Clone + 'static,
        F: Future<Output = ConsumeDisposition<T>> + Send + 'static,
    {
        if worker_count == 0 {
            return Err(crate::mq_client_err!(
                "consume scheduler worker count must be greater than 0"
            ));
        }
        if self.started.swap(true, Ordering::AcqRel) {
            return Ok(());
        }

        let delayed_rx = self
            .delayed_rx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .ok_or_else(|| crate::mq_client_err!("consume scheduler delayed receiver is unavailable"))?;

        self.spawn_delayed_dispatcher(service_context, delayed_rx)?;
        for _ in 0..worker_count {
            self.spawn_worker(service_context, handler.clone())?;
        }
        Ok(())
    }

    fn spawn_delayed_dispatcher(
        &self,
        service_context: &ChildServiceContext,
        mut delayed_rx: mpsc::Receiver<DelayedCommand<T>>,
    ) -> ClientResult<()> {
        let stopping = self.stopping.clone();
        let ready = Arc::clone(&self.ready);
        let task = self.tasks.track_future(async move {
            let mut delayed = DelayQueue::new();
            loop {
                if delayed.is_empty() {
                    tokio::select! {
                        biased;
                        _ = stopping.cancelled() => break,
                        command = delayed_rx.recv() => match command {
                            Some((item, delay)) => { delayed.insert(item, delay); }
                            None => break,
                        }
                    }
                    continue;
                }

                tokio::select! {
                    biased;
                    _ = stopping.cancelled() => break,
                    expired = delayed.next() => {
                        if let Some(expired) = expired {
                            // The item kept its admission permit; only shutdown rejects it.
                            if ready.push(expired.into_inner()).is_err() {
                                break;
                            }
                        }
                    },
                    command = delayed_rx.recv() => match command {
                        Some((item, delay)) => { delayed.insert(item, delay); }
                        None => break,
                    }
                }
            }
        });
        spawn_client_task_with_context(
            service_context,
            "rocketmq-client-consume-delay-scheduler",
            Box::pin(task),
        )
        .map(|_| ())
        .map_err(|error| crate::ClientError::service_source("consume_delay_scheduler", error))
    }

    fn spawn_worker<H, F>(&self, service_context: &ChildServiceContext, handler: H) -> ClientResult<()>
    where
        H: Fn(T) -> F + Send + Sync + 'static,
        F: Future<Output = ConsumeDisposition<T>> + Send + 'static,
    {
        let stopping = self.stopping.clone();
        let force_stop = self.force_stop.clone();
        let delayed_tx = self.delayed_tx.clone();
        let ready = Arc::clone(&self.ready);
        let task = self.tasks.track_future(async move {
            loop {
                let scheduled = tokio::select! {
                    biased;
                    _ = stopping.cancelled() => break,
                    item = ready.pop() => item,
                };
                let Some(scheduled) = scheduled else {
                    break;
                };
                let ScheduledItem { item, _queued_permit } = scheduled;
                let disposition = tokio::select! {
                    biased;
                    _ = force_stop.cancelled() => break,
                    disposition = handler(item) => disposition,
                };
                if let ConsumeDisposition::Retry { item, after } = disposition {
                    if stopping.is_cancelled() {
                        break;
                    }
                    // Every ready, running, and delayed item owns one of K permits.
                    // This transfer therefore always fits in the K-sized channel.
                    let scheduled = ScheduledItem { item, _queued_permit };
                    if let Err(error) = delayed_tx.try_send((scheduled, after)) {
                        let (_unfinished, _) = error.into_inner();
                        warn!("consume retry transfer rejected; unfinished messages remain uncommitted");
                        break;
                    }
                }
            }
        });
        spawn_client_task_with_context(service_context, "rocketmq-client-consume-worker", Box::pin(task))
            .map(|_| ())
            .map_err(|error| crate::ClientError::service_source("consume_worker", error))
    }

    pub(crate) async fn schedule(&self, item: T) -> Result<(), ConsumeScheduleError<T>> {
        if self.stopping.is_cancelled() {
            return Err(ConsumeScheduleError { item });
        }
        let permit = tokio::select! {
            biased;
            _ = self.stopping.cancelled() => return Err(ConsumeScheduleError { item }),
            permit = Arc::clone(&self.queued_slots).acquire_owned() => match permit {
                Ok(permit) => permit,
                Err(_) => return Err(ConsumeScheduleError { item }),
            }
        };
        if self.stopping.is_cancelled() {
            return Err(ConsumeScheduleError { item });
        }
        let scheduled = ScheduledItem {
            item,
            _queued_permit: permit,
        };
        self.ready.push(scheduled).map_err(|rejected| ConsumeScheduleError {
            item: rejected.into_item(),
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn queued(&self) -> usize {
        self.capacity.saturating_sub(self.queued_slots.available_permits())
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn task_count(&self) -> usize {
        self.tasks.len()
    }

    pub(crate) async fn shutdown(&self, timeout: Duration) -> bool {
        self.stopping.cancel();
        self.queued_slots.close();
        self.ready.close();
        self.delayed_rx
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        self.tasks.close();
        if tokio::time::timeout(timeout, self.tasks.wait()).await.is_ok() {
            return true;
        }
        self.force_stop.cancel();
        let stopped = tokio::time::timeout(Duration::from_secs(1), self.tasks.wait())
            .await
            .is_ok();
        if !stopped {
            warn!("bounded consume scheduler did not stop after forced cancellation");
        }
        stopped
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use super::*;
    use tokio::sync::Notify;

    fn update_peak(peak: &AtomicUsize, active: usize) {
        let mut observed = peak.load(Ordering::Acquire);
        while active > observed {
            match peak.compare_exchange_weak(observed, active, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return,
                Err(current) => observed = current,
            }
        }
    }

    async fn wait_for(counter: &AtomicUsize, expected: usize, changed: &Notify) {
        loop {
            let notified = changed.notified();
            if counter.load(Ordering::Acquire) >= expected {
                return;
            }
            notified.await;
        }
    }

    #[tokio::test]
    async fn fixed_workers_bound_execution_and_shutdown_cleanly() {
        let scheduler = BoundedConsumeScheduler::new(4).expect("scheduler config should be valid");
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));
        let changed = Arc::new(Notify::new());
        let releases = Arc::new(Semaphore::new(0));

        scheduler
            .start(
                &crate::runtime::test_service_context("bounded-consume-scheduler-test"),
                2,
                {
                    let active = Arc::clone(&active);
                    let peak = Arc::clone(&peak);
                    let completed = Arc::clone(&completed);
                    let changed = Arc::clone(&changed);
                    let releases = Arc::clone(&releases);
                    move |_item: usize| {
                        let active = Arc::clone(&active);
                        let peak = Arc::clone(&peak);
                        let completed = Arc::clone(&completed);
                        let changed = Arc::clone(&changed);
                        let releases = Arc::clone(&releases);
                        async move {
                            let now_active = active.fetch_add(1, Ordering::AcqRel) + 1;
                            update_peak(&peak, now_active);
                            changed.notify_waiters();
                            let permit = releases.acquire().await.expect("release semaphore stays open");
                            permit.forget();
                            active.fetch_sub(1, Ordering::AcqRel);
                            completed.fetch_add(1, Ordering::AcqRel);
                            changed.notify_waiters();
                            ConsumeDisposition::Complete
                        }
                    }
                },
            )
            .expect("scheduler should start");

        scheduler.schedule(1).await.expect("first item should enqueue");
        scheduler.schedule(2).await.expect("second item should enqueue");
        scheduler.schedule(3).await.expect("third item should enqueue");
        wait_for(&active, 2, &changed).await;
        assert_eq!(peak.load(Ordering::Acquire), 2);
        assert_eq!(scheduler.task_count(), 3, "two workers plus one shared delay task");

        releases.add_permits(2);
        wait_for(&completed, 2, &changed).await;
        releases.add_permits(1);
        wait_for(&completed, 3, &changed).await;

        assert!(scheduler.shutdown(Duration::from_secs(1)).await);
        assert_eq!(scheduler.task_count(), 0);
        assert_eq!(scheduler.queued(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_retries_share_one_owned_scheduler_task() {
        let scheduler = BoundedConsumeScheduler::new(64).expect("scheduler config should be valid");
        let completed = Arc::new(AtomicUsize::new(0));
        let changed = Arc::new(Notify::new());
        let runtime = rocketmq_runtime::RuntimeContext::try_from_current("bounded-consume-delay-test").unwrap();
        let context = runtime
            .service_context("bounded-consume-delay-service")
            .component("consume");
        scheduler
            .start(&context, 2, {
                let completed = Arc::clone(&completed);
                let changed = Arc::clone(&changed);
                move |(item, attempt)| {
                    let completed = Arc::clone(&completed);
                    let changed = Arc::clone(&changed);
                    async move {
                        if attempt == 0 {
                            return ConsumeDisposition::Retry {
                                item: (item, 1),
                                after: Duration::from_secs(5),
                            };
                        }
                        completed.fetch_add(1, Ordering::AcqRel);
                        changed.notify_waiters();
                        ConsumeDisposition::Complete
                    }
                }
            })
            .expect("scheduler should start");

        for item in 0..64 {
            scheduler.schedule((item, 0)).await.expect("item should enqueue");
        }
        assert_eq!(scheduler.task_count(), 3, "retry count must not create more tasks");
        tokio::time::timeout(Duration::from_secs(6), wait_for(&completed, 64, &changed))
            .await
            .expect("all delayed retries should complete");
        assert_eq!(scheduler.task_count(), 3, "completed retries reuse the same tasks");
        assert!(scheduler.shutdown(Duration::from_secs(1)).await);
    }

    #[tokio::test]
    async fn shutdown_releases_blocked_admission_and_returns_item_ownership() {
        let scheduler = BoundedConsumeScheduler::new(1).expect("scheduler config should be valid");
        let entered = Arc::new(Notify::new());
        let active = Arc::new(AtomicBool::new(false));
        scheduler
            .start(
                &crate::runtime::test_service_context("bounded-consume-backpressure-test"),
                1,
                {
                    let entered = Arc::clone(&entered);
                    let active = Arc::clone(&active);
                    move |_item: usize| {
                        let entered = Arc::clone(&entered);
                        let active = Arc::clone(&active);
                        async move {
                            active.store(true, Ordering::Release);
                            entered.notify_waiters();
                            futures::future::pending::<ConsumeDisposition<usize>>().await
                        }
                    }
                },
            )
            .expect("scheduler should start");

        scheduler.schedule(1).await.expect("active item should enqueue");
        loop {
            let notified = entered.notified();
            if active.load(Ordering::Acquire) {
                break;
            }
            notified.await;
        }
        let blocked = scheduler.schedule(2);
        tokio::pin!(blocked);
        tokio::select! {
            result = &mut blocked => panic!("admission should wait while the queue is full: {result:?}"),
            () = tokio::task::yield_now() => {}
        }

        assert!(scheduler.shutdown(Duration::ZERO).await);
        let rejected = blocked.await.expect_err("shutdown must reject blocked admission");
        assert_eq!(rejected.into_item(), 2);
        assert_eq!(scheduler.queued(), 0);
    }
    #[tokio::test(start_paused = true)]
    async fn saturated_workers_retry_with_original_capacity_and_release_on_shutdown() {
        for workers in [1, 2] {
            let scheduler = BoundedConsumeScheduler::new(2).unwrap();
            let entered = Arc::new(AtomicUsize::new(0));
            let changed = Arc::new(Notify::new());
            let releases = Arc::new(Semaphore::new(0));
            let runs = Arc::new(AtomicUsize::new(0));
            let runtime = rocketmq_runtime::RuntimeContext::try_from_current("saturated-retry").unwrap();
            let context = runtime.service_context("saturated-retry-service").component("consume");
            scheduler
                .start(&context, workers, {
                    let entered = entered.clone();
                    let changed = changed.clone();
                    let releases = releases.clone();
                    let runs = runs.clone();
                    move |(item, attempt)| {
                        let entered = entered.clone();
                        let changed = changed.clone();
                        let releases = releases.clone();
                        let runs = runs.clone();
                        async move {
                            if attempt == 0 {
                                entered.fetch_add(1, Ordering::AcqRel);
                                changed.notify_waiters();
                                releases.acquire().await.unwrap().forget();
                            }
                            runs.fetch_add(1, Ordering::AcqRel);
                            changed.notify_waiters();
                            ConsumeDisposition::Retry {
                                item: (item, attempt + 1),
                                after: Duration::from_secs(5),
                            }
                        }
                    }
                })
                .unwrap();
            scheduler.schedule((0, 0)).await.unwrap();
            scheduler.schedule((1, 0)).await.unwrap();
            wait_for(&entered, workers, &changed).await;
            assert_eq!(scheduler.queued(), 2, "running items retain their permits");
            releases.add_permits(2);
            wait_for(&runs, 2, &changed).await;
            for expected in [4, 6, 8] {
                tokio::time::timeout(Duration::from_secs(6), wait_for(&runs, expected, &changed))
                    .await
                    .unwrap();
                assert_eq!(scheduler.queued(), 2, "retries must not grow admission");
            }
            assert!(scheduler.shutdown(Duration::from_secs(1)).await);
            assert_eq!(scheduler.queued(), 0);
            assert_eq!(scheduler.task_count(), 0);
        }
    }

    fn queued_item(slots: &Arc<Semaphore>, item: usize) -> ScheduledItem<usize> {
        ScheduledItem {
            item,
            _queued_permit: Arc::clone(slots)
                .try_acquire_owned()
                .expect("the test admits fewer items than its slots"),
        }
    }

    #[tokio::test]
    async fn waiting_workers_take_items_without_waiting_for_each_other() {
        use futures::FutureExt;

        let queue = ReadyQueue::new();
        let slots = Arc::new(Semaphore::new(2));
        let mut first = std::pin::pin!(queue.pop());
        let mut second = std::pin::pin!(queue.pop());
        assert!(first.as_mut().now_or_never().is_none());
        assert!(second.as_mut().now_or_never().is_none());

        for item in [1, 2] {
            assert!(queue.push(queued_item(&slots, item)).is_ok());
        }

        // The second worker runs before the first one was polled again and still gets an item.
        let second_item = second
            .as_mut()
            .now_or_never()
            .expect("a woken worker does not wait for an earlier one")
            .expect("the queue is open")
            .into_item();
        let first_item = first
            .as_mut()
            .now_or_never()
            .expect("the first worker has its item too")
            .expect("the queue is open")
            .into_item();
        let mut taken = [first_item, second_item];
        taken.sort_unstable();
        assert_eq!(taken, [1, 2]);
        assert_eq!(
            slots.available_permits(),
            2,
            "taken items release their slots when dropped"
        );
    }

    #[tokio::test]
    async fn closed_ready_queue_ends_waiting_workers_and_returns_new_items() {
        use futures::FutureExt;

        let queue = ReadyQueue::new();
        let slots = Arc::new(Semaphore::new(2));
        assert!(queue.push(queued_item(&slots, 1)).is_ok());
        let mut waiting = std::pin::pin!(async {
            let first = queue.pop().await;
            (first, queue.pop().await)
        });
        assert!(waiting.as_mut().now_or_never().is_none());

        queue.close();

        let (first, after_close) = waiting
            .as_mut()
            .now_or_never()
            .expect("closing wakes the waiting worker");
        assert_eq!(first.map(ScheduledItem::into_item), Some(1));
        assert!(after_close.is_none());
        let rejected = queue
            .push(queued_item(&slots, 2))
            .expect_err("a closed queue rejects new items");
        assert_eq!(rejected.into_item(), 2);
        assert_eq!(slots.available_permits(), 2, "dropped items release their slots");
    }
}
