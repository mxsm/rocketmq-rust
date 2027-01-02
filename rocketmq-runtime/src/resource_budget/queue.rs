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

use std::collections::VecDeque;
use std::fmt;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::time::Instant;

use super::budget::BudgetAdmission;
use super::budget::BudgetRejection;
use super::budget::PermitBudgetTransferStatus;
use super::budget::ResourceBudget;
use super::budget::ResourcePermit;
use super::limit::BudgetClass;
use super::limit::BudgetDimension;
use super::limit::FullPolicy;

/// Identifies the queue push outcome state.
#[derive(Debug)]
pub enum QueueEnqueueStatus<T> {
    /// Represents the enqueued case.
    Enqueued,
    /// Represents the coalesced case.
    Coalesced {
        /// The replaced value.
        replaced: usize,
    },
    /// Represents the dropped stale case.
    DroppedStale {
        /// The dropped value.
        dropped: usize,
    },
    /// The item was not accepted and is returned to the caller unchanged.
    Rejected {
        /// The submitted item.
        item: T,
        /// The source-free normal rejection reason.
        rejection: QueuePushRejection,
    },
}

/// A source-free normal queue-admission rejection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QueuePushRejection {
    /// The resource budget rejected the item.
    BudgetExhausted(BudgetRejection),
    /// The absolute admission deadline elapsed.
    DeadlineExceeded,
    /// The queue is closed.
    Closed,
    /// The queue closed a slow consumer.
    SlowConsumerClosed,
}

/// A push rejected because its permit belongs to another budget tree.
///
/// The item and its unchanged permit are returned together. The permit still
/// holds the charge the caller acquired, so dropping it here would release
/// capacity that the caller is still accounting for.
///
/// The permit is boxed because a [`ResourcePermit`] inlines its ancestor
/// reservations and this is only reachable when a caller passes a permit from
/// an unrelated budget tree.
#[derive(Debug)]
pub struct ForeignPermit<T> {
    /// The item that was not enqueued.
    pub item: T,
    /// The unchanged permit, still holding its charge.
    pub permit: Box<ResourcePermit>,
}

/// Represents budgeted item.
pub struct BudgetedItem<T> {
    item: T,
    enqueued_at: Duration,
    permit: ResourcePermit,
}

impl<T> BudgetedItem<T> {
    #[must_use]
    /// Converts this value into item.
    pub fn into_item(self) -> T {
        self.item
    }

    #[must_use]
    /// Converts this value into parts.
    pub fn into_parts(self) -> (T, ResourcePermit, Duration) {
        (self.item, self.permit, self.enqueued_at)
    }

    #[must_use]
    /// Returns the enqueued at.
    pub const fn enqueued_at(&self) -> Duration {
        self.enqueued_at
    }

    #[must_use]
    /// Returns the retained bytes.
    pub fn retained_bytes(&self) -> usize {
        self.permit.bytes()
    }
}

/// Represents queue snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueSnapshot {
    /// The path value.
    pub path: Arc<str>,
    /// The depth value.
    pub depth: usize,
    /// The number of reserved entries.
    pub reserved_count: usize,
    /// The retained size in bytes.
    pub retained_bytes: usize,
    /// The oldest age value.
    pub oldest_age: Option<Duration>,
    /// The number of throttled entries.
    pub throttled_count: u64,
    /// Counts rejection events recorded by this budget. A push that succeeds
    /// after coalescing can still record a rejected initial reservation.
    pub rejected_count: u64,
    /// The number of dropped entries.
    pub dropped_count: u64,
    /// The number of coalesced entries.
    pub coalesced_count: u64,
    /// The number of closed slow consumer entries.
    pub closed_slow_consumer_count: u64,
    /// The number of producers currently waiting for admission.
    pub waiters: usize,
    /// The cumulative number of producers that waited for admission.
    pub wait_count: u64,
    /// The number of items returned because their admission deadline elapsed.
    pub deadline_exceeded_count: u64,
    /// Whether closed.
    pub closed: bool,
}

/// Represents budgeted queue.
pub struct BudgetedQueue<T> {
    inner: Arc<QueueInner<T>>,
}

impl<T> Clone for BudgetedQueue<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T> fmt::Debug for BudgetedQueue<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("BudgetedQueue")
            .field("budget", &self.inner.budget)
            .finish_non_exhaustive()
    }
}

impl<T> BudgetedQueue<T> {
    #[must_use]
    /// Creates a new `BudgetedQueue`.
    pub fn new(budget: ResourceBudget) -> Self {
        Self {
            inner: Arc::new(QueueInner {
                budget,
                state: Mutex::new(QueueState {
                    items: VecDeque::new(),
                    closed: false,
                }),
                coalesce_push: Mutex::new(()),
                notify: Notify::new(),
                metrics: QueueMetrics::default(),
            }),
        }
    }

    /// Returns whether two handles refer to the same physical queue.
    #[must_use]
    pub fn is_same_queue(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Attempts to push.
    pub fn try_push(&self, item: T, retained_bytes: usize, class: BudgetClass) -> QueueEnqueueStatus<T> {
        // Retained permits are released inside admission; arbitrary item
        // destructors run only after every queue and dynamic gate is unlocked.
        let mut discarded = Vec::new();
        let _coalesce_guard = if self.inner.budget.limit().full_policy == FullPolicy::CoalesceLatest {
            Some(
                self.inner
                    .coalesce_push
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
        } else {
            None
        };
        let admission = match self.inner.budget.admit() {
            Ok(admission) => admission,
            Err(_) => {
                return QueueEnqueueStatus::Rejected {
                    item,
                    rejection: QueuePushRejection::Closed,
                }
            }
        };
        let dropped = self.apply_age_policy(&mut discarded);
        match admission.try_acquire(retained_bytes, class) {
            Ok(permit) => {
                if let Some(rejected) = self.enqueue(item, permit) {
                    return rejected;
                }
                if dropped == 0 {
                    QueueEnqueueStatus::Enqueued
                } else {
                    QueueEnqueueStatus::DroppedStale { dropped }
                }
            }
            Err(error) => self.handle_full(&admission, item, retained_bytes, class, error, &mut discarded),
        }
    }

    /// Pushes an item whose retained bytes are already charged by `permit`.
    ///
    /// The permit is transferred into the queue, so an admission at the
    /// caller's own ingress boundary and the queue retention charge the shared
    /// ancestor chain exactly once. A permit acquired from an ancestor of this
    /// queue's budget is rebound to the queue before it is retained, which is
    /// the difference between this entry point and the ones that acquire their
    /// own permit from `retained_bytes`.
    ///
    /// A rejection returns the item and releases the transferred charge, which
    /// matches the entry points that acquire their own permit: an item that was
    /// not retained holds no reservation.
    ///
    /// # Errors
    ///
    /// Returns [`ForeignPermit`] with the item and its unchanged permit when
    /// `permit` does not belong to this queue's budget tree. The permit still
    /// holds the caller's charge, so it is handed back instead of dropped.
    pub fn try_push_budgeted(
        &self,
        item: T,
        mut permit: ResourcePermit,
    ) -> Result<QueueEnqueueStatus<T>, ForeignPermit<T>> {
        let mut discarded = Vec::new();
        if !permit.belongs_to_tree(&self.inner.budget) {
            return Err(ForeignPermit {
                item,
                permit: Box::new(permit),
            });
        }
        let _coalesce_guard = if self.inner.budget.limit().full_policy == FullPolicy::CoalesceLatest {
            Some(
                self.inner
                    .coalesce_push
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner),
            )
        } else {
            None
        };
        let admission = match self.inner.budget.admit() {
            Ok(admission) => admission,
            Err(_) => {
                return Ok(QueueEnqueueStatus::Rejected {
                    item,
                    rejection: QueuePushRejection::Closed,
                })
            }
        };
        let dropped = self.apply_age_policy(&mut discarded);
        match permit.try_rebind_admitted(&admission) {
            PermitBudgetTransferStatus::Rebound | PermitBudgetTransferStatus::Unchanged => {
                if let Some(rejected) = self.enqueue(item, permit) {
                    return Ok(rejected);
                }
                Ok(if dropped == 0 {
                    QueueEnqueueStatus::Enqueued
                } else {
                    QueueEnqueueStatus::DroppedStale { dropped }
                })
            }
            PermitBudgetTransferStatus::Rejected(rejection) => Ok(QueueEnqueueStatus::Rejected {
                item,
                rejection: QueuePushRejection::BudgetExhausted(rejection),
            }),
        }
    }

    /// Attempts to push data.
    pub fn try_push_data(&self, item: T, retained_bytes: usize) -> QueueEnqueueStatus<T> {
        self.try_push(item, retained_bytes, BudgetClass::Data)
    }

    /// Attempts to push control.
    pub fn try_push_control(&self, item: T, retained_bytes: usize) -> QueueEnqueueStatus<T> {
        self.try_push(item, retained_bytes, BudgetClass::Control)
    }

    /// Pushes one item, waiting for count and byte capacity until an absolute
    /// Tokio deadline when this queue uses [`FullPolicy::WaitUntilDeadline`].
    ///
    /// With `WaitUntilDeadline`, an item that cannot fit the count or byte
    /// limit for its class in this queue or any ancestor budget is rejected
    /// immediately with `QueuePushRejection::BudgetExhausted`. For data items,
    /// the check excludes capacity reserved for control traffic.
    ///
    /// Other full policies retain their existing immediate behavior. Rate
    /// exhaustion remains an immediate rejection because capacity-release notifications do not represent token
    /// refill time.
    ///
    /// Every rejection contains the original item.
    pub async fn push_until(
        &self,
        item: T,
        retained_bytes: usize,
        class: BudgetClass,
        deadline: Instant,
    ) -> QueueEnqueueStatus<T> {
        if self.inner.budget.limit().full_policy != FullPolicy::WaitUntilDeadline {
            return self.try_push(item, retained_bytes, class);
        }
        if self.is_closed() {
            return QueueEnqueueStatus::Rejected {
                item,
                rejection: QueuePushRejection::Closed,
            };
        }
        if let Some(rejection) = self.inner.budget.permanent_acquire_rejection(retained_bytes, class) {
            return QueueEnqueueStatus::Rejected {
                item,
                rejection: if rejection.is_closed() {
                    QueuePushRejection::Closed
                } else {
                    QueuePushRejection::BudgetExhausted(rejection)
                },
            };
        }

        let mut waiter = None;
        loop {
            let capacity_notified = self.inner.budget.capacity_notify().notified();
            tokio::pin!(capacity_notified);
            capacity_notified.as_mut().enable();
            // Counted before the capacity check below, so a release in between still wakes us.
            let _capacity_waiter = self.inner.budget.capacity_notify().register_waiter();
            let state_notified = self.inner.notify.notified();
            tokio::pin!(state_notified);
            state_notified.as_mut().enable();

            if self.is_closed() {
                return QueueEnqueueStatus::Rejected {
                    item,
                    rejection: QueuePushRejection::Closed,
                };
            }
            if Instant::now() >= deadline {
                self.inner.metrics.record_deadline_exceeded();
                return QueueEnqueueStatus::Rejected {
                    item,
                    rejection: QueuePushRejection::DeadlineExceeded,
                };
            }

            {
                // Publish the retained item before a dynamic close can wake a
                // receiver and allow it to conclude that the queue has drained.
                let admission = match self.inner.budget.admit() {
                    Ok(admission) => admission,
                    Err(_) => {
                        return QueueEnqueueStatus::Rejected {
                            item,
                            rejection: QueuePushRejection::Closed,
                        }
                    }
                };
                match admission.try_acquire_waiting(retained_bytes, class) {
                    Ok(permit) => {
                        return self.enqueue(item, permit).unwrap_or(QueueEnqueueStatus::Enqueued);
                    }
                    Err(error) if error.dimension() == Some(BudgetDimension::Rate) => {
                        self.inner.budget.record_budget_rejection(&error);
                        return QueueEnqueueStatus::Rejected {
                            item,
                            rejection: QueuePushRejection::BudgetExhausted(error),
                        };
                    }
                    Err(_) => {}
                }
            }

            if waiter.is_none() {
                waiter = Some(self.inner.metrics.begin_wait());
            }
            let deadline_sleep = tokio::time::sleep_until(deadline);
            tokio::pin!(deadline_sleep);
            tokio::select! {
                biased;
                () = &mut deadline_sleep => {
                    self.inner.metrics.record_deadline_exceeded();
                    return QueueEnqueueStatus::Rejected { item, rejection: QueuePushRejection::DeadlineExceeded };
                }
                () = &mut state_notified => {}
                () = &mut capacity_notified => {}
            }
        }
    }

    /// Removes one item and releases its reservation before returning the payload.
    ///
    /// Use [`Self::try_pop_budgeted`] when processing must retain the charge
    /// after the item leaves the queue.
    pub fn try_pop(&self) -> Option<T> {
        self.try_pop_budgeted().map(BudgetedItem::into_item)
    }

    /// Removes one item while transferring its reservation to the caller.
    ///
    /// The charge remains until the returned [`BudgetedItem`] or its permit is
    /// dropped, consumed, or rebound. Queue depth alone does not measure the
    /// number of outstanding reservations.
    pub fn try_pop_budgeted(&self) -> Option<BudgetedItem<T>> {
        let mut discarded = Vec::new();
        self.apply_age_policy(&mut discarded);
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.items.pop_front()
    }

    /// Retains queued items that satisfy `keep` and releases the resource
    /// permits owned by every removed item.
    ///
    /// The relative order of retained items is preserved.
    pub fn retain(&self, mut keep: impl FnMut(&T) -> bool) -> usize {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let previous_len = state.items.len();
        state.items.retain(|item| keep(&item.item));
        previous_len - state.items.len()
    }

    /// Asynchronously receives a payload, releasing its reservation on return.
    ///
    /// Returns `None` after closed admission and queued work have drained.
    pub async fn recv(&self) -> Option<T> {
        self.recv_budgeted().await.map(BudgetedItem::into_item)
    }

    /// Asynchronously receives an item with its reservation still attached.
    ///
    /// Returns `None` after closed admission and queued work have drained.
    /// Cancellation of this wait does not consume a queued item.
    pub async fn recv_budgeted(&self) -> Option<BudgetedItem<T>> {
        // A queued item needs no wakeup registration.
        if let Some(item) = self.try_pop_budgeted() {
            return Some(item);
        }
        // The receiver waits for an item or for its budget to close. It does not count as a
        // capacity waiter: releases elsewhere in the tree must not wake it, and closure always
        // notifies. A budget that cannot close needs no closure wait at all.
        let budget_can_close = self.inner.budget.can_close();
        loop {
            let notified = self.inner.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let budget_closed = self.inner.budget.capacity_notify().notified();
            tokio::pin!(budget_closed);
            if budget_can_close {
                budget_closed.as_mut().enable();
            }
            if let Some(item) = self.try_pop_budgeted() {
                return Some(item);
            }
            if self.is_closed() {
                // An accepted producer can publish between the first pop and
                // closure observation. Closure has now joined admission, so
                // this final pop cannot miss a later accepted enqueue.
                return self.try_pop_budgeted();
            }
            if budget_can_close {
                tokio::select! {
                    _ = &mut notified => {},
                    _ = &mut budget_closed => {},
                }
            } else {
                notified.await;
            }
        }
    }

    /// Executes close.
    pub fn close(&self) {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.closed = true;
        drop(state);
        self.inner.notify.notify_waiters();
    }

    #[must_use]
    /// Returns whether closed.
    pub fn is_closed(&self) -> bool {
        self.inner.budget.is_closed()
            || self
                .inner
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .closed
    }

    #[must_use]
    /// Returns the len.
    pub fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .items
            .len()
    }

    #[must_use]
    /// Returns whether empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[must_use]
    /// Returns the snapshot.
    pub fn snapshot(&self) -> QueueSnapshot {
        let budget_closed = self.inner.budget.is_closed();
        let now = self.inner.budget.monotonic_now();
        let state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let budget = self.inner.budget.snapshot();
        QueueSnapshot {
            path: budget.path,
            depth: state.items.len(),
            reserved_count: budget.current_count,
            retained_bytes: budget.current_bytes,
            oldest_age: state.items.front().map(|entry| now.saturating_sub(entry.enqueued_at)),
            throttled_count: budget.throttled_count,
            rejected_count: budget.rejected_count,
            dropped_count: budget.dropped_count,
            coalesced_count: budget.coalesced_count,
            closed_slow_consumer_count: budget.closed_slow_consumer_count,
            waiters: self.inner.metrics.waiters.load(Ordering::Acquire),
            wait_count: self.inner.metrics.wait_count.load(Ordering::Relaxed),
            deadline_exceeded_count: self.inner.metrics.deadline_exceeded_count.load(Ordering::Relaxed),
            closed: state.closed || budget_closed,
        }
    }

    fn enqueue(&self, item: T, permit: ResourcePermit) -> Option<QueueEnqueueStatus<T>> {
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if state.closed {
            return Some(QueueEnqueueStatus::Rejected {
                item,
                rejection: QueuePushRejection::Closed,
            });
        }
        state.items.push_back(BudgetedItem {
            item,
            enqueued_at: self.inner.budget.monotonic_now(),
            permit,
        });
        drop(state);
        self.inner.notify.notify_one();
        None
    }

    fn handle_full(
        &self,
        admission: &BudgetAdmission<'_>,
        item: T,
        retained_bytes: usize,
        class: BudgetClass,
        rejection: BudgetRejection,
        discarded: &mut Vec<T>,
    ) -> QueueEnqueueStatus<T> {
        match self.inner.budget.limit().full_policy {
            FullPolicy::Reject | FullPolicy::WaitUntilDeadline | FullPolicy::DropStale => {
                QueueEnqueueStatus::Rejected {
                    item,
                    rejection: QueuePushRejection::BudgetExhausted(rejection),
                }
            }
            FullPolicy::CoalesceLatest => {
                if rejection.dimension() == Some(BudgetDimension::Rate)
                    || rejection.exhausted_path() != self.inner.budget.path()
                {
                    return QueueEnqueueStatus::Rejected {
                        item,
                        rejection: QueuePushRejection::BudgetExhausted(rejection),
                    };
                }
                if !self.item_can_fit(retained_bytes, class) {
                    return QueueEnqueueStatus::Rejected {
                        item,
                        rejection: QueuePushRejection::BudgetExhausted(rejection),
                    };
                }
                let replaced = {
                    let mut state = self
                        .inner
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    if state.closed {
                        return QueueEnqueueStatus::Rejected {
                            item,
                            rejection: QueuePushRejection::Closed,
                        };
                    }
                    let replaced = state.items.len();
                    discarded.extend(state.items.drain(..).map(BudgetedItem::into_item));
                    replaced
                };
                self.inner.budget.record_coalesced(replaced);
                let permit = match admission.try_acquire(retained_bytes, class) {
                    Ok(permit) => permit,
                    Err(retry_error) => {
                        return QueueEnqueueStatus::Rejected {
                            item,
                            rejection: QueuePushRejection::BudgetExhausted(retry_error),
                        };
                    }
                };
                self.enqueue(item, permit)
                    .unwrap_or(QueueEnqueueStatus::Coalesced { replaced })
            }
            FullPolicy::CloseSlowConsumer => {
                let dropped = {
                    let mut state = self
                        .inner
                        .state
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    state.closed = true;
                    let dropped = state.items.len();
                    discarded.extend(state.items.drain(..).map(BudgetedItem::into_item));
                    dropped
                };
                self.inner.budget.record_dropped(dropped);
                self.inner.budget.record_slow_consumer_closed();
                self.inner.notify.notify_waiters();
                QueueEnqueueStatus::Rejected {
                    item,
                    rejection: QueuePushRejection::SlowConsumerClosed,
                }
            }
        }
    }

    fn item_can_fit(&self, retained_bytes: usize, class: BudgetClass) -> bool {
        let limit = self.inner.budget.limit();
        let (count_capacity, byte_capacity) = match class {
            BudgetClass::Data => (
                limit.capacity.count.saturating_sub(limit.control_reserve.count),
                limit.capacity.bytes.saturating_sub(limit.control_reserve.bytes),
            ),
            BudgetClass::Control => (limit.capacity.count, limit.capacity.bytes),
        };
        count_capacity > 0 && retained_bytes <= byte_capacity
    }

    fn apply_age_policy(&self, discarded: &mut Vec<T>) -> usize {
        let Some(max_age) = self.inner.budget.limit().max_age else {
            return 0;
        };
        let policy = self.inner.budget.limit().full_policy;
        if !matches!(policy, FullPolicy::DropStale | FullPolicy::CloseSlowConsumer) {
            return 0;
        }
        let now = self.inner.budget.monotonic_now();
        let mut state = self
            .inner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if policy == FullPolicy::CloseSlowConsumer
            && state
                .items
                .front()
                .is_some_and(|entry| now.saturating_sub(entry.enqueued_at) >= max_age)
        {
            state.closed = true;
            let dropped = state.items.len();
            discarded.extend(state.items.drain(..).map(BudgetedItem::into_item));
            drop(state);
            self.inner.budget.record_dropped(dropped);
            self.inner.budget.record_slow_consumer_closed();
            self.inner.notify.notify_waiters();
            return dropped;
        }
        let mut dropped = 0;
        while state
            .items
            .front()
            .is_some_and(|entry| now.saturating_sub(entry.enqueued_at) >= max_age)
        {
            if let Some(item) = state.items.pop_front() {
                discarded.push(item.into_item());
            }
            dropped += 1;
        }
        drop(state);
        self.inner.budget.record_dropped(dropped);
        dropped
    }
}

struct QueueInner<T> {
    budget: ResourceBudget,
    state: Mutex<QueueState<T>>,
    coalesce_push: Mutex<()>,
    notify: Notify,
    metrics: QueueMetrics,
}

struct QueueState<T> {
    items: VecDeque<BudgetedItem<T>>,
    closed: bool,
}

#[derive(Default)]
struct QueueMetrics {
    waiters: AtomicUsize,
    wait_count: AtomicU64,
    deadline_exceeded_count: AtomicU64,
}

impl QueueMetrics {
    fn begin_wait(&self) -> WaiterGuard<'_> {
        self.wait_count.fetch_add(1, Ordering::Relaxed);
        self.waiters.fetch_add(1, Ordering::AcqRel);
        WaiterGuard { metrics: self }
    }

    fn record_deadline_exceeded(&self) {
        self.deadline_exceeded_count.fetch_add(1, Ordering::Relaxed);
    }
}

struct WaiterGuard<'a> {
    metrics: &'a QueueMetrics,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        let previous = self.metrics.waiters.fetch_sub(1, Ordering::AcqRel);
        debug_assert!(previous > 0);
    }
}
