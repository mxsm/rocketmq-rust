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

//! Resident threads for the consume listener lane.
//!
//! A listener call is the per-message unit of a push consumer, so the lane does not register each
//! call in the task table, time its phases or hand it to Tokio's blocking pool. Calls wait in one
//! bounded queue and run on threads the pool starts on demand, up to the lane's concurrency, and
//! retires after `keep_alive` without work. Each thread enters the owning runtime, so a listener
//! sees the same Tokio context as on the shared blocking lanes.
//!
//! The pool belongs to the root service context of a [`RuntimeOwner`](crate::RuntimeOwner): owner
//! shutdown closes it, fails the calls still queued and waits for the running ones. A listener
//! cannot be interrupted, as before.

use std::collections::VecDeque;
use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::MutexGuard;
use tokio::sync::Notify;

use crate::error::RuntimeError;
use crate::error::RuntimeResult;
use crate::handle::RuntimeHandle;
use crate::RuntimeOperation;

/// How long a thread that ran out of work looks for the next call before it sleeps.
///
/// Waking a sleeping thread costs both sides more than a short listener does. Under load the next
/// call usually arrives within this time. One thread at a time may do this; a second one gains
/// little and costs as much.
const LINGER: Duration = Duration::from_micros(20);

/// After this many idle periods without a successful linger, threads sleep at once and only every
/// [`LINGER_PROBE_INTERVAL`]th one tries again, so a quiet consumer does not pay for lingering.
const MAX_LINGER_MISSES: u32 = 8;
const LINGER_PROBE_INTERVAL: u32 = 32;

/// Calls that run shorter than this on average are short: a sleeping thread takes longer to wake
/// than such a call takes to run, so a thread that finishes its call usually takes the next one
/// first.
const SHORT_CALL: Duration = LINGER;

/// What a queued call is told to do when a thread takes it, or when the pool drops it.
pub(super) enum Dispatch {
    Run,
    QueueExpired,
    Closed,
}

/// A queued call: runs its operation, or reports why it did not, through its own result channel.
///
/// The job drops the [`Finish`] guard before it sends the result, so a caller that has the result
/// no longer sees the call as running.
type Job = Box<dyn for<'a> FnOnce(Dispatch, Finish<'a>) + Send>;

/// Ends the running count of one dequeued call when dropped.
pub(super) struct Finish<'a>(Option<&'a Shared>);

impl Drop for Finish<'_> {
    fn drop(&mut self) {
        if let Some(shared) = self.0 {
            if shared.running.fetch_sub(1, Ordering::SeqCst) == 1 && shared.closed.load(Ordering::SeqCst) {
                shared.idle.notify_waiters();
            }
        }
    }
}

/// Why the pool did not queue a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Rejection {
    Closed,
    QueueFull,
}

/// Sizing of a [`ListenerPool`], from the lane's policy and the runtime configuration.
#[derive(Debug, Clone)]
pub(super) struct ListenerPoolConfig {
    pub(super) thread_name: String,
    pub(super) stack_size: Option<usize>,
    pub(super) max_threads: usize,
    pub(super) max_queue: usize,
    pub(super) keep_alive: Duration,
    pub(super) warn_after: Duration,
}

/// Cloneable handle to one pool; every clone submits to the same threads.
#[derive(Clone)]
pub(super) struct ListenerPool {
    shared: Arc<Shared>,
}

pub(super) struct Shared {
    runtime: RuntimeHandle,
    config: ListenerPoolConfig,
    state: Mutex<State>,
    work: Condvar,
    // Mirrors the queue length for lingering threads, which do not hold the lock.
    queued: AtomicUsize,
    // Mirrors `State::closed` for the completion path, which does not take the lock.
    closed: AtomicBool,
    // Calls taken from the queue and not yet finished; raised under the state lock.
    running: AtomicUsize,
    // Notified when `running` drops to zero after the pool closed.
    idle: Notify,
    // Moving average of how long a call runs, in nanoseconds; each call weighs 1/8. It starts at
    // `SHORT_CALL`, so a new pool treats its calls as long until short ones arrive.
    call_nanos: AtomicU64,
}

struct State {
    queue: VecDeque<QueuedJob>,
    threads: usize,
    // Threads waiting for work, including those notified and not yet running again.
    waiting: usize,
    // Notified waiters that have not taken the lock again; `waiting - notified` can still be woken.
    notified: usize,
    // Threads running a call they took from the queue.
    executing: usize,
    // Whether a thread looks for work without the lock. It takes a call before it sleeps, if there
    // is one.
    lingering: bool,
    // Times a thread went to sleep since a linger last found a call.
    linger_misses: u32,
    closed: bool,
}

impl State {
    fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            threads: 0,
            waiting: 0,
            notified: 0,
            executing: 0,
            lingering: false,
            linger_misses: 0,
            closed: false,
        }
    }

    /// Whether the call just queued needs a thread woken or started for it.
    ///
    /// The lingering thread takes a call that is alone in the queue. Long calls may block, so each
    /// of the others gets a thread. Short calls are covered by [`Self::short_calls_need_thread`].
    fn call_needs_thread(&self, short_calls: bool) -> bool {
        if self.lingering && self.queue.len() == 1 {
            return false;
        }
        !short_calls || self.short_calls_need_thread(self.executing)
    }

    /// Whether a thread that just took a short call should get another thread for the calls still
    /// queued, before its own call runs and possibly blocks.
    fn hands_on_queue(&self, short_calls: bool) -> bool {
        // The thread that took the call is counted as running one, but it is not free soon.
        short_calls && !self.queue.is_empty() && self.short_calls_need_thread(self.executing.saturating_sub(1))
    }

    /// Whether the queued short calls need another thread, given how many threads run a call that
    /// will soon end.
    ///
    /// A sleeping thread takes longer to wake than a short call takes to run, so a thread that
    /// finishes its call usually takes the next one first. Calls wake threads only beyond those
    /// that will take them anyway: the lingering one, the woken ones and the ones finishing a call.
    /// One woken thread stays on its way while calls wait, in case the running calls block.
    fn short_calls_need_thread(&self, finishing: usize) -> bool {
        if self.queue.is_empty() {
            return false;
        }
        if self.notified == 0 && !self.lingering {
            return true;
        }
        self.queue.len() > usize::from(self.lingering) + self.notified + finishing
    }

    /// Whether a thread without work should look for the next call before it sleeps.
    fn should_linger(&self) -> bool {
        !self.lingering
            && (self.linger_misses < MAX_LINGER_MISSES || self.linger_misses.is_multiple_of(LINGER_PROBE_INTERVAL))
    }
}

struct QueuedJob {
    queued_at: Instant,
    // A call taken after this instant is not run.
    run_before: Instant,
    job: Job,
}

impl ListenerPool {
    pub(super) fn new(runtime: RuntimeHandle, config: ListenerPoolConfig) -> Self {
        Self {
            shared: Arc::new(Shared {
                runtime,
                config,
                state: Mutex::new(State::new()),
                work: Condvar::new(),
                queued: AtomicUsize::new(0),
                closed: AtomicBool::new(false),
                running: AtomicUsize::new(0),
                idle: Notify::new(),
                call_nanos: AtomicU64::new(duration_nanos(SHORT_CALL)),
            }),
        }
    }

    /// Queues `job`, which a thread runs unless it is still queued at `run_before`.
    ///
    /// Leaves the call to a lingering thread or to a thread already woken for short calls, wakes a
    /// waiting one, or starts one while the pool is below its thread limit.
    pub(super) fn submit(&self, queued_at: Instant, run_before: Instant, job: Job) -> Result<(), (Job, Rejection)> {
        let shared = &self.shared;
        let mut state = shared.state.lock();
        if state.closed {
            return Err((job, Rejection::Closed));
        }
        if state.queue.len() >= shared.config.max_queue {
            return Err((job, Rejection::QueueFull));
        }
        state.queue.push_back(QueuedJob {
            queued_at,
            run_before,
            job,
        });
        shared.queued.store(state.queue.len(), Ordering::Release);
        if state.call_needs_thread(shared.short_calls()) {
            shared.add_thread(state);
        }
        Ok(())
    }

    /// Stops admitting calls, fails the queued ones and lets idle threads exit. Running calls
    /// finish on their threads.
    pub(super) fn close(&self) {
        let shared = &*self.shared;
        let mut state = shared.state.lock();
        state.closed = true;
        shared.closed.store(true, Ordering::SeqCst);
        let stranded = std::mem::take(&mut state.queue);
        shared.work.notify_all();
        drop(state);
        for queued in stranded {
            (queued.job)(Dispatch::Closed, Finish(None));
        }
    }

    /// Closes the pool and waits until no call is running or `deadline` passes. Returns whether
    /// every call finished.
    pub(super) async fn close_until(&self, deadline: Instant) -> bool {
        self.close();
        let shared = &*self.shared;
        loop {
            // Enabled before the count is read, so a call that finishes in between is not missed.
            let notified = shared.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if shared.running.load(Ordering::SeqCst) == 0 {
                return true;
            }
            if tokio::time::timeout_at(deadline.into(), notified).await.is_err() {
                return shared.running.load(Ordering::SeqCst) == 0;
            }
        }
    }

    pub(super) fn running(&self) -> usize {
        self.shared.running.load(Ordering::Relaxed)
    }

    /// Returns the number of queued calls and how long the oldest has waited.
    pub(super) fn queued(&self) -> (usize, Duration) {
        let state = self.shared.state.lock();
        let oldest = state
            .queue
            .front()
            .map_or(Duration::ZERO, |queued| queued.queued_at.elapsed());
        (state.queue.len(), oldest)
    }

    #[cfg(test)]
    pub(super) fn threads(&self) -> usize {
        self.shared.state.lock().threads
    }
}

impl Shared {
    /// Wakes a waiting thread for the queue, or starts one while the pool is below its thread
    /// limit. Releases the state lock.
    fn add_thread(self: &Arc<Self>, mut state: MutexGuard<'_, State>) {
        if state.waiting > state.notified && self.work.notify_one() {
            state.notified += 1;
            return;
        }
        if state.threads >= self.config.max_threads {
            // Every thread is busy; the calls wait for the next free one.
            return;
        }
        state.threads += 1;
        drop(state);
        let worker = Arc::clone(self);
        let mut builder = std::thread::Builder::new().name(self.config.thread_name.clone());
        if let Some(stack_size) = self.config.stack_size {
            builder = builder.stack_size(stack_size);
        }
        let started = builder.spawn(move || worker.run());
        if let Err(error) = started {
            tracing::error!(%error, "consume listener thread could not start");
            let mut state = self.state.lock();
            state.threads -= 1;
            if state.threads == 0 {
                // No thread will take the queue; fail it rather than leave callers waiting.
                let stranded = std::mem::take(&mut state.queue);
                drop(state);
                for queued in stranded {
                    (queued.job)(Dispatch::Closed, Finish(None));
                }
            }
        }
    }

    /// Whether calls have recently been short, see [`SHORT_CALL`].
    fn short_calls(&self) -> bool {
        self.call_nanos.load(Ordering::Relaxed) < duration_nanos(SHORT_CALL)
    }

    fn run(self: Arc<Self>) {
        let _runtime = self.runtime.tokio_handle().enter();
        let mut state = self.state.lock();
        let mut lingered = false;
        loop {
            if let Some(queued) = state.queue.pop_front() {
                self.queued.store(state.queue.len(), Ordering::Release);
                if std::mem::take(&mut lingered) {
                    state.linger_misses = 0;
                }
                // Counted before the lock is released, so a closing owner that sees an empty
                // queue also sees this call.
                self.running.fetch_add(1, Ordering::SeqCst);
                state.executing += 1;
                if state.hands_on_queue(self.short_calls()) {
                    self.add_thread(state);
                } else {
                    drop(state);
                }
                self.execute(queued);
                state = self.state.lock();
                state.executing -= 1;
                continue;
            }
            if state.closed {
                break;
            }
            if !lingered && state.should_linger() {
                state.lingering = true;
                drop(state);
                self.linger();
                state = self.state.lock();
                state.lingering = false;
                lingered = true;
                continue;
            }
            state.linger_misses = state.linger_misses.wrapping_add(1);
            state.waiting += 1;
            let timed_out = self.work.wait_for(&mut state, self.config.keep_alive).timed_out();
            state.waiting -= 1;
            lingered = false;
            if !timed_out {
                state.notified = state.notified.saturating_sub(1);
            } else if state.queue.is_empty() {
                break;
            }
        }
        state.threads -= 1;
    }

    /// Spins until a call is queued, the pool closes or [`LINGER`] passes.
    fn linger(&self) {
        let deadline = Instant::now() + LINGER;
        loop {
            for _ in 0..32 {
                if self.queued.load(Ordering::Acquire) > 0 || self.closed.load(Ordering::Relaxed) {
                    return;
                }
                std::hint::spin_loop();
            }
            if Instant::now() >= deadline {
                return;
            }
        }
    }

    /// Runs one dequeued call, or fails it when it waited past its queue deadline.
    fn execute(&self, queued: QueuedJob) {
        let started = Instant::now();
        let ran = started <= queued.run_before;
        (queued.job)(
            if ran { Dispatch::Run } else { Dispatch::QueueExpired },
            Finish(Some(self)),
        );
        let elapsed = started.elapsed();
        if ran {
            // Concurrent updates may lose a sample; the average only steers the wake policy.
            let average = self.call_nanos.load(Ordering::Relaxed);
            self.call_nanos
                .store(average - average / 8 + duration_nanos(elapsed) / 8, Ordering::Relaxed);
        }
        if ran && elapsed > self.config.warn_after {
            tracing::warn!(
                elapsed_ms = elapsed.as_millis(),
                queue_wait_ms = started.saturating_duration_since(queued.queued_at).as_millis(),
                "consume listener exceeded warn_after"
            );
        }
    }
}

fn duration_nanos(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

impl fmt::Debug for ListenerPool {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("ListenerPool")
            .field("thread_name", &self.shared.config.thread_name)
            .field("max_threads", &self.shared.config.max_threads)
            .field("running", &self.running())
            .finish_non_exhaustive()
    }
}

/// A call boxed for the pool together with the channel its result comes back on.
pub(super) struct ListenerCall<R> {
    pub(super) job: Job,
    pub(super) result: tokio::sync::oneshot::Receiver<RuntimeResult<R>>,
}

impl<R: Send + 'static> ListenerCall<R> {
    pub(super) fn new<F>(operation: F) -> Self
    where
        F: FnOnce() -> R + Send + 'static,
    {
        let (sender, result) = tokio::sync::oneshot::channel();
        let job: Job = Box::new(move |dispatch, finish| {
            if sender.is_closed() {
                // The caller gave up while the call was queued, so it must not take effect.
                return;
            }
            // The operation and its captures are gone before the result is sent, whichever way the
            // call ends, and a panic in either stays inside this call.
            let outcome = std::panic::catch_unwind(AssertUnwindSafe(move || match dispatch {
                Dispatch::Run => Ok(operation()),
                Dispatch::QueueExpired => {
                    drop(operation);
                    Err(RuntimeError::timed_out(RuntimeOperation::BlockingQueueAdmission))
                }
                Dispatch::Closed => {
                    drop(operation);
                    Err(RuntimeError::closed(RuntimeOperation::BlockingQueueAdmission))
                }
            }))
            .unwrap_or_else(|payload| {
                Err(RuntimeError::task_panicked(
                    RuntimeOperation::RunBlockingTask,
                    &*payload,
                ))
            });
            drop(finish);
            // The caller may have stopped waiting; the call has run either way.
            let _ = sender.send(outcome);
        });
        Self { job, result }
    }
}

#[cfg(test)]
mod tests;
