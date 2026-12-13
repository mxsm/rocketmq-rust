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

use std::future::Future;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;
use tokio::sync::Semaphore;
use tokio::sync::TryAcquireError;

/// Bounded owner for every user callback invoked by one client API instance.
///
/// A callback runs on the task that calls [`execute`](Self::execute) once it holds one of the
/// executor's permits. Closing the executor rejects callbacks that have not started; shutdown
/// waits for the running ones.
#[derive(Clone)]
pub(super) struct ClientCallbackExecutor {
    inner: Arc<ExecutorInner>,
}

struct ExecutorInner {
    permits: Semaphore,
    // Set by `close` before it closes `permits`, and read after a callback is counted in
    // `active` (both sequentially consistent): a callback that a shutdown waiter does not see
    // sees the executor closed and backs out.
    closed: AtomicBool,
    // Callbacks admitted and not finished.
    active: AtomicUsize,
    // Notified when `active` drops to zero after the executor closed.
    idle: Notify,
}

impl ClientCallbackExecutor {
    pub(super) fn new(limit: usize) -> Self {
        Self {
            inner: Arc::new(ExecutorInner {
                permits: Semaphore::new(limit.max(1)),
                closed: AtomicBool::new(false),
                active: AtomicUsize::new(0),
                idle: Notify::new(),
            }),
        }
    }

    pub(super) async fn execute<F, T>(&self, callback: F) -> Option<T>
    where
        F: Future<Output = T>,
    {
        let inner = &*self.inner;
        if inner.closed.load(Ordering::Acquire) {
            return None;
        }
        let permit = match inner.permits.try_acquire() {
            Ok(permit) => permit,
            Err(TryAcquireError::Closed) => return None,
            // Closing the executor closes the semaphore, which ends this wait.
            Err(TryAcquireError::NoPermits) => inner.permits.acquire().await.ok()?,
        };
        let active = ActiveCallback::enter(inner)?;
        let output = callback.await;
        drop(active);
        drop(permit);
        Some(output)
    }

    pub(super) fn close(&self) {
        self.inner.closed.store(true, Ordering::SeqCst);
        self.inner.permits.close();
    }

    pub(super) async fn shutdown(&self, timeout: Duration) -> bool {
        self.close();
        tokio::time::timeout(timeout, self.wait_idle()).await.is_ok()
    }

    async fn wait_idle(&self) {
        loop {
            // Enabled before the count is read, so a callback that finishes in between is not
            // missed.
            let notified = self.inner.idle.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.inner.active.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// One running callback's place in [`ExecutorInner::active`], left when dropped, also on a panic.
struct ActiveCallback<'a> {
    inner: &'a ExecutorInner,
}

impl<'a> ActiveCallback<'a> {
    fn enter(inner: &'a ExecutorInner) -> Option<Self> {
        inner.active.fetch_add(1, Ordering::SeqCst);
        let active = Self { inner };
        if inner.closed.load(Ordering::SeqCst) {
            return None;
        }
        Some(active)
    }
}

impl Drop for ActiveCallback<'_> {
    fn drop(&mut self) {
        if self.inner.active.fetch_sub(1, Ordering::SeqCst) == 1 && self.inner.closed.load(Ordering::SeqCst) {
            self.inner.idle.notify_waiters();
        }
    }
}

/// Benchmark access to the callback executor that async send completions run on.
///
/// Only the client benchmarks and tests use this; it adds no behaviour of its own.
#[cfg(any(test, feature = "test-support"))]
#[doc(hidden)]
#[derive(Clone)]
pub struct CallbackExecutorBenchProbe {
    executor: ClientCallbackExecutor,
}

#[cfg(any(test, feature = "test-support"))]
impl CallbackExecutorBenchProbe {
    /// Creates an executor that runs at most `limit` callbacks at once, like
    /// `ClientConfig::client_callback_executor_threads`.
    pub fn new(limit: usize) -> Self {
        Self {
            executor: ClientCallbackExecutor::new(limit),
        }
    }

    /// Runs `callback` through the executor; `None` means the executor was shut down.
    pub async fn execute<F, T>(&self, callback: F) -> Option<T>
    where
        F: Future<Output = T>,
    {
        self.executor.execute(callback).await
    }

    /// Stops admitting callbacks and waits up to `timeout` for the running ones.
    pub async fn shutdown(&self, timeout: Duration) -> bool {
        self.executor.shutdown(timeout).await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;
    use std::time::Duration;

    use futures::future::join_all;
    use tokio::sync::Semaphore;

    use super::ClientCallbackExecutor;

    #[tokio::test]
    async fn configured_limit_bounds_concurrent_callbacks() {
        let executor = ClientCallbackExecutor::new(2);
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let callbacks = (0..6).map(|_| {
            let executor = executor.clone();
            let active = active.clone();
            let peak = peak.clone();
            let started = started.clone();
            let release = release.clone();
            async move {
                executor
                    .execute(async move {
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        started.add_permits(1);
                        let permit = release.acquire().await.expect("release semaphore");
                        permit.forget();
                        active.fetch_sub(1, Ordering::SeqCst);
                    })
                    .await
            }
        });
        let joined = tokio::spawn(join_all(callbacks));

        let first_two = started.acquire_many(2).await.expect("two callbacks started");
        first_two.forget();
        assert_eq!(peak.load(Ordering::SeqCst), 2);
        release.add_permits(6);

        let results = joined.await.expect("callback join");
        assert!(results.into_iter().all(|result| result.is_some()));
        assert_eq!(peak.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn shutdown_rejects_new_callbacks_and_waits_for_active_work() {
        let executor = ClientCallbackExecutor::new(1);
        let started = Arc::new(Semaphore::new(0));
        let release = Arc::new(Semaphore::new(0));
        let callback = {
            let executor = executor.clone();
            let started = started.clone();
            let release = release.clone();
            tokio::spawn(async move {
                executor
                    .execute(async move {
                        started.add_permits(1);
                        let permit = release.acquire().await.expect("release callback");
                        permit.forget();
                    })
                    .await
            })
        };
        let started_callback = started.acquire().await.expect("callback started");
        started_callback.forget();

        executor.close();
        assert!(executor.execute(async {}).await.is_none());
        release.add_permits(1);
        assert!(callback.await.expect("callback task").is_some());
        assert!(executor.shutdown(Duration::from_secs(1)).await);
    }
}
