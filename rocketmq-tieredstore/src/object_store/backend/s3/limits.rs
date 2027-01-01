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

//! Bound concurrent requests and their payloads independently of the network transport.
//! A throttled request halves concurrency. A full window of successes adds one slot.

use std::future::Future;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::sync::Notify;

use super::{Call, CloudStoreError, Kind, ObjectStorageMetrics};

pub(super) struct Limits {
    pub(super) metrics: ObjectStorageMetrics,
    maximum: usize,
    max_bytes: usize,
    window: Mutex<Window>,
    changed: Notify,
}

struct Window {
    slots: usize,
    successes: usize,
    active: usize,
    bytes: usize,
}

struct Permit<'a> {
    limits: &'a Limits,
    bytes: usize,
}

impl Drop for Permit<'_> {
    fn drop(&mut self) {
        let mut window = self.limits.window.lock();
        window.active -= 1;
        window.bytes -= self.bytes;
        drop(window);
        self.limits.changed.notify_waiters();
    }
}

impl Limits {
    pub(super) fn byte_limit(&self) -> usize {
        self.max_bytes
    }

    pub(super) fn new(maximum: usize, max_bytes: usize) -> Self {
        Self {
            metrics: ObjectStorageMetrics::default(),
            maximum,
            max_bytes,
            window: Mutex::new(Window {
                slots: maximum,
                successes: 0,
                active: 0,
                bytes: 0,
            }),
            changed: Notify::new(),
        }
    }

    async fn acquire(&self, call: Call<'_>, bytes: usize) -> Result<Permit<'_>, CloudStoreError> {
        if bytes > self.max_bytes {
            return Err(call.error(Kind::QuotaExceeded));
        }
        loop {
            let notified = self.changed.notified();
            {
                let mut window = self.window.lock();
                if window.active < window.slots && bytes <= self.max_bytes - window.bytes {
                    window.active += 1;
                    window.bytes += bytes;
                    return Ok(Permit { limits: self, bytes });
                }
            }
            notified.await;
        }
    }

    /// Guard a single request. The owner bounds the whole operation with Call::run.
    pub(super) async fn once<T>(
        &self,
        call: Call<'_>,
        bytes: usize,
        request: impl Future<Output = Result<T, CloudStoreError>>,
    ) -> Result<T, CloudStoreError> {
        let _permit = self.acquire(call, bytes).await?;
        call.check_budget()?;
        let mut attempt = self.metrics.begin(call.operation, bytes);
        let result = request.await;
        attempt.finish(result.as_ref().err().map(|error| error.kind));
        let mut window = self.window.lock();
        if matches!(&result, Err(e) if e.kind == Kind::Throttled) {
            window.slots = (window.slots / 2).max(1);
            window.successes = 0;
        } else if result.is_ok() && window.slots < self.maximum {
            window.successes += 1;
            if window.successes >= window.slots {
                window.slots += 1;
                window.successes = 0;
            }
        }
        result
    }

    /// Only safe-to-repeat operations may use this path. Never replay a pointer CAS or
    /// an interrupted writer call on the strength of a transport error.
    pub(super) async fn retry<T, F: Future<Output = Result<T, CloudStoreError>>>(
        &self,
        call: Call<'_>,
        bytes: usize,
        mut attempt: impl FnMut() -> F,
    ) -> Result<T, CloudStoreError> {
        for retry in 0..3 {
            let error = match self.once(call, bytes, attempt()).await {
                Err(error)
                    if matches!(
                        error.kind,
                        Kind::Throttled | Kind::Network | Kind::ServiceUnavailable | Kind::Timeout
                    ) =>
                {
                    error
                }
                result => return result,
            };
            let cap = 125u64 << retry;
            let delay = error
                .retry_after
                .unwrap_or_else(|| Duration::from_millis(rand::random_range(0..=cap)));
            tokio::time::sleep(delay).await;
            call.check_budget()?;
            self.metrics.retry();
        }
        self.once(call, bytes, attempt()).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::backend::{contract::request, Operation};

    #[tokio::test(start_paused = true)]
    async fn throttling_reduces_parallelism_and_cancelled_requests_release_bytes() {
        let limits = Limits::new(4, 10);
        let ctx = request();
        let call = Call::new(&ctx, "test", Operation::GetRange, "key");
        let mut attempts = 0;
        let result = call
            .run(limits.retry(call, 10, || {
                attempts += 1;
                std::future::ready(Err::<(), _>(call.error(Kind::Throttled)))
            }))
            .await;
        assert_eq!(result.unwrap_err().kind, Kind::Throttled);
        assert_eq!(attempts, 4);
        let metrics = limits.metrics.snapshot();
        assert_eq!((metrics.retries, metrics.throttled), (3, 4));
        assert_eq!(limits.window.lock().slots, 1);
        assert_eq!(
            limits
                .once(call, 11, std::future::ready(Ok(())))
                .await
                .unwrap_err()
                .kind,
            Kind::QuotaExceeded
        );
        assert_eq!(limits.window.lock().bytes, 0);
        {
            let busy = call.run(limits.once::<()>(call, 8, std::future::pending()));
            tokio::pin!(busy);
            assert!(futures::poll!(&mut busy).is_pending());
            assert_eq!(limits.window.lock().bytes, 8);
            let waiting = call.run(limits.once(call, 1, std::future::ready(Ok(()))));
            tokio::pin!(waiting);
            assert!(futures::poll!(&mut waiting).is_pending());
            assert_eq!(limits.window.lock().active, 1);
            ctx.cancellation.cancel();
            assert_eq!(busy.await.unwrap_err().kind, Kind::Cancelled);
            assert_eq!(waiting.await.unwrap_err().kind, Kind::Cancelled);
        }
        assert_eq!(limits.window.lock().bytes, 0);
        assert_eq!(limits.window.lock().active, 0);
        let sample = limits.metrics.snapshot();
        assert_eq!(sample.inflight_bytes, 0);
        assert_eq!(sample.requests[Operation::GetRange as usize].failures, 5);
    }
}
