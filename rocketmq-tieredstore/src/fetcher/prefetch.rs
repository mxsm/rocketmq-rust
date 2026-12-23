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

use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::Mutex;
use rocketmq_observability::metrics::tiered_store::TieredStoreMetrics;
use rocketmq_store_api::{StoreError, StoreOperation};
use tokio::sync::Semaphore;

use crate::runtime::TaskOperationOwner;
use crate::TieredStoreConfig;

type Queue = (Arc<str>, i32);
type Stream = (Queue, Arc<str>);

pub(crate) struct RemoteReads {
    permits: Arc<Semaphore>,
    limit: usize,
    timeout: Duration,
    owner: OnceLock<TaskOperationOwner>,
    next: Mutex<HashMap<Stream, i64>>,
    in_flight: Arc<Mutex<HashSet<Queue>>>,
}

// Removing the reservation on drop covers cancellation as well as completion.
struct Reservation(Queue, Arc<Mutex<HashSet<Queue>>>);
impl Drop for Reservation {
    fn drop(&mut self) {
        self.1.lock().remove(&self.0);
    }
}

impl RemoteReads {
    pub(super) fn new(config: &TieredStoreConfig) -> Self {
        Self {
            permits: Arc::new(Semaphore::new(
                config.remote_read_concurrency.min(Semaphore::MAX_PERMITS),
            )),
            limit: config.remote_read_concurrency,
            timeout: config.remote_read_timeout,
            owner: OnceLock::new(),
            next: Mutex::default(),
            in_flight: Arc::default(),
        }
    }

    pub(crate) fn bind(&self, owner: TaskOperationOwner) -> Result<(), StoreError> {
        if self.limit == 0 || self.limit > Semaphore::MAX_PERMITS || self.timeout.is_zero() {
            return Err(crate::error::request_invalid(StoreOperation::Start));
        }
        self.owner.get_or_init(|| owner);
        Ok(())
    }

    /// A single deadline covers admission and I/O. Cache hits need no permit.
    pub(super) async fn read<T>(&self, work: impl Future<Output = Result<T, StoreError>>) -> Result<T, StoreError> {
        tokio::time::timeout(self.timeout, async {
            let _permit = self
                .permits
                .acquire()
                .await
                .map_err(|_| crate::error::unavailable(StoreOperation::Read))?;
            work.await
        })
        .await
        .map_err(|_| crate::error::contract_error(&rocketmq_error::STORAGE_OPERATION_TIMED_OUT, StoreOperation::Read))?
    }

    pub(super) fn sequential(&self, group: &str, topic: &Arc<str>, id: i32, start: i64, end: i64) -> bool {
        if end <= start || group.is_empty() || self.owner.get().is_none() {
            return false;
        }
        let mut next = self.next.lock();
        // History is only a prediction. Cap it even for clients continually
        // changing group names. A reset merely requires two consecutive pulls.
        if next.len() >= 65536 {
            next.clear();
        }
        next.insert(((topic.clone(), id), Arc::from(group)), end) == Some(start)
    }

    pub(super) fn forget(&self, topic: &str, id: i32) {
        self.next
            .lock()
            .retain(|((name, q), _), _| name.as_ref() != topic || *q != id);
    }

    pub(super) fn clear(&self) {
        self.next.lock().clear();
    }

    /// Speculative work is shed at saturation instead of queuing extra tasks.
    pub(super) fn schedule(
        &self,
        queue: Queue,
        metrics: Arc<TieredStoreMetrics>,
        work: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) {
        let Some(owner) = self.owner.get() else {
            return;
        };
        let Ok(permit) = self.permits.clone().try_acquire_owned() else {
            return;
        };
        if !self.in_flight.lock().insert(queue.clone()) {
            return;
        }
        let reservation = Reservation(queue, self.in_flight.clone());
        let timeout = self.timeout;
        let recorder = metrics.clone();
        let task = async move {
            let (_permit, _reservation) = (permit, reservation);
            let start = std::time::Instant::now();
            let ok = matches!(tokio::time::timeout(timeout, work).await, Ok(Ok(())));
            recorder.record_api_latency("prefetch", ok, start.elapsed().as_millis() as u64);
        };
        if owner
            .task_group()
            .spawn_operation(owner.operation(), "tiered-prefetch", task)
            .is_err()
        {
            metrics.record_api_latency("prefetch", false, 0);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn permit_wait_times_out_without_polling_provider() {
        let remote = RemoteReads::new(&TieredStoreConfig {
            remote_read_concurrency: 1,
            ..Default::default()
        });
        let permit = remote.permits.acquire().await.unwrap();
        let start = tokio::time::Instant::now();
        let result: Result<(), StoreError> = remote.read(async { panic!("work started without a permit") }).await;
        assert_eq!(
            result.unwrap_err().descriptor(),
            &rocketmq_error::STORAGE_OPERATION_TIMED_OUT
        );
        assert_eq!(start.elapsed(), Duration::from_secs(5));
        drop(permit);
        assert_eq!(remote.read(async { Ok(42) }).await.unwrap(), 42);
    }
}
