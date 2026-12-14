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

//! Benchmark fixture for the async send admission path.

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

use rocketmq_runtime::ChildServiceContext;
use rocketmq_transport::api::RequestDeadline;
use tokio::sync::Notify;

use super::DefaultMQProducerImpl;
use super::ProducerState;
use crate::base::client_config::ClientConfig;
use crate::implementation::mq_client_api_impl::CallbackExecutorBenchProbe;
use crate::producer::default_mq_producer::ProducerConfig;

/// A running producer without a NameServer or Broker, for measuring async send admission.
///
/// [`Self::submit_noop`] goes through the same backpressure semaphores and task spawn as
/// `send` with a callback. The send future itself does no I/O: it completes through a callback
/// executor sized like the client's, then counts the completion.
#[doc(hidden)]
pub struct AsyncSendPathFixture {
    producer: Arc<DefaultMQProducerImpl>,
    callbacks: CallbackExecutorBenchProbe,
    completed: Arc<AtomicUsize>,
    completion: Arc<Notify>,
}

impl AsyncSendPathFixture {
    /// Creates the fixture under `service_context`, which must outlive it.
    pub fn new(service_context: ChildServiceContext) -> Self {
        let client_config = ClientConfig::default();
        let callbacks = CallbackExecutorBenchProbe::new(client_config.client_callback_executor_threads);
        let producer = Arc::new(DefaultMQProducerImpl::new_internal(
            service_context,
            client_config,
            ProducerConfig::default(),
            None,
        ));
        producer.store_state(ProducerState::Running, Ordering::SeqCst);
        Self {
            producer,
            callbacks,
            completed: Arc::new(AtomicUsize::new(0)),
            completion: Arc::new(Notify::new()),
        }
    }

    /// Admits and spawns one async send of `message_len` bytes whose send step is a no-op.
    ///
    /// # Errors
    ///
    /// Returns the admission error that `send` with a callback would report, for example after
    /// [`Self::shutdown`].
    pub async fn submit_noop(&self, message_len: usize) -> crate::ClientResult<()> {
        let callbacks = self.callbacks.clone();
        let completed = Arc::clone(&self.completed);
        let completion = Arc::clone(&self.completion);
        let send = async move {
            callbacks
                .execute(async {
                    completed.fetch_add(1, Ordering::AcqRel);
                    completion.notify_one();
                })
                .await;
        };
        self.producer
            .execute_async_message_send(send, None, RequestDeadline::after(Duration::from_secs(30)), message_len)
            .await
    }

    /// Number of sends whose completion callback has run.
    pub fn completed(&self) -> usize {
        self.completed.load(Ordering::Acquire)
    }

    /// Waits until at least `count` completions have run since the fixture was created.
    pub async fn wait_completed(&self, count: usize) {
        loop {
            let notified = self.completion.notified();
            if self.completed() >= count {
                return;
            }
            notified.await;
        }
    }

    /// Stops admitting sends and waits for the spawned ones, like a producer shutdown.
    pub async fn shutdown(&self) {
        if self.producer.begin_task_shutdown(ProducerState::Running).is_ok() {
            self.producer.shutdown_producer_tasks().await;
            self.producer.finish_shutdown();
        }
        self.callbacks.shutdown(Duration::from_secs(5)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn noop_sends_complete_and_shutdown_rejects_new_sends() {
        let fixture = AsyncSendPathFixture::new(crate::runtime::test_service_context("async-send-path-fixture"));
        for _ in 0..64 {
            fixture.submit_noop(1024).await.expect("running producer admits sends");
        }
        tokio::time::timeout(Duration::from_secs(5), fixture.wait_completed(64))
            .await
            .expect("every admitted send completes");

        fixture.shutdown().await;
        assert!(fixture.submit_noop(1024).await.is_err());
        assert_eq!(fixture.completed(), 64);
    }
}
