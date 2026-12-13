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

//! Benchmark fixtures for the Push concurrent consume path.

use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::message::StoredMessage;
use rocketmq_observability::metrics::client::ClientMetrics;
use rocketmq_observability::TelemetryHandle;
use rocketmq_runtime::ChildServiceContext;
use tokio::sync::Notify;

use crate::base::client_config::ClientConfig;
use crate::consumer::consumer_impl::consume_message_concurrently_service::attach_consume_start_time;
use crate::consumer::consumer_impl::consume_message_concurrently_service::ConsumeMessageConcurrentlyService;
use crate::consumer::consumer_impl::consume_message_service::ConsumeMessageServiceTrait;
use crate::consumer::consumer_impl::default_mq_push_consumer_impl::DefaultMQPushConsumerImpl;
use crate::consumer::consumer_impl::process_queue::ProcessQueue;
use crate::consumer::default_mq_push_consumer::ConsumerConfig;
use crate::consumer::listener::consume_concurrently_context::ConsumeConcurrentlyContext;
use crate::consumer::listener::consume_concurrently_status::ConsumeConcurrentlyStatus;
use crate::consumer::listener::message_listener_concurrently::ArcMessageListenerConcurrently;
use crate::runtime::ClientRuntime;
use crate::runtime::ClientRuntimeConfig;

const BENCH_TOPIC: &str = "BenchmarkTopic";
const BENCH_GROUP: &str = "BenchmarkConsumerGroup";

/// Builds `count` messages shaped like pulled ones: queue offsets from `first_offset`, a body and
/// the properties a Broker returns with every message.
#[doc(hidden)]
pub fn pulled_messages(first_offset: i64, count: usize, body_size: usize) -> Vec<Arc<StoredMessage>> {
    let body = bytes::Bytes::from(vec![b'x'; body_size]);
    (0..count)
        .map(|index| {
            let offset = first_offset + index as i64;
            let mut msg = StoredMessage {
                topic: CheetahString::from_static_str(BENCH_TOPIC),
                body: Some(body.clone()),
                ..Default::default()
            };
            msg.meta.queue_offset = offset;
            let unique = format!("7F0000010001{offset:020X}");
            for (key, value) in [
                ("UNIQ_KEY", unique.as_str()),
                ("TAGS", "TagA"),
                ("MIN_OFFSET", "0"),
                ("MAX_OFFSET", "100000000"),
            ] {
                msg.properties
                    .set(key, value)
                    .expect("benchmark property names and values are valid");
            }
            Arc::new(msg)
        })
        .collect()
}

/// A started concurrent consume service with a no-op listener and no Broker.
///
/// Requests go through the real scheduler, permit, listener lane and result handling. Without a
/// started client instance the offset store and consume statistics steps are skipped.
#[doc(hidden)]
pub struct PushConsumePathFixture {
    _consumer: Arc<DefaultMQPushConsumerImpl>,
    service: Arc<ConsumeMessageConcurrentlyService>,
    consumed: Arc<AtomicUsize>,
    listener_done: Arc<Notify>,
    message_queue: MessageQueue,
    next_offset: i64,
}

impl PushConsumePathFixture {
    /// Starts the service under `service_context` with Java's defaults: 20 consume threads and
    /// listener batches of at most `batch_max_size` messages.
    ///
    /// # Panics
    ///
    /// Panics if the client runtime cannot be created from the default configuration.
    pub fn start(service_context: ChildServiceContext, batch_max_size: u32) -> Self {
        let client_runtime = ClientRuntime::try_new(
            service_context.component("client-runtime"),
            ClientRuntimeConfig::default(),
            TelemetryHandle::noop(),
        )
        .expect("the default client runtime configuration is valid");
        let consumer_config = ConsumerConfig {
            consume_message_batch_max_size: batch_max_size,
            ..ConsumerConfig::default()
        };
        let consumer = Arc::new(DefaultMQPushConsumerImpl::new(
            client_runtime,
            ClientConfig::default(),
            consumer_config.clone(),
            None,
        ));
        consumer.initialize_self_reference();

        let consumed = Arc::new(AtomicUsize::new(0));
        let listener_done = Arc::new(Notify::new());
        let listener: ArcMessageListenerConcurrently = {
            let consumed = Arc::clone(&consumed);
            let listener_done = Arc::clone(&listener_done);
            Arc::new(move |msgs: &[&StoredMessage], _context: &ConsumeConcurrentlyContext| {
                consumed.fetch_add(msgs.len(), Ordering::AcqRel);
                listener_done.notify_one();
                Ok(ConsumeConcurrentlyStatus::ConsumeSuccess)
            })
        };
        let service = Arc::new(ConsumeMessageConcurrentlyService::new(
            service_context.component("consume-service"),
            TelemetryHandle::noop(),
            ClientMetrics::noop(),
            Arc::new(ClientConfig::default()),
            Arc::new(consumer_config),
            CheetahString::from_static_str(BENCH_GROUP),
            listener,
            Some(Arc::downgrade(&consumer)),
        ));
        service.start(Arc::clone(&service));
        Self {
            _consumer: consumer,
            service,
            consumed,
            listener_done,
            message_queue: MessageQueue::from_parts(BENCH_TOPIC, "broker-a", 0),
            next_offset: 0,
        }
    }

    /// Builds the next `count` messages and puts them into a new process queue, as a pull would.
    pub async fn pull(&mut self, count: usize, body_size: usize) -> PulledBatch {
        let messages = pulled_messages(self.next_offset, count, body_size);
        self.next_offset += count as i64;
        let process_queue = Arc::new(ProcessQueue::new());
        let dispatch_to_consume = process_queue.put_message(&messages).await;
        PulledBatch {
            messages,
            process_queue,
            dispatch_to_consume,
        }
    }

    /// Submits `batch` for consumption and waits until the listener saw every message and the
    /// result handling removed them all from the process queue.
    pub async fn consume(&self, batch: PulledBatch) {
        let expected = self.consumed.load(Ordering::Acquire) + batch.messages.len();
        let process_queue = Arc::clone(&batch.process_queue);
        self.service
            .submit_consume_request(
                Arc::clone(&self.service),
                batch.messages,
                batch.process_queue,
                self.message_queue.clone(),
                batch.dispatch_to_consume,
            )
            .await;
        loop {
            let notified = self.listener_done.notified();
            if self.consumed.load(Ordering::Acquire) >= expected {
                break;
            }
            notified.await;
        }
        while process_queue.msg_count() > 0 {
            tokio::task::yield_now().await;
        }
    }

    /// Number of messages the listener has received.
    pub fn consumed(&self) -> usize {
        self.consumed.load(Ordering::Acquire)
    }

    /// Stops the consume service and waits up to one second for running requests.
    pub async fn shutdown(&self) {
        self.service.shutdown(1_000).await;
    }
}

/// Messages put into their own process queue, ready for [`PushConsumePathFixture::consume`].
#[doc(hidden)]
pub struct PulledBatch {
    messages: Vec<Arc<StoredMessage>>,
    process_queue: Arc<ProcessQueue>,
    dispatch_to_consume: bool,
}

impl PulledBatch {
    /// Marks the messages consuming in the process queue and attaches the consume start time, the
    /// step a consume request runs before calling the listener.
    ///
    /// The process queue still holds the messages, so each one is copied on write as in a real
    /// request.
    pub async fn mark_and_attach(&mut self, start_timestamp: u64) {
        self.process_queue
            .mark_messages_consuming(&self.messages, start_timestamp)
            .await;
        attach_consume_start_time(&mut self.messages, start_timestamp);
    }

    /// Messages of this batch.
    pub fn messages(&self) -> &[Arc<StoredMessage>] {
        &self.messages
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[tokio::test]
    async fn every_batch_size_consumes_and_drains_the_process_queue() {
        for batch_max_size in [1, 32] {
            let mut fixture = PushConsumePathFixture::start(
                crate::runtime::test_service_context("push-consume-path-fixture"),
                batch_max_size,
            );
            for _ in 0..4 {
                let batch = fixture.pull(64, 1024).await;
                tokio::time::timeout(Duration::from_secs(10), fixture.consume(batch))
                    .await
                    .expect("the batch is consumed");
            }
            assert_eq!(fixture.consumed(), 256);
            fixture.shutdown().await;
        }
    }

    #[tokio::test]
    async fn mark_and_attach_copies_shared_messages() {
        let mut fixture =
            PushConsumePathFixture::start(crate::runtime::test_service_context("push-consume-mark-fixture"), 1);
        let mut batch = fixture.pull(4, 16).await;
        let before: Vec<_> = batch.messages().iter().map(Arc::as_ptr).collect();
        batch.mark_and_attach(1_700_000_000_000).await;
        for (message, original) in batch.messages().iter().zip(before) {
            assert_ne!(
                Arc::as_ptr(message),
                original,
                "a queued message is copied before writing"
            );
            assert_eq!(
                message
                    .properties
                    .get(rocketmq_model::message::SystemKey::ConsumeStartTimestamp),
                Some("1700000000000")
            );
        }
        fixture.shutdown().await;
    }
}
