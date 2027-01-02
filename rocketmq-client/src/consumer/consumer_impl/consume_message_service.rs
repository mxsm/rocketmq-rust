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

use std::sync::Arc;

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::protocol::body::consume_message_directly_result::ConsumeMessageDirectlyResult;

use crate::consumer::consumer_impl::default_mq_push_consumer_impl::DefaultMQPushConsumerImpl;
use crate::consumer::consumer_impl::pop_process_queue::PopProcessQueue;
use crate::consumer::consumer_impl::process_queue::ProcessQueue;
use crate::consumer::listener::consume_concurrently_context::ConsumeConcurrentlyContext;
use crate::consumer::listener::consume_concurrently_status::ConsumeConcurrentlyStatus;
use rocketmq_protocol::protocol::body::cm_result::CMResult;

fn normalize_ack_index(status: ConsumeConcurrentlyStatus, ack_index: i32, message_count: usize) -> i32 {
    if message_count == 0 {
        return -1;
    }
    match status {
        ConsumeConcurrentlyStatus::ConsumeSuccess => ack_index.clamp(-1, message_count as i32 - 1),
        ConsumeConcurrentlyStatus::ReconsumeLater => -1,
    }
}

/// Split throughput at the same inclusive ACK index used for delivery and retry.
pub(super) fn record_concurrent_batch(
    consumer: Option<&DefaultMQPushConsumerImpl>,
    group: &str,
    context: &ConsumeConcurrentlyContext,
    status: ConsumeConcurrentlyStatus,
    message_count: usize,
) -> i32 {
    let ack_index = normalize_ack_index(status, context.ack_index, message_count);
    let Some(client) = consumer.and_then(DefaultMQPushConsumerImpl::get_mq_client_factory) else {
        return ack_index;
    };
    let mgr = client.consumer_stats_manager();
    let topic = context.message_queue.topic().as_str();
    let total = message_count as u64;
    match status {
        ConsumeConcurrentlyStatus::ConsumeSuccess => {
            let ok = (ack_index + 1).max(0) as u64;
            mgr.inc_consume_ok_tps(group, topic, ok);
            if total > ok {
                mgr.inc_consume_failed_tps(group, topic, total - ok);
            }
        }
        ConsumeConcurrentlyStatus::ReconsumeLater => {
            mgr.inc_consume_failed_tps(group, topic, total);
        }
    }
    ack_index
}

pub struct ConsumeMessageServiceGeneral<T, K> {
    consume_message_concurrently_service: Option<Arc<T>>,
    consume_message_orderly_service: Option<Arc<K>>,
}
impl<T, K> ConsumeMessageServiceGeneral<T, K> {
    pub fn new(
        consume_message_concurrently_service: Option<Arc<T>>,
        consume_message_orderly_service: Option<Arc<K>>,
    ) -> Self {
        Self {
            consume_message_concurrently_service,
            consume_message_orderly_service,
        }
    }
}

impl<T, K> ConsumeMessageServiceGeneral<T, K>
where
    T: ConsumeMessageServiceTrait,
    K: ConsumeMessageServiceTrait,
{
    pub fn start(&self) {
        if let Some(consume_message_concurrently_service) = &self.consume_message_concurrently_service {
            let this = consume_message_concurrently_service.clone();
            consume_message_concurrently_service.start(this);
        }

        if let Some(consume_message_orderly_service) = &self.consume_message_orderly_service {
            let this = consume_message_orderly_service.clone();
            consume_message_orderly_service.start(this);
        }
    }

    pub async fn shutdown(&self, await_terminate_millis: u64) {
        if let Some(consume_message_concurrently_service) = &self.consume_message_concurrently_service {
            consume_message_concurrently_service
                .shutdown(await_terminate_millis)
                .await;
        }

        if let Some(consume_message_orderly_service) = &self.consume_message_orderly_service {
            consume_message_orderly_service.shutdown(await_terminate_millis).await;
        }
    }

    pub fn update_core_pool_size(&self, core_pool_size: usize) {
        if let Some(consume_message_concurrently_service) = &self.consume_message_concurrently_service {
            consume_message_concurrently_service.update_core_pool_size(core_pool_size);
        }

        if let Some(consume_message_orderly_service) = &self.consume_message_orderly_service {
            consume_message_orderly_service.update_core_pool_size(core_pool_size);
        }
    }

    pub fn get_core_pool_size(&self) -> usize {
        if let Some(consume_message_concurrently_service) = &self.consume_message_concurrently_service {
            return consume_message_concurrently_service.get_core_pool_size();
        }

        if let Some(consume_message_orderly_service) = &self.consume_message_orderly_service {
            return consume_message_orderly_service.get_core_pool_size();
        }

        num_cpus::get()
    }

    pub async fn consume_message_directly(
        &self,
        msg: StoredMessage,
        broker_name: Option<CheetahString>,
    ) -> ConsumeMessageDirectlyResult {
        if let Some(consume_message_concurrently_service) = &self.consume_message_concurrently_service {
            consume_message_concurrently_service
                .consume_message_directly(msg, broker_name)
                .await
        } else if let Some(consume_message_orderly_service) = &self.consume_message_orderly_service {
            consume_message_orderly_service
                .consume_message_directly(msg, broker_name)
                .await
        } else {
            ConsumeMessageDirectlyResult::new(
                false,
                true,
                CMResult::CRThrowException,
                CheetahString::from_static_str("ConsumeMessageServiceGeneral has no direct-consume service"),
                0,
            )
        }
    }

    pub async fn submit_consume_request(
        &self,
        msgs: Vec<Arc<StoredMessage>>,
        process_queue: Arc<ProcessQueue>,
        message_queue: MessageQueue,
        dispatch_to_consume: bool,
    ) {
        if let Some(consume_message_concurrently_service) = &self.consume_message_concurrently_service {
            let this = consume_message_concurrently_service.clone();
            consume_message_concurrently_service
                .submit_consume_request(this, msgs, process_queue, message_queue, dispatch_to_consume)
                .await;
        } else if let Some(consume_message_orderly_service) = &self.consume_message_orderly_service {
            let this = consume_message_orderly_service.clone();
            consume_message_orderly_service
                .submit_consume_request(this, msgs, process_queue, message_queue, dispatch_to_consume)
                .await;
        }
    }

    pub fn get_consume_message_concurrently_service(&self) -> Option<Arc<T>> {
        self.consume_message_concurrently_service.as_ref().cloned()
    }
}

pub struct ConsumeMessagePopServiceGeneral<T, K> {
    consume_message_pop_concurrently_service: Option<Arc<T>>,
    consume_message_pop_orderly_service: Option<Arc<K>>,
}

impl<T, K> ConsumeMessagePopServiceGeneral<T, K> {
    pub fn new(
        consume_message_pop_concurrently_service: Option<Arc<T>>,
        consume_message_pop_orderly_service: Option<Arc<K>>,
    ) -> Self {
        Self {
            consume_message_pop_concurrently_service,
            consume_message_pop_orderly_service,
        }
    }
}

impl<T, K> ConsumeMessagePopServiceGeneral<T, K>
where
    T: ConsumeMessageServiceTrait,
    K: ConsumeMessageServiceTrait,
{
    pub fn start(&self) {
        if let Some(consume_message_pop_concurrently_service) = &self.consume_message_pop_concurrently_service {
            let this = consume_message_pop_concurrently_service.clone();
            consume_message_pop_concurrently_service.start(this);
        }

        if let Some(consume_message_pop_orderly_service) = &self.consume_message_pop_orderly_service {
            let this = consume_message_pop_orderly_service.clone();
            consume_message_pop_orderly_service.start(this);
        }
    }

    pub async fn shutdown(&self, await_terminate_millis: u64) {
        if let Some(consume_message_pop_concurrently_service) = &self.consume_message_pop_concurrently_service {
            consume_message_pop_concurrently_service
                .shutdown(await_terminate_millis)
                .await;
        }

        if let Some(consume_message_pop_orderly_service) = &self.consume_message_pop_orderly_service {
            consume_message_pop_orderly_service
                .shutdown(await_terminate_millis)
                .await;
        }
    }

    pub fn update_core_pool_size(&self, core_pool_size: usize) {
        if let Some(consume_message_pop_concurrently_service) = &self.consume_message_pop_concurrently_service {
            consume_message_pop_concurrently_service.update_core_pool_size(core_pool_size);
        }

        if let Some(consume_message_pop_orderly_service) = &self.consume_message_pop_orderly_service {
            consume_message_pop_orderly_service.update_core_pool_size(core_pool_size);
        }
    }

    pub fn get_core_pool_size(&self) -> usize {
        if let Some(consume_message_pop_concurrently_service) = &self.consume_message_pop_concurrently_service {
            return consume_message_pop_concurrently_service.get_core_pool_size();
        }

        if let Some(consume_message_pop_orderly_service) = &self.consume_message_pop_orderly_service {
            return consume_message_pop_orderly_service.get_core_pool_size();
        }

        num_cpus::get()
    }

    pub(crate) async fn consume_message_directly(
        &self,
        msg: StoredMessage,
        broker_name: Option<CheetahString>,
    ) -> ConsumeMessageDirectlyResult {
        if let Some(consume_message_pop_concurrently_service) = &self.consume_message_pop_concurrently_service {
            consume_message_pop_concurrently_service
                .consume_message_directly(msg, broker_name)
                .await
        } else if let Some(consume_message_pop_orderly_service) = &self.consume_message_pop_orderly_service {
            consume_message_pop_orderly_service
                .consume_message_directly(msg, broker_name)
                .await
        } else {
            ConsumeMessageDirectlyResult::new(
                false,
                true,
                CMResult::CRThrowException,
                CheetahString::from_static_str("ConsumeMessagePopServiceGeneral has no direct-consume service"),
                0,
            )
        }
    }

    pub async fn submit_pop_consume_request(
        &self,
        msgs: Vec<StoredMessage>,
        process_queue: &PopProcessQueue,
        message_queue: &MessageQueue,
    ) {
        if let Some(consume_message_pop_concurrently_service) = &self.consume_message_pop_concurrently_service {
            let this = consume_message_pop_concurrently_service.clone();
            consume_message_pop_concurrently_service
                .submit_pop_consume_request(this, msgs, process_queue, message_queue)
                .await;
        } else if let Some(consume_message_pop_orderly_service) = &self.consume_message_pop_orderly_service {
            let this = consume_message_pop_orderly_service.clone();
            consume_message_pop_orderly_service
                .submit_pop_consume_request(this, msgs, process_queue, message_queue)
                .await;
        }
    }
}

/// Trait defining the behavior of a message consumption service.
#[allow(async_fn_in_trait)]
pub trait ConsumeMessageServiceTrait {
    /// Starts the message consumption service.
    ///
    /// # Arguments
    ///
    /// * `this` - A shared owner for service background tasks.
    fn start(&self, this: Arc<Self>);

    /// Shuts down the message consumption service.
    ///
    /// # Arguments
    ///
    /// * `await_terminate_millis` - The number of milliseconds to wait for termination.
    async fn shutdown(&self, await_terminate_millis: u64);

    /// Updates the core pool size of the service when supported.
    ///
    /// This hook is optional; the default implementation does nothing.
    ///
    /// # Arguments
    ///
    /// * `core_pool_size` - The new core pool size.
    fn update_core_pool_size(&self, _core_pool_size: usize) {}

    /// Returns the core pool size reported by this service.
    ///
    /// # Returns
    ///
    /// The default implementation returns the logical CPU count from
    /// `num_cpus::get()` without querying a worker pool. Implementations can
    /// override this method to report their current concurrency limit.
    fn get_core_pool_size(&self) -> usize {
        num_cpus::get()
    }

    /// Consumes a message directly.
    ///
    /// # Arguments
    ///
    /// * `msg` - The message to be consumed.
    /// * `broker_name` - An optional broker name.
    ///
    /// # Returns
    ///
    /// A `ConsumeMessageDirectlyResult` indicating the result of the consumption.
    async fn consume_message_directly(
        &self,
        msg: StoredMessage,
        broker_name: Option<CheetahString>,
    ) -> ConsumeMessageDirectlyResult;

    /// Submits a consume request.
    ///
    /// # Arguments
    ///
    /// * `this` - A shared owner for deferred consume tasks.
    /// * `msgs` - A vector of messages to be consumed.
    /// * `process_queue` - The process queue.
    /// * `message_queue` - The message queue.
    /// * `dispatch_to_consume` - A boolean indicating whether to dispatch to consume.
    async fn submit_consume_request(
        &self,
        this: Arc<Self>,
        msgs: Vec<Arc<StoredMessage>>,
        process_queue: Arc<ProcessQueue>,
        message_queue: MessageQueue,
        dispatch_to_consume: bool,
    );

    /// Submits a pop consume request.
    ///
    /// # Arguments
    ///
    /// * `msgs` - A vector of messages to be consumed.
    /// * `process_queue` - The pop process queue.
    /// * `message_queue` - The message queue.
    async fn submit_pop_consume_request(
        &self,
        this: Arc<Self>,
        msgs: Vec<StoredMessage>,
        process_queue: &PopProcessQueue,
        message_queue: &MessageQueue,
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_ack_index_respects_batch_bounds_and_status() {
        assert_eq!(
            normalize_ack_index(ConsumeConcurrentlyStatus::ConsumeSuccess, -3, 2),
            -1
        );
        assert_eq!(normalize_ack_index(ConsumeConcurrentlyStatus::ConsumeSuccess, 99, 2), 1);
        assert_eq!(
            normalize_ack_index(ConsumeConcurrentlyStatus::ReconsumeLater, 99, 2),
            -1
        );
        assert_eq!(normalize_ack_index(ConsumeConcurrentlyStatus::ConsumeSuccess, 0, 0), -1);
    }
}
