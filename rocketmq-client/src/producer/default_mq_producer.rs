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

use std::collections::HashMap;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::Arc;

use crate::producer::producer_impl::default_mq_producer_impl::ensure_client_id;
use crate::ClientError;
use arc_swap::ArcSwap;
use cheetah_string::CheetahString;
use rocketmq_model::common::compression::compression_type::CompressionType;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::mix_all::MESSAGE_COMPRESS_LEVEL;
use rocketmq_model::common::mix_all::MESSAGE_COMPRESS_TYPE;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::Message;
use rocketmq_model::message::MessageBatch;
use rocketmq_model::message::Outgoing;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::common::compression::compressor::Compressor;
use rocketmq_protocol::common::compression::compressor_factory::CompressorFactory;
use rocketmq_protocol::protocol::namespace_util::NamespaceUtil;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_transport::api::RPCHook;
use tracing::error;

use crate::base::client_config::ClientConfig;
use crate::base::query_result::QueryResult;
use crate::base::validators::Validators;
use crate::latency::mq_fault_strategy::MQFaultStrategy;
use crate::producer::default_mq_produce_builder::DefaultMQProducerBuilder;
use crate::producer::message_producer::MessageProducer;
use crate::producer::produce_accumulator::{BatchMemberSize, ProduceAccumulator};
use crate::producer::producer_impl::default_mq_producer_impl::DefaultMQProducerImpl;
use crate::producer::send_callback::ArcSendCallback;
use crate::producer::send_result::SendResult;
use crate::producer::transaction_send_result::TransactionSendResult;
use crate::runtime::ClientRuntime;
use crate::session::ClientSession;
use crate::session::ClientSessionProvider;
use crate::trace::async_trace_dispatcher::AsyncTraceDispatcher;
use crate::trace::hook::default_recall_message_trace_hook::DefaultRecallMessageTraceHook;
use crate::trace::hook::end_transaction_trace_hook_impl::EndTransactionTraceHookImpl;
use crate::trace::hook::send_message_trace_hook_impl::SendMessageTraceHookImpl;
use crate::trace::trace_dispatcher::ArcTraceDispatcher;
use crate::trace::trace_dispatcher::Type;

pub(crate) const MIN_BACK_PRESSURE_FOR_ASYNC_SEND_NUM: u32 = 10;
pub(crate) const MIN_BACK_PRESSURE_FOR_ASYNC_SEND_SIZE: u32 = 1024 * 1024;

/// Clone-shared immutable configuration snapshots.
struct StableConfig<T> {
    current: Arc<ArcSwap<T>>,
}

impl<T> StableConfig<T> {
    fn new(value: T) -> Self {
        Self {
            current: Arc::new(ArcSwap::from_pointee(value)),
        }
    }

    fn replace(&self, value: T) {
        self.current.store(Arc::new(value));
    }

    fn snapshot(&self) -> Arc<T> {
        self.current.load_full()
    }
}

impl<T: Clone> StableConfig<T> {
    fn update<R>(&self, update: impl FnOnce(&mut T) -> R) -> R {
        let mut next = self.snapshot().as_ref().clone();
        let result = update(&mut next);
        self.current.store(Arc::new(next));
        result
    }
}

impl<T> Clone for StableConfig<T> {
    fn clone(&self) -> Self {
        Self {
            current: Arc::clone(&self.current),
        }
    }
}

impl<T: Default> Default for StableConfig<T> {
    fn default() -> Self {
        Self::new(T::default())
    }
}

#[derive(Clone)]
pub struct ProducerConfig {
    retry_response_codes: HashSet<i32>,
    /// Producer group conceptually aggregates all producer instances of exactly same role, which
    /// is particularly important when transactional messages are involved.
    ///
    /// For non-transactional messages, it does not matter as long as it's unique per process.
    ///
    /// See [core concepts](https://rocketmq.apache.org/docs/introduction/02concepts) for more discussion.
    producer_group: CheetahString,
    /// Topics that need to be initialized for transaction producer
    topics: Vec<CheetahString>,
    create_topic_key: CheetahString,
    /// Number of queues to create per default topic.
    default_topic_queue_nums: u32,
    /// Timeout for sending messages (milliseconds).
    send_msg_timeout: u32,
    /// Maximum timeout for sending messages per request (milliseconds).
    /// None means no limit.
    send_msg_max_timeout_per_request: Option<u32>,
    /// Minimum body size in bytes for attempting single-message compression.
    ///
    /// Defaults to 4,096 bytes. A body at the threshold is eligible.
    /// If no compressor is configured or compression fails, the producer
    /// sends the original body.
    compress_msg_body_over_howmuch: u32,
    /// Maximum number of retry to perform internally before claiming sending failure in
    /// synchronous mode. This may potentially cause message duplication which is up to application
    /// developers to resolve.
    retry_times_when_send_failed: u32,
    /// Maximum number of retry to perform internally before claiming sending failure in
    /// asynchronous mode.This may potentially cause message duplication which is up to application
    /// developers to resolve.
    retry_times_when_send_async_failed: u32,
    /// Indicate whether to retry another broker on sending failure internally.
    retry_another_broker_when_not_store_ok: bool,
    /// Maximum allowed message size in bytes.
    max_message_size: u32,
    trace_dispatcher: Option<ArcTraceDispatcher>,
    /// Switch flag instance for automatic batch message
    auto_batch: bool,
    /// Optional override for the batch hold time in milliseconds.
    /// `None` keeps the accumulator's current setting. A new accumulator starts at 10 ms.
    batch_max_delay_ms: Option<u32>,
    /// Optional override for the per-batch body size threshold in bytes.
    /// `None` keeps the accumulator's current setting. A new accumulator starts at 32 KiB.
    batch_max_bytes: Option<u64>,
    /// Optional override for the total body size limit in bytes.
    /// `None` keeps the accumulator's current setting. A new accumulator starts at 32 MiB.
    total_batch_max_bytes: Option<u64>,
    /// Instance for batching message automatically
    produce_accumulator: Option<Arc<ProduceAccumulator>>,
    /// Indicate whether to block message when asynchronous sending traffic is too heavy.
    enable_backpressure_for_async_mode: bool,
    /// Maximum number of in-flight asynchronous sends when backpressure is enabled.
    ///
    /// The limit defaults to 1,024. Asynchronous backpressure is disabled by default.
    back_pressure_for_async_send_num: u32,
    /// on BackpressureForAsyncMode, limit maximum message size of on-going sending async messages
    /// default is 100M
    back_pressure_for_async_send_size: u32,
    rpc_hook: Option<Arc<dyn RPCHook>>,
    compress_level: i32,
    compress_type: CompressionType,
    compressor: Option<&'static (dyn Compressor + Send + Sync)>,
    latency_max: Vec<u64>,
    not_available_duration: Vec<u64>,
}

struct CompositeRPCHook {
    hooks: Vec<Arc<dyn RPCHook>>,
}

impl CompositeRPCHook {
    fn chain(first: Arc<dyn RPCHook>, second: Arc<dyn RPCHook>) -> Arc<dyn RPCHook> {
        Arc::new(Self {
            hooks: vec![first, second],
        })
    }
}

impl RPCHook for CompositeRPCHook {
    fn do_before_request(
        &self,
        remote_addr: SocketAddr,
        request: &mut RemotingCommand,
    ) -> Result<(), rocketmq_error::SharedError> {
        for hook in &self.hooks {
            hook.do_before_request(remote_addr, request)?;
        }
        Ok(())
    }

    fn do_after_response(
        &self,
        remote_addr: SocketAddr,
        request: &RemotingCommand,
        response: &mut RemotingCommand,
    ) -> Result<(), rocketmq_error::SharedError> {
        for hook in &self.hooks {
            hook.do_after_response(remote_addr, request, response)?;
        }
        Ok(())
    }
}

impl ProducerConfig {
    fn compression_type_from_env() -> CompressionType {
        match std::env::var(MESSAGE_COMPRESS_TYPE) {
            Ok(compression_type) => Self::parse_compression_type_or_zlib(compression_type.as_str()),
            Err(_) => CompressionType::Zlib,
        }
    }

    fn parse_compression_type_or_zlib(compression_type: &str) -> CompressionType {
        match CompressionType::try_of(compression_type) {
            Ok(compression_type) => compression_type,
            Err(error) => {
                tracing::warn!(
                    compression_type,
                    error = %error,
                    "invalid producer compression type, falling back to ZLIB"
                );
                CompressionType::Zlib
            }
        }
    }

    pub fn retry_response_codes(&self) -> &HashSet<i32> {
        &self.retry_response_codes
    }

    pub fn producer_group(&self) -> &CheetahString {
        &self.producer_group
    }

    pub fn topics(&self) -> &Vec<CheetahString> {
        &self.topics
    }

    pub fn create_topic_key(&self) -> &CheetahString {
        &self.create_topic_key
    }
    #[inline]
    pub fn default_topic_queue_nums(&self) -> u32 {
        self.default_topic_queue_nums
    }

    pub fn send_msg_timeout(&self) -> u32 {
        self.send_msg_timeout
    }

    pub fn send_msg_max_timeout_per_request(&self) -> Option<u32> {
        self.send_msg_max_timeout_per_request
    }

    pub fn compress_msg_body_over_howmuch(&self) -> u32 {
        self.compress_msg_body_over_howmuch
    }

    pub fn retry_times_when_send_failed(&self) -> u32 {
        self.retry_times_when_send_failed
    }

    pub fn retry_times_when_send_async_failed(&self) -> u32 {
        self.retry_times_when_send_async_failed
    }

    #[inline]
    pub fn retry_another_broker_when_not_store_ok(&self) -> bool {
        self.retry_another_broker_when_not_store_ok
    }

    pub fn max_message_size(&self) -> u32 {
        self.max_message_size
    }

    pub fn trace_dispatcher(&self) -> Option<&ArcTraceDispatcher> {
        self.trace_dispatcher.as_ref()
    }

    pub fn auto_batch(&self) -> bool {
        self.auto_batch
    }

    pub fn batch_max_delay_ms(&self) -> Option<u32> {
        self.batch_max_delay_ms
    }

    pub fn batch_max_bytes(&self) -> Option<u64> {
        self.batch_max_bytes
    }

    pub fn total_batch_max_bytes(&self) -> Option<u64> {
        self.total_batch_max_bytes
    }

    pub fn produce_accumulator(&self) -> Option<&Arc<ProduceAccumulator>> {
        self.produce_accumulator.as_ref()
    }

    pub fn enable_backpressure_for_async_mode(&self) -> bool {
        self.enable_backpressure_for_async_mode
    }

    pub(crate) fn set_enable_backpressure_for_async_mode(&mut self, enable_backpressure_for_async_mode: bool) {
        self.enable_backpressure_for_async_mode = enable_backpressure_for_async_mode;
    }

    /// Returns the configured limit on in-flight asynchronous sends.
    ///
    /// The limit applies when asynchronous backpressure is enabled. It defaults to 1,024.
    /// Asynchronous backpressure is disabled by default.
    pub fn back_pressure_for_async_send_num(&self) -> u32 {
        self.back_pressure_for_async_send_num
    }

    pub(crate) fn set_back_pressure_for_async_send_num(&mut self, back_pressure_for_async_send_num: u32) {
        self.back_pressure_for_async_send_num =
            back_pressure_for_async_send_num.max(MIN_BACK_PRESSURE_FOR_ASYNC_SEND_NUM);
    }

    pub fn back_pressure_for_async_send_size(&self) -> u32 {
        self.back_pressure_for_async_send_size
    }

    pub(crate) fn set_back_pressure_for_async_send_size(&mut self, back_pressure_for_async_send_size: u32) {
        self.back_pressure_for_async_send_size =
            back_pressure_for_async_send_size.max(MIN_BACK_PRESSURE_FOR_ASYNC_SEND_SIZE);
    }

    pub fn rpc_hook(&self) -> &Option<Arc<dyn RPCHook>> {
        &self.rpc_hook
    }

    pub fn compress_level(&self) -> i32 {
        self.compress_level
    }

    pub fn compress_type(&self) -> CompressionType {
        self.compress_type
    }

    pub fn compressor(&self) -> Option<&'static (dyn Compressor + Send + Sync)> {
        self.compressor
    }

    pub(crate) fn latency_max(&self) -> &[u64] {
        &self.latency_max
    }

    pub(crate) fn set_latency_max(&mut self, latency_max: Vec<u64>) {
        self.latency_max = latency_max;
    }

    pub(crate) fn not_available_duration(&self) -> &[u64] {
        &self.not_available_duration
    }

    pub(crate) fn set_not_available_duration(&mut self, not_available_duration: Vec<u64>) {
        self.not_available_duration = not_available_duration;
    }
}

impl Default for ProducerConfig {
    fn default() -> Self {
        let mut retry_response_codes = HashSet::new();
        retry_response_codes.extend(vec![
            ResponseCode::TopicNotExist as i32,
            ResponseCode::ServiceNotAvailable as i32,
            ResponseCode::SystemError as i32,
            ResponseCode::SystemBusy as i32,
            ResponseCode::NoPermission as i32,
            ResponseCode::NoBuyerId as i32,
            ResponseCode::NotInCurrentUnit as i32,
        ]);
        let compression_type = Self::compression_type_from_env();
        Self {
            retry_response_codes,
            producer_group: CheetahString::empty(),
            topics: vec![],
            create_topic_key: CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC),
            default_topic_queue_nums: 4,
            send_msg_timeout: 3000,
            send_msg_max_timeout_per_request: None,
            compress_msg_body_over_howmuch: 1024 * 4,
            retry_times_when_send_failed: 2,
            retry_times_when_send_async_failed: 2,
            retry_another_broker_when_not_store_ok: false,
            max_message_size: 1024 * 1024 * 4,
            trace_dispatcher: None,
            auto_batch: false,
            batch_max_delay_ms: None,
            batch_max_bytes: None,
            total_batch_max_bytes: None,
            produce_accumulator: None,
            enable_backpressure_for_async_mode: false,
            back_pressure_for_async_send_num: 1024,
            back_pressure_for_async_send_size: 100 * 1024 * 1024,
            rpc_hook: None,
            compress_level: std::env::var(MESSAGE_COMPRESS_LEVEL)
                .ok()
                .and_then(|level| level.parse().ok())
                .unwrap_or(5),
            compress_type: compression_type,
            compressor: Some(CompressorFactory::get_compressor(compression_type)),
            latency_max: MQFaultStrategy::DEFAULT_LATENCY_MAX.to_vec(),
            not_available_duration: MQFaultStrategy::DEFAULT_NOT_AVAILABLE_DURATION.to_vec(),
        }
    }
}

#[derive(Clone)]
pub struct DefaultMQProducer {
    session: Option<ClientSession>,
    client_config: StableConfig<ClientConfig>,
    producer_config: StableConfig<ProducerConfig>,
    pub(crate) default_mqproducer_impl: Option<Arc<DefaultMQProducerImpl>>,
}

impl DefaultMQProducer {
    pub(crate) fn unbound() -> Self {
        Self {
            session: None,
            client_config: StableConfig::default(),
            producer_config: StableConfig::default(),
            default_mqproducer_impl: None,
        }
    }
}

impl ClientSessionProvider for DefaultMQProducer {
    fn client_session(&self) -> Option<&ClientSession> {
        self.session.as_ref()
    }
}

impl DefaultMQProducer {
    #[inline]
    pub fn builder(client_runtime: Arc<ClientRuntime>) -> DefaultMQProducerBuilder {
        DefaultMQProducerBuilder::new(client_runtime)
    }
    pub fn new(client_runtime: Arc<ClientRuntime>) -> Self {
        Self::builder(client_runtime).build()
    }

    /// Returns the shared session for a producer created through the public
    /// builder. Internal bootstrap producers intentionally have no public
    /// session.
    #[must_use]
    pub fn client_session(&self) -> Option<&ClientSession> {
        self.session.as_ref()
    }

    pub(crate) fn set_client_session(&mut self, session: ClientSession) {
        self.session = Some(session);
    }

    pub async fn start(&mut self) -> crate::ClientResult<()> {
        <Self as MessageProducer>::start(self).await
    }

    pub async fn shutdown(&mut self) {
        <Self as MessageProducer>::shutdown(self).await;
    }

    /// Stops producer-owned work without shutting down the shared Client factory.
    #[doc(hidden)]
    pub async fn shutdown_for_shared_factory(&mut self) {
        if let Some(accumulator) = self.produce_accumulator() {
            accumulator.shutdown_async().await;
        }
        if let Some(producer) = self.default_mqproducer_impl.as_ref() {
            if let Err(error) = producer.shutdown_after_partial_start_with_factory(false).await {
                error!(?error, "DefaultMQProducerImpl shared-factory shutdown failed");
            }
        }
    }

    pub async fn fetch_publish_message_queues(&mut self, topic: &str) -> crate::ClientResult<Vec<MessageQueue>> {
        <Self as MessageProducer>::fetch_publish_message_queues(self, topic).await
    }

    pub async fn create_topic(
        &mut self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
        attributes: HashMap<String, String>,
    ) -> crate::ClientResult<()> {
        <Self as MessageProducer>::create_topic(self, key, new_topic, queue_num, attributes).await
    }

    pub async fn create_topic_with_flag(
        &mut self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
        topic_sys_flag: i32,
        attributes: HashMap<String, String>,
    ) -> crate::ClientResult<()> {
        <Self as MessageProducer>::create_topic_with_flag(self, key, new_topic, queue_num, topic_sys_flag, attributes)
            .await
    }

    pub async fn search_offset(&mut self, mq: &MessageQueue, timestamp: u64) -> crate::ClientResult<i64> {
        <Self as MessageProducer>::search_offset(self, mq, timestamp).await
    }

    pub async fn max_offset(&mut self, mq: &MessageQueue) -> crate::ClientResult<i64> {
        <Self as MessageProducer>::max_offset(self, mq).await
    }

    pub async fn min_offset(&mut self, mq: &MessageQueue) -> crate::ClientResult<i64> {
        <Self as MessageProducer>::min_offset(self, mq).await
    }

    pub async fn earliest_msg_store_time(&mut self, mq: &MessageQueue) -> crate::ClientResult<i64> {
        <Self as MessageProducer>::earliest_msg_store_time(self, mq).await
    }

    pub async fn query_message(
        &mut self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin: u64,
        end: u64,
    ) -> crate::ClientResult<QueryResult> {
        <Self as MessageProducer>::query_message(self, topic, key, max_num, begin, end).await
    }

    pub async fn view_message(&mut self, topic: &str, msg_id: &str) -> crate::ClientResult<StoredMessage> {
        <Self as MessageProducer>::view_message(self, topic, msg_id).await
    }

    pub async fn send<M>(&self, msg: M) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send(self, msg).await
    }

    pub async fn send_with_timeout<M>(&self, msg: M, timeout: u64) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send_with_timeout(self, msg, timeout).await
    }

    pub async fn send_with_callback<M, F>(&self, msg: M, send_callback: F) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_with_callback(self, msg, send_callback).await
    }

    pub async fn send_with_callback_timeout<F, M>(
        &self,
        msg: M,
        send_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send_with_callback_timeout(self, msg, send_callback, timeout).await
    }

    pub async fn send_oneway<M>(&self, msg: M) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send_oneway(self, msg).await
    }

    pub async fn send_to_queue<M>(&self, msg: M, mq: MessageQueue) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send_to_queue(self, msg, mq).await
    }

    pub async fn send_to_queue_with_timeout<M>(
        &self,
        msg: M,
        mq: MessageQueue,
        timeout: u64,
    ) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send_to_queue_with_timeout(self, msg, mq, timeout).await
    }

    pub async fn send_to_queue_with_callback<M, F>(
        &self,
        msg: M,
        mq: MessageQueue,
        send_callback: F,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_to_queue_with_callback(self, msg, mq, send_callback).await
    }

    pub async fn send_to_queue_with_callback_timeout<M, F>(
        &self,
        msg: M,
        mq: MessageQueue,
        send_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_to_queue_with_callback_timeout(self, msg, mq, send_callback, timeout).await
    }

    pub async fn send_oneway_to_queue<M>(&self, msg: M, mq: MessageQueue) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        <Self as MessageProducer>::send_oneway_to_queue(self, msg, mq).await
    }

    pub async fn send_with_selector<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
    ) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync,
        T: Send + Sync,
    {
        <Self as MessageProducer>::send_with_selector(self, msg, selector, arg).await
    }

    pub async fn send_with_selector_timeout<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
        timeout: u64,
    ) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync,
        T: Send + Sync,
    {
        <Self as MessageProducer>::send_with_selector_timeout(self, msg, selector, arg, timeout).await
    }

    pub async fn send_with_selector_callback<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
        send_callback: Option<ArcSendCallback>,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync,
        T: Send + Sync,
    {
        <Self as MessageProducer>::send_with_selector_callback(self, msg, selector, arg, send_callback).await
    }

    pub async fn send_with_selector_callback_timeout<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
        send_callback: Option<ArcSendCallback>,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_with_selector_callback_timeout(self, msg, selector, arg, send_callback, timeout)
            .await
    }

    pub async fn send_oneway_with_selector<M, S, T>(&self, msg: M, selector: S, arg: T) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_oneway_with_selector(self, msg, selector, arg).await
    }

    pub async fn send_message_in_transaction<T>(
        &self,
        msg: Message,
        arg: Option<T>,
    ) -> crate::ClientResult<TransactionSendResult>
    where
        T: std::any::Any + Sync + Send,
    {
        <Self as MessageProducer>::send_message_in_transaction(self, msg, arg).await
    }

    pub async fn send_batch(&self, msgs: Vec<Message>) -> crate::ClientResult<SendResult> {
        <Self as MessageProducer>::send_batch(self, msgs).await
    }

    pub async fn send_batch_with_timeout(&self, msgs: Vec<Message>, timeout: u64) -> crate::ClientResult<SendResult> {
        <Self as MessageProducer>::send_batch_with_timeout(self, msgs, timeout).await
    }

    pub async fn send_batch_to_queue(&self, msgs: Vec<Message>, mq: MessageQueue) -> crate::ClientResult<SendResult> {
        <Self as MessageProducer>::send_batch_to_queue(self, msgs, mq).await
    }

    pub async fn send_batch_to_queue_with_timeout(
        &self,
        msgs: Vec<Message>,
        mq: MessageQueue,
        timeout: u64,
    ) -> crate::ClientResult<SendResult> {
        <Self as MessageProducer>::send_batch_to_queue_with_timeout(self, msgs, mq, timeout).await
    }

    pub async fn send_batch_with_callback<F>(&self, msgs: Vec<Message>, f: F) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_batch_with_callback(self, msgs, f).await
    }

    pub async fn send_batch_with_callback_timeout<F>(
        &self,
        msgs: Vec<Message>,
        f: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_batch_with_callback_timeout(self, msgs, f, timeout).await
    }

    pub async fn send_batch_to_queue_with_callback<F>(
        &self,
        msgs: Vec<Message>,
        mq: MessageQueue,
        f: F,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_batch_to_queue_with_callback(self, msgs, mq, f).await
    }

    pub async fn send_batch_to_queue_with_callback_timeout<F>(
        &self,
        msgs: Vec<Message>,
        mq: MessageQueue,
        f: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::send_batch_to_queue_with_callback_timeout(self, msgs, mq, f, timeout).await
    }

    pub async fn request(&self, msg: Message, timeout: u64) -> crate::ClientResult<Box<StoredMessage>> {
        <Self as MessageProducer>::request(self, msg, timeout).await
    }

    pub async fn request_with_callback<F>(
        &self,
        msg: Message,
        request_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&StoredMessage>, Option<&crate::ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::request_with_callback(self, msg, request_callback, timeout).await
    }

    pub async fn request_with_selector<S, T>(
        &self,
        msg: Message,
        selector: S,
        arg: T,
        timeout: u64,
    ) -> crate::ClientResult<Box<StoredMessage>>
    where
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        <Self as MessageProducer>::request_with_selector(self, msg, selector, arg, timeout).await
    }

    pub async fn request_with_selector_callback<S, T, F>(
        &self,
        msg: Message,
        selector: S,
        arg: T,
        request_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        F: Fn(Option<&StoredMessage>, Option<&crate::ClientError>) + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        <Self as MessageProducer>::request_with_selector_callback(self, msg, selector, arg, request_callback, timeout)
            .await
    }

    pub async fn request_to_queue(
        &self,
        msg: Message,
        mq: MessageQueue,
        timeout: u64,
    ) -> crate::ClientResult<Box<StoredMessage>> {
        <Self as MessageProducer>::request_to_queue(self, msg, mq, timeout).await
    }

    pub async fn request_to_queue_with_callback<F>(
        &self,
        msg: Message,
        mq: MessageQueue,
        request_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&StoredMessage>, Option<&crate::ClientError>) + Send + Sync + 'static,
    {
        <Self as MessageProducer>::request_to_queue_with_callback(self, msg, mq, request_callback, timeout).await
    }

    pub async fn recall_message(
        &self,
        topic: impl Into<CheetahString>,
        recall_handle: impl Into<CheetahString>,
    ) -> crate::ClientResult<String> {
        <Self as MessageProducer>::recall_message(self, topic, recall_handle).await
    }

    #[inline]
    pub fn client_config_snapshot(&self) -> Arc<ClientConfig> {
        self.client_config.snapshot()
    }

    #[inline]
    pub fn default_mq_producer_impl(&self) -> Option<&Arc<DefaultMQProducerImpl>> {
        self.default_mqproducer_impl.as_ref()
    }

    #[inline]
    pub fn get_default_mq_producer_impl(&self) -> Option<&Arc<DefaultMQProducerImpl>> {
        self.default_mq_producer_impl()
    }

    #[inline]
    pub fn retry_response_codes(&self) -> HashSet<i32> {
        self.producer_config.snapshot().retry_response_codes.clone()
    }

    #[inline]
    pub fn get_retry_response_codes(&self) -> HashSet<i32> {
        self.retry_response_codes()
    }

    #[inline]
    pub fn producer_group(&self) -> CheetahString {
        self.producer_config.snapshot().producer_group.clone()
    }

    #[inline]
    pub fn get_producer_group(&self) -> CheetahString {
        self.producer_group()
    }

    #[inline]
    pub fn topics(&self) -> Vec<CheetahString> {
        self.producer_config.snapshot().topics.clone()
    }

    #[inline]
    pub fn get_topics(&self) -> Vec<CheetahString> {
        self.topics()
    }

    #[inline]
    pub fn create_topic_key(&self) -> CheetahString {
        self.producer_config.snapshot().create_topic_key.clone()
    }

    #[inline]
    pub fn get_create_topic_key(&self) -> CheetahString {
        self.create_topic_key()
    }

    #[inline]
    pub fn default_topic_queue_nums(&self) -> u32 {
        self.producer_config.snapshot().default_topic_queue_nums
    }

    #[inline]
    pub fn get_default_topic_queue_nums(&self) -> u32 {
        self.default_topic_queue_nums()
    }

    #[inline]
    pub fn send_msg_timeout(&self) -> u32 {
        self.producer_config.snapshot().send_msg_timeout
    }

    #[inline]
    pub fn get_send_msg_timeout(&self) -> u32 {
        self.send_msg_timeout()
    }

    #[inline]
    pub fn compress_msg_body_over_howmuch(&self) -> u32 {
        self.producer_config.snapshot().compress_msg_body_over_howmuch
    }

    #[inline]
    pub fn get_compress_msg_body_over_howmuch(&self) -> u32 {
        self.compress_msg_body_over_howmuch()
    }

    #[inline]
    pub fn retry_times_when_send_failed(&self) -> u32 {
        self.producer_config.snapshot().retry_times_when_send_failed
    }

    #[inline]
    pub fn get_retry_times_when_send_failed(&self) -> u32 {
        self.retry_times_when_send_failed()
    }

    #[inline]
    pub fn retry_times_when_send_async_failed(&self) -> u32 {
        self.producer_config.snapshot().retry_times_when_send_async_failed
    }

    #[inline]
    pub fn get_retry_times_when_send_async_failed(&self) -> u32 {
        self.retry_times_when_send_async_failed()
    }

    #[inline]
    pub fn retry_another_broker_when_not_store_ok(&self) -> bool {
        self.producer_config.snapshot().retry_another_broker_when_not_store_ok
    }

    #[inline]
    pub fn is_retry_another_broker_when_not_store_ok(&self) -> bool {
        self.retry_another_broker_when_not_store_ok()
    }

    #[inline]
    pub fn is_send_message_with_vip_channel(&self) -> bool {
        self.client_config.snapshot().is_vip_channel_enabled()
    }

    #[inline]
    pub fn is_send_message_with_vipchannel(&self) -> bool {
        self.is_send_message_with_vip_channel()
    }

    #[inline]
    pub fn max_message_size(&self) -> u32 {
        self.producer_config.snapshot().max_message_size
    }

    #[inline]
    pub fn get_max_message_size(&self) -> u32 {
        self.max_message_size()
    }

    #[inline]
    pub fn trace_dispatcher(&self) -> Option<ArcTraceDispatcher> {
        self.producer_config.snapshot().trace_dispatcher.clone()
    }

    #[inline]
    pub fn get_trace_dispatcher(&self) -> Option<ArcTraceDispatcher> {
        self.trace_dispatcher()
    }

    #[inline]
    pub fn auto_batch(&self) -> bool {
        self.producer_config.snapshot().auto_batch
    }

    pub fn produce_accumulator(&self) -> Option<Arc<ProduceAccumulator>> {
        self.producer_config.snapshot().produce_accumulator.clone()
    }

    pub fn enable_backpressure_for_async_mode(&self) -> bool {
        self.producer_config.snapshot().enable_backpressure_for_async_mode
    }

    #[inline]
    pub fn is_enable_backpressure_for_async_mode(&self) -> bool {
        self.enable_backpressure_for_async_mode()
    }

    pub fn back_pressure_for_async_send_num(&self) -> u32 {
        self.producer_config.snapshot().back_pressure_for_async_send_num
    }

    #[inline]
    pub fn get_back_pressure_for_async_send_num(&self) -> u32 {
        self.back_pressure_for_async_send_num()
    }

    pub fn back_pressure_for_async_send_size(&self) -> u32 {
        self.producer_config.snapshot().back_pressure_for_async_send_size
    }

    #[inline]
    pub fn get_back_pressure_for_async_send_size(&self) -> u32 {
        self.back_pressure_for_async_send_size()
    }

    #[inline]
    pub fn send_msg_max_timeout_per_request(&self) -> Option<u32> {
        self.producer_config.snapshot().send_msg_max_timeout_per_request
    }

    #[inline]
    pub fn get_send_msg_max_timeout_per_request(&self) -> Option<u32> {
        self.send_msg_max_timeout_per_request()
    }

    #[inline]
    pub fn batch_max_delay_ms(&self) -> Option<u32> {
        self.producer_config.snapshot().batch_max_delay_ms
    }

    #[inline]
    pub fn get_batch_max_delay_ms(&self) -> Option<u32> {
        self.batch_max_delay_ms()
    }

    #[inline]
    pub fn batch_max_bytes(&self) -> Option<u64> {
        self.producer_config.snapshot().batch_max_bytes
    }

    #[inline]
    pub fn get_batch_max_bytes(&self) -> Option<u64> {
        self.batch_max_bytes()
    }

    #[inline]
    pub fn total_batch_max_bytes(&self) -> Option<u64> {
        self.producer_config.snapshot().total_batch_max_bytes
    }

    #[inline]
    pub fn get_total_batch_max_bytes(&self) -> Option<u64> {
        self.total_batch_max_bytes()
    }

    pub fn rpc_hook(&self) -> Option<Arc<dyn RPCHook>> {
        self.producer_config.snapshot().rpc_hook.clone()
    }

    pub fn compress_level(&self) -> i32 {
        self.producer_config.snapshot().compress_level
    }

    #[inline]
    pub fn get_compress_level(&self) -> i32 {
        self.compress_level()
    }

    pub fn compress_type(&self) -> CompressionType {
        self.producer_config.snapshot().compress_type
    }

    pub fn get_compress_type(&self) -> CompressionType {
        self.compress_type()
    }

    pub fn compressor(&self) -> Option<&'static (dyn Compressor + Send + Sync)> {
        self.producer_config.snapshot().compressor
    }

    pub fn get_compressor(&self) -> Option<&'static (dyn Compressor + Send + Sync)> {
        self.compressor()
    }

    #[inline]
    pub fn is_use_tls(&self) -> bool {
        self.client_config.snapshot().is_use_tls()
    }

    pub fn set_use_tls(&mut self, use_tls: bool) {
        self.client_config.update(|config| config.set_use_tls(use_tls));
        if let Some(default_mqproducer_impl) = self.default_mqproducer_impl.as_ref() {
            default_mqproducer_impl.set_use_tls(use_tls);
        }
        let producer_config = self.producer_config.snapshot();
        if let Some(dispatcher) = producer_config.trace_dispatcher.as_ref() {
            if let Some(async_dispatcher) = dispatcher.as_any().downcast_ref::<AsyncTraceDispatcher>() {
                async_dispatcher.set_use_tls(use_tls);
            }
        }
    }

    pub fn set_client_config(&mut self, client_config: ClientConfig) {
        self.client_config.replace(client_config);
        if let Some(default_mqproducer_impl) = self.default_mqproducer_impl.as_ref() {
            default_mqproducer_impl.set_use_tls(self.client_config.snapshot().use_tls);
        }
    }

    pub(crate) fn set_default_mqproducer_impl(&mut self, default_mqproducer_impl: DefaultMQProducerImpl) {
        let wrapper = Arc::new(default_mqproducer_impl);
        // The root is freshly allocated and has not been published, so no competing
        // owner can initialize its self reference to a different allocation.
        wrapper
            .initialize_self_reference(&wrapper)
            .expect("fresh DefaultMQProducerImpl root must accept its own weak reference");
        self.client_config.replace(wrapper.client_config_snapshot());
        self.producer_config
            .replace(wrapper.producer_config_snapshot().as_ref().clone());
        self.default_mqproducer_impl = Some(wrapper);
    }

    fn sync_producer_config_to_impl(&self) {
        if let Some(default_mqproducer_impl) = self.default_mqproducer_impl.as_ref() {
            default_mqproducer_impl.replace_producer_config(self.producer_config.snapshot().as_ref().clone());
        }
    }

    fn update_producer_config(&self, update: impl FnOnce(&mut ProducerConfig)) {
        self.producer_config.update(update);
        self.sync_producer_config_to_impl();
    }

    pub fn set_retry_response_codes(&mut self, retry_response_codes: HashSet<i32>) {
        self.update_producer_config(|config| config.retry_response_codes = retry_response_codes);
    }

    pub fn add_retry_response_code(&mut self, response_code: i32) {
        self.update_producer_config(|config| {
            config.retry_response_codes.insert(response_code);
        });
    }

    #[inline]
    pub fn set_producer_group(&mut self, producer_group: impl Into<CheetahString>) {
        let producer_group = producer_group.into();
        self.update_producer_config(|config| config.producer_group = producer_group);
    }

    pub fn set_topics(&mut self, topics: Vec<CheetahString>) {
        self.update_producer_config(|config| config.topics = topics);
    }

    pub fn set_create_topic_key(&mut self, create_topic_key: impl Into<CheetahString>) {
        let create_topic_key = create_topic_key.into();
        self.update_producer_config(|config| config.create_topic_key = create_topic_key);
    }

    pub fn set_default_topic_queue_nums(&mut self, default_topic_queue_nums: u32) {
        self.update_producer_config(|config| config.default_topic_queue_nums = default_topic_queue_nums);
    }

    pub fn set_send_msg_timeout(&mut self, send_msg_timeout: u32) {
        self.update_producer_config(|config| config.send_msg_timeout = send_msg_timeout);
    }

    pub fn set_compress_msg_body_over_howmuch(&mut self, compress_msg_body_over_howmuch: u32) {
        self.update_producer_config(|config| {
            config.compress_msg_body_over_howmuch = compress_msg_body_over_howmuch;
        });
    }

    pub fn set_retry_times_when_send_failed(&mut self, retry_times_when_send_failed: u32) {
        self.update_producer_config(|config| config.retry_times_when_send_failed = retry_times_when_send_failed);
    }

    pub fn set_retry_times_when_send_async_failed(&mut self, retry_times_when_send_async_failed: u32) {
        self.update_producer_config(|config| {
            config.retry_times_when_send_async_failed = retry_times_when_send_async_failed;
        });
    }

    pub fn set_retry_another_broker_when_not_store_ok(&mut self, retry_another_broker_when_not_store_ok: bool) {
        self.update_producer_config(|config| {
            config.retry_another_broker_when_not_store_ok = retry_another_broker_when_not_store_ok;
        });
    }

    pub fn set_send_message_with_vip_channel(&mut self, send_message_with_vip_channel: bool) {
        self.client_config
            .update(|config| config.set_vip_channel_enabled(send_message_with_vip_channel));
        if let Some(default_mqproducer_impl) = self.default_mqproducer_impl.as_ref() {
            default_mqproducer_impl.set_send_message_with_vip_channel(send_message_with_vip_channel);
        }
    }

    pub fn set_send_message_with_vipchannel(&mut self, send_message_with_vip_channel: bool) {
        self.set_send_message_with_vip_channel(send_message_with_vip_channel);
    }

    pub fn set_max_message_size(&mut self, max_message_size: u32) {
        self.update_producer_config(|config| config.max_message_size = max_message_size);
    }

    pub fn set_trace_dispatcher(&mut self, trace_dispatcher: ArcTraceDispatcher) {
        self.update_producer_config(|config| config.trace_dispatcher = Some(trace_dispatcher));
    }

    pub fn set_auto_batch(&mut self, auto_batch: bool) {
        self.update_producer_config(|config| config.auto_batch = auto_batch);
    }

    pub fn set_produce_accumulator(&mut self, produce_accumulator: ProduceAccumulator) {
        self.apply_batch_config_to_accumulator(&produce_accumulator);
        self.update_producer_config(|config| {
            config.produce_accumulator = Some(Arc::new(produce_accumulator));
        });
    }

    pub fn set_enable_backpressure_for_async_mode(&mut self, enable_backpressure_for_async_mode: bool) {
        self.update_producer_config(|config| {
            config.set_enable_backpressure_for_async_mode(enable_backpressure_for_async_mode);
        });
    }

    pub fn set_back_pressure_for_async_send_num(&mut self, back_pressure_for_async_send_num: u32) {
        self.update_producer_config(|config| {
            config.set_back_pressure_for_async_send_num(back_pressure_for_async_send_num);
        });
    }

    pub fn set_back_pressure_for_async_send_size(&mut self, back_pressure_for_async_send_size: u32) {
        self.update_producer_config(|config| {
            config.set_back_pressure_for_async_send_size(back_pressure_for_async_send_size);
        });
    }

    pub fn set_rpc_hook(&mut self, rpc_hook: Arc<dyn RPCHook>) {
        self.producer_config
            .update(|config| config.rpc_hook = Some(rpc_hook.clone()));
        if let Some(ref default_mqproducer_impl) = self.default_mqproducer_impl {
            default_mqproducer_impl.set_rpc_hook(rpc_hook);
        }
        self.sync_producer_config_to_impl();
    }

    pub fn set_compress_level(&mut self, compress_level: i32) {
        self.update_producer_config(|config| config.compress_level = compress_level);
    }

    pub fn set_compress_type(&mut self, compress_type: CompressionType) {
        self.update_producer_config(|config| {
            config.compress_type = compress_type;
            config.compressor = Some(CompressorFactory::get_compressor(compress_type));
        });
    }

    pub fn set_compressor(&mut self, compressor: Option<&'static (dyn Compressor + Send + Sync)>) {
        self.update_producer_config(|config| config.compressor = compressor);
    }

    #[inline]
    pub fn set_send_msg_max_timeout_per_request(&mut self, timeout: u32) {
        self.update_producer_config(|config| config.send_msg_max_timeout_per_request = Some(timeout));
    }

    #[inline]
    pub fn set_send_msg_max_timeout_per_request_option(&mut self, timeout: Option<u32>) {
        self.update_producer_config(|config| config.send_msg_max_timeout_per_request = timeout);
    }

    #[inline]
    pub fn set_batch_max_delay_ms(&mut self, delay_ms: u32) {
        self.producer_config
            .update(|config| config.batch_max_delay_ms = Some(delay_ms));
        let producer_config = self.producer_config.snapshot();
        if let Some(produce_accumulator) = producer_config.produce_accumulator.as_ref() {
            if let Err(error) = produce_accumulator.set_batch_max_delay_ms(delay_ms) {
                tracing::warn!("ignore invalid batchMaxDelayMs for ProduceAccumulator: {error}");
            }
        }
        self.sync_producer_config_to_impl();
    }

    #[inline]
    pub fn set_batch_max_delay_ms_option(&mut self, delay_ms: Option<u32>) {
        self.update_producer_config(|config| config.batch_max_delay_ms = delay_ms);
    }

    #[inline]
    pub fn set_batch_max_bytes(&mut self, bytes: u64) {
        self.producer_config
            .update(|config| config.batch_max_bytes = Some(bytes));
        let producer_config = self.producer_config.snapshot();
        if let Some(produce_accumulator) = producer_config.produce_accumulator.as_ref() {
            if let Err(error) = produce_accumulator.set_batch_max_bytes(bytes) {
                tracing::warn!("ignore invalid batchMaxBytes for ProduceAccumulator: {error}");
            }
        }
        self.sync_producer_config_to_impl();
    }

    #[inline]
    pub fn set_batch_max_bytes_option(&mut self, bytes: Option<u64>) {
        self.update_producer_config(|config| config.batch_max_bytes = bytes);
    }

    #[inline]
    pub fn set_total_batch_max_bytes(&mut self, bytes: u64) {
        self.producer_config
            .update(|config| config.total_batch_max_bytes = Some(bytes));
        let producer_config = self.producer_config.snapshot();
        if let Some(produce_accumulator) = producer_config.produce_accumulator.as_ref() {
            if let Err(error) = produce_accumulator.set_total_batch_max_bytes(bytes) {
                tracing::warn!("ignore invalid totalBatchMaxBytes for ProduceAccumulator: {error}");
            }
        }
        self.sync_producer_config_to_impl();
    }

    #[inline]
    pub fn set_total_batch_max_bytes_option(&mut self, bytes: Option<u64>) {
        self.update_producer_config(|config| config.total_batch_max_bytes = bytes);
    }

    /// Returns the current immutable producer configuration snapshot.
    pub fn producer_config_snapshot(&self) -> Arc<ProducerConfig> {
        self.producer_config.snapshot()
    }

    fn apply_batch_config_to_accumulator(&self, produce_accumulator: &ProduceAccumulator) {
        let producer_config = self.producer_config.snapshot();
        if let Some(delay_ms) = producer_config.batch_max_delay_ms {
            if let Err(error) = produce_accumulator.set_batch_max_delay_ms(delay_ms) {
                tracing::warn!("ignore invalid batchMaxDelayMs for ProduceAccumulator: {error}");
            }
        }
        if let Some(bytes) = producer_config.batch_max_bytes {
            if let Err(error) = produce_accumulator.set_batch_max_bytes(bytes) {
                tracing::warn!("ignore invalid batchMaxBytes for ProduceAccumulator: {error}");
            }
        }
        if let Some(bytes) = producer_config.total_batch_max_bytes {
            if let Err(error) = produce_accumulator.set_total_batch_max_bytes(bytes) {
                tracing::warn!("ignore invalid totalBatchMaxBytes for ProduceAccumulator: {error}");
            }
        }
    }

    #[inline]
    pub fn set_send_latency_fault_enable(&mut self, send_latency_fault_enable: bool) {
        self.client_config
            .update(|config| config.set_send_latency_enable(send_latency_fault_enable));
        if let Some(ref default_mqproducer_impl) = self.default_mqproducer_impl {
            default_mqproducer_impl.set_send_latency_fault_enable(send_latency_fault_enable);
        }
    }

    #[inline]
    pub fn is_send_latency_fault_enable(&self) -> bool {
        self.default_mqproducer_impl
            .as_ref()
            .map(|producer_impl| producer_impl.is_send_latency_fault_enable())
            .unwrap_or_else(|| self.client_config.snapshot().is_send_latency_enable())
    }

    #[inline]
    pub fn set_start_detector_enable(&mut self, start_detector_enable: bool) {
        self.client_config
            .update(|config| config.set_start_detector_enable(start_detector_enable));
        if let Some(ref default_mqproducer_impl) = self.default_mqproducer_impl {
            default_mqproducer_impl.set_start_detector_enable(start_detector_enable);
        }
    }

    #[inline]
    pub fn is_start_detector_enable(&self) -> bool {
        self.default_mqproducer_impl
            .as_ref()
            .map(|producer_impl| producer_impl.is_start_detector_enable())
            .unwrap_or_else(|| self.client_config.snapshot().is_start_detector_enable())
    }

    pub fn latency_max(&self) -> Vec<u64> {
        self.producer_config.snapshot().latency_max.clone()
    }

    pub fn get_latency_max(&self) -> Vec<u64> {
        self.latency_max()
    }

    pub fn set_latency_max(&mut self, latency_max: impl Into<Vec<u64>>) {
        let latency_max = latency_max.into();
        self.producer_config
            .update(|config| config.latency_max = latency_max.clone());
        if let Some(default_mqproducer_impl) = self.default_mqproducer_impl.as_ref() {
            default_mqproducer_impl.set_latency_max(latency_max);
        }
    }

    pub fn not_available_duration(&self) -> Vec<u64> {
        self.producer_config.snapshot().not_available_duration.clone()
    }

    pub fn get_not_available_duration(&self) -> Vec<u64> {
        self.not_available_duration()
    }

    pub fn set_not_available_duration(&mut self, not_available_duration: impl Into<Vec<u64>>) {
        let not_available_duration = not_available_duration.into();
        self.producer_config
            .update(|config| config.not_available_duration = not_available_duration.clone());
        if let Some(default_mqproducer_impl) = self.default_mqproducer_impl.as_ref() {
            default_mqproducer_impl.set_not_available_duration(not_available_duration);
        }
    }

    pub fn init_produce_accumulator(&mut self) {
        if let Err(error) = self.ensure_produce_accumulator() {
            error!(%error, "Failed to initialize the producer accumulator");
        }
    }

    fn ensure_produce_accumulator(&mut self) -> crate::ClientResult<()> {
        if self.produce_accumulator().is_some() {
            return Ok(());
        }
        let runtime = self
            .client_session()
            .ok_or_else(|| ClientError::not_initialized("Auto batching requires a runtime-bound producer"))?
            .runtime();
        if runtime.is_shutdown() {
            return Err(ClientError::not_initialized("The producer runtime has shut down"));
        }
        // An accumulated send uses its producer's group, credentials and settings. Each producer
        // owns its queues and guard lifetime, while the supplied runtime owns their resource budget.
        self.set_produce_accumulator(ProduceAccumulator::with_resource_budget(
            runtime.component("producer-accumulator"),
            self.producer_group().as_str(),
            runtime.resource_budget(),
        ));
        Ok(())
    }

    pub fn set_back_pressure_for_async_send_num_inside_adjust(&mut self, back_pressure_for_async_send_num: u32) {
        self.set_back_pressure_for_async_send_num(back_pressure_for_async_send_num);
    }

    pub fn set_back_pressure_for_async_send_size_inside_adjust(&mut self, back_pressure_for_async_send_size: u32) {
        self.set_back_pressure_for_async_send_size(back_pressure_for_async_send_size);
    }

    fn with_namespace_outgoing(&self, message: impl Into<Outgoing>) -> Outgoing {
        let mut outgoing = message.into();
        match &mut outgoing {
            Outgoing::Single(single) => single.set_topic(self.with_namespace(single.topic())),
            Outgoing::Batch(batch) => {
                let topic = self.with_namespace(batch.final_message.topic());
                if batch.final_message.topic() != &topic {
                    for child in &mut batch.messages {
                        child.set_topic(self.with_namespace(child.topic()));
                    }
                    batch.final_message.set_topic(topic);
                }
            }
        }
        outgoing
    }

    fn batch(&self, messages: Vec<Message>) -> crate::ClientResult<Outgoing> {
        let mut batch = MessageBatch::try_from(messages)?;
        let producer_config = self.producer_config.snapshot();
        for child in &mut batch.messages {
            ensure_client_id(child)?;
            Validators::check_message(child, &producer_config)?;
        }
        Ok(self.with_namespace_outgoing(batch))
    }

    #[inline]
    pub fn get_auto_batch(&self) -> bool {
        let producer_config = self.producer_config.snapshot();
        producer_config.produce_accumulator.is_some() && producer_config.auto_batch
    }
    #[inline]
    fn get_impl(&self) -> crate::ClientResult<&Arc<DefaultMQProducerImpl>> {
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| mq_client_err!("DefaultMQProducerImpl is not initialized, call start() first"))
    }

    async fn dispatch_to_queue(
        &self,
        msg: Outgoing,
        queue: MessageQueue,
        callback: Option<ArcSendCallback>,
    ) -> crate::ClientResult<Option<SendResult>> {
        match msg {
            Outgoing::Single(single) if self.get_auto_batch() => {
                self.send_by_accumulator(single, Some(queue), callback).await
            }
            outgoing => self.send_direct(outgoing, Some(queue), callback).await,
        }
    }

    pub async fn send_direct<M>(
        &self,
        msg: M,
        mq: Option<MessageQueue>,
        send_callback: Option<ArcSendCallback>,
    ) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let producer = self.get_impl()?;
        let msg = msg.into();

        if send_callback.is_none() {
            if let Some(mq) = mq {
                producer.sync_send_with_message_queue(msg, mq).await
            } else {
                producer.send(msg).await
            }
        } else if let Some(mq) = mq {
            producer
                .async_send_with_message_queue_callback(msg, mq, send_callback)
                .await?;
            Ok(None)
        } else {
            producer.async_send_with_callback(msg, send_callback).await?;
            Ok(None)
        }
    }

    pub async fn send_by_accumulator(
        &self,
        mut msg: Message,
        mq: Option<MessageQueue>,
        send_callback: Option<ArcSendCallback>,
    ) -> crate::ClientResult<Option<SendResult>> {
        let producer_config = self.producer_config_snapshot();
        // Validate the final child, including its generated ID, before reserving batch capacity.
        ensure_client_id(&mut msg)?;
        Validators::check_message(&msg, &producer_config)?;
        if let Some(accumulator) = producer_config.produce_accumulator.as_ref() {
            if let Some(size) = self.batch_member_size(&msg, producer_config.max_message_size()) {
                if accumulator.try_add_message(&msg) {
                    return accumulator.send(msg, mq, send_callback, self, size).await;
                }
            }
        }
        self.send_direct(msg, mq, send_callback).await
    }

    fn batch_member_size(&self, msg: &Message, max_message_size: u32) -> Option<BatchMemberSize> {
        // delay message do not support batch processing
        if msg.delay_time_level() > 0
            || msg.properties().delay_time_ms().unwrap_or(0) > 0
            || msg.properties().delay_time_sec().unwrap_or(0) > 0
            || msg.properties().deliver_time_ms().unwrap_or(0) > 0
        {
            return None;
        }
        // retry message do not support batch processing
        if msg.topic().starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
            return None;
        }
        // Replies need the Broker's reply opcode. Prepared messages need the transaction
        // flag on their own request. A batch request cannot express either operation.
        if msg.property(MessageConst::PROPERTY_MESSAGE_TYPE) == Some(mix_all::REPLY_MESSAGE_FLAG)
            || msg
                .property(MessageConst::PROPERTY_TRANSACTION_PREPARED)
                .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            return None;
        }
        if msg.properties().get(MessageConst::PROPERTY_PRODUCER_GROUP).is_some() {
            return None;
        }
        let config = self.client_config.snapshot();
        BatchMemberSize::for_message(msg, max_message_size, config.resolved_namespace().as_deref())
    }
}

impl DefaultMQProducer {
    #[inline]
    pub fn with_namespace(&self, resource: impl Into<CheetahString>) -> CheetahString {
        let resource = resource.into();
        let client_config = self.client_config.snapshot();
        let namespace = client_config.resolved_namespace().unwrap_or_default();
        if namespace.is_empty() || NamespaceUtil::is_already_with_namespace(resource.as_str(), namespace.as_str()) {
            return resource;
        }
        NamespaceUtil::wrap_namespace(namespace, resource)
    }

    fn prepare_trace_dispatcher(&self, default_mqproducer_impl: &DefaultMQProducerImpl) -> Option<ArcTraceDispatcher> {
        let client_config = self.client_config.snapshot();
        let (dispatcher, rpc_hook) = self.producer_config.update(|producer_config| {
            let dispatcher = match producer_config.trace_dispatcher.clone() {
                Some(dispatcher) => dispatcher,
                None if client_config.enable_trace => {
                    let trace_topic = client_config
                        .trace_topic
                        .as_ref()
                        .map(|topic| topic.as_str())
                        .unwrap_or_default();
                    let dispatcher = AsyncTraceDispatcher::new(
                        default_mqproducer_impl
                            .client_runtime()
                            .expect("public producer implementation must retain its explicit ClientRuntime"),
                        producer_config.producer_group.as_str(),
                        Type::Produce,
                        client_config.trace_msg_batch_num,
                        trace_topic,
                        producer_config.rpc_hook.clone(),
                    );
                    Arc::new(dispatcher)
                }
                None => return None,
            };

            producer_config.trace_dispatcher = Some(dispatcher.clone());
            let recall_trace_hook: Arc<dyn RPCHook> = Arc::new(DefaultRecallMessageTraceHook::new(dispatcher.clone()));
            let rpc_hook = match producer_config.rpc_hook.clone() {
                Some(existing_hook) => CompositeRPCHook::chain(existing_hook, recall_trace_hook),
                None => recall_trace_hook,
            };
            producer_config.rpc_hook = Some(rpc_hook.clone());
            Some((dispatcher, rpc_hook))
        })?;

        if let Some(async_dispatcher) = dispatcher.as_any().downcast_ref::<AsyncTraceDispatcher>() {
            async_dispatcher.set_namespace_v2(client_config.namespace_v2.clone());
            async_dispatcher.set_use_tls(client_config.use_tls);
        }

        default_mqproducer_impl.register_send_message_hook(Arc::new(SendMessageTraceHookImpl::new(dispatcher.clone())));
        default_mqproducer_impl
            .register_end_transaction_hook(Arc::new(EndTransactionTraceHookImpl::new(dispatcher.clone())));
        default_mqproducer_impl.set_rpc_hook(rpc_hook);
        self.sync_producer_config_to_impl();

        Some(dispatcher)
    }
}

impl MessageProducer for DefaultMQProducer {
    async fn start(&mut self) -> crate::ClientResult<()> {
        let producer_group_clone = self.producer_config.snapshot().producer_group.clone();
        let producer_group = self.with_namespace(&producer_group_clone);
        self.set_producer_group(producer_group);
        if self.auto_batch() {
            self.ensure_produce_accumulator()?;
        }
        let default_mqproducer_impl = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?;

        let trace_dispatcher_to_start = self.prepare_trace_dispatcher(default_mqproducer_impl);

        default_mqproducer_impl.start().await?;
        if let Some(dispatcher) = trace_dispatcher_to_start.as_ref() {
            if let Some(async_dispatcher) = dispatcher.as_any().downcast_ref::<AsyncTraceDispatcher>() {
                async_dispatcher.set_client_host(default_mqproducer_impl.client_id());
            }
        }
        let producer_config = self.producer_config.snapshot();
        if let Some(ref produce_accumulator) = producer_config.produce_accumulator {
            if let Err(error) = produce_accumulator.start() {
                produce_accumulator.shutdown_async().await;
                if let Err(cleanup_error) = default_mqproducer_impl
                    .shutdown_after_partial_start_with_factory(true)
                    .await
                {
                    error!(%cleanup_error, "Producer shutdown after accumulator startup failed");
                }
                return Err(error);
            }
        }
        if let Some(dispatcher) = trace_dispatcher_to_start {
            let client_config = self.client_config.snapshot();
            let name_server_addr = client_config
                .namesrv_addr
                .as_ref()
                .map(|addr| addr.as_str())
                .unwrap_or_default();
            if let Err(error) = dispatcher.start(name_server_addr, client_config.access_channel) {
                tracing::warn!("trace dispatcher start failed: {}", error);
            }
        }
        Ok(())
    }

    async fn shutdown(&mut self) {
        if let Some(ref default_mqproducer_impl) = self.default_mqproducer_impl {
            if let Err(e) = default_mqproducer_impl.shutdown().await {
                error!("DefaultMQProducerImpl shutdown error: {:?}", e);
            }
        }

        let producer_config = self.producer_config.snapshot();
        if let Some(ref produce_accumulator) = producer_config.produce_accumulator {
            produce_accumulator.shutdown_async().await;
        }

        if let Some(ref trace_dispatcher) = producer_config.trace_dispatcher {
            if let Some(async_dispatcher) = trace_dispatcher.as_any().downcast_ref::<AsyncTraceDispatcher>() {
                async_dispatcher.shutdown_async().await;
            } else {
                trace_dispatcher.shutdown();
            }
        }
    }

    async fn fetch_publish_message_queues(&mut self, topic: &str) -> crate::ClientResult<Vec<MessageQueue>> {
        let topic = self.with_namespace(topic);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .fetch_publish_message_queues(topic.as_ref())
            .await
    }

    async fn create_topic(
        &mut self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
        attributes: HashMap<String, String>,
    ) -> crate::ClientResult<()> {
        self.create_topic_with_flag(key, new_topic, queue_num, 0, attributes)
            .await
    }

    async fn create_topic_with_flag(
        &mut self,
        key: &str,
        new_topic: &str,
        queue_num: i32,
        topic_sys_flag: i32,
        attributes: HashMap<String, String>,
    ) -> crate::ClientResult<()> {
        let new_topic = self.with_namespace(new_topic);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .create_topic(key, new_topic.as_str(), queue_num, topic_sys_flag, attributes)
            .await
    }

    async fn search_offset(&mut self, mq: &MessageQueue, timestamp: u64) -> crate::ClientResult<i64> {
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .search_offset(mq, timestamp)
            .await
    }

    async fn max_offset(&mut self, mq: &MessageQueue) -> crate::ClientResult<i64> {
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .max_offset(mq)
            .await
    }

    async fn min_offset(&mut self, mq: &MessageQueue) -> crate::ClientResult<i64> {
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .min_offset(mq)
            .await
    }

    async fn earliest_msg_store_time(&mut self, mq: &MessageQueue) -> crate::ClientResult<i64> {
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .earliest_msg_store_time(mq)
            .await
    }

    async fn query_message(
        &mut self,
        topic: &str,
        key: &str,
        max_num: i32,
        begin: u64,
        end: u64,
    ) -> crate::ClientResult<QueryResult> {
        let topic = self.with_namespace(topic);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .query_message(topic.as_str(), key, max_num, begin, end)
            .await
    }

    async fn view_message(&mut self, topic: &str, msg_id: &str) -> crate::ClientResult<StoredMessage> {
        let view_result = {
            let producer_impl = self
                .default_mqproducer_impl
                .as_ref()
                .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?;
            producer_impl.view_message(topic, msg_id).await
        };
        match view_result {
            Ok(message) => Ok(message),
            Err(_) => {
                let topic = self.with_namespace(topic);
                self.default_mqproducer_impl
                    .as_ref()
                    .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
                    .query_message_by_uniq_key(topic.as_str(), msg_id)
                    .await
            }
        }
    }

    async fn send<M>(&self, msg: M) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        match msg {
            Outgoing::Single(single) if self.get_auto_batch() => self.send_by_accumulator(single, None, None).await,
            msg => {
                let timeout = self.send_msg_timeout() as u64;
                self.default_mqproducer_impl
                    .as_ref()
                    .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
                    .send_with_timeout(msg, timeout)
                    .await
            }
        }
    }

    async fn send_with_timeout<M>(&self, msg: M, timeout: u64) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_with_timeout(msg, timeout)
            .await
    }

    async fn send_with_callback<M, F>(&self, msg: M, send_callback: F) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let msg = self.with_namespace_outgoing(msg);
        let send_callback_inner = Arc::new(send_callback);
        let result = match msg {
            Outgoing::Single(single) if self.get_auto_batch() => {
                self.send_by_accumulator(single, None, Some(send_callback_inner.clone()))
                    .await
            }
            msg => {
                let timeout = self.send_msg_timeout() as u64;
                self.default_mqproducer_impl
                    .as_ref()
                    .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
                    .async_send_with_callback_timeout(msg, Some(send_callback_inner.clone()), timeout)
                    .await
                    .map(|()| None)
            }
        };
        if let Err(err) = result {
            send_callback_inner(None, Some(&err));
        }
        Ok(())
    }

    async fn send_with_callback_timeout<F, M>(&self, msg: M, send_callback: F, timeout: u64) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .async_send_with_callback_timeout(msg, Some(Arc::new(send_callback)), timeout)
            .await?;
        Ok(())
    }

    async fn send_oneway<M>(&self, msg: M) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_oneway(msg)
            .await?;
        Ok(())
    }

    async fn send_to_queue<M>(&self, msg: M, mq: MessageQueue) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.dispatch_to_queue(msg, mq, None).await
    }

    async fn send_to_queue_with_timeout<M>(
        &self,
        msg: M,
        mq: MessageQueue,
        timeout: u64,
    ) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .sync_send_with_message_queue_timeout(msg, mq, timeout)
            .await
    }

    async fn send_to_queue_with_callback<M, F>(
        &self,
        msg: M,
        mq: MessageQueue,
        send_callback: F,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);

        self.dispatch_to_queue(msg, mq, Some(Arc::new(send_callback))).await?;

        Ok(())
    }

    async fn send_to_queue_with_callback_timeout<M, F>(
        &self,
        msg: M,
        mq: MessageQueue,
        send_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .async_send_batch_to_queue_with_callback_timeout(msg, mq, Some(Arc::new(send_callback)), timeout)
            .await
    }

    async fn send_oneway_to_queue<M>(&self, msg: M, mq: MessageQueue) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_oneway_with_message_queue(msg, mq)
            .await?;
        Ok(())
    }

    async fn send_with_selector<M, S, T>(&self, msg: M, selector: S, arg: T) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync,
        T: Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .invoke_message_queue_selector(msg.message(), selector, &arg, self.send_msg_timeout() as u64)
            .await?;
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.dispatch_to_queue(msg, mq, None).await
    }

    async fn send_with_selector_timeout<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
        timeout: u64,
    ) -> crate::ClientResult<Option<SendResult>>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync,
        T: Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_with_selector_timeout(msg, selector, arg, timeout)
            .await
    }

    async fn send_with_selector_callback<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
        send_callback: Option<ArcSendCallback>,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync,
        T: Send + Sync,
    {
        let msg = self.with_namespace_outgoing(msg);
        let mq = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .invoke_message_queue_selector(msg.message(), selector, &arg, self.send_msg_timeout() as u64)
            .await?;
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.dispatch_to_queue(msg, mq, send_callback).await?;
        Ok(())
    }

    async fn send_with_selector_callback_timeout<M, S, T>(
        &self,
        msg: M,
        selector: S,
        arg: T,
        send_callback: Option<ArcSendCallback>,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        let msg = self.with_namespace_outgoing(msg);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_with_selector_callback_timeout(msg, selector, arg, send_callback, timeout)
            .await
    }

    async fn send_oneway_with_selector<M, S, T>(&self, msg: M, selector: S, arg: T) -> crate::ClientResult<()>
    where
        M: Into<Outgoing> + Send + Sync,
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        let msg = self.with_namespace_outgoing(msg);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_oneway_with_selector(msg, selector, arg)
            .await
    }

    async fn send_message_in_transaction<T>(
        &self,
        _msg: Message,
        _arg: Option<T>,
    ) -> crate::ClientResult<TransactionSendResult>
    where
        T: std::any::Any + Sync + Send,
    {
        Err(crate::mq_client_err!(
            "sendMessageInTransaction not implement, please use TransactionMQProducer class"
        ))
    }

    async fn send_batch(&self, msgs: Vec<Message>) -> crate::ClientResult<SendResult> {
        let batch = self.batch(msgs)?;
        let result = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send(batch)
            .await?;
        result.ok_or_else(|| crate::mq_client_err!("Synchronous batch send completed without SendResult"))
    }

    async fn send_batch_with_timeout(&self, msgs: Vec<Message>, timeout: u64) -> crate::ClientResult<SendResult> {
        let batch = self.batch(msgs)?;
        let result = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .send_with_timeout(batch, timeout)
            .await?;
        result.ok_or_else(|| crate::mq_client_err!("Synchronous batch send completed without SendResult"))
    }

    async fn send_batch_to_queue(&self, msgs: Vec<Message>, mq: MessageQueue) -> crate::ClientResult<SendResult> {
        let batch = self.batch(msgs)?;
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        let result = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .sync_send_with_message_queue(batch, mq)
            .await?;
        result.ok_or_else(|| crate::mq_client_err!("Synchronous batch send completed without SendResult"))
    }

    async fn send_batch_to_queue_with_timeout(
        &self,
        msgs: Vec<Message>,
        mq: MessageQueue,
        timeout: u64,
    ) -> crate::ClientResult<SendResult> {
        let batch = self.batch(msgs)?;
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        let result = self
            .default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .sync_send_with_message_queue_timeout(batch, mq, timeout)
            .await?;
        result.ok_or_else(|| crate::mq_client_err!("Synchronous batch send completed without SendResult"))
    }

    async fn send_batch_with_callback<F>(&self, msgs: Vec<Message>, f: F) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let batch = self.batch(msgs)?;
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| crate::ClientError::not_initialized("DefaultMQProducerImpl is not initialized"))?
            .async_send_with_callback(batch, Some(Arc::new(f)))
            .await?;
        Ok(())
    }

    async fn send_batch_with_callback_timeout<F>(
        &self,
        msgs: Vec<Message>,
        f: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let batch = self.batch(msgs)?;
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| crate::ClientError::not_initialized("DefaultMQProducerImpl is not initialized"))?
            .async_send_with_callback_timeout(batch, Some(Arc::new(f)), timeout)
            .await?;
        Ok(())
    }

    async fn send_batch_to_queue_with_callback<F>(
        &self,
        msgs: Vec<Message>,
        mq: MessageQueue,
        f: F,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let batch = self.batch(msgs)?;
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| crate::ClientError::not_initialized("DefaultMQProducerImpl is not initialized"))?
            .async_send_with_message_queue_callback(batch, mq, Some(Arc::new(f)))
            .await
    }

    async fn send_batch_to_queue_with_callback_timeout<F>(
        &self,
        msgs: Vec<Message>,
        mq: MessageQueue,
        f: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&SendResult>, Option<&ClientError>) + Send + Sync + 'static,
    {
        let batch = self.batch(msgs)?;
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .async_send_batch_to_queue_with_callback_timeout(batch, mq, Some(Arc::new(f)), timeout)
            .await
    }

    async fn request(&self, mut msg: Message, timeout: u64) -> crate::ClientResult<Box<StoredMessage>> {
        msg.set_topic(self.with_namespace(msg.topic()));
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .request(msg, timeout)
            .await
    }

    async fn request_with_callback<F>(
        &self,
        mut msg: Message,
        request_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&StoredMessage>, Option<&crate::ClientError>) + Send + Sync + 'static,
    {
        msg.set_topic(self.with_namespace(msg.topic()));
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| crate::ClientError::not_initialized("DefaultMQProducerImpl is not initialized"))?
            .request_with_callback(msg, Arc::new(request_callback), timeout)
            .await
    }

    async fn request_with_selector<S, T>(
        &self,
        mut msg: Message,
        selector: S,
        arg: T,
        timeout: u64,
    ) -> crate::ClientResult<Box<StoredMessage>>
    where
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        msg.set_topic(self.with_namespace(msg.topic()));
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| crate::ClientError::not_initialized("DefaultMQProducerImpl is not initialized"))?
            .request_with_selector(msg, selector, arg, timeout)
            .await
    }

    async fn request_with_selector_callback<S, T, F>(
        &self,
        mut msg: Message,
        selector: S,
        arg: T,
        request_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        S: Fn(&[MessageQueue], &Message, &T) -> Option<MessageQueue> + Send + Sync + 'static,
        F: Fn(Option<&StoredMessage>, Option<&crate::ClientError>) + Send + Sync + 'static,
        T: Send + Sync + 'static,
    {
        msg.set_topic(self.with_namespace(msg.topic()));
        self.default_mqproducer_impl
            .as_ref()
            .ok_or_else(|| crate::ClientError::not_initialized("DefaultMQProducerImpl is not initialized"))?
            .request_with_selector_callback(msg, selector, arg, Arc::new(request_callback), timeout)
            .await
    }

    async fn request_to_queue(
        &self,
        mut msg: Message,
        mq: MessageQueue,
        timeout: u64,
    ) -> crate::ClientResult<Box<StoredMessage>> {
        msg.set_topic(self.with_namespace(msg.topic()));
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .request_to_queue(msg, mq, timeout)
            .await
    }

    async fn request_to_queue_with_callback<F>(
        &self,
        mut msg: Message,
        mq: MessageQueue,
        request_callback: F,
        timeout: u64,
    ) -> crate::ClientResult<()>
    where
        F: Fn(Option<&StoredMessage>, Option<&crate::ClientError>) + Send + Sync + 'static,
    {
        msg.set_topic(self.with_namespace(msg.topic()));
        let mq = self.client_config.snapshot().queue_with_resolved_namespace(mq);
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .request_to_queue_with_callback(msg, mq, Arc::new(request_callback), timeout)
            .await
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }

    async fn recall_message(
        &self,
        topic: impl Into<CheetahString>,
        recall_handle: impl Into<CheetahString>,
    ) -> crate::ClientResult<String> {
        self.default_mqproducer_impl
            .as_ref()
            .ok_or(ClientError::not_initialized("DefaultMQProducerImpl not initialized"))?
            .recall_message(topic, recall_handle)
            .await
    }
}

#[cfg(test)]
mod facade_tests {
    use rocketmq_model::message::StoredMessage;
    use std::sync::Arc;

    use crate::ClientError;
    use crate::ClientResult;
    use bytes::Bytes;
    use rocketmq_model::common::message::message_queue::MessageQueue;
    use rocketmq_model::message::Message;

    use super::DefaultMQProducer;
    use super::ProducerConfig;
    use super::StableConfig;
    use crate::base::client_config::ClientConfig;
    use crate::producer::message_producer::MessageProducer;
    use crate::producer::send_result::SendResult;

    fn test_runtime() -> Arc<crate::runtime::ClientRuntime> {
        crate::runtime::test_client_runtime("default-producer-facade-test")
    }

    fn unstarted_producer() -> DefaultMQProducer {
        DefaultMQProducer {
            session: None,
            client_config: StableConfig::new(ClientConfig::default()),
            producer_config: StableConfig::new(ProducerConfig::default()),
            default_mqproducer_impl: None,
        }
    }

    #[test]
    fn cloned_facades_share_standard_impl_root_without_self_cycle() {
        let producer = DefaultMQProducer::builder(test_runtime())
            .producer_group("facade_standard_arc_root")
            .build();
        let producer_clone = producer.clone();
        let root = producer
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should be initialized")
            .clone();
        let weak = Arc::downgrade(&root);

        assert!(Arc::ptr_eq(
            producer
                .default_mqproducer_impl
                .as_ref()
                .expect("producer impl should be initialized"),
            producer_clone
                .default_mqproducer_impl
                .as_ref()
                .expect("cloned producer impl should be initialized"),
        ));

        drop(root);
        drop(producer);
        assert!(weak.upgrade().is_some(), "the cloned facade should keep the root alive");

        drop(producer_clone);
        assert!(
            weak.upgrade().is_none(),
            "the standard weak self reference must not form a cycle"
        );
    }

    #[test]
    fn cloned_facades_publish_updates_from_the_latest_shared_config_generation() {
        let mut first = DefaultMQProducer::builder(test_runtime())
            .producer_group("facade_shared_config")
            .build();
        let mut second = first.clone();

        first.set_send_msg_timeout(4_321);
        second.set_retry_times_when_send_failed(5);
        first.set_latency_max(vec![10, 20, 30]);

        assert_eq!(first.get_retry_times_when_send_failed(), 5);
        assert_eq!(second.get_send_msg_timeout(), 4_321);
        assert_eq!(second.latency_max(), &[10, 20, 30]);

        let producer_impl = first
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should be initialized");
        let impl_config = producer_impl.producer_config();
        assert_eq!(impl_config.send_msg_timeout(), 4_321);
        assert_eq!(impl_config.retry_times_when_send_failed(), 5);
        assert_eq!(producer_impl.latency_max(), &[10, 20, 30]);
    }

    #[test]
    fn borrowed_config_generation_remains_valid_after_clone_updates() {
        let first = DefaultMQProducer::builder(test_runtime())
            .producer_group("facade_stable_borrow")
            .build();
        let mut second = first.clone();
        let original_latency = first.latency_max();

        for latency in 1..=128 {
            second.set_latency_max(vec![latency]);
        }

        assert_eq!(
            original_latency,
            crate::latency::mq_fault_strategy::MQFaultStrategy::DEFAULT_LATENCY_MAX
        );
        assert_eq!(first.latency_max(), &[128]);
    }

    #[test]
    fn high_frequency_snapshot_updates_publish_only_the_current_generation() {
        let config = StableConfig::new(0_u64);
        let original = config.snapshot();

        for value in 1..=10_000 {
            config.replace(value);
            assert_eq!(*config.snapshot(), value);
        }

        assert_eq!(*original, 0);
        assert_eq!(*config.snapshot(), 10_000);
    }

    fn message() -> Message {
        Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"facade"))
            .build_unchecked()
    }

    fn queue() -> MessageQueue {
        MessageQueue::from_parts("test-topic", "broker-a", 0)
    }

    fn test_send_callback(_result: Option<&SendResult>, _err: Option<&ClientError>) {}

    fn test_request_callback(_msg: Option<&StoredMessage>, _err: Option<&crate::ClientError>) {}

    fn test_selector(_queues: &[MessageQueue], _msg: &Message, _arg: &i32) -> Option<MessageQueue> {
        None
    }

    fn assert_not_initialized<T>(result: ClientResult<T>) {
        match result {
            Err(error) => assert!(
                error.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED),
                "unexpected error: {error:?}"
            ),
            Ok(_) => panic!("expected producer facade to require a started implementation"),
        }
    }

    fn assert_shared_borrow_contract_rejects<T>(result: ClientResult<T>) {
        assert!(
            result.is_err(),
            "expected shared-borrow MessageProducer method to reject an unstarted producer"
        );
    }

    #[tokio::test]
    async fn default_mq_producer_exposes_modern_java_send_facade_methods_without_trait_import() {
        assert_not_initialized(unstarted_producer().send(message()).await);
        assert_not_initialized(unstarted_producer().send_with_timeout(message(), 1000).await);
        assert_not_initialized(
            unstarted_producer()
                .send_to_queue_with_timeout(message(), queue(), 1000)
                .await,
        );
        assert_not_initialized(unstarted_producer().send_oneway_to_queue(message(), queue()).await);

        let selector = |_queues: &[MessageQueue], _msg: &Message, _arg: &i32| -> Option<MessageQueue> { None };
        assert_not_initialized(
            unstarted_producer()
                .send_with_selector_timeout(message(), selector, 1, 1000)
                .await,
        );

        let callback = |_result: Option<&SendResult>, _err: Option<&ClientError>| {};
        assert_not_initialized(
            unstarted_producer()
                .send_batch_to_queue_with_callback_timeout(vec![message()], queue(), callback, 1000)
                .await,
        );
    }

    #[tokio::test]
    async fn default_mq_producer_satisfies_shared_borrow_message_producer_send_contract() {
        let producer = unstarted_producer();

        assert_shared_borrow_contract_rejects(MessageProducer::send(&producer, message()).await);
        assert_shared_borrow_contract_rejects(MessageProducer::send_with_timeout(&producer, message(), 1000).await);
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_with_callback(&producer, message(), test_send_callback).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_with_callback_timeout(&producer, message(), test_send_callback, 1000).await,
        );
        assert_shared_borrow_contract_rejects(MessageProducer::send_oneway(&producer, message()).await);
        assert_shared_borrow_contract_rejects(MessageProducer::send_to_queue(&producer, message(), queue()).await);
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_to_queue_with_timeout(&producer, message(), queue(), 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_to_queue_with_callback(&producer, message(), queue(), test_send_callback).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_to_queue_with_callback_timeout(
                &producer,
                message(),
                queue(),
                test_send_callback,
                1000,
            )
            .await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_with_selector(&producer, message(), test_selector, 1).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_with_selector_timeout(&producer, message(), test_selector, 1, 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_with_selector_callback(
                &producer,
                message(),
                test_selector,
                1,
                Some(Arc::new(test_send_callback)),
            )
            .await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_with_selector_callback_timeout(
                &producer,
                message(),
                test_selector,
                1,
                Some(Arc::new(test_send_callback)),
                1000,
            )
            .await,
        );
        assert_shared_borrow_contract_rejects(MessageProducer::send_batch(&producer, vec![message()]).await);
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_with_timeout(&producer, vec![message()], 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_with_callback(&producer, vec![message()], test_send_callback).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_with_callback_timeout(&producer, vec![message()], test_send_callback, 1000)
                .await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_to_queue(&producer, vec![message()], queue()).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_to_queue_with_timeout(&producer, vec![message()], queue(), 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_to_queue_with_callback(&producer, vec![message()], queue(), test_send_callback)
                .await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::send_batch_to_queue_with_callback_timeout(
                &producer,
                vec![message()],
                queue(),
                test_send_callback,
                1000,
            )
            .await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::recall_message(&producer, "test-topic", "recall-handle-123").await,
        );
    }

    #[tokio::test]
    async fn default_mq_producer_satisfies_shared_borrow_message_producer_request_contract() {
        let producer = unstarted_producer();

        assert_shared_borrow_contract_rejects(MessageProducer::request(&producer, message(), 1000).await);
        assert_shared_borrow_contract_rejects(
            MessageProducer::request_with_callback(&producer, message(), test_request_callback, 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::request_with_selector(&producer, message(), test_selector, 1, 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::request_with_selector_callback(
                &producer,
                message(),
                test_selector,
                1,
                test_request_callback,
                1000,
            )
            .await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::request_to_queue(&producer, message(), queue(), 1000).await,
        );
        assert_shared_borrow_contract_rejects(
            MessageProducer::request_to_queue_with_callback(&producer, message(), queue(), test_request_callback, 1000)
                .await,
        );
    }

    #[tokio::test]
    async fn default_mq_producer_exposes_modern_java_request_facade_methods_without_trait_import() {
        let request_callback = |_msg: Option<&StoredMessage>, _err: Option<&crate::ClientError>| {};
        assert_not_initialized(
            unstarted_producer()
                .request_with_callback(message(), request_callback, 1000)
                .await,
        );

        let selector = |_queues: &[MessageQueue], _msg: &Message, _arg: &i32| -> Option<MessageQueue> { None };
        assert_not_initialized(
            unstarted_producer()
                .request_with_selector(message(), selector, 1, 1000)
                .await,
        );

        assert_not_initialized(unstarted_producer().request_to_queue(message(), queue(), 1000).await);

        let request_callback = |_msg: Option<&StoredMessage>, _err: Option<&crate::ClientError>| {};
        assert_not_initialized(
            unstarted_producer()
                .request_to_queue_with_callback(message(), queue(), request_callback, 1000)
                .await,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::error_assertions::assert_invalid_argument;
    use crate::test_support::error_assertions::client_exception;
    use crate::ClientResult;
    use bytes::Bytes;
    use rocketmq_model::message::Message;

    fn test_runtime() -> Arc<ClientRuntime> {
        crate::runtime::test_client_runtime("default-producer-test")
    }
    #[tokio::test]
    async fn request_with_callback_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder().topic("test-topic").empty_body().build_unchecked();
        let callback = |_msg: Option<&StoredMessage>, _err: Option<&crate::ClientError>| {
            // no-op
        };
        let result = producer.request_with_callback(msg, callback, 1000).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[tokio::test]
    async fn request_with_selector_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder().topic("test-topic").empty_body().build_unchecked();
        let selector = |_queues: &[MessageQueue], _msg: &Message, _arg: &i32| -> Option<MessageQueue> { None };
        let result = producer.request_with_selector(msg, selector, 1, 1000).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[tokio::test]
    async fn request_with_selector_callback_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder().topic("test-topic").empty_body().build_unchecked();
        let selector = |_queues: &[MessageQueue], _msg: &Message, _arg: &i32| -> Option<MessageQueue> { None };
        let callback = |_msg: Option<&StoredMessage>, _err: Option<&crate::ClientError>| {
            // no-op
        };
        let result = producer
            .request_with_selector_callback(msg, selector, 1, callback, 1000)
            .await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[tokio::test]
    async fn send_batch_with_callback_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"Hello world"))
            .build_unchecked();
        let callback = |_msg: Option<&SendResult>, _err: Option<&ClientError>| {
            // no-op
        };
        let result: ClientResult<()> = producer.send_batch_with_callback(vec![msg], callback).await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[tokio::test]
    async fn send_batch_delay_millis_returns_java_compatible_batch_error_before_start_check() {
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg1 = Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"Hello world"))
            .build_unchecked();
        let msg2 = Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"Delayed"))
            .delay_millis(1000)
            .build_unchecked();

        let result = producer.send_batch(vec![msg1, msg2]).await;

        let err = result.expect_err("delayed batch message should be rejected before send");
        assert_invalid_argument(&err);
    }

    #[tokio::test]
    async fn default_producer_transaction_send_returns_java_compatible_error() {
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"transaction"))
            .build_unchecked();

        let result = producer.send_message_in_transaction(msg, Option::<()>::None).await;

        let err = result.expect_err("DefaultMQProducer should reject transaction sends");
        assert!(
            client_exception(&err)
                .to_string()
                .contains("sendMessageInTransaction not implement, please use TransactionMQProducer class"),
            "unexpected error message: {err}"
        );
    }

    #[tokio::test]
    async fn send_batch_with_callback_timeout_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"Hello world"))
            .build_unchecked();
        let callback = |_msg: Option<&SendResult>, _err: Option<&ClientError>| {
            // no-op
        };
        let result: ClientResult<()> = producer
            .send_batch_with_callback_timeout(vec![msg], callback, 1000)
            .await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[tokio::test]
    async fn send_batch_to_queue_with_callback_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };
        let msg = Message::builder()
            .topic("test-topic")
            .body(Bytes::from_static(b"Hello world"))
            .build_unchecked();
        let callback = |_msg: Option<&SendResult>, _err: Option<&ClientError>| {
            // no-op
        };
        let mq = MessageQueue::new();
        let result: ClientResult<()> = producer
            .send_batch_to_queue_with_callback(vec![msg], mq, callback)
            .await;
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[tokio::test]
    async fn recall_message_not_initialized() {
        // Arrange
        let producer = DefaultMQProducer {
            session: None,
            client_config: Default::default(),
            producer_config: Default::default(),
            default_mqproducer_impl: None,
        };

        // Act
        let result = producer.recall_message("test-topic", "recall-handle-123").await;

        // Assert
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.is(&rocketmq_error::CORE_LIFECYCLE_NOT_INITIALIZED));
    }

    #[test]
    fn trace_dispatcher_uses_configured_batch_num_like_java() {
        let mut client_config = ClientConfig::default();
        client_config.set_enable_trace(true);
        client_config.set_trace_msg_batch_num(7);
        let producer = DefaultMQProducer::builder(test_runtime())
            .client_config(client_config)
            .producer_group("producer_trace_batch_group")
            .build();
        let dispatcher = {
            let default_mqproducer_impl = producer
                .default_mqproducer_impl
                .as_ref()
                .expect("producer impl should exist");
            producer
                .prepare_trace_dispatcher(default_mqproducer_impl)
                .expect("trace dispatcher should be created")
        };

        let async_dispatcher = dispatcher
            .as_any()
            .downcast_ref::<AsyncTraceDispatcher>()
            .expect("default trace dispatcher should be AsyncTraceDispatcher");
        assert_eq!(async_dispatcher.batch_num(), 7);
    }

    #[test]
    fn disabled_trace_configuration_installs_no_dispatcher_or_send_trace_hooks() {
        let producer = DefaultMQProducer::builder(test_runtime())
            .client_config(ClientConfig::default())
            .producer_group("producer_trace_disabled_group")
            .build();
        let implementation = producer.default_mqproducer_impl.as_ref().unwrap();
        assert!(producer.prepare_trace_dispatcher(implementation).is_none());
        assert!(producer.trace_dispatcher().is_none());
    }

    #[test]
    fn producer_use_tls_facade_updates_impl_and_trace_dispatcher_like_java_client_config() {
        let mut producer = DefaultMQProducer::builder(test_runtime())
            .producer_group("producer_tls_group")
            .build();
        let dispatcher = Arc::new(AsyncTraceDispatcher::new(
            test_runtime(),
            "producer_tls_group",
            Type::Produce,
            1,
            "",
            None,
        ));
        producer.set_trace_dispatcher(dispatcher.clone());

        assert!(!producer.is_use_tls());
        assert!(!dispatcher.is_use_tls());
        assert!(!producer
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should exist")
            .is_use_tls());

        producer.set_use_tls(true);

        assert!(producer.is_use_tls());
        assert!(producer.client_config_snapshot().is_use_tls());
        assert!(dispatcher.is_use_tls());
        assert!(producer
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should exist")
            .is_use_tls());
    }

    #[test]
    fn producer_builder_use_tls_initializes_facade_and_impl_config() {
        let producer = DefaultMQProducer::builder(test_runtime())
            .producer_group("producer_tls_builder_group")
            .use_tls(true)
            .build();

        assert!(producer.is_use_tls());
        assert!(producer
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should exist")
            .is_use_tls());
    }

    #[test]
    fn test_builder_with_batch_fields() {
        use crate::producer::default_mq_produce_builder::DefaultMQProducerBuilder;

        let producer = DefaultMQProducerBuilder::new(test_runtime())
            .producer_group("test_group")
            .send_msg_max_timeout_per_request(5000)
            .batch_max_delay_ms(100)
            .batch_max_bytes(2 * 1024 * 1024)
            .total_batch_max_bytes(64 * 1024 * 1024)
            .build();

        assert_eq!(producer.producer_group().to_string(), "test_group");
        assert_eq!(producer.send_msg_max_timeout_per_request(), Some(5000));
        assert_eq!(producer.batch_max_delay_ms(), Some(100));
        assert_eq!(producer.batch_max_bytes(), Some(2 * 1024 * 1024));
        assert_eq!(producer.total_batch_max_bytes(), Some(64 * 1024 * 1024));
    }

    #[test]
    fn test_builder_default_batch_values() {
        use crate::producer::default_mq_produce_builder::DefaultMQProducerBuilder;

        let producer = DefaultMQProducerBuilder::new(test_runtime())
            .producer_group("test_group")
            .build();

        // Verify default values are None for batch fields
        assert_eq!(producer.send_msg_max_timeout_per_request(), None);
        assert_eq!(producer.batch_max_delay_ms(), None);
        assert_eq!(producer.batch_max_bytes(), None);
        assert_eq!(producer.total_batch_max_bytes(), None);
    }

    fn assert_producer_compressor_matches_type(producer: &DefaultMQProducer, compression_type: CompressionType) {
        let body = b"rocketmq producer compressor parity";
        let compressed = producer
            .compressor()
            .expect("producer should have compressor")
            .compress(body, producer.compress_level())
            .expect("producer compressor should compress");
        let decompressed = compression_type
            .try_decompression(&compressed)
            .expect("matching compression type should decompress producer body");

        assert_eq!(decompressed.as_ref(), body);
    }

    #[test]
    fn producer_config_invalid_env_compress_type_falls_back_to_zlib_without_panic() {
        assert_eq!(
            ProducerConfig::parse_compression_type_or_zlib("snappy"),
            CompressionType::Zlib
        );
    }

    #[test]
    fn set_compress_type_updates_compressor_like_java() {
        let mut producer = DefaultMQProducer::unbound();

        producer.set_compress_type(CompressionType::LZ4);

        assert_eq!(producer.compress_type(), CompressionType::LZ4);
        assert_producer_compressor_matches_type(&producer, CompressionType::LZ4);
    }

    #[test]
    fn builder_compress_type_updates_compressor_like_java() {
        use crate::producer::default_mq_produce_builder::DefaultMQProducerBuilder;

        let producer = DefaultMQProducerBuilder::new(test_runtime())
            .producer_group("test_group")
            .compress_type(CompressionType::Zstd)
            .build();

        assert_eq!(producer.compress_type(), CompressionType::Zstd);
        assert_producer_compressor_matches_type(&producer, CompressionType::Zstd);
    }

    #[test]
    fn auto_batching_shares_the_runtime_budget_and_isolates_each_producers_pending_messages() {
        let runtime = test_runtime();
        let mut first = DefaultMQProducer::builder(runtime.clone())
            .producer_group("first")
            .auto_batch(true)
            .batch_max_bytes(1024)
            .build();
        let mut second = DefaultMQProducer::builder(runtime)
            .producer_group("second")
            .auto_batch(true)
            .batch_max_bytes(2048)
            .build();

        first.ensure_produce_accumulator().unwrap();
        second.ensure_produce_accumulator().unwrap();
        let first_queue = first.produce_accumulator().unwrap();
        assert_eq!(first_queue.batch_max_bytes(), 1024);
        assert_eq!(second.produce_accumulator().unwrap().batch_max_bytes(), 2048);
        assert!(!Arc::ptr_eq(&first_queue, &second.produce_accumulator().unwrap()));
        first.ensure_produce_accumulator().unwrap();
        assert!(Arc::ptr_eq(&first_queue, &first.produce_accumulator().unwrap()));
    }

    #[test]
    fn manual_batch_retains_member_bodies_order_and_existing_ids_until_send_preparation() {
        let producer = DefaultMQProducer::unbound();
        let mut first = Message::builder()
            .topic("orders")
            .body_slice(b"first")
            .build_unchecked();
        first
            .properties_mut()
            .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "already-assigned")
            .unwrap();
        let second = Message::builder()
            .topic("orders")
            .body_slice(b"second")
            .build_unchecked();

        let Outgoing::Batch(batch) = producer.batch(vec![first, second]).unwrap() else {
            panic!("manual send must retain the batch request type");
        };
        assert_eq!(batch.messages.len(), 2);
        assert_eq!(batch.messages[0].body_slice(), b"first");
        assert_eq!(batch.messages[1].body_slice(), b"second");
        assert_eq!(
            batch.messages[0].properties().unique_client_msg_id(),
            Some("already-assigned")
        );
        let generated = batch.messages[1].properties().unique_client_msg_id().unwrap();
        assert!(!generated.is_empty());
        assert_ne!(generated, "already-assigned");
        assert!(batch.final_message.body().is_none());
    }

    #[test]
    fn auto_batch_reserves_capacity_only_for_ordinary_messages() {
        let mut producer = DefaultMQProducer::unbound();
        producer.set_produce_accumulator(ProduceAccumulator::new(
            crate::runtime::test_service_context("producer-accumulator-test"),
            "producer-accumulator",
        ));
        for (text, eligible) in [
            ("k\u{1}v\u{2}", true),
            ("PGROUP\u{1}g\u{2}", false),
            ("MSG_TYPE\u{1}reply\u{2}", false),
            ("TRAN_MSG\u{1}true\u{2}", false),
            ("TRAN_MSG\u{1}TrUe\u{2}", false),
            ("TRAN_MSG\u{1}TRUE\u{2}", false),
            ("TRAN_MSG\u{1}false\u{2}", true),
            ("TRAN_MSG\u{1}1\u{2}", true),
        ] {
            let mut message = Message::builder().topic("orders").body_slice(b"body").build_unchecked();
            *message.properties_mut() = rocketmq_model::message::Properties::from_text(text.into()).unwrap();
            assert_eq!(
                producer
                    .batch_member_size(&message, producer.max_message_size())
                    .is_some(),
                eligible
            );
            assert_eq!(message.properties().encoded_len(), text.len());
        }
        for (length, eligible) in [(32_000, true), (32_767, false), (32_768, false)] {
            let mut message = Message::builder().topic("orders").body_slice(b"body").build_unchecked();
            let text = format!("k\u{1}{}\u{2}", "v".repeat(length - 3));
            *message.properties_mut() = rocketmq_model::message::Properties::from_text(text.into()).unwrap();
            assert_eq!(
                producer
                    .batch_member_size(&message, producer.max_message_size())
                    .is_some(),
                eligible
            );
        }
    }

    #[tokio::test]
    async fn auto_batch_rejects_uniq_id_overflow_before_reserving_capacity() {
        let producer = DefaultMQProducer::unbound();
        let mut message = Message::builder().topic("orders").body_slice(b"body").build_unchecked();
        let text = format!("k\u{1}{}\u{2}", "v".repeat(65_530));
        *message.properties_mut() = rocketmq_model::message::Properties::from_text(text.into()).unwrap();
        let error = producer.send_by_accumulator(message, None, None).await.unwrap_err();
        assert_eq!(
            client_exception(&error).response_code(),
            rocketmq_protocol::code::response_code::ResponseCode::MessageIllegal as i32
        );
    }

    #[test]
    fn produce_accumulator_inherits_preconfigured_batch_settings_like_java_init() {
        let mut producer = DefaultMQProducer::unbound();
        producer.set_batch_max_delay_ms(25);
        producer.set_batch_max_bytes(64 * 1024);
        producer.set_total_batch_max_bytes(8 * 1024 * 1024);

        producer.set_produce_accumulator(ProduceAccumulator::new(
            crate::runtime::test_service_context("producer-accumulator-test"),
            "producer-accumulator",
        ));

        let accumulator = producer
            .produce_accumulator()
            .expect("produce accumulator should be configured");
        assert_eq!(accumulator.batch_max_delay_ms(), 25);
        assert_eq!(accumulator.batch_max_bytes(), 64 * 1024);
        assert_eq!(accumulator.total_batch_max_bytes(), 8 * 1024 * 1024);
    }

    #[test]
    fn batch_setting_updates_existing_produce_accumulator_like_java_runtime_setters() {
        let mut producer = DefaultMQProducer::unbound();
        producer.set_produce_accumulator(ProduceAccumulator::new(
            crate::runtime::test_service_context("producer-accumulator-test"),
            "producer-accumulator",
        ));

        producer.set_batch_max_delay_ms(20);
        producer.set_batch_max_bytes(128 * 1024);
        producer.set_total_batch_max_bytes(16 * 1024 * 1024);

        let accumulator = producer
            .produce_accumulator()
            .expect("produce accumulator should be configured");
        assert_eq!(accumulator.batch_max_delay_ms(), 20);
        assert_eq!(accumulator.batch_max_bytes(), 128 * 1024);
        assert_eq!(accumulator.total_batch_max_bytes(), 16 * 1024 * 1024);
    }

    #[test]
    fn backpressure_runtime_setters_sync_impl_and_clamp_like_java() {
        let mut producer = DefaultMQProducer::builder(test_runtime())
            .producer_group("backpressure_group")
            .build();

        producer.set_enable_backpressure_for_async_mode(true);
        producer.set_back_pressure_for_async_send_num(1);
        producer.set_back_pressure_for_async_send_size(128);

        assert!(producer.enable_backpressure_for_async_mode());
        assert_eq!(
            producer.back_pressure_for_async_send_num(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_NUM
        );
        assert_eq!(
            producer.get_back_pressure_for_async_send_num(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_NUM
        );
        assert_eq!(
            producer.back_pressure_for_async_send_size(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_SIZE
        );
        assert_eq!(
            producer.get_back_pressure_for_async_send_size(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_SIZE
        );

        let producer_impl = producer
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should be initialized");
        assert!(producer_impl.enable_backpressure_for_async_mode());
        assert_eq!(
            producer_impl.back_pressure_for_async_send_num(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_NUM
        );
        assert_eq!(
            producer_impl.back_pressure_for_async_send_size(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_SIZE
        );
    }

    #[test]
    fn runtime_producer_config_setters_sync_impl_like_java_facade_reference() {
        let mut producer = DefaultMQProducer::builder(test_runtime())
            .producer_group("initial_group")
            .build();

        producer.set_producer_group("updated_group");
        producer.set_send_msg_timeout(4321);
        producer.set_compress_msg_body_over_howmuch(8192);
        producer.set_max_message_size(16 * 1024 * 1024);
        producer.set_retry_times_when_send_failed(5);
        producer.set_retry_times_when_send_async_failed(6);
        producer.set_compress_type(CompressionType::LZ4);
        producer.set_compress_level(3);
        producer.add_retry_response_code(12_345);

        assert_eq!(producer.get_send_msg_timeout(), 4321);
        assert_eq!(producer.get_compress_msg_body_over_howmuch(), 8192);
        assert_eq!(producer.get_max_message_size(), 16 * 1024 * 1024);
        assert_eq!(producer.get_retry_times_when_send_failed(), 5);
        assert_eq!(producer.get_retry_times_when_send_async_failed(), 6);
        assert_eq!(producer.get_compress_level(), 3);

        let producer_impl = producer
            .default_mqproducer_impl
            .as_ref()
            .expect("producer impl should be initialized");
        let impl_config = producer_impl.producer_config();

        assert_eq!(impl_config.producer_group(), "updated_group");
        assert_eq!(impl_config.send_msg_timeout(), 4321);
        assert_eq!(impl_config.retry_times_when_send_failed(), 5);
        assert_eq!(impl_config.compress_type(), CompressionType::LZ4);
        assert!(impl_config.compressor().is_some());
        assert!(producer.retry_response_codes().contains(&12_345));
        assert!(impl_config.retry_response_codes().contains(&12_345));
    }

    #[test]
    fn producer_java_facade_accessors_sync_impl_without_panic() {
        let mut producer = DefaultMQProducer::builder(test_runtime())
            .producer_group("producer_java_facade_group")
            .build();

        assert!(producer.default_mq_producer_impl().is_some());

        producer.set_latency_max(vec![10, 20, 30]);
        producer.set_not_available_duration(vec![0, 100, 200]);
        producer.set_back_pressure_for_async_send_num_inside_adjust(1);
        producer.set_back_pressure_for_async_send_size_inside_adjust(128);

        assert_eq!(producer.latency_max(), &[10, 20, 30]);
        assert_eq!(producer.not_available_duration(), &[0, 100, 200]);
        assert_eq!(
            producer.back_pressure_for_async_send_num(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_NUM
        );
        assert_eq!(
            producer.back_pressure_for_async_send_size(),
            MIN_BACK_PRESSURE_FOR_ASYNC_SEND_SIZE
        );

        let producer_impl = producer
            .default_mq_producer_impl()
            .expect("producer impl should be initialized");
        let _impl_config = producer_impl.producer_config();
        assert_eq!(producer_impl.latency_max(), &[10, 20, 30]);
        assert_eq!(producer_impl.not_available_duration(), &[0, 100, 200]);
    }

    #[test]
    fn test_producer_config_getters_setters_batch_fields() {
        let mut producer = DefaultMQProducer::unbound();

        // Test send_msg_max_timeout_per_request
        producer.set_send_msg_max_timeout_per_request(3000);
        assert_eq!(producer.send_msg_max_timeout_per_request(), Some(3000));

        producer.set_send_msg_max_timeout_per_request_option(None);
        assert_eq!(producer.send_msg_max_timeout_per_request(), None);

        // Test batch_max_delay_ms
        producer.set_batch_max_delay_ms(50);
        assert_eq!(producer.batch_max_delay_ms(), Some(50));

        producer.set_batch_max_delay_ms_option(None);
        assert_eq!(producer.batch_max_delay_ms(), None);

        // Test batch_max_bytes
        producer.set_batch_max_bytes(4 * 1024 * 1024);
        assert_eq!(producer.batch_max_bytes(), Some(4 * 1024 * 1024));

        producer.set_batch_max_bytes_option(None);
        assert_eq!(producer.batch_max_bytes(), None);

        // Test total_batch_max_bytes
        producer.set_total_batch_max_bytes(128 * 1024 * 1024);
        assert_eq!(producer.total_batch_max_bytes(), Some(128 * 1024 * 1024));

        producer.set_total_batch_max_bytes_option(None);
        assert_eq!(producer.total_batch_max_bytes(), None);
    }

    #[test]
    fn test_producer_config_default_values_match_java() {
        let config = ProducerConfig::default();

        // Verify default values match Java
        assert_eq!(config.back_pressure_for_async_send_num, 1024); // Java default

        // Verify batch fields default to None
        assert_eq!(config.send_msg_max_timeout_per_request, None);
        assert_eq!(config.batch_max_delay_ms, None);
        assert_eq!(config.batch_max_bytes, None);
        assert_eq!(config.total_batch_max_bytes, None);
    }
}
