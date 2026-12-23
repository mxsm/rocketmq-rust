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

use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use arc_swap::ArcSwap;
use cheetah_string::CheetahString;
use dashmap::DashMap;
use rand::RngExt;
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::mq_version::RocketMqVersion;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::common::sys_flag::pull_sys_flag::PullSysFlag;
use rocketmq_model::message::StoreMeta;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_protocol::message::batch_codec::unpack_inner_batch;
use rocketmq_protocol::message::frame::{
    decode_batch_filtered_skipping_invalid, decode_batch_skipping_invalid, ReadPolicy,
};
use rocketmq_protocol::protocol::header::namesrv::topic_operation_header::TopicRequestHeader;
use rocketmq_protocol::protocol::header::pop_message_request_header::PopMessageRequestHeader;
use rocketmq_protocol::protocol::header::pull_message_request_header::PullMessageRequestHeader;
use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_transport::api::RpcRequestHeader;

use crate::consumer::consumer_impl::pull_request_ext::PullResultExt;
use crate::consumer::pop_callback::PopCallback;
use crate::consumer::pull_callback::PullCallback;
use crate::consumer::pull_status::PullStatus;
use crate::factory::mq_client_instance::MQClientInstance;
use crate::hook::filter_message_context::FilterMessageContext;
use crate::hook::filter_message_hook::FilterMessageHook;
use crate::implementation::communication_mode::CommunicationMode;
use crate::implementation::mq_client_api_impl::MQClientAPIImpl;

const POP_REQUEST_TIMEOUT_MARGIN_MILLIS: u64 = 500;

fn pop_request_timeout_millis(poll_timeout_millis: u64) -> u64 {
    poll_timeout_millis.saturating_add(POP_REQUEST_TIMEOUT_MARGIN_MILLIS)
}

fn is_inner_batch(meta: &StoreMeta) -> bool {
    let flags = meta.sys_flag.bits();
    MessageSysFlag::check(flags, MessageSysFlag::INNER_BATCH_FLAG)
        && MessageSysFlag::check(flags, MessageSysFlag::NEED_UNWRAP_FLAG)
}

fn should_filter_by_tag(subscription_data: &SubscriptionData) -> bool {
    !subscription_data.tags_set.is_empty()
        && !subscription_data.class_filter_mode
        && ExpressionType::is_tag_type(Some(subscription_data.expression_type.as_str()))
}

/// Decodes a pull response. A complete record that cannot be decoded, or an inner batch whose
/// members cannot be read, is logged and left out: the pull offset then moves past it, as the Java
/// client does, instead of the queue re-pulling the same offset forever. A broken size chain still
/// fails the whole response, since the records after the break cannot be located.
fn decode_pull_messages(
    bytes: &bytes::Bytes,
    policy: ReadPolicy,
    subscription: &SubscriptionData,
    message_queue: &MessageQueue,
) -> Result<Vec<StoredMessage>, rocketmq_protocol::message::frame::FrameError> {
    let filter_tags = should_filter_by_tag(subscription);
    let matches_tag = |properties: &rocketmq_model::message::Properties| {
        properties.tags().is_some_and(|tag| subscription.tags_set.contains(tag))
    };
    let decoded = if filter_tags || !policy.read_body {
        decode_batch_filtered_skipping_invalid(bytes, |meta, properties| {
            if is_inner_batch(meta) {
                // A metadata-only pull still needs each logical member's header and properties.
                Some(if policy.read_body {
                    policy
                } else {
                    ReadPolicy {
                        read_body: true,
                        decompress_body: true,
                        ..policy
                    }
                })
            } else {
                (!filter_tags || matches_tag(properties)).then_some(policy)
            }
        })?
    } else {
        decode_batch_skipping_invalid(bytes, policy)?
    };
    for skipped in &decoded.skipped {
        tracing::warn!(
            "skipped an undecodable message in a pull response, mq={}, record={}, queue_offset={:?}, error={}",
            message_queue,
            skipped.index,
            skipped.queue_offset,
            skipped.error
        );
    }
    let messages = decoded.messages;
    if !messages.iter().any(|msg| is_inner_batch(&msg.meta)) {
        return Ok(messages);
    }
    let mut expanded = Vec::with_capacity(messages.len());
    for msg in messages {
        if is_inner_batch(&msg.meta) {
            let children = match unpack_inner_batch(&msg) {
                Ok(children) => children,
                Err(error) => {
                    tracing::warn!(
                        "skipped an inner batch whose members cannot be decoded, mq={}, queue_offset={}, error={}",
                        message_queue,
                        msg.meta.queue_offset,
                        error
                    );
                    continue;
                }
            };
            for mut child in children {
                if !filter_tags || matches_tag(&child.properties) {
                    if !policy.read_body {
                        child.replace_body(None);
                    }
                    expanded.push(child);
                }
            }
        } else {
            expanded.push(msg);
        }
    }
    Ok(expanded)
}

pub struct PullAPIWrapper {
    client_instance: Arc<MQClientInstance>,
    consumer_group: CheetahString,
    unit_mode: AtomicBool,
    pull_from_which_node_table: Arc<DashMap<MessageQueue, AtomicU64>>,
    connect_broker_by_user: AtomicBool,
    default_broker_id: AtomicU64,
    filter_message_hook_list: ArcSwap<Vec<Arc<dyn FilterMessageHook + Send + Sync>>>,
}

impl PullAPIWrapper {
    pub fn new(mq_client_factory: Arc<MQClientInstance>, consumer_group: CheetahString, unit_mode: bool) -> Self {
        Self {
            client_instance: mq_client_factory,
            consumer_group,
            unit_mode: AtomicBool::new(unit_mode),
            pull_from_which_node_table: Arc::new(DashMap::with_capacity(64)),
            connect_broker_by_user: AtomicBool::new(false),
            default_broker_id: AtomicU64::new(mix_all::MASTER_ID),
            filter_message_hook_list: ArcSwap::from_pointee(Vec::new()),
        }
    }

    pub fn register_filter_message_hook(
        &self,
        filter_message_hook_list: Vec<Arc<dyn FilterMessageHook + Send + Sync>>,
    ) {
        self.filter_message_hook_list.store(Arc::new(filter_message_hook_list));
    }

    #[inline]
    pub fn update_pull_from_which_node(&self, mq: &MessageQueue, broker_id: u64) {
        // Every pull updates its queue's entry; a read lock and no key clone cover the usual case.
        if let Some(node) = self.pull_from_which_node_table.get(mq) {
            node.store(broker_id, std::sync::atomic::Ordering::Release);
            return;
        }
        self.pull_from_which_node_table
            .entry(mq.clone())
            .and_modify(|v| v.store(broker_id, std::sync::atomic::Ordering::Release))
            .or_insert_with(|| AtomicU64::new(broker_id));
    }

    pub fn has_hook(&self) -> bool {
        !self.filter_message_hook_list.load().is_empty()
    }

    pub fn unit_mode(&self) -> bool {
        self.unit_mode.load(Ordering::Acquire)
    }

    pub fn set_unit_mode(&self, unit_mode: bool) {
        self.unit_mode.store(unit_mode, Ordering::Release);
    }

    /// Decodes and annotates a pull result before any queue or offset update.
    ///
    /// # Errors
    ///
    /// Returns a typed client error for incomplete frames, invalid decoded bodies,
    /// or properties that cannot hold the broker's offset annotations.
    pub fn process_pull_result(
        &self,
        message_queue: &MessageQueue,
        pull_result_ext: &mut PullResultExt,
        subscription_data: &SubscriptionData,
    ) -> crate::ClientResult<()> {
        self.update_pull_from_which_node(message_queue, pull_result_ext.suggest_which_broker_id);
        if PullStatus::Found == pull_result_ext.pull_result.pull_status {
            let message_binary = pull_result_ext.message_binary.as_ref().ok_or_else(|| {
                crate::ClientError::decode_stored_message(rocketmq_protocol::message::frame::FrameError::InvalidSize)
            })?;
            if message_binary.is_empty() {
                return Err(crate::ClientError::decode_stored_message(
                    rocketmq_protocol::message::frame::FrameError::InvalidSize,
                ));
            }
            let policy = ReadPolicy {
                read_body: self.client_instance.client_config.decode_read_body,
                decompress_body: self.client_instance.client_config.decode_decompress_body,
                check_crc: false,
            };
            let mut msg_list_filter_again =
                decode_pull_messages(message_binary, policy, subscription_data, message_queue)
                    .map_err(crate::ClientError::decode_stored_message)?;
            let filter_message_hooks = self.filter_message_hook_list.load_full();
            if !filter_message_hooks.is_empty() {
                let context = FilterMessageContext {
                    consumer_group: Some(self.consumer_group.to_string()),
                    mq: Some(message_queue),
                    unit_mode: self.unit_mode(),
                    msg_list: &msg_list_filter_again,
                    ..Default::default()
                };
                for hook in filter_message_hooks.iter() {
                    hook.filter_message(&context);
                }
            }

            // Resolve batch-level constants once before iterating to avoid repeated allocations.
            let min_offset = cheetah_from_integer(pull_result_ext.pull_result.min_offset);
            let max_offset = cheetah_from_integer(pull_result_ext.pull_result.max_offset);
            for msg in &mut msg_list_filter_again {
                msg.properties
                    .set(MessageConst::PROPERTY_MIN_OFFSET, &min_offset)
                    .map_err(crate::base::validators::Validators::invalid_properties)?;
                msg.properties
                    .set(MessageConst::PROPERTY_MAX_OFFSET, &max_offset)
                    .map_err(crate::base::validators::Validators::invalid_properties)?;
                msg.meta.queue_id = message_queue.queue_id();
                if let Some(delta) = pull_result_ext.offset_delta {
                    msg.meta.queue_offset = msg.meta.queue_offset.wrapping_add(delta);
                }
            }
            pull_result_ext.pull_result.msg_found_list = Some(msg_list_filter_again);
        }
        // Release the raw binary buffer unconditionally once processing is complete.
        pull_result_ext.message_binary = None;
        Ok(())
    }

    pub fn execute_hook(&self, context: &FilterMessageContext) {
        let filter_message_hooks = self.filter_message_hook_list.load_full();
        for hook in filter_message_hooks.iter() {
            hook.filter_message(context);
        }
    }

    pub fn recalculate_pull_from_which_node(&self, mq: &MessageQueue) -> u64 {
        if self.connect_broker_by_user.load(Ordering::Acquire) {
            return self.default_broker_id.load(Ordering::Acquire);
        }

        if let Some(atomic_u64) = self.pull_from_which_node_table.get(mq) {
            atomic_u64.load(std::sync::atomic::Ordering::Acquire)
        } else {
            mix_all::MASTER_ID
        }
    }

    /// Pulls messages using the selected communication mode.
    ///
    /// # Arguments
    ///
    /// * `mq` - A reference to the `MessageQueue` from which to pull messages.
    /// * `sub_expression` - The subscription expression.
    /// * `expression_type` - The type of the subscription expression.
    /// * `sub_version` - The version of the subscription.
    /// * `offset` - The offset from which to start pulling messages.
    /// * `max_nums` - The maximum number of messages to pull.
    /// * `max_size_in_bytes` - The maximum size of messages to pull in bytes.
    /// * `sys_flag` - The system flag for the pull request.
    /// * `commit_offset` - The commit offset.
    /// * `broker_suspend_max_time_millis` - The maximum time in milliseconds for which the broker
    ///   can suspend the pull request.
    /// * `timeout_millis` - The timeout for the pull request in milliseconds.
    /// * `communication_mode` - Selects synchronous, asynchronous, or one-way dispatch.
    /// * `pull_callback` - Receives asynchronous pull completions in `Async` mode.
    ///
    /// # Returns
    ///
    /// `Sync` waits for the broker response and returns `Ok(Some(result))`.
    /// `Async` requests a background pull and returns `Ok(None)`. The background
    /// path uses the callback to report the result. `Oneway` returns `Ok(None)`
    /// without sending a pull command.
    ///
    /// # Errors
    ///
    /// Returns a [`crate::ClientError`] if request preparation or a synchronous
    /// pull fails.
    #[allow(
        clippy::too_many_arguments,
        reason = "existing pull wire adapter signature is tracked by the lint debt registry"
    )]
    pub async fn pull_kernel_impl<PCB>(
        &self,
        mq: &MessageQueue,
        sub_expression: CheetahString,
        expression_type: CheetahString,
        sub_version: i64,
        offset: i64,
        max_nums: i32,
        max_size_in_bytes: i32,
        sys_flag: i32,
        commit_offset: i64,
        broker_suspend_max_time_millis: u64,
        timeout_millis: u64,
        communication_mode: CommunicationMode,
        pull_callback: PCB,
    ) -> crate::ClientResult<Option<PullResultExt>>
    where
        PCB: PullCallback + 'static,
    {
        let broker_name = self.client_instance.get_broker_name_from_message_queue(mq).await;
        let broker_id = self.recalculate_pull_from_which_node(mq);
        let mut find_broker_result = self
            .client_instance
            .find_broker_address_in_subscribe(&broker_name, broker_id, false)
            .await;

        if find_broker_result.is_none() {
            self.client_instance
                .update_topic_route_info_from_name_server_topic(mq.topic())
                .await;
            let broker_name_again = self.client_instance.get_broker_name_from_message_queue(mq).await;
            let broker_id_again = self.recalculate_pull_from_which_node(mq);
            find_broker_result = self
                .client_instance
                .find_broker_address_in_subscribe(&broker_name_again, broker_id_again, false)
                .await;
        }

        if let Some(find_broker_result) = find_broker_result {
            {
                if !ExpressionType::is_tag_type(Some(expression_type.as_str()))
                    && find_broker_result.broker_version < RocketMqVersion::V4_1_0_SNAPSHOT as i32
                {
                    return Err(mq_client_err!(format!(
                        "The broker[{}],[{}] does not support consumer to filter message by tag[{}]",
                        mq.broker_name(),
                        find_broker_result.broker_version,
                        expression_type
                    )));
                }
            }

            let mut sys_flag_inner = sys_flag;
            if find_broker_result.slave {
                sys_flag_inner = PullSysFlag::clear_commit_offset_flag(sys_flag_inner as u32) as i32;
            }

            let request_header = PullMessageRequestHeader {
                consumer_group: self.consumer_group.clone(),
                topic: mq.topic().clone(),
                lite_topic: None,
                queue_id: mq.queue_id(),
                queue_offset: offset,
                max_msg_nums: max_nums,
                sys_flag: sys_flag_inner,
                commit_offset,
                suspend_timeout_millis: broker_suspend_max_time_millis,
                subscription: Some(sub_expression),
                sub_version,
                max_msg_bytes: Some(max_size_in_bytes),
                request_source: None,
                proxy_forward_client_id: None,
                expression_type: Some(expression_type),
                topic_request: Some(TopicRequestHeader {
                    lo: None,
                    rpc: Some(RpcRequestHeader {
                        namespace: None,
                        namespaced: None,
                        broker_name: Some(mq.broker_name().clone()),
                        oneway: None,
                    }),
                }),
            };

            let mut broker_addr = find_broker_result.broker_addr.clone();
            if PullSysFlag::has_class_filter_flag(sys_flag_inner as u32) {
                broker_addr = self
                    .compute_pull_from_which_filter_server(mq.topic(), &broker_addr)
                    .await?;
            }

            MQClientAPIImpl::pull_message(
                self.client_instance.get_mq_client_api_impl()?,
                broker_addr,
                request_header,
                timeout_millis,
                communication_mode,
                pull_callback,
            )
            .await
        } else {
            Err(mq_client_err!(format!("The broker[{}] not exist", mq.broker_name(),)))
        }
    }

    async fn compute_pull_from_which_filter_server(
        &self,
        topic: &CheetahString,
        broker_addr: &CheetahString,
    ) -> crate::ClientResult<CheetahString> {
        if let Some(topic_route_data) = self.client_instance.topic_route_table.get(topic) {
            let vec = topic_route_data.value().filter_server_table.get(broker_addr);
            if let Some(vec) = vec {
                if vec.is_empty() {
                    return Err(mq_client_err!(format!(
                        "Find Filter Server Failed, empty server list, Broker Addr: {broker_addr}, topic: {topic}"
                    )));
                }
                return vec.get(random_num() as usize % vec.len()).map_or(
                    Err(mq_client_err!(format!(
                        "Find Filter Server Failed, Broker Addr: {broker_addr}, topic: {topic}"
                    ))),
                    |v| Ok(v.clone()),
                );
            }
        }
        Err(mq_client_err!(format!(
            "Find Filter Server Failed, Broker Addr: {},topic:{}",
            broker_addr, topic
        )))
    }

    pub async fn pop_async<PC>(
        &self,
        mq: &MessageQueue,
        invisible_time: u64,
        max_nums: u32,
        consumer_group: CheetahString,
        timeout: u64,
        pop_callback: PC,
        poll: bool,
        init_mode: i32,
        order: bool,
        expression_type: CheetahString,
        expression: CheetahString,
    ) -> crate::ClientResult<()>
    where
        PC: PopCallback + 'static,
    {
        let mut find_broker_result = self
            .client_instance
            .find_broker_address_in_subscribe(mq.broker_name(), mix_all::MASTER_ID, true)
            .await;
        if find_broker_result.is_none() {
            self.client_instance
                .update_topic_route_info_from_name_server_topic(mq.topic())
                .await;
            find_broker_result = self
                .client_instance
                .find_broker_address_in_subscribe(mq.broker_name(), mix_all::MASTER_ID, true)
                .await;
        }
        if let Some(find_broker_result) = find_broker_result {
            let mut request_header = PopMessageRequestHeader {
                consumer_group,
                topic: mq.topic().clone(),
                queue_id: mq.queue_id(),
                max_msg_nums: max_nums,
                invisible_time,
                init_mode,
                exp_type: Some(expression_type),
                exp: Some(expression),
                order: Some(order),
                topic_request_header: Some(TopicRequestHeader {
                    lo: None,
                    rpc: Some(RpcRequestHeader {
                        namespace: None,
                        namespaced: None,
                        broker_name: Some(mq.broker_name().clone()),
                        oneway: None,
                    }),
                }),
                ..Default::default()
            };
            if poll {
                request_header.poll_time = timeout;
                request_header.born_time = current_millis();
            }
            self.client_instance
                .get_mq_client_api_impl()?
                .pop_message_async(
                    mq.broker_name(),
                    &find_broker_result.broker_addr,
                    request_header,
                    pop_request_timeout_millis(timeout),
                    pop_callback,
                )
                .await
        } else {
            Err(mq_client_err!(format!("The broker[{}] not exist", mq.broker_name(),)))
        }
    }

    /// Returns whether broker selection is driven by the user-configured
    /// [`default_broker_id`][PullAPIWrapper::default_broker_id] rather than the recommendation
    /// table.
    pub fn is_connect_broker_by_user(&self) -> bool {
        self.connect_broker_by_user.load(Ordering::Acquire)
    }

    /// Sets whether pulls use [`default_broker_id`] as the initial broker ID
    /// instead of consulting the queue recommendation table.
    /// Address lookup can still fall back to another broker ID if the requested
    /// ID is missing.
    ///
    /// [`default_broker_id`]: PullAPIWrapper::default_broker_id
    pub fn set_connect_broker_by_user(&self, connect_broker_by_user: bool) {
        self.connect_broker_by_user
            .store(connect_broker_by_user, Ordering::Release);
    }

    /// Returns the default broker ID used when [`is_connect_broker_by_user`] is `true`.
    ///
    /// [`is_connect_broker_by_user`]: PullAPIWrapper::is_connect_broker_by_user
    pub fn default_broker_id(&self) -> u64 {
        self.default_broker_id.load(Ordering::Acquire)
    }

    /// Sets the default broker ID to connect to when [`is_connect_broker_by_user`] is `true`.
    ///
    /// [`is_connect_broker_by_user`]: PullAPIWrapper::is_connect_broker_by_user
    pub fn set_default_broker_id(&self, broker_id: u64) {
        self.default_broker_id.store(broker_id, Ordering::Release);
    }
}

pub fn random_num() -> i32 {
    let mut rng = rand::rng();
    let mut value = rng.random::<i32>();
    if value < 0 {
        value = value.abs();
        if value < 0 {
            value = 0;
        }
    }
    value
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;
    use std::sync::Arc;

    use bytes::Bytes;
    use bytes::BytesMut;
    use rocketmq_model::common::filter::expression_type::ExpressionType;
    use rocketmq_model::common::message::message_queue::MessageQueue;
    use rocketmq_model::common::message::message_single::Message;
    use rocketmq_model::common::message::MessageConst;
    use rocketmq_model::message::{Properties, SysFlag, SystemKey};

    use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
    use rocketmq_protocol::common::message::message_decoder as MessageDecoder;
    use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;

    use super::*;

    #[test]
    fn pop_rpc_timeout_keeps_a_safety_margin_after_long_poll() {
        assert_eq!(pop_request_timeout_millis(15_000), 15_500);
        assert_eq!(pop_request_timeout_millis(u64::MAX), u64::MAX);
    }
    use crate::base::client_config::ClientConfig;
    use crate::consumer::pull_result::PullResult;

    struct RecordingHook {
        seen: Arc<AtomicUsize>,
    }

    impl FilterMessageHook for RecordingHook {
        fn hook_name(&self) -> &'static str {
            "RecordingHook"
        }

        fn filter_message(&self, context: &FilterMessageContext<'_>) {
            assert_eq!(context.mq().unwrap().broker_name(), "BrokerA");
            assert_eq!(context.consumer_group().map(String::as_str), Some("test-group"));
            self.seen.store(context.msg_list().len(), Ordering::Release);
        }
    }

    fn wrapper() -> PullAPIWrapper {
        let runtime = crate::runtime::test_client_runtime("pull-api-wrapper-test");
        let client_instance = MQClientInstance::new_arc(
            ClientConfig::default(),
            0,
            "pull-wrapper-test",
            None,
            runtime.component("instance"),
            runtime.telemetry_handle().clone(),
            runtime.pool().request_future_holder(),
        );
        PullAPIWrapper::new(client_instance, CheetahString::from_static_str("test-group"), false)
    }

    fn message_queue() -> MessageQueue {
        MessageQueue::from_parts("TestTopic", "BrokerA", 2)
    }

    fn subscription(tags: &[&str]) -> SubscriptionData {
        let mut subscription = SubscriptionData {
            expression_type: CheetahString::from_static_str(ExpressionType::TAG),
            ..Default::default()
        };
        for tag in tags {
            subscription.tags_set.insert(CheetahString::from_slice(tag));
        }
        subscription
    }

    fn message(queue_offset: i64, tag: Option<&str>, body: impl Into<Vec<u8>>) -> StoredMessage {
        let mut properties = Properties::default();
        if let Some(tag) = tag {
            properties.set(SystemKey::Tags, tag).unwrap();
        }
        StoredMessage {
            topic: "TestTopic".into(),
            body: Some(Bytes::from(body.into())),
            properties,
            meta: StoreMeta {
                queue_id: 2,
                queue_offset,
                commit_log_offset: queue_offset * 1024,
                ..Default::default()
            },
        }
    }

    fn inner_message(tag: &str, body: impl Into<Vec<u8>>) -> Message {
        Message::builder()
            .topic("TestTopic")
            .tags(tag)
            .body(body.into())
            .build()
            .expect("inner test message should build")
    }

    fn inner_batch_message(queue_offset: i64, inner: &[Message]) -> StoredMessage {
        let mut parent = message(queue_offset, None, MessageDecoder::encode_messages(inner).unwrap());
        parent.meta.sys_flag = SysFlag::from_bits(MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG);
        parent
    }

    fn encoded_payload(messages: &[StoredMessage]) -> Bytes {
        let mut payload = BytesMut::new();
        for message in messages {
            rocketmq_protocol::message::frame::encode_frame(message, &mut payload).expect("test message should encode");
        }
        payload.freeze()
    }

    fn pull_result_ext(message_binary: Bytes) -> PullResultExt {
        PullResultExt {
            pull_result: PullResult::new(PullStatus::Found, 0, 10, 20, None),
            suggest_which_broker_id: 3,
            message_binary: Some(message_binary),
            offset_delta: None,
        }
    }

    fn found_messages(pull_result_ext: &PullResultExt) -> &[StoredMessage] {
        pull_result_ext
            .pull_result
            .msg_found_list
            .as_deref()
            .expect("found messages should be present")
    }

    #[test]
    fn process_pull_result_filters_tags_before_hook() {
        let wrapper = wrapper();
        let hook_seen = Arc::new(AtomicUsize::new(usize::MAX));
        wrapper.register_filter_message_hook(vec![Arc::new(RecordingHook {
            seen: hook_seen.clone(),
        })]);
        let mut pull_result = pull_result_ext(encoded_payload(&[
            message(0, Some("Skip"), b"skip".to_vec()),
            message(1, Some("Keep"), b"keep".to_vec()),
        ]));

        wrapper
            .process_pull_result(&message_queue(), &mut pull_result, &subscription(&["Keep"]))
            .unwrap();

        let messages = found_messages(&pull_result);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].meta.queue_offset, 1);
        assert_eq!(messages[0].tags(), Some("Keep"));
        assert_eq!(hook_seen.load(Ordering::Acquire), 1);
        assert!(pull_result.message_binary.is_none());
    }

    #[test]
    fn pull_filters_an_invalid_compressed_body_before_attempting_to_inflate_it() {
        let mut bad = message(0, Some("Skip"), b"invalid compressed body".to_vec());
        bad.meta.sys_flag = SysFlag::from_bits(MessageSysFlag::COMPRESSED_FLAG);
        let bytes = encoded_payload(&[bad, message(1, Some("Keep"), b"ok".to_vec())]);
        let policy = ReadPolicy {
            read_body: true,
            decompress_body: true,
            check_crc: false,
        };
        let kept = decode_pull_messages(&bytes, policy, &subscription(&["Keep"]), &message_queue()).unwrap();
        assert_eq!(kept.len(), 1);
        assert_eq!(kept[0].body.as_deref(), Some(b"ok".as_slice()));
        // Selecting the undecodable record leaves it out instead of failing the whole pull.
        assert!(
            decode_pull_messages(&bytes, policy, &subscription(&["Skip"]), &message_queue())
                .unwrap()
                .is_empty()
        );
    }

    // Before the skip, one such record made every pull of its queue fail, and the consumer
    // re-pulled the same offset forever.
    #[test]
    fn process_pull_result_skips_an_undecodable_message_and_keeps_the_rest() {
        // Tag filtering and the plain path decode through different functions.
        for subscription in [subscription(&["Keep"]), subscription(&[])] {
            let wrapper = wrapper();
            let mut bad = message(1, Some("Keep"), b"invalid compressed body".to_vec());
            bad.meta.sys_flag = SysFlag::from_bits(MessageSysFlag::COMPRESSED_FLAG);
            let mut pull_result = pull_result_ext(encoded_payload(&[
                message(0, Some("Keep"), b"first".to_vec()),
                bad,
                message(2, Some("Keep"), b"third".to_vec()),
            ]));

            wrapper
                .process_pull_result(&message_queue(), &mut pull_result, &subscription)
                .unwrap();

            let kept: Vec<_> = found_messages(&pull_result)
                .iter()
                .map(|msg| (msg.meta.queue_offset, msg.body.clone()))
                .collect();
            assert_eq!(
                kept,
                [
                    (0, Some(Bytes::from_static(b"first"))),
                    (2, Some(Bytes::from_static(b"third")))
                ]
            );
            assert!(pull_result.message_binary.is_none());
        }
    }

    #[test]
    fn process_pull_result_skips_an_inner_batch_with_unreadable_members() {
        let wrapper = wrapper();
        let mut broken = message(1, None, b"not a batch body".to_vec());
        broken.meta.sys_flag = SysFlag::from_bits(MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG);
        let mut pull_result = pull_result_ext(encoded_payload(&[
            message(0, Some("Keep"), b"first".to_vec()),
            broken,
            inner_batch_message(2, &[inner_message("Keep", b"member".to_vec())]),
        ]));

        wrapper
            .process_pull_result(&message_queue(), &mut pull_result, &subscription(&["Keep"]))
            .unwrap();

        let offsets: Vec<_> = found_messages(&pull_result)
            .iter()
            .map(|msg| msg.meta.queue_offset)
            .collect();
        assert_eq!(offsets, [0, 2]);
    }

    #[test]
    fn metadata_only_pull_returns_matching_logical_children_without_pinning_the_reply() {
        let mut keep = inner_message("Keep", b"payload".to_vec());
        keep.set_flag(23);
        let parent = inner_batch_message(7, &[inner_message("Skip", b"skip".to_vec()), keep]);
        let bytes = encoded_payload(&[parent]);
        let policy = ReadPolicy {
            read_body: false,
            decompress_body: false,
            check_crc: false,
        };
        let children = decode_pull_messages(&bytes, policy, &subscription(&["Keep"]), &message_queue()).unwrap();
        assert_eq!(children.len(), 1);
        assert!(children[0].body.is_none());
        assert_eq!(children[0].meta.queue_offset, 8);
        assert_eq!(children[0].meta.flag, 23);
        assert_eq!(children[0].tags(), Some("Keep"));
        assert!(bytes.is_unique());
    }

    #[test]
    fn malformed_batch_never_exposes_a_valid_prefix_or_invokes_the_filter_hook() {
        let wrapper = wrapper();
        let seen = Arc::new(AtomicUsize::new(usize::MAX));
        wrapper.register_filter_message_hook(vec![Arc::new(RecordingHook { seen: seen.clone() })]);
        let first = message(0, Some("Keep"), b"ok".to_vec());
        let second = message(1, Some("Skip"), b"truncated".to_vec());
        let bytes = encoded_payload(&[first, second]);
        let mut result = pull_result_ext(bytes.slice(..bytes.len() - 1));
        let error = wrapper
            .process_pull_result(&message_queue(), &mut result, &subscription(&["Keep"]))
            .unwrap_err();
        assert!(error.is(&rocketmq_error::PROTOCOL_BODY_INVALID));
        assert!(result.pull_result.msg_found_list.is_none());
        assert!(result.message_binary.is_some());
        assert_eq!(seen.load(Ordering::Acquire), usize::MAX);
    }

    #[test]
    fn process_pull_result_keeps_sql_messages_without_tag_prefilter() {
        let mut subscription = subscription(&["Keep"]);
        subscription.expression_type = CheetahString::from_static_str(ExpressionType::SQL92);
        let mut pull_result = pull_result_ext(encoded_payload(&[
            message(0, Some("Skip"), b"skip".to_vec()),
            message(1, Some("Keep"), b"keep".to_vec()),
        ]));

        wrapper()
            .process_pull_result(&message_queue(), &mut pull_result, &subscription)
            .unwrap();

        let messages = found_messages(&pull_result);
        assert_eq!(messages.len(), 2);
        assert_eq!(messages[0].tags(), Some("Skip"));
        assert_eq!(messages[1].tags(), Some("Keep"));
    }

    #[test]
    fn process_pull_result_keeps_class_filter_messages_without_tag_prefilter() {
        let mut subscription = subscription(&["Keep"]);
        subscription.class_filter_mode = true;
        let mut pull_result = pull_result_ext(encoded_payload(&[message(0, Some("Skip"), b"skip".to_vec())]));

        wrapper()
            .process_pull_result(&message_queue(), &mut pull_result, &subscription)
            .unwrap();

        let messages = found_messages(&pull_result);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].tags(), Some("Skip"));
    }

    #[test]
    fn process_pull_result_unwraps_inner_batch_before_tag_filtering() {
        let mut keep = inner_message("Keep", b"keep".to_vec());
        keep.set_flag(23);
        let inner = vec![inner_message("Skip", b"skip".to_vec()), keep];
        let mut pull_result = pull_result_ext(encoded_payload(&[inner_batch_message(7, &inner)]));

        wrapper()
            .process_pull_result(&message_queue(), &mut pull_result, &subscription(&["Keep"]))
            .unwrap();

        let messages = found_messages(&pull_result);
        assert_eq!(messages.len(), 1);
        assert_eq!(messages[0].meta.queue_offset, 8);
        assert_eq!(messages[0].flag(), 23);
        assert_eq!(messages[0].tags(), Some("Keep"));
    }

    #[test]
    fn process_pull_result_all_tag_misses_notifies_hook_with_empty_list() {
        let wrapper = wrapper();
        let hook_seen = Arc::new(AtomicUsize::new(usize::MAX));
        wrapper.register_filter_message_hook(vec![Arc::new(RecordingHook {
            seen: hook_seen.clone(),
        })]);
        let mut pull_result = pull_result_ext(encoded_payload(&[message(0, Some("Skip"), b"skip".to_vec())]));

        wrapper
            .process_pull_result(&message_queue(), &mut pull_result, &subscription(&["Keep"]))
            .unwrap();

        assert!(found_messages(&pull_result).is_empty());
        assert_eq!(hook_seen.load(Ordering::Acquire), 0);
        assert!(pull_result.message_binary.is_none());
    }

    #[test]
    fn process_pull_result_preserves_retry_metadata_and_applies_offset_delta() {
        let mut message = message(4, Some("Keep"), b"keep".to_vec());
        message
            .properties
            .set(MessageConst::PROPERTY_RETRY_TOPIC, "RetryTopic")
            .unwrap();
        let mut pull_result = pull_result_ext(encoded_payload(&[message]));
        pull_result.offset_delta = Some(3);

        wrapper()
            .process_pull_result(&message_queue(), &mut pull_result, &subscription(&["Keep"]))
            .unwrap();

        let messages = found_messages(&pull_result);
        assert_eq!(messages.len(), 1);
        let message = &messages[0];
        assert_eq!(message.meta.queue_offset, 7);

        assert_eq!(message.queue_id(), 2);
        assert_eq!(message.properties.get(MessageConst::PROPERTY_MIN_OFFSET), Some("10"));
        assert_eq!(message.properties.get(MessageConst::PROPERTY_MAX_OFFSET), Some("20"));
        assert_eq!(
            message.properties.get(MessageConst::PROPERTY_RETRY_TOPIC),
            Some("RetryTopic")
        );
    }

    #[test]
    fn shared_runtime_settings_publish_without_mutable_owner() {
        let wrapper = Arc::new(wrapper());
        let publisher = wrapper.clone();

        std::thread::spawn(move || {
            publisher.set_unit_mode(true);
            publisher.set_connect_broker_by_user(true);
            publisher.set_default_broker_id(7);
        })
        .join()
        .expect("runtime setting publisher should finish");

        assert!(wrapper.unit_mode());
        assert!(wrapper.is_connect_broker_by_user());
        assert_eq!(wrapper.default_broker_id(), 7);
        assert_eq!(wrapper.recalculate_pull_from_which_node(&message_queue()), 7);
    }

    #[test]
    fn filter_hook_replacement_publishes_complete_generation() {
        let wrapper = wrapper();
        let first_seen = Arc::new(AtomicUsize::new(usize::MAX));
        let second_seen = Arc::new(AtomicUsize::new(usize::MAX));
        wrapper.register_filter_message_hook(vec![Arc::new(RecordingHook {
            seen: first_seen.clone(),
        })]);
        let first_generation = wrapper.filter_message_hook_list.load_full();

        wrapper.register_filter_message_hook(vec![Arc::new(RecordingHook {
            seen: second_seen.clone(),
        })]);
        let queue = message_queue();
        wrapper.execute_hook(&FilterMessageContext {
            consumer_group: Some("test-group".into()),
            mq: Some(&queue),
            ..Default::default()
        });

        assert_eq!(first_generation.len(), 1);
        assert_eq!(first_seen.load(Ordering::Acquire), usize::MAX);
        assert_eq!(second_seen.load(Ordering::Acquire), 0);
    }
}
