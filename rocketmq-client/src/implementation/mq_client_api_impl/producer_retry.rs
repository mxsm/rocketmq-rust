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

use super::callback_executor::ClientCallbackExecutor;
use super::*;

use rocketmq_model::message::Outgoing;
use rocketmq_protocol::protocol::command_custom_header::CommandCustomHeader;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header_v2::SendMessageRequestHeaderV2;
use rocketmq_protocol::protocol::header::message_operation_header::TopicRequestHeaderTrait;

pub(crate) struct AsyncRetryTarget {
    pub(crate) addr: CheetahString,
    pub(crate) broker_name: CheetahString,
    pub(crate) queue: MessageQueue,
}

impl AsyncRetryTarget {
    fn set_header_route<T>(&self, request: &mut RemotingCommand) -> crate::ClientResult<()>
    where
        T: TopicRequestHeaderTrait + CommandCustomHeader + Clone + 'static,
    {
        // The previous transport attempt may still own its typed header. Replacing the header
        // keeps that attempt immutable and shares the frozen property text and body.
        let mut header = request.try_read_custom_header_ref::<T>()?.clone();
        header.set_queue_id(self.queue.queue_id());
        header.set_broker_name(self.broker_name.clone());
        request.set_command_custom_header_ref(header);
        Ok(())
    }

    pub(super) fn apply(
        self,
        request: &mut RemotingCommand,
        addr: &mut CheetahString,
        broker_name: &mut CheetahString,
        hook: &mut Option<AsyncSendHookContext>,
        vip_channel_enabled: bool,
    ) -> crate::ClientResult<()> {
        match RequestCode::from(request.code()) {
            RequestCode::SendMessage | RequestCode::SendReplyMessage => {
                self.set_header_route::<SendMessageRequestHeader>(request)?;
            }
            RequestCode::SendMessageV2 | RequestCode::SendReplyMessageV2 | RequestCode::SendBatchMessage => {
                self.set_header_route::<SendMessageRequestHeaderV2>(request)?;
            }
            _ => {
                return Err(ClientError::illegal_argument(
                    "unexpected asynchronous send request code",
                ))
            }
        }
        *addr = if vip_channel_enabled {
            mix_all::broker_vip_channel(true, self.addr.as_str())
        } else {
            self.addr
        };
        *broker_name = self.broker_name;
        if let Some(hook) = hook {
            hook.broker_addr = Some(addr.clone());
            hook.mq = Some(self.queue);
        }
        Ok(())
    }
}

pub(super) struct SendResultSource<'a> {
    pub(super) outgoing: &'a Outgoing,
    pub(super) namespace: Option<&'a CheetahString>,
    pub(super) vip_channel_enabled: bool,
}

/// IDs that remain available after the async send releases the caller's message.
pub(super) struct SendResultIds {
    envelope_id: Option<CheetahString>,
    member_ids: Option<CheetahString>,
}

impl SendResultIds {
    pub(super) fn from_outgoing(message: &Outgoing) -> Self {
        let key = MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX;
        let envelope_id = message.message().properties().get(key).map(CheetahString::from_slice);
        let member_ids = match message {
            Outgoing::Single(_) => None,
            Outgoing::Batch(batch) => {
                let mut combined = String::new();
                for id in batch
                    .messages
                    .iter()
                    .filter_map(|member| member.property(key))
                    .filter(|id| !id.is_empty())
                {
                    if !combined.is_empty() {
                        combined.push(',');
                    }
                    combined.push_str(id);
                }
                (!combined.is_empty()).then(|| CheetahString::from_string(combined))
            }
        };
        Self {
            envelope_id,
            member_ids,
        }
    }

    pub(super) fn build_result(
        &self,
        topic: &CheetahString,
        namespace: Option<&CheetahString>,
        broker: &CheetahString,
        send_status: SendStatus,
        header: &SendMessageResponseHeader,
        response: &RemotingCommand,
    ) -> crate::ClientResult<SendResult> {
        let id = if header.batch_uniq_id().is_none() {
            self.member_ids.as_ref().or(self.envelope_id.as_ref())
        } else {
            self.envelope_id.as_ref()
        };
        let region = response
            .ext_fields()
            .and_then(|fields| fields.get(MessageConst::PROPERTY_MSG_REGION))
            .filter(|region| !region.is_empty())
            .map_or(mix_all::DEFAULT_TRACE_REGION_ID, |region| region.as_str());
        Ok(SendResult {
            send_status,
            msg_id: id.cloned(),
            offset_msg_id: Some(header.msg_id().to_string()),
            message_queue: Some(MessageQueue::from_parts(
                send_result_topic(topic, namespace),
                broker.clone(),
                header.queue_id(),
            )),
            queue_offset: java_long_to_u64_field("sendMessage", "queueOffset", header.queue_offset())?,
            transaction_id: header.transaction_id().map(str::to_owned),
            recall_handle: header.recall_handle().map(str::to_owned),
            region_id: Some(region.to_owned()),
            trace_on: trace_on_from_ext_fields(response.ext_fields()),
            ..Default::default()
        })
    }
}

impl MQClientAPIImpl {
    pub(super) fn select_async_retry_queue(
        mq_fault_strategy: &MQFaultStrategy,
        topic_publish_info: Option<&TopicPublishInfo>,
        broker_name: &CheetahString,
    ) -> Option<MessageQueue> {
        topic_publish_info.and_then(|topic_publish_info| {
            mq_fault_strategy.select_one_message_queue(topic_publish_info, Some(broker_name), false)
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the retry executor retains the existing asynchronous callback context"
    )]
    pub(super) async fn handle_async_retry_input(
        mq_fault_strategy: &MQFaultStrategy,
        topic_publish_info: &mut Option<Arc<TopicPublishInfo>>,
        instance: Option<&Arc<MQClientInstance>>,
        current_broker_name: &CheetahString,
        current_addr: &CheetahString,
        pending_target: &mut Option<AsyncRetryTarget>,
        retry_request: &mut AsyncRetryRequest,
        retry_count: &mut u32,
        last_error: &mut Option<ClientError>,
        refresh_route_before_send: &mut bool,
        max_attempts: u32,
        attempt: u32,
        deadline: RequestDeadline,
        retry_response_codes: &HashSet<i32>,
        input: RetryInput,
        cost: u64,
        msg_topic: &CheetahString,
        callback_executor: &ClientCallbackExecutor,
        send_callback: &Option<ArcSendCallback>,
        context_data: &Option<AsyncSendHookContext>,
    ) -> bool {
        let action = RetryPolicy::decide(
            RetryContext {
                operation: RetryOperation::ProducerSend,
                idempotency: RetryIdempotency::NonIdempotent,
                attempt,
                max_attempts,
                remaining: deadline.remaining(),
                producer_retry_response_codes: Some(retry_response_codes),
                retry_not_store_ok: false,
            },
            &input,
        );

        if let Some(fault) = crate::common::retry_policy::producer_send_fault_decision(
            &input,
            mq_fault_strategy.is_start_detector_enable(),
        ) {
            mq_fault_strategy
                .update_fault_item(current_broker_name.clone(), cost, fault.isolation, fault.reachable)
                .await;
        }

        let terminal_error = crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
            input,
            Some(current_addr),
        );
        if action != RetryAction::Stop {
            match Self::execute_async_retry_action(
                action,
                mq_fault_strategy,
                topic_publish_info,
                instance,
                current_broker_name,
                pending_target,
                deadline,
                msg_topic,
            )
            .await
            {
                Ok(true) => {
                    *last_error = Some(terminal_error);
                    *retry_count = retry_count.saturating_add(1);
                    retry_request.set_retry_opaque(RemotingCommand::create_new_request_id());
                    return true;
                }
                Ok(false) => {}
                Err(input) => {
                    return Self::handle_async_route_refresh_failure(
                        input,
                        retry_request,
                        retry_count,
                        max_attempts,
                        attempt,
                        deadline,
                        last_error,
                        refresh_route_before_send,
                        current_addr,
                        callback_executor,
                        send_callback,
                        context_data,
                    )
                    .await;
                }
            }
        }

        Self::finish_async_retry_failure(terminal_error, callback_executor, send_callback, context_data).await;
        false
    }

    pub(super) async fn execute_async_retry_action(
        action: RetryAction,
        mq_fault_strategy: &MQFaultStrategy,
        topic_publish_info: &mut Option<Arc<TopicPublishInfo>>,
        instance: Option<&Arc<MQClientInstance>>,
        current_broker_name: &CheetahString,
        pending_target: &mut Option<AsyncRetryTarget>,
        deadline: RequestDeadline,
        msg_topic: &CheetahString,
    ) -> Result<bool, RetryInput> {
        match action {
            RetryAction::Stop => return Ok(false),
            RetryAction::RetryNow => {}
            RetryAction::RetryAfter(delay) => {
                if deadline.timeout(tokio::time::sleep(delay)).await.is_err() {
                    return Ok(false);
                }
            }
            RetryAction::RefreshRoute => {
                *pending_target = Some(
                    Self::refresh_async_retry_route(
                        mq_fault_strategy,
                        topic_publish_info,
                        instance,
                        current_broker_name,
                        deadline,
                        msg_topic,
                    )
                    .await?,
                );
            }
            RetryAction::RefreshLeader => return Ok(false),
            RetryAction::SwitchBroker => {
                let Some(target) = Self::select_async_retry_target(
                    mq_fault_strategy,
                    topic_publish_info.as_deref(),
                    instance,
                    current_broker_name,
                )
                .await
                else {
                    return Ok(false);
                };
                *pending_target = Some(target);
            }
        }
        Ok(!deadline.is_expired())
    }

    pub(super) async fn refresh_async_retry_route(
        mq_fault_strategy: &MQFaultStrategy,
        topic_publish_info: &mut Option<Arc<TopicPublishInfo>>,
        instance: Option<&Arc<MQClientInstance>>,
        current_broker_name: &CheetahString,
        deadline: RequestDeadline,
        msg_topic: &CheetahString,
    ) -> Result<AsyncRetryTarget, RetryInput> {
        let instance = instance.ok_or(RetryInput::BusinessError(ClientError::not_started()))?;
        let Some(refreshed) = instance.refresh_topic_route_info_once(msg_topic, deadline).await? else {
            return Err(RetryInput::RouteUnavailable);
        };
        *topic_publish_info = Some(Arc::new(refreshed));
        Self::select_async_retry_target(
            mq_fault_strategy,
            topic_publish_info.as_deref(),
            Some(instance),
            current_broker_name,
        )
        .await
        .ok_or(RetryInput::RouteUnavailable)
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the retry executor retains the existing asynchronous callback context"
    )]
    pub(super) async fn handle_async_route_refresh_failure(
        input: RetryInput,
        retry_request: &mut AsyncRetryRequest,
        retry_count: &mut u32,
        max_attempts: u32,
        attempt: u32,
        deadline: RequestDeadline,
        last_error: &mut Option<ClientError>,
        refresh_route_before_send: &mut bool,
        current_addr: &CheetahString,
        callback_executor: &ClientCallbackExecutor,
        send_callback: &Option<ArcSendCallback>,
        context_data: &Option<AsyncSendHookContext>,
    ) -> bool {
        let action = RetryPolicy::decide(
            RetryContext {
                operation: RetryOperation::ProducerRouteRefresh,
                idempotency: RetryIdempotency::Idempotent,
                attempt,
                max_attempts,
                remaining: deadline.remaining(),
                producer_retry_response_codes: None,
                retry_not_store_ok: false,
            },
            &input,
        );
        let terminal_error = crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
            input,
            Some(current_addr),
        );

        match action {
            RetryAction::RetryNow => {}
            RetryAction::RetryAfter(delay) => {
                if deadline.timeout(tokio::time::sleep(delay)).await.is_err() {
                    Self::finish_async_retry_failure(terminal_error, callback_executor, send_callback, context_data)
                        .await;
                    return false;
                }
            }
            RetryAction::Stop | RetryAction::RefreshRoute | RetryAction::RefreshLeader | RetryAction::SwitchBroker => {
                Self::finish_async_retry_failure(terminal_error, callback_executor, send_callback, context_data).await;
                return false;
            }
        }

        *last_error = Some(terminal_error);
        *refresh_route_before_send = true;
        *retry_count = retry_count.saturating_add(1);
        retry_request.set_retry_opaque(RemotingCommand::create_new_request_id());
        true
    }

    pub(super) async fn finish_async_retry_failure(
        error: ClientError,
        callback_executor: &ClientCallbackExecutor,
        send_callback: &Option<ArcSendCallback>,
        context_data: &Option<AsyncSendHookContext>,
    ) {
        let error = Arc::new(error);
        Self::execute_async_send_hook_after(context_data, None, Some(Arc::clone(&error)));
        Self::notify_send_callback_exception(callback_executor, send_callback, error.as_ref()).await;
    }

    pub(crate) async fn select_async_retry_target(
        mq_fault_strategy: &MQFaultStrategy,
        topic_publish_info: Option<&TopicPublishInfo>,
        instance: Option<&Arc<MQClientInstance>>,
        broker_name: &CheetahString,
    ) -> Option<AsyncRetryTarget> {
        let mq_chosen = Self::select_async_retry_queue(mq_fault_strategy, topic_publish_info, broker_name)?;
        let instance = instance?;
        let retry_broker_name = instance.get_broker_name_from_message_queue(&mq_chosen).await;
        let retry_addr = instance.find_broker_address_in_publish(retry_broker_name.as_ref())?;
        Some(AsyncRetryTarget {
            addr: retry_addr,
            broker_name: retry_broker_name,
            queue: mq_chosen,
        })
    }

    pub(super) fn execute_async_send_hook_after(
        context_data: &Option<AsyncSendHookContext>,
        send_result: Option<&SendResult>,
        exception: Option<Arc<ClientError>>,
    ) {
        let Some(context_data) = context_data.as_ref() else {
            return;
        };

        let context = Some(SendMessageContext {
            producer_group: context_data.producer_group.clone(),
            broker_addr: context_data.broker_addr.clone(),
            born_host: context_data.born_host.clone(),
            communication_mode: context_data.communication_mode,
            send_result,
            exception,
            mq_trace_context: context_data.mq_trace_context.clone(),
            msg_type: context_data.msg_type,
            namespace: context_data.namespace.clone(),
            mq: context_data.mq.as_ref(),
            message_trace_snapshot: context_data.message_trace_snapshot.clone(),
            trace_start_time: context_data.trace_start_time,
            ..Default::default()
        });
        for hook in context_data.hooks.iter() {
            hook.send_message_after(&context);
        }
    }

    pub(super) fn spawn_api_background_task<F>(
        service_context: &ChildServiceContext,
        thread_name: &'static str,
        tracker: &TaskTracker,
        shutdown_token: &CancellationToken,
        task: F,
    ) where
        F: Future<Output = ()> + Send + 'static,
    {
        if shutdown_token.is_cancelled() {
            return;
        }

        let shutdown_token = shutdown_token.clone();
        let tracked_task = tracker.track_future(async move {
            tokio::select! {
                biased;
                _ = shutdown_token.cancelled() => {},
                _ = task => {},
            }
        });

        if let Err(error) = spawn_client_task_with_context(service_context, thread_name, Box::pin(tracked_task)) {
            warn!("Failed to spawn {} background task: {}", thread_name, error);
        }
    }

    pub(super) async fn notify_send_callback_success(
        callback_executor: &ClientCallbackExecutor,
        send_callback: &Option<ArcSendCallback>,
        send_result: &SendResult,
    ) {
        let Some(callback) = send_callback.as_ref().cloned() else {
            return;
        };

        let _ = callback_executor
            .execute(async { callback.on_success(send_result) })
            .await;
    }

    pub(super) async fn notify_send_callback_exception(
        callback_executor: &ClientCallbackExecutor,
        send_callback: &Option<ArcSendCallback>,
        error: &ClientError,
    ) {
        let Some(callback) = send_callback.as_ref().cloned() else {
            return;
        };

        let _ = callback_executor.execute(async { callback.on_exception(error) }).await;
    }

    pub(super) fn process_send_response(
        &self,
        broker_name: &CheetahString,
        source: SendResultSource<'_>,
        response: &RemotingCommand,
        addr: &CheetahString,
    ) -> crate::ClientResult<SendResult> {
        let response_code = ResponseCode::from(response.code());
        let send_status = match response_code {
            ResponseCode::FlushDiskTimeout => SendStatus::FlushDiskTimeout,
            ResponseCode::FlushSlaveTimeout => SendStatus::FlushSlaveTimeout,
            ResponseCode::SlaveNotAvailable => SendStatus::SlaveNotAvailable,
            ResponseCode::Success => SendStatus::SendOk,
            _ => {
                return Err(client_broker_err!(
                    response.code(),
                    response.remark().map_or("".to_string(), |s| s.to_string()),
                    addr
                ))
            }
        };
        let response_header = response.decode_command_custom_header_fast::<SendMessageResponseHeader>()?;
        SendResultIds::from_outgoing(source.outgoing).build_result(
            source.outgoing.message().topic(),
            source.namespace,
            broker_name,
            send_status,
            &response_header,
            response,
        )
    }
}

/// The topic a send result reports: the message's topic without the client namespace. Without a
/// namespace the message's topic is shared instead of copied.
pub(super) fn send_result_topic(topic: &CheetahString, namespace: Option<&CheetahString>) -> CheetahString {
    match namespace.filter(|namespace| !namespace.is_empty()) {
        Some(namespace) => CheetahString::from_string(NamespaceUtil::without_namespace_with_namespace(
            topic.as_str(),
            namespace.as_str(),
        )),
        None => topic.clone(),
    }
}

#[cfg(test)]
mod send_result_topic_tests {
    use super::*;

    #[test]
    fn async_retry_routes_on_wire_preserve_frozen_contents_and_update_the_hook_target() {
        use rocketmq_protocol::protocol::EncodedFrame;

        fn decode_wire(command: RemotingCommand) -> (RemotingCommand, SendMessageRequestHeader) {
            let wire = EncodedFrame::from_command(command).unwrap().into_bytes();
            let command = RemotingCommand::decode(&mut bytes::BytesMut::from(wire.as_ref()))
                .unwrap()
                .unwrap();
            let header = match RequestCode::from(command.code()) {
                RequestCode::SendMessage | RequestCode::SendReplyMessage => command
                    .decode_command_custom_header_fast::<SendMessageRequestHeader>()
                    .unwrap(),
                _ => {
                    let compact = command
                        .decode_command_custom_header_fast::<SendMessageRequestHeaderV2>()
                        .unwrap();
                    assert_eq!(compact.n.as_ref(), compact.broker_name());
                    compact.into_send_message_request_header_v1()
                }
            };
            (command, header)
        }

        let properties = "UNIQ_KEY\x01stable-client-id\x02TAGS\x01gold\x02";
        let body = bytes::Bytes::from_static(b"prepared wire payload");
        for code in [
            RequestCode::SendMessage,
            RequestCode::SendMessageV2,
            RequestCode::SendReplyMessage,
            RequestCode::SendReplyMessageV2,
            RequestCode::SendBatchMessage,
        ] {
            let mut header = SendMessageRequestHeader {
                producer_group: "orders-producer".into(),
                topic: "Orders".into(),
                default_topic: "TBW102".into(),
                queue_id: 1,
                sys_flag: 1,
                born_timestamp: 44888,
                properties: Some(properties.into()),
                ..Default::default()
            };
            let mut broker: CheetahString = "broker-a".into();
            let mut addr: CheetahString = "127.0.0.1:10909".into();
            header.set_broker_name(broker.clone());
            let request = match code {
                RequestCode::SendMessage | RequestCode::SendReplyMessage => {
                    RemotingCommand::create_request_command(code, header)
                }
                _ => RemotingCommand::create_request_command(
                    code,
                    SendMessageRequestHeaderV2::create_send_message_request_header_v2_with_move(header),
                ),
            }
            .set_body(body.clone());
            let mut request = AsyncRetryRequest::new(request);
            let first = request.next_attempt(true);
            let mut hook = Some(AsyncSendHookContext {
                mq: Some(MessageQueue::from_parts("Orders", "broker-a", 1)),
                broker_addr: Some(addr.clone()),
                ..Default::default()
            });
            let selected_queue = MessageQueue::from_parts("Orders", "broker-b", 7);
            let target = AsyncRetryTarget {
                addr: "127.0.0.2:10911".into(),
                broker_name: "broker-b".into(),
                queue: selected_queue.clone(),
            };
            target
                .apply(request.template_mut(), &mut addr, &mut broker, &mut hook, true)
                .unwrap();
            request.set_retry_opaque(RemotingCommand::create_new_request_id());
            let second = request.next_attempt(false);
            assert_eq!(first.body().unwrap().as_ptr(), second.body().unwrap().as_ptr());
            assert_ne!(first.opaque(), second.opaque());

            let (first_command, first) = decode_wire(first);
            let (second_command, second) = decode_wire(second);
            assert_eq!((first.queue_id, first.broker_name().unwrap().as_str()), (1, "broker-a"));
            assert_eq!(
                (second.queue_id, second.broker_name().unwrap().as_str()),
                (7, "broker-b")
            );
            for (command, header) in [(first_command, first), (second_command, second)] {
                assert_eq!(command.code(), code.to_i32());
                assert_eq!(command.body(), Some(&body));
                assert_eq!(header.properties.unwrap().as_str(), properties);
                assert_eq!((header.born_timestamp, header.sys_flag), (44888, 1));
            }

            assert_eq!(addr.as_str(), "127.0.0.2:10909");
            let hook = hook.unwrap();
            assert_eq!(hook.broker_addr.as_ref(), Some(&addr));
            assert_eq!(hook.mq.as_ref(), Some(&selected_queue));
        }
    }

    #[test]
    fn send_result_defaults_missing_and_empty_trace_regions() {
        use rocketmq_model::message::Message;

        let ids = SendResultIds::from_outgoing(&Outgoing::Single(Message::default()));
        let header = SendMessageResponseHeader::new("physical".into(), 0, 0, None, None, None);
        for (region, expected) in [
            (None, mix_all::DEFAULT_TRACE_REGION_ID),
            (Some(""), mix_all::DEFAULT_TRACE_REGION_ID),
            (Some("region-a"), "region-a"),
        ] {
            let mut response = RemotingCommand::create_response_command_with_code(ResponseCode::Success);
            if let Some(region) = region {
                response.add_ext_field(MessageConst::PROPERTY_MSG_REGION, region);
            }
            let result = ids
                .build_result(
                    &"Orders".into(),
                    None,
                    &"broker".into(),
                    SendStatus::SendOk,
                    &header,
                    &response,
                )
                .unwrap();
            assert_eq!(result.region_id.as_deref(), Some(expected));
        }
    }

    #[test]
    fn batch_result_keeps_nonempty_member_ids_and_broker_offset_ids_separate() {
        use rocketmq_model::message::{Message, MessageBatch};

        fn message(id: Option<&str>) -> Message {
            let mut msg = Message::default();
            if let Some(id) = id {
                msg.properties_mut()
                    .set(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, id)
                    .unwrap();
            }
            msg
        }
        let topic: CheetahString = "ns%Orders".into();
        let mut batch = MessageBatch {
            final_message: message(Some("envelope")),
            messages: vec![
                message(None),
                message(Some("child-a")),
                message(Some("")),
                message(Some("child-b")),
                message(None),
            ],
        };
        batch.final_message.set_topic(topic.clone());
        let ids = SendResultIds::from_outgoing(&Outgoing::Batch(batch));
        let response = RemotingCommand::create_response_command_with_code(ResponseCode::Success);
        for (batch_id, expected) in [(None, "child-a,child-b"), (Some("broker-batch".into()), "envelope")] {
            let header = SendMessageResponseHeader::new("physical-a,physical-b".into(), 2, 7, None, batch_id, None);
            let result = ids
                .build_result(
                    &topic,
                    Some(&"ns".into()),
                    &"broker".into(),
                    SendStatus::SendOk,
                    &header,
                    &response,
                )
                .unwrap();
            assert_eq!(result.msg_id.as_deref(), Some(expected));
            assert_eq!(result.offset_msg_id.as_deref(), Some("physical-a,physical-b"));
            assert_eq!(result.queue_offset, 7);
            let queue = result.message_queue.unwrap();
            assert_eq!(queue.topic_str(), "Orders");
            assert_eq!(queue.queue_id(), 2);
        }
        let empty = Outgoing::Batch(MessageBatch {
            final_message: message(Some("envelope")),
            messages: vec![message(None), message(Some(""))],
        });
        let ids = SendResultIds::from_outgoing(&empty);
        let header = SendMessageResponseHeader::new("physical".into(), 0, 0, None, None, None);
        assert_eq!(
            ids.build_result(&topic, None, &"broker".into(), SendStatus::SendOk, &header, &response)
                .unwrap()
                .msg_id
                .as_deref(),
            Some("envelope")
        );
    }

    #[test]
    fn send_result_topic_strips_only_a_configured_namespace() {
        let topic = CheetahString::from_static_str("ns%TopicTest");
        let namespace = CheetahString::from_static_str("ns");
        let empty = CheetahString::new();

        assert_eq!("TopicTest", send_result_topic(&topic, Some(&namespace)).as_str());
        assert_eq!("ns%TopicTest", send_result_topic(&topic, Some(&empty)).as_str());
        assert_eq!("ns%TopicTest", send_result_topic(&topic, None).as_str());
    }
}
