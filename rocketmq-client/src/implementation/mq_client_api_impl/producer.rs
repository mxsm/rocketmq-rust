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

use rocketmq_model::message::Outgoing;

use super::callback_executor::ClientCallbackExecutor;
use super::producer_retry::SendResultIds;
use super::producer_retry::SendResultSource;
use super::request_builder::heartbeat_request;
use super::*;
use crate::producer::default_mq_producer::ProducerConfig;
use crate::producer::producer_impl::default_mq_producer_impl::SendPlan;

impl MQClientAPIImpl {
    #[allow(
        clippy::too_many_arguments,
        reason = "existing send wire adapter signature is tracked by the lint debt registry"
    )]
    pub(crate) async fn send_message(
        &self,
        addr: &CheetahString,
        broker_name: &CheetahString,
        msg: &Outgoing,
        plan: &SendPlan,
        request_header: SendMessageRequestHeader,
        deadline: RequestDeadline,
        communication_mode: CommunicationMode,
        send_callback: Option<ArcSendCallback>,
        topic_publish_info: Option<&Arc<TopicPublishInfo>>,
        instance: Option<Arc<MQClientInstance>>,
        retry_times_when_send_failed: u32,
        context: &mut Option<SendMessageContext<'_>>,
        producer: &DefaultMQProducerImpl,
    ) -> Result<Option<SendResult>, RetryInput> {
        let request = plan.build_request(request_header, self.remoting_command_factory());
        let source = SendResultSource {
            outgoing: msg,
            namespace: plan.result_namespace.as_ref(),
        };
        match communication_mode {
            CommunicationMode::Sync => {
                if deadline.is_expired() {
                    return Err(crate::ClientError::timeout("sendMessage", deadline.budget_millis()).into());
                }
                let result = self
                    .send_message_sync(addr, broker_name, source, deadline, request)
                    .await?;
                Ok(Some(result))
            }
            CommunicationMode::Async => {
                if deadline.is_expired() {
                    return Err(crate::ClientError::timeout("sendMessage", deadline.budget_millis()).into());
                }
                self.send_message_async(
                    addr,
                    broker_name,
                    source,
                    deadline,
                    request,
                    send_callback,
                    topic_publish_info,
                    instance,
                    retry_times_when_send_failed,
                    context,
                    producer,
                )
                .await;
                Ok(None)
            }
            CommunicationMode::Oneway => {
                self.remoting_client
                    .invoke_request_oneway_with_deadline(addr, request, deadline)
                    .await
                    .map_err(RetryInput::from)?;
                Ok(None)
            }
        }
    }

    /// Sends a one-way request while transferring an existing resource reservation.
    ///
    /// The returned future completes only after the transport writer accepts the frame or
    /// reports an error. The permit remains charged for the complete queued-write lifetime and
    /// is released by RAII on success, timeout, cancellation, or connection failure.
    ///
    /// # Errors
    ///
    /// Returns an error when the deadline expires, the connection cannot be established, the
    /// reservation cannot be transferred into the transport budget, or the writer fails.
    pub async fn send_oneway_with_permit(
        &self,
        addr: &CheetahString,
        request: RemotingCommand,
        deadline: rocketmq_transport::api::RequestDeadline,
        permit: rocketmq_runtime::ResourcePermit,
    ) -> crate::ClientResult<()> {
        self.remoting_client
            .invoke_oneway_with_permit(addr, request, deadline, permit)
            .await
            .map_err(ClientError::from)
    }

    pub(crate) async fn send_message_simple(
        &self,
        addr: &CheetahString,
        broker_name: &CheetahString,
        msg: &Outgoing,
        plan: &SendPlan,
        request_header: SendMessageRequestHeader,
        deadline: RequestDeadline,
        communication_mode: CommunicationMode,
        context: &mut Option<SendMessageContext<'_>>,
        producer: &DefaultMQProducerImpl,
    ) -> Result<Option<SendResult>, RetryInput> {
        self.send_message(
            addr,
            broker_name,
            msg,
            plan,
            request_header,
            deadline,
            communication_mode,
            None,
            None,
            None,
            0,
            context,
            producer,
        )
        .await
    }

    pub(super) async fn send_message_sync(
        &self,
        addr: &CheetahString,
        broker_name: &CheetahString,
        source: SendResultSource<'_>,
        deadline: RequestDeadline,
        request: RemotingCommand,
    ) -> Result<SendResult, RetryInput> {
        let outcome = self
            .remoting_client
            .invoke_request_with_deadline(Some(addr), request, deadline)
            .await
            .map_err(RetryInput::Transport)?;
        let response = match outcome {
            OutboundRequestResult::Response(response) => response,
            OutboundRequestResult::Rejected(rejection) => return Err(RetryInput::Rejected(rejection)),
            OutboundRequestResult::Contract(contract) => return Err(RetryInput::Contract(contract)),
        };
        match ResponseCode::from(response.code()) {
            ResponseCode::FlushDiskTimeout
            | ResponseCode::FlushSlaveTimeout
            | ResponseCode::SlaveNotAvailable
            | ResponseCode::Success => self
                .process_send_response(broker_name, source, &response, addr)
                .map_err(RetryInput::from),
            _ => Err(RetryInput::Response {
                code: response.code(),
                retry_after: None,
                terminal_error: client_broker_err!(
                    response.code(),
                    response.remark().map_or("".to_string(), |remark| remark.to_string()),
                    addr
                ),
            }),
        }
    }

    pub(super) async fn send_message_async(
        &self,
        addr: &CheetahString,
        broker_name: &CheetahString,
        source: SendResultSource<'_>,
        deadline: RequestDeadline,
        request: RemotingCommand,
        send_callback: Option<ArcSendCallback>,
        topic_publish_info: Option<&Arc<TopicPublishInfo>>,
        instance: Option<Arc<MQClientInstance>>,
        retry_times_when_send_failed: u32,
        context: &mut Option<SendMessageContext<'_>>,
        producer: &DefaultMQProducerImpl,
    ) {
        let msg_topic = source.outgoing.message().topic().clone();
        let result_ids = SendResultIds::from_outgoing(source.outgoing);

        // Clone all necessary data for background task
        let remoting_client = self.remoting_client.clone();
        let client_config = self.client_config.clone();
        let callback_executor = self.callback_executor.clone();
        let current_addr = addr.clone();
        let current_broker_name = broker_name.clone();
        let current_request = request;
        let topic_publish_info_cloned = topic_publish_info.cloned();
        let instance_cloned = instance.clone();
        let mq_fault_strategy = producer.fault_strategy_snapshot();
        let producer_config = producer.producer_config_snapshot();
        let retry_not_store_ok = producer_config.retry_another_broker_when_not_store_ok();
        // Snapshot only the immutable hook capability and context data needed by the callback.
        let context_data = context.as_ref().map(|c| AsyncSendHookContext {
            producer_group: c.producer_group.as_ref().cloned(),
            broker_addr: c.broker_addr.as_ref().cloned(),
            born_host: c.born_host.as_ref().cloned(),
            communication_mode: c.communication_mode,
            msg_type: c.msg_type,
            namespace: c.namespace.as_ref().cloned(),
            mq_trace_context: c.mq_trace_context.clone(),
            hooks: producer.send_message_hooks(),
            mq: c.mq.cloned(),
            message_trace_snapshot: c.message_trace_snapshot.clone(),
            trace_start_time: c.trace_start_time,
        });

        Self::send_message_async_impl(
            remoting_client,
            client_config,
            callback_executor,
            mq_fault_strategy,
            current_addr,
            current_broker_name,
            msg_topic,
            source.namespace,
            result_ids,
            deadline,
            current_request,
            send_callback,
            topic_publish_info_cloned,
            instance_cloned,
            retry_times_when_send_failed,
            producer_config,
            retry_not_store_ok,
            context_data,
        )
        .await;
    }

    /// Background task implementation for async message sending.
    #[allow(clippy::type_complexity)]
    #[allow(
        clippy::too_many_arguments,
        reason = "existing asynchronous send context is tracked by the lint debt registry"
    )]
    pub(super) async fn send_message_async_impl(
        remoting_client: Arc<RemotingClient<ClientRemotingProcessor>>,
        client_config: Arc<ClientConfig>,
        callback_executor: ClientCallbackExecutor,
        mq_fault_strategy: MQFaultStrategy,
        mut current_addr: CheetahString,
        mut current_broker_name: CheetahString,
        msg_topic: CheetahString,
        result_namespace: Option<&CheetahString>,
        result_ids: SendResultIds,
        deadline: RequestDeadline,
        current_request: RemotingCommand,
        send_callback: Option<ArcSendCallback>,
        mut topic_publish_info: Option<Arc<TopicPublishInfo>>,
        instance: Option<Arc<MQClientInstance>>,
        retry_times_when_send_failed: u32,
        producer_config: Arc<ProducerConfig>,
        retry_not_store_ok: bool,
        mut context_data: Option<AsyncSendHookContext>,
    ) {
        let retry_response_codes = producer_config.retry_response_codes();
        let max_attempts = retry_times_when_send_failed.saturating_add(1);
        let mut retry_count = 0_u32;
        let mut retry_request = AsyncRetryRequest::new(current_request);
        let mut last_error = None;
        let mut refresh_route_before_send = false;
        let mut pending_target = None;

        loop {
            if deadline.is_expired() {
                let err = Arc::new(last_error.take().unwrap_or(crate::ClientError::timeout(
                    "sendMessageAsync",
                    deadline.budget_millis(),
                )));
                Self::execute_async_send_hook_after(&context_data, None, Some(Arc::clone(&err)));
                Self::notify_send_callback_exception(&callback_executor, &send_callback, err.as_ref()).await;
                return;
            }

            let attempt = retry_count.saturating_add(1);
            if refresh_route_before_send {
                match Self::refresh_async_retry_route(
                    &mq_fault_strategy,
                    &mut topic_publish_info,
                    instance.as_ref(),
                    &current_broker_name,
                    deadline,
                    &msg_topic,
                )
                .await
                {
                    Ok(target) => {
                        pending_target = Some(target);
                        refresh_route_before_send = false;
                        if deadline.is_expired() {
                            continue;
                        }
                    }
                    Err(input) => {
                        if Self::handle_async_route_refresh_failure(
                            input,
                            &mut retry_request,
                            &mut retry_count,
                            max_attempts,
                            attempt,
                            deadline,
                            &mut last_error,
                            &mut refresh_route_before_send,
                            &current_addr,
                            &callback_executor,
                            &send_callback,
                            &context_data,
                        )
                        .await
                        {
                            continue;
                        }
                        return;
                    }
                }
            }
            let begin_attempt_time = Instant::now();
            let keep_request_for_retry = attempt < max_attempts;
            if let Some(target) = pending_target.take() {
                if let Err(error) = target.apply(
                    retry_request.template_mut(),
                    &mut current_addr,
                    &mut current_broker_name,
                    &mut context_data,
                    client_config.vip_channel_enabled,
                ) {
                    Self::finish_async_retry_failure(error, &callback_executor, &send_callback, &context_data).await;
                    return;
                }
            }
            let attempt_request = retry_request.next_attempt(keep_request_for_retry);
            let result = remoting_client
                .invoke_request_with_deadline(Some(&current_addr), attempt_request, deadline)
                .await;
            let cost = (Instant::now() - begin_attempt_time).as_millis() as u64;

            match result {
                Ok(OutboundRequestResult::Response(response)) => {
                    // Determine send status
                    let response_code = ResponseCode::from(response.code());
                    let send_status = match response_code {
                        ResponseCode::FlushDiskTimeout => SendStatus::FlushDiskTimeout,
                        ResponseCode::FlushSlaveTimeout => SendStatus::FlushSlaveTimeout,
                        ResponseCode::SlaveNotAvailable => SendStatus::SlaveNotAvailable,
                        ResponseCode::Success => SendStatus::SendOk,
                        _ => {
                            let input = RetryInput::Response {
                                code: response.code(),
                                retry_after: None,
                                terminal_error: client_broker_err!(
                                    response.code(),
                                    response.remark().map_or("".to_string(), |s| s.to_string()),
                                    &current_addr
                                ),
                            };
                            if Self::handle_async_retry_input(
                                &mq_fault_strategy,
                                &mut topic_publish_info,
                                instance.as_ref(),
                                &current_broker_name,
                                &current_addr,
                                &mut pending_target,
                                &mut retry_request,
                                &mut retry_count,
                                &mut last_error,
                                &mut refresh_route_before_send,
                                max_attempts,
                                attempt,
                                deadline,
                                retry_response_codes,
                                input,
                                cost,
                                &msg_topic,
                                &callback_executor,
                                &send_callback,
                                &context_data,
                            )
                            .await
                            {
                                continue;
                            }
                            return;
                        }
                    };

                    // Try to decode response header and build SendResult
                    match response.decode_command_custom_header_fast::<SendMessageResponseHeader>() {
                        Ok(response_header) => {
                            let send_result = match result_ids.build_result(
                                &msg_topic,
                                result_namespace,
                                &current_broker_name,
                                send_status,
                                &response_header,
                                &response,
                            ) {
                                Ok(result) => result,
                                Err(err_obj) => {
                                    mq_fault_strategy
                                        .update_fault_item(current_broker_name.clone(), cost, true, true)
                                        .await;
                                    let err_obj = Arc::new(err_obj);
                                    Self::execute_async_send_hook_after(
                                        &context_data,
                                        None,
                                        Some(Arc::clone(&err_obj)),
                                    );
                                    Self::notify_send_callback_exception(
                                        &callback_executor,
                                        &send_callback,
                                        err_obj.as_ref(),
                                    )
                                    .await;
                                    return;
                                }
                            };

                            let status_input = RetryInput::SendStatus(send_result.send_status);
                            let status_action = RetryPolicy::decide(
                                RetryContext {
                                    operation: RetryOperation::ProducerSend,
                                    idempotency: RetryIdempotency::NonIdempotent,
                                    attempt,
                                    max_attempts,
                                    remaining: deadline.remaining(),
                                    producer_retry_response_codes: Some(retry_response_codes),
                                    retry_not_store_ok,
                                },
                                &status_input,
                            );
                            if status_action != RetryAction::Stop {
                                match Self::execute_async_retry_action(
                                    status_action,
                                    &mq_fault_strategy,
                                    &mut topic_publish_info,
                                    instance.as_ref(),
                                    &current_broker_name,
                                    &mut pending_target,
                                    deadline,
                                    &msg_topic,
                                )
                                .await
                                {
                                    Ok(true) => {
                                        last_error = Some(
                                            crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                                                status_input,
                                                Some(&current_addr),
                                            ),
                                        );
                                        retry_count = retry_count.saturating_add(1);
                                        retry_request.set_retry_opaque(RemotingCommand::create_new_request_id());
                                        continue;
                                    }
                                    Ok(false) => {}
                                    Err(input) => {
                                        if Self::handle_async_route_refresh_failure(
                                            input,
                                            &mut retry_request,
                                            &mut retry_count,
                                            max_attempts,
                                            attempt,
                                            deadline,
                                            &mut last_error,
                                            &mut refresh_route_before_send,
                                            &current_addr,
                                            &callback_executor,
                                            &send_callback,
                                            &context_data,
                                        )
                                        .await
                                        {
                                            continue;
                                        }
                                        return;
                                    }
                                }
                            }

                            // Success: update fault item and invoke callback
                            mq_fault_strategy
                                .update_fault_item(current_broker_name.clone(), cost, false, true)
                                .await;
                            Self::execute_async_send_hook_after(&context_data, Some(&send_result), None);
                            Self::notify_send_callback_success(&callback_executor, &send_callback, &send_result).await;
                            return;
                        }
                        Err(source) => {
                            mq_fault_strategy
                                .update_fault_item(current_broker_name.clone(), cost, true, true)
                                .await;
                            let context = rocketmq_error::ErrorContext::new()
                                .with_text(
                                    rocketmq_error::fields::OPERATION_DIAGNOSTIC,
                                    "decode SendMessageResponseHeader",
                                )
                                .with_secret_presence(rocketmq_error::fields::SOURCE_PRESENT);
                            let err_obj = Arc::new(ClientError::from_shared(Arc::new(
                                rocketmq_error::Error::caused_by(&rocketmq_error::CORE_SERIALIZATION_FAILED, source)
                                    .with_context(context),
                            )));
                            Self::execute_async_send_hook_after(&context_data, None, Some(Arc::clone(&err_obj)));
                            Self::notify_send_callback_exception(&callback_executor, &send_callback, err_obj.as_ref())
                                .await;
                            return;
                        }
                    }
                }
                Ok(OutboundRequestResult::Rejected(rejection)) => {
                    let input = RetryInput::Rejected(rejection);
                    if Self::handle_async_retry_input(
                        &mq_fault_strategy,
                        &mut topic_publish_info,
                        instance.as_ref(),
                        &current_broker_name,
                        &current_addr,
                        &mut pending_target,
                        &mut retry_request,
                        &mut retry_count,
                        &mut last_error,
                        &mut refresh_route_before_send,
                        max_attempts,
                        attempt,
                        deadline,
                        retry_response_codes,
                        input,
                        cost,
                        &msg_topic,
                        &callback_executor,
                        &send_callback,
                        &context_data,
                    )
                    .await
                    {
                        continue;
                    }
                    return;
                }
                Ok(OutboundRequestResult::Contract(contract)) => {
                    let input = RetryInput::Contract(contract);
                    if Self::handle_async_retry_input(
                        &mq_fault_strategy,
                        &mut topic_publish_info,
                        instance.as_ref(),
                        &current_broker_name,
                        &current_addr,
                        &mut pending_target,
                        &mut retry_request,
                        &mut retry_count,
                        &mut last_error,
                        &mut refresh_route_before_send,
                        max_attempts,
                        attempt,
                        deadline,
                        retry_response_codes,
                        input,
                        cost,
                        &msg_topic,
                        &callback_executor,
                        &send_callback,
                        &context_data,
                    )
                    .await
                    {
                        continue;
                    }
                    return;
                }
                Err(error) => {
                    let input = RetryInput::Transport(error);
                    error!("send message async operational failure");
                    if Self::handle_async_retry_input(
                        &mq_fault_strategy,
                        &mut topic_publish_info,
                        instance.as_ref(),
                        &current_broker_name,
                        &current_addr,
                        &mut pending_target,
                        &mut retry_request,
                        &mut retry_count,
                        &mut last_error,
                        &mut refresh_route_before_send,
                        max_attempts,
                        attempt,
                        deadline,
                        retry_response_codes,
                        input,
                        cost,
                        &msg_topic,
                        &callback_executor,
                        &send_callback,
                        &context_data,
                    )
                    .await
                    {
                        continue;
                    }
                    return;
                }
            }
        }
    }

    pub async fn send_heartbeat(
        &self,
        addr: &CheetahString,
        heartbeat_data: &HeartbeatData,
        timeout_millis: u64,
    ) -> crate::ClientResult<(i32, Option<RemotingCommand>)> {
        let request = heartbeat_request(&self.command_factory, heartbeat_data, self.client_config.language)?;
        let outcome = self
            .remoting_client
            .invoke_request(Some(addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Rejected(rejection),
                        Some(addr),
                    ),
                );
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Contract(contract),
                        Some(addr),
                    ),
                );
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) == ResponseCode::Success {
            return Ok((response.version(), Some(response)));
        }
        Err(client_broker_err!(
            response.code(),
            response.remark().map_or("".to_string(), |s| s.to_string()),
            addr
        ))
    }

    pub async fn send_heartbeat_oneway(
        &self,
        addr: &CheetahString,
        heartbeat_data: &HeartbeatData,
        timeout_millis: u64,
    ) -> crate::ClientResult<()> {
        let request = heartbeat_request(&self.command_factory, heartbeat_data, self.client_config.language)?;
        self.remoting_client
            .invoke_request_oneway(addr, request, timeout_millis)
            .await
            .map_err(ClientError::from)
    }

    pub async fn register_client(
        &self,
        addr: &CheetahString,
        heartbeat_data: &HeartbeatData,
        timeout_millis: u64,
    ) -> crate::ClientResult<bool> {
        let request = heartbeat_request(&self.command_factory, heartbeat_data, self.client_config.language)?;
        let outcome = self
            .remoting_client
            .invoke_request(Some(addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Rejected(rejection),
                        Some(addr),
                    ),
                );
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Contract(contract),
                        Some(addr),
                    ),
                );
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        Ok(ResponseCode::from(response.code()) == ResponseCode::Success)
    }

    pub async fn send_heartbeat_v2(
        &self,
        addr: &CheetahString,
        heartbeat_data: &HeartbeatData,
        timeout_millis: u64,
    ) -> crate::ClientResult<HeartbeatV2Result> {
        let request = heartbeat_request(&self.command_factory, heartbeat_data, self.client_config.language)?;
        let outcome = self
            .remoting_client
            .invoke_request(Some(addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Rejected(rejection),
                        Some(addr),
                    ),
                );
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Contract(contract),
                        Some(addr),
                    ),
                );
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) == ResponseCode::Success {
            return Ok(HeartbeatV2Result::from_response(&response));
        }
        Err(client_broker_err!(
            response.code(),
            response.remark().map_or("".to_string(), |s| s.to_string()),
            addr
        ))
    }

    pub async fn check_client_in_broker(
        &self,
        broker_addr: &str,
        consumer_group: &str,
        client_id: &str,
        subscription_data: &SubscriptionData,
        timeout_millis: u64,
    ) -> ClientResult<()> {
        let mut request = self.create_remoting_command(RequestCode::CheckClientConfig);
        let body = CheckClientRequestBody::new(
            client_id.to_string(),
            consumer_group.to_string(),
            subscription_data.clone(),
        );
        request.set_body_mut_ref(body.encode()?);
        let broker_addr = mix_all::broker_vip_channel(self.client_config.vip_channel_enabled, broker_addr);
        let outcome = self
            .remoting_client
            .invoke_request(Some(&broker_addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Rejected(rejection),
                        Some(&broker_addr),
                    ),
                );
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Contract(contract),
                        Some(&broker_addr),
                    ),
                );
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) != ResponseCode::Success {
            return Err(mq_client_err!(
                response.code(),
                response.remark().map_or("".to_string(), |s| s.to_string())
            ));
        }
        Ok(())
    }

    pub async fn recall_message(
        &self,
        addr: &str,
        request_header: RecallMessageRequestHeader,
        timeout_millis: u64,
    ) -> crate::ClientResult<String> {
        let request = self.create_request_command(RequestCode::RecallMessage, request_header);

        let remote_addr = CheetahString::from_slice(addr);
        let outcome = self
            .remoting_client
            .invoke_request(Some(&remote_addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Rejected(rejection),
                        Some(&remote_addr),
                    ),
                );
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(
                    crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                        RetryInput::Contract(contract),
                        Some(&remote_addr),
                    ),
                );
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };

        match ResponseCode::from(response.code()) {
            ResponseCode::Success => {
                // Decode RecallMessageResponseHeader from response
                match response.decode_command_custom_header::<RecallMessageResponseHeader>() {
                    Ok(header) => Ok(header.msg_id().to_string()),
                    Err(_) => {
                        // Fallback to remark if header decode fails
                        Ok(response.remark().map_or(String::new(), |s| s.to_string()))
                    }
                }
            }
            _ => Err(client_broker_err!(
                response.code(),
                response.remark().map_or(String::new(), |s| s.to_string()),
                addr
            )),
        }
    }

    pub async fn recall_message_async<F>(
        &self,
        addr: &CheetahString,
        request_header: RecallMessageRequestHeader,
        timeout_millis: u64,
        invoke_callback: F,
    ) -> crate::ClientResult<()>
    where
        F: FnOnce(crate::ClientResult<RemotingCommand>) + Send,
    {
        let request = self.create_request_command(RequestCode::RecallMessage, request_header);
        let outcome = self
            .remoting_client
            .invoke_request(Some(addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => Ok(response),
            Ok(OutboundRequestResult::Rejected(rejection)) => Err(
                crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                    RetryInput::Rejected(rejection),
                    Some(addr),
                ),
            ),
            Ok(OutboundRequestResult::Contract(contract)) => Err(
                crate::producer::producer_impl::default_mq_producer_impl::producer_retry_input_error(
                    RetryInput::Contract(contract),
                    Some(addr),
                ),
            ),
            Err(error) => Err(ClientError::from_shared(error.into_shared_error())),
        };
        invoke_callback(response);
        Ok(())
    }
}
