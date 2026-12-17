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

use super::*;

#[cfg(test)]
mod pop_response_tests;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_transport::api::OutboundRequestResult;
use rocketmq_transport::api::RequestDeadline;

/// Decodes a POP response up to the first record that cannot be decoded. Receipts are matched to
/// the Broker's offset lists by position, so the messages before that record keep valid receipts.
/// The records after it get no receipt; the Broker makes them visible again after the invisible
/// time, as the Java client's prefix decode leads to.
///
/// Retrying the undecodable record itself can never succeed. When its topic and store metadata
/// are still readable, it is returned without body or properties, so that it can get a receipt
/// and be moved to the dead-letter queue.
fn decode_pop_messages(
    body: &bytes::Bytes,
    read_body: bool,
    decompress_body: bool,
    broker_name: &CheetahString,
    topic: &CheetahString,
) -> crate::ClientResult<(Vec<StoredMessage>, Option<StoredMessage>)> {
    let policy = rocketmq_protocol::message::frame::ReadPolicy {
        read_body,
        decompress_body,
        check_crc: false,
    };
    let decoded = rocketmq_protocol::message::frame::decode_batch_until_invalid(body, policy)
        .map_err(crate::ClientError::decode_stored_message)?;
    let undecodable = decoded.skipped.into_iter().next().and_then(|skipped| {
        warn!(
            "stopped at an undecodable message in a POP response, broker={}, topic={}, record={}, queue_offset={:?},              not delivered after it={}, error={}",
            broker_name, topic, skipped.index, skipped.queue_offset, decoded.unread, skipped.error
        );
        skipped.header.map(|header| StoredMessage {
            topic: header.topic,
            meta: header.meta,
            ..Default::default()
        })
    });
    Ok((decoded.messages, undecodable))
}

impl MQClientAPIImpl {
    pub async fn get_max_offset(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timeout_millis: u64,
    ) -> crate::ClientResult<i64> {
        let request_header = GetMaxOffsetRequestHeader {
            topic: message_queue.topic().clone(),
            queue_id: message_queue.queue_id(),
            committed: false,
            topic_request_header: Some(TopicRequestHeader {
                rpc_request_header: Some(RpcRequestHeader {
                    broker_name: Some(message_queue.broker_name().clone()),
                    ..Default::default()
                }),
                lo: None,
            }),
        };

        let request = self.create_request_command(RequestCode::GetMaxOffset, request_header);

        let outcome = self
            .remoting_client
            .invoke_request(
                Some(&mix_all::broker_vip_channel(
                    self.client_config.vip_channel_enabled,
                    addr,
                )),
                request,
                timeout_millis,
            )
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(consumer_request_error(
                    "get_max_offset",
                    RetryInput::Rejected(rejection),
                ));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(consumer_request_error("get_max_offset", RetryInput::Contract(contract)));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) == ResponseCode::Success {
            let response_header = response.decode_command_custom_header::<GetMaxOffsetResponseHeader>()?;
            return Ok(response_header.offset);
        }
        Err(client_broker_err!(
            response.code(),
            response.remark().map_or("".to_string(), |s| s.to_string()),
            addr
        ))
    }

    pub async fn get_min_offset(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timeout_millis: u64,
    ) -> crate::ClientResult<i64> {
        let request_header = GetMinOffsetRequestHeader {
            topic: message_queue.topic().clone(),
            queue_id: message_queue.queue_id(),
            topic_request_header: Some(TopicRequestHeader {
                rpc_request_header: Some(RpcRequestHeader {
                    broker_name: Some(message_queue.broker_name().clone()),
                    ..Default::default()
                }),
                lo: None,
            }),
        };

        let request = self.create_request_command(RequestCode::GetMinOffset, request_header);

        let outcome = self
            .remoting_client
            .invoke_request(
                Some(&mix_all::broker_vip_channel(
                    self.client_config.vip_channel_enabled,
                    addr,
                )),
                request,
                timeout_millis,
            )
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(consumer_request_error(
                    "get_min_offset",
                    RetryInput::Rejected(rejection),
                ));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(consumer_request_error("get_min_offset", RetryInput::Contract(contract)));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) == ResponseCode::Success {
            let response_header = response.decode_command_custom_header::<GetMinOffsetResponseHeader>()?;
            return Ok(response_header.offset);
        }
        Err(client_broker_err!(
            response.code(),
            response.remark().map_or("".to_string(), |s| s.to_string()),
            addr
        ))
    }

    pub async fn get_earliest_msg_store_time(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timeout_millis: u64,
    ) -> crate::ClientResult<i64> {
        let request_header = GetEarliestMsgStoretimeRequestHeader {
            topic: message_queue.topic().clone(),
            queue_id: message_queue.queue_id(),
            topic_request_header: Some(TopicRequestHeader {
                rpc_request_header: Some(RpcRequestHeader {
                    broker_name: Some(message_queue.broker_name().clone()),
                    ..Default::default()
                }),
                lo: None,
            }),
        };

        let request = self.create_request_command(RequestCode::GetEarliestMsgStoreTime, request_header);

        let outcome = self
            .remoting_client
            .invoke_request(
                Some(&mix_all::broker_vip_channel(
                    self.client_config.vip_channel_enabled,
                    addr,
                )),
                request,
                timeout_millis,
            )
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(consumer_request_error(
                    "get_earliest_msg_store_time",
                    RetryInput::Rejected(rejection),
                ));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(consumer_request_error(
                    "get_earliest_msg_store_time",
                    RetryInput::Contract(contract),
                ));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) == ResponseCode::Success {
            let response_header = response.decode_command_custom_header::<GetEarliestMsgStoretimeResponseHeader>()?;
            return Ok(response_header.timestamp);
        }
        Err(client_broker_err!(
            response.code(),
            response.remark().map_or("".to_string(), |s| s.to_string()),
            addr
        ))
    }

    pub async fn get_earliest_msg_storetime(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timeout_millis: u64,
    ) -> crate::ClientResult<i64> {
        self.get_earliest_msg_store_time(addr, message_queue, timeout_millis)
            .await
    }

    /// Searches for the queue offset whose store timestamp is closest to `timestamp`.
    ///
    /// When `boundary_type` is [`BoundaryType::Lower`], the returned offset is the earliest one
    /// whose store timestamp is greater than or equal to `timestamp`.  When
    /// [`BoundaryType::Upper`], the latest such offset is returned.
    ///
    /// Mirrors `MQClientAPIImpl.searchOffset` in the Java implementation.
    ///
    /// # Errors
    ///
    /// Returns an error if the broker returns a non-success response code or is unreachable.
    pub async fn search_offset_by_timestamp(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timestamp: i64,
        boundary_type: BoundaryType,
        timeout_millis: u64,
    ) -> crate::ClientResult<i64> {
        self.search_offset_by_timestamp_with_lo(addr, message_queue, timestamp, boundary_type, timeout_millis, None)
            .await
    }

    pub(crate) async fn search_offset_by_timestamp_with_lo(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timestamp: i64,
        boundary_type: BoundaryType,
        timeout_millis: u64,
        lo: Option<bool>,
    ) -> crate::ClientResult<i64> {
        let request_header = SearchOffsetRequestHeader {
            topic: message_queue.topic().clone(),
            lite_topic: None,
            queue_id: message_queue.queue_id(),
            timestamp,
            boundary_type,
            topic_request_header: Some(TopicRequestHeader {
                rpc_request_header: Some(RpcRequestHeader {
                    broker_name: Some(message_queue.broker_name().clone()),
                    ..Default::default()
                }),
                lo,
            }),
        };
        let request = self.create_request_command(RequestCode::SearchOffsetByTimestamp, request_header);
        let outcome = self
            .remoting_client
            .invoke_request(
                Some(&mix_all::broker_vip_channel(
                    self.client_config.vip_channel_enabled,
                    addr,
                )),
                request,
                timeout_millis,
            )
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(consumer_request_error(
                    "search_offset_by_timestamp",
                    RetryInput::Rejected(rejection),
                ));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(consumer_request_error(
                    "search_offset_by_timestamp",
                    RetryInput::Contract(contract),
                ));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) == ResponseCode::Success {
            let response_header = response.decode_command_custom_header::<SearchOffsetResponseHeader>()?;
            return Ok(response_header.offset);
        }
        Err(client_broker_err!(
            response.code(),
            response.remark().map_or("".to_string(), |s| s.to_string()),
            addr
        ))
    }

    pub async fn search_offset(
        &self,
        addr: &str,
        message_queue: &MessageQueue,
        timestamp: i64,
        boundary_type: BoundaryType,
        timeout_millis: u64,
    ) -> crate::ClientResult<i64> {
        self.search_offset_by_timestamp(addr, message_queue, timestamp, boundary_type, timeout_millis)
            .await
    }

    pub async fn set_message_request_mode(
        &self,
        broker_addr: &CheetahString,
        topic: &CheetahString,
        consumer_group: &CheetahString,
        mode: MessageRequestMode,
        pop_share_queue_num: i32,
        timeout_millis: u64,
    ) -> crate::ClientResult<()> {
        let body = SetMessageRequestModeRequestBody {
            topic: topic.clone(),
            consumer_group: consumer_group.clone(),
            mode,
            pop_share_queue_num,
        };
        let request = self
            .create_remoting_command(RequestCode::SetMessageRequestMode)
            .set_body(body.encode()?);
        let outcome = self
            .remoting_client
            .invoke_request(
                Some(&mix_all::broker_vip_channel(
                    self.client_config.vip_channel_enabled,
                    broker_addr,
                )),
                request,
                timeout_millis,
            )
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(consumer_request_error(
                    "set_message_request_mode",
                    RetryInput::Rejected(rejection),
                ));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(consumer_request_error(
                    "set_message_request_mode",
                    RetryInput::Contract(contract),
                ));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        if ResponseCode::from(response.code()) != ResponseCode::Success {
            return Err(mq_client_err!(
                response.code(),
                response.remark().cloned().unwrap_or_default().to_string()
            ));
        }
        Ok(())
    }

    pub(crate) async fn query_assignment(
        &self,
        addr: &CheetahString,
        topic: CheetahString,
        consumer_group: CheetahString,
        client_id: CheetahString,
        strategy_name: CheetahString,
        message_model: MessageModel,
        deadline: RequestDeadline,
    ) -> Result<Option<HashSet<MessageQueueAssignment>>, RetryInput> {
        let request_body = QueryAssignmentRequestBody {
            topic,
            consumer_group,
            client_id,
            strategy_name,
            message_model,
        };
        let request = self.create_request(RequestCode::QueryAssignment, request_body.encode()?);
        let outcome = self
            .remoting_client
            .invoke_request_with_deadline(
                Some(&mix_all::broker_vip_channel(
                    self.client_config.vip_channel_enabled,
                    addr,
                )),
                request,
                deadline,
            )
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => return Err(RetryInput::Rejected(rejection)),
            Ok(OutboundRequestResult::Contract(contract)) => return Err(RetryInput::Contract(contract)),
            Err(error) => return Err(RetryInput::Transport(error)),
        };

        if ResponseCode::from(response.code()) == ResponseCode::Success {
            let body = response.body();
            if let Some(body) = body {
                let assignment = QueryAssignmentResponseBody::decode(body.as_ref());
                if let Ok(assignment) = assignment {
                    return Ok(Some(assignment.message_queue_assignments));
                }
            }
            return Ok(None);
        }

        let code = response.code();
        Err(RetryInput::Response {
            code,
            retry_after: None,
            terminal_error: client_broker_err!(code, response.remark().map_or("".to_string(), |s| s.to_string()), addr),
        })
    }

    pub async fn change_invisible_time_async(
        &self,
        broker_name: &CheetahString,
        addr: &CheetahString,
        request_header: ChangeInvisibleTimeRequestHeader,
        timeout_millis: u64,
        ack_callback: impl AckCallback,
    ) -> crate::ClientResult<()> {
        let offset = request_header.offset;
        let topic = request_header.topic.clone();
        let queue_id = request_header.queue_id;
        let request = self.create_request_command(RequestCode::ChangeMessageInvisibleTime, request_header);
        match self
            .remoting_client
            .invoke_request(Some(addr), request, timeout_millis)
            .await
        {
            Ok(OutboundRequestResult::Response(response)) => {
                let response_header = response.decode_command_custom_header::<ChangeInvisibleTimeResponseHeader>()?;
                let ack_result = if ResponseCode::from(response.code()) == ResponseCode::Success {
                    AckResult {
                        status: AckStatus::Ok,
                        pop_time: response_header.pop_time as i64,
                        extra_info: CheetahString::from_string(format!(
                            "{}{}{}",
                            ExtraInfoUtil::build_extra_info(
                                offset,
                                response_header.pop_time as i64,
                                response_header.invisible_time,
                                response_header.revive_qid,
                                &topic,
                                broker_name,
                                queue_id,
                            ),
                            MessageConst::KEY_SEPARATOR,
                            offset
                        )),
                    }
                } else {
                    AckResult {
                        status: AckStatus::NotExist,
                        ..Default::default()
                    }
                };
                let _ = self
                    .callback_executor
                    .execute(async { ack_callback.on_success(ack_result) })
                    .await;
            }
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                let error = consumer_request_error("change_invisible_time", RetryInput::Rejected(rejection));
                let _ = self
                    .callback_executor
                    .execute(async { ack_callback.on_exception(error) })
                    .await;
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                let error = consumer_request_error("change_invisible_time", RetryInput::Contract(contract));
                let _ = self
                    .callback_executor
                    .execute(async { ack_callback.on_exception(error) })
                    .await;
            }
            Err(error) => {
                let error = ClientError::from_shared(error.into_shared_error());
                let _ = self
                    .callback_executor
                    .execute(async { ack_callback.on_exception(error) })
                    .await;
            }
        };
        Ok(())
    }

    pub async fn pop_message_async<PC>(
        self: Arc<Self>,
        broker_name: &CheetahString,
        addr: &CheetahString,
        request_header: PopMessageRequestHeader,
        timeout_millis: u64,
        pop_callback: PC,
    ) -> crate::ClientResult<()>
    where
        PC: PopCallback + 'static,
    {
        let service_context = self.service_context.clone();
        let tracker = self.background_tasks.clone();
        let shutdown_token = self.background_shutdown.clone();
        let broker_name = broker_name.clone();
        let addr = addr.clone();
        let topic = request_header.topic.clone();
        let order = request_header.order.unwrap_or_default();
        let callback_executor = self.callback_executor.clone();
        let request = self.create_request_command(RequestCode::PopMessage, request_header);
        let request_task = async move {
            let outcome = self
                .remoting_client
                .invoke_request(Some(&addr), request, timeout_millis)
                .await;
            let response = match outcome {
                Ok(OutboundRequestResult::Response(response)) => response,
                Ok(OutboundRequestResult::Rejected(rejection)) => {
                    return Err(consumer_request_error("pop_message", RetryInput::Rejected(rejection)));
                }
                Ok(OutboundRequestResult::Contract(contract)) => {
                    return Err(consumer_request_error("pop_message", RetryInput::Contract(contract)));
                }
                Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
            };
            self.process_pop_response(&broker_name, response, &topic, order)
        };
        Self::spawn_pop_callback_task(
            &service_context,
            &tracker,
            &shutdown_token,
            callback_executor,
            request_task,
            pop_callback,
        );
        Ok(())
    }

    pub async fn pop_lite_message_async<PC>(
        self: Arc<Self>,
        broker_name: &CheetahString,
        addr: &CheetahString,
        request_header: PopLiteMessageRequestHeader,
        timeout_millis: u64,
        pop_callback: PC,
    ) -> crate::ClientResult<()>
    where
        PC: PopCallback + 'static,
    {
        let service_context = self.service_context.clone();
        let tracker = self.background_tasks.clone();
        let shutdown_token = self.background_shutdown.clone();
        let broker_name = broker_name.clone();
        let addr = addr.clone();
        let bind_topic = request_header.topic.clone();
        let callback_executor = self.callback_executor.clone();
        let request = self.create_request_command(RequestCode::PopLiteMessage, request_header);
        let request_task = async move {
            let outcome = self
                .remoting_client
                .invoke_request(Some(&addr), request, timeout_millis)
                .await;
            let response = match outcome {
                Ok(OutboundRequestResult::Response(response)) => response,
                Ok(OutboundRequestResult::Rejected(rejection)) => {
                    return Err(consumer_request_error(
                        "pop_lite_message",
                        RetryInput::Rejected(rejection),
                    ));
                }
                Ok(OutboundRequestResult::Contract(contract)) => {
                    return Err(consumer_request_error(
                        "pop_lite_message",
                        RetryInput::Contract(contract),
                    ));
                }
                Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
            };
            self.process_pop_lite_response(&broker_name, response, &bind_topic)
        };
        Self::spawn_pop_callback_task(
            &service_context,
            &tracker,
            &shutdown_token,
            callback_executor,
            request_task,
            pop_callback,
        );
        Ok(())
    }

    pub(super) fn process_pop_response(
        &self,
        broker_name: &CheetahString,
        response: RemotingCommand,
        topic: &CheetahString,
        is_order: bool,
    ) -> crate::ClientResult<PopResult> {
        let response_code = ResponseCode::from(response.code());
        let (pop_status, msg_found_list, undecodable) = match response_code {
            ResponseCode::Success => {
                let raw_response_code = response.code();
                let body = response
                    .get_body()
                    .ok_or_else(|| client_broker_err!(raw_response_code, "PopMessage response body is empty"))?;
                let (messages, undecodable) = decode_pop_messages(
                    body,
                    self.client_config.decode_read_body,
                    self.client_config.decode_decompress_body,
                    broker_name,
                    topic,
                )?;
                (PopStatus::Found, messages, undecodable)
            }
            ResponseCode::PollingFull => (PopStatus::PollingFull, vec![], None),
            ResponseCode::PollingTimeout | ResponseCode::PullNotFound => (PopStatus::PollingNotFound, vec![], None),
            _ => {
                return Err(client_broker_err!(
                    response.code(),
                    response.remark().cloned().unwrap_or_default()
                ))
            }
        };
        let mut pop_result = PopResult {
            pop_status,
            msg_found_list: Some(msg_found_list),
            ..Default::default()
        };
        if pop_result.pop_status != PopStatus::Found {
            return Ok(pop_result);
        }
        // The undecodable record directly follows the decoded ones, so appending it keeps every
        // position and gives it the receipt a decodable record would get there. LMQ receipts need
        // dispatch properties that it does not have.
        let undecodable = undecodable.filter(|_| !mix_all::is_lmq(Some(topic.as_str())));
        let receipt_for_undecodable = undecodable.is_some();
        if let Some(record) = undecodable {
            pop_result.msg_found_list.get_or_insert_with(Vec::new).push(record);
        }
        let response_header = response.decode_command_custom_header::<PopMessageResponseHeader>()?;
        pop_result.rest_num = response_header.rest_num;
        // it is a pop command if pop time greater than 0, we should set the check point info to
        // extraInfo field
        pop_result.invisible_time = response_header.invisible_time;
        pop_result.pop_time = response_header.pop_time;
        let start_offset_info = ExtraInfoUtil::parse_start_offset_info(
            response_header
                .start_offset_info
                .as_ref()
                .unwrap_or(&CheetahString::from_slice("")),
        )?;
        let msg_offset_info = ExtraInfoUtil::parse_msg_offset_info(
            response_header
                .msg_offset_info
                .as_ref()
                .unwrap_or(&CheetahString::from_slice("")),
        )?;
        let order_count_info = ExtraInfoUtil::parse_order_count_info(
            response_header
                .order_count_info
                .as_ref()
                .unwrap_or(&CheetahString::from_slice("")),
        )?;
        let sort_map = Self::build_queue_offset_sorted_map(
            topic.as_str(),
            pop_result
                .msg_found_list
                .as_ref()
                .map_or(&[] as &[StoredMessage], |v| v.as_slice()),
        )?;
        // Every message of one response gets the same first-pop time and namespace-free topic.
        let first_pop_time = cheetah_from_integer(response_header.pop_time);
        let topic_without_namespace: CheetahString = NamespaceUtil::without_namespace_with_namespace(
            topic.as_str(),
            self.client_config.namespace.as_deref().unwrap_or_default(),
        )
        .into();
        let mut extra_info_by_queue: HashMap<(CheetahString, i32), CheetahString> = HashMap::with_capacity(5);
        // Lookup keys for the start offset, message offset and order count tables, reused per message.
        let mut queue_id_key = String::new();
        let mut queue_offset_key = String::new();
        for message in pop_result.msg_found_list.as_mut().map_or(&mut vec![], |v| v) {
            if start_offset_info.is_empty() {
                let extra_info = extra_info_by_queue
                    .entry((message.topic().clone(), message.queue_id()))
                    .or_insert_with(|| {
                        ExtraInfoUtil::build_extra_info_cheetah(
                            message.queue_offset(),
                            response_header.pop_time as i64,
                            response_header.invisible_time as i64,
                            response_header.revive_qid as i32,
                            message.topic(),
                            broker_name,
                            message.queue_id(),
                        )
                    });
                let pop_ck = CheetahString::concat(&[
                    extra_info.as_str(),
                    MessageConst::KEY_SEPARATOR,
                    cheetah_from_integer(message.queue_offset()).as_str(),
                ]);
                message
                    .properties
                    .set(MessageConst::PROPERTY_POP_CK, pop_ck.as_str())
                    .map_err(|e| crate::ClientError::response_process_source("POP message properties", e))?;
            } else {
                let ck = message.property(MessageConst::PROPERTY_POP_CK);
                if ck.is_none() {
                    let dispatch = message
                        .property(MessageConst::PROPERTY_INNER_MULTI_DISPATCH)
                        .unwrap_or_default();
                    if mix_all::is_lmq(Some(topic.as_str())) && message.reconsume_times() == 0 && !dispatch.is_empty() {
                        let queues: Vec<&str> = dispatch.split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER).collect();
                        let data = message
                            .property(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET)
                            .unwrap_or_default();
                        let queue_offsets: Vec<&str> = data.split(mix_all::MULTI_DISPATCH_QUEUE_SPLITTER).collect();
                        let Some(position) = queues.iter().position(|&q| q == topic.as_str()) else {
                            warn!(
                                "LMQ dispatch queue does not contain topic={}, dispatch={}",
                                topic, dispatch
                            );
                            continue;
                        };
                        let Some(offset_value) = queue_offsets.get(position) else {
                            warn!(
                                "LMQ queue offset is missing for topic={}, dispatch={}, offsets={}",
                                topic, dispatch, data
                            );
                            continue;
                        };
                        let Ok(offset) = offset_value.parse::<i64>() else {
                            warn!(
                                "LMQ queue offset is invalid for topic={}, offset={}",
                                topic, offset_value
                            );
                            continue;
                        };
                        ExtraInfoUtil::write_start_offset_info_map_key(
                            &mut queue_id_key,
                            topic.as_str(),
                            mix_all::LMQ_QUEUE_ID as i64,
                        );
                        ExtraInfoUtil::write_queue_offset_map_key(
                            &mut queue_offset_key,
                            topic.as_str(),
                            mix_all::LMQ_QUEUE_ID as i64,
                            offset,
                        );
                        if !sort_map.contains_key(&queue_id_key) {
                            warn!("LMQ start offset info missing for key={}", queue_id_key);
                            continue;
                        }
                        let Some(start_offset) = start_offset_info.get(&queue_id_key).copied() else {
                            warn!("LMQ start offset info missing for key={}", queue_id_key);
                            continue;
                        };
                        let Some(msg_queue_offset) =
                            pop_msg_queue_offset_for_index(&queue_id_key, offset, &sort_map, &msg_offset_info)
                        else {
                            warn!(
                                "LMQ msg offset info missing for key={}, offset={}",
                                queue_id_key, offset
                            );
                            continue;
                        };
                        if msg_queue_offset != offset {
                            warn!(
                                "Queue offset[{}] of msg is strange, not equal to the stored in msg, {:?}",
                                msg_queue_offset, message
                            );
                        }
                        let extra_info = ExtraInfoUtil::build_extra_info_with_offset_cheetah(
                            start_offset,
                            response_header.pop_time as i64,
                            response_header.invisible_time as i64,
                            response_header.revive_qid as i32,
                            message.topic(),
                            broker_name,
                            mix_all::LMQ_QUEUE_ID as i32,
                            msg_queue_offset,
                        );
                        message
                            .properties
                            .set(MessageConst::PROPERTY_POP_CK, extra_info.as_str())
                            .map_err(|e| crate::ClientError::response_process_source("POP message properties", e))?;
                    } else {
                        ExtraInfoUtil::write_start_offset_info_map_key(
                            &mut queue_id_key,
                            message.topic(),
                            message.queue_id() as i64,
                        );
                        ExtraInfoUtil::write_queue_offset_map_key(
                            &mut queue_offset_key,
                            message.topic(),
                            message.queue_id() as i64,
                            message.queue_offset(),
                        );
                        let queue_offset = message.queue_offset();
                        if !sort_map.contains_key(&queue_id_key) {
                            warn!("start offset info missing for key={}", queue_id_key);
                            continue;
                        }
                        let Some(start_offset) = start_offset_info.get(&queue_id_key).copied() else {
                            warn!("start offset info missing for key={}", queue_id_key);
                            continue;
                        };
                        let Some(msg_queue_offset) =
                            pop_msg_queue_offset_for_index(&queue_id_key, queue_offset, &sort_map, &msg_offset_info)
                        else {
                            warn!(
                                "msg offset info missing for key={}, offset={}",
                                queue_id_key, queue_offset
                            );
                            continue;
                        };
                        if msg_queue_offset != queue_offset {
                            warn!(
                                "Queue offset[{}] of msg is strange, not equal to the stored in msg, {:?}",
                                msg_queue_offset, message
                            );
                        }
                        let extra_info = ExtraInfoUtil::build_extra_info_with_offset_cheetah(
                            start_offset,
                            response_header.pop_time as i64,
                            response_header.invisible_time as i64,
                            response_header.revive_qid as i32,
                            message.topic(),
                            broker_name,
                            message.queue_id(),
                            msg_queue_offset,
                        );
                        message
                            .properties
                            .set(MessageConst::PROPERTY_POP_CK, extra_info.as_str())
                            .map_err(|e| crate::ClientError::response_process_source("POP message properties", e))?;
                    }
                    if is_order && !order_count_info.is_empty() {
                        let mut count = order_count_info.get(&queue_offset_key);
                        if count.is_none() {
                            count = order_count_info.get(&queue_id_key);
                        }
                        if let Some(ct) = count.filter(|ct| **ct > 0) {
                            message.meta.reconsume_times = *ct;
                        }
                    }
                }
            }
            message
                .properties
                .set(MessageConst::PROPERTY_FIRST_POP_TIME, first_pop_time.as_str())
                .map_err(|e| crate::ClientError::response_process_source("POP message properties", e))?;

            message.topic = topic_without_namespace.clone();
        }
        if receipt_for_undecodable {
            let record = pop_result.msg_found_list.as_mut().and_then(Vec::pop);
            pop_result.undecodable = record.filter(|record| record.property(MessageConst::PROPERTY_POP_CK).is_some());
        }
        Ok(pop_result)
    }

    pub(super) fn process_pop_lite_response(
        &self,
        broker_name: &CheetahString,
        response: RemotingCommand,
        topic: &CheetahString,
    ) -> crate::ClientResult<PopResult> {
        let response_code = ResponseCode::from(response.code());
        let (pop_status, msg_found_list) = match response_code {
            ResponseCode::Success => {
                let raw_response_code = response.code();
                let body = response
                    .get_body()
                    .ok_or_else(|| client_broker_err!(raw_response_code, "PopLiteMessage response body is empty"))?;
                // POP lite receipts come from each record's dispatch properties, which an
                // undecodable record does not carry, so the Broker keeps retrying it.
                let (messages, _undecodable) = decode_pop_messages(
                    body,
                    self.client_config.decode_read_body,
                    self.client_config.decode_decompress_body,
                    broker_name,
                    topic,
                )?;
                (PopStatus::Found, messages)
            }
            ResponseCode::PollingFull => (PopStatus::PollingFull, vec![]),
            ResponseCode::PollingTimeout | ResponseCode::PullNotFound => (PopStatus::PollingNotFound, vec![]),
            _ => {
                return Err(client_broker_err!(
                    response.code(),
                    response.remark().cloned().unwrap_or_default()
                ))
            }
        };
        let mut pop_result = PopResult {
            pop_status,
            msg_found_list: Some(msg_found_list),
            ..Default::default()
        };
        let response_header = response.decode_command_custom_header::<PopLiteMessageResponseHeader>()?;
        if pop_result.pop_status != PopStatus::Found {
            return Ok(pop_result);
        }

        let Some(messages) = pop_result.msg_found_list.as_mut() else {
            return Ok(pop_result);
        };
        let order_count_list =
            parse_lite_order_count_info_like_java(response_header.order_count_info.as_ref(), messages.len());
        let first_pop_time = cheetah_from_integer(response_header.pop_time);
        for (index, message) in messages.iter_mut().enumerate() {
            let dispatch = message
                .property(MessageConst::PROPERTY_INNER_MULTI_DISPATCH)
                .unwrap_or_default();
            let queue_offsets = message
                .property(MessageConst::PROPERTY_INNER_MULTI_QUEUE_OFFSET)
                .unwrap_or_default();
            let queues = split_lite_dispatch_value(dispatch);
            let offsets = split_lite_dispatch_value(queue_offsets);
            if queues.len() != 1 || offsets.len() != 1 {
                continue;
            }
            let Ok(queue_offset) = offsets[0].parse::<i64>() else {
                continue;
            };
            let extra_info = ExtraInfoUtil::build_extra_info_with_offset_cheetah(
                0,
                response_header.pop_time,
                response_header.invisible_time,
                response_header.revive_qid,
                topic,
                broker_name,
                0,
                queue_offset,
            );
            message
                .properties
                .set(MessageConst::PROPERTY_POP_CK, extra_info.as_str())
                .map_err(|e| crate::ClientError::response_process_source("POP message properties", e))?;
            if message.property(MessageConst::PROPERTY_FIRST_POP_TIME).is_none() {
                message
                    .properties
                    .set(MessageConst::PROPERTY_FIRST_POP_TIME, first_pop_time.as_str())
                    .map_err(|e| crate::ClientError::response_process_source("POP message properties", e))?;
            }

            message.meta.reconsume_times = order_count_list
                .as_ref()
                .and_then(|counts| counts.get(index))
                .copied()
                .unwrap_or_default();
            message.meta.queue_offset = queue_offset;
        }
        Ok(pop_result)
    }

    pub async fn ack_message_async(
        &self,
        addr: &CheetahString,
        request_header: AckMessageRequestHeader,
        timeout_millis: u64,
        ack_callback: impl AckCallback,
    ) -> crate::ClientResult<()> {
        self.ack_message_async_inner(addr, Some(request_header), None, timeout_millis, ack_callback)
            .await
    }

    pub async fn ack_message(
        &self,
        addr: &CheetahString,
        request_header: AckMessageRequestHeader,
        timeout_millis: u64,
    ) -> crate::ClientResult<AckResult> {
        self.ack_message_inner(addr, Some(request_header), None, timeout_millis)
            .await
    }

    pub async fn ack_lite_message_async(
        &self,
        addr: &CheetahString,
        request_header: AckMessageRequestHeader,
        timeout_millis: u64,
        ack_callback: impl AckCallback,
    ) -> crate::ClientResult<()> {
        self.ack_message_async(addr, request_header, timeout_millis, ack_callback)
            .await
    }

    pub async fn batch_ack_message_async(
        &self,
        addr: &CheetahString,
        request_body: BatchAckMessageRequestBody,
        timeout_millis: u64,
        ack_callback: impl AckCallback,
    ) -> crate::ClientResult<()> {
        self.ack_message_async_inner(addr, None, Some(request_body), timeout_millis, ack_callback)
            .await
    }

    pub async fn batch_ack_message(
        &self,
        addr: &CheetahString,
        request_body: BatchAckMessageRequestBody,
        timeout_millis: u64,
    ) -> crate::ClientResult<AckResult> {
        self.ack_message_inner(addr, None, Some(request_body), timeout_millis)
            .await
    }

    pub(self) async fn ack_message_async_inner(
        &self,
        addr: &CheetahString,
        request_header: Option<AckMessageRequestHeader>,
        request_body: Option<BatchAckMessageRequestBody>,
        timeout_millis: u64,
        ack_callback: impl AckCallback,
    ) -> crate::ClientResult<()> {
        match self
            .ack_message_inner(addr, request_header, request_body, timeout_millis)
            .await
        {
            Ok(ack_result) => {
                let _ = self
                    .callback_executor
                    .execute(async { ack_callback.on_success(ack_result) })
                    .await;
                Ok(())
            }
            Err(error) => {
                let propagated = error.clone();
                let _ = self
                    .callback_executor
                    .execute(async { ack_callback.on_exception(error) })
                    .await;
                Err(propagated)
            }
        }
    }

    async fn ack_message_inner(
        &self,
        addr: &CheetahString,
        request_header: Option<AckMessageRequestHeader>,
        request_body: Option<BatchAckMessageRequestBody>,
        timeout_millis: u64,
    ) -> crate::ClientResult<AckResult> {
        let request = if let Some(header) = request_header {
            self.create_request_command(RequestCode::AckMessage, header)
        } else {
            let body =
                request_body.ok_or_else(|| mq_client_err!("BatchAckMessage request body is required".to_string()))?;
            self.create_request(RequestCode::BatchAckMessage, body.encode()?)
        };
        let outcome = self
            .remoting_client
            .invoke_request(Some(addr), request, timeout_millis)
            .await;
        let response = match outcome {
            Ok(OutboundRequestResult::Response(response)) => response,
            Ok(OutboundRequestResult::Rejected(rejection)) => {
                return Err(consumer_request_error("ack_message", RetryInput::Rejected(rejection)));
            }
            Ok(OutboundRequestResult::Contract(contract)) => {
                return Err(consumer_request_error("ack_message", RetryInput::Contract(contract)));
            }
            Err(error) => return Err(ClientError::from_shared(error.into_shared_error())),
        };
        let response_code = ResponseCode::from(response.code());
        Ok(if response_code == ResponseCode::Success {
            AckResult {
                status: AckStatus::Ok,
                ..Default::default()
            }
        } else {
            AckResult {
                status: AckStatus::NotExist,
                ..Default::default()
            }
        })
    }
}
