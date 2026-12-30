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

use bytes::Bytes;
use cheetah_string::CheetahText;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;

use super::*;

/// Prepared once per logical send. Each attempt shares the same body, IDs and property bytes.
pub(crate) struct SendPlan {
    pub(crate) body: Bytes,
    pub(crate) request_code: RequestCode,
    pub(crate) result_namespace: Option<CheetahString>,
    pub(crate) vip_channel_enabled: bool,
    topic: CheetahString,
    flag: i32,
    pub(super) sys_flag: i32,
    properties: CheetahText,
    reconsume_times: i32,
    max_reconsume_times: Option<i32>,
}

/// The routing fields may change when retrying a prepared message on another broker.
pub(super) struct Attempt<'a> {
    pub queue: &'a MessageQueue,
    pub broker_name: &'a CheetahString,
}

impl SendPlan {
    pub(crate) fn build_request(
        &self,
        header: SendMessageRequestHeader,
        factory: rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory,
    ) -> RemotingCommand {
        use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header_v2::SendMessageRequestHeaderV2;
        let mut command = if matches!(
            self.request_code,
            RequestCode::SendMessage | RequestCode::SendReplyMessage
        ) {
            factory.create_request_command(self.request_code, header)
        } else {
            factory.create_request_command(
                self.request_code,
                SendMessageRequestHeaderV2::create_send_message_request_header_v2_with_move(header),
            )
        };
        command.set_body_mut_ref(self.body.clone());
        command
    }

    pub(super) fn header(&self, attempt: Attempt<'_>, config: &ProducerSendConfigSnapshot) -> SendMessageRequestHeader {
        SendMessageRequestHeader {
            producer_group: config.producer_group.clone(),
            topic: self.topic.clone(),
            default_topic: config.create_topic_key.clone(),
            default_topic_queue_nums: config.default_topic_queue_nums,
            queue_id: attempt.queue.queue_id(),
            born_timestamp: current_millis() as i64,
            sys_flag: self.sys_flag,
            flag: self.flag,
            properties: Some(self.properties.clone()),
            reconsume_times: Some(self.reconsume_times),
            max_reconsume_times: self.max_reconsume_times,
            unit_mode: Some(config.unit_mode),
            batch: Some(self.request_code == RequestCode::SendBatchMessage),
            topic_request_header: Some(TopicRequestHeader {
                rpc_request_header: Some(RpcRequestHeader {
                    broker_name: Some(attempt.broker_name.clone()),
                    ..Default::default()
                }),
                ..Default::default()
            }),
        }
    }
}

impl DefaultMQProducerImpl {
    pub(super) fn validate_outgoing(msg: &Outgoing, config: &ProducerConfig) -> crate::ClientResult<()> {
        match msg {
            Outgoing::Single(message) => Validators::check_message(message, config),
            Outgoing::Batch(batch) => {
                let first = MessageBatch::validate_members(&batch.messages)?;
                if batch.final_message.topic() != first.topic()
                    || batch.final_message.wait_store_msg_ok() != first.wait_store_msg_ok()
                {
                    return Err(mq_client_err!(
                        "Batch envelope must match its members' topic and wait mode"
                    ));
                }
                for member in &batch.messages {
                    Validators::check_message(member, config)?;
                    // A batch has one request code and cannot dispatch a member to the broker's reply processor.
                    if member.property(MessageConst::PROPERTY_MESSAGE_TYPE) == Some(mix_all::REPLY_MESSAGE_FLAG) {
                        return Err(mq_client_err!(
                            ResponseCode::MessageIllegal,
                            "Reply messages must be sent individually"
                        ));
                    }
                }
                Ok(())
            }
        }
    }

    pub(super) fn prepare_plan(
        &self,
        outgoing: &mut Outgoing,
        runtime: &ProducerRuntimeSnapshot,
    ) -> crate::ClientResult<SendPlan> {
        let smart = crate::implementation::mq_client_api_impl::send_smart_msg();
        let mut sys_flag = 0;
        let (body, request_code) = match outgoing {
            Outgoing::Single(message) => {
                ensure_client_id(message)?;
                let body = message
                    .body()
                    .ok_or_else(|| mq_client_err!("Message body is missing"))?;
                let body = match self.compress_send_body(message, &runtime.send_config) {
                    Some(compressed) => {
                        sys_flag |=
                            MessageSysFlag::COMPRESSED_FLAG | runtime.send_config.compress_type.get_compression_flag();
                        compressed
                    }
                    None => body,
                };
                let reply = message.property(MessageConst::PROPERTY_MESSAGE_TYPE) == Some(mix_all::REPLY_MESSAGE_FLAG);
                let code = match (reply, smart) {
                    (true, true) => RequestCode::SendReplyMessageV2,
                    (true, false) => RequestCode::SendReplyMessage,
                    (false, true) => RequestCode::SendMessageV2,
                    (false, false) => RequestCode::SendMessage,
                };
                (body, code)
            }
            Outgoing::Batch(batch) => {
                ensure_client_id(&mut batch.final_message)?;
                for member in &mut batch.messages {
                    ensure_client_id(member)?;
                    Validators::check_properties(member)?;
                }
                let max_size = runtime.producer_config.max_message_size();
                let body = MessageDecoder::encode_messages_bounded(&batch.messages, max_size as usize)?
                    .ok_or_else(|| Validators::body_too_large(max_size))?;
                batch.final_message.set_body(Some(body.clone()));
                Validators::check_message(&batch.final_message, runtime.producer_config.as_ref())?;
                (body, RequestCode::SendBatchMessage)
            }
        };
        let message = outgoing.message_mut();
        let namespace = runtime.client_config.resolved_namespace();
        if let Some(namespace) = &namespace {
            message
                .set_instance_id(namespace)
                .map_err(Validators::invalid_properties)?;
        }
        #[cfg(feature = "observability")]
        if let Ok(client) = self.client_instance() {
            rocketmq_observability::trace::record_current_message_properties_with_handle(
                client.telemetry_handle(),
                message.properties(),
                Some(message.body_slice().len()),
            );
            rocketmq_observability::inject_current_context_into_message(client.telemetry_handle(), message)
                .map_err(Validators::invalid_properties)?;
        }
        if message
            .property(MessageConst::PROPERTY_TRANSACTION_PREPARED)
            .is_some_and(|value| value.eq_ignore_ascii_case("true"))
        {
            sys_flag |= MessageSysFlag::TRANSACTION_PREPARED_TYPE;
        }
        let mut reconsume_times = 0;
        let mut max_reconsume_times = None;
        if message.topic().starts_with(mix_all::RETRY_GROUP_TOPIC_PREFIX) {
            reconsume_times = message
                .property(MessageConst::PROPERTY_RECONSUME_TIME)
                .and_then(|v| v.parse().ok())
                .unwrap_or(0);
            max_reconsume_times = message
                .property(MessageConst::PROPERTY_MAX_RECONSUME_TIMES)
                .map(|v| v.parse().unwrap_or(0));
            message.clear_property(MessageConst::PROPERTY_RECONSUME_TIME);
            message.clear_property(MessageConst::PROPERTY_MAX_RECONSUME_TIMES);
        }
        Validators::check_properties(message)?;
        Ok(SendPlan {
            body,
            request_code,
            topic: message.topic().clone(),
            // The client retains its startup settings while the producer can change its VIP channel.
            vip_channel_enabled: runtime.client_config.vip_channel_enabled,
            // A shared client may belong to a different producer. Keep this send's namespace across retries.
            result_namespace: namespace
                .filter(|ns| !ns.is_empty())
                .or_else(|| runtime.client_config.get_namespace_v2().cloned()),
            flag: message.flag(),
            sys_flag,
            properties: message.properties_mut().freeze(),
            reconsume_times,
            max_reconsume_times,
        })
    }

    fn compress_send_body(&self, message: &Message, config: &ProducerSendConfigSnapshot) -> Option<Bytes> {
        if message.body_slice().len() < config.compress_msg_body_over_howmuch {
            return None;
        }
        let Some(compressor) = config.compressor else {
            if !self.compressor_missing_logged.swap(true, Ordering::Relaxed) {
                tracing::warn!("Producer compression is configured without a compressor");
            }
            return None;
        };
        match compressor.compress(message.body_slice(), config.compress_level) {
            Ok(body) => Some(body),
            Err(error) => {
                tracing::warn!(%error, "Producer compression failed, sending the original body");
                None
            }
        }
    }
}

pub(crate) fn ensure_client_id(message: &mut Message) -> crate::ClientResult<()> {
    message.ensure_client_id().map_err(Validators::invalid_properties)
}
