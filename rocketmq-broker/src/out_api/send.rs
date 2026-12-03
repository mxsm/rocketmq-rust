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

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::mix_all;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::result::SendResult;
use rocketmq_model::result::SendStatus;
use rocketmq_protocol::code::request_code::RequestCode;
use rocketmq_protocol::code::response_code::ResponseCode;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::SendMessageRequestHeader;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header_v2::SendMessageRequestHeaderV2;
use rocketmq_protocol::protocol::header::message_operation_header::send_message_response_header::SendMessageResponseHeader;
use rocketmq_protocol::protocol::remoting_command::RemotingCommand;
use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
use rocketmq_store::append::AppendMessage;

pub(super) fn build_send_message_request(
    command_factory: &RemotingCommandFactory,
    mut msg: AppendMessage,
    group: CheetahString,
) -> crate::broker_error::BrokerResult<RemotingCommand> {
    let header = SendMessageRequestHeader {
        producer_group: group,
        topic: msg.topic().clone(),
        default_topic: CheetahString::from_static_str(TopicValidator::AUTO_CREATE_TOPIC_KEY_TOPIC),
        default_topic_queue_nums: 8,
        queue_id: msg.queue_id(),
        sys_flag: msg.sys_flag().bits(),
        born_timestamp: msg.born_timestamp(),
        flag: msg.message().flag(),
        properties: Some(
            msg.message()
                .properties()
                .as_wire()
                .map_err(crate::broker_error::invalid_argument_source)?
                .to_wire_string(),
        ),
        reconsume_times: Some(msg.reconsume_times()),
        batch: Some(false),
        ..Default::default()
    };
    let header = SendMessageRequestHeaderV2::create_send_message_request_header_v2_with_move(header);
    let mut request = command_factory.create_request_command(RequestCode::SendMessageV2, header);
    if let Some(body) = msg.message_mut().take_body() {
        request.set_body_mut_ref(body);
    }
    Ok(request)
}

pub(crate) fn process_send_response(
    broker_name: &CheetahString,
    uniq_msg_id: CheetahString,
    queue_id: i32,
    topic: CheetahString,
    response: &RemotingCommand,
) -> crate::broker_error::BrokerResult<SendResult> {
    let status = match ResponseCode::from(response.code()) {
        ResponseCode::FlushDiskTimeout => Some(SendStatus::FlushDiskTimeout),
        ResponseCode::FlushSlaveTimeout => Some(SendStatus::FlushSlaveTimeout),
        ResponseCode::SlaveNotAvailable => Some(SendStatus::SlaveNotAvailable),
        ResponseCode::Success => Some(SendStatus::SendOk),
        _ => None,
    };

    if let Some(status) = status {
        let header = response.decode_command_custom_header::<SendMessageResponseHeader>()?;
        let message_queue = MessageQueue::from_parts(topic, broker_name, queue_id);
        let mut result = SendResult::new(
            status,
            Some(uniq_msg_id),
            Some(header.msg_id().to_string()),
            Some(message_queue),
            header.queue_offset() as u64,
        );
        result.set_transaction_id(header.transaction_id().unwrap_or_default().to_string());
        if let Some(recall_handle) = header.recall_handle() {
            result.set_recall_handle(recall_handle.to_string());
        }
        if let Some(region_id) = response
            .get_ext_fields()
            .and_then(|fields| fields.get(MessageConst::PROPERTY_MSG_REGION))
        {
            result.set_region_id(region_id.to_string());
        } else {
            result.set_region_id(mix_all::DEFAULT_TRACE_REGION_ID.to_string());
        }
        result.set_trace_on(
            response
                .get_ext_fields()
                .and_then(|fields| fields.get(MessageConst::PROPERTY_TRACE_SWITCH))
                .is_some_and(|trace_on| trace_on == "true"),
        );
        return Ok(result);
    }

    Err(crate::broker_error::broker_operation_failed_with_address(
        "send_message",
        response.code(),
        response.remark().map_or("".to_string(), |remark| remark.to_string()),
        None,
    ))
}

#[cfg(test)]
mod tests {
    use rocketmq_protocol::protocol::header::message_operation_header::send_message_request_header::parse_request_header;
    use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandDefaults;
    use rocketmq_protocol::protocol::remoting_command_defaults::RemotingCommandFactory;
    use rocketmq_protocol::protocol::SerializeType;

    use super::*;

    #[test]
    fn remote_append_decodes_at_the_receiving_broker_with_its_body_and_properties() {
        let factory = RemotingCommandFactory::new(RemotingCommandDefaults::new(642, SerializeType::ROCKETMQ));
        let mut message = rocketmq_model::common::message::message_single::Message::default();
        message.set_topic("factory-topic".into());
        message.set_flag(7);
        message.set_body(Some(bytes::Bytes::from_static(b"escaped payload")));
        message
            .properties_mut()
            .try_put("attempt".into(), "three".into())
            .unwrap();
        let metadata = rocketmq_store::append::AppendMetadata {
            queue_id: 2,
            sys_flag: rocketmq_model::message::SysFlag::from_bits(2),
            born_timestamp: 12345,
            reconsume_times: 3,
            ..Default::default()
        };
        let message = AppendMessage::from_request(message, metadata).unwrap();
        let mut request = build_send_message_request(&factory, message, "producer-group".into()).unwrap();

        let mut wire = bytes::BytesMut::new();
        request.try_fast_header_encode(&mut wire).unwrap();
        wire.extend_from_slice(request.body().unwrap());
        let received = RemotingCommand::decode(&mut wire).unwrap().unwrap();
        let code = RequestCode::from(received.code());
        let header = parse_request_header(&received, code).unwrap();
        assert_eq!(code, RequestCode::SendMessageV2);
        assert_eq!(received.version(), 642);
        assert_eq!(received.serialize_type(), SerializeType::ROCKETMQ);
        assert_eq!(received.body().unwrap().as_ref(), b"escaped payload");
        assert_eq!(header.producer_group, "producer-group");
        assert_eq!(header.topic, "factory-topic");
        assert_eq!(header.queue_id, 2);
        assert_eq!(header.sys_flag, 2);
        assert_eq!(header.flag, 7);
        assert_eq!(header.born_timestamp, 12345);
        assert_eq!(header.reconsume_times, Some(3));
        assert_eq!(header.properties.as_deref(), Some("attempt\u{1}three\u{2}"));
        assert_eq!(header.batch, Some(false));
    }

    #[test]
    fn send_response_maps_success_to_model_result() {
        let header = SendMessageResponseHeader::new("offset-id".into(), 2, 17, None, None, None);
        let mut command = RemotingCommand::create_success_response_command_with_header(header);
        command.make_custom_header_to_net();

        let result = process_send_response(&"broker-a".into(), "client-id".into(), 2, "topic-a".into(), &command)
            .expect("send response should map");

        assert_eq!(SendStatus::SendOk, result.send_status);
        assert_eq!(17, result.queue_offset);
    }
}
