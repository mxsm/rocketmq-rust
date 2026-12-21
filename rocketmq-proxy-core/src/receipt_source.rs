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
use rocketmq_model::common::filter::expression_type::ExpressionType;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::sys_flag::pull_sys_flag::PullSysFlag;
use rocketmq_model::message::{MessageQueue, StoredMessage};
use rocketmq_protocol::protocol::header::namesrv::topic_operation_header::TopicRequestHeader;
use rocketmq_protocol::protocol::header::pull_message_request_header::PullMessageRequestHeader;
use rocketmq_protocol::rpc::rpc_request_header::RpcRequestHeader;

use crate::{ProxyError, ProxyResult};

/// Exact logical position from a POP receipt, paired with the ID reported by the client.
pub struct ReceiptSource<'a> {
    queue: MessageQueue,
    offset: i64,
    message_id: &'a str,
}

impl<'a> ReceiptSource<'a> {
    /// Binds a receipt to the queue resolved by the provider.
    ///
    /// # Errors
    ///
    /// Rejects negative queue IDs or offsets and missing client message IDs.
    pub fn new(queue: MessageQueue, offset: i64, message_id: &'a str) -> ProxyResult<Self> {
        if queue.queue_id() < 0 || offset < 0 || message_id.is_empty() {
            return Err(ProxyError::invalid_receipt_handle("receipt source identity is invalid"));
        }
        Ok(Self {
            queue,
            offset,
            message_id,
        })
    }

    /// Builds a pull request header for at most one record at the receipt's
    /// queue offset. The header disables offset commits and suspension.
    /// The caller sends the request to the broker.
    pub fn pull_header(&self, group: CheetahString) -> PullMessageRequestHeader {
        PullMessageRequestHeader {
            consumer_group: group,
            topic: self.queue.topic().clone(),
            lite_topic: None,
            queue_id: self.queue.queue_id(),
            queue_offset: self.offset,
            max_msg_nums: 1,
            sys_flag: PullSysFlag::build_sys_flag(false, false, true, false) as i32,
            commit_offset: 0,
            suspend_timeout_millis: 0,
            sub_version: 0,
            subscription: Some("*".into()),
            expression_type: Some(ExpressionType::TAG.into()),
            max_msg_bytes: None,
            request_source: None,
            proxy_forward_client_id: None,
            topic_request: Some(TopicRequestHeader {
                lo: None,
                rpc: Some(RpcRequestHeader {
                    broker_name: Some(self.queue.broker_name().clone()),
                    ..Default::default()
                }),
            }),
        }
    }

    /// Resolves the physical source of a dead-letter request after the Broker has authorized the pull.
    ///
    /// # Errors
    ///
    /// Rejects a missing or ambiguous record, a queue or offset mismatch, and an ID that
    /// matches neither the stored client ID nor the physical ID from the frame.
    pub fn resolve(&self, messages: Vec<StoredMessage>) -> ProxyResult<StoredMessage> {
        let [message]: [StoredMessage; 1] = messages
            .try_into()
            .map_err(|_| ProxyError::invalid_receipt_handle("receipt source must identify one message"))?;
        let physical_id = message.offset_msg_id();
        let public_id = message
            .properties
            .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .filter(|id| !id.trim().is_empty())
            .unwrap_or(physical_id.as_str());
        if &message.topic != self.queue.topic()
            || message.meta.queue_id != self.queue.queue_id()
            || message.meta.queue_offset != self.offset
            || message.meta.commit_log_offset < 0
            || (self.message_id != physical_id.as_str() && self.message_id != public_id)
        {
            return Err(ProxyError::invalid_receipt_handle(
                "receipt source does not match the requested message",
            ));
        }
        Ok(message)
    }
}
