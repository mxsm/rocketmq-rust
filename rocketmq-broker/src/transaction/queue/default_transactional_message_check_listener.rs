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
use std::time::Duration;

use cheetah_string::CheetahString;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::protocol::header::check_transaction_state_request_header::CheckTransactionStateRequestHeader;
use rocketmq_runtime::ShutdownReport;
use rocketmq_runtime::TaskGroup;
use rocketmq_runtime::TaskKind;
use rocketmq_transport::api::RpcRequestHeader;
use tracing::error;
use tracing::warn;

use crate::client::manager::producer_manager::ProducerSessionRegistry;
use crate::client::net::broker_to_client::Broker2Client;
use crate::transaction::transactional_message_check_listener::TransactionalMessageCheckListener;

struct TransactionCheckTaskOwner {
    group: TaskGroup,
}

impl TransactionCheckTaskOwner {
    fn new(group: TaskGroup) -> Self {
        Self { group }
    }
}

#[derive(Clone)]
pub struct DefaultTransactionalMessageCheckListener {
    broker_name: CheetahString,
    producer_sessions: ProducerSessionRegistry,
    broker_client: Arc<Broker2Client>,
    task_owner: Arc<TransactionCheckTaskOwner>,
}

impl DefaultTransactionalMessageCheckListener {
    pub(crate) fn new(
        broker_name: CheetahString,
        producer_sessions: ProducerSessionRegistry,
        broker_client: Arc<Broker2Client>,
        task_group: TaskGroup,
    ) -> Self {
        Self {
            broker_name,
            producer_sessions,
            broker_client,
            task_owner: Arc::new(TransactionCheckTaskOwner::new(task_group)),
        }
    }

    pub async fn shutdown(&self, timeout: Duration) -> ShutdownReport {
        self.task_owner.group.shutdown(timeout).await
    }
}

/// The header identifies the stored half message; the body sent to the producer uses its original route.
fn describe_transaction_check(
    broker_name: &CheetahString,
    msg_ext: &mut StoredMessage,
) -> CheckTransactionStateRequestHeader {
    let msg_id = msg_ext
        .properties
        .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
        .map(CheetahString::from_slice);
    let header = CheckTransactionStateRequestHeader {
        topic: Some(msg_ext.topic.clone()),
        commit_log_offset: msg_ext.meta.commit_log_offset,
        offset_msg_id: Some(CheetahString::from_slice(msg_ext.offset_msg_id().as_str())),
        msg_id: msg_id.clone(),
        transaction_id: msg_id,
        tran_state_table_offset: msg_ext.meta.queue_offset,
        rpc_request_header: Some(RpcRequestHeader {
            broker_name: Some(broker_name.clone()),
            ..Default::default()
        }),
    };
    if let Some(topic) = msg_ext.properties.get(MessageConst::PROPERTY_REAL_TOPIC) {
        msg_ext.topic = CheetahString::from_slice(topic);
    }
    if let Some(queue) = msg_ext.properties.get(MessageConst::PROPERTY_REAL_QUEUE_ID) {
        msg_ext.meta.queue_id = queue.parse().unwrap_or_default();
    }
    header
}

impl TransactionalMessageCheckListener for DefaultTransactionalMessageCheckListener {
    async fn send_check_message(&self, mut msg_ext: StoredMessage) -> crate::broker_error::BrokerResult<()> {
        let header = describe_transaction_check(&self.broker_name, &mut msg_ext);
        let group = msg_ext
            .properties
            .get(MessageConst::PROPERTY_PRODUCER_GROUP)
            .map(CheetahString::from_slice);
        let transport = self.producer_sessions.get_available_session(group.as_ref());
        if let (Some(group), Some(transport)) = (group.as_ref(), transport) {
            self.broker_client
                .check_producer_transaction_state(group, &transport.push_sender(), header, msg_ext)
                .await;
        } else {
            warn!(
                "Check transaction failed, producer session is unavailable. groupId={:?}",
                group
            );
        }
        Ok(())
    }

    async fn resolve_half_msg(&self, msg_ext: StoredMessage) -> crate::broker_error::BrokerResult<()> {
        let this = self.clone();
        self.task_owner
            .group
            .spawn(
                "broker.transaction-check.send-check-message",
                TaskKind::Worker,
                async move {
                    this.send_check_message(msg_ext).await.unwrap_or_else(|e| {
                        error!("Failed to send check message: {}", e);
                    });
                },
            )
            .map_err(|error| crate::broker_error::broker_task_failed("transaction_check_message", error))?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::{Bytes, BytesMut};
    use rocketmq_model::message::{HostAddr, StoreMeta};
    use rocketmq_protocol::message::frame::encode_frame;

    use super::*;

    #[test]
    fn transaction_check_keeps_the_half_message_location_on_the_restored_route() {
        let mut half = StoredMessage {
            topic: "RMQ_SYS_TRANS_HALF_TOPIC".into(),
            body: Some(Bytes::from_static(b"order")),
            meta: StoreMeta {
                queue_offset: 3,
                commit_log_offset: 37,
                born_timestamp: 10,
                store_timestamp: 12,
                store_host: HostAddr::V6([0x11; 16], 10911),
                flag: 8,
                ..Default::default()
            },
            ..Default::default()
        };
        for (key, value) in [
            (MessageConst::PROPERTY_REAL_TOPIC, "orders"),
            (MessageConst::PROPERTY_REAL_QUEUE_ID, "7"),
            (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "order-12"),
            (MessageConst::PROPERTY_PRODUCER_GROUP, "payments"),
        ] {
            half.properties.set(key, value).unwrap();
        }
        let physical_id = half.offset_msg_id();
        let header = describe_transaction_check(&"broker-a".into(), &mut half);
        assert_eq!(header.topic.as_deref(), Some("RMQ_SYS_TRANS_HALF_TOPIC"));
        assert_eq!(header.tran_state_table_offset, 3);
        assert_eq!(header.commit_log_offset, 37);
        assert_eq!(header.offset_msg_id.as_deref(), Some(physical_id.as_str()));
        assert_eq!(header.msg_id.as_deref(), Some("order-12"));
        assert_eq!(header.transaction_id, header.msg_id);
        let mut frame = BytesMut::new();
        encode_frame(&half, &mut frame).unwrap();
        let decoded = rocketmq_protocol::message::frame::FrameView::parse(&frame.freeze())
            .and_then(|view| view.materialize(Default::default()))
            .unwrap();
        assert_eq!(decoded.topic().as_str(), "orders");
        assert_eq!(decoded.queue_id(), 7);
        assert_eq!(decoded.queue_offset(), 3);
        assert_eq!(decoded.meta.commit_log_offset, 37);
        assert_eq!(decoded.offset_msg_id().as_str(), physical_id.as_str());
        assert_eq!(decoded.body.as_deref(), Some(&b"order"[..]));
        assert_eq!(decoded.born_timestamp(), 10);
        assert_eq!(decoded.store_timestamp(), 12);
        assert_eq!(decoded.flag(), 8);
        assert_eq!(
            decoded.property(MessageConst::PROPERTY_PRODUCER_GROUP),
            Some("payments")
        );
    }
}
