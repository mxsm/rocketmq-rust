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
use std::sync::Weak;

use cheetah_string::CheetahString;
use rocketmq_model::common::config::TopicConfig;
use rocketmq_model::common::message::message_client_id_setter::MessageClientIDSetter;
use rocketmq_model::common::message::message_queue::MessageQueue;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::PropertyError;
use rocketmq_model::message::StoredMessage;
use rocketmq_model::message::SysFlag;
use rocketmq_model::utils::string_utils::cheetah_from_integer;
use rocketmq_protocol::protocol::heartbeat::subscription_data::SubscriptionData;
use rocketmq_runtime::common::time_utils::current_millis;
use rocketmq_store::append::AppendMessage;
use rocketmq_store::append::{AppendError, AppendMetadata, AppendWait};
use rocketmq_store::BrokerMasterAddressStore;
use rocketmq_store::BrokerWriteStore;
use rocketmq_store::PutMessageResult;
use rocketmq_store::PutMessageStatus;
use rocketmq_store_api::DecodedReadResult;
use tokio::sync::Mutex;
use tracing::error;

use crate::broker_error::BrokerResult;
use crate::failover::escape_bridge::EscapeBridge;
use crate::offset::manager::consumer_offset_manager::ConsumerOffsetManager;
use crate::store_read::decode_transaction_read_result;
use crate::transaction::queue::transaction_message_store::TransactionMessageStore;
use crate::transaction::queue::transaction_topic_registration::TransactionTopicRegistration;
use crate::transaction::queue::transactional_message_util::TransactionalMessageUtil;

pub(crate) struct TransactionalMessageBridgeContext<MS: BrokerWriteStore> {
    pub(crate) store_host: SocketAddr,
    pub(crate) broker_name: CheetahString,
    pub(crate) consumer_offset_manager: Arc<ConsumerOffsetManager<MS>>,
    pub(crate) message_store: TransactionMessageStore<MS>,
    pub(crate) topic_registration: Arc<TransactionTopicRegistration<MS>>,
    pub(crate) escape_bridge: Weak<EscapeBridge<MS>>,
}

pub struct TransactionalMessageBridge<MS: BrokerWriteStore> {
    pub(crate) op_queue_map: Arc<Mutex<HashMap<i32, MessageQueue>>>,
    pub(crate) store_host: SocketAddr,
    broker_name: CheetahString,
    consumer_offset_manager: Arc<ConsumerOffsetManager<MS>>,
    message_store: TransactionMessageStore<MS>,
    topic_registration: Arc<TransactionTopicRegistration<MS>>,
    escape_bridge: Weak<EscapeBridge<MS>>,
}

impl<MS> TransactionalMessageBridge<MS>
where
    MS: BrokerWriteStore,
{
    pub(crate) fn new(context: TransactionalMessageBridgeContext<MS>) -> Self {
        Self {
            op_queue_map: Arc::new(Mutex::new(HashMap::new())),
            store_host: context.store_host,
            broker_name: context.broker_name,
            consumer_offset_manager: context.consumer_offset_manager,
            message_store: context.message_store,
            topic_registration: context.topic_registration,
            escape_bridge: context.escape_bridge,
        }
    }
}

impl<MS> TransactionalMessageBridge<MS>
where
    MS: BrokerWriteStore,
{
    pub(crate) fn fetch_consume_offset(&self, mq: &MessageQueue) -> BrokerResult<i64> {
        let group = CheetahString::from_static_str(TransactionalMessageUtil::build_consumer_group());
        let topic = mq.topic();
        let queue_id = mq.queue_id();
        let mut offset = self.consumer_offset_manager.query_offset(&group, topic, queue_id);
        if offset == -1 {
            offset = self.message_store.get_min_offset_in_queue(topic, queue_id)?;
        }
        Ok(offset)
    }

    #[cfg(test)]
    pub(super) fn set_read_results(&self, results: Vec<BrokerResult<Option<rocketmq_store::GetMessageResult>>>) {
        self.message_store.set_read_results(results);
    }

    pub async fn fetch_message_queues(&self, topic: &CheetahString) -> HashSet<MessageQueue>
    where
        MS: BrokerMasterAddressStore,
    {
        let mut message_queues = HashSet::new();
        let topic_config = self.select_topic_config(topic).await;
        if let Some(topic_config) = topic_config {
            for i in 0..topic_config.read_queue_nums {
                let mq = MessageQueue::from_parts(topic, self.broker_name.clone(), i as i32);
                message_queues.insert(mq);
            }
        }
        message_queues
    }

    pub fn update_consume_offset(&self, mq: &MessageQueue, offset: i64) {
        self.consumer_offset_manager.commit_offset(
            self.store_host.to_string().into(),
            &CheetahString::from_static_str(TransactionalMessageUtil::build_consumer_group()),
            mq.topic(),
            mq.queue_id(),
            offset,
        );
    }

    pub async fn get_half_message(
        &self,
        queue_id: i32,
        offset: i64,
        nums: i32,
    ) -> BrokerResult<Option<DecodedReadResult<StoredMessage>>> {
        self.get_message(
            &CheetahString::from_static_str(TransactionalMessageUtil::build_consumer_group()),
            &CheetahString::from_static_str(TransactionalMessageUtil::build_half_topic()),
            queue_id,
            offset,
            nums,
            None,
        )
        .await
    }

    pub async fn get_op_message(
        &self,
        queue_id: i32,
        offset: i64,
        nums: i32,
    ) -> BrokerResult<Option<DecodedReadResult<StoredMessage>>> {
        self.get_message(
            &CheetahString::from_static_str(TransactionalMessageUtil::build_consumer_group()),
            &CheetahString::from_static_str(TransactionalMessageUtil::build_op_topic()),
            queue_id,
            offset,
            nums,
            None,
        )
        .await
    }

    async fn get_message(
        &self,
        group: &CheetahString,
        topic: &CheetahString,
        queue_id: i32,
        offset: i64,
        nums: i32,
        _sub: Option<SubscriptionData>, /* in Java version, this is not used, so we keep it as
                                         * Option */
    ) -> BrokerResult<Option<DecodedReadResult<StoredMessage>>> {
        let get_message_result = self
            .message_store
            .get_message(group, topic, queue_id, offset, nums)
            .await?;

        if let Some(get_message_result) = get_message_result {
            decode_transaction_read_result(get_message_result).map(Some)
        } else {
            error!(
                "Get message from store return null. topic={}, groupId={}, requestOffset={}",
                topic, group, offset
            );
            Ok(None)
        }
    }

    pub async fn select_topic_config(&self, topic: &CheetahString) -> Option<Arc<TopicConfig>>
    where
        MS: BrokerMasterAddressStore,
    {
        self.topic_registration.select_or_create_send_back_topic(topic).await
    }

    pub(crate) async fn select_tran_check_max_time_topic(&self) -> Option<Arc<TopicConfig>>
    where
        MS: BrokerMasterAddressStore,
    {
        self.topic_registration.select_or_create_check_max_time_topic().await
    }

    pub async fn put_half_message(&self, mut message: AppendMessage) -> PutMessageResult {
        if let Err(error) = Self::parse_half_message_inner(&mut message) {
            return PutMessageResult::new_default(PutMessageStatus::from_property_error(error));
        }
        self.message_store.put_message(message).await
    }

    /// Parses and transforms a message into a half message for transaction processing.
    ///
    /// A half message is an intermediate state in RocketMQ's transaction mechanism where
    /// the message is stored but not yet visible to consumers until the transaction is
    /// committed or rolled back.
    ///
    /// # Arguments
    ///
    /// * `message` - The original message to be transformed into a half message
    ///
    /// # Process
    ///
    /// 1. **Transaction ID Setup**: Extracts the unique client message ID and sets it as the
    ///    transaction ID
    /// 2. **Original Topic Preservation**: Stores the original topic name for later restoration
    /// 3. **Queue ID Preservation**: Stores the original queue ID for later restoration
    /// 4. **Transaction Flag Reset**: Resets the transaction flag to NOT_TYPE
    /// 5. **Topic Redirection**: Changes the topic to the internal half message topic
    /// 6. **Queue Reset**: Sets queue ID to 0 (all half messages go to queue 0)
    ///
    /// # Errors
    ///
    /// Returns `TooLong` when the properties cannot take the saved route.
    pub fn parse_half_message_inner(message: &mut AppendMessage) -> Result<(), PropertyError> {
        let queue_id = message.queue_id();
        let flags =
            MessageSysFlag::reset_transaction_value(message.sys_flag().bits(), MessageSysFlag::TRANSACTION_NOT_TYPE);
        let ext = message.message_mut();
        if let Some(uniq_id) = ext
            .properties()
            .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .map(CheetahString::from_slice)
        {
            ext.put_property(TransactionalMessageUtil::TRANSACTION_ID, uniq_id)?;
        }
        let topic = ext.topic().clone();
        ext.put_property(MessageConst::PROPERTY_REAL_TOPIC, topic)?;
        ext.put_property(MessageConst::PROPERTY_REAL_QUEUE_ID, cheetah_from_integer(queue_id))?;
        ext.set_topic(TransactionalMessageUtil::build_half_topic().into());
        message.metadata_mut().sys_flag = SysFlag::from_bits(flags);
        message.metadata_mut().queue_id = 0;
        Ok(())
    }

    pub fn renew_immunity_half_message_inner(stored: &StoredMessage) -> Result<AppendMessage, AppendError> {
        let mut append = AppendMessage::resend(stored)?;
        let properties = append.message_mut().properties_mut();
        properties.set(MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "false")?;
        if properties
            .get(MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET)
            .is_none()
        {
            properties.set(
                MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET,
                &cheetah_from_integer(stored.meta.queue_offset),
            )?;
        }
        Ok(append)
    }

    pub fn renew_half_message_inner(stored: &StoredMessage) -> Result<AppendMessage, AppendError> {
        let mut append = AppendMessage::resend(stored)?;
        append.set_append_wait(AppendWait::Skip);
        Ok(append)
    }

    fn make_op_message_inner(
        &self,
        mut message: Message,
        message_queue: &MessageQueue,
    ) -> Result<AppendMessage, AppendError> {
        message
            .properties_mut()
            .set(MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "false")?;
        MessageClientIDSetter::set_uniq_id(&mut message)?;
        AppendMessage::from_request(
            message,
            AppendMetadata {
                queue_id: message_queue.queue_id(),
                born_timestamp: current_millis() as i64,
                born_host: self.store_host.into(),
                store_host: self.store_host.into(),
                ..Default::default()
            },
        )
    }

    pub fn look_message_by_offset(&self, offset: i64) -> Option<StoredMessage> {
        self.message_store.look_message_by_offset(offset)
    }

    pub(crate) async fn write_op_result(&self, queue_id: i32, message: Message) -> PutMessageResult {
        let op_queue = resolve_op_queue(&self.op_queue_map, queue_id, &self.broker_name).await;
        let inner = match self.make_op_message_inner(message, &op_queue) {
            Ok(inner) => inner,
            Err(error) => return PutMessageResult::new_default(error.put_status()),
        };
        self.put_message_return_result(inner).await
    }

    pub async fn put_message_return_result(&self, message_inner: AppendMessage) -> PutMessageResult {
        self.message_store.put_message(message_inner).await
    }

    pub async fn put_message(&self, message_inner: AppendMessage) -> bool {
        let result = self.put_message_return_result(message_inner).await;
        result.put_message_status() == PutMessageStatus::PutOk
    }

    /// Returns whether the live store role is `Slave`, including roles the controller assigned
    /// after startup.
    pub(crate) fn is_message_store_slave(&self) -> bool {
        self.escape_bridge
            .upgrade()
            .is_some_and(|escape_bridge| escape_bridge.is_message_store_slave())
    }

    pub async fn escape_message(&self, message_inner: AppendMessage) -> bool {
        let Some(escape_bridge) = self.escape_bridge.upgrade() else {
            return false;
        };
        let put_message_result = escape_bridge.put_message(message_inner).await;
        put_message_result.is_ok()
    }
}

pub(crate) async fn resolve_op_queue(
    op_queue_map: &Mutex<HashMap<i32, MessageQueue>>,
    queue_id: i32,
    broker_name: &CheetahString,
) -> MessageQueue {
    let mut op_queue_map = op_queue_map.lock().await;
    op_queue_map
        .entry(queue_id)
        .or_insert_with(|| get_op_queue_by_half(queue_id, broker_name.clone()))
        .clone()
}

#[inline]
fn get_op_queue_by_half(queue_id: i32, broker_name: CheetahString) -> MessageQueue {
    MessageQueue::from_parts(TransactionalMessageUtil::build_op_topic(), broker_name, queue_id)
}

#[cfg(test)]
mod tests {
    use rocketmq_store::MessageStore;

    use super::*;

    type Bridge = TransactionalMessageBridge<MessageStore>;

    fn key(name: &'static str) -> CheetahString {
        CheetahString::from_static_str(name)
    }

    fn stored_properties(message: &AppendMessage) -> HashMap<CheetahString, CheetahString> {
        rocketmq_model::message::Properties::decode_map(&message.message().properties().to_wire_string(), 0)
    }

    fn half_message_ext() -> StoredMessage {
        let mut msg_ext = StoredMessage {
            topic: key(TransactionalMessageUtil::build_half_topic()),
            body: Some(bytes::Bytes::from_static(b"order")),
            ..Default::default()
        };
        msg_ext.meta.queue_offset = 42;
        for (name, value) in [
            (MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX, "uniq-1"),
            (MessageConst::PROPERTY_TAGS, "TagA"),
            (MessageConst::PROPERTY_WAIT_STORE_MSG_OK, "true"),
            (MessageConst::PROPERTY_REAL_TOPIC, "orders"),
            (MessageConst::PROPERTY_REAL_QUEUE_ID, "3"),
        ] {
            msg_ext.properties.set(name, value).unwrap();
        }
        msg_ext
    }

    #[test]
    fn half_message_properties_are_encoded_from_the_final_map() {
        let mut request = Message::default();
        request.set_topic("orders".into());
        let mut message = AppendMessage::from_request(
            request,
            AppendMetadata {
                queue_id: 3,
                ..Default::default()
            },
        )
        .unwrap();
        message
            .message_mut()
            .properties_mut()
            .set(
                key(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX),
                &key("uniq-1"),
            )
            .unwrap();

        Bridge::parse_half_message_inner(&mut message).unwrap();

        let stored = stored_properties(&message);
        assert_eq!(stored.len(), message.message().properties().iter().count());
        assert!(stored
            .iter()
            .all(|(k, v)| message.message().property(k.as_str()) == Some(v.as_str())));
        assert_eq!(stored[TransactionalMessageUtil::TRANSACTION_ID], "uniq-1");
        assert_eq!(stored[MessageConst::PROPERTY_REAL_TOPIC], "orders");
        assert_eq!(stored[MessageConst::PROPERTY_REAL_QUEUE_ID], "3");
        assert_eq!(message.topic(), TransactionalMessageUtil::build_half_topic());
        assert_eq!(message.queue_id(), 0);
    }

    #[test]
    fn renewed_half_message_skips_the_store_wait_and_keeps_its_stored_properties() {
        let msg_ext = half_message_ext();

        let renewed = Bridge::renew_half_message_inner(&msg_ext).unwrap();

        assert!(!renewed.waits_for_store());
        assert_eq!(
            renewed.message().properties().to_wire_string(),
            msg_ext.properties.to_wire_string()
        );
        assert_eq!(renewed.message().tags(), Some("TagA"));
    }

    #[test]
    fn renewed_immunity_half_message_stores_the_prepared_offset() {
        let mut msg_ext = half_message_ext();

        let renewed = Bridge::renew_immunity_half_message_inner(&msg_ext).unwrap();
        let stored = stored_properties(&renewed);
        assert_eq!(stored.len(), renewed.message().properties().iter().count());
        assert!(stored
            .iter()
            .all(|(k, v)| renewed.message().property(k.as_str()) == Some(v.as_str())));
        assert_eq!(stored[MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET], "42");
        assert_eq!(stored[MessageConst::PROPERTY_WAIT_STORE_MSG_OK], "false");

        msg_ext
            .properties
            .set(MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET, "7")
            .unwrap();
        let renewed = Bridge::renew_immunity_half_message_inner(&msg_ext).unwrap();
        assert_eq!(
            stored_properties(&renewed)[MessageConst::PROPERTY_TRANSACTION_PREPARED_QUEUE_OFFSET],
            "7"
        );
    }
}
