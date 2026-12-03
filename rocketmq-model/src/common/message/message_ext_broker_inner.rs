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

use std::fmt;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::net::SocketAddr;

use cheetah_string::CheetahString;

use crate::codec::message_properties_to_string;
use crate::common::hasher::string_hasher::JavaStringHasher;
use crate::common::message::message_ext::MessageExt;

use crate::common::message::MessageVersion;
use crate::common::TopicFilterType;

/// Whether this append waits for flush and replication acknowledgements.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AppendWait {
    #[default]
    MessageProperty,
    /// Renew a half message without changing its persisted WAIT property.
    Skip,
}

#[derive(Default)]
pub struct MessageExtBrokerInner {
    pub message_ext_inner: MessageExt,
    pub append_wait: AppendWait,
    pub tags_code: i64,
    pub encoded_buff: Option<bytes::BytesMut>,
    pub encode_completed: bool,
    pub version: MessageVersion,
}

impl MessageExtBrokerInner {
    #[inline]
    pub fn delete_property(&mut self, name: impl Into<CheetahString>) {
        let name = name.into();
        self.message_ext_inner.message.clear_property(name.as_str());
    }

    #[inline]
    pub fn with_version(&mut self, version: MessageVersion) {
        self.version = version;
    }

    #[inline]
    pub fn version(&self) -> MessageVersion {
        self.version
    }

    #[inline]
    pub fn topic(&self) -> &CheetahString {
        self.message_ext_inner.topic()
    }

    #[inline]
    pub fn get_topic(&self) -> &CheetahString {
        self.message_ext_inner.topic()
    }

    #[inline]
    pub fn born_host(&self) -> SocketAddr {
        self.message_ext_inner.born_host()
    }

    #[inline]
    pub fn store_host(&self) -> SocketAddr {
        self.message_ext_inner.store_host()
    }

    #[inline]
    pub fn with_born_host_v6_flag(&mut self) {
        self.message_ext_inner.with_born_host_v6_flag()
    }

    #[inline]
    pub fn with_store_host_v6_flag(&mut self) {
        self.message_ext_inner.with_store_host_v6_flag()
    }

    #[inline]
    pub fn body(&self) -> Option<bytes::Bytes> {
        self.message_ext_inner.body()
    }

    #[inline]
    pub fn sys_flag(&self) -> i32 {
        self.message_ext_inner.sys_flag()
    }

    #[inline]
    pub fn body_crc(&self) -> u32 {
        self.message_ext_inner.body_crc()
    }

    #[inline]
    pub fn queue_id(&self) -> i32 {
        self.message_ext_inner.queue_id()
    }

    #[inline]
    pub fn flag(&self) -> i32 {
        self.message_ext_inner.flag()
    }

    #[inline]
    pub fn born_timestamp(&self) -> i64 {
        self.message_ext_inner.born_timestamp()
    }

    #[inline]
    pub fn store_timestamp(&self) -> i64 {
        self.message_ext_inner.store_timestamp()
    }

    #[inline]
    pub fn born_host_bytes(&self) -> bytes::Bytes {
        self.message_ext_inner.born_host_bytes()
    }

    #[inline]
    pub fn store_host_bytes(&self) -> bytes::Bytes {
        self.message_ext_inner.born_store_bytes()
    }

    #[inline]
    pub fn reconsume_times(&self) -> i32 {
        self.message_ext_inner.reconsume_times()
    }

    #[inline]
    pub fn prepared_transaction_offset(&self) -> i64 {
        self.message_ext_inner.prepared_transaction_offset()
    }

    #[inline]
    pub fn property(&self, name: &str) -> Option<CheetahString> {
        self.message_ext_inner.message.properties().get_owned(name)
    }

    #[inline]
    pub fn queue_offset(&self) -> i64 {
        self.message_ext_inner.queue_offset()
    }

    #[inline]
    pub fn tags_string2tags_code(_filter: &TopicFilterType, tags: &str) -> i64 {
        if tags.is_empty() {
            return 0;
        }
        JavaStringHasher::hash_str(tags) as i64
    }

    #[inline]
    pub fn tags_string_to_tags_code(tags: &str) -> i64 {
        if tags.is_empty() {
            return 0;
        }
        JavaStringHasher::hash_str(tags) as i64
    }

    #[inline]
    pub fn get_tags(&self) -> Option<CheetahString> {
        self.message_ext_inner.get_tags()
    }

    #[inline]
    pub fn get_transaction_id(&self) -> Option<&CheetahString> {
        self.message_ext_inner.get_transaction_id()
    }

    #[inline]
    pub fn is_wait_store_msg_ok(&self) -> bool {
        self.append_wait == AppendWait::MessageProperty && self.message_ext_inner.message.is_wait_store_msg_ok()
    }

    #[inline]
    pub fn body_len(&self) -> usize {
        self.message_ext_inner.message.body_slice().len()
    }
}

impl fmt::Display for MessageExtBrokerInner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "MessageExtBrokerInner{{topic='{}', queueId={}, queueOffset={}, flag={}, sysFlag={}, bodyLen={}, \
             propertyCount={}, msgId='{}', encodeCompleted={}, version={}}}",
            self.topic(),
            self.queue_id(),
            self.queue_offset(),
            self.flag(),
            self.sys_flag(),
            self.body_len(),
            self.message_ext_inner.message.properties().len(),
            self.message_ext_inner.msg_id(),
            self.encode_completed,
            self.version,
        )
    }
}

impl Debug for MessageExtBrokerInner {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("MessageExtBrokerInner")
            .field("topic", self.topic())
            .field("queue_id", &self.queue_id())
            .field("queue_offset", &self.queue_offset())
            .field("flag", &self.flag())
            .field("sys_flag", &self.sys_flag())
            .field("body_len", &self.body_len())
            .field("property_count", &self.message_ext_inner.message.properties().len())
            .field("msg_id", self.message_ext_inner.msg_id())
            .field("encode_completed", &self.encode_completed)
            .field("version", &self.version)
            .finish()
    }
}

// Conversion to new BrokerMessage type
impl From<MessageExtBrokerInner> for crate::common::message::broker_message::BrokerMessage {
    fn from(inner: MessageExtBrokerInner) -> Self {
        use crate::common::message::broker_message::BrokerMessage;
        use crate::common::message::message_envelope::MessageEnvelope;

        let properties = inner.message_ext_inner.message.properties();
        let properties_text = properties.as_wire().map_or_else(
            |_| message_properties_to_string(properties.as_map()),
            |properties| properties.to_wire_string(),
        );
        let envelope = MessageEnvelope::from(inner.message_ext_inner);

        BrokerMessage::new(envelope, inner.tags_code, properties_text, inner.version)
    }
}

// Conversion from new BrokerMessage type
impl From<crate::common::message::broker_message::BrokerMessage> for MessageExtBrokerInner {
    fn from(broker_msg: crate::common::message::broker_message::BrokerMessage) -> Self {
        use crate::common::message::message_ext::MessageExt;

        let message_ext_inner = MessageExt::from(broker_msg.envelope().clone());

        Self {
            message_ext_inner,
            append_wait: AppendWait::default(),
            tags_code: broker_msg.tags_code(),
            encoded_buff: broker_msg.encoded_buff().cloned(),
            encode_completed: broker_msg.is_encode_completed(),
            version: broker_msg.version(),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::MessageExtBrokerInner;
    use crate::codec::string_to_message_properties;

    use cheetah_string::CheetahString;

    #[test]
    fn message_ext_broker_inner_get_transaction_id_delegates_to_inner_message() {
        let mut message = MessageExtBrokerInner::default();
        message
            .message_ext_inner
            .set_transaction_id(CheetahString::from("tx-123"));

        assert_eq!(message.get_transaction_id(), Some(&CheetahString::from("tx-123")));
    }

    #[test]
    fn message_ext_broker_inner_put_property_updates_stored_properties() {
        let mut message = MessageExtBrokerInner::default();

        message
            .message_ext_inner
            .put_property(CheetahString::from("k"), CheetahString::from("v"));

        let decoded = string_to_message_properties(Some(
            &message
                .message_ext_inner
                .message
                .properties()
                .as_wire()
                .unwrap()
                .to_wire_string(),
        ));
        assert_eq!(decoded.get("k").map(CheetahString::as_str), Some("v"));
    }

    #[test]
    fn message_ext_broker_inner_set_properties_updates_stored_properties() {
        let mut message = MessageExtBrokerInner::default();
        let properties = HashMap::from([(CheetahString::from("k"), CheetahString::from("v"))]);

        message.message_ext_inner.set_properties(properties);

        let decoded = string_to_message_properties(Some(
            &message
                .message_ext_inner
                .message
                .properties()
                .as_wire()
                .unwrap()
                .to_wire_string(),
        ));
        assert_eq!(decoded.get("k").map(CheetahString::as_str), Some("v"));
    }

    #[test]
    fn message_ext_broker_inner_body_len_returns_zero_for_empty_body() {
        let message = MessageExtBrokerInner::default();

        assert_eq!(message.body_len(), 0);
    }
}
