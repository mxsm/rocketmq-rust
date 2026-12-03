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

use std::net::SocketAddr;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::message::{MessageQueue, Properties, PropertyError, StoreMeta, StoredMessage, SysFlag};

/// Provider-neutral message payload passed across the Proxy Core boundary.
///
/// The properties retain their encoded form across Broker and Proxy handoffs.
#[derive(Debug, Clone, Default)]
pub struct ProxyMessage {
    topic: CheetahString,
    flag: i32,
    properties: Properties,
    body: Option<Bytes>,
    transaction_id: Option<CheetahString>,
}

impl ProxyMessage {
    pub fn new(topic: impl Into<CheetahString>, body: impl Into<Bytes>) -> Self {
        Self {
            topic: topic.into(),
            body: Some(body.into()),
            ..Self::default()
        }
    }

    /// Transfers a Proxy send into the Broker message representation.
    pub fn into_message(self) -> Message {
        let mut message = Message::default();
        message.set_topic(self.topic);
        message.set_flag(self.flag);
        message.set_body(self.body);
        *message.properties_mut() = self.properties.into();
        *message.transaction_id_mut() = self.transaction_id;
        message
    }

    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn set_topic(&mut self, topic: impl Into<CheetahString>) {
        self.topic = topic.into();
    }

    pub fn flag(&self) -> i32 {
        self.flag
    }

    pub fn set_flag(&mut self, flag: i32) {
        self.flag = flag;
    }

    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    pub fn properties_mut(&mut self) -> &mut Properties {
        &mut self.properties
    }

    pub fn set_properties(&mut self, properties: Properties) {
        self.properties = properties;
    }

    pub fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key)
    }

    /// Adds or replaces one property.
    ///
    /// # Errors
    ///
    /// Returns an error for invalid property text or an oversized result. On failure the properties are unchanged.
    pub fn put_property(&mut self, key: impl AsRef<str>, value: impl AsRef<str>) -> Result<(), PropertyError> {
        self.properties.set(key, value.as_ref())
    }

    pub fn body(&self) -> Option<&[u8]> {
        self.body.as_deref()
    }

    pub fn body_bytes(&self) -> Option<&Bytes> {
        self.body.as_ref()
    }

    pub fn set_body(&mut self, body: Option<Vec<u8>>) {
        self.set_body_bytes(body.map(Bytes::from));
    }

    pub fn set_body_bytes(&mut self, body: Option<Bytes>) {
        self.properties.detach();
        self.body = body;
    }

    pub fn take_body(&mut self) -> Option<Bytes> {
        self.properties.detach();
        self.body.take()
    }

    /// Estimates owned storage retained by this message for ingress admission accounting.
    ///
    /// Text is counted by length. A value shared with another message is counted for each
    /// message that holds it, so the estimate errs high.
    pub fn retained_bytes(&self) -> usize {
        std::mem::size_of_val(self)
            .saturating_add(self.topic.len())
            .saturating_add(self.body.as_ref().map_or(0, Bytes::len))
            .saturating_add(self.transaction_id.as_ref().map_or(0, CheetahString::len))
            .saturating_add(self.properties.retained_storage_bytes())
    }

    pub fn transaction_id(&self) -> Option<&str> {
        self.transaction_id.as_deref()
    }

    pub fn set_transaction_id(&mut self, transaction_id: Option<impl Into<CheetahString>>) {
        self.transaction_id = transaction_id.map(Into::into);
    }
}

impl PartialEq for ProxyMessage {
    fn eq(&self, other: &Self) -> bool {
        self.topic == other.topic
            && self.flag == other.flag
            && self.body == other.body
            && self.transaction_id == other.transaction_id
            && self
                .properties
                .iter()
                .all(|(key, value)| other.property(key) == Some(value))
            && other.properties.iter().all(|(key, _)| self.property(key).is_some())
    }
}

impl Eq for ProxyMessage {}

/// Provider-neutral stored-message metadata returned by pull and pop ports.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyMessageExt {
    pub message: ProxyMessage,
    pub broker_name: String,
    pub queue_id: i32,
    pub store_size: i32,
    pub queue_offset: i64,
    pub sys_flag: i32,
    pub born_timestamp: i64,
    pub born_host: SocketAddr,
    pub store_timestamp: i64,
    pub store_host: SocketAddr,
    pub msg_id: String,
    pub commit_log_offset: i64,
    pub body_crc: u32,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
}

impl Default for ProxyMessageExt {
    fn default() -> Self {
        Self {
            message: ProxyMessage::default(),
            broker_name: String::new(),
            queue_id: 0,
            store_size: 0,
            queue_offset: 0,
            sys_flag: 0,
            born_timestamp: 0,
            born_host: SocketAddr::from(([127, 0, 0, 1], 10911)),
            store_timestamp: 0,
            store_host: SocketAddr::from(([127, 0, 0, 1], 10911)),
            msg_id: String::new(),
            commit_log_offset: 0,
            body_crc: 0,
            reconsume_times: 0,
            prepared_transaction_offset: 0,
        }
    }
}

impl ProxyMessageExt {
    /// Projects a consumed CommitLog record with the Broker identity resolved for its queue.
    pub fn from_stored(message: StoredMessage, queue: &MessageQueue) -> Self {
        let msg_id = message.offset_msg_id().as_str().to_owned();
        let meta = message.meta;
        Self {
            message: ProxyMessage {
                topic: message.topic,
                body: message.body,
                flag: meta.flag,
                properties: message.properties,
                transaction_id: None,
            },
            broker_name: queue.broker_name().to_string(),
            queue_id: meta.queue_id,
            store_size: meta.store_size,
            queue_offset: meta.queue_offset,
            sys_flag: meta.sys_flag.bits(),
            born_timestamp: meta.born_timestamp,
            born_host: meta.born_host.into(),
            store_timestamp: meta.store_timestamp,
            store_host: meta.store_host.into(),
            msg_id,
            commit_log_offset: meta.commit_log_offset,
            body_crc: meta.body_crc,
            reconsume_times: meta.reconsume_times,
            prepared_transaction_offset: meta.prepared_transaction_offset,
        }
    }

    /// Returns the stored record for remoting encoding, transferring the body and original property text.
    pub fn into_stored(self) -> StoredMessage {
        StoredMessage {
            topic: self.message.topic,
            body: self.message.body,
            properties: self.message.properties,
            meta: StoreMeta {
                queue_id: self.queue_id,
                store_size: self.store_size,
                queue_offset: self.queue_offset,
                sys_flag: SysFlag::from_bits(self.sys_flag),
                born_timestamp: self.born_timestamp,
                born_host: self.born_host.into(),
                store_timestamp: self.store_timestamp,
                store_host: self.store_host.into(),
                commit_log_offset: self.commit_log_offset,
                body_crc: self.body_crc,
                reconsume_times: self.reconsume_times,
                prepared_transaction_offset: self.prepared_transaction_offset,
                flag: self.message.flag,
            },
        }
    }

    pub fn topic(&self) -> &CheetahString {
        self.message.topic()
    }

    pub fn body(&self) -> Option<&[u8]> {
        self.message.body()
    }

    pub fn body_bytes(&self) -> Option<&Bytes> {
        self.message.body_bytes()
    }

    pub fn properties(&self) -> &Properties {
        self.message.properties()
    }

    pub fn property(&self, key: &str) -> Option<&str> {
        self.message.property(key)
    }

    pub fn flag(&self) -> i32 {
        self.message.flag()
    }

    pub fn broker_name(&self) -> &str {
        self.broker_name.as_str()
    }

    pub fn queue_id(&self) -> i32 {
        self.queue_id
    }

    pub fn store_size(&self) -> i32 {
        self.store_size
    }

    pub fn queue_offset(&self) -> i64 {
        self.queue_offset
    }

    pub fn sys_flag(&self) -> i32 {
        self.sys_flag
    }

    pub fn born_timestamp(&self) -> i64 {
        self.born_timestamp
    }

    pub fn born_host(&self) -> SocketAddr {
        self.born_host
    }

    pub fn store_timestamp(&self) -> i64 {
        self.store_timestamp
    }

    pub fn store_host(&self) -> SocketAddr {
        self.store_host
    }

    pub fn msg_id(&self) -> &str {
        self.msg_id.as_str()
    }

    pub fn commit_log_offset(&self) -> i64 {
        self.commit_log_offset
    }

    pub fn body_crc(&self) -> u32 {
        self.body_crc
    }

    pub fn reconsume_times(&self) -> i32 {
        self.reconsume_times
    }

    pub fn prepared_transaction_offset(&self) -> i64 {
        self.prepared_transaction_offset
    }

    /// Estimates owned storage retained by this message for ingress admission accounting.
    pub fn retained_bytes(&self) -> usize {
        std::mem::size_of_val(self)
            .saturating_add(self.message.retained_bytes())
            .saturating_add(self.broker_name.capacity())
            .saturating_add(self.msg_id.capacity())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn broker_round_trip_preserves_shared_wire_text_and_charges_hidden_records() {
        let raw = format!(
            "custom\x01first\x02{}\x02custom\x01last\x02TAGS\x01blue\x02",
            "malformed".repeat(700)
        );
        let properties = Properties::from_text(raw.clone().into()).unwrap();
        let value_ptr = properties.get("custom").unwrap().as_ptr();
        let body = Bytes::from_static(b"body");
        let stored = StoredMessage {
            topic: "Topic".into(),
            properties,
            body: Some(body.clone()),
            ..Default::default()
        };
        let queue = MessageQueue::from_parts("Topic", "Broker", 0);
        let mut proxy = ProxyMessageExt::from_stored(stored, &queue);
        assert_eq!(proxy.property("custom"), Some("last"));
        assert_eq!(proxy.property("custom").unwrap().as_ptr(), value_ptr);
        assert!(proxy.retained_bytes() >= raw.len());
        assert_eq!(proxy.properties().to_wire_string().as_str(), raw);
        proxy.message.properties_mut().remove("TAGS");
        assert!(proxy.retained_bytes() >= raw.len());
        let stored = proxy.into_stored();
        assert_eq!(stored.body.as_ref().unwrap().as_ptr(), body.as_ptr());
        assert_eq!(stored.properties.get("custom").unwrap().as_ptr(), value_ptr);
        assert_eq!(stored.properties.get("TAGS"), None);
    }

    #[test]
    fn removing_a_received_body_releases_the_response_backing_its_properties() {
        use cheetah_string::CheetahText;
        use std::sync::Arc;

        struct Reply(Arc<Vec<u8>>);
        impl AsRef<[u8]> for Reply {
            fn as_ref(&self) -> &[u8] {
                self.0.as_slice()
            }
        }

        let backing = Arc::new(b"bodyTAGS\x01blue\x02".to_vec());
        let weak = Arc::downgrade(&backing);
        let wire = Bytes::from_owner(Reply(backing));
        let stored = StoredMessage {
            topic: "Topic".into(),
            body: Some(wire.slice(..4)),
            properties: Properties::from_frame(CheetahText::try_from_bytes(wire.slice(4..)).unwrap()).unwrap(),
            ..Default::default()
        };
        drop(wire);
        let mut proxy = ProxyMessageExt::from_stored(stored, &MessageQueue::from_parts("Topic", "Broker", 0));
        drop(proxy.message.take_body());
        assert!(weak.upgrade().is_none());
        assert_eq!(proxy.property("TAGS"), Some("blue"));
    }

    #[test]
    fn equality_uses_visible_properties_independently_of_insertion_order() {
        let mut first = ProxyMessage::new("topic", b"body".as_slice());
        first.put_property("a", "old").unwrap();
        first.put_property("b", "2").unwrap();
        first.put_property("a", "1").unwrap();
        let mut second = ProxyMessage::new("topic", b"body".as_slice());
        second.put_property("a", "1").unwrap();
        second.put_property("b", "2").unwrap();
        assert_eq!(first, second);
        second.put_property("c", "3").unwrap();
        assert_ne!(first, second);
    }
}
