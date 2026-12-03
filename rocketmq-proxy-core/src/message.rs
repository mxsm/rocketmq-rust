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
use std::net::SocketAddr;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::message::{MessageQueue, StoredMessage};

/// Provider-neutral message payload passed across the Proxy Core boundary.
///
/// Text is held as [`CheetahString`], the representation Broker messages use, so moving a
/// message between the remoting, gRPC and Broker sides clones its topic and properties instead
/// of copying them.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProxyMessage {
    topic: CheetahString,
    flag: i32,
    properties: HashMap<CheetahString, CheetahString>,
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

    pub fn properties(&self) -> &HashMap<CheetahString, CheetahString> {
        &self.properties
    }

    pub fn properties_mut(&mut self) -> &mut HashMap<CheetahString, CheetahString> {
        &mut self.properties
    }

    pub fn set_properties(&mut self, properties: HashMap<CheetahString, CheetahString>) {
        self.properties = properties;
    }

    pub fn property(&self, key: &str) -> Option<&str> {
        self.properties.get(key).map(CheetahString::as_str)
    }

    pub fn put_property(&mut self, key: impl Into<CheetahString>, value: impl Into<CheetahString>) {
        self.properties.insert(key.into(), value.into());
    }

    pub fn body(&self) -> Option<&[u8]> {
        self.body.as_deref()
    }

    pub fn body_bytes(&self) -> Option<&Bytes> {
        self.body.as_ref()
    }

    pub fn set_body(&mut self, body: Option<Vec<u8>>) {
        self.body = body.map(Bytes::from);
    }

    pub fn set_body_bytes(&mut self, body: Option<Bytes>) {
        self.body = body;
    }

    pub fn take_body(&mut self) -> Option<Bytes> {
        self.body.take()
    }

    /// Estimates owned storage retained by this message for ingress admission accounting.
    ///
    /// Text is counted by length. A value shared with another message is counted for each
    /// message that holds it, so the estimate errs high.
    pub fn retained_bytes(&self) -> usize {
        let property_table_bytes = self.properties.capacity().saturating_mul(
            std::mem::size_of::<(CheetahString, CheetahString)>().saturating_add(2 * std::mem::size_of::<usize>()),
        );
        self.properties.iter().fold(
            std::mem::size_of_val(self)
                .saturating_add(self.topic.len())
                .saturating_add(self.body.as_ref().map_or(0, Bytes::len))
                .saturating_add(self.transaction_id.as_ref().map_or(0, CheetahString::len))
                .saturating_add(property_table_bytes),
            |retained, (key, value)| retained.saturating_add(key.len()).saturating_add(value.len()),
        )
    }

    pub fn transaction_id(&self) -> Option<&str> {
        self.transaction_id.as_deref()
    }

    pub fn set_transaction_id(&mut self, transaction_id: Option<impl Into<CheetahString>>) {
        self.transaction_id = transaction_id.map(Into::into);
    }
}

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
        let properties = message
            .properties
            .iter()
            .map(|(key, value)| (CheetahString::from_slice(key), CheetahString::from_slice(value)))
            .collect();
        Self {
            message: ProxyMessage {
                topic: message.topic,
                body: message.body,
                flag: meta.flag,
                properties,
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

    pub fn topic(&self) -> &CheetahString {
        self.message.topic()
    }

    pub fn body(&self) -> Option<&[u8]> {
        self.message.body()
    }

    pub fn body_bytes(&self) -> Option<&Bytes> {
        self.message.body_bytes()
    }

    pub fn properties(&self) -> &HashMap<CheetahString, CheetahString> {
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
