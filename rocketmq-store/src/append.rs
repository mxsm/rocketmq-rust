// Copyright 2026 The RocketMQ Rust Authors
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

//! Inputs to CommitLog append operations. The append result owns the physical location.

use cheetah_string::CheetahString;
use rocketmq_model::common::message::message_batch::MessageExtBatch;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::message_single::Message;
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::{HostAddr, PropertyError, StoredMessage, SysFlag};
use thiserror::Error;

/// Selects whether to honor the stored WAIT property when acknowledging this append.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum AppendWait {
    #[default]
    MessageProperty,
    /// Acknowledge without waiting while preserving WAIT on the persisted message.
    Skip,
}

/// Routing and producer metadata supplied before Store assigns an append position.
#[derive(Debug, Clone, Copy)]
pub struct AppendMetadata {
    pub queue_id: i32,
    pub sys_flag: SysFlag,
    pub born_timestamp: i64,
    pub born_host: HostAddr,
    pub store_host: HostAddr,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
}

impl Default for AppendMetadata {
    fn default() -> Self {
        Self {
            queue_id: 0,
            sys_flag: SysFlag::default(),
            born_timestamp: 0,
            born_host: HostAddr::V4([0; 4], 0),
            store_host: HostAddr::V4([0; 4], 0),
            reconsume_times: 0,
            prepared_transaction_offset: 0,
        }
    }
}

/// A request cannot be represented as a new CommitLog record.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum AppendError {
    #[error("an append requires a topic of 1 to 32767 UTF-8 bytes")]
    InvalidTopic,
    #[error("cannot resend a stored message whose body was skipped")]
    MissingBody,
    #[error(transparent)]
    Properties(#[from] PropertyError),
}

impl AppendError {
    /// Maps an input failure to the existing Store result consumed by the Broker.
    pub fn put_status(self) -> crate::PutMessageStatus {
        match self {
            Self::Properties(PropertyError::TooLong) => crate::PutMessageStatus::PropertiesSizeExceeded,
            Self::InvalidTopic | Self::MissingBody | Self::Properties(_) => crate::PutMessageStatus::MessageIllegal,
        }
    }
}

/// A logical message ready for Store preparation, with one authoritative set of properties.
#[derive(Debug)]
pub struct AppendMessage {
    message: Message,
    metadata: AppendMetadata,
    wait: AppendWait,
    version: MessageVersion,
    queue_offset: i64,
    store_timestamp: i64,
    body_crc: u32,
}

impl AppendMessage {
    /// Takes ownership of the message and its routing metadata.
    ///
    /// # Errors
    ///
    /// Returns an error for a topic outside the CommitLog wire range or invalid properties.
    /// The encoder checks the final frame and property lengths after Store and Broker enrichment.
    pub fn from_request(message: Message, metadata: AppendMetadata) -> Result<Self, AppendError> {
        if message.topic().is_empty() || message.topic().len() > i16::MAX as usize {
            return Err(AppendError::InvalidTopic);
        }
        message.properties().as_wire()?;
        Ok(Self {
            message,
            metadata,
            wait: AppendWait::MessageProperty,
            version: MessageVersion::V1,
            queue_offset: 0,
            store_timestamp: 0,
            body_crc: 0,
        })
    }

    /// Starts a new append using the stored body and properties. Record offsets, size, CRC and
    /// storage timestamp belong to the previous append and are assigned again by Store.
    ///
    /// # Errors
    ///
    /// Returns an error if the read skipped the body or the stored topic cannot be encoded.
    pub fn resend(stored: &StoredMessage) -> Result<Self, AppendError> {
        let body = stored.body.as_ref().ok_or(AppendError::MissingBody)?;
        let mut message = Message::default();
        message.set_topic(stored.topic.clone());
        message.set_flag(stored.meta.flag);
        message.set_body(Some(body.clone()));
        *message.properties_mut() = stored.properties.clone().into();
        Self::from_request(
            message,
            AppendMetadata {
                queue_id: stored.meta.queue_id,
                sys_flag: stored.meta.sys_flag,
                born_timestamp: stored.meta.born_timestamp,
                born_host: stored.meta.born_host,
                store_host: stored.meta.store_host,
                reconsume_times: stored.meta.reconsume_times,
                prepared_transaction_offset: stored.meta.prepared_transaction_offset,
            },
        )
    }

    pub fn message(&self) -> &Message {
        &self.message
    }

    pub fn message_mut(&mut self) -> &mut Message {
        &mut self.message
    }

    pub fn metadata(&self) -> &AppendMetadata {
        &self.metadata
    }

    pub fn metadata_mut(&mut self) -> &mut AppendMetadata {
        &mut self.metadata
    }

    pub fn topic(&self) -> &CheetahString {
        self.message.topic()
    }

    pub fn queue_id(&self) -> i32 {
        self.metadata.queue_id
    }

    pub fn sys_flag(&self) -> SysFlag {
        self.metadata.sys_flag
    }

    pub fn born_host(&self) -> HostAddr {
        self.metadata.born_host
    }

    pub fn store_host(&self) -> HostAddr {
        self.metadata.store_host
    }

    pub fn born_timestamp(&self) -> i64 {
        self.metadata.born_timestamp
    }

    pub fn reconsume_times(&self) -> i32 {
        self.metadata.reconsume_times
    }

    pub fn prepared_transaction_offset(&self) -> i64 {
        self.metadata.prepared_transaction_offset
    }

    pub fn queue_offset(&self) -> i64 {
        self.queue_offset
    }

    pub fn set_queue_offset(&mut self, offset: i64) {
        self.queue_offset = offset;
    }

    pub fn store_timestamp(&self) -> i64 {
        self.store_timestamp
    }

    pub fn set_store_timestamp(&mut self, timestamp: i64) {
        self.store_timestamp = timestamp;
    }

    pub fn body_crc(&self) -> u32 {
        self.body_crc
    }

    pub fn set_body_crc(&mut self, crc: u32) {
        self.body_crc = crc;
    }

    pub fn version(&self) -> MessageVersion {
        self.version
    }

    pub fn set_version(&mut self, version: MessageVersion) {
        self.version = version;
    }

    pub fn waits_for_store(&self) -> bool {
        self.wait == AppendWait::MessageProperty && self.message.is_wait_store_msg_ok()
    }

    pub fn append_wait(&self) -> AppendWait {
        self.wait
    }

    pub fn set_append_wait(&mut self, wait: AppendWait) {
        self.wait = wait;
    }
}

/// A producer batch shares its envelope and route. Encoded frames belong to the prepared payload.
#[derive(Debug)]
pub struct AppendBatch {
    message: AppendMessage,
}

impl AppendBatch {
    pub fn new(message: AppendMessage) -> Self {
        Self { message }
    }

    pub fn message(&self) -> &AppendMessage {
        &self.message
    }

    pub fn message_mut(&mut self) -> &mut AppendMessage {
        &mut self.message
    }

    pub fn into_message(self) -> AppendMessage {
        self.message
    }
}

// The Broker still submits these types until its append entry points migrate.
impl TryFrom<MessageExtBrokerInner> for AppendMessage {
    type Error = AppendError;

    fn try_from(old: MessageExtBrokerInner) -> Result<Self, Self::Error> {
        let inner = old.message_ext_inner;
        let mut request = Self::from_request(
            inner.message,
            AppendMetadata {
                queue_id: inner.queue_id,
                sys_flag: SysFlag::from_bits(inner.sys_flag),
                born_timestamp: inner.born_timestamp,
                born_host: inner.born_host.into(),
                store_host: inner.store_host.into(),
                reconsume_times: inner.reconsume_times,
                prepared_transaction_offset: inner.prepared_transaction_offset,
            },
        )?;
        use rocketmq_model::common::message::message_ext_broker_inner::AppendWait as LegacyWait;
        request.wait = match old.append_wait {
            LegacyWait::MessageProperty => AppendWait::MessageProperty,
            LegacyWait::Skip => AppendWait::Skip,
        };
        request.version = old.version;
        request.queue_offset = inner.queue_offset;
        request.store_timestamp = inner.store_timestamp;
        request.body_crc = inner.body_crc;
        Ok(request)
    }
}

impl TryFrom<MessageExtBatch> for AppendBatch {
    type Error = AppendError;

    fn try_from(old: MessageExtBatch) -> Result<Self, Self::Error> {
        AppendMessage::try_from(old.message_ext_broker_inner).map(Self::new)
    }
}

#[cfg(test)]
pub(crate) fn test_message() -> AppendMessage {
    let mut message = Message::default();
    message.set_topic("TestTopic".into());
    message.set_body(Some(bytes::Bytes::new()));
    AppendMessage::from_request(message, AppendMetadata::default()).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use rocketmq_model::message::{Properties, StoreMeta, SystemKey};

    #[test]
    fn resend_preserves_contents_without_reusing_the_previous_append_position() {
        let source = StoredMessage {
            topic: "original".into(),
            body: Some(Bytes::from_static(b"payload")),
            properties: Properties::from_text("TAGS\x01original\x02WAIT\x01false\x02".into()).unwrap(),
            meta: StoreMeta {
                flag: 8,
                queue_id: 3,
                queue_offset: 41,
                commit_log_offset: 9001,
                sys_flag: SysFlag::from_bits(0x4000),
                born_timestamp: 123,
                born_host: HostAddr::V6([1; 16], 32768),
                store_host: HostAddr::V4([10, 0, 0, 1], 10911),
                reconsume_times: 2,
                prepared_transaction_offset: 397,
                store_timestamp: 456,
                store_size: 128,
                body_crc: 12345,
            },
        };
        let mut next = AppendMessage::resend(&source).unwrap();
        assert_eq!(next.born_host(), source.meta.born_host);
        assert_eq!(next.store_host(), source.meta.store_host);
        assert_eq!(next.prepared_transaction_offset(), 397);
        assert_eq!(next.message().flag(), 8);
        assert_eq!(next.queue_id(), 3);
        assert_eq!(next.sys_flag(), source.meta.sys_flag);
        assert_eq!(
            next.message().body_slice().as_ptr(),
            source.body.as_ref().unwrap().as_ptr()
        );
        assert_eq!(next.queue_offset(), 0);
        assert_eq!(next.store_timestamp(), 0);
        assert_eq!(next.body_crc(), 0);
        assert!(!next.waits_for_store());
        next.message_mut().set_tags("rerouted".into());
        assert_eq!(source.properties.get(SystemKey::Tags), Some("original"));
        assert_eq!(next.message().tags(), Some("rerouted"));
        let mut skipped = source;
        skipped.body = None;
        assert!(matches!(AppendMessage::resend(&skipped), Err(AppendError::MissingBody)));
        skipped.body = Some(Bytes::new());
        assert!(AppendMessage::resend(&skipped)
            .unwrap()
            .message()
            .body_slice()
            .is_empty());
    }
}
