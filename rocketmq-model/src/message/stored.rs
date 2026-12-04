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

//! Messages read from CommitLog frames and exposed to consumers.

use std::fmt;

use bytes::Bytes;
use cheetah_string::CheetahString;

use super::id::format_offset_msg_id;
use super::{ClientMsgId, HostAddr, MessageIdText, Properties, PropertyError, SysFlag, SystemKey};

/// Fixed fields of a CommitLog message, including both address families.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StoreMeta {
    pub store_size: i32,
    pub body_crc: u32,
    pub queue_id: i32,
    pub flag: i32,
    pub queue_offset: i64,
    pub commit_log_offset: i64,
    pub sys_flag: SysFlag,
    pub born_timestamp: i64,
    pub born_host: HostAddr,
    pub store_timestamp: i64,
    pub store_host: HostAddr,
    pub reconsume_times: i32,
    pub prepared_transaction_offset: i64,
}

/// A decoded message. The body and received properties can share the response buffer.
#[derive(Clone, Default)]
pub struct StoredMessage {
    pub topic: CheetahString,
    /// `None` when skipped by the read policy, `Some(Bytes::new())` for a read, empty body.
    pub body: Option<Bytes>,
    pub properties: Properties,
    pub meta: StoreMeta,
}

impl fmt::Debug for StoredMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredMessage")
            .field("topic", &self.topic)
            .field("body_len", &self.body.as_ref().map(Bytes::len))
            .field("properties", &self.properties)
            .field("meta", &self.meta)
            .finish()
    }
}

/// The three fields owned by an inner batch member, as decoded by the protocol.
pub struct StoredBatchMember {
    pub flag: i32,
    pub body: Bytes,
    pub properties: Properties,
}

impl StoredMessage {
    pub fn topic(&self) -> &CheetahString {
        &self.topic
    }

    pub fn body(&self) -> Option<&Bytes> {
        self.body.as_ref()
    }

    /// Replaces or removes the body and releases the properties' reference to its response buffer.
    pub fn replace_body(&mut self, body: Option<Bytes>) -> Option<Bytes> {
        self.properties.detach();
        std::mem::replace(&mut self.body, body)
    }

    /// Copies the body and the received properties out of the buffer they were decoded from.
    ///
    /// A decoded message shares the response buffer with the other messages of that response,
    /// and that buffer can be larger than the response itself. Call this before holding the
    /// message beyond the response, such as in a consumer's queue, so that it keeps only its own
    /// bytes alive and not the whole buffer.
    pub fn detach(&mut self) {
        // Separate copies: one shared allocation for both would need an extra shared header
        // and a second UTF-8 check, and measured slower.
        if let Some(body) = &mut self.body {
            if !body.is_empty() {
                *body = Bytes::copy_from_slice(body);
            }
        }
        self.properties.detach();
    }

    pub fn properties(&self) -> &Properties {
        &self.properties
    }

    pub fn property(&self, key: impl AsRef<str>) -> Option<&str> {
        self.properties.get(key)
    }

    pub fn tags(&self) -> Option<&str> {
        self.properties.tags()
    }

    /// Returns the space-separated keys as stored on the wire.
    pub fn keys(&self) -> Option<&str> {
        self.properties.get(SystemKey::Keys)
    }

    /// Returns the producer ID used by the local transaction listener on prepared messages.
    /// The Broker's transaction ID remains separately available through [`SystemKey::TransactionId`].
    pub fn transaction_id(&self) -> Option<&str> {
        if self
            .properties
            .get(SystemKey::TransactionPrepared)?
            .eq_ignore_ascii_case("true")
        {
            self.properties.get(SystemKey::UniqueClientMsgId)
        } else {
            None
        }
    }

    pub fn queue_offset(&self) -> i64 {
        self.meta.queue_offset
    }

    pub fn queue_id(&self) -> i32 {
        self.meta.queue_id
    }

    pub fn reconsume_times(&self) -> i32 {
        self.meta.reconsume_times
    }

    pub fn store_timestamp(&self) -> i64 {
        self.meta.store_timestamp
    }

    pub fn store_size(&self) -> i32 {
        self.meta.store_size
    }

    pub fn born_timestamp(&self) -> i64 {
        self.meta.born_timestamp
    }

    pub fn flag(&self) -> i32 {
        self.meta.flag
    }

    /// Formats the physical location on demand, including for logical children of an inner batch.
    pub fn offset_msg_id(&self) -> MessageIdText {
        format_offset_msg_id(self.meta.store_host, self.meta.commit_log_offset)
    }

    /// Returns the producer's unique ID, or the physical ID when the property is absent.
    pub fn client_msg_id(&self) -> ClientMsgId<'_> {
        match self.properties.get(SystemKey::UniqueClientMsgId) {
            Some(id) => ClientMsgId::Uniq(id),
            None => ClientMsgId::Offset(self.offset_msg_id()),
        }
    }

    /// Expands decoded members in wire order, inheriting the parent's physical location and WAIT setting.
    /// Child queue offsets follow Java signed-long addition. Fields that describe an independent
    /// physical append (size, CRC, reconsume count and prepared transaction offset) are zero on children.
    ///
    /// # Errors
    ///
    /// Returns the member decoder's error or a property-length error if the inherited WAIT cannot fit.
    /// No partial batch is returned.
    pub fn unpack_inner_batch<E>(
        &self,
        members: impl IntoIterator<Item = Result<StoredBatchMember, E>>,
    ) -> Result<Vec<Self>, E>
    where
        E: From<PropertyError>,
    {
        let wait = self
            .properties
            .get(SystemKey::WaitStoreMsgOk)
            .is_none_or(|s| s.eq_ignore_ascii_case("true"));
        members
            .into_iter()
            .enumerate()
            .map(|(index, member)| {
                let mut member = member?;
                member
                    .properties
                    .set(SystemKey::WaitStoreMsgOk, if wait { "true" } else { "false" })?;
                Ok(Self {
                    topic: self.topic.clone(),
                    body: Some(member.body),
                    properties: member.properties,
                    meta: StoreMeta {
                        flag: member.flag,
                        queue_offset: self.meta.queue_offset.wrapping_add(index as i64),
                        store_size: 0,
                        body_crc: 0,
                        reconsume_times: 0,
                        prepared_transaction_offset: 0,
                        ..self.meta
                    },
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parent() -> StoredMessage {
        StoredMessage {
            topic: CheetahString::from_static_str("a-long-shared-topic-for-inner-members"),
            body: None,
            properties: Properties::new(),
            meta: StoreMeta {
                store_size: 512,
                body_crc: 1234,
                queue_id: 7,
                flag: 0x7f,
                queue_offset: i64::MAX,
                commit_log_offset: 8192,
                sys_flag: SysFlag::from_bits(0x30c0),
                born_timestamp: 123,
                born_host: HostAddr::V6(std::net::Ipv6Addr::LOCALHOST.octets(), 65432),
                store_timestamp: 456,
                store_host: HostAddr::V4([10, 0, 0, 15], 10911),
                reconsume_times: 3,
                prepared_transaction_offset: 2048,
            },
        }
    }

    fn member(flag: i32, body: &'static [u8]) -> StoredBatchMember {
        StoredBatchMember {
            flag,
            body: Bytes::from_static(body),
            properties: Properties::new(),
        }
    }

    #[test]
    fn client_id_borrows_the_last_uniq_key_and_falls_back_to_the_physical_offset() {
        let mut msg = parent();
        assert_eq!(msg.client_msg_id(), ClientMsgId::Offset(msg.offset_msg_id()));
        msg.properties = Properties::from_text("UNIQ_KEY\x01old\x02UNIQ_KEY\x01producer-id\x02".into()).unwrap();
        let ClientMsgId::Uniq(id) = msg.client_msg_id() else {
            panic!("missing producer ID");
        };
        assert_eq!(id, "producer-id");
        assert_eq!(id.as_ptr(), msg.properties.get("UNIQ_KEY").unwrap().as_ptr());
        assert_eq!(msg.offset_msg_id().as_str(), "0A00000F00002A9F0000000000002000");
    }

    #[test]
    fn prepared_messages_keep_the_producer_transaction_id_distinct_from_the_broker_id() {
        let mut message = parent();
        message.properties.set(SystemKey::TransactionId, "broker-id").unwrap();
        message
            .properties
            .set(SystemKey::UniqueClientMsgId, "producer-id")
            .unwrap();
        assert_eq!(message.transaction_id(), None);
        message.properties.set(SystemKey::TransactionPrepared, "TRUE").unwrap();
        assert_eq!(message.transaction_id(), Some("producer-id"));
        assert_eq!(message.property(SystemKey::TransactionId), Some("broker-id"));
    }

    #[test]
    fn inner_members_use_their_own_properties_and_flags_and_wrap_the_queue_offset() {
        let mut batch = parent();
        batch.properties.set("only-parent", "parent").unwrap();
        batch.properties.set(SystemKey::WaitStoreMsgOk, "FaLsE").unwrap();
        let mut first = member(-3, b"first");
        first.properties.set("only-child", "child").unwrap();
        first.properties.set(SystemKey::WaitStoreMsgOk, "true").unwrap();
        let children = batch
            .unpack_inner_batch([Ok::<_, PropertyError>(first), Ok(member(22, b""))])
            .unwrap();
        assert_eq!(children.len(), 2);
        assert_eq!(children[0].properties.get("only-child"), Some("child"));
        assert_eq!(children[0].body.as_deref(), Some(b"first".as_slice()));
        assert_eq!(children[1].body.as_deref(), Some(b"".as_slice()));
        for (child, (flag, offset)) in children.iter().zip([(-3, i64::MAX), (22, i64::MIN)]) {
            assert_eq!(child.topic.as_bytes().as_ptr(), batch.topic.as_bytes().as_ptr());
            assert_eq!(child.offset_msg_id(), batch.offset_msg_id());
            assert_eq!(child.properties.get("only-parent"), None);
            assert_eq!(child.properties.get(SystemKey::WaitStoreMsgOk), Some("false"));
            assert_eq!(
                child.meta,
                StoreMeta {
                    store_size: 0,
                    body_crc: 0,
                    reconsume_times: 0,
                    prepared_transaction_offset: 0,
                    flag,
                    queue_offset: offset,
                    ..batch.meta
                }
            );
        }
    }

    #[test]
    fn absent_wait_enables_it_and_a_later_invalid_member_fails_the_batch() {
        let batch = parent();
        let children = batch
            .unpack_inner_batch([Ok::<_, PropertyError>(member(1, b""))])
            .unwrap();
        assert_eq!(children[0].properties.get(SystemKey::WaitStoreMsgOk), Some("true"));
        assert!(batch.body.is_none());
        assert!(children[0].body.as_ref().unwrap().is_empty());

        let mut large = member(1, b"");
        large.properties.set("k", &"v".repeat(u16::MAX as usize - 3)).unwrap();
        assert_eq!(
            batch
                .unpack_inner_batch([Ok::<_, PropertyError>(member(0, b"")), Ok(large)])
                .unwrap_err(),
            PropertyError::TooLong
        );
    }

    #[test]
    fn detached_messages_keep_their_content_and_release_the_response_buffer() {
        let response = Bytes::from(b"padding-UNIQ_KEY\x01id-1\x02TAGS\x01TagA\x02-body-bytes-padding".to_vec());
        let mut message = parent();
        message.properties =
            Properties::from_frame(cheetah_string::CheetahText::try_from_bytes(response.slice(8..32)).unwrap())
                .unwrap();
        message.properties.set("added", "later").unwrap();
        message.body = Some(response.slice(33..43));
        assert!(!response.is_unique(), "decoded fields share the response");

        message.detach();

        assert!(response.is_unique(), "a detached message no longer holds the response");
        assert_eq!(message.body.as_deref(), Some(b"body-bytes".as_slice()));
        assert_eq!(message.property("UNIQ_KEY"), Some("id-1"));
        assert_eq!(message.tags(), Some("TagA"));
        assert_eq!(message.property("added"), Some("later"));

        let mut empty = parent();
        empty.body = Some(Bytes::new());
        empty.detach();
        assert_eq!(
            empty.body.as_deref(),
            Some(b"".as_slice()),
            "a read, empty body stays present"
        );
    }

    #[test]
    fn debugging_stored_messages_excludes_body_and_property_values() {
        let mut message = parent();
        message.body = Some(Bytes::from_static(b"private-body"));
        message.properties.set("credential", "private-property").unwrap();
        let rendered = format!("{message:?}");
        assert!(!rendered.contains("private-body"));
        assert!(!rendered.contains("private-property"));
        assert!(rendered.contains("body_len: Some(12)"));
    }
}
