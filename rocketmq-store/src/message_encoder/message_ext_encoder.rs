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

use std::borrow::Cow;
use std::sync::Arc;

use crate::append::AppendBatch;
use crate::append::AppendMessage;
use bytes::Buf;
use bytes::BufMut;
use bytes::BytesMut;
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::{Properties, StoreMeta, SystemKey};
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::common::message::message_decoder::PROPERTY_SEPARATOR;
use rocketmq_protocol::message::frame::{FrameError, FrameHeader};
use tracing::warn;

use crate::base::message_result::PutMessageResult;
use crate::base::message_status_enum::PutMessageStatus;
use crate::base::put_message_context::PutMessageContext;
use crate::config::message_store_config::MessageStoreConfig;
use crate::log_file::commit_log::CRC32_RESERVED_LEN;

pub struct MessageExtEncoder {
    byte_buf: BytesMut,
    max_message_body_size: i32,
    max_message_size: i32,
    crc32_reserved_length: i32,
    auto_version: bool,
}

impl MessageExtEncoder {
    pub fn new(message_store_config: Arc<MessageStoreConfig>) -> MessageExtEncoder {
        let max_message_body_size = message_store_config.max_message_size;
        let max_message_size = if i32::MAX - max_message_body_size >= 64 * 1024 {
            max_message_body_size + 64 * 1024
        } else {
            i32::MAX
        };
        let crc32_reserved_length = if message_store_config.enabled_append_prop_crc {
            CRC32_RESERVED_LEN
        } else {
            0
        };
        MessageExtEncoder {
            byte_buf: BytesMut::with_capacity(max_message_size as usize),
            max_message_body_size,
            max_message_size,
            crc32_reserved_length,
            auto_version: message_store_config.auto_message_version_on_topic_len,
        }
    }

    pub fn encode(&mut self, msg_inner: &AppendMessage) -> Option<PutMessageResult> {
        self.byte_buf.clear();

        let Ok(properties) = msg_inner.message().properties().as_wire() else {
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        };
        let crc_bytes = self.crc32_reserved_length as usize;
        let separator = crc_bytes != 0 && properties.needs_trailing_separator();
        let properties_length = properties.encoded_len() + usize::from(separator) + crc_bytes;

        if properties_length > i16::MAX as usize {
            warn!(
                "putMessage message properties length too long. length={}",
                properties_length
            );
            return Some(PutMessageResult::new(
                PutMessageStatus::PropertiesSizeExceeded,
                None,
                false,
            ));
        }

        let body = msg_inner.message().body_slice();
        let body_length = body.len();
        let Ok(mut header) = frame_header(
            msg_inner,
            self.auto_version,
            msg_inner.queue_offset(),
            msg_inner.prepared_transaction_offset(),
        ) else {
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        };
        let Ok(msg_len) = header.total_size(body_length, properties_length) else {
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        };

        // Exceeds the maximum message body
        if body_length > self.max_message_body_size as usize {
            warn!(
                "message body size exceeded, msg total size: {}, msg body size: {}, maxMessageSize: {}",
                msg_len, body_length, self.max_message_body_size
            );
            return Some(PutMessageResult::new(PutMessageStatus::MessageIllegal, None, false));
        }

        // Exceeds the maximum message
        if msg_len > self.max_message_size {
            warn!(
                "message size exceeded, msg total size: {}, msg body size: {}, maxMessageSize: {}",
                msg_len, body_length, self.max_message_size
            );
            return Some(PutMessageResult::new(PutMessageStatus::MessageIllegal, None, false));
        }

        if header
            .write(
                &mut self.byte_buf,
                body,
                msg_inner.body_crc(),
                msg_inner.message().flag(),
                properties_length,
            )
            .is_err()
        {
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        }
        properties.encode_into(&mut self.byte_buf);
        if separator {
            self.byte_buf.put_u8(PROPERTY_SEPARATOR as u8);
        }
        // The append sequencer replaces these bytes with the CRC of the patched frame.
        self.byte_buf.put_bytes(0, crc_bytes);
        None
    }

    pub fn encode_batch(
        &mut self,
        message_ext_batch: &AppendBatch,
        put_message_context: &mut PutMessageContext,
    ) -> Option<BytesMut> {
        self.byte_buf.clear();

        let mut messages_byte_buff = message_ext_batch.message().message().body_slice();
        let total_length = messages_byte_buff.len();
        if total_length > self.max_message_body_size as usize {
            warn!(
                "message body size exceeded, msg body size: {}, maxMessageSize: {}",
                total_length, self.max_message_body_size
            );
            return None;
        }

        let batch_properties =
            shared_member_properties(message_ext_batch.message().message().properties().as_wire().ok()?);
        let batch_len = batch_properties.encoded_len();
        let crc_bytes = self.crc32_reserved_length as usize;
        let batch_crc_separator = crc_bytes != 0 && batch_properties.needs_trailing_separator();

        // Queue and physical offsets are patched at append time. Batch records cannot be transactional.
        let mut header = frame_header(message_ext_batch.message(), self.auto_version, 0, 0).ok()?;
        let mut batch_size = 0;
        while messages_byte_buff.has_remaining() {
            batch_size += 1;
            // A producer batch entry has five i32 fields through body length and an i16 property length.
            if messages_byte_buff.remaining() < 22 {
                return None;
            }
            let declared = usize::try_from(messages_byte_buff.get_i32()).ok()?;
            if declared < 22 || declared - 4 > messages_byte_buff.remaining() {
                return None;
            }
            let (mut entry, remaining) = messages_byte_buff.split_at(declared - 4);
            messages_byte_buff = remaining;
            entry.advance(8); // Batch magic and the CRC placeholder supplied by producers.
            let flag = entry.get_i32();
            let body_len = entry.get_i32();
            let body_size = usize::try_from(body_len).ok()?;
            if body_size > entry.remaining() - 2 {
                return None;
            }
            let (body, mut entry) = entry.split_at(body_size);
            let body_crc = crc32(body);
            let properties_len = usize::try_from(entry.get_i16()).ok()?;
            if properties_len != entry.remaining() {
                return None;
            }
            let properties_body = entry;
            let child_separator = (batch_len != 0 || crc_bytes != 0)
                && properties_body
                    .last()
                    .is_some_and(|last| *last != PROPERTY_SEPARATOR as u8);
            let properties_size = properties_body.len()
                + usize::from(child_separator)
                + batch_len
                + usize::from(batch_crc_separator)
                + crc_bytes;
            header
                .write(&mut self.byte_buf, body, body_crc, flag, properties_size)
                .ok()?;
            self.byte_buf.put(properties_body);
            if child_separator {
                self.byte_buf.put_u8(PROPERTY_SEPARATOR as u8);
            }
            batch_properties.encode_into(&mut self.byte_buf);
            if batch_crc_separator {
                self.byte_buf.put_u8(PROPERTY_SEPARATOR as u8);
            }
            self.byte_buf.put_bytes(0, crc_bytes);
        }
        put_message_context.set_batch_size(batch_size);
        put_message_context.set_phy_pos(vec![0; batch_size as usize]);

        Some(self.byte_buf.split())
    }

    pub fn get_encoder_buffer(&mut self) -> bytes::Bytes {
        let len = self.byte_buf.len();
        self.byte_buf.copy_to_bytes(len)
    }

    pub(crate) fn matches_config(&self, config: &MessageStoreConfig) -> bool {
        self.max_message_body_size == config.max_message_size
            && (self.crc32_reserved_length != 0) == config.enabled_append_prop_crc
            && self.auto_version == config.auto_message_version_on_topic_len
    }

    pub fn get_max_message_body_size(&self) -> i32 {
        self.max_message_body_size
    }

    pub fn update_encoder_buffer_capacity(&mut self, new_max_message_body_size: i32) {
        self.max_message_body_size = new_max_message_body_size;
        self.max_message_size = if i32::MAX - new_max_message_body_size >= 64 * 1024 {
            new_max_message_body_size + 64 * 1024
        } else {
            i32::MAX
        };
        self.byte_buf.resize(self.max_message_size as usize, 0);
    }

    pub fn byte_buf(&mut self) -> BytesMut {
        self.byte_buf.split()
    }
}

// The envelope has its own ID and can carry the union of member keys for BatchCQ.
// Ordinary queues store each member separately. Preserve that member's own identity,
// indexes and tag, including when the producer left one of them absent.
fn shared_member_properties(properties: &Properties) -> Cow<'_, Properties> {
    let member_fields = [SystemKey::UniqueClientMsgId, SystemKey::Keys, SystemKey::Tags];
    if member_fields.iter().any(|key| properties.get(key).is_some()) {
        let mut shared = properties.clone();
        for key in member_fields {
            shared.remove(key);
        }
        Cow::Owned(shared)
    } else {
        Cow::Borrowed(properties)
    }
}

fn frame_header(
    message: &AppendMessage,
    auto_version: bool,
    queue_offset: i64,
    prepared_transaction_offset: i64,
) -> Result<FrameHeader<'_>, FrameError> {
    if message.topic().is_empty() {
        return Err(FrameError::InvalidLength("topic"));
    }
    let meta = StoreMeta {
        queue_id: message.queue_id(),
        flag: message.message().flag(),
        sys_flag: message.sys_flag(),
        born_timestamp: message.born_timestamp(),
        born_host: message.born_host(),
        store_timestamp: message.store_timestamp(),
        store_host: message.store_host(),
        reconsume_times: message.reconsume_times(),
        prepared_transaction_offset,
        queue_offset,
        // The append sequencer assigns the final physical offset under the writer lock.
        commit_log_offset: 0,
        store_size: 0,
        body_crc: message.body_crc(),
    };
    let version = if auto_version && message.topic().len() > i8::MAX as usize {
        MessageVersion::V2
    } else {
        message.version()
    };
    FrameHeader::new(version, message.topic().as_bytes(), &meta)
}

#[cfg(test)]
mod tests {
    use rocketmq_model::message::HostAddr;
    use rocketmq_protocol::common::message::message_decoder as MessageDecoder;
    use std::net::SocketAddr;
    use std::sync::Arc;

    use bytes::Bytes;
    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn ordinary_batch_keeps_each_members_own_id_keys_and_tag() {
        use rocketmq_model::common::message::message_single::Message;
        use rocketmq_protocol::message::frame::decode_batch;

        let mut first = Message::default();
        first.set_body(Some(Bytes::from_static(b"first")));
        first.set_keys("one".into());
        first.set_tags("first-tag".into());
        first
            .properties_mut()
            .put(SystemKey::UniqueClientMsgId.as_ref().into(), "first-id".into());
        let mut second = Message::default();
        second.set_body(Some(Bytes::from_static(b"second")));
        second
            .properties_mut()
            .put(SystemKey::UniqueClientMsgId.as_ref().into(), "second-id".into());

        let mut append = message_with_body_size(1);
        let envelope = append.message_mut();
        envelope.set_body(Some(MessageDecoder::encode_messages(&[first, second]).unwrap()));
        envelope.set_keys("one two".into());
        envelope.set_tags("aggregate-tag".into());
        envelope
            .properties_mut()
            .put(SystemKey::UniqueClientMsgId.as_ref().into(), "batch-id".into());
        envelope.properties_mut().put("CLUSTER".into(), "test-cluster".into());
        let batch = AppendBatch::new(append);
        let mut encoder = MessageExtEncoder::new(Arc::new(MessageStoreConfig::default()));
        let frames = encoder
            .encode_batch(&batch, &mut PutMessageContext::default())
            .unwrap()
            .freeze();
        let records = decode_batch(&frames).unwrap();
        assert_eq!(records.len(), 2);
        for (record, (id, keys, tag)) in records
            .iter()
            .zip([("first-id", Some("one"), Some("first-tag")), ("second-id", None, None)])
        {
            assert_eq!(record.properties.get(SystemKey::UniqueClientMsgId), Some(id));
            assert_eq!(record.properties.get(SystemKey::Keys), keys);
            assert_eq!(record.properties.get(SystemKey::Tags), tag);
            assert_eq!(record.properties.get("CLUSTER"), Some("test-cluster"));
        }
    }

    #[test]
    fn hosts_are_written_as_the_message_codec_encodes_them() {
        for address in [
            "10.1.2.3:10911".parse::<SocketAddr>().unwrap(),
            "[2001:db8::1]:65535".parse().unwrap(),
        ] {
            let mut written = BytesMut::new();
            HostAddr::from(address).encode_into(&mut written);
            assert_eq!(SocketAddr::from(HostAddr::from(address)), address);
            let mut expected = match address.ip() {
                std::net::IpAddr::V4(ip) => ip.octets().to_vec(),
                std::net::IpAddr::V6(ip) => ip.octets().to_vec(),
            };
            expected.extend_from_slice(&u32::from(address.port()).to_be_bytes());
            assert_eq!(&written[..], expected);
        }
    }

    fn message_with_body_size(body_size: usize) -> AppendMessage {
        let mut message = crate::append::test_message();
        message
            .message_mut()
            .set_topic(CheetahString::from_static_str("TopicTest"));
        message.message_mut().set_body(Some(Bytes::from(vec![0_u8; body_size])));
        message
    }

    #[test]
    fn single_and_batch_frames_match_protocol_layout_for_all_host_families() {
        let born_hosts = ["10.1.2.3:32768", "[2001:db8::1]:32768"];
        let store_hosts = ["192.0.2.9:65535", "[2001:db8::9]:65535"];
        let mut encoder = MessageExtEncoder::new(Arc::new(MessageStoreConfig::default()));
        for born in born_hosts.map(|host| host.parse::<SocketAddr>().unwrap()) {
            for store in store_hosts.map(|host| host.parse::<SocketAddr>().unwrap()) {
                let host_bits = (if born.is_ipv6() { 0x10 } else { 0 }) | (if store.is_ipv6() { 0x20 } else { 0 });
                // Preserve both a non-host protocol bit and an unknown high bit.
                let flags = 0x4000_0002 | host_bits;
                let mut message = rocketmq_model::message::StoredMessage {
                    topic: "TopicTest".into(),
                    body: Some(Bytes::from_static(&[0; 3])),
                    meta: rocketmq_model::message::StoreMeta {
                        born_host: born.into(),
                        store_host: store.into(),
                        queue_id: 19,
                        queue_offset: 11,
                        prepared_transaction_offset: 99,
                        flag: 7,
                        reconsume_times: 3,
                        born_timestamp: 0x0102_0304_0506_0708,
                        store_timestamp: 0x1112_1314_1516_1718,
                        body_crc: crc32(&[0; 3]),
                        sys_flag: rocketmq_model::message::SysFlag::from_bits(flags),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                let mut expected_single = BytesMut::new();
                rocketmq_protocol::message::frame::encode_frame(&message, &mut expected_single).unwrap();
                let outgoing = rocketmq_model::message::Message::builder()
                    .topic(message.topic.clone())
                    .body(message.body.clone().unwrap())
                    .flag(rocketmq_model::message::MessageFlag::from_bits(message.flag()))
                    .build_unchecked();
                let mut inner = AppendMessage::from_request(
                    outgoing.clone(),
                    crate::append::AppendMetadata {
                        born_host: born.into(),
                        store_host: store.into(),
                        sys_flag: rocketmq_model::message::SysFlag::from_bits(flags ^ 0x30),
                        queue_id: message.meta.queue_id,
                        reconsume_times: message.meta.reconsume_times,
                        born_timestamp: message.meta.born_timestamp,
                        prepared_transaction_offset: message.meta.prepared_transaction_offset,
                    },
                )
                .unwrap();
                inner.set_queue_offset(message.meta.queue_offset);
                inner.set_store_timestamp(message.meta.store_timestamp);
                inner.set_body_crc(message.meta.body_crc);
                assert!(encoder.encode(&inner).is_none());
                let encoded = encoder.get_encoder_buffer();
                assert_eq!(encoded, expected_single);
                let decoded = rocketmq_protocol::message::frame::FrameView::parse(&encoded)
                    .and_then(|view| {
                        view.materialize(rocketmq_protocol::message::frame::ReadPolicy {
                            read_body: true,
                            decompress_body: false,
                            check_crc: true,
                        })
                    })
                    .unwrap();
                assert_eq!(
                    (
                        SocketAddr::from(decoded.meta.born_host),
                        SocketAddr::from(decoded.meta.store_host),
                        decoded.meta.sys_flag.bits()
                    ),
                    (born, store, flags)
                );

                message.meta.queue_offset = 0;
                message.meta.prepared_transaction_offset = 0;
                let mut expected_batch = BytesMut::new();
                rocketmq_protocol::message::frame::encode_frame(&message, &mut expected_batch).unwrap();
                let packed = MessageDecoder::encode_message(&outgoing).unwrap();
                inner.message_mut().set_body(Some(packed));
                let batch = AppendBatch::new(inner);
                let frame = encoder.encode_batch(&batch, &mut PutMessageContext::default()).unwrap();
                assert_eq!(frame.freeze(), expected_batch);
            }
        }
    }

    #[test]
    fn version_selection_preserves_topic_bytes_and_rejects_a_truncated_v1_length() {
        use rocketmq_protocol::message::frame::FrameView;
        let mut message = message_with_body_size(1);
        let mut encoder = MessageExtEncoder::new(Arc::new(MessageStoreConfig {
            auto_message_version_on_topic_len: true,
            ..Default::default()
        }));
        for (length, expected) in [
            (127, MessageVersion::V1),
            (128, MessageVersion::V2),
            (256, MessageVersion::V2),
        ] {
            message.message_mut().set_topic("a".repeat(length).into());
            assert!(encoder.encode(&message).is_none());
            let bytes = encoder.get_encoder_buffer();
            let frame = FrameView::parse(&bytes).unwrap();
            assert_eq!(frame.layout().version, expected);
            assert_eq!(frame.topic(), message.topic().as_str());
        }
        let mut fixed = MessageExtEncoder::new(Arc::new(MessageStoreConfig {
            auto_message_version_on_topic_len: false,
            ..Default::default()
        }));
        assert_eq!(
            fixed.encode(&message).unwrap().put_message_status(),
            PutMessageStatus::MessageIllegal
        );
    }

    #[test]
    fn message_ext_encoder_new_creates_encoder_with_correct_config() {
        let config = Arc::new(MessageStoreConfig::default());
        let encoder = MessageExtEncoder::new(Arc::clone(&config));

        assert_eq!(encoder.max_message_body_size, config.max_message_size);
    }

    #[test]
    fn encoder_preserves_the_user_property_named_properties_string() {
        let mut message = message_with_body_size(1);
        let text = "TAGS\u{1}events\u{2}propertiesString\u{1}user data\u{2}";
        *message.message_mut().properties_mut() =
            rocketmq_model::common::message::message_property::MessageProperties::from_encoded(Bytes::from_static(
                text.as_bytes(),
            ));
        let mut encoder = MessageExtEncoder::new(Arc::new(MessageStoreConfig::default()));
        assert!(encoder.encode(&message).is_none());
        let record = encoder.get_encoder_buffer();
        let view = rocketmq_protocol::message::frame::FrameView::parse(&record).unwrap();
        assert_eq!(view.properties(), text);
        let stored = view.materialize(Default::default()).unwrap();
        assert_eq!(stored.property("propertiesString"), Some("user data"));
    }

    #[test]
    fn encode_encodes_message_correctly() {
        let config = Arc::new(MessageStoreConfig::default());
        let mut encoder = MessageExtEncoder::new(Arc::clone(&config));
        let msg_inner = crate::append::test_message();

        let result = encoder.encode(&msg_inner);

        assert!(result.is_none());
    }

    #[test]
    fn encode_accepts_exact_configured_body_limit() {
        let config = MessageStoreConfig {
            max_message_size: 1024,
            ..MessageStoreConfig::default()
        };
        let mut encoder = MessageExtEncoder::new(Arc::new(config));
        let message = message_with_body_size(1024);

        assert!(encoder.encode(&message).is_none());
    }

    #[test]
    fn encode_rejects_body_one_byte_over_configured_limit() {
        let config = MessageStoreConfig {
            max_message_size: 1024,
            ..MessageStoreConfig::default()
        };
        let mut encoder = MessageExtEncoder::new(Arc::new(config));
        let message = message_with_body_size(1025);

        let result = encoder.encode(&message).expect("oversized body must be rejected");
        assert_eq!(result.put_message_status(), PutMessageStatus::MessageIllegal);
    }

    #[test]
    fn get_encoder_buffer_returns_correct_buffer() {
        let config = Arc::new(MessageStoreConfig::default());
        let mut encoder = MessageExtEncoder::new(Arc::clone(&config));

        let buffer = encoder.get_encoder_buffer();

        assert_eq!(buffer.len(), 0);
    }

    #[test]
    fn get_max_message_body_size_returns_correct_size() {
        let config = Arc::new(MessageStoreConfig::default());
        let encoder = MessageExtEncoder::new(Arc::clone(&config));

        let size = encoder.get_max_message_body_size();

        assert_eq!(size, config.max_message_size);
    }

    #[test]
    fn update_encoder_buffer_capacity_updates_capacity_correctly() {
        let config = Arc::new(MessageStoreConfig::default());
        let mut encoder = MessageExtEncoder::new(Arc::clone(&config));

        encoder.update_encoder_buffer_capacity(200);

        assert_eq!(encoder.max_message_body_size, 200);
    }

    #[test]
    fn encode_batch_stores_the_broker_computed_body_crc() {
        use std::collections::BTreeMap;

        use rocketmq_model::common::message::message_single::Message;

        use crate::log_file::commit_log::check_message_and_return_size;

        // The client batch encoder writes 0 into every record's BODYCRC and leaves it to the
        // broker, so the stored record is only valid if the broker computes the CRC itself.
        let batch_message = |body: &[u8]| {
            Message::builder()
                .topic(CheetahString::from_static_str("BatchCrcTopic"))
                .body(body.to_vec())
                .build_unchecked()
        };
        let messages = [batch_message(b"first batch body"), batch_message(b"second batch body")];
        let mut inner = crate::append::test_message();
        inner.set_version(MessageVersion::V1);
        inner
            .message_mut()
            .set_topic(CheetahString::from_static_str("BatchCrcTopic"));
        inner.metadata_mut().queue_id = 0;
        inner
            .message_mut()
            .set_body(Some(MessageDecoder::encode_messages(&messages).unwrap()));
        inner.set_store_timestamp(1234);
        let batch = AppendBatch::new(inner);

        let config = Arc::new(MessageStoreConfig::default());
        let mut encoder = MessageExtEncoder::new(Arc::clone(&config));
        let mut context = PutMessageContext::new("BatchCrcTopic-0".to_string());
        let mut stored = encoder
            .encode_batch(&batch, &mut context)
            .expect("batch should encode")
            .freeze();

        let delay_level_table = BTreeMap::new();
        let mut records = 0;
        while !stored.is_empty() {
            let mut unchecked = stored.clone();
            let layout =
                check_message_and_return_size(&mut unchecked, false, false, true, &config, 0, &delay_level_table);
            assert!(layout.success, "stored record {records} must be well formed");
            let checked = check_message_and_return_size(&mut stored, true, false, true, &config, 0, &delay_level_table);
            assert!(
                checked.success,
                "stored record {records} must carry the CRC of its body for recovery with checkCrcOnRecover"
            );
            records += 1;
        }
        assert_eq!(records, messages.len());
    }
}
