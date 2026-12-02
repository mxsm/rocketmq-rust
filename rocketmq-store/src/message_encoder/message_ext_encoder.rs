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

use bytes::Buf;
use bytes::BufMut;
use bytes::BytesMut;
use rocketmq_model::common::message::message_batch::MessageExtBatch;
use rocketmq_model::common::message::message_ext_broker_inner::MessageExtBrokerInner;
use rocketmq_model::common::message::MessageVersion;
use rocketmq_model::message::HostAddr;
use rocketmq_model::message::SysFlag;
use rocketmq_model::utils::crc32_utils::crc32;
use rocketmq_protocol::common::message::message_decoder as MessageDecoder;
use rocketmq_protocol::common::message::message_decoder::PROPERTY_SEPARATOR;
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
        }
    }

    pub fn encode(&mut self, msg_inner: &MessageExtBrokerInner) -> Option<PutMessageResult> {
        self.byte_buf.clear();

        let properties = msg_inner.message_ext_inner.message.properties();
        let Ok(wire) = properties.as_wire() else {
            return Some(PutMessageResult::new_default(PutMessageStatus::MessageIllegal));
        };

        // Older builders may supply only properties_string. A decoder snapshot additionally
        // exposes synthetic metadata in its compatibility map; that field must never be persisted.
        let without_metadata;
        let properties_data = if properties.has_decoded_raw_text() {
            without_metadata = wire.to_wire_string();
            without_metadata.as_bytes()
        } else {
            msg_inner.properties_string().as_bytes()
        };
        let need_append_last_property_separator = self.crc32_reserved_length > 0
            && !properties_data.is_empty()
            && properties_data[properties_data.len() - 1..][0] != PROPERTY_SEPARATOR as u8;

        let properties_length = properties_data.len()
            + if need_append_last_property_separator { 1 } else { 0 }
            + self.crc32_reserved_length as usize;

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

        let topic_data = msg_inner.topic().as_bytes();
        let topic_length = topic_data.len();

        let body_length = msg_inner.body().map_or(0, |body| body.len());
        let mut header = FrameHeader::new(
            msg_inner,
            msg_inner.queue_offset(),
            msg_inner.prepared_transaction_offset(),
        );
        let msg_len = header.overhead + body_length + properties_length;

        // Exceeds the maximum message body
        if body_length > self.max_message_body_size as usize {
            warn!(
                "message body size exceeded, msg total size: {}, msg body size: {}, maxMessageSize: {}",
                msg_len, body_length, self.max_message_body_size
            );
            return Some(PutMessageResult::new(PutMessageStatus::MessageIllegal, None, false));
        }

        // Exceeds the maximum message
        if msg_len > self.max_message_size as usize {
            warn!(
                "message size exceeded, msg total size: {}, msg body size: {}, maxMessageSize: {}",
                msg_len, body_length, self.max_message_size
            );
            return Some(PutMessageResult::new(PutMessageStatus::MessageIllegal, None, false));
        }

        header.write(
            &mut self.byte_buf,
            msg_len as i32,
            msg_inner.body_crc(),
            msg_inner.flag(),
            body_length as i32,
        );
        if let Some(body) = msg_inner.body() {
            if body_length > 0 {
                self.byte_buf.put(body);
            }
        }

        // 16 TOPIC
        if MessageVersion::V2 == msg_inner.version() {
            self.byte_buf.put_u16(topic_length as u16);
        } else {
            self.byte_buf.put_u8(topic_length as u8);
        }
        self.byte_buf.put_slice(topic_data);

        // 17 PROPERTIES
        self.byte_buf.put_u16(properties_length as u16);
        if properties_length > self.crc32_reserved_length as usize {
            self.byte_buf.put(properties_data);
        }
        if need_append_last_property_separator {
            self.byte_buf.put_u8(MessageDecoder::PROPERTY_SEPARATOR as u8);
        }
        // 18 CRC32
        self.byte_buf.advance(self.crc32_reserved_length as usize);
        None
    }

    pub fn encode_batch(
        &mut self,
        message_ext_batch: &MessageExtBatch,
        put_message_context: &mut PutMessageContext,
    ) -> Option<BytesMut> {
        self.byte_buf.clear();

        let messages_byte_buff = message_ext_batch.wrap();
        let mut messages_byte_buff = messages_byte_buff?;
        let total_length = messages_byte_buff.len();
        if total_length > self.max_message_body_size as usize {
            warn!(
                "message body size exceeded, msg body size: {}, maxMessageSize: {}",
                total_length, self.max_message_body_size
            );
            return None;
        }

        let batch_prop_str = message_ext_batch
            .message_ext_broker_inner
            .message_ext_inner
            .message
            .properties()
            .as_wire()
            .ok()?
            .to_wire_string();
        let batch_prop_data = batch_prop_str.as_bytes();
        let batch_prop_data_len = batch_prop_data.len();
        if batch_prop_data_len > i16::MAX as usize {
            warn!(
                "Properties size of messageExtBatch exceeded, properties size: {}, maxSize: {}",
                batch_prop_data_len,
                i16::MAX
            );
            return None;
        }
        let batch_prop_len = batch_prop_data_len as i16;

        // Queue and physical offsets are patched at append time. Batch records cannot be transactional.
        let mut header = FrameHeader::new(&message_ext_batch.message_ext_broker_inner, 0, 0);
        let mut batch_size = 0;
        while messages_byte_buff.has_remaining() {
            batch_size += 1;
            let total_size = messages_byte_buff.get_i32();
            let magic_code = messages_byte_buff.get_i32();
            // Batch clients write 0 into BODYCRC and leave it to the broker, so the stored CRC is
            // computed from the body below instead of copied from the client record.
            messages_byte_buff.advance(4);
            let flag = messages_byte_buff.get_i32();
            let body_len = messages_byte_buff.get_i32();
            let body = messages_byte_buff.copy_to_bytes(body_len as usize);
            let body_crc = crc32(body.as_ref());
            let properties_len = messages_byte_buff.get_i16();
            let properties_body = messages_byte_buff.copy_to_bytes(properties_len as usize);
            let current = total_length - messages_byte_buff.remaining();
            let need_append_last_property_separator = properties_len > 0
                && batch_prop_len > 0
                && properties_body.as_ref()[(properties_len - 1) as usize..][0] != PROPERTY_SEPARATOR as u8;
            let topic_data = message_ext_batch.message_ext_broker_inner.topic().as_bytes();
            let topic_length = topic_data.len() as i32;
            let properties_size = properties_body.len()
                + batch_prop_data_len
                + usize::from(need_append_last_property_separator)
                + self.crc32_reserved_length as usize;
            let total_prop_len = i16::try_from(properties_size).ok()?;
            let msg_len = i32::try_from(header.overhead + body.len() + properties_size).ok()?;
            header.write(&mut self.byte_buf, msg_len, body_crc, flag, body_len);
            if body_len > 0 {
                self.byte_buf.put(body);
            }
            // 16 TOPIC
            if message_ext_batch.message_ext_broker_inner.version() == MessageVersion::V2 {
                self.byte_buf.put_i16(topic_length as i16);
            } else {
                self.byte_buf.put_u8(topic_length as u8);
            }
            self.byte_buf.put(topic_data);

            // 17 PROPERTIES
            self.byte_buf.put_i16(total_prop_len);
            if properties_len > 0 {
                self.byte_buf.put(properties_body);
            }
            if batch_prop_len > 0 {
                if need_append_last_property_separator {
                    self.byte_buf.put_u8(MessageDecoder::PROPERTY_SEPARATOR as u8);
                }
                self.byte_buf.put_slice(batch_prop_data);
            }
            // 18 CRC32
            self.byte_buf.advance(self.crc32_reserved_length as usize);
        }
        put_message_context.set_batch_size(batch_size);
        put_message_context.set_phy_pos(vec![0; batch_size as usize]);

        Some(self.byte_buf.split())
    }

    pub fn get_encoder_buffer(&mut self) -> bytes::Bytes {
        let len = self.byte_buf.len();
        self.byte_buf.copy_to_bytes(len)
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

const MAX_HEADER_LEN: usize = 112;

/// CommitLog header through the body length. Batch records share all but four fields.
struct FrameHeader {
    bytes: [u8; MAX_HEADER_LEN],
    len: usize,
    /// Total frame size excluding body and properties, including the topic and length prefixes.
    overhead: usize,
}

impl FrameHeader {
    fn new(message: &MessageExtBrokerInner, queue_offset: i64, prepared_transaction_offset: i64) -> Self {
        let born = HostAddr::from(message.born_host());
        let store = HostAddr::from(message.store_host());
        let flags = SysFlag::from_bits(message.sys_flag()).with_hosts(born, store);
        let mut bytes = [0; MAX_HEADER_LEN];
        bytes[4..8].copy_from_slice(&message.version().get_magic_code().to_be_bytes());
        bytes[12..16].copy_from_slice(&message.queue_id().to_be_bytes());
        bytes[20..28].copy_from_slice(&queue_offset.to_be_bytes());
        // The sequencer patches the physical offset at 28..36.
        bytes[36..40].copy_from_slice(&flags.bits().to_be_bytes());
        bytes[40..48].copy_from_slice(&message.born_timestamp().to_be_bytes());
        let mut tail = &mut bytes[48..];
        born.encode_into(&mut tail);
        tail.put_i64(message.store_timestamp());
        store.encode_into(&mut tail);
        tail.put_i32(message.reconsume_times());
        tail.put_i64(prepared_transaction_offset);
        let len = MAX_HEADER_LEN - tail.len() + 4;
        let overhead = len + message.version().get_topic_length_size() + message.topic().len() + 2;
        Self { bytes, len, overhead }
    }

    fn write(&mut self, buf: &mut BytesMut, total_size: i32, body_crc: u32, flag: i32, body_len: i32) {
        self.bytes[0..4].copy_from_slice(&total_size.to_be_bytes());
        self.bytes[8..12].copy_from_slice(&body_crc.to_be_bytes());
        self.bytes[16..20].copy_from_slice(&flag.to_be_bytes());
        self.bytes[self.len - 4..self.len].copy_from_slice(&body_len.to_be_bytes());
        buf.put_slice(&self.bytes[..self.len]);
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::sync::Arc;

    use bytes::Bytes;
    use cheetah_string::CheetahString;

    use super::*;

    #[test]
    fn hosts_are_written_as_the_message_codec_encodes_them() {
        use rocketmq_model::common::message::message_ext::MessageExt;

        for address in [
            "10.1.2.3:10911".parse::<SocketAddr>().unwrap(),
            "[2001:db8::1]:65535".parse().unwrap(),
        ] {
            let mut written = BytesMut::new();
            HostAddr::from(address).encode_into(&mut written);
            assert_eq!(SocketAddr::from(HostAddr::from(address)), address);
            assert_eq!(written.freeze(), MessageExt::socket_address_2_byte_buffer(&address));
        }
    }

    fn message_with_body_size(body_size: usize) -> MessageExtBrokerInner {
        let mut message = MessageExtBrokerInner::default();
        message
            .message_ext_inner
            .message
            .set_topic(CheetahString::from_static_str("TopicTest"));
        message
            .message_ext_inner
            .message
            .set_body(Some(Bytes::from(vec![0_u8; body_size])));
        message
    }

    #[test]
    fn single_and_batch_frames_match_protocol_layout_for_all_host_families() {
        use rocketmq_model::common::message::MessageTrait;

        let born_hosts = ["10.1.2.3:32768", "[2001:db8::1]:32768"];
        let store_hosts = ["192.0.2.9:65535", "[2001:db8::9]:65535"];
        let mut encoder = MessageExtEncoder::new(Arc::new(MessageStoreConfig::default()));
        for born in born_hosts.map(|host| host.parse::<SocketAddr>().unwrap()) {
            for store in store_hosts.map(|host| host.parse::<SocketAddr>().unwrap()) {
                let mut inner = message_with_body_size(3);
                let message = &mut inner.message_ext_inner;
                message.born_host = born;
                message.store_host = store;
                message.queue_id = 19;
                message.queue_offset = 11;
                message.prepared_transaction_offset = 99;
                message.message.set_flag(7);
                message.reconsume_times = 3;
                message.born_timestamp = 0x0102_0304_0506_0708;
                message.store_timestamp = 0x1112_1314_1516_1718;
                message.body_crc = crc32(&[0; 3]);
                let host_bits = (if born.is_ipv6() { 0x10 } else { 0 }) | (if store.is_ipv6() { 0x20 } else { 0 });
                // Preserve both a non-host protocol bit and an unknown high bit.
                let flags = 0x4000_0002 | host_bits;
                message.sys_flag = flags;
                let expected_single = MessageDecoder::encode(message, false).unwrap();
                message.sys_flag ^= 0x30;
                assert!(encoder.encode(&inner).is_none());
                let mut encoded = encoder.get_encoder_buffer();
                assert_eq!(encoded, expected_single);
                let decoded = MessageDecoder::decode(&mut encoded, true, false, false, false, true).unwrap();
                assert_eq!(
                    (decoded.born_host, decoded.store_host, decoded.sys_flag),
                    (born, store, flags)
                );

                let message = &mut inner.message_ext_inner;
                message.sys_flag = flags;
                message.queue_offset = 0;
                message.prepared_transaction_offset = 0;
                let expected_batch = MessageDecoder::encode(message, false).unwrap();
                let packed = MessageDecoder::encode_message(&message.message).unwrap();
                message.sys_flag ^= 0x30;
                inner.set_body(packed);
                let batch = MessageExtBatch {
                    message_ext_broker_inner: inner,
                    is_inner_batch: false,
                    encoded_buff: None,
                };
                let frame = encoder.encode_batch(&batch, &mut PutMessageContext::default()).unwrap();
                assert_eq!(frame.freeze(), expected_batch);
            }
        }
    }

    #[test]
    fn message_ext_encoder_new_creates_encoder_with_correct_config() {
        let config = Arc::new(MessageStoreConfig::default());
        let encoder = MessageExtEncoder::new(Arc::clone(&config));

        assert_eq!(encoder.max_message_body_size, config.max_message_size);
    }

    #[test]
    fn encoder_excludes_requested_decoder_metadata_from_legacy_property_snapshots() {
        let mut message = message_with_body_size(1);
        let text = "TAGS\u{1}events\u{2}";
        let properties = message.message_ext_inner.message.properties_mut();
        *properties = rocketmq_model::common::message::message_property::MessageProperties::from_encoded(
            Bytes::from_static(text.as_bytes()),
        );
        properties.set_decoded_raw_text(text.into());
        message.refresh_properties_string();
        let mut encoder = MessageExtEncoder::new(Arc::new(MessageStoreConfig::default()));
        assert!(encoder.encode(&message).is_none());
        let record = encoder.get_encoder_buffer();
        assert!(record.windows(text.len()).any(|window| window == text.as_bytes()));
        assert!(!record
            .windows("propertiesString".len())
            .any(|window| window == b"propertiesString"));
    }

    #[test]
    fn encode_encodes_message_correctly() {
        let config = Arc::new(MessageStoreConfig::default());
        let mut encoder = MessageExtEncoder::new(Arc::clone(&config));
        let msg_inner = MessageExtBrokerInner::default();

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
        use rocketmq_model::common::message::MessageTrait;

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
        let mut inner = MessageExtBrokerInner::default();
        inner.with_version(MessageVersion::V1);
        inner.set_topic(CheetahString::from_static_str("BatchCrcTopic"));
        inner.message_ext_inner.set_queue_id(0);
        inner.set_body(MessageDecoder::encode_messages(&messages).unwrap());
        inner.message_ext_inner.set_store_timestamp(1234);
        let batch = MessageExtBatch {
            message_ext_broker_inner: inner,
            is_inner_batch: false,
            encoded_buff: None,
        };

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
