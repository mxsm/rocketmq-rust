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

//! Single-target reads for inspection. Do not derive the destination from a
//! caller's untrusted message identifier. Only tail can opt into stored bodies.

#[path = "message_inspection/tail.rs"]
mod tail;
pub use tail::MessageTailRead;

use super::{
    carries_key, metadata, DefaultMQAdminExt, MessageIndexQuery, MessageMetadataRead, MessageTraceRecordsRead,
};
use crate::implementation::mq_client_api_impl::MQClientAPIImpl;
use crate::{ClientError, ClientResult};
use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::hasher::string_hasher::JavaStringHasher;
use rocketmq_model::common::message::MessageConst;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::message::StoredMessage;
use rocketmq_protocol::common::message::message_decoder::decode_message_id;
use rocketmq_protocol::message::frame::{FrameView, ReadPolicy};
use rocketmq_protocol::protocol::body::query_consume_queue_response_body::QueryConsumeQueueResponseBody;
use rocketmq_protocol::protocol::header::query_message_request_header::QueryMessageRequestHeader;
use rocketmq_protocol::protocol::header::view_message_request_header::ViewMessageRequestHeader;

const PAGE: usize = 32;
const MAX_BYTES: usize = 16 * 1024 * 1024;
const MAX_TRACE_BYTES: usize = 1024 * 1024;

#[derive(Clone, Copy)]
enum Index {
    Key,
    Unique,
}

// The store caps raw index entries before coalescing equal physical
// offsets. Count matching normalized hashes before any exact filtering.
// A hash collision can consume a slot but never identify a message.
struct IndexBudget {
    target: i32,
    remaining: usize,
}

impl IndexBudget {
    fn new(query: &MessageIndexQuery, index: Index) -> Self {
        let kind = match index {
            Index::Key => None,
            Index::Unique => Some(MessageConst::INDEX_UNIQUE_TYPE),
        };
        Self {
            target: index_hash(topic_prefix(&query.topic), kind, &query.key),
            remaining: query.max_messages as usize,
        }
    }

    fn charge(&mut self, message: &StoredMessage) {
        if self.remaining == 0 {
            return;
        }
        let prefix = topic_prefix(message.topic());
        let props = message.properties();
        let keys = props
            .get(MessageConst::PROPERTY_KEYS)
            .unwrap_or_default()
            .split(MessageConst::KEY_SEPARATOR)
            .filter(|key| !key.is_empty())
            .map(|key| (None, key));
        let unique = props
            .get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
            .map(|id| (Some(MessageConst::INDEX_UNIQUE_TYPE), id));
        let tag = props
            .get(MessageConst::PROPERTY_TAGS)
            .filter(|tag| !tag.is_empty())
            .map(|tag| (Some(MessageConst::INDEX_TAG_TYPE), tag));
        let hits = keys
            .chain(unique)
            .chain(tag)
            .filter(|(kind, value)| index_hash(prefix, *kind, value) == self.target)
            .take(self.remaining)
            .count();
        // Every returned frame consumed at least one index entry.
        self.remaining -= hits.max(1);
    }
}

// Continue the Java UTF-16 hash from a cached "topic#" prefix. Building
// a fresh string for each token would repeatedly copy and hash the topic.
fn append_hash(seed: i32, value: &str) -> i32 {
    value
        .encode_utf16()
        .fold(seed, |h, c| h.wrapping_mul(31).wrapping_add(i32::from(c)))
}

fn topic_prefix(topic: &str) -> i32 {
    append_hash(JavaStringHasher::hash_str(topic), "#")
}

fn index_hash(prefix: i32, kind: Option<&str>, value: &str) -> i32 {
    let seed = match kind {
        Some(index) => append_hash(append_hash(prefix, index), "#"),
        None => prefix,
    };
    // IndexFile maps i32::MIN to zero and folds both signs together.
    append_hash(seed, value).checked_abs().unwrap_or_default()
}

impl DefaultMQAdminExt {
    /// Resolve one logical offset with a group-free ConsumeQueue read (321),
    /// then inspect that physical record (33) on the same verified master.
    /// No consumer is registered and no offset is committed.
    ///
    /// # Errors
    /// Returns an error for invalid positions, failed reads or mismatched records.
    pub async fn inspect_queue_position_at(
        &self,
        endpoint: &str,
        topic: &str,
        queue_id: i32,
        offset: i64,
    ) -> ClientResult<Option<MessageMetadataRead>> {
        self.check_sample_target(endpoint, topic)?;
        if queue_id < 0 || offset < 0 {
            return Err(ClientError::illegal_argument("negative queue position"));
        }
        let source = endpoint
            .parse::<std::net::SocketAddr>()
            .map_err(|_| ClientError::illegal_argument("a pinned master IP is required"))?;
        let page = self
            .inner()
            .mq_client_api()?
            .query_consume_queue(
                &endpoint.into(),
                topic.into(),
                queue_id,
                offset,
                1,
                CheetahString::default(),
                self.inner().remoting_timeout_millis()?,
            )
            .await?;
        let Some(physical) = physical_offset(&page, offset)? else {
            return Ok(None);
        };
        let record = self.inspect_physical_at(endpoint, topic, physical).await?;
        if record.topic != topic
            || record.queue_id != queue_id
            || record.queue_offset != offset
            || !decode_message_id(&record.message_id).is_ok_and(|id| id.address == source && id.offset == physical)
        {
            return Err(invalid());
        }
        Ok(Some(record))
    }

    /// Read one stored record (33) through an already verified endpoint.
    /// The result retains its actual topic and both identifiers. The caller
    /// must compare them to the request and redact them before presentation.
    ///
    /// # Errors
    /// Returns an error on invalid targets, failed RPCs or invalid frames.
    pub async fn inspect_physical_at(
        &self,
        endpoint: &str,
        topic: &str,
        offset: i64,
    ) -> ClientResult<MessageMetadataRead> {
        self.check_sample_target(endpoint, topic)?;
        self.inspect_record(endpoint, Some(topic.into()), offset).await
    }

    /// Read a physical ID only at the already verified master encoded in it.
    ///
    /// # Errors
    /// Rejects rewritten targets, invalid IDs, failed RPCs and mismatched frames.
    pub async fn inspect_physical_id_at(&self, endpoint: &str, message_id: &str) -> ClientResult<MessageMetadataRead> {
        let id = decode_message_id(message_id).map_err(|_| ClientError::illegal_argument("invalid physical ID"))?;
        if self.client_config().is_vip_channel_enabled() || endpoint.parse().ok() != Some(id.address) {
            return Err(ClientError::illegal_argument("an exact master is required"));
        }
        let record = self.inspect_record(endpoint, None, id.offset).await?;
        if !record.message_id.eq_ignore_ascii_case(message_id) {
            return Err(invalid());
        }
        Ok(record)
    }

    async fn inspect_record(
        &self,
        endpoint: &str,
        topic: Option<CheetahString>,
        offset: i64,
    ) -> ClientResult<MessageMetadataRead> {
        if offset < 0 {
            return Err(ClientError::illegal_argument("negative physical offset"));
        }
        let body = self
            .inner()
            .mq_client_api()?
            .view_message_bytes(
                &endpoint.into(),
                ViewMessageRequestHeader { topic, offset },
                self.inner().remoting_timeout_millis()?,
            )
            .await?;
        if body.len() > MAX_BYTES {
            return Err(invalid());
        }
        let message = FrameView::parse(&body)
            .and_then(|view| {
                view.materialize(ReadPolicy {
                    read_body: false,
                    decompress_body: false,
                    check_crc: false,
                })
            })
            .map_err(ClientError::decode_stored_message)?;
        Ok(metadata(&message))
    }

    /// Read exact KEYS tokens on one target. None denotes 22, while the
    /// second tuple member signals that the raw response reached a limit.
    ///
    /// # Errors
    /// Returns an error on invalid targets, failed RPCs or invalid frames.
    pub async fn inspect_business_key_at(
        &self,
        endpoint: &str,
        query: &MessageIndexQuery,
    ) -> ClientResult<Option<(Vec<MessageMetadataRead>, bool)>> {
        self.inspect_index_at(endpoint, query, Index::Key).await
    }

    /// Read exact UNIQ_KEY values with the U index and unique-query flag.
    /// Returns the same absence and truncation signals as the K index.
    ///
    /// # Errors
    /// Returns an error on invalid targets, failed RPCs or invalid frames.
    pub async fn inspect_producer_id_at(
        &self,
        endpoint: &str,
        query: &MessageIndexQuery,
    ) -> ClientResult<Option<(Vec<MessageMetadataRead>, bool)>> {
        self.inspect_index_at(endpoint, query, Index::Unique).await
    }

    async fn inspect_index_at(
        &self,
        endpoint: &str,
        query: &MessageIndexQuery,
        index: Index,
    ) -> ClientResult<Option<(Vec<MessageMetadataRead>, bool)>> {
        let Some(body) = self.inspect_page(endpoint, query, index).await? else {
            return Ok(None);
        };
        let (batch, limited) = bounded_frames(&body, query.max_messages as usize, MAX_BYTES)?;
        let messages = crate::implementation::decode_stored_batch(&batch, false, false)?;
        let mut budget = IndexBudget::new(query, index);
        let matches = messages
            .iter()
            .filter(|m| {
                budget.charge(m);
                let exact = match index {
                    Index::Key => carries_key(
                        m.properties().get(MessageConst::PROPERTY_KEYS).unwrap_or_default(),
                        &query.key,
                    ),
                    Index::Unique => {
                        m.properties().get(MessageConst::PROPERTY_UNIQ_CLIENT_MESSAGE_ID_KEYIDX)
                            == Some(query.key.as_str())
                    }
                };
                exact
                    && m.topic().as_str() == query.topic.as_str()
                    && (query.begin_timestamp..=query.end_timestamp).contains(&m.store_timestamp())
            })
            .map(metadata)
            .collect();
        Ok(Some((matches, limited || budget.remaining == 0)))
    }

    /// Read a bounded page of uncompressed trace records on a verified
    /// target. Only the trace envelope is decoded. The caller must still
    /// check each record's identifier, group and time.
    ///
    /// # Errors
    /// Returns an error on invalid targets, failed RPCs or invalid frames.
    pub async fn inspect_trace_at(
        &self,
        endpoint: &str,
        query: &MessageIndexQuery,
        remaining: usize,
    ) -> ClientResult<MessageTraceRecordsRead> {
        let mut page = MessageTraceRecordsRead {
            records: Vec::new(),
            limit_reached: false,
        };
        if remaining == 0 {
            page.limit_reached = true;
            return Ok(page);
        }
        let Some(body) = self.inspect_page(endpoint, query, Index::Key).await? else {
            return Ok(page);
        };
        let (batch, limited) = bounded_frames(&body, query.max_messages as usize, MAX_TRACE_BYTES)?;
        page.limit_reached = limited;
        let mut budget = IndexBudget::new(query, Index::Key);
        for message in crate::implementation::decode_stored_batch(&batch, true, false)? {
            budget.charge(&message);
            page.limit_reached |= budget.remaining == 0;
            if !carries_key(
                message
                    .properties()
                    .get(MessageConst::PROPERTY_KEYS)
                    .unwrap_or_default(),
                &query.key,
            ) || message.topic().as_str() != query.topic.as_str()
                || !(query.begin_timestamp..=query.end_timestamp).contains(&message.store_timestamp())
            {
                continue;
            }
            if message.meta.sys_flag.bits() & MessageSysFlag::COMPRESSED_FLAG != 0 {
                page.limit_reached = true;
                continue;
            }
            let text = std::str::from_utf8(message.body().ok_or_else(invalid)?).map_err(|_| invalid())?;
            for entry in text.split('\u{2}').filter(|s| !s.is_empty()) {
                if entry.len() > 4096 || entry.split('\u{1}').count() > 32 {
                    page.limit_reached = true;
                    return Ok(page);
                }
                let record = rocketmq_protocol::trace::decode_records(entry)
                    .pop()
                    .ok_or_else(invalid)?;
                page.records.push(record);
                if page.records.len() == remaining.min(128) {
                    page.limit_reached = true;
                    return Ok(page);
                }
            }
        }
        Ok(page)
    }

    async fn inspect_page(
        &self,
        endpoint: &str,
        query: &MessageIndexQuery,
        index: Index,
    ) -> ClientResult<Option<Bytes>> {
        self.check_sample_target(endpoint, &query.topic)?;
        if query.key.is_empty()
            || query.begin_timestamp < 0
            || query.end_timestamp < query.begin_timestamp
            || !(1..=PAGE as i32).contains(&query.max_messages)
        {
            return Err(ClientError::illegal_argument("invalid message inspection bounds"));
        }
        let index_type = match index {
            Index::Key => MessageConst::INDEX_KEY_TYPE,
            Index::Unique => MessageConst::INDEX_UNIQUE_TYPE,
        };
        let header = QueryMessageRequestHeader {
            topic: query.topic.clone(),
            key: query.key.clone(),
            max_num: query.max_messages,
            // The local index stores second-resolution relative times.
            // Filter the original bounds on the decoded store timestamp.
            begin_timestamp: (query.begin_timestamp - 999).max(0),
            end_timestamp: query.end_timestamp,
            index_type: Some(CheetahString::from_static_str(index_type)),
            last_key: None,
            topic_request_header: None,
        };
        let reply = MQClientAPIImpl::query_message(
            &self.inner().mq_client_api()?,
            &endpoint.into(),
            header,
            matches!(index, Index::Unique),
            self.inner().remoting_timeout_millis()?,
        )
        .await?;
        match reply {
            Some((_, Some(body))) if !body.is_empty() => Ok(Some(body)),
            Some(_) => Err(invalid()),
            None => Ok(None),
        }
    }
}

fn physical_offset(page: &QueryConsumeQueueResponseBody, offset: i64) -> ClientResult<Option<i64>> {
    if page.min_queue_index < 0 || page.max_queue_index < page.min_queue_index {
        return Err(invalid());
    }
    let in_range = (page.min_queue_index..page.max_queue_index).contains(&offset);
    match page.queue_data.as_deref() {
        None | Some([]) if !in_range => Ok(None),
        Some([unit]) if in_range && unit.physic_offset >= 0 && unit.physic_size > 0 => Ok(Some(unit.physic_offset)),
        _ => Err(invalid()),
    }
}

fn invalid() -> ClientError {
    ClientError::response_process_failed("inspect_message", "invalid message response")
}

// Bound the size chain before the batch decoder reserves an array. U can
// ignore maxNum, so never trust the Broker to enforce the requested count.
fn bounded_frames(body: &Bytes, limit: usize, max_bytes: usize) -> ClientResult<(Bytes, bool)> {
    if body.len() > max_bytes {
        return Ok((Bytes::new(), true));
    }
    let mut end = 0;
    for _ in 0..limit {
        if end == body.len() {
            return Ok((body.clone(), false));
        }
        let size = u32::from_be_bytes(
            body.get(end..end + 4)
                .ok_or_else(invalid)?
                .try_into()
                .map_err(|_| invalid())?,
        ) as usize;
        if size < 4 || size > body.len() - end {
            return Err(invalid());
        }
        end += size;
    }
    Ok((body.slice(..end), true))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_one_valid_index_entry_can_authorize_a_physical_read() {
        use rocketmq_protocol::protocol::body::consume_queue_data::ConsumeQueueData;

        let mut page = QueryConsumeQueueResponseBody {
            min_queue_index: 4,
            max_queue_index: 8,
            ..Default::default()
        };
        assert_eq!(physical_offset(&page, 3).unwrap(), None);
        assert_eq!(physical_offset(&page, 8).unwrap(), None);
        assert!(physical_offset(&page, 4).is_err());
        let unit = ConsumeQueueData {
            physic_offset: 101,
            physic_size: 128,
            ..Default::default()
        };
        page.queue_data = Some(vec![unit.clone()]);
        assert_eq!(physical_offset(&page, 4).unwrap(), Some(101));
        assert!(physical_offset(&page, 8).is_err());
        page.queue_data = Some(vec![unit.clone(), unit.clone()]);
        assert!(physical_offset(&page, 4).is_err());
        page.queue_data = Some(vec![ConsumeQueueData {
            physic_offset: -1,
            ..unit
        }]);
        assert!(physical_offset(&page, 4).is_err());
    }

    #[test]
    fn slots_use_the_full_java_utf16_hash_and_store_normalization() {
        let topic = "订单🚀";
        let prefix = topic_prefix(topic);
        for (kind, wire) in [
            (None, "订单🚀#键🛒"),
            (Some("U"), "订单🚀#U#键🛒"),
            (Some("T"), "订单🚀#T#键🛒"),
        ] {
            assert_eq!(index_hash(prefix, kind, "键🛒"), JavaStringHasher::hash_str(wire).abs());
        }

        let prefix = topic_prefix("Orders");
        for (key, raw, normalized) in [
            ("EGIETUA", 100, 100),
            ("EGIETNR", -100, 100),
            ("EGIETQY", 0, 0),
            ("BYHZUEW", i32::MIN, 0),
        ] {
            assert_eq!(JavaStringHasher::hash_str(&format!("Orders#{key}")), raw);
            assert_eq!(index_hash(prefix, None, key), normalized);
        }
    }

    #[test]
    fn filtered_frames_charge_their_own_topic_and_all_three_index_kinds() {
        let mut budget = IndexBudget {
            target: index_hash(topic_prefix("Aa"), None, "U#id"),
            remaining: 6,
        };
        let mut message = StoredMessage {
            topic: "BB".into(),
            ..Default::default()
        };
        message.properties.set("KEYS", "U#id  U#id ").unwrap();
        message.properties.set("UNIQ_KEY", "id").unwrap();
        message.properties.set("TAGS", "id").unwrap();
        budget.charge(&message);
        assert_eq!(budget.remaining, 3);
        message.topic = "Different".into();
        budget.charge(&message);
        assert_eq!(budget.remaining, 2);
        message.topic = "Aa".into();
        budget.charge(&message);
        budget.charge(&message);
        assert_eq!(budget.remaining, 0);
    }

    #[test]
    fn raw_limits_apply_before_decoding_a_server_rewritten_page() {
        let one = Bytes::from_static(&[0, 0, 0, 4]);
        let two = Bytes::from_static(&[0, 0, 0, 4, 0, 0, 0, 4]);
        assert_eq!(bounded_frames(&two, 1, 8).unwrap(), (one.clone(), true));
        assert_eq!(bounded_frames(&two, 2, 8).unwrap(), (two.clone(), true));
        assert_eq!(bounded_frames(&one, 2, 8).unwrap(), (one, false));
        assert_eq!(bounded_frames(&two, 2, 7).unwrap(), (Bytes::new(), true));
        for invalid in [vec![0, 0], vec![0, 0, 0, 0], vec![0, 0, 0, 8]] {
            assert!(bounded_frames(&invalid.into(), 32, 16).is_err());
        }
    }
}
