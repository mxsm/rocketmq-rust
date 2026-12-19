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

//! Group-free queue inspection. Even a non-committing PULL_MESSAGE can
//! update a Broker's pull-offset table, so use only index and view reads.

#[cfg(test)]
#[path = "tail/tests.rs"]
mod tests;

use std::net::SocketAddr;

use bytes::Bytes;
use cheetah_string::CheetahString;
use rocketmq_model::common::sys_flag::message_sys_flag::MessageSysFlag;
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_model::message::MessageQueue;
use rocketmq_protocol::message::frame::{FrameView, ReadPolicy};
use rocketmq_protocol::protocol::body::consume_queue_data::ConsumeQueueData;
use rocketmq_protocol::protocol::body::query_consume_queue_response_body::QueryConsumeQueueResponseBody;
use rocketmq_protocol::protocol::header::view_message_request_header::ViewMessageRequestHeader;

use super::{DefaultMQAdminExt, MAX_BYTES, PAGE};
use crate::{ClientError, ClientResult};

/// One logical queue position with no properties, identifiers or host addresses.
/// The body is sensitive and intentionally excluded from debug formatting.
pub struct MessageTailRead {
    pub offset: i64,
    /// Broker store time in Unix milliseconds.
    pub stored_at: i64,
    /// Size of the stored frame in bytes.
    pub size: i32,
    pub compressed: bool,
    /// CRC-checked stored bytes only when requested. No decompression is attempted.
    pub body: Option<Vec<u8>>,
}

fn validate(queue: &MessageQueue, offset: i64, count: u32) -> ClientResult<()> {
    if !TopicValidator::validate_topic(queue.topic_str()).valid()
        || queue.broker_name().trim().is_empty()
        || queue.queue_id() < 0
        || offset < 0
        || !(1..=PAGE as u32).contains(&count)
        || offset.checked_add(i64::from(count)).is_none()
    {
        return Err(ClientError::illegal_argument("invalid queue or tail bounds"));
    }
    Ok(())
}

impl DefaultMQAdminExt {
    /// Inspect a known retained range on one verified master. Read its queue
    /// index once (321), then fetch each stored record on that master (33).
    /// No consumer group, pull or offset update is involved.
    ///
    /// The range must contain 1..=32 messages totaling at most 16 MiB.
    /// Requesting bodies retains stored bytes without expanding compressed
    /// frames or returning properties.
    ///
    /// # Errors
    /// Rejects invalid positions, VIP routing, unpinned addresses, RPC errors,
    /// incomplete or oversized index pages, and records inconsistent with
    /// either the requested queue or the physical index entry.
    pub async fn inspect_tail_at(
        &self,
        endpoint: &str,
        queue: &MessageQueue,
        offset: i64,
        count: u32,
        include_body: bool,
    ) -> ClientResult<Vec<MessageTailRead>> {
        self.check_sample_target(endpoint, queue.topic_str())?;
        validate(queue, offset, count)?;
        let master = endpoint
            .parse::<SocketAddr>()
            .map_err(|_| ClientError::illegal_argument("a pinned master IP is required"))?;
        let addr = CheetahString::from(endpoint);
        let client = self.inner().mq_client_api()?;
        let timeout = self.inner().remoting_timeout_millis()?;
        let page = client
            .query_consume_queue(
                &addr,
                queue.topic().clone(),
                queue.queue_id(),
                offset,
                count as i32,
                CheetahString::default(),
                timeout,
            )
            .await?;
        let entries = index(page, offset, count)?;
        let mut rows = Vec::with_capacity(entries.len());
        for (entry, logical) in entries.into_iter().zip(offset..) {
            let bytes = client
                .view_message_bytes(
                    &addr,
                    ViewMessageRequestHeader {
                        topic: Some(queue.topic().clone()),
                        offset: entry.physic_offset,
                    },
                    timeout,
                )
                .await?;
            rows.push(project(&bytes, master, queue, logical, &entry, include_body)?);
        }
        Ok(rows)
    }
}

fn invalid() -> ClientError {
    ClientError::response_process_failed("inspect_tail", "invalid queue index or stored record")
}

// Preflight the complete page. Do not silently truncate a short index read,
// follow an offset outside the queue or issue more calls than reserved.
fn index(page: QueryConsumeQueueResponseBody, offset: i64, count: u32) -> ClientResult<Vec<ConsumeQueueData>> {
    let end = offset.checked_add(i64::from(count)).ok_or_else(invalid)?;
    let entries = page.queue_data.ok_or_else(invalid)?;
    if page.min_queue_index < 0
        || offset < page.min_queue_index
        || end > page.max_queue_index
        || entries.len() != count as usize
        || entries.is_empty()
        || entries.len() > PAGE
    {
        return Err(invalid());
    }
    let mut remaining = MAX_BYTES;
    let mut physical_end = 0;
    for entry in &entries {
        if entry.physic_offset < physical_end || entry.physic_size <= 0 {
            return Err(invalid());
        }
        physical_end = entry
            .physic_offset
            .checked_add(i64::from(entry.physic_size))
            .ok_or_else(invalid)?;
        remaining = remaining.checked_sub(entry.physic_size as usize).ok_or_else(invalid)?;
    }
    Ok(entries)
}

fn project(
    bytes: &Bytes,
    master: SocketAddr,
    queue: &MessageQueue,
    logical: i64,
    entry: &ConsumeQueueData,
    include_body: bool,
) -> ClientResult<MessageTailRead> {
    if bytes.len() != entry.physic_size as usize {
        return Err(invalid());
    }
    let view = FrameView::parse(bytes).map_err(ClientError::decode_stored_message)?;
    let meta = view.meta();
    // A physical lookup is by commit log position. Verify queue ownership
    // and reject nested batches before materializing any optional body.
    if view.topic() != queue.topic_str()
        || meta.queue_id != queue.queue_id()
        || meta.queue_offset != logical
        || meta.commit_log_offset != entry.physic_offset
        || meta.store_size != entry.physic_size
        || SocketAddr::from(meta.store_host) != master
        || meta.store_timestamp <= 0
        || meta.sys_flag.bits() & (MessageSysFlag::INNER_BATCH_FLAG | MessageSysFlag::NEED_UNWRAP_FLAG) != 0
    {
        return Err(invalid());
    }
    let mut row = MessageTailRead {
        offset: logical,
        stored_at: meta.store_timestamp,
        size: meta.store_size,
        compressed: meta.sys_flag.compression().map_err(|_| invalid())?.is_some(),
        body: None,
    };
    if include_body {
        let message = view
            .materialize(ReadPolicy {
                read_body: true,
                decompress_body: false,
                check_crc: true,
            })
            .map_err(ClientError::decode_stored_message)?;
        row.body = Some(message.body().ok_or_else(invalid)?.to_vec());
    }
    Ok(row)
}
