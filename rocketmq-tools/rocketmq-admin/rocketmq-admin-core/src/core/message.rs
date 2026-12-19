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

//! Message query, paging, trace, and direct-consume contracts.

use std::collections::BTreeMap;

use serde::Deserialize;
use serde::Serialize;

use crate::core::error::required;
use crate::core::queue::QueueRef;
use crate::core::AdminFuture;
use crate::core::AdminResult;

mod tail;
pub use tail::{MessageTailQueryAdmin, TailMessage, TailRequest};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageRecord {
    pub topic: String,
    /// Offset message identifier used by direct broker lookup.
    pub message_id: String,
    /// Client-assigned unique identifier, when present.
    pub unique_message_id: Option<String>,
    pub keys: Option<String>,
    pub tags: Option<String>,
    pub born_timestamp: i64,
    pub store_timestamp: i64,
    pub born_host: String,
    pub store_host: String,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub store_size: i32,
    pub reconsume_times: i32,
    pub body_crc: u32,
    pub sys_flag: i32,
    pub flag: i32,
    pub prepared_transaction_offset: i64,
    pub body: Vec<u8>,
    pub properties: BTreeMap<String, String>,
}

/// Body-free message metadata safe for diagnostic evidence collection.
///
/// Identifiers still require caller-owned pseudonymization before external
/// exposure. The contract intentionally excludes network addresses, arbitrary
/// properties, body bytes, and body digests.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageMetadata {
    pub topic: String,
    pub message_id: String,
    pub unique_message_id: Option<String>,
    pub born_timestamp: i64,
    pub store_timestamp: i64,
    pub queue_id: i32,
    pub queue_offset: i64,
    pub store_size: i32,
    pub reconsume_times: i32,
    pub sys_flag: i32,
    pub flag: i32,
    pub prepared_transaction_offset: i64,
}

/// Cluster-isolated lookup of one offset message identifier.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageMetadataRequest {
    pub cluster: String,
    pub message_id: String,
}

impl MessageMetadataRequest {
    pub fn try_new(cluster: impl Into<String>, message_id: impl Into<String>) -> AdminResult<Self> {
        Ok(Self {
            cluster: required("cluster", cluster)?,
            message_id: required("message_id", message_id)?,
        })
    }
}

/// Narrow body-free message metadata capability for read-only integrations.
pub trait MessageMetadataQueryAdmin: Send {
    fn query_message_metadata<'a>(
        &'a mut self,
        request: &'a MessageMetadataRequest,
    ) -> AdminFuture<'a, MessageMetadata>;

    /// Read a physical identifier on an exact master without materializing the body.
    fn query_message_metadata_pinned<'a>(
        &'a mut self,
        _request: &'a MessageMetadataRequest,
        _masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, MessageMetadata> {
        Box::pin(async {
            Err(crate::core::AdminError::operation_failed(
                "query_message_metadata_pinned",
                "Pinned lookup is unavailable for this adapter",
            ))
        })
    }

    /// Look up a logical queue position on a pinned master without reading
    /// the message body or advancing a consumer offset.
    fn query_queue_message_metadata<'a>(
        &'a mut self,
        _queue: &'a QueueRef,
        _offset: i64,
        _masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, Option<MessageMetadata>> {
        Box::pin(async {
            Err(crate::core::AdminError::operation_failed(
                "query_queue_message_metadata",
                "Position lookup is unavailable for this adapter",
            ))
        })
    }
}

/// Concurrent, read-only lookup of a physical or producer-assigned Message ID in an explicit Topic.
pub trait MessageLookupReadAdmin: Send + Sync {
    /// Resolves producer IDs through Topic discovery and reads physical offsets only at advertised Brokers.
    ///
    /// # Errors
    /// Returns an error when lookup fails or the returned Topic and physical ID cannot be verified.
    fn lookup_message<'a>(&'a self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageRecord>;
}

/// Direct consumption whose physical Message ID is verified against the selected Topic route.
pub trait MessageScopedMutationAdmin: Send {
    /// Consumes a message verified through the selected Topic route without repeating an embedded-address lookup.
    ///
    /// # Errors
    /// Returns an error when route evidence, message identity, Consumer selection or execution fails.
    fn consume_scoped_message<'a>(
        &'a mut self,
        request: &'a DirectConsumeRequest,
    ) -> AdminFuture<'a, DirectConsumeResult>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessagesByKeyRequest {
    pub topic: String,
    pub key: String,
    pub max_messages: i32,
    pub begin: i64,
    pub end: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct QueryMessagesResult {
    pub messages: Vec<MessageRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageLookupRequest {
    pub topic: String,
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageTrackRecord {
    pub consumer_group: String,
    pub track_type: String,
    pub exception_desc: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageDetailRecord {
    pub message: MessageRecord,
    pub tracks: Vec<MessageTrackRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageQueueRange {
    pub broker_addr: String,
    pub queue: QueueRef,
    pub start: i64,
    pub end: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageQueuePlan {
    pub topic_exists: bool,
    pub queues: Vec<MessageQueueRange>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MessageQueuePlanRequest {
    pub topic: String,
    pub begin: i64,
    pub end: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum MessagePullStatus {
    Found,
    NoMatchedMsg,
    NoNewMsg,
    OffsetIllegal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullMessagesRequest {
    pub broker_addr: String,
    pub queue: QueueRef,
    pub offset: i64,
    pub max_messages: i32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PullMessagesResult {
    pub status: MessagePullStatus,
    pub next_begin_offset: i64,
    pub messages: Vec<MessageRecord>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectConsumeRequest {
    pub topic: String,
    pub consumer_group: String,
    pub message_id: String,
    pub client_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectConsumeResult {
    pub success: bool,
    pub consume_result: Option<String>,
    pub remark: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlqMessageLookupRequest {
    pub consumer_group: String,
    pub message_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DlqResendResult {
    pub topic: String,
    pub message_id: String,
    pub consume: DirectConsumeResult,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceQueryRequest {
    pub message_id: String,
    pub trace_topic: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceSeed {
    pub trace_type: String,
    pub group_name: String,
    pub client_host: String,
    pub store_host: String,
    pub timestamp: i64,
    pub cost_time: i32,
    pub status: String,
    pub topic: Option<String>,
    pub tags: Option<String>,
    pub keys: Option<String>,
    pub retry_times: i32,
    pub from_transaction_check: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TraceData {
    pub message_id: String,
    pub trace_topic: String,
    pub seeds: Vec<TraceSeed>,
}

pub trait MessageAdmin: Send {
    fn query_messages_by_key<'a>(
        &'a mut self,
        request: &'a QueryMessagesByKeyRequest,
    ) -> AdminFuture<'a, QueryMessagesResult>;

    fn find_message<'a>(&'a mut self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageRecord>;

    fn message_detail<'a>(&'a mut self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageDetailRecord>;

    fn message_queue_plan<'a>(&'a mut self, request: &'a MessageQueuePlanRequest) -> AdminFuture<'a, MessageQueuePlan>;

    fn pull_messages<'a>(&'a mut self, request: &'a PullMessagesRequest) -> AdminFuture<'a, PullMessagesResult>;

    fn consume_message_directly<'a>(
        &'a mut self,
        request: &'a DirectConsumeRequest,
    ) -> AdminFuture<'a, DirectConsumeResult>;

    fn find_dlq_message<'a>(&'a mut self, request: &'a DlqMessageLookupRequest) -> AdminFuture<'a, MessageRecord>;

    fn resend_dlq_message<'a>(&'a mut self, request: &'a DlqMessageLookupRequest) -> AdminFuture<'a, DlqResendResult>;

    fn query_trace_data<'a>(&'a mut self, request: &'a TraceQueryRequest) -> AdminFuture<'a, TraceData>;
}

/// Message operations that cannot modify broker or consumer state.
pub trait MessageQueryAdmin: Send {
    fn query_messages_by_key<'a>(
        &'a mut self,
        request: &'a QueryMessagesByKeyRequest,
    ) -> AdminFuture<'a, QueryMessagesResult>;
    fn find_message<'a>(&'a mut self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageRecord>;
    fn message_detail<'a>(&'a mut self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageDetailRecord>;
    fn message_queue_plan<'a>(&'a mut self, request: &'a MessageQueuePlanRequest) -> AdminFuture<'a, MessageQueuePlan>;
    fn pull_messages<'a>(&'a mut self, request: &'a PullMessagesRequest) -> AdminFuture<'a, PullMessagesResult>;
    fn find_dlq_message<'a>(&'a mut self, request: &'a DlqMessageLookupRequest) -> AdminFuture<'a, MessageRecord>;
    fn query_trace_data<'a>(&'a mut self, request: &'a TraceQueryRequest) -> AdminFuture<'a, TraceData>;
}

/// Message operations that trigger delivery or consumption side effects.
pub trait MessageMutationAdmin: Send {
    fn consume_message_directly<'a>(
        &'a mut self,
        request: &'a DirectConsumeRequest,
    ) -> AdminFuture<'a, DirectConsumeResult>;
    fn resend_dlq_message<'a>(&'a mut self, request: &'a DlqMessageLookupRequest) -> AdminFuture<'a, DlqResendResult>;
}

impl<T: MessageAdmin + ?Sized> MessageQueryAdmin for T {
    fn query_messages_by_key<'a>(
        &'a mut self,
        request: &'a QueryMessagesByKeyRequest,
    ) -> AdminFuture<'a, QueryMessagesResult> {
        MessageAdmin::query_messages_by_key(self, request)
    }
    fn find_message<'a>(&'a mut self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageRecord> {
        MessageAdmin::find_message(self, request)
    }
    fn message_detail<'a>(&'a mut self, request: &'a MessageLookupRequest) -> AdminFuture<'a, MessageDetailRecord> {
        MessageAdmin::message_detail(self, request)
    }
    fn message_queue_plan<'a>(&'a mut self, request: &'a MessageQueuePlanRequest) -> AdminFuture<'a, MessageQueuePlan> {
        MessageAdmin::message_queue_plan(self, request)
    }
    fn pull_messages<'a>(&'a mut self, request: &'a PullMessagesRequest) -> AdminFuture<'a, PullMessagesResult> {
        MessageAdmin::pull_messages(self, request)
    }
    fn find_dlq_message<'a>(&'a mut self, request: &'a DlqMessageLookupRequest) -> AdminFuture<'a, MessageRecord> {
        MessageAdmin::find_dlq_message(self, request)
    }
    fn query_trace_data<'a>(&'a mut self, request: &'a TraceQueryRequest) -> AdminFuture<'a, TraceData> {
        MessageAdmin::query_trace_data(self, request)
    }
}

impl<T: MessageAdmin + ?Sized> MessageMutationAdmin for T {
    fn consume_message_directly<'a>(
        &'a mut self,
        request: &'a DirectConsumeRequest,
    ) -> AdminFuture<'a, DirectConsumeResult> {
        MessageAdmin::consume_message_directly(self, request)
    }
    fn resend_dlq_message<'a>(&'a mut self, request: &'a DlqMessageLookupRequest) -> AdminFuture<'a, DlqResendResult> {
        MessageAdmin::resend_dlq_message(self, request)
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[test]
    fn metadata_request_requires_exact_cluster_and_message_id() {
        let request = MessageMetadataRequest::try_new(" cluster-a ", " message-id ").unwrap();
        assert_eq!(request.cluster, "cluster-a");
        assert_eq!(request.message_id, "message-id");
        assert!(MessageMetadataRequest::try_new("", "message-id").is_err());
        assert!(MessageMetadataRequest::try_new("cluster-a", " ").is_err());
    }
}
