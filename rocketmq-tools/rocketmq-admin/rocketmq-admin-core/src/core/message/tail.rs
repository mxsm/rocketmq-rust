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

//! A single, bounded message read without consumer registration or offset changes.

use std::collections::BTreeMap;

use rocketmq_model::common::topic::TopicValidator;

use crate::core::broker::logical_broker_name;
use crate::core::queue::QueueRef;
use crate::core::{AdminError, AdminFuture, AdminResult};

/// A page starting at an absolute logical queue offset.
pub struct TailRequest {
    queue: QueueRef,
    offset: i64,
    limit: u32,
    include_body: bool,
}

impl TailRequest {
    /// Select one queue and opt in explicitly to obtaining stored body bytes.
    ///
    /// # Errors
    /// Rejects invalid topic or logical Broker names, negative queue IDs or
    /// offsets, and limits outside `1..=32`.
    pub fn try_new(queue: QueueRef, offset: i64, limit: u32, include_body: bool) -> AdminResult<Self> {
        Self::validate_queue(&queue)?;
        if offset < 0 || !(1..=32).contains(&limit) {
            return Err(AdminError::invalid_argument("tail", "invalid page bounds"));
        }
        Ok(Self {
            queue,
            offset,
            limit,
            include_body,
        })
    }

    pub(crate) fn validate_queue(queue: &QueueRef) -> AdminResult<()> {
        if queue.queue_id < 0
            || !TopicValidator::validate_topic(&queue.topic).valid()
            || logical_broker_name(&queue.broker_name)? != queue.broker_name
        {
            return Err(AdminError::invalid_argument("queue", "invalid logical queue"));
        }
        Ok(())
    }

    pub fn queue(&self) -> &QueueRef {
        &self.queue
    }

    pub fn offset(&self) -> i64 {
        self.offset
    }

    pub fn limit(&self) -> u32 {
        self.limit
    }

    pub fn include_body(&self) -> bool {
        self.include_body
    }
}

/// Metadata for one queue entry. No Message ID, endpoint, or property is exposed.
/// Avoid deriving Debug or Serialize because the optional body is private.
pub struct TailMessage {
    pub offset: i64,
    /// Broker store time in Unix milliseconds.
    pub stored_at: i64,
    /// Size of the entire stored frame in bytes.
    pub size: i32,
    pub compressed: bool,
    /// Only present on explicit request. Compressed bytes remain compressed.
    pub body: Option<Vec<u8>>,
}

/// Live reads of one queue on an exact, caller-pinned master.
pub trait MessageTailQueryAdmin: Send {
    /// Inspect a queue index and each requested record without using a consumer group.
    ///
    /// # Errors
    /// Fails on invalid pins, closed sessions, RPC failure or inconsistent records.
    fn inspect_tail_pinned<'a>(
        &'a mut self,
        request: &'a TailRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, Vec<TailMessage>>;

    /// Search one pinned queue for the lower boundary at a Unix millisecond timestamp.
    ///
    /// # Errors
    /// Fails on invalid pins or queue, negative timestamps or offsets, closed
    /// sessions and RPC failures.
    fn tail_offset_pinned<'a>(
        &'a mut self,
        queue: &'a QueueRef,
        timestamp: i64,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, i64>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue() -> QueueRef {
        QueueRef {
            topic: "Orders".to_owned(),
            broker_name: "broker-a".to_owned(),
            queue_id: 1,
        }
    }

    #[test]
    fn only_one_bounded_page_of_an_exact_logical_queue_is_accepted() {
        for limit in [1, 32] {
            let request = TailRequest::try_new(queue(), 0, limit, false).unwrap();
            assert_eq!(request.queue(), &queue());
            assert_eq!(request.offset(), 0);
            assert_eq!(request.limit(), limit);
            assert!(!request.include_body());
        }
        for limit in [0, 33, u32::MAX] {
            assert!(TailRequest::try_new(queue(), 0, limit, false).is_err());
        }
        assert!(TailRequest::try_new(queue(), -1, 1, true).is_err());
        for bad in [
            QueueRef {
                queue_id: -1,
                ..queue()
            },
            QueueRef {
                topic: "two topics".into(),
                ..queue()
            },
            QueueRef {
                broker_name: " broker-a ".into(),
                ..queue()
            },
            QueueRef {
                broker_name: "127.0.0.1:10911".into(),
                ..queue()
            },
        ] {
            assert!(TailRequest::try_new(bad, 0, 1, false).is_err());
        }
    }
}
