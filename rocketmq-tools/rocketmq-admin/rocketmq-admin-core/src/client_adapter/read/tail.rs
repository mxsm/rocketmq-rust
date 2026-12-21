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

//! Keep queue selection and transport policy inside the read-only session.

use std::collections::BTreeMap;

use rocketmq_model::message::MessageQueue;

use super::{promote_to_admin_error, ReadAdminSession};
use crate::core::broker::validate_pinned_masters;
use crate::core::message::{MessageTailQueryAdmin, TailMessage, TailRequest};
use crate::core::queue::QueueRef;
use crate::core::{AdminError, AdminFuture, AdminResult};

fn pin<'a>(queue: &QueueRef, masters: &'a BTreeMap<String, String>) -> AdminResult<(&'a str, MessageQueue)> {
    TailRequest::validate_queue(queue)?;
    validate_pinned_masters(masters)?;
    let endpoint = masters
        .get(&queue.broker_name)
        .ok_or_else(|| AdminError::invalid_argument("broker", "unregistered master"))?;
    let queue = MessageQueue::from_parts(queue.topic.as_str(), queue.broker_name.as_str(), queue.queue_id);
    Ok((endpoint, queue))
}

impl MessageTailQueryAdmin for ReadAdminSession {
    fn inspect_tail_pinned<'a>(
        &'a mut self,
        request: &'a TailRequest,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, Vec<TailMessage>> {
        Box::pin(async move {
            self.ensure_open()?;
            let (endpoint, queue) = pin(request.queue(), masters)?;
            let rows = self
                .inner
                .inspect_tail_at(
                    endpoint,
                    &queue,
                    request.offset(),
                    request.limit(),
                    request.include_body(),
                )
                .await
                .map_err(|source| promote_to_admin_error("inspect_tail_pinned", source))?;
            Ok(rows
                .into_iter()
                .map(|row| TailMessage {
                    offset: row.offset,
                    stored_at: row.stored_at,
                    size: row.size,
                    compressed: row.compressed,
                    body: row.body,
                })
                .collect())
        })
    }

    fn tail_offset_pinned<'a>(
        &'a mut self,
        queue: &'a QueueRef,
        timestamp: i64,
        masters: &'a BTreeMap<String, String>,
    ) -> AdminFuture<'a, i64> {
        Box::pin(async move {
            self.ensure_open()?;
            if timestamp < 0 {
                return Err(AdminError::invalid_argument("timestamp", "negative store time"));
            }
            let (endpoint, queue) = pin(queue, masters)?;
            let offset = self
                .inner
                .rewind_candidate_at(endpoint, &queue, timestamp)
                .await
                .map_err(|source| promote_to_admin_error("tail_offset_pinned", source))?;
            if offset < 0 {
                return Err(AdminError::operation_failed(
                    "tail_offset_pinned",
                    "invalid queue offset",
                ));
            }
            Ok(offset)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pin_requires_the_requested_master_and_a_valid_inventory() {
        let queue = QueueRef {
            topic: "Orders".into(),
            broker_name: "broker-b".into(),
            queue_id: 0,
        };
        let mut masters = BTreeMap::from([("broker-a".to_owned(), "127.0.0.1:10911".to_owned())]);
        assert!(pin(&queue, &masters).is_err());
        masters.insert("broker-b".into(), "127.0.0.1:10911".into());
        assert!(pin(&queue, &masters).is_err());
        masters.insert("broker-b".into(), "127.0.0.1:10912".into());
        let (endpoint, selected) = pin(&queue, &masters).unwrap();
        assert_eq!(endpoint, "127.0.0.1:10912");
        assert_eq!(selected.broker_name().as_str(), "broker-b");
        assert_eq!(selected.topic_str(), "Orders");
        assert_eq!(selected.queue_id(), 0);
    }
}
