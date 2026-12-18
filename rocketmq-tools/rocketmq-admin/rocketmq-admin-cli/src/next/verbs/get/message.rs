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

//! Only a verified logical position is printable. A physical message ID
//! encodes a network address, and a producer ID is arbitrary client input.

use std::net::SocketAddr;

use rocketmq_admin_core::core::message::{MessageMetadata, MessageMetadataRequest};
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::common::message::message_decoder::decode_message_id;

use crate::next::address::Message;
use crate::next::reads::{Error, Reads, Scope};
use crate::next::render::{Record, Report};

pub(super) fn physical_source(id: &str) -> Result<SocketAddr, Error> {
    decode_message_id(id)
        .ok()
        .filter(|key| key.offset >= 0 && key.address.port() != 0)
        .map(|key| key.address)
        .ok_or(Error::Usage(
            "Use a physical message ID or msg/<topic>@<broker>:<queue>#<offset>.",
        ))
}

pub(super) async fn get(reads: &mut dyn Reads, scope: &mut Scope, selector: &Message) -> Result<Report, Error> {
    let unavailable = || Error::Unavailable("Message metadata unavailable.");
    let (broker, record) = match selector {
        Message::Id(id) => {
            let source = physical_source(id)?;
            let broker = scope
                .masters
                .iter()
                .find(|(_, endpoint)| endpoint.parse().ok() == Some(source))
                .map(|(name, _)| name.clone())
                .ok_or(Error::Usage("Message ID is outside the selected masters."))?;
            let request =
                MessageMetadataRequest::try_new(&scope.cluster, id).map_err(|_| Error::Usage("Invalid message ID."))?;
            scope.charge(1)?;
            let record = reads
                .query_message_metadata_pinned(&request, &scope.masters)
                .await
                .map_err(|_| unavailable())?;
            (broker, record)
        }
        Message::Position { queue, offset } => {
            if !scope.masters.contains_key(&queue.broker_name) {
                return Err(Error::Missing("Broker not found."));
            }
            // Reserve both the single ConsumeQueue entry and the stored frame.
            scope.charge(2)?;
            let record = reads
                .query_queue_message_metadata(queue, *offset, &scope.masters)
                .await
                .map_err(|_| unavailable())?
                .ok_or(Error::Missing("No message at this position."))?;
            (queue.broker_name.clone(), record)
        }
    };
    project(selector, &broker, record)
}

fn project(selector: &Message, broker: &str, record: MessageMetadata) -> Result<Report, Error> {
    let matches = match selector {
        Message::Id(id) => id.eq_ignore_ascii_case(&record.message_id),
        Message::Position { queue, offset } => {
            queue.topic == record.topic
                && queue.queue_id == record.queue_id
                && queue.broker_name == broker
                && record.queue_offset == *offset
        }
    };
    if !matches
        || record.queue_id < 0
        || record.queue_offset < 0
        || !TopicValidator::validate_topic(&record.topic).valid()
    {
        return Err(Error::Unavailable("Invalid or mismatched message metadata."));
    }
    let queue = format!("{}@{broker}:{}", record.topic, record.queue_id);
    let mut row = Record::new(format!("msg/{queue}#{}", record.queue_offset));
    row.set("topic", record.topic);
    row.set("queue_id", record.queue_id);
    row.set("offset", record.queue_offset);
    row.set(
        "stored_at",
        (record.store_timestamp > 0).then_some(record.store_timestamp),
    );
    row.set("size", (record.store_size > 0).then_some(record.store_size));
    let mut report = Report::default();
    report.push(row);
    report.next(vec!["get".into(), format!("queue/{queue}")]);
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reject_nonphysical_or_negative_offsets_before_contacting_a_broker() {
        assert!(physical_source("opaque").is_err());
        assert!(physical_source("7F00000100002A9FFFFFFFFFFFFFFFFF").is_err());
        assert!(physical_source("7F000001000000000000000000000001").is_err());
        assert!(physical_source("7F00000100002A9F0000000000000001").is_ok());
    }
}
