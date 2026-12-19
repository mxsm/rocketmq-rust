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

use rocketmq_admin_core::core::broker::{is_logical_broker_name, validate_pinned_masters};
use rocketmq_admin_core::core::diagnosis::GapReason;
use rocketmq_admin_core::core::message::{MessageMetadata, MessageMetadataRequest};
use rocketmq_admin_core::core::{AdminError, AdminResult};
use rocketmq_model::common::topic::TopicValidator;
use rocketmq_protocol::common::message::message_decoder::decode_message_id;

use crate::next::address::Message;
use crate::next::diagnosis::gap_reason;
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

pub(in crate::next) fn validate(selector: &Message) -> Result<(), Error> {
    match selector {
        Message::Id(id) => physical_source(id).map(|_| ()),
        Message::Position { queue, offset }
            if queue.queue_id >= 0
                && *offset >= 0
                && is_logical_broker_name(&queue.broker_name)
                && TopicValidator::validate_topic(&queue.topic).valid() =>
        {
            Ok(())
        }
        Message::Position { .. } => Err(Error::Usage("Invalid message queue position.")),
    }
}

struct Observation {
    broker: String,
    result: AdminResult<Option<MessageMetadata>>,
}

// Keep a confirmed empty queue position separate from an RPC error. The
// direct lookup and diagnosis expose different contracts for these cases.
async fn read(reads: &mut dyn Reads, scope: &mut Scope, selector: &Message) -> Result<Observation, Error> {
    match selector {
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
            let result = reads
                .query_message_metadata_pinned(&request, &scope.masters)
                .await
                .map(Some);
            Ok(Observation { broker, result })
        }
        Message::Position { queue, offset } => {
            if !scope.masters.contains_key(&queue.broker_name) {
                return Err(Error::Missing("Broker not found."));
            }
            // Reserve both the single ConsumeQueue entry and the stored frame.
            scope.charge(2)?;
            let result = reads.query_queue_message_metadata(queue, *offset, &scope.masters).await;
            Ok(Observation {
                broker: queue.broker_name.clone(),
                result,
            })
        }
    }
}

fn verified(selector: &Message, broker: &str, record: &MessageMetadata) -> bool {
    let matches = match selector {
        Message::Id(id) => id.eq_ignore_ascii_case(&record.message_id),
        Message::Position { queue, offset } => {
            queue.topic == record.topic
                && queue.queue_id == record.queue_id
                && queue.broker_name == broker
                && record.queue_offset == *offset
        }
    };
    matches && record.queue_id >= 0 && record.queue_offset >= 0 && TopicValidator::validate_topic(&record.topic).valid()
}

fn message_gap(error: &AdminError) -> GapReason {
    // Replay restores the descriptor without the label. Other 404s (e.g.
    // missing Topic or Broker) do not establish that a message is absent.
    if error.code() == rocketmq_error::BROKER_QUERY_NOT_FOUND.code()
        && error.resource().is_none_or(|resource| resource == "message")
    {
        return GapReason::ObjectMissing(None);
    }
    match gap_reason(error) {
        GapReason::ObjectMissing(_) => GapReason::Unreachable,
        other => other,
    }
}

/// Keep the verified owner alongside the metadata until the CLI has
/// established offset coverage. It must not enter the public report.
#[derive(Debug, PartialEq)]
pub(in crate::next) struct Located {
    pub broker: String,
    pub metadata: MessageMetadata,
}

pub(in crate::next) async fn lookup(
    reads: &mut dyn Reads,
    scope: &mut Scope,
    selector: &Message,
) -> Result<Result<Located, GapReason>, Error> {
    validate(selector)?;
    validate_pinned_masters(&scope.masters)
        .map_err(|_| Error::Unavailable("Invalid or incomplete master inventory."))?;
    let Observation { broker, result } = read(reads, scope, selector).await?;
    Ok(match result {
        Ok(Some(mut record)) => {
            // The client verifies the stored frame live. Apply the same
            // identity check to recordings before using an offset as evidence.
            let source = physical_source(&record.message_id).ok();
            if !verified(selector, &broker, &record)
                || source.is_none()
                || source != scope.masters.get(&broker).and_then(|addr| addr.parse().ok())
            {
                return Ok(Err(GapReason::Unreachable));
            }
            record.unique_message_id = None;
            Ok(Located {
                broker,
                metadata: record,
            })
        }
        Ok(None) => Err(GapReason::ObjectMissing(None)),
        Err(error) => Err(message_gap(&error)),
    })
}

pub(super) async fn get(reads: &mut dyn Reads, scope: &mut Scope, selector: &Message) -> Result<Report, Error> {
    let Observation { broker, result } = read(reads, scope, selector).await?;
    let record = result
        .map_err(|_| Error::Unavailable("Message metadata unavailable."))?
        .ok_or(Error::Missing("No message at this position."))?;
    if !verified(selector, &broker, &record) {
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
    use rocketmq_admin_core::core::queue::QueueRef;
    use serde_json::{Value, json};

    use super::*;
    use crate::next::recording::file::{Header, Sample};
    use crate::next::recording::replay::RecordedReads;

    const ID: &str = "7F00000100002A9F0000000000000001";

    fn position() -> Message {
        Message::Position {
            queue: QueueRef {
                topic: "Orders".into(),
                queue_id: 1,
                broker_name: "a".into(),
            },
            offset: 42,
        }
    }

    fn replay(position_reply: Value) -> RecordedReads {
        let header = Header {
            format: "v1".into(),
            cli_version: "1.2.0".into(),
            cluster: "East".into(),
            environment: None,
            interval_ms: 10_000,
            targets: vec![format!("msg/{ID}"), "msg/Orders@a:1#42".into()],
            message_group: None,
            masters: [("a".into(), "127.0.0.1:10911".into())].into(),
        };
        let calls = vec![
            json!({
                "q": "query_message_metadata_pinned", "verb": "get", "target": 0, "t": 10,
                "req": {"masters": header.masters, "request": {"cluster": "East", "message_id": ID}},
                "err": rocketmq_error::BROKER_QUERY_NOT_FOUND.code().as_str()
            }),
            json!({
                "q": "query_queue_message_metadata", "verb": "get", "target": 1, "t": 10,
                "req": {"masters": header.masters, "offset": 42,
                        "queue": {"topic": "Orders", "broker_name": "a", "queue_id": 1}},
                "ok": position_reply
            }),
        ];
        let mut reads = RecordedReads::new(header, 10);
        reads
            .include(Sample {
                t: 10,
                rpc_calls: 3,
                skipped: 0,
                calls,
            })
            .unwrap();
        reads
    }

    #[tokio::test]
    async fn explicit_absence_is_evidence_while_get_keeps_its_original_errors() {
        let mut reads = replay(Value::Null);
        let mut scope = reads.scope(3).unwrap();
        let physical = Message::Id(ID.into());
        for selector in [&physical, &position()] {
            assert_eq!(
                lookup(&mut reads, &mut scope, selector).await.unwrap(),
                Err(GapReason::ObjectMissing(None))
            );
        }
        assert_eq!(scope.remaining, 0);
        let mut scope = reads.scope(3).unwrap();
        assert!(matches!(
            get(&mut reads, &mut scope, &physical).await,
            Err(Error::Unavailable("Message metadata unavailable."))
        ));
        assert!(matches!(
            get(&mut reads, &mut scope, &position()).await,
            Err(Error::Missing("No message at this position."))
        ));
        reads.finish(Ok(())).unwrap();
    }

    #[tokio::test]
    async fn a_position_must_match_the_recorded_master_and_queue() {
        let mut reply = json!({
            "topic": "Orders", "queue_id": 1, "queue_offset": 42, "message_id": ID, "unique_message_id": "private",
            "born_timestamp": 1, "store_timestamp": 2, "store_size": 8, "reconsume_times": 3,
            "sys_flag": 0, "flag": 0, "prepared_transaction_offset": 0
        });
        let mut reads = replay(reply.clone());
        let mut scope = reads.scope(2).unwrap();
        let row = lookup(&mut reads, &mut scope, &position()).await.unwrap().unwrap();
        assert_eq!(row.broker, "a");
        assert_eq!(row.metadata.reconsume_times, 3);
        assert!(row.metadata.unique_message_id.is_none());
        assert_eq!(scope.remaining, 0);
        assert!(matches!(
            lookup(&mut reads, &mut scope, &position()).await,
            Err(Error::Budget)
        ));
        for (name, wrong) in [
            ("message_id", json!("7F00000200002A9F0000000000000001")),
            ("queue_offset", json!(43)),
            ("queue_id", json!(2)),
            ("topic", json!("Other")),
        ] {
            let original = reply[name].take();
            reply[name] = wrong;
            let mut reads = replay(reply.clone());
            let mut scope = reads.scope(2).unwrap();
            assert_eq!(
                lookup(&mut reads, &mut scope, &position()).await.unwrap(),
                Err(GapReason::Unreachable)
            );
            reads.finish(Ok(())).unwrap();
            reply[name] = original;
        }
    }

    #[test]
    fn an_unrelated_missing_resource_or_failed_store_is_not_a_missing_message() {
        for error in [
            AdminError::topic_not_found("Orders"),
            AdminError::not_found("broker", "b"),
            AdminError::operation_failed("inspect_message", "QueryNotFound"),
        ] {
            assert_eq!(message_gap(&error), GapReason::Unreachable);
        }
    }

    #[test]
    fn reject_nonphysical_or_negative_offsets_before_contacting_a_broker() {
        assert!(physical_source("opaque").is_err());
        assert!(physical_source("7F00000100002A9FFFFFFFFFFFFFFFFF").is_err());
        assert!(physical_source("7F000001000000000000000000000001").is_err());
        assert!(physical_source("7F00000100002A9F0000000000000001").is_ok());
    }
}
