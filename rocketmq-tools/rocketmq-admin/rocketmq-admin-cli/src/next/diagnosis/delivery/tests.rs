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

use std::collections::BTreeMap;

use rocketmq_admin_core::core::query::AdminQueryResult;
use rocketmq_admin_core::core::queue::QueueRef;
use serde_json::json;

use super::*;
use crate::next::diagnosis::tests::{fixture, sample};
use crate::next::recording::file::{Header, Sample};
use crate::next::recording::replay::RecordedReads;

fn metadata(topic: &str) -> MessageMetadata {
    MessageMetadata {
        topic: topic.into(),
        message_id: "physical-id".into(),
        unique_message_id: Some("private".into()),
        born_timestamp: 0,
        store_timestamp: 95,
        queue_id: 42,
        queue_offset: 7,
        store_size: 1,
        reconsume_times: 2,
        sys_flag: 0,
        flag: 0,
        prepared_transaction_offset: 0,
    }
}

#[test]
fn a_physical_id_needs_a_business_topic_before_comparing_offsets() {
    let id = Selector::Id("physical-id".into());
    for name in ["%RETRY%g", "%DLQ%g"] {
        let (topic, message) = project_message(&id, Ok(metadata(name)), 100);
        assert!(topic.is_none());
        assert_eq!(
            message,
            MessageRead::Found(Message {
                topic: name.into(),
                queue_id: 42,
                queue_offset: 7,
                stored_age_ms: Some(5),
                reconsume_times: 2,
                position: None,
            })
        );
    }
    assert_eq!(
        project_message(&id, Err(GapReason::ObjectMissing(None)), 100),
        (None, MessageRead::NotFound)
    );
    assert!(matches!(
        project_message(&id, Err(GapReason::Timeout), 100),
        (
            None,
            MessageRead::Failed(Gap {
                source: MESSAGE_METADATA,
                reason: GapReason::Timeout,
                ..
            })
        )
    ));
}

fn offsets() -> lag::Parts {
    let mut delivered = sample("b", 1, 1, 0);
    let row = &mut delivered.rows[0];
    row.queue_id = 42;
    row.broker_offset = 9;
    row.consumer_offset = 8;
    [("a".into(), sample("a", 11, 20, 0)), ("b".into(), delivered)].into()
}

#[test]
fn delivery_compares_every_matching_queue_before_lag_truncation() {
    for conflict in [false, true] {
        let mut rows = offsets();
        if conflict {
            rows.get_mut("a").unwrap().rows[0].queue_id = 42;
        }
        let parts = Observation {
            result: Ok(rows),
            coverage: BrokerCoverage::complete(2),
        };
        let (_, mut message) = project_message(&Selector::Id("physical-id".into()), Ok(metadata("Orders")), 100);
        let (lag, gap) = progress(&fixture(), "g", "Orders", parts, Some("b"), &mut message);
        assert!(gap.is_none());
        let queues = lag.unwrap().queues;
        assert_eq!(queues.queue_count, 12);
        assert_eq!(queues.worst_queues.len(), 10);
        assert!(queues.worst_queues.iter().all(|row| row.broker_name == "a"));
        let expected = if conflict {
            MessagePosition::Undetermined
        } else {
            MessagePosition::Consumed
        };
        assert!(matches!(message, MessageRead::Found(Message {position: Some(pos), ..}) if pos == expected));
    }
}

#[test]
fn another_brokers_queue_cannot_substitute_for_the_owner_or_invalid_offsets() {
    for mode in [
        "missing",
        "short",
        "negative",
        "past-end",
        "wrong-lag",
        "wrong-total",
        "duplicate",
    ] {
        let mut rows = offsets();
        let owner = rows.get_mut("a").unwrap();
        match mode {
            "missing" => *owner = Default::default(),
            "short" => {
                *owner = sample("a", 1, 7, 0);
                owner.rows[0].queue_id = 42;
            }
            "negative" => owner.rows[0].consumer_offset = -1,
            "past-end" => owner.rows[0].consumer_offset = 21,
            "wrong-lag" => owner.rows[0].lag += 1,
            "wrong-total" => owner.total_lag += 1,
            "duplicate" => owner.rows[1].queue_id = 0,
            _ => unreachable!(),
        }
        let parts = Observation {
            result: Ok(rows),
            coverage: BrokerCoverage::complete(2),
        };
        let (_, mut message) = project_message(&Selector::Id("physical-id".into()), Ok(metadata("Orders")), 100);
        let (lag, gap) = progress(&fixture(), "g", "Orders", parts, Some("a"), &mut message);
        let valid = matches!(mode, "missing" | "short");
        assert_eq!(lag.is_some(), valid, "{mode}");
        assert_eq!(gap.is_none(), valid, "{mode}");
        assert!(
            matches!(
                message,
                MessageRead::Found(Message {
                    position: Some(MessagePosition::Undetermined),
                    ..
                })
            ),
            "{mode}"
        );
    }
}

#[test]
fn incomplete_or_mismatched_sources_cannot_prove_delivery() {
    let mut partial = offsets();
    partial.remove("a");
    let mut invalid = offsets();
    invalid.get_mut("b").unwrap().rows[0].broker_name = "other".into();
    let missing = BrokerCoverage::new(Some(2), 1, [("a", GapReason::PermissionDenied)]);
    for (rows, coverage, reason, usable) in [
        (partial, missing, GapReason::PermissionDenied, true),
        (invalid, BrokerCoverage::complete(2), GapReason::Unreachable, false),
    ] {
        let parts = Observation {
            result: Ok(rows),
            coverage,
        };
        let (_, mut message) = project_message(&Selector::Id("physical-id".into()), Ok(metadata("Orders")), 100);
        let (lag, gap) = progress(&fixture(), "g", "Orders", parts, Some("b"), &mut message);
        assert_eq!(lag.is_some(), usable);
        let gap = gap.unwrap();
        assert_eq!((gap.source, gap.reason), (CONSUMER_LAG, reason));
        assert!(matches!(
            message,
            MessageRead::Found(Message {
                position: Some(MessagePosition::Undetermined),
                ..
            })
        ));
    }
}

#[tokio::test]
async fn a_missing_position_keeps_its_topic_and_only_complete_tables_prove_group_absence() {
    let queue = QueueRef {
        topic: "Orders".into(),
        broker_name: "a".into(),
        queue_id: 42,
    };
    for partial in [false, true] {
        let header = Header {
            format: "v1".into(),
            cli_version: "1.2.0".into(),
            cluster: "East".into(),
            environment: None,
            interval_ms: 10_000,
            targets: vec!["msg/Orders@a:42#7".into()],
            message_group: Some("g".into()),
            masters: [("a".into(), "127.0.0.1:10911".into())].into(),
        };
        let mut tables = AdminQueryResult::complete(BTreeMap::from([("a".to_owned(), None::<bool>)]));
        tables.partial = partial;
        let calls = vec![
            json!({"q":"query_queue_message_metadata", "verb":"why", "target":0, "t":100,
                "req":{"masters":header.masters, "queue":queue, "offset":7}, "ok":null}),
            json!({"q":"get_topic_route", "verb":"why", "target":0, "t":100,
                "req":{"request":{"topic":"Orders"}}, "ok":null}),
            json!({"q":"query_group_enablement_pinned", "verb":"why", "target":0, "t":100,
                "req":{"request":{"cluster":"East", "consumer_group":"g"}, "masters":header.masters}, "ok":tables}),
        ];
        let mut reads = RecordedReads::new(header, 100);
        reads
            .include(Sample {
                t: 100,
                rpc_calls: 4,
                skipped: 0,
                calls,
            })
            .unwrap();
        let selector = Selector::Position {
            queue: queue.clone(),
            offset: 7,
        };
        let mut scope = reads.scope(6).unwrap();
        assert!(matches!(
            collect(&mut reads, &mut scope, &selector, "g").await,
            Err(Error::Budget)
        ));
        assert_eq!(scope.remaining, 6);
        scope.remaining = 7;
        let result = collect(&mut reads, &mut scope, &selector, "g").await.unwrap();
        reads.finish(Ok(())).unwrap();
        assert_eq!(scope.remaining, 3);
        assert_eq!(result.topic.as_deref(), Some("Orders"));
        let evidence = result.evidence;
        assert_eq!(evidence.message, MessageRead::NotFound);
        assert!(absent(&evidence.gaps.route, MissingTarget::Topic));
        let reason = if partial {
            GapReason::Unreachable
        } else {
            GapReason::ObjectMissing(Some(MissingTarget::ConsumerGroup))
        };
        assert_eq!(evidence.gaps.group.unwrap().reason, reason);
        assert!(evidence.lag.is_none() && evidence.activity.is_none());
    }
}
