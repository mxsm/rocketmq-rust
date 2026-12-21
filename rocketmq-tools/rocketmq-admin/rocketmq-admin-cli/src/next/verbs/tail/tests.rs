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

use clap::Parser;
use rocketmq_admin_core::core::AdminFuture;

use super::*;
use crate::next::reads::Source;
use crate::next::render::Cell;

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    tail: Tail,
}

fn parse(args: &str) -> Result<Tail, Error> {
    Cli::try_parse_from(std::iter::once("tail").chain(args.split_whitespace()))
        .map(|cli| cli.tail)
        .map_err(|_| Error::Usage("Invalid option."))
}

const NOW: i64 = 1_800_000_000_000;

#[test]
fn selectors_and_bounds_are_checked_before_opening_a_session() {
    for args in [
        "group/Orders",
        "topic/Orders/route",
        "queue/Orders@a:0 --broker a",
        "queue/Orders@a:0 --queue 0",
        "topic/Orders --broker a:1",
        "topic/Orders --queue -1",
        "topic/Orders --offset -1",
        "topic/Orders --limit 0",
        "topic/Orders --limit 33",
        "topic/Orders --max-calls 0",
        "topic/Orders --at flight.rmqrec",
        "topic/Orders --offset 1 --from -10m",
        "topic/Orders --offset 1 --to -1s",
        "topic/Orders --from -1m --to -2m",
        "topic/Orders --from unrecognized",
    ] {
        assert!(
            parse(args).and_then(|tail| tail.selection(NOW).map(|_| ())).is_err(),
            "{args}"
        );
    }
    let tail = parse("east:queue/Orders@a:1 --limit 32 --from -10m --to -1s").unwrap();
    let request = tail.selection(NOW).unwrap();
    assert_eq!(
        (request.topic, request.broker, request.queue_id),
        ("Orders", Some("a"), Some(1))
    );
    assert_eq!((request.from, request.to), (Some(NOW - 600_000), Some(NOW - 1_000)));
    assert!(request.includes(NOW - 600_000) && request.includes(NOW - 1_000));
    assert!(!request.includes(NOW - 999) && !request.includes(NOW - 600_001));
}

fn stats() -> AdminQueryResult<QueryTopicStatsResult> {
    let queues = [("b", 0), ("a", 1), ("a", 0)]
        .map(|(broker, id)| TopicStatsQueueRow {
            broker_name: broker.to_owned(),
            queue_id: id,
            min_offset: 10,
            max_offset: 50,
            message_count: 40,
            last_update_timestamp: NOW,
        })
        .to_vec();
    AdminQueryResult::complete(QueryTopicStatsResult {
        topic: "Orders".into(),
        queue_count: queues.len(),
        total_message_count: 120,
        queues,
        truncated: false,
    })
}

fn masters() -> Masters {
    [
        ("b".into(), "127.0.0.1:10912".into()),
        ("a".into(), "127.0.0.1:10911".into()),
    ]
    .into()
}

#[test]
fn deterministic_order_does_not_hide_an_ambiguous_queue_number() {
    for (args, expected) in [
        ("topic/Orders", ("a", 0)),
        ("topic/Orders --queue 1", ("a", 1)),
        ("topic/Orders --broker b", ("b", 0)),
        ("queue/Orders@a:1", ("a", 1)),
    ] {
        let tail = parse(args).unwrap();
        let q = tail.selection(NOW).unwrap().choose(&masters(), stats()).unwrap();
        assert_eq!((q.broker_name.as_str(), q.queue_id), expected);
    }
    let tail = parse("topic/Orders --queue 0").unwrap();
    assert!(matches!(
        tail.selection(NOW).unwrap().choose(&masters(), stats()),
        Err(Error::Usage(_))
    ));
    let tail = parse("topic/Orders --queue 2").unwrap();
    assert!(matches!(
        tail.selection(NOW).unwrap().choose(&masters(), stats()),
        Err(Error::Missing(_))
    ));
}

#[test]
fn never_guess_from_partial_truncated_or_inconsistent_stats() {
    let tail = parse("topic/Orders").unwrap();
    let request = tail.selection(NOW).unwrap();
    for case in 0..7 {
        let mut result = stats();
        match case {
            0 => result.partial = true,
            1 => result.data.truncated = true,
            2 => result.data.topic = "Other".into(),
            3 => result.data.queue_count += 1,
            4 => result.data.queues[0].broker_name = "other".into(),
            5 => result.data.queues[0].min_offset = 55,
            _ => result.data.queues[0].broker_name = "a".into(),
        }
        assert!(matches!(request.choose(&masters(), result), Err(Error::Unavailable(_))));
    }
}

#[test]
fn the_last_read_cannot_cross_retained_or_selected_bounds() {
    let tail = parse("topic/Orders").unwrap();
    assert_eq!(tail.limit, 10);
    assert_eq!(tail.range(10, 50, None).unwrap(), Some((40, 10)));
    assert_eq!(tail.range(10, 15, None).unwrap(), Some((10, 5)));
    assert_eq!(tail.range(10, 10, None).unwrap(), None);
    assert_eq!(tail.range(10, 50, Some(23)).unwrap(), Some((23, 10)));
    assert_eq!(tail.range(10, 50, Some(50)).unwrap(), None);
    let explicit = parse("topic/Orders --offset 48").unwrap();
    assert_eq!(explicit.range(10, 50, None).unwrap(), Some((48, 2)));
    assert!(matches!(explicit.range(49, 50, None), Err(Error::Missing(_))));
}

struct Searches(Vec<i64>);

impl MessageTailQueryAdmin for Searches {
    fn inspect_tail_pinned<'a>(&'a mut self, _: &'a TailRequest, _: &'a Masters) -> AdminFuture<'a, Vec<TailMessage>> {
        unreachable!("resolving time bounds cannot fetch messages")
    }

    fn tail_offset_pinned<'a>(&'a mut self, queue: &'a QueueRef, at: i64, pins: &'a Masters) -> AdminFuture<'a, i64> {
        assert_eq!(pins[&queue.broker_name], "127.0.0.1:10911");
        self.0.push(at);
        Box::pin(async move { Ok(if at == NOW - 10_000 { 30 } else { 40 }) })
    }
}

#[tokio::test]
async fn time_search_charges_each_bound_and_keeps_the_exclusive_queue_end() {
    let tail = parse("queue/Orders@a:0 --from -10s --to -2s").unwrap();
    let window = tail.selection(NOW).unwrap();
    let queue = QueueRef {
        topic: "Orders".into(),
        broker_name: "a".into(),
        queue_id: 0,
    };
    let mut scope = Scope {
        cluster: "East".into(),
        masters: masters(),
        without_master: Default::default(),
        remaining: 1,
        health: crate::next::reads::HealthInventory::Registered,
        source: Source::Live,
        now_millis: NOW,
        truncated: false,
    };
    let pins = window.masters(&scope.masters).unwrap();
    assert_eq!(pins.len(), 1);
    let mut trace = Searches(Vec::new());
    let bounds = window.bounds(&mut trace, &mut scope, &queue, &pins, 50, NOW).await;
    assert!(matches!(bounds, Err(Error::Budget)));
    assert_eq!(trace.0, [NOW - 10_000]);
    for (latest, end, expected) in [
        (NOW, 40, vec![NOW - 10_000, NOW - 1_999]),
        (NOW - 2_000, 50, vec![NOW - 10_000]),
    ] {
        trace.0.clear();
        scope.remaining = expected.len();
        let bounds = window
            .bounds(&mut trace, &mut scope, &queue, &pins, 50, latest)
            .await
            .unwrap();
        assert_eq!(bounds, (Some(30), end));
        assert_eq!(trace.0, expected);
        assert_eq!(scope.remaining, 0);
    }
}

#[test]
fn fields_exclude_bodies_by_default_and_escape_binary_or_control_content_on_request() {
    let queue = QueueRef {
        topic: "Orders".into(),
        broker_name: "a".into(),
        queue_id: 2,
    };
    let message = TailMessage {
        offset: 37,
        stored_at: NOW,
        size: 210,
        compressed: false,
        body: Some(b"secret\n\x1b".to_vec()),
    };
    let row = record(&queue, &message, false).unwrap();
    assert_eq!(row.address, "msg/Orders@a:2#37");
    assert_eq!(row.fields.len(), 6);
    assert!(!serde_json::to_string(&row).unwrap().contains("secret"));
    let explicit = record(&queue, &message, true).unwrap();
    assert_eq!(explicit.fields["body"], Cell::Text(r"secret\n\u{1b}".into()));
    let binary = TailMessage {
        body: Some(vec![0xff, 0x01]),
        ..message
    };
    assert_eq!(
        record(&queue, &binary, true).unwrap().fields["body"],
        Cell::Text("hex:ff01".into())
    );
    let compressed = TailMessage {
        compressed: true,
        body: Some(b"ok".to_vec()),
        ..binary
    };
    assert_eq!(
        record(&queue, &compressed, true).unwrap().fields["body"],
        Cell::Text("hex:6f6b".into())
    );
    let absent = TailMessage {
        body: None,
        ..compressed
    };
    assert!(record(&queue, &absent, true).is_err());
}
